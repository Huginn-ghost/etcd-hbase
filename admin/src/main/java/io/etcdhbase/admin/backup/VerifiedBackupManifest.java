package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.TableSummary;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A manifest marked complete whose declared artifact streams were checked at the time this handle
 * was created. The private constructor prevents a completion marker alone from creating this type.
 * This does not prove the declared table inventory or reference closure is complete, source writers
 * were fenced, or HBase snapshot/import is correct. Consumers must establish these guarantees and
 * bind verification to an immutable artifact set before using the backup for recovery.
 */
public final class VerifiedBackupManifest {
  private static final HexFormat HEX = HexFormat.of();

  private final BackupManifest manifest;

  private VerifiedBackupManifest(BackupManifest manifest) {
    this.manifest = manifest;
  }

  public BackupManifest manifest() {
    return manifest;
  }

  /**
   * Verify an untrusted manifest and all of its declared artifact contents. No handle is returned
   * unless the version, required structure, coverage, resource limits, exact artifact set, sizes,
   * and SHA-256 digests all pass.
   */
  public static VerifiedBackupManifest verifyComplete(
      BackupManifest manifest,
      ArtifactContentSource contentSource,
      BackupManifestLimits limits) {
    Objects.requireNonNull(manifest, "manifest");
    Objects.requireNonNull(contentSource, "contentSource");
    Objects.requireNonNull(limits, "limits");

    List<String> violations = validateStructure(manifest, limits);
    if (!violations.isEmpty()) {
      throw new BackupManifestValidationException(violations);
    }

    Set<String> declaredArtifactIds = new HashSet<>();
    manifest.artifacts().forEach(artifact -> declaredArtifactIds.add(artifact.artifactId()));
    Set<String> actualArtifactIds = readArtifactIds(contentSource, limits, violations);
    if (!actualArtifactIds.equals(declaredArtifactIds)) {
      violations.add("artifacts:content-set-mismatch");
    }
    if (!violations.isEmpty()) {
      throw new BackupManifestValidationException(violations);
    }

    for (Artifact artifact : manifest.artifacts()) {
      verifyArtifact(artifact, contentSource, limits, violations);
    }
    if (!violations.isEmpty()) {
      throw new BackupManifestValidationException(violations);
    }
    return new VerifiedBackupManifest(manifest);
  }

  /** Opens artifact streams on demand; every opened stream is closed by the verifier. */
  public interface ArtifactContentSource {
    Set<String> artifactIds();

    InputStream open(String artifactId) throws IOException;
  }

  private static List<String> validateStructure(
      BackupManifest manifest, BackupManifestLimits limits) {
    List<String> violations = new ArrayList<>();
    if (manifest.tables().size() > limits.maxTables()) {
      violations.add("tables:resource-limit");
    }
    if (manifest.artifacts().size() > limits.maxArtifacts()) {
      violations.add("artifacts:resource-limit");
    }
    if (!violations.isEmpty()) {
      return violations;
    }
    validateHeader(manifest, violations);
    validateSourceAndProfile(manifest, limits, violations);
    validateBoundaryAndCoverage(manifest, violations);
    validateClosure(manifest, limits, violations);

    Set<String> tableIds = validateTables(manifest, limits, violations);
    ArtifactIndex artifactIndex = validateArtifacts(manifest, tableIds, limits, violations);
    validateRequiredArtifacts(manifest, tableIds, artifactIndex, violations);
    return violations;
  }

  private static void validateHeader(BackupManifest manifest, List<String> violations) {
    if (manifest.formatVersion() != BackupManifest.CURRENT_FORMAT_VERSION) {
      violations.add("formatVersion:unsupported");
    }
    if (manifest.completion() != Completion.COMPLETE) {
      violations.add("completion:incomplete");
    }
    if (manifest.generation() <= 0) {
      violations.add("generation:out-of-range");
    }
  }

  private static void validateSourceAndProfile(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    var source = manifest.source();
    requireIdentifier(source.trustDomainId(), "source.trustDomainId", limits, violations);
    requireIdentifier(source.clusterId(), "source.clusterId", limits, violations);
    requireIdentifier(source.tableGroupId(), "source.tableGroupId", limits, violations);

    var profile = manifest.formatProfile();
    if (profile.schemaVersion() <= 0) {
      violations.add("formatProfile:out-of-range");
    }
    validateSaltProfile(profile, violations);
    requireIdentifier(profile.saltProfileId(), "formatProfile.saltProfileId", limits, violations);
    requireIdentifier(profile.saltStrategyId(), "formatProfile.saltStrategyId", limits, violations);
    requireIdentifier(
        profile.historyLayoutId(), "formatProfile.historyLayoutId", limits, violations);
  }

  private static void validateSaltProfile(
      BackupManifest.FormatProfile profile, List<String> violations) {
    int widthBytes = profile.saltWidthBytes();
    if (profile.saltStrategyId() == null
        || !profile.saltStrategyId().matches("[A-Za-z][A-Za-z0-9._-]{0,63}")
        || profile.saltEncodingVersion() <= 0
        || profile.saltBucketCount() <= 0
        || widthBytes < 1
        || widthBytes > Integer.BYTES
        || profile.saltBucketCount() > (1L << (Byte.SIZE * widthBytes))) {
      violations.add("formatProfile:salt-profile-invalid");
    }
  }

  private static void validateBoundaryAndCoverage(
      BackupManifest manifest, List<String> violations) {
    var boundary = manifest.boundary();
    if (boundary.sequenceS() < 0 || boundary.revisionR() < 0
        || boundary.compactRevision() < 0
        || boundary.compactRevision() > boundary.revisionR()) {
      violations.add("boundary:out-of-range");
    }
    var coverage = manifest.coverage();
    if (coverage.auxiliaryThroughSequence() < 0
        || coverage.eventFromRevisionExclusive() < 0
        || coverage.eventThroughRevisionInclusive() < 0
        || coverage.eventThroughSequence() < 0
        || !coverage.auxiliaryComplete()
        || coverage.auxiliaryThroughSequence() != boundary.sequenceS()
        || !coverage.eventsContiguous()
        || coverage.eventFromRevisionExclusive() != boundary.compactRevision()
        || coverage.eventThroughRevisionInclusive() != boundary.revisionR()
        || coverage.eventThroughSequence() != boundary.sequenceS()) {
      violations.add("coverage:incomplete-or-out-of-boundary");
    }
  }

  private static void validateClosure(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    var closure = manifest.referenceClosure();
    requireIdentifier(closure.artifactId(), "referenceClosure.artifactId", limits, violations);
    if (closure.referenceCount() < 0 || !closure.complete()) {
      violations.add("referenceClosure:incomplete-or-out-of-range");
    }
  }

  private static Set<String> validateTables(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    List<TableSummary> tables = manifest.tables();
    if (tables.isEmpty()) {
      violations.add("tables:missing");
    }
    Set<String> tableIds = new HashSet<>();
    Set<String> physicalNames = new HashSet<>();
    for (TableSummary table : tables) {
      requireIdentifier(table.tableId(), "tables.tableId", limits, violations);
      requireIdentifier(table.physicalName(), "tables.physicalName", limits, violations);
      if (table.schemaVersion() <= 0 || table.profileVersion() <= 0) {
        violations.add("tables:schema-or-profile-version-out-of-range");
      }
      requireSha256(table.descriptorSha256(), "tables.descriptorSha256", violations);
      if (!tableIds.add(table.tableId())) {
        violations.add("tables:duplicate-id");
      }
      if (!physicalNames.add(table.physicalName())) {
        violations.add("tables:duplicate-physical-name");
      }
    }
    return tableIds;
  }

  private static ArtifactIndex validateArtifacts(
      BackupManifest manifest,
      Set<String> tableIds,
      BackupManifestLimits limits,
      List<String> violations) {
    List<Artifact> artifacts = manifest.artifacts();
    Map<String, Integer> tableArtifactCounts = new HashMap<>();
    Map<ArtifactKind, Integer> otherArtifactCounts = new HashMap<>();
    Set<String> artifactIds = new HashSet<>();
    long declaredTotalBytes = 0;
    Artifact closureArtifact = null;
    for (Artifact artifact : artifacts) {
      validateArtifactMetadata(artifact, limits, violations);
      if (!artifactIds.add(artifact.artifactId())) {
        violations.add("artifacts:duplicate-id");
      }
      if (artifact.kind() != null && artifact.state() != null) {
        if (artifact.byteCount() >= 0 && artifact.byteCount() <= limits.maxArtifactBytes()) {
          if (declaredTotalBytes > limits.maxTotalArtifactBytes() - artifact.byteCount()) {
            violations.add("artifacts:total-byte-limit");
          } else {
            declaredTotalBytes += artifact.byteCount();
          }
        }
        if (artifact.kind() == ArtifactKind.TABLE_DATA) {
          if (tableIds.contains(artifact.tableId())) {
            tableArtifactCounts.merge(artifact.tableId(), 1, Integer::sum);
          } else if (artifact.tableId() != null) {
            violations.add("artifacts:unknown-table-id");
          }
        } else {
          otherArtifactCounts.merge(artifact.kind(), 1, Integer::sum);
          if (artifact.kind() == ArtifactKind.REFERENCE_CLOSURE && closureArtifact == null) {
            closureArtifact = artifact;
          }
        }
      }
    }
    return new ArtifactIndex(tableArtifactCounts, otherArtifactCounts, closureArtifact);
  }

  private static void validateArtifactMetadata(
      Artifact artifact, BackupManifestLimits limits, List<String> violations) {
    requireIdentifier(artifact.artifactId(), "artifacts.artifactId", limits, violations);
    if (artifact.kind() == null || artifact.state() == null) {
      violations.add("artifacts:missing-kind-or-state");
      return;
    }
    if (artifact.byteCount() < 0 || artifact.byteCount() > limits.maxArtifactBytes()) {
      violations.add("artifacts:byte-count-out-of-range");
    }
    if (artifact.state() == ArtifactState.PARTIAL) {
      violations.add("artifacts:partial");
    }
    if (artifact.sha256() != null) {
      requireSha256(artifact.sha256(), "artifacts.sha256", violations);
    } else if (artifact.state() == ArtifactState.SEALED) {
      violations.add("artifacts:missing-digest");
    }
    if (artifact.kind() == ArtifactKind.TABLE_DATA) {
      requireIdentifier(artifact.tableId(), "artifacts.tableId", limits, violations);
    } else if (artifact.tableId() != null) {
      violations.add("artifacts:unexpected-table-id");
    }
  }

  private static void validateRequiredArtifacts(
      BackupManifest manifest,
      Set<String> tableIds,
      ArtifactIndex artifactIndex,
      List<String> violations) {
    if (!artifactIndex.tableArtifactCounts().keySet().containsAll(tableIds)) {
      violations.add("artifacts:missing-table-data");
    }
    requireExactlyOne(
        artifactIndex.otherArtifactCounts(), ArtifactKind.AUXILIARY_DATA, violations);
    requireExactlyOne(artifactIndex.otherArtifactCounts(), ArtifactKind.EVENT_DATA, violations);
    requireExactlyOne(
        artifactIndex.otherArtifactCounts(), ArtifactKind.REFERENCE_CLOSURE, violations);
    Artifact closureArtifact = artifactIndex.closureArtifact();
    if (closureArtifact == null
        || !Objects.equals(
            manifest.referenceClosure().artifactId(), closureArtifact.artifactId())) {
      violations.add("referenceClosure:artifact-mismatch");
    }
  }

  private record ArtifactIndex(
      Map<String, Integer> tableArtifactCounts,
      Map<ArtifactKind, Integer> otherArtifactCounts,
      Artifact closureArtifact) {}

  private static Set<String> readArtifactIds(
      ArtifactContentSource contentSource,
      BackupManifestLimits limits,
      List<String> violations) {
    Set<String> provided = contentSource.artifactIds();
    if (provided == null) {
      violations.add("artifacts:content-set-missing");
      return Set.of();
    }
    Set<String> artifactIds = new HashSet<>();
    int examinedIds = 0;
    for (String artifactId : provided) {
      if (examinedIds++ == limits.maxArtifacts()) {
        violations.add("artifacts:content-set-resource-limit");
        break;
      }
      if (artifactId == null) {
        violations.add("artifacts:content-set-invalid-id");
      } else if (artifactId.length() > limits.maxIdentifierBytes()
          || artifactId.getBytes(StandardCharsets.UTF_8).length > limits.maxIdentifierBytes()) {
        violations.add("artifacts:content-set-id-resource-limit");
      } else if (artifactId.isBlank()) {
        violations.add("artifacts:content-set-invalid-id");
      } else {
        artifactIds.add(artifactId);
      }
    }
    return artifactIds;
  }

  private static void verifyArtifact(
      Artifact artifact,
      ArtifactContentSource contentSource,
      BackupManifestLimits limits,
      List<String> violations) {
    MessageDigest digest = sha256Digest();
    long readBytes = 0;
    try (InputStream input = contentSource.open(artifact.artifactId())) {
      if (input == null) {
        violations.add("artifacts:content-unavailable");
        return;
      }
      byte[] buffer = new byte[8192];
      while (true) {
        int count = input.read(buffer);
        if (count < 0) {
          break;
        }
        if (count == 0) {
          int value = input.read();
          if (value < 0) {
            break;
          }
          if (readBytes >= limits.maxArtifactBytes() || readBytes >= artifact.byteCount()) {
            violations.add("artifacts:content-byte-limit-or-size-mismatch");
            return;
          }
          digest.update((byte) value);
          readBytes++;
          continue;
        }
        if (count > limits.maxArtifactBytes() - readBytes
            || count > artifact.byteCount() - readBytes) {
          violations.add("artifacts:content-byte-limit-or-size-mismatch");
          return;
        }
        digest.update(buffer, 0, count);
        readBytes += count;
      }
    } catch (IOException failure) {
      // Avoid leaking storage locations or backend details carried by an IOException message.
      violations.add("artifacts:content-read-failed");
      return;
    }
    if (readBytes != artifact.byteCount()) {
      violations.add("artifacts:content-size-mismatch");
      return;
    }
    byte[] expectedDigest;
    try {
      expectedDigest = HEX.parseHex(artifact.sha256());
    } catch (IllegalArgumentException invalidDigest) {
      // The structural pass reports malformed digests before any content is opened.
      violations.add("artifacts:digest-invalid");
      return;
    }
    if (!MessageDigest.isEqual(expectedDigest, digest.digest())) {
      violations.add("artifacts:digest-mismatch");
    }
  }

  private static void requireExactlyOne(
      Map<ArtifactKind, Integer> counts, ArtifactKind kind, List<String> violations) {
    if (counts.getOrDefault(kind, 0) != 1) {
      violations.add("artifacts:required-kind-count");
    }
  }

  private static void requireIdentifier(
      String value,
      String field,
      BackupManifestLimits limits,
      List<String> violations) {
    if (value == null) {
      violations.add(field + ":missing-or-invalid");
      return;
    }
    if (value.length() > limits.maxIdentifierBytes()) {
      violations.add(field + ":resource-limit");
      return;
    }
    if (value.isBlank() || !value.equals(value.trim())) {
      violations.add(field + ":missing-or-invalid");
      return;
    }
    if (value.getBytes(StandardCharsets.UTF_8).length > limits.maxIdentifierBytes()) {
      violations.add(field + ":resource-limit");
    }
  }

  private static void requireSha256(String value, String field, List<String> violations) {
    if (value == null || value.length() != 64 || !value.matches("[0-9a-f]{64}")) {
      violations.add(field + ":invalid-sha256");
    }
  }

  private static MessageDigest sha256Digest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }
}
