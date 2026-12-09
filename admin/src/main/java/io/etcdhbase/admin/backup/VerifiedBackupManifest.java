package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.core.maintenance.RestoreRoot;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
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
   * Creates the J53 cut from a content-verified J57.3 proof and the cluster ID read from its
   * retained system-table identity row. Legacy proofs remain readable but cannot establish this
   * restore-root input.
   */
  public RestoreRoot.SourceCut restoreSourceCut(Map<String, Path> artifactPaths,
      io.etcdhbase.hbase.storage.SystemTableBinding sourceBinding) throws IOException {
    SnapshotProof proof = manifest.snapshotProof();
    if (manifest.formatVersion() != BackupManifest.SNAPSHOT_FORMAT_VERSION
        || proof == null || proof.proofVersion() != 2
        || proof.logicalFormatVersion() != SnapshotRecordArtifactWriter.FORMAT_VERSION
        || proof.ownerEpoch() == null || proof.stateVersion() == null) {
      throw new IllegalStateException(
          "backup format does not contain a source cut accepted for restore-root import");
    }
    long sourceClusterId = SnapshotRecordArtifactWriter.verifiedSourceClusterId(
        manifest, Objects.requireNonNull(artifactPaths, "artifactPaths"),
        Objects.requireNonNull(sourceBinding, "sourceBinding"));
    return new RestoreRoot.SourceCut(sourceClusterId, proof.ownerEpoch(),
        proof.stateVersion(), proof.sequence(), proof.revision(), proof.sequence(),
        proof.revision(), proof.compactRevision());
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
    BackupManifestValidator.CommonValidation common =
        BackupManifestValidator.validateCommonModel(manifest, limits);
    List<String> violations = new ArrayList<>(common.violations());
    if (manifest.tables().size() > limits.maxTables()
        || manifest.artifacts().size() > limits.maxArtifacts()) {
      return violations;
    }
    if (manifest.completion() != Completion.COMPLETE) {
      violations.add("completion:incomplete");
    }
    BackupManifestValidator.validateCompleteArtifactStates(manifest, violations);
    BackupManifestValidator.validateCompleteCoverage(manifest, violations);
    validateRequiredArtifacts(
        manifest, common.tableIds(), common.artifactIndex(), violations);
    return violations;
  }

  private static void validateRequiredArtifacts(
      BackupManifest manifest,
      Set<String> tableIds,
      BackupManifestValidator.ArtifactIndex artifactIndex,
      List<String> violations) {
    if (!manifest.referenceClosure().complete()) {
      violations.add("referenceClosure:incomplete-or-out-of-range");
    }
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
      } else if (!BackupManifestValidator.isValidIdentifier(
          artifactId, limits.maxIdentifierBytes())) {
        if (artifactId.length() > limits.maxIdentifierBytes()
            || artifactId.getBytes(StandardCharsets.UTF_8).length > limits.maxIdentifierBytes()) {
          violations.add("artifacts:content-set-id-resource-limit");
          continue;
        }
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
    int priorViolationCount = violations.size();
    long readBytes = 0;
    try (InputStream input = contentSource.open(artifact.artifactId())) {
      if (input == null) {
        violations.add("artifacts:content-unavailable");
        return;
      }
      byte[] buffer = new byte[8192];
      readBytes = readArtifactStream(input, buffer, artifact, limits, digest, violations);
      if (violations.size() > priorViolationCount) {
        return;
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

  private static long readArtifactStream(
      InputStream input,
      byte[] buffer,
      Artifact artifact,
      BackupManifestLimits limits,
      MessageDigest digest,
      List<String> violations) throws IOException {
    long readBytes = 0;
    while (true) {
      int count = input.read(buffer);
      if (count < 0) {
        return readBytes;
      }
      if (count == 0) {
        ByteRead result = readSingleByteAfterNoProgress(
            input, readBytes, artifact.byteCount(), limits, digest, violations);
        if (result == ByteRead.END_OF_STREAM) {
          return readBytes;
        }
        if (result == ByteRead.LIMIT_EXCEEDED) {
          return readBytes;
        }
        readBytes++;
        continue;
      }
      if (!fitsArtifactBudget(count, readBytes, artifact.byteCount(), limits)) {
        violations.add("artifacts:content-byte-limit-or-size-mismatch");
        return readBytes;
      }
      digest.update(buffer, 0, count);
      readBytes += count;
    }
  }

  private static ByteRead readSingleByteAfterNoProgress(
      InputStream input,
      long readBytes,
      long expectedBytes,
      BackupManifestLimits limits,
      MessageDigest digest,
      List<String> violations) throws IOException {
    int value = input.read();
    if (value < 0) {
      return ByteRead.END_OF_STREAM;
    }
    if (!fitsArtifactBudget(1, readBytes, expectedBytes, limits)) {
      violations.add("artifacts:content-byte-limit-or-size-mismatch");
      return ByteRead.LIMIT_EXCEEDED;
    }
    digest.update((byte) value);
    return ByteRead.READ;
  }

  private static boolean fitsArtifactBudget(
      long count, long readBytes, long expectedBytes, BackupManifestLimits limits) {
    return count <= limits.maxArtifactBytes() - readBytes
        && count <= expectedBytes - readBytes;
  }

  private enum ByteRead {
    READ,
    END_OF_STREAM,
    LIMIT_EXCEEDED
  }

  private static void requireExactlyOne(
      Map<ArtifactKind, Integer> counts, ArtifactKind kind, List<String> violations) {
    if (counts.getOrDefault(kind, 0) != 1) {
      violations.add("artifacts:required-kind-count");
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
