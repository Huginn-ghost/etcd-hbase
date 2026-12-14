package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSummary;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Shared manifest field and structure rules. Operation policy and artifact I/O stay at callers. */
final class BackupManifestValidator {
  private BackupManifestValidator() {}

  static CommonValidation validateCommonModel(
      BackupManifest manifest, BackupManifestLimits limits) {
    List<String> violations = new ArrayList<>();
    validateHeaderAndCollectionLimits(manifest, limits, violations);
    if (manifest.tables().size() > limits.maxTables()
        || manifest.artifacts().size() > limits.maxArtifacts()) {
      return new CommonValidation(violations, Set.of(), ArtifactIndex.empty());
    }

    validateSourceAndProfile(manifest, limits, violations);
    validateBoundary(manifest, violations);
    validateClosure(manifest, limits, violations);
    Set<String> tableIds = validateTables(manifest, limits, violations);
    ArtifactIndex index = validateArtifacts(manifest, tableIds, limits, violations);
    validateClosureArtifactReference(manifest, index.closureArtifact(), violations);
    validateSnapshotProof(manifest, limits, violations);
    return new CommonValidation(violations, tableIds, index);
  }

  static List<String> validateForEncoding(
      BackupManifest manifest, BackupManifestLimits limits) {
    List<String> violations = new ArrayList<>();
    validateHeaderAndCollectionLimits(manifest, limits, violations);
    if (manifest.tables().size() > limits.maxTables()
        || manifest.artifacts().size() > limits.maxArtifacts()) {
      return violations;
    }
    validateSourceAndProfileIdentifiers(manifest, limits, violations);
    validateSnapshotProof(manifest, limits, violations);
    requireIdentifier(
        manifest.referenceClosure().artifactId(), "referenceClosure.artifactId", limits,
        violations);
    for (TableSummary table : manifest.tables()) {
      validateTableFields(table, limits, violations);
    }
    long totalBytes = 0;
    for (Artifact artifact : manifest.artifacts()) {
      validateArtifactMetadata(artifact, limits, violations);
      if (manifest.completion() == BackupManifest.Completion.COMPLETE
          && artifact.state() == ArtifactState.PARTIAL) {
        violations.add("artifacts:partial");
      }
      totalBytes = addArtifactBytes(artifact, totalBytes, limits, violations);
    }
    return violations;
  }

  static void validateSerializedCompletion(
      BackupManifest manifest, List<String> violations) {
    if (manifest.completion() != BackupManifest.Completion.COMPLETE) {
      return;
    }
    for (Artifact artifact : manifest.artifacts()) {
      if (artifact.state() == ArtifactState.PARTIAL) {
        violations.add("artifacts:partial");
      }
    }
  }

  static void validateCompleteArtifactStates(
      BackupManifest manifest, List<String> violations) {
    for (Artifact artifact : manifest.artifacts()) {
      if (artifact.state() == ArtifactState.PARTIAL) {
        violations.add("artifacts:partial");
      }
    }
  }

  private static void validateHeaderAndCollectionLimits(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    if (manifest.formatVersion() != BackupManifest.CURRENT_FORMAT_VERSION
        && manifest.formatVersion() != BackupManifest.SNAPSHOT_FORMAT_VERSION) {
      violations.add("formatVersion:unsupported");
    }
    if (manifest.generation() <= 0) {
      violations.add("generation:out-of-range");
    }
    if (manifest.tables().size() > limits.maxTables()) {
      violations.add("tables:resource-limit");
    }
    if (manifest.artifacts().size() > limits.maxArtifacts()) {
      violations.add("artifacts:resource-limit");
    }
  }

  private static void validateSourceAndProfile(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    validateSourceAndProfileIdentifiers(manifest, limits, violations);
    var profile = manifest.formatProfile();
    if (profile.schemaVersion() <= 0) {
      violations.add("formatProfile:out-of-range");
    }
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

  private static void validateSourceAndProfileIdentifiers(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    var source = manifest.source();
    requireIdentifier(source.trustDomainId(), "source.trustDomainId", limits, violations);
    requireIdentifier(source.clusterId(), "source.clusterId", limits, violations);
    requireIdentifier(source.tableGroupId(), "source.tableGroupId", limits, violations);

    var profile = manifest.formatProfile();
    requireIdentifier(profile.saltProfileId(), "formatProfile.saltProfileId", limits, violations);
    requireIdentifier(profile.saltStrategyId(), "formatProfile.saltStrategyId", limits, violations);
    requireIdentifier(profile.historyLayoutId(), "formatProfile.historyLayoutId", limits, violations);
  }

  private static void validateBoundary(BackupManifest manifest, List<String> violations) {
    var boundary = manifest.boundary();
    if (boundary.sequenceS() < 0 || boundary.revisionR() < 0
        || boundary.compactRevision() < 0
        || boundary.compactRevision() > boundary.revisionR()) {
      violations.add("boundary:out-of-range");
    }
  }

  private static void validateClosure(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    var closure = manifest.referenceClosure();
    requireIdentifier(closure.artifactId(), "referenceClosure.artifactId", limits, violations);
    if (closure.referenceCount() < 0) {
      violations.add("referenceClosure:incomplete-or-out-of-range");
    }
  }

  private static void validateSnapshotProof(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    SnapshotProof proof = manifest.snapshotProof();
    if (manifest.formatVersion() == BackupManifest.CURRENT_FORMAT_VERSION) {
      if (proof != null) violations.add("snapshotProof:unexpected-for-v1");
      return;
    }
    if (manifest.formatVersion() != BackupManifest.SNAPSHOT_FORMAT_VERSION) return;
    if (proof == null) {
      violations.add("snapshotProof:missing");
      return;
    }
    validateSnapshotProofCutAndPolicy(manifest, proof, violations);
    validateSnapshotDomainArtifactBindings(manifest, proof, limits, violations);
    validateSnapshotTableInventory(manifest, proof, limits, violations);
  }

  private static void validateSnapshotProofCutAndPolicy(
      BackupManifest manifest, SnapshotProof proof, List<String> violations) {
    boolean legacySnapshotProof = proof.proofVersion() == 1
        && proof.logicalFormatVersion() == SnapshotRecordArtifactWriter.LEGACY_FORMAT_VERSION
        && proof.ownerEpoch() == null && proof.stateVersion() == null;
    boolean restoreSnapshotProof = proof.proofVersion() == 2
        && proof.logicalFormatVersion() == SnapshotRecordArtifactWriter.FORMAT_VERSION
        && proof.ownerEpoch() != null && proof.ownerEpoch() >= 0
        && proof.stateVersion() != null && proof.stateVersion() > 0;
    if ((!legacySnapshotProof && !restoreSnapshotProof)
        || proof.operationId() == null
        || !proof.operationId().equals(manifest.operationId())
        || proof.generation() != manifest.generation()
        || proof.sequence() != manifest.boundary().sequenceS()
        || proof.revision() != manifest.boundary().revisionR()
        || proof.compactRevision() != manifest.boundary().compactRevision()
        || proof.auxiliaryRecordCount() < 0 || proof.eventRecordCount() < 0
        || proof.closureRecordCount() < 0
        || proof.closureRecordCount() != manifest.referenceClosure().referenceCount()
        || !Objects.equals(proof.closureArtifactId(), manifest.referenceClosure().artifactId())) {
      violations.add("snapshotProof:cut-mismatch");
    }
    List<Integer> retainedTypes = GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES
        .stream().map(io.etcdhbase.core.commit.SystemRecordType::id).toList();
    if (!retainedTypes.equals(proof.retainedSystemRecordTypeIds())) {
      violations.add("snapshotProof:retention-policy-mismatch");
    }
    requireSha256(proof.closureDigestSha256(), "snapshotProof.closureDigestSha256", violations);
    requireSha256(proof.sanitizedControlStateSha256(),
        "snapshotProof.sanitizedControlStateSha256", violations);
  }

  private static void validateSnapshotDomainArtifactBindings(
      BackupManifest manifest, SnapshotProof proof, BackupManifestLimits limits,
      List<String> violations) {
    requireIdentifier(proof.auxiliaryArtifactId(), "snapshotProof.auxiliaryArtifactId", limits,
        violations);
    requireIdentifier(proof.eventArtifactId(), "snapshotProof.eventArtifactId", limits,
        violations);
    requireIdentifier(proof.closureArtifactId(), "snapshotProof.closureArtifactId", limits,
        violations);
    requireDomainArtifact(manifest, proof.auxiliaryArtifactId(), ArtifactKind.AUXILIARY_DATA,
        "snapshotProof:auxiliary-artifact-mismatch", violations);
    requireDomainArtifact(manifest, proof.eventArtifactId(), ArtifactKind.EVENT_DATA,
        "snapshotProof:event-artifact-mismatch", violations);
    requireDomainArtifact(manifest, proof.closureArtifactId(), ArtifactKind.REFERENCE_CLOSURE,
        "snapshotProof:closure-artifact-mismatch", violations);
  }

  private static void validateSnapshotTableInventory(
      BackupManifest manifest, SnapshotProof proof, BackupManifestLimits limits,
      List<String> violations) {
    if (proof.tables().size() > limits.maxTables()) {
      violations.add("snapshotProof:table-resource-limit");
      return;
    }
    if (proof.tables().size() != manifest.tables().size()) {
      violations.add("snapshotProof:table-inventory-mismatch");
    }
    Map<String, TableSummary> summaries = new HashMap<>();
    manifest.tables().forEach(table -> summaries.put(table.tableId(), table));
    Set<String> seen = new HashSet<>();
    for (TableSnapshotProof tableProof : proof.tables()) {
      validateSnapshotTableProof(manifest, tableProof, summaries, seen, limits, violations);
    }
    if (!seen.equals(summaries.keySet())) violations.add("snapshotProof:table-inventory-mismatch");
  }

  private static void validateSnapshotTableProof(
      BackupManifest manifest, TableSnapshotProof tableProof,
      Map<String, TableSummary> summaries, Set<String> seen,
      BackupManifestLimits limits, List<String> violations) {
    if (tableProof == null) {
      violations.add("snapshotProof:table-missing");
      return;
    }
    validateSnapshotTableFields(tableProof, limits, violations);
    validateSnapshotTableCounts(tableProof, violations);
    if (!seen.add(tableProof.tableId())) violations.add("snapshotProof:duplicate-table");
    validateTableSummary(tableProof, summaries, violations);
    validateTableArtifactBinding(manifest, tableProof, violations);
    validateSnapshotName(manifest, tableProof, violations);
  }

  private static void validateSnapshotTableFields(
      TableSnapshotProof tableProof, BackupManifestLimits limits, List<String> violations) {
    requireIdentifier(tableProof.tableId(), "snapshotProof.tables.tableId", limits, violations);
    requireIdentifier(tableProof.physicalName(), "snapshotProof.tables.physicalName", limits,
        violations);
    requireIdentifier(tableProof.snapshotName(), "snapshotProof.tables.snapshotName", limits,
        violations);
    requireIdentifier(tableProof.tableArtifactId(), "snapshotProof.tables.tableArtifactId", limits,
        violations);
    requireSha256(tableProof.descriptorSha256(), "snapshotProof.tables.descriptorSha256",
        violations);
    requireSha256(tableProof.exportTreeSha256(), "snapshotProof.tables.exportTreeSha256",
        violations);
    requireSha256(tableProof.tableArtifactSha256(), "snapshotProof.tables.tableArtifactSha256",
        violations);
  }

  private static void validateSnapshotTableCounts(
      TableSnapshotProof tableProof, List<String> violations) {
    if (tableProof.recordCount() < 0 || tableProof.cellCount() < 0) {
      violations.add("snapshotProof:table-record-count-invalid");
    }
    if (tableProof.exportByteCount() <= 0 || tableProof.exportFileCount() <= 0) {
      violations.add("snapshotProof:export-summary-invalid");
    }
  }

  private static void validateTableSummary(
      TableSnapshotProof tableProof, Map<String, TableSummary> summaries,
      List<String> violations) {
    TableSummary summary = summaries.get(tableProof.tableId());
    if (summary == null || !Objects.equals(summary.physicalName(), tableProof.physicalName())
        || !Objects.equals(summary.descriptorSha256(), tableProof.descriptorSha256())) {
      violations.add("snapshotProof:table-summary-mismatch");
    }
  }

  private static void validateTableArtifactBinding(
      BackupManifest manifest, TableSnapshotProof tableProof, List<String> violations) {
    Artifact artifact = manifest.artifacts().stream()
        .filter(candidate -> Objects.equals(candidate.artifactId(), tableProof.tableArtifactId()))
        .findFirst().orElse(null);
    if (artifact == null || artifact.kind() != ArtifactKind.TABLE_DATA
        || !Objects.equals(artifact.tableId(), tableProof.tableId())
        || artifact.state() != ArtifactState.SEALED
        || !Objects.equals(artifact.sha256(), tableProof.tableArtifactSha256())) {
      violations.add("snapshotProof:table-artifact-mismatch");
    }
  }

  private static void validateSnapshotName(
      BackupManifest manifest, TableSnapshotProof tableProof, List<String> violations) {
    try {
      String expected = HBaseSnapshotExporter.snapshotName(manifest.operationId(),
          manifest.generation(), tableProof.tableId());
      if (!expected.equals(tableProof.snapshotName())) {
        violations.add("snapshotProof:snapshot-name-mismatch");
      }
    } catch (RuntimeException invalid) {
      violations.add("snapshotProof:snapshot-name-invalid");
    }
  }

  private static void requireDomainArtifact(BackupManifest manifest, String artifactId,
      ArtifactKind kind, String violation, List<String> violations) {
    long matches = manifest.artifacts().stream().filter(artifact ->
        Objects.equals(artifact.artifactId(), artifactId) && artifact.kind() == kind
            && artifact.state() == ArtifactState.SEALED && artifact.sha256() != null).count();
    if (matches != 1) violations.add(violation);
  }

  private static Set<String> validateTables(
      BackupManifest manifest, BackupManifestLimits limits, List<String> violations) {
    if (manifest.tables().isEmpty()) {
      violations.add("tables:missing");
    }
    Set<String> tableIds = new HashSet<>();
    Set<String> physicalNames = new HashSet<>();
    for (TableSummary table : manifest.tables()) {
      validateTableFields(table, limits, violations);
      if (table.schemaVersion() <= 0 || table.profileVersion() <= 0) {
        violations.add("tables:schema-or-profile-version-out-of-range");
      }
      if (!tableIds.add(table.tableId())) {
        violations.add("tables:duplicate-id");
      }
      if (!physicalNames.add(table.physicalName())) {
        violations.add("tables:duplicate-physical-name");
      }
    }
    return tableIds;
  }

  private static void validateTableFields(
      TableSummary table, BackupManifestLimits limits, List<String> violations) {
    requireIdentifier(table.tableId(), "tables.tableId", limits, violations);
    requireIdentifier(table.physicalName(), "tables.physicalName", limits, violations);
    requireSha256(table.descriptorSha256(), "tables.descriptorSha256", violations);
  }

  private static ArtifactIndex validateArtifacts(
      BackupManifest manifest,
      Set<String> tableIds,
      BackupManifestLimits limits,
      List<String> violations) {
    Map<String, Integer> tableCounts = new HashMap<>();
    Map<ArtifactKind, Integer> otherCounts = new HashMap<>();
    Set<String> artifactIds = new HashSet<>();
    long totalBytes = 0;
    Artifact closureArtifact = null;
    for (Artifact artifact : manifest.artifacts()) {
      validateArtifactMetadata(artifact, limits, violations);
      if (!artifactIds.add(artifact.artifactId())) {
        violations.add("artifacts:duplicate-id");
      }
      totalBytes = addArtifactBytes(artifact, totalBytes, limits, violations);
      if (artifact.kind() == null || artifact.state() == null) {
        continue;
      }
      if (artifact.kind() == ArtifactKind.TABLE_DATA) {
        indexTableArtifact(artifact, tableIds, tableCounts, violations);
      } else {
        otherCounts.merge(artifact.kind(), 1, Integer::sum);
        if (artifact.kind() == ArtifactKind.REFERENCE_CLOSURE && closureArtifact == null) {
          closureArtifact = artifact;
        }
      }
    }
    return new ArtifactIndex(tableCounts, otherCounts, closureArtifact);
  }

  private static long addArtifactBytes(
      Artifact artifact, long totalBytes, BackupManifestLimits limits, List<String> violations) {
    if (artifact.byteCount() < 0 || artifact.byteCount() > limits.maxArtifactBytes()) {
      return totalBytes;
    }
    if (totalBytes > limits.maxTotalArtifactBytes() - artifact.byteCount()) {
      violations.add("artifacts:total-byte-limit");
      return totalBytes;
    }
    return totalBytes + artifact.byteCount();
  }

  private static void indexTableArtifact(
      Artifact artifact,
      Set<String> tableIds,
      Map<String, Integer> tableCounts,
      List<String> violations) {
    if (tableIds.contains(artifact.tableId())) {
      tableCounts.merge(artifact.tableId(), 1, Integer::sum);
    } else if (artifact.tableId() != null) {
      violations.add("artifacts:unknown-table-id");
    }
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

  private static void validateClosureArtifactReference(
      BackupManifest manifest, Artifact closureArtifact, List<String> violations) {
    if (closureArtifact != null
        && !Objects.equals(
            manifest.referenceClosure().artifactId(), closureArtifact.artifactId())) {
      violations.add("referenceClosure:artifact-mismatch");
    }
  }

  static void validatePlanCoverage(BackupManifest manifest, List<String> violations) {
    var boundary = manifest.boundary();
    var coverage = manifest.coverage();
    if (!isValidBoundary(boundary)
        || !isWithinAuxiliaryBoundary(boundary, coverage)
        || (coverage.auxiliaryComplete() && !auxiliaryCoverageMatches(boundary, coverage))
        || !isWithinEventBoundary(boundary, coverage)
        || (coverage.eventsContiguous() && !eventCoverageMatches(boundary, coverage))) {
      violations.add("coverage:out-of-boundary");
    }
  }

  static void validateCompleteCoverage(BackupManifest manifest, List<String> violations) {
    var boundary = manifest.boundary();
    var coverage = manifest.coverage();
    if (!isValidCompleteBoundary(boundary)
        || !coverage.auxiliaryComplete()
        || !isWithinAuxiliaryBoundary(boundary, coverage)
        || !auxiliaryCoverageMatches(boundary, coverage)
        || !coverage.eventsContiguous()
        || !isWithinEventBoundary(boundary, coverage)
        || !eventCoverageMatches(boundary, coverage)) {
      violations.add("coverage:incomplete-or-out-of-boundary");
    }
  }

  private static boolean isValidBoundary(BackupManifest.Boundary boundary) {
    return boundary.sequenceS() >= 0
        && boundary.revisionR() >= 0
        && boundary.compactRevision() >= 0
        && boundary.compactRevision() <= boundary.revisionR();
  }

  private static boolean isValidCompleteBoundary(BackupManifest.Boundary boundary) {
    return isValidBoundary(boundary) && boundary.revisionR() > 0;
  }

  private static boolean isWithinAuxiliaryBoundary(
      BackupManifest.Boundary boundary, BackupManifest.Coverage coverage) {
    return coverage.auxiliaryThroughSequence() >= 0
        && coverage.auxiliaryThroughSequence() <= boundary.sequenceS();
  }

  private static boolean auxiliaryCoverageMatches(
      BackupManifest.Boundary boundary, BackupManifest.Coverage coverage) {
    return coverage.auxiliaryThroughSequence() == boundary.sequenceS();
  }

  private static boolean isWithinEventBoundary(
      BackupManifest.Boundary boundary, BackupManifest.Coverage coverage) {
    return coverage.eventFromRevisionExclusive() >= 0
        && coverage.eventFromRevisionExclusive() <= coverage.eventThroughRevisionInclusive()
        && coverage.eventThroughRevisionInclusive() <= boundary.revisionR()
        && coverage.eventThroughSequence() >= 0
        && coverage.eventThroughSequence() <= boundary.sequenceS();
  }

  private static boolean eventCoverageMatches(
      BackupManifest.Boundary boundary, BackupManifest.Coverage coverage) {
    return coverage.eventFromRevisionExclusive() == eventCoverageStartExclusive(boundary)
        && coverage.eventThroughRevisionInclusive() == boundary.revisionR()
        && coverage.eventThroughSequence() == boundary.sequenceS();
  }

  private static long eventCoverageStartExclusive(BackupManifest.Boundary boundary) {
    long compactRevision = boundary.compactRevision();
    // The compact boundary event remains replayable; at C=0, revisions start above zero.
    return compactRevision == 0 ? 0 : compactRevision - 1;
  }

  static void requireIdentifier(
      String value, String field, BackupManifestLimits limits, List<String> violations) {
    if (!isValidIdentifier(value, limits.maxIdentifierBytes())) {
      violations.add(
          field + (value != null
                  && hasExcessiveUtf8Length(value, limits.maxIdentifierBytes())
              ? ":resource-limit"
              : ":missing-or-invalid"));
    }
  }

  static boolean isValidIdentifier(String value, int maxBytes) {
    return value != null
        && value.length() <= maxBytes
        && !value.isBlank()
        && value.equals(value.trim())
        && StandardCharsets.UTF_8.newEncoder().canEncode(value)
        && value.getBytes(StandardCharsets.UTF_8).length <= maxBytes;
  }

  private static boolean hasExcessiveUtf8Length(String value, int maxBytes) {
    return value.length() > maxBytes
        || (StandardCharsets.UTF_8.newEncoder().canEncode(value)
            && value.getBytes(StandardCharsets.UTF_8).length > maxBytes);
  }

  static void requireSha256(String value, String field, List<String> violations) {
    if (value == null || value.length() != 64 || !value.matches("[0-9a-f]{64}")) {
      violations.add(field + ":invalid-sha256");
    }
  }

  record ArtifactIndex(
      Map<String, Integer> tableArtifactCounts,
      Map<ArtifactKind, Integer> otherArtifactCounts,
      Artifact closureArtifact) {
    static ArtifactIndex empty() {
      return new ArtifactIndex(Map.of(), Map.of(), null);
    }
  }

  record CommonValidation(
      List<String> violations, Set<String> tableIds, ArtifactIndex artifactIndex) {}
}
