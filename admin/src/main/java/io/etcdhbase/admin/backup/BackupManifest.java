package io.etcdhbase.admin.backup;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Untrusted, versioned description of one backup operation.
 *
 * <p>The completion marker is a producer claim. Recovery code must first obtain a
 * {@link VerifiedBackupManifest} by verifying every declared artifact; this value alone is never
 * proof that a backup is complete or recoverable. The model deliberately has no fields for
 * credentials, auth-control sessions/tokens, keys, or backend secrets.
 */
public record BackupManifest(
    int formatVersion,
    UUID operationId,
    SourceIdentity source,
    long generation,
    FormatProfile formatProfile,
    Boundary boundary,
    Coverage coverage,
    ReferenceClosure referenceClosure,
    List<TableSummary> tables,
    List<Artifact> artifacts,
    Completion completion,
    @JsonProperty(required = false) @JsonInclude(JsonInclude.Include.NON_NULL)
        SnapshotProof snapshotProof) {

  public static final int CURRENT_FORMAT_VERSION = 1;
  public static final int SNAPSHOT_FORMAT_VERSION = 2;

  /** Source-compatible constructor for the published J57.1 manifest v1 contract. */
  public BackupManifest(int formatVersion, UUID operationId, SourceIdentity source, long generation,
      FormatProfile formatProfile, Boundary boundary, Coverage coverage,
      ReferenceClosure referenceClosure, List<TableSummary> tables, List<Artifact> artifacts,
      Completion completion) {
    this(formatVersion, operationId, source, generation, formatProfile, boundary, coverage,
        referenceClosure, tables, artifacts, completion, null);
  }

  public BackupManifest {
    Objects.requireNonNull(operationId, "operationId");
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(formatProfile, "formatProfile");
    Objects.requireNonNull(boundary, "boundary");
    Objects.requireNonNull(coverage, "coverage");
    Objects.requireNonNull(referenceClosure, "referenceClosure");
    tables = List.copyOf(Objects.requireNonNull(tables, "tables"));
    artifacts = List.copyOf(Objects.requireNonNull(artifacts, "artifacts"));
    Objects.requireNonNull(completion, "completion");
  }

  /** Stable source identifiers; no connection credentials or credential references are stored. */
  public record SourceIdentity(String trustDomainId, String clusterId, String tableGroupId) {}

  /**
   * Non-secret schema and storage profile identifiers plus the salt parameters needed to identify
   * the encoding. This is descriptive metadata, not a schema compatibility proof.
   */
  public record FormatProfile(
      int schemaVersion,
      String saltProfileId,
      String saltStrategyId,
      int saltEncodingVersion,
      int saltBucketCount,
      int saltWidthBytes,
      String historyLayoutId) {}

  /** Declared source boundary. Values do not prove that writers were fenced or drained. */
  public record Boundary(long sequenceS, long revisionR, long compactRevision) {}

  /**
   * Declared auxiliary and event coverage. A complete manifest must cover the declared S/R
   * boundary and the retained compact-boundary event through R. The exclusive event start is
   * {@code max(0, compactRevision - 1)}, so revision C remains in the covered interval.
   */
  public record Coverage(
      boolean auxiliaryComplete,
      long auxiliaryThroughSequence,
      boolean eventsContiguous,
      long eventFromRevisionExclusive,
      long eventThroughRevisionInclusive,
      long eventThroughSequence) {}

  /** The closure artifact must be complete and is independently digest-verified. */
  public record ReferenceClosure(String artifactId, long referenceCount, boolean complete) {}

  /** Versioned proof binding one J57.2 cut to the exported snapshots and logical artifacts. */
  public record SnapshotProof(
      int proofVersion,
      int logicalFormatVersion,
      UUID operationId,
      long generation,
      @JsonProperty(required = false) @JsonInclude(JsonInclude.Include.NON_NULL)
          Long ownerEpoch,
      @JsonProperty(required = false) @JsonInclude(JsonInclude.Include.NON_NULL)
          Long stateVersion,
      long sequence,
      long revision,
      long compactRevision,
      long closureRecordCount,
      String closureDigestSha256,
      String sanitizedControlStateSha256,
      String auxiliaryArtifactId,
      long auxiliaryRecordCount,
      String eventArtifactId,
      long eventRecordCount,
      String closureArtifactId,
      List<Integer> retainedSystemRecordTypeIds,
      List<TableSnapshotProof> tables) {
    public SnapshotProof {
      retainedSystemRecordTypeIds = List.copyOf(Objects.requireNonNull(
          retainedSystemRecordTypeIds, "retainedSystemRecordTypeIds"));
      tables = List.copyOf(Objects.requireNonNull(tables, "tables"));
    }
  }

  /** HBase ExportSnapshot evidence and its corresponding logical TABLE_DATA artifact. */
  public record TableSnapshotProof(
      String tableId,
      String physicalName,
      String descriptorSha256,
      String snapshotName,
      String exportTreeSha256,
      String tableArtifactId,
      String tableArtifactSha256,
      long recordCount,
      long cellCount,
      long exportByteCount,
      int exportFileCount) {}

  /** Physical table and immutable descriptor summary for one table in the source table group. */
  public record TableSummary(
      String tableId,
      String physicalName,
      int schemaVersion,
      int profileVersion,
      String descriptorSha256) {}

  /**
   * Artifact metadata. {@code PARTIAL} is an explicit non-recoverable state; {@code SEALED} is
   * still only a claim until the content is streamed and checked against its size and digest.
   */
  public record Artifact(
      String artifactId,
      ArtifactKind kind,
      String tableId,
      long byteCount,
      String sha256,
      ArtifactState state) {}

  public enum ArtifactKind {
    TABLE_DATA,
    AUXILIARY_DATA,
    EVENT_DATA,
    REFERENCE_CLOSURE
  }

  public enum ArtifactState {
    PARTIAL,
    SEALED
  }

  public enum Completion {
    INCOMPLETE,
    COMPLETE
  }
}
