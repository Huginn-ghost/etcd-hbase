package io.etcdhbase.admin.backup;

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
    Completion completion) {

  public static final int CURRENT_FORMAT_VERSION = 1;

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
