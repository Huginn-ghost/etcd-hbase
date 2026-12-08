package io.etcdhbase.admin.backup;

/** Resource ceilings applied before a manifest is accepted for content verification. */
public record BackupManifestLimits(
    int maxTables,
    int maxArtifacts,
    int maxIdentifierBytes,
    long maxArtifactBytes,
    long maxTotalArtifactBytes) {

  private static final long DEFAULT_MAX_ARTIFACT_BYTES = 1L << 40;
  private static final long DEFAULT_MAX_TOTAL_ARTIFACT_BYTES = 1L << 42;

  public BackupManifestLimits {
    if (maxTables <= 0
        || maxArtifacts <= 0
        || maxIdentifierBytes <= 0
        || maxArtifactBytes <= 0
        || maxTotalArtifactBytes <= 0
        || maxArtifactBytes > maxTotalArtifactBytes) {
      throw new IllegalArgumentException("invalid backup manifest resource limits");
    }
  }

  /**
   * Broad hard ceilings for the pure model. Deployments can supply lower limits based on their
   * declared maintenance budget; these values are not a capacity or recovery-time promise.
   */
  public static BackupManifestLimits defaults() {
    return new BackupManifestLimits(
        256, 1024, 256, DEFAULT_MAX_ARTIFACT_BYTES, DEFAULT_MAX_TOTAL_ARTIFACT_BYTES);
  }
}
