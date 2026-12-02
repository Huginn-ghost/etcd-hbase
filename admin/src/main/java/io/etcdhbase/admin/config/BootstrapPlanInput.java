package io.etcdhbase.admin.config;

/** Strict, versioned input for an offline bootstrap plan. */
public record BootstrapPlanInput(int schemaVersion, String requestId, long generation) {
  public static final int CURRENT_SCHEMA_VERSION = 1;

  public BootstrapPlanInput {
    if (schemaVersion != CURRENT_SCHEMA_VERSION) {
      throw new IllegalArgumentException("unsupported bootstrap input schema version");
    }
    if (requestId == null || !requestId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")) {
      throw new IllegalArgumentException(
          "bootstrap request identifier must be a bounded identifier");
    }
    if (generation < 1) {
      throw new IllegalArgumentException("bootstrap generation must be positive");
    }
  }

  @Override
  public String toString() {
    return "BootstrapPlanInput[schemaVersion="
        + schemaVersion
        + ", requestId=<redacted>, generation="
        + generation
        + "]";
  }
}
