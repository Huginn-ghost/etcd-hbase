package io.etcdhbase.core.schema;

import java.util.Objects;
import java.util.OptionalInt;
import java.util.regex.Pattern;

/** A producer-owned capability name and the minimum consumer versions compatible with it. */
public record SchemaCapability(
    String id, int minimumReaderVersion, OptionalInt minimumWriterVersion) {
  private static final Pattern CAPABILITY_ID =
      Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");

  public SchemaCapability {
    requireCapabilityId(id);
    requirePositive(minimumReaderVersion, "minimumReaderVersion");
    Objects.requireNonNull(minimumWriterVersion, "minimumWriterVersion");
    if (minimumWriterVersion.isPresent()) {
      requirePositive(minimumWriterVersion.getAsInt(), "minimumWriterVersion");
    }
  }

  static boolean isCapabilityId(String id) {
    return id != null && CAPABILITY_ID.matcher(id).matches();
  }

  private static void requireCapabilityId(String id) {
    if (!isCapabilityId(id)) {
      throw new IllegalArgumentException("capability id must be a bounded identifier");
    }
  }

  private static void requirePositive(int version, String field) {
    if (version < 1) {
      throw new IllegalArgumentException(field + " must be positive");
    }
  }
}
