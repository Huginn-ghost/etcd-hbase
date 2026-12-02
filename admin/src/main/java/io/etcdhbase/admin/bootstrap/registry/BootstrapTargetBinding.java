package io.etcdhbase.admin.bootstrap.registry;

import java.util.regex.Pattern;

/** The full identity used to select one bootstrap registration. */
public record BootstrapTargetBinding(
    String targetProfileId, String namespace, String tableGroupId, long generation) {
  private static final Pattern PROFILE_ID = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,63}");
  private static final Pattern NAMESPACE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");
  private static final Pattern TABLE_GROUP_ID = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,63}");

  public BootstrapTargetBinding {
    requireMatch(targetProfileId, PROFILE_ID, "target profile identifier is invalid");
    requireMatch(namespace, NAMESPACE, "target namespace is invalid");
    requireMatch(tableGroupId, TABLE_GROUP_ID, "target table group identifier is invalid");
    if (generation < 1) {
      throw new IllegalArgumentException("target generation must be positive");
    }
  }

  private static void requireMatch(String value, Pattern pattern, String message) {
    if (value == null || !pattern.matcher(value).matches()) {
      throw new IllegalArgumentException(message);
    }
  }
}
