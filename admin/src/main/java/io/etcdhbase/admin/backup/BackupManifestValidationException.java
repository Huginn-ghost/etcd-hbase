package io.etcdhbase.admin.backup;

import java.util.List;

/** Safe validation failure; violations name fields and rules but never echo manifest values. */
public final class BackupManifestValidationException extends IllegalArgumentException {
  private final List<String> violations;

  BackupManifestValidationException(List<String> violations) {
    super("backup manifest rejected: " + String.join(", ", violations));
    this.violations = List.copyOf(violations);
  }

  public List<String> violations() {
    return violations;
  }
}
