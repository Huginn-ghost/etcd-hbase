package io.etcdhbase.core.membership;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;

/** One immutable table-group alarm with a stable source code and fixed-width evidence digest. */
public record MaintenanceAlarm(Type type, String evidenceSource, ByteKey evidenceFingerprint,
    long detectedAtEpochMillis) {
  public static final int EVIDENCE_FINGERPRINT_BYTES = 32;
  public static final int MAX_EVIDENCE_SOURCE_BYTES = 64;

  public MaintenanceAlarm {
    Objects.requireNonNull(type, "type");
    Objects.requireNonNull(evidenceSource, "evidenceSource");
    Objects.requireNonNull(evidenceFingerprint, "evidenceFingerprint");
    if (evidenceSource.length() > MAX_EVIDENCE_SOURCE_BYTES
        || !evidenceSource.matches("[a-z0-9][a-z0-9._-]{0,63}")
        || evidenceFingerprint.length() != EVIDENCE_FINGERPRINT_BYTES
        || detectedAtEpochMillis < 0) {
      throw new IllegalArgumentException("invalid maintenance alarm evidence");
    }
  }

  public enum Type {
    NOSPACE(1),
    CORRUPT(2);

    private final int storageCode;

    Type(int storageCode) {
      this.storageCode = storageCode;
    }

    public int storageCode() {
      return storageCode;
    }

    public static Type fromStorageCode(int storageCode) {
      for (Type type : values()) {
        if (type.storageCode == storageCode) return type;
      }
      throw new IllegalArgumentException("unknown maintenance alarm type");
    }
  }
}
