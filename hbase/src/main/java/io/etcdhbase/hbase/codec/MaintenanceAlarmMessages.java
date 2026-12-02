package io.etcdhbase.hbase.codec;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Stable, compact encoding for the single durable record retained per alarm type. */
public final class MaintenanceAlarmMessages {
  private static final int MAGIC = 0x4d414c4d;
  private static final int FORMAT_VERSION = 1;
  private static final int HEADER_BYTES = Integer.BYTES + 1 + 1 + Long.BYTES + 1;
  private static final int MAX_ENCODED_BYTES = HEADER_BYTES
      + MaintenanceAlarm.MAX_EVIDENCE_SOURCE_BYTES + MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES;

  private MaintenanceAlarmMessages() {}

  public static byte[] encode(MaintenanceAlarm alarm) {
    Objects.requireNonNull(alarm, "alarm");
    byte[] source = alarm.evidenceSource().getBytes(StandardCharsets.US_ASCII);
    int encodedBytes = HEADER_BYTES + source.length + MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES;
    return ByteBuffer.allocate(encodedBytes)
        .putInt(MAGIC)
        .put((byte) FORMAT_VERSION)
        .put((byte) alarm.type().storageCode())
        .putLong(alarm.detectedAtEpochMillis())
        .put((byte) source.length)
        .put(source)
        .put(alarm.evidenceFingerprint().bytes())
        .array();
  }

  public static MaintenanceAlarm decode(byte[] encoded) {
    Objects.requireNonNull(encoded, "encoded");
    if (encoded.length < HEADER_BYTES + MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES
        || encoded.length > MAX_ENCODED_BYTES) {
      throw invalid();
    }
    try {
      ByteBuffer input = ByteBuffer.wrap(encoded);
      if (input.getInt() != MAGIC || Byte.toUnsignedInt(input.get()) != FORMAT_VERSION) {
        throw invalid();
      }
      MaintenanceAlarm.Type type =
          MaintenanceAlarm.Type.fromStorageCode(Byte.toUnsignedInt(input.get()));
      long detectedAt = input.getLong();
      int sourceLength = Byte.toUnsignedInt(input.get());
      if (sourceLength < 1 || sourceLength > MaintenanceAlarm.MAX_EVIDENCE_SOURCE_BYTES
          || input.remaining() != sourceLength + MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES) {
        throw invalid();
      }
      byte[] sourceBytes = new byte[sourceLength];
      input.get(sourceBytes);
      for (byte sourceByte : sourceBytes) {
        if (sourceByte < 0 || sourceByte > 0x7f) throw invalid();
      }
      String source = new String(sourceBytes, StandardCharsets.US_ASCII);
      byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
      input.get(fingerprint);
      return new MaintenanceAlarm(type, source, ByteKey.copyOf(fingerprint), detectedAt);
    } catch (RuntimeException malformed) {
      if (malformed.getMessage() != null
          && malformed.getMessage().equals("invalid maintenance alarm record")) {
        throw malformed;
      }
      throw new IllegalArgumentException("invalid maintenance alarm record", malformed);
    }
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("invalid maintenance alarm record");
  }
}
