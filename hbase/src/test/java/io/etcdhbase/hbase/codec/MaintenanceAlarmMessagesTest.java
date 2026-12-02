package io.etcdhbase.hbase.codec;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class MaintenanceAlarmMessagesTest {
  @Test
  void alarmTypeCodesAreStable() {
    assertEquals(1, MaintenanceAlarm.Type.NOSPACE.storageCode());
    assertEquals(2, MaintenanceAlarm.Type.CORRUPT.storageCode());
    assertEquals(MaintenanceAlarm.Type.NOSPACE, MaintenanceAlarm.Type.fromStorageCode(1));
    assertEquals(MaintenanceAlarm.Type.CORRUPT, MaintenanceAlarm.Type.fromStorageCode(2));
  }

  @Test
  void roundTripsBoundedAlarmEvidence() {
    var alarm = new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT,
        "hbase.materialization.row-fence.digest", fingerprint(), 1234);

    byte[] encoded = MaintenanceAlarmMessages.encode(alarm);
    assertEquals(alarm, MaintenanceAlarmMessages.decode(encoded));
    assertEquals(4 + 1 + 1 + Long.BYTES + 1
        + alarm.evidenceSource().length() + MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES,
        encoded.length);
  }

  @Test
  void acceptsTheMaximumBoundedSourceAndRejectsOversizedOrUnknownRecords() {
    var alarm = new MaintenanceAlarm(MaintenanceAlarm.Type.NOSPACE,
        "a".repeat(MaintenanceAlarm.MAX_EVIDENCE_SOURCE_BYTES), fingerprint(), 0);
    byte[] encoded = MaintenanceAlarmMessages.encode(alarm);
    assertEquals(alarm, MaintenanceAlarmMessages.decode(encoded));

    assertThrows(IllegalArgumentException.class,
        () -> MaintenanceAlarmMessages.decode(Arrays.copyOf(encoded, encoded.length + 1)));
    byte[] unknownVersion = encoded.clone();
    unknownVersion[4] = 2;
    assertThrows(IllegalArgumentException.class,
        () -> MaintenanceAlarmMessages.decode(unknownVersion));
    byte[] unknownType = encoded.clone();
    unknownType[5] = 3;
    assertThrows(IllegalArgumentException.class,
        () -> MaintenanceAlarmMessages.decode(unknownType));
    assertThrows(IllegalArgumentException.class,
        () -> MaintenanceAlarmMessages.decode(Arrays.copyOf(encoded, encoded.length - 1)));
  }

  @Test
  void copiesEvidenceFingerprintAtBothBoundaries() {
    byte[] input = fingerprint().bytes();
    var alarm = new MaintenanceAlarm(MaintenanceAlarm.Type.NOSPACE, "test.fixture",
        ByteKey.copyOf(input), 0);
    input[0] = 99;
    assertArrayEquals(new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES],
        MaintenanceAlarmMessages.decode(MaintenanceAlarmMessages.encode(alarm))
            .evidenceFingerprint().bytes());
  }

  private static ByteKey fingerprint() {
    return ByteKey.copyOf(new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES]);
  }
}
