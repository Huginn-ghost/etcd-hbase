package io.etcdhbase.core.auth;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class AuthSessionGcCheckpointTest {
  @Test
  void sameCycleReplacementMustAdvanceExactlyOneScanPage() {
    AuthSessionGcCheckpoint current = new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(5, Optional.of(tokenDigest(10))), 3, 7);

    assertFalse(current.allowsReplacement(new AuthSessionGcCheckpoint(
        current.cursor(), 3, 8)));
    assertFalse(current.allowsReplacement(new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(5, Optional.of(tokenDigest(9))), 3, 8)));
    assertTrue(current.allowsReplacement(new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(5, Optional.of(tokenDigest(11))), 3, 8)));
    assertTrue(current.allowsReplacement(new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(6, Optional.empty()), 3, 8)));
    assertFalse(current.allowsReplacement(new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(7, Optional.empty()), 3, 8)));
  }

  @Test
  void completedCycleMustReturnToTheFirstBucket() {
    AuthSessionGcCheckpoint current = new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(5, Optional.of(tokenDigest(10))), 3, 7);

    assertTrue(current.allowsReplacement(new AuthSessionGcCheckpoint(
        AuthSessionScanCursor.firstBucket(), 4, 8)));
    assertFalse(current.allowsReplacement(new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(6, Optional.empty()), 4, 8)));
    assertFalse(current.allowsReplacement(new AuthSessionGcCheckpoint(
        AuthSessionScanCursor.firstBucket(), 5, 8)));
  }

  private static ByteKey tokenDigest(int lastByte) {
    byte[] bytes = new byte[32];
    bytes[bytes.length - 1] = (byte) lastByte;
    return ByteKey.copyOf(bytes);
  }
}
