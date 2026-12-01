package io.etcdhbase.core.auth;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;
import java.util.Optional;

/** Exclusive position in one salted authentication-session bucket. */
public record AuthSessionScanCursor(int bucket, Optional<ByteKey> afterTokenDigest) {
  public AuthSessionScanCursor {
    Objects.requireNonNull(afterTokenDigest, "afterTokenDigest");
    if (bucket < 0 || bucket >= 65_536) {
      throw new IllegalArgumentException("session scan bucket is outside its supported range");
    }
    afterTokenDigest.ifPresent(digest -> {
      if (digest.length() != 32) {
        throw new IllegalArgumentException("session scan cursor must contain a token digest");
      }
    });
  }

  public static AuthSessionScanCursor firstBucket() {
    return new AuthSessionScanCursor(0, Optional.empty());
  }
}
