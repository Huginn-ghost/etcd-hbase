package io.etcdhbase.core.auth;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;

/** Durable admission record for one request borrowing a session identity. */
public record AuthSessionBorrow(
    ByteKey tokenDigest,
    ByteKey sessionId,
    int slotIndex,
    long slotGeneration,
    ByteKey borrowId,
    ByteKey runtimeInstanceId,
    long createdAtEpochMillis,
    State state) {
  public AuthSessionBorrow {
    requireBytes(tokenDigest, 32, "tokenDigest");
    requireBytes(sessionId, 16, "sessionId");
    requireBytes(borrowId, 16, "borrowId");
    requireBytes(runtimeInstanceId, 16, "runtimeInstanceId");
    Objects.requireNonNull(state, "state");
    if (slotIndex < 0 || slotGeneration < 1 || createdAtEpochMillis <= 0) {
      throw new IllegalArgumentException("auth session borrow is outside its valid range");
    }
  }

  public AuthSessionBorrow admitted() {
    if (state != State.PENDING) {
      throw new IllegalStateException("only a pending auth session borrow can be admitted");
    }
    return new AuthSessionBorrow(tokenDigest, sessionId, slotIndex, slotGeneration,
        borrowId, runtimeInstanceId, createdAtEpochMillis, State.ACTIVE);
  }

  public boolean matches(AuthSession session) {
    Objects.requireNonNull(session, "session");
    return tokenDigest.equals(session.tokenDigest()) && sessionId.equals(session.sessionId())
        && slotIndex == session.slotIndex() && slotGeneration == session.slotGeneration();
  }

  private static void requireBytes(ByteKey value, int length, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != length) {
      throw new IllegalArgumentException(name + " has an invalid length");
    }
  }

  public enum State {
    PENDING,
    ACTIVE
  }
}
