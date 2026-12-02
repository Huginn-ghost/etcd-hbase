package io.etcdhbase.core.auth;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;
import java.util.Optional;

/** Durable liveness and fencing record for one authentication runtime instance. */
public record AuthSessionRuntimeLease(
    ByteKey runtimeInstanceId,
    long generation,
    long leaseExpiresAtEpochMillis,
    State state) {
  public AuthSessionRuntimeLease {
    Objects.requireNonNull(runtimeInstanceId, "runtimeInstanceId");
    Objects.requireNonNull(state, "state");
    if (runtimeInstanceId.length() != 16 || generation < 1
        || leaseExpiresAtEpochMillis <= 0) {
      throw new IllegalArgumentException("invalid authentication runtime lease");
    }
  }

  public static AuthSessionRuntimeLease start(ByteKey runtimeInstanceId, long expiresAt) {
    return new AuthSessionRuntimeLease(runtimeInstanceId, 1, expiresAt, State.ACTIVE);
  }

  public boolean isLiveAt(long nowEpochMillis) {
    return state == State.ACTIVE && nowEpochMillis < leaseExpiresAtEpochMillis;
  }

  public AuthSessionRuntimeLease renewed(long expiresAt) {
    if (state != State.ACTIVE || expiresAt <= leaseExpiresAtEpochMillis) {
      throw new IllegalStateException("only a live runtime lease can be extended");
    }
    return new AuthSessionRuntimeLease(runtimeInstanceId, Math.addExact(generation, 1),
        expiresAt, State.ACTIVE);
  }

  /** Returns a fence only after the expiry and caller-supplied clock-skew margin. */
  public Optional<AuthSessionRuntimeLease> fenceIfExpired(
      long nowEpochMillis, long clockSkewMarginMillis) {
    if (nowEpochMillis <= 0 || clockSkewMarginMillis < 0) {
      throw new IllegalArgumentException("runtime lease fence time is outside its range");
    }
    if (state == State.FENCED || nowEpochMillis < saturatingAdd(
        leaseExpiresAtEpochMillis, clockSkewMarginMillis)) {
      return Optional.empty();
    }
    return Optional.of(fenced());
  }

  /** Permanently fences this runtime instance so a later renewal cannot revive it. */
  public AuthSessionRuntimeLease fenced() {
    if (state == State.FENCED) return this;
    return new AuthSessionRuntimeLease(runtimeInstanceId, Math.addExact(generation, 1),
        leaseExpiresAtEpochMillis, State.FENCED);
  }

  public boolean allowsReplacement(AuthSessionRuntimeLease replacement) {
    Objects.requireNonNull(replacement, "replacement");
    if (!runtimeInstanceId.equals(replacement.runtimeInstanceId)
        || replacement.generation != generation + 1) return false;
    if (state == State.FENCED) return false;
    return replacement.state == State.FENCED
        ? replacement.leaseExpiresAtEpochMillis == leaseExpiresAtEpochMillis
        : replacement.state == State.ACTIVE
            && replacement.leaseExpiresAtEpochMillis > leaseExpiresAtEpochMillis;
  }

  public enum State {
    ACTIVE,
    FENCED
  }

  private static long saturatingAdd(long value, long increment) {
    try {
      return Math.addExact(value, increment);
    } catch (ArithmeticException overflow) {
      return Long.MAX_VALUE;
    }
  }
}
