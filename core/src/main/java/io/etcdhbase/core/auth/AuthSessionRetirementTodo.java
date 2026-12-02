package io.etcdhbase.core.auth;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/** Durable, resumable proof that one exact session can be retired and its slot released. */
public record AuthSessionRetirementTodo(
    ByteKey tokenDigest,
    ByteKey sessionId,
    int slotIndex,
    long slotGeneration,
    int borrowProtocolVersion,
    AuthSession.Status terminalStatus,
    Phase phase,
    Optional<ByteKey> afterBorrowId,
    boolean activeBorrowSeen) {
  public AuthSessionRetirementTodo {
    requireBytes(tokenDigest, 32, "tokenDigest");
    requireBytes(sessionId, 16, "sessionId");
    Objects.requireNonNull(terminalStatus, "terminalStatus");
    Objects.requireNonNull(phase, "phase");
    Objects.requireNonNull(afterBorrowId, "afterBorrowId");
    afterBorrowId.ifPresent(value -> requireBytes(value, 16, "afterBorrowId"));
    if (slotIndex < 0 || slotGeneration < 1
        || borrowProtocolVersion < 0
        || borrowProtocolVersion > AuthSession.DURABLE_BORROW_PROTOCOL_VERSION
        || terminalStatus != AuthSession.Status.REVOKED
            && terminalStatus != AuthSession.Status.EXPIRED
        || phase != Phase.SCANNING_BORROWS
            && (afterBorrowId.isPresent() || activeBorrowSeen)) {
      throw new IllegalArgumentException("invalid auth session retirement todo");
    }
  }

  public static AuthSessionRetirementTodo start(
      AuthSession session, AuthSession.Status terminalStatus) {
    Objects.requireNonNull(session, "session");
    return new AuthSessionRetirementTodo(session.tokenDigest(), session.sessionId(),
        session.slotIndex(), session.slotGeneration(), session.borrowProtocolVersion(),
        terminalStatus, Phase.PREPARED, Optional.empty(), false);
  }

  public boolean matches(AuthSession session) {
    Objects.requireNonNull(session, "session");
    return tokenDigest.equals(session.tokenDigest()) && sessionId.equals(session.sessionId())
        && slotIndex == session.slotIndex() && slotGeneration == session.slotGeneration()
        && borrowProtocolVersion == session.borrowProtocolVersion();
  }

  public boolean allowsReplacement(AuthSessionRetirementTodo replacement) {
    Objects.requireNonNull(replacement, "replacement");
    if (!tokenDigest.equals(replacement.tokenDigest) || !sessionId.equals(replacement.sessionId)
        || slotIndex != replacement.slotIndex || slotGeneration != replacement.slotGeneration
        || borrowProtocolVersion != replacement.borrowProtocolVersion) return false;
    boolean terminalStatusChanged = terminalStatus != replacement.terminalStatus;
    if (terminalStatusChanged && (phase == Phase.TOMBSTONED || replacement.phase != phase)) {
      return false;
    }
    boolean phaseAllowed = switch (phase) {
      case PREPARED -> replacement.phase == Phase.WAITING_FOR_RUNTIME_FENCE
          || replacement.phase == Phase.SCANNING_BORROWS
          || terminalStatusChanged && replacement.phase == Phase.PREPARED;
      case WAITING_FOR_RUNTIME_FENCE -> replacement.phase == Phase.WAITING_FOR_RUNTIME_FENCE
          || replacement.phase == Phase.SCANNING_BORROWS;
      case SCANNING_BORROWS -> replacement.phase == Phase.SCANNING_BORROWS
          || replacement.phase == Phase.WAITING_FOR_BORROWS
          || replacement.phase == Phase.BORROWS_DRAINED;
      case WAITING_FOR_BORROWS -> replacement.phase == Phase.SCANNING_BORROWS
          || terminalStatusChanged && replacement.phase == Phase.WAITING_FOR_BORROWS;
      case BORROWS_DRAINED -> replacement.phase == Phase.TOMBSTONED
          || terminalStatusChanged && replacement.phase == Phase.BORROWS_DRAINED;
      case TOMBSTONED -> replacement.phase == Phase.TOMBSTONED;
    };
    if (!phaseAllowed) return false;
    if (phase == Phase.SCANNING_BORROWS && replacement.phase == Phase.SCANNING_BORROWS) {
      if (activeBorrowSeen && !replacement.activeBorrowSeen) return false;
      return cursorNotBehind(afterBorrowId, replacement.afterBorrowId);
    }
    return true;
  }

  /** Reconciles the todo with a terminal state already committed to its session row. */
  public AuthSessionRetirementTodo withTerminalStatus(AuthSession.Status replacement) {
    if (phase == Phase.TOMBSTONED) {
      throw new IllegalStateException("tombstoned retirement todo cannot change terminal status");
    }
    return new AuthSessionRetirementTodo(tokenDigest, sessionId, slotIndex, slotGeneration,
        borrowProtocolVersion, replacement, phase, afterBorrowId, activeBorrowSeen);
  }

  public AuthSessionRetirementTodo withPhase(Phase replacement) {
    return new AuthSessionRetirementTodo(tokenDigest, sessionId, slotIndex, slotGeneration,
        borrowProtocolVersion, terminalStatus, replacement, Optional.empty(), false);
  }

  public AuthSessionRetirementTodo withBorrowProgress(
      Optional<ByteKey> after, boolean sawActiveBorrow) {
    return new AuthSessionRetirementTodo(tokenDigest, sessionId, slotIndex, slotGeneration,
        borrowProtocolVersion, terminalStatus, Phase.SCANNING_BORROWS, after,
        sawActiveBorrow);
  }

  public enum Phase {
    PREPARED,
    WAITING_FOR_RUNTIME_FENCE,
    SCANNING_BORROWS,
    WAITING_FOR_BORROWS,
    BORROWS_DRAINED,
    TOMBSTONED
  }

  private static void requireBytes(ByteKey value, int length, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != length) {
      throw new IllegalArgumentException(name + " has an invalid length");
    }
  }

  private static boolean cursorNotBehind(Optional<ByteKey> previous, Optional<ByteKey> replacement) {
    if (previous.isEmpty()) return true;
    if (replacement.isEmpty()) return false;
    return Arrays.compareUnsigned(previous.orElseThrow().bytes(), replacement.orElseThrow().bytes()) <= 0;
  }
}
