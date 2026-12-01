package io.etcdhbase.core.auth;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** One bounded page of session rows in salt-bucket and row-key order. */
public record AuthSessionPage(
    List<AuthSession> sessions,
    AuthSessionScanCursor nextCursor,
    boolean cycleCompleted,
    long encodedBytes,
    long physicalRows,
    long scanRpcCalls) {
  public AuthSessionPage {
    sessions = List.copyOf(sessions);
    Objects.requireNonNull(nextCursor, "nextCursor");
    if (encodedBytes < 0 || physicalRows < sessions.size() || scanRpcCalls < 1
        || cycleCompleted && (nextCursor.bucket() != 0
            || nextCursor.afterTokenDigest().isPresent())) {
      throw new IllegalArgumentException("invalid authentication session scan page");
    }
    var tokenDigests = new HashSet<>();
    for (AuthSession session : sessions) {
      if (!tokenDigests.add(session.tokenDigest())) {
        throw new IllegalArgumentException("session scan page contains duplicate token digests");
      }
    }
  }
}
