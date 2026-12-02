package io.etcdhbase.core.auth;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/** Durable position for a bounded sweep over every salted authentication-session bucket. */
public record AuthSessionGcCheckpoint(
    AuthSessionScanCursor cursor, long completedCycles, long completedPages) {
  public AuthSessionGcCheckpoint {
    Objects.requireNonNull(cursor, "cursor");
    if (completedCycles < 0 || completedPages < 0) {
      throw new IllegalArgumentException("session GC checkpoint counters must not be negative");
    }
  }

  public static AuthSessionGcCheckpoint start() {
    return new AuthSessionGcCheckpoint(AuthSessionScanCursor.firstBucket(), 0, 0);
  }

  public AuthSessionGcCheckpoint after(AuthSessionPage page) {
    Objects.requireNonNull(page, "page");
    return after(page, page.sessions().size());
  }

  /** Advances only through the session prefix whose retirement work was processed. */
  public AuthSessionGcCheckpoint after(AuthSessionPage page, int processedSessions) {
    Objects.requireNonNull(page, "page");
    if (processedSessions < 0 || processedSessions > page.sessions().size()) {
      throw new IllegalArgumentException("processed session count is outside the scanned page");
    }
    if (processedSessions < page.sessions().size()) {
      if (processedSessions == 0) {
        throw new IllegalArgumentException("a partial session page must make progress");
      }
      AuthSession lastProcessed = page.sessions().get(processedSessions - 1);
      return new AuthSessionGcCheckpoint(
          new AuthSessionScanCursor(cursor.bucket(), Optional.of(lastProcessed.tokenDigest())),
          completedCycles, Math.addExact(completedPages, 1));
    }
    return new AuthSessionGcCheckpoint(page.nextCursor(),
        page.cycleCompleted() ? Math.addExact(completedCycles, 1) : completedCycles,
        Math.addExact(completedPages, 1));
  }

  public boolean allowsReplacement(AuthSessionGcCheckpoint replacement) {
    Objects.requireNonNull(replacement, "replacement");
    if (replacement.completedPages != completedPages + 1) return false;
    if (replacement.completedCycles == completedCycles) {
      return advancesOnePage(replacement.cursor);
    }
    return replacement.completedCycles == completedCycles + 1
        && replacement.cursor.equals(AuthSessionScanCursor.firstBucket());
  }

  private boolean advancesOnePage(AuthSessionScanCursor replacement) {
    if (replacement.bucket() == cursor.bucket()) {
      if (replacement.afterTokenDigest().isEmpty()) return false;
      if (cursor.afterTokenDigest().isEmpty()) return true;
      return Arrays.compareUnsigned(cursor.afterTokenDigest().orElseThrow().bytes(),
          replacement.afterTokenDigest().orElseThrow().bytes()) < 0;
    }
    return replacement.bucket() == cursor.bucket() + 1
        && replacement.afterTokenDigest().isEmpty();
  }
}
