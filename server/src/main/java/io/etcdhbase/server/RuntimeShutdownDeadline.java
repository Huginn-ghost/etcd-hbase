package io.etcdhbase.server;

import io.etcdhbase.core.request.RequestScope;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/** One absolute monotonic deadline shared by the runtime shutdown path. */
public final class RuntimeShutdownDeadline {
  private final long deadlineNanos;
  private final LongSupplier nanoTime;

  private RuntimeShutdownDeadline(long deadlineNanos, LongSupplier nanoTime) {
    this.deadlineNanos = deadlineNanos;
    this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
  }

  public static RuntimeShutdownDeadline afterMillis(long timeoutMillis) {
    if (timeoutMillis < 0) throw new IllegalArgumentException("shutdown timeout must not be negative");
    return afterNanos(TimeUnit.MILLISECONDS.toNanos(timeoutMillis), System::nanoTime);
  }

  static RuntimeShutdownDeadline afterNanos(long timeoutNanos, LongSupplier nanoTime) {
    if (timeoutNanos < 0) throw new IllegalArgumentException("shutdown timeout must not be negative");
    LongSupplier clock = Objects.requireNonNull(nanoTime, "nanoTime");
    return new RuntimeShutdownDeadline(clock.getAsLong() + timeoutNanos, clock);
  }

  /** The same absolute System.nanoTime value can be used to create operation scopes. */
  public long deadlineNanos() {
    return deadlineNanos;
  }

  /** Creates an operation scope that observes this exact absolute deadline. */
  RequestScope newRequestScope() {
    long startNanos = nanoTime.getAsLong();
    long remainingNanos = Math.max(0, deadlineNanos - startNanos);
    AtomicBoolean initialClockRead = new AtomicBoolean(true);
    LongSupplier scopeClock = () -> initialClockRead.compareAndSet(true, false)
        ? startNanos : nanoTime.getAsLong();
    return RequestScope.withTimeoutNanos(remainingNanos, scopeClock);
  }

  public long remainingNanos() {
    return Math.max(0, deadlineNanos - nanoTime.getAsLong());
  }

  /** Caps one phase wait without starting a fresh timeout for that phase. */
  public long limitWaitNanos(long maximumWaitNanos) {
    if (maximumWaitNanos < 0) throw new IllegalArgumentException("wait limit must not be negative");
    return Math.min(maximumWaitNanos, remainingNanos());
  }

  public boolean isExpired() {
    return remainingNanos() == 0;
  }
}
