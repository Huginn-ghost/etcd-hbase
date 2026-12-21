package io.etcdhbase.server.commit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

final class WatchTimerFixtures {
  private WatchTimerFixtures() {}

  static ScheduledExecutorService captureScheduledTick(AtomicReference<Runnable> periodicTick,
      long periodicDelayMillis) {
    ScheduledExecutorService timers = mock(ScheduledExecutorService.class);
    ScheduledFuture<?> future = mock(ScheduledFuture.class);
    doAnswer(invocation -> {
      Runnable task = invocation.getArgument(0);
      long delay = invocation.getArgument(1);
      if (delay == periodicDelayMillis) periodicTick.set(task);
      return future;
    }).when(timers).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
    return timers;
  }
}
