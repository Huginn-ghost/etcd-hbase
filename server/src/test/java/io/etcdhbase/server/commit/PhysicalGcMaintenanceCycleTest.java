package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class PhysicalGcMaintenanceCycleTest {
  @Test
  void historyProducersAndCleanupDrainBeforeSummaryWorkStarts() {
    var history = mock(HistoryGcCycle.class);
    var summary = mock(PhysicalGcSummaryCycle.class);
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    when(history.run(any())).thenAnswer(call -> {
      RequestScope child = call.getArgument(0);
      child.trackPhysicalProducer(physical);
      child.registerScopedCleanup(() -> {}, cleanup);
      return CompletableFuture.completedFuture(Outcome.PROGRESSED);
    });
    when(summary.run(any())).thenReturn(CompletableFuture.completedFuture(Outcome.PROGRESSED));
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      var pending = new PhysicalGcMaintenanceCycle(history, Optional.of(summary)).run(scope);
      verify(summary, never()).run(any());
      physical.complete(null);
      assertFalse(pending.isDone());
      cleanup.complete(null);
      pending.join();
      verify(summary).run(scope);
    }
  }

  @Test
  void failedHistoryCleanupCannotStartSummaryWork() {
    var history = mock(HistoryGcCycle.class);
    var summary = mock(PhysicalGcSummaryCycle.class);
    when(history.run(any())).thenAnswer(call -> {
      RequestScope child = call.getArgument(0);
      child.registerScopedCleanup(() -> {}, CompletableFuture.failedFuture(new IllegalStateException("cleanup failed")));
      return CompletableFuture.completedFuture(Outcome.PROGRESSED);
    });
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      assertThrows(CompletionException.class,
          () -> new PhysicalGcMaintenanceCycle(history, Optional.of(summary)).run(scope).join());
      verify(summary, never()).run(any());
    }
  }
}
