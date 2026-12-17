package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class EventHistoryWorkerTest {
  private static final CommitOwnerService.OwnerToken OWNER = new CommitOwnerService.OwnerToken("owner", 1);

  @Test
  void tailerDiagnosticsDistinguishPublicationAndProgressStages() {
    var empty = tailerSnapshot(0, 0, 0, 0, 0, 0, 0, 0, 0);
    var active = tailerSnapshot(4, 2, 1, 10, 30, 10, 0, 0, 0);
    var lagging = tailerSnapshot(5, 2, 1, 10, 30, 13, 3, 0, 0);
    var sequenceAdvanced = tailerSnapshot(5, 3, 1, 11, 30, 11, 0, 0, 0);
    var revisionAdvanced = tailerSnapshot(5, 3, 1, 10, 31, 10, 0, 0, 0);

    assertEquals(EventHistoryWorker.TailerDiagnosticStage.NO_CYCLE_RECORDED,
        EventHistoryWorker.diagnosticStage(empty, empty));
    assertEquals(EventHistoryWorker.TailerDiagnosticStage.NO_ACTIVE_SUBSCRIPTIONS,
        EventHistoryWorker.diagnosticStage(active,
            tailerSnapshot(5, 2, 0, 10, 30, 10, 0, 0, 0)));
    assertEquals(EventHistoryWorker.TailerDiagnosticStage.PUBLISHED_SEQUENCE_PENDING,
        EventHistoryWorker.diagnosticStage(active, lagging));
    assertEquals(EventHistoryWorker.TailerDiagnosticStage.SEQUENCE_ADVANCED,
        EventHistoryWorker.diagnosticStage(active, sequenceAdvanced));
    assertEquals(EventHistoryWorker.TailerDiagnosticStage.REVISION_ADVANCED,
        EventHistoryWorker.diagnosticStage(active, revisionAdvanced));
    assertEquals(EventHistoryWorker.TailerDiagnosticStage.WAITING_FOR_NEW_PUBLISHED_SEQUENCE,
        EventHistoryWorker.diagnosticStage(active, active));
  }

  @Test
  void diagnosticOutputContainsOnlyBoundedMetricsAndFailureCategory() {
    var tailer = tailerSnapshot(8, 3, 2, 21, 45, 23, 2, 1, 1);
    String message = EventHistoryWorker.diagnosticMessage(30_000,
        EventHistoryWorker.TailerDiagnosticStage.PUBLISHED_SEQUENCE_PENDING,
        tailer, Optional.of(BackendFailure.Category.RESOURCE_LIMIT));

    assertTrue(message.contains("retryCategory=RESOURCE_LIMIT"));
    assertTrue(message.contains("sequenceLag=2"));
    assertFalse(message.contains("sensitive-key-marker"));
    assertFalse(message.contains("backend-message-marker"));
  }

  @Test
  void diagnosticsReadTheLastCompletedTailerSnapshotAndFailureCategory() {
    var metrics = new RequestMetrics();
    metrics.recordEventTailerCycle(true, 2, 11,
        new RequestScope.StorageCostSnapshot(3, 4), 21, 45, 23, 2);
    metrics.recordEventTailerFailure(BackendFailure.Category.RESOURCE_LIMIT);

    var snapshot = metrics.eventTailer();

    assertEquals(1, snapshot.cycles());
    assertEquals(1, snapshot.progressCycles());
    assertEquals(21, snapshot.sequence());
    assertEquals(45, snapshot.revision());
    assertEquals(23, snapshot.observedPublishedSequence());
    assertEquals(2, snapshot.sequenceLag());
    assertEquals(2, snapshot.subscriptions());
    assertEquals(1, snapshot.failures());
    assertEquals(1, snapshot.resourceFailures());
    assertEquals(EventHistoryWorker.TailerDiagnosticStage.PUBLISHED_SEQUENCE_PENDING,
        EventHistoryWorker.diagnosticStage(snapshot, snapshot));
  }

  @Test
  void diagnosticRateLimiterCapsOutputIndependentlyOfCycleRate() {
    var limiter = new EventHistoryWorker.DiagnosticRateLimiter();

    assertTrue(limiter.tryAcquire(0));
    assertFalse(limiter.tryAcquire(1));
    assertFalse(limiter.tryAcquire(29_999_999_999L));
    assertTrue(limiter.tryAcquire(30_000_000_000L));
  }

  @Test
  void schedulesOneDiagnosticWatchdogAcrossRepeatedCycles() throws Exception {
    var timer = new CountingScheduledExecutor();
    timer.setRemoveOnCancelPolicy(true);
    var calls = new AtomicInteger();
    var threeCycles = new CountDownLatch(3);
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      if (calls.incrementAndGet() <= 3) threeCycles.countDown();
      return CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false));
    }, new RequestMetrics());
    try {
      worker.start();

      assertTrue(threeCycles.await(5, TimeUnit.SECONDS));
      assertEquals(1, timer.fixedRateSchedules.get(),
          "diagnostics schedule once per worker instead of once per idle cycle");
    } finally {
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void rejectedSchedulingStopsAndReportsTheFailure() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    timer.shutdown();
    var lane = new SerialMutationQueue(0, 1024, 1, 1024, Duration.ofSeconds(5));
    var metrics = new RequestMetrics();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER),
        (owner, scope) -> CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(true, false)), metrics);
    try {
      worker.start();
      assertThrows(ExecutionException.class, () -> worker.completion().get(5, TimeUnit.SECONDS));
      assertThrows(ExecutionException.class, () -> worker.drained().get(5, TimeUnit.SECONDS));
      assertEquals(EventHistoryWorker.State.STOPPED, worker.state());
      assertEquals(Optional.of(BackendFailure.Category.UNAVAILABLE), worker.lastFailure());
      assertEquals(new RequestMetrics.EventHistoryFailureSnapshot(1, 0), metrics.eventHistoryFailures());
    } finally {
      worker.stop();
      lane.close();
      lane.drained().get(5, TimeUnit.SECONDS);
      assertTrue(lane.awaitTermination(Duration.ofSeconds(5)));
    }
  }

  @Test
  void rejectedFirstCycleCancelsPreviouslyAcceptedDiagnostics() throws Exception {
    var timer = new RejectCycleAfterDiagnosticsExecutor();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER),
        (owner, scope) -> CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false)),
        new RequestMetrics());
    try {
      worker.start();
      assertTrue(timer.diagnostics.isCancelled());
      var completion = assertThrows(ExecutionException.class, () -> worker.completion().get(5, TimeUnit.SECONDS));
      assertTrue(completion.getCause() instanceof java.util.concurrent.RejectedExecutionException);
      var drained = assertThrows(ExecutionException.class, () -> worker.drained().get(5, TimeUnit.SECONDS));
      assertTrue(drained.getCause() instanceof java.util.concurrent.RejectedExecutionException);
      org.junit.jupiter.api.Assertions.assertSame(completion.getCause(), drained.getCause());
      worker.stop();
      assertTrue(timer.diagnostics.isCancelled());
      assertTrue(timer.getQueue().isEmpty());
    } finally {
      worker.stop();
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private static final class RejectCycleAfterDiagnosticsExecutor extends ScheduledThreadPoolExecutor {
    private java.util.concurrent.ScheduledFuture<?> diagnostics;

    RejectCycleAfterDiagnosticsExecutor() {
      super(1);
      setRemoveOnCancelPolicy(true);
    }

    @Override public java.util.concurrent.ScheduledFuture<?> scheduleAtFixedRate(
        Runnable command, long initialDelay, long period, TimeUnit unit) {
      diagnostics = super.scheduleAtFixedRate(command, 1, 1, TimeUnit.DAYS);
      return diagnostics;
    }

    @Override public java.util.concurrent.ScheduledFuture<?> schedule(
        Runnable command, long delay, TimeUnit unit) {
      throw new java.util.concurrent.RejectedExecutionException("cycle rejected");
    }
  }

  @Test
  void retriesResourceLimitAndOnlyCompletesAfterSuccessfulProgress() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var lane = new SerialMutationQueue(0, 1024, 1, 1024, Duration.ofSeconds(5));
    var calls = new AtomicInteger();
    var metrics = new RequestMetrics();
    var observedFailure = new AtomicReference<Optional<BackendFailure.Category>>();
    var workerReference = new AtomicReference<EventHistoryWorker>();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      int attempt = calls.incrementAndGet();
      if (attempt == 1) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      }
      if (attempt == 2) observedFailure.set(workerReference.get().lastFailure());
      return CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(true, attempt >= 3));
    }, metrics);
    workerReference.set(worker);
    try {
      worker.start();
      worker.completion().get(10, TimeUnit.SECONDS);
      assertEquals(3, calls.get());
      assertEquals(Optional.of(BackendFailure.Category.RESOURCE_LIMIT), observedFailure.get());
      assertEquals(EventHistoryWorker.State.COMPLETE, worker.state());
      assertTrue(worker.lastFailure().isEmpty());
      assertEquals(new RequestMetrics.EventHistoryFailureSnapshot(1, 1), metrics.eventHistoryFailures());
    } finally {
      worker.stop();
      worker.drained().get(10, TimeUnit.SECONDS);
      lane.close();
      lane.drained().get(10, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(10, TimeUnit.SECONDS));
      assertTrue(lane.awaitTermination(Duration.ofSeconds(10)));
    }
  }

  @Test
  void readinessRequiresSuccessfulCycleAndIsRevokedAfterWorkerFailure() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var attempts = new AtomicInteger();
    var failureStarted = new CountDownLatch(1);
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      if (attempts.incrementAndGet() == 1) {
        return CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false));
      }
      failureStarted.countDown();
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }, new RequestMetrics());
    try {
      assertFalse(worker.isReady());
      worker.start();
      worker.initialReadiness().get(5, TimeUnit.SECONDS);
      assertTrue(worker.isReady(), "the first successful event-history cycle establishes readiness");

      assertTrue(failureStarted.await(5, TimeUnit.SECONDS));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (worker.state() != EventHistoryWorker.State.RETRYING && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(1);
      }
      assertEquals(EventHistoryWorker.State.RETRYING, worker.state());
      assertFalse(worker.isReady(), "a failed background worker must revoke readiness while it retries");
    } finally {
      worker.stop();
      worker.drained().get(10, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void currentCycleReadinessWaitsThroughFailureUntilRecovery() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var attempts = new AtomicInteger();
    var secondStarted = new CountDownLatch(1);
    var thirdStarted = new CountDownLatch(1);
    var second = new CompletableFuture<EventHistoryWorker.CycleResult>();
    var third = new CompletableFuture<EventHistoryWorker.CycleResult>();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      return switch (attempts.incrementAndGet()) {
        case 1 -> CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false));
        case 2 -> { secondStarted.countDown(); yield second; }
        default -> { thirdStarted.countDown(); yield third; }
      };
    }, new RequestMetrics());
    try {
      worker.start();
      worker.initialReadiness().get(5, TimeUnit.SECONDS);
      assertTrue(secondStarted.await(5, TimeUnit.SECONDS));
      var ready = worker.readinessAfterCurrentCycle();
      var cancelledCopy = worker.readinessAfterCurrentCycle();
      assertTrue(cancelledCopy.cancel(false));
      assertFalse(ready.isDone());
      second.completeExceptionally(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      assertTrue(thirdStarted.await(5, TimeUnit.SECONDS));
      assertFalse(worker.isReady());
      assertFalse(ready.isDone());
      third.complete(new EventHistoryWorker.CycleResult(false, false));
      ready.get(5, TimeUnit.SECONDS);
      assertTrue(worker.isReady());
    } finally {
      second.completeExceptionally(new IllegalStateException("test stopped"));
      third.complete(new EventHistoryWorker.CycleResult(false, false));
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void stoppingWorkerFailsCurrentCycleReadinessEvenIfCycleCompletesLate() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var started = new CountDownLatch(1);
    var cycle = new CompletableFuture<EventHistoryWorker.CycleResult>();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      started.countDown();
      return cycle;
    }, new RequestMetrics());
    try {
      worker.start();
      assertTrue(started.await(5, TimeUnit.SECONDS));
      var ready = worker.readinessAfterCurrentCycle();
      worker.stop();
      assertTrue(ready.isCompletedExceptionally());
      cycle.complete(new EventHistoryWorker.CycleResult(false, false));
      worker.drained().get(5, TimeUnit.SECONDS);
      assertFalse(worker.isReady());
      assertTrue(ready.isCompletedExceptionally());
    } finally {
      cycle.complete(new EventHistoryWorker.CycleResult(false, false));
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void stoppingWorkerCancelsItsStallDiagnosticsTask() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    timer.setRemoveOnCancelPolicy(true);
    var started = new CountDownLatch(1);
    var cycle = new CompletableFuture<EventHistoryWorker.CycleResult>();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      started.countDown();
      return cycle;
    }, new RequestMetrics());
    try {
      worker.start();
      assertTrue(started.await(5, TimeUnit.SECONDS));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (timer.getQueue().isEmpty() && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(1);
      }
      assertEquals(1, timer.getQueue().size(), "one bounded watchdog is scheduled per worker cycle");

      worker.stop();

      assertTrue(timer.getQueue().isEmpty(), "stopping cancels and removes the watchdog task");
      cycle.complete(new EventHistoryWorker.CycleResult(false, false));
      worker.drained().get(5, TimeUnit.SECONDS);
    } finally {
      cycle.complete(new EventHistoryWorker.CycleResult(false, false));
      worker.stop();
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private static RequestMetrics.EventTailerSnapshot tailerSnapshot(long cycles,
      long progressCycles, long subscriptions, long sequence, long revision,
      long observedPublishedSequence, long sequenceLag, long failures, long resourceFailures) {
    return new RequestMetrics.EventTailerSnapshot(cycles, progressCycles,
        cycles - progressCycles, failures, resourceFailures, progressCycles,
        0, 0, 0, 0, sequence, revision, observedPublishedSequence, sequenceLag, subscriptions);
  }

  private static final class CountingScheduledExecutor extends ScheduledThreadPoolExecutor {
    private final AtomicInteger fixedRateSchedules = new AtomicInteger();

    private CountingScheduledExecutor() { super(1); }

    @Override
    public java.util.concurrent.ScheduledFuture<?> scheduleAtFixedRate(Runnable command,
        long initialDelay, long period, TimeUnit unit) {
      fixedRateSchedules.incrementAndGet();
      return super.scheduleAtFixedRate(command, initialDelay, period, unit);
    }
  }

  @Test
  void stopCancelsActiveCycleAndWaitsForLaneCleanup() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var lane = new SerialMutationQueue(0, 1024, 1, 1024, Duration.ofSeconds(5));
    var started = new CountDownLatch(1);
    var physical = new CompletableFuture<Void>();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      var operation = new CompletableFuture<EventHistoryWorker.CycleResult>();
      scope.startIfOpen(() -> scope.trackPhysicalProducer(physical));
      scope.registerCleanup(() -> operation.completeExceptionally(
          new BackendFailure(BackendFailure.Category.CANCELLED)));
      started.countDown();
      return operation;
    }, new RequestMetrics());
    try {
      worker.start();
      assertTrue(started.await(5, TimeUnit.SECONDS));
      worker.stop();
      assertFalse(worker.drained().isDone());
      physical.complete(null);
      worker.drained().get(10, TimeUnit.SECONDS);
      assertEquals(EventHistoryWorker.State.STOPPED, worker.state());
      assertFalse(lane.snapshot().active());
    } finally {
      physical.complete(null);
      worker.stop();
      lane.close();
      lane.drained().get(10, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(10, TimeUnit.SECONDS));
      assertTrue(lane.awaitTermination(Duration.ofSeconds(10)));
    }
  }

  @Test
  void slowBackfillReadDoesNotBlockHeartbeatAndPublicationUsesOwnerLane() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var lane = new SerialMutationQueue(1, 1024, 1, 1024, Duration.ofSeconds(5));
    var readStarted = new CountDownLatch(1);
    var releaseRead = new CountDownLatch(1);
    var producerDrained = new CompletableFuture<Void>();
    var publicationUsedOwnerLane = new AtomicReference<Boolean>();
    var worker = new EventHistoryWorker(timer, () -> Optional.of(OWNER), (owner, scope) -> {
      scope.startIfOpen(() -> scope.trackPhysicalProducer(producerDrained));
      readStarted.countDown();
      try {
        assertTrue(releaseRead.await(5, TimeUnit.SECONDS), "test read should be released");
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return CompletableFuture.failedFuture(interrupted);
      }
      var publicationScope = RequestScope.withoutDeadline();
      return lane.submitBackground(publicationScope, laneScope -> {
        publicationUsedOwnerLane.set(lane.snapshot().active());
        return CompletableFuture.completedFuture(null);
      }).whenComplete((ignored, failure) -> {
        publicationScope.close();
        producerDrained.complete(null);
      }).thenApply(ignored -> new EventHistoryWorker.CycleResult(true, true));
    }, new RequestMetrics());
    try {
      worker.start();
      assertTrue(readStarted.await(5, TimeUnit.SECONDS));

      var heartbeatScope = RequestScope.withTimeout(Duration.ofSeconds(2));
      var heartbeat = lane.submit(1, heartbeatScope,
          ignored -> CompletableFuture.completedFuture(Boolean.TRUE));
      assertTrue(heartbeat.get(1, TimeUnit.SECONDS),
          "a slow event backfill read must leave the serial owner lane available");
      heartbeatScope.close();

      releaseRead.countDown();
      worker.completion().get(5, TimeUnit.SECONDS);
      assertEquals(Boolean.TRUE, publicationUsedOwnerLane.get(),
          "the backfill publication must still be dispatched through the owner lane");
    } finally {
      releaseRead.countDown();
      producerDrained.complete(null);
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      lane.close();
      lane.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
      assertTrue(lane.awaitTermination(Duration.ofSeconds(5)));
    }
  }
}
