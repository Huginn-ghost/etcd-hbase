package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;

import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.SharedEventTailer;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class M3TableGroupRuntimeWorkerLifecycleTest {
  @Test
  void expiryDiagnosticDoesNotDeadlockWithCloseCancellingRequestScope() throws Exception {
    try (var startup = RequestScope.withoutDeadline();
         var expiryScope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(startup, null, true);
      pending.trackOwner(CompletableFuture.completedFuture(null));
      var expiry = mock(LeaseExpiryWorker.class);
      when(expiry.drained()).thenReturn(CompletableFuture.completedFuture(null));
      var scopeHeld = new CountDownLatch(1);
      var stopEntered = new CountDownLatch(1);
      org.mockito.Mockito.doAnswer(call -> {
        stopEntered.countDown();
        expiryScope.cancelAsync(Runnable::run);
        return null;
      }).when(expiry).stop();
      pending.startExpiryWorker(expiry);
      var send = runExpiryDiagnostic(expiryScope, pending, scopeHeld, stopEntered);
      assertTrue(scopeHeld.await(5, TimeUnit.SECONDS));
      var close = CompletableFuture.runAsync(pending::close);
      send.get(5, TimeUnit.SECONDS);
      close.get(5, TimeUnit.SECONDS);
      pending.drained().get(5, TimeUnit.SECONDS);
      verify(expiry).stop();
    }
  }

  private static CompletableFuture<Void> runExpiryDiagnostic(RequestScope scope,
      M3TableGroupRuntime.Pending pending, CountDownLatch scopeHeld, CountDownLatch stopEntered) {
    var result = new CompletableFuture<Void>();
    Thread.ofVirtual().start(() -> completeDiagnostic(result, scope, pending, scopeHeld, stopEntered));
    return result;
  }

  private static void completeDiagnostic(CompletableFuture<Void> result, RequestScope scope,
      M3TableGroupRuntime.Pending pending, CountDownLatch scopeHeld, CountDownLatch stopEntered) {
    try {
      scope.startIfOpen(() -> recordDuringStop(pending, scopeHeld, stopEntered));
      result.complete(null);
    } catch (Throwable failure) {
      result.completeExceptionally(failure);
    }
  }

  private static void recordDuringStop(M3TableGroupRuntime.Pending pending,
      CountDownLatch scopeHeld, CountDownLatch stopEntered) {
    scopeHeld.countDown();
    try {
      if (!stopEntered.await(5, TimeUnit.SECONDS)) throw new AssertionError("stop did not start");
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
    pending.recordExpiryStepPipeline("relay-control-read");
  }

  @Test
  void shutdownDeadlineStopsResolvedAndLateOwnerLeases() {
    try (var scope = RequestScope.withoutDeadline()) {
      var activePending = new M3TableGroupRuntime.Pending(scope, null, true);
      var activeOwner = mock(M3OwnerLease.class);
      activePending.trackOwner(CompletableFuture.completedFuture(activeOwner));
      activePending.stopOwnerRenewalsAfterShutdownDeadline();
      verify(activeOwner).stopForShutdownDeadline();

      var startingPending = new M3TableGroupRuntime.Pending(scope, null, true);
      var lateOwner = mock(M3OwnerLease.class);
      var ownerFuture = new CompletableFuture<M3OwnerLease>();
      startingPending.trackOwner(ownerFuture);
      startingPending.stopOwnerRenewalsAfterShutdownDeadline();
      ownerFuture.complete(lateOwner);
      verify(lateOwner).stopForShutdownDeadline();
      verify(lateOwner, never()).stopNewClaims();
    }
  }

  @Test
  void repeatedCloseContinuesIndependentReleaseStepsAfterFailures() throws Exception {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      pending.trackOwner(CompletableFuture.completedFuture(null));
      var expiry = mock(LeaseExpiryWorker.class);
      var history = mock(EventHistoryWorker.class);
      var tailer = mock(SharedEventTailer.class);
      var expiryFailure = new IllegalStateException("expiry stop failed");
      var historyFailure = new IllegalStateException("history stop failed");
      var tailerFailure = new IllegalStateException("tailer close failed");
      when(expiry.drained()).thenReturn(CompletableFuture.completedFuture(null));
      when(history.drained()).thenReturn(CompletableFuture.completedFuture(null));
      org.mockito.Mockito.doThrow(expiryFailure).when(expiry).stop();
      org.mockito.Mockito.doThrow(historyFailure).when(history).stop();
      org.mockito.Mockito.doThrow(tailerFailure).when(tailer).close();
      pending.startExpiryWorker(expiry);
      pending.installEventHistoryWorker(history);
      pending.installEventTailer(tailer);

      pending.close();
      pending.close();

      ExecutionException reported = assertThrows(ExecutionException.class,
          () -> pending.drained().get(5, java.util.concurrent.TimeUnit.SECONDS));
      assertSame(expiryFailure, reported.getCause());
      assertEquals(2, expiryFailure.getSuppressed().length);
      assertSame(historyFailure, expiryFailure.getSuppressed()[0]);
      assertSame(tailerFailure, expiryFailure.getSuppressed()[1]);
      verify(expiry).stop();
      verify(history).stop();
      verify(tailer).close();
    }
  }

  @Test
  void lateTailerIsClosedAfterTheRuntimeHasStartedDraining() throws Exception {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      pending.trackOwner(CompletableFuture.completedFuture(null));
      pending.close();
      pending.drained().get(5, java.util.concurrent.TimeUnit.SECONDS);

      var lateTailer = mock(SharedEventTailer.class);
      assertThrows(java.util.concurrent.CompletionException.class,
          () -> pending.installEventTailer(lateTailer));
      verify(lateTailer).close();
    }
  }

  @Test
  void historyMaintenanceRunsWithoutLeaseAndOwnerLossRejectsLateInstallation() {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, false);
      var history = mock(GcCheckpointWorker.class);
      var completion = mock(PhysicalCompactionWaiter.class);
      pending.installHistoryMaintenance(history, completion);
      verify(history).start();
      pending.ownerLost();
      verify(history).stop();
      verify(completion).close();
      var late = mock(GcCheckpointWorker.class);
      assertThrows(IllegalStateException.class,
          () -> pending.installHistoryMaintenance(late, mock(PhysicalCompactionWaiter.class)));
      verify(late, never()).start();
    }
  }

  @Test
  void failedHistoryStopStillClosesWaitersSystemGcAndTailerOnOwnerLoss() {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      var history = mock(GcCheckpointWorker.class);
      var completion = mock(PhysicalCompactionWaiter.class);
      var system = mock(GcCheckpointWorker.class);
      var tailer = mock(SharedEventTailer.class);
      pending.installHistoryMaintenance(history, completion);
      pending.installGcWorker(system);
      pending.installEventTailer(tailer);
      org.mockito.Mockito.doThrow(new IllegalStateException("stop failed")).when(history).stop();

      assertThrows(java.util.concurrent.CompletionException.class, pending::ownerLost);

      verify(completion).close();
      verify(system).stop();
      verify(tailer).close();
    }
  }

  @Test
  void ownerLossStopsInstalledGcAndRejectsReplacement() {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      var gc = mock(GcCheckpointWorker.class);
      pending.installGcWorker(gc);
      verify(gc).start();
      assertThrows(IllegalStateException.class, () -> pending.installGcWorker(mock(GcCheckpointWorker.class)));
      pending.ownerLost();
      verify(gc).stop();
      var late = mock(GcCheckpointWorker.class);
      assertThrows(IllegalStateException.class, () -> pending.installGcWorker(late));
      verify(late, never()).start();
    }
  }

  @Test
  void closedTailerCanBeDetachedAndRecreatedWithoutRemovingTheNewGeneration() {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      var first = mock(SharedEventTailer.class);
      when(first.isClosed()).thenReturn(false, true);
      assertSame(first, pending.installEventTailer(first));
      var firstReady = pending.eventTailerReady();
      assertSame(first, firstReady.join());

      assertFalse(pending.detachClosedEventTailer(first));
      assertSame(first, pending.eventTailer().orElseThrow());
      assertTrue(pending.detachClosedEventTailer(first));
      assertTrue(pending.eventTailer().isEmpty());

      var nextReady = pending.eventTailerReady();
      assertFalse(nextReady.isDone());
      var replacement = mock(SharedEventTailer.class);
      assertSame(replacement, pending.installEventTailer(replacement));
      assertSame(replacement, nextReady.join());
      assertSame(first, firstReady.join());
      assertFalse(pending.detachClosedEventTailer(first));
      assertSame(replacement, pending.eventTailer().orElseThrow());
    }
  }

  @Test
  void eventHistoryWorkerStartsImmediatelyAndStartupReadinessWaitsForTailer() throws Exception {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      var expiry = mock(LeaseExpiryWorker.class);
      var expiryReady = new java.util.concurrent.CompletableFuture<Void>();
      when(expiry.initialReadiness()).thenReturn(expiryReady);
      pending.startExpiryWorker(expiry);

      var history = mock(EventHistoryWorker.class);
      var historyReady = new java.util.concurrent.CompletableFuture<Void>();
      when(history.initialReadiness()).thenReturn(historyReady);
      when(history.readinessAfterCurrentCycle()).thenReturn(CompletableFuture.completedFuture(null));
      pending.installEventHistoryWorker(history);

      verify(history, times(1)).start();
      var ready = pending.initialReadiness();
      assertFalse(ready.isDone(), "startup readiness waits for expiry, backfill and tailer readiness");
      expiryReady.complete(null);
      historyReady.complete(null);
      assertFalse(ready.isDone(), "a healthy worker without an installed tailer is not ready");

      var tailer = mock(SharedEventTailer.class);
      when(tailer.isClosed()).thenReturn(false);
      pending.installEventTailer(tailer);
      ready.get(5, java.util.concurrent.TimeUnit.SECONDS);
      pending.ownerLost();
      verify(history).stop();
    }
  }

  @Test
  void startupWaitsForTailerInstallingCycleToRecoverAndDrain() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var attempt = new AtomicInteger();
    var retryStarted = new CountDownLatch(1);
    var retry = new CompletableFuture<EventHistoryWorker.CycleResult>();
    var physical = new CompletableFuture<Void>();
    var owner = new CommitOwnerService.OwnerToken("owner", 1);
    var worker = new EventHistoryWorker(timer, () -> Optional.of(owner), (token, request) -> {
      int current = attempt.incrementAndGet();
      if (current == 1) {
        return CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false));
      }
      if (current == 2) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      request.startIfOpen(() -> request.trackPhysicalProducer(physical));
      retryStarted.countDown();
      return retry;
    }, new RequestMetrics());
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null, true);
      var expiry = mock(LeaseExpiryWorker.class);
      when(expiry.initialReadiness()).thenReturn(CompletableFuture.completedFuture(null));
      pending.startExpiryWorker(expiry);
      pending.installEventHistoryWorker(worker);
      var ready = pending.initialReadiness();
      assertTrue(retryStarted.await(5, TimeUnit.SECONDS));
      assertFalse(worker.isReady());
      assertEquals(Optional.of(BackendFailure.Category.UNAVAILABLE), worker.lastFailure());
      pending.installEventTailer(mock(SharedEventTailer.class));
      assertFalse(ready.isDone(), "tailer installation precedes worker recovery");
      retry.complete(new EventHistoryWorker.CycleResult(false, false));
      assertFalse(ready.isDone(), "startup must wait for the cycle's physical producers");
      physical.complete(null);
      ready.get(5, TimeUnit.SECONDS);
      assertTrue(worker.isReady());
      pending.ownerLost();
    } finally {
      retry.complete(new EventHistoryWorker.CycleResult(false, false));
      physical.complete(null);
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void unfinishedCycleKeepsWorkerReadyAndRetries() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var attempt = new AtomicInteger();
    var retryStarted = new CountDownLatch(1);
    var retry = new CompletableFuture<EventHistoryWorker.CycleResult>();
    var owner = new CommitOwnerService.OwnerToken("owner", 1);
    var worker = new EventHistoryWorker(timer, () -> Optional.of(owner), (token, request) -> {
      if (attempt.getAndIncrement() == 0) {
        return CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false));
      }
      retryStarted.countDown();
      return retry;
    }, new RequestMetrics());
    try {
      worker.start();
      worker.initialReadiness().get(5, TimeUnit.SECONDS);
      assertTrue(worker.isReady(), "a selected publication is a retryable backfill boundary");
      assertEquals(Optional.empty(), worker.lastFailure());
      assertTrue(retryStarted.await(5, TimeUnit.SECONDS));

      var nextCycle = worker.readinessAfterCurrentCycle();
      retry.complete(new EventHistoryWorker.CycleResult(false, false));
      nextCycle.get(5, TimeUnit.SECONDS);
      assertTrue(worker.isReady());
      assertEquals(2, attempt.get());
    } finally {
      retry.complete(new EventHistoryWorker.CycleResult(false, false));
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void cycleCleanupFailureDoesNotMakeWorkerReady() throws Exception {
    var timer = new ScheduledThreadPoolExecutor(1);
    var attemptStarted = new CountDownLatch(1);
    var owner = new CommitOwnerService.OwnerToken("owner", 1);
    var worker = new EventHistoryWorker(timer, () -> Optional.of(owner), (token, request) -> {
      request.registerCleanup(
          () -> { throw new IllegalStateException("event history cleanup failed"); });
      attemptStarted.countDown();
      return CompletableFuture.completedFuture(new EventHistoryWorker.CycleResult(false, false));
    }, new RequestMetrics());
    try {
      worker.start();
      assertTrue(attemptStarted.await(5, TimeUnit.SECONDS));
      long failureDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (worker.lastFailure().isEmpty() && System.nanoTime() < failureDeadline) {
        TimeUnit.MILLISECONDS.sleep(1);
      }

      assertEquals(Optional.of(BackendFailure.Category.UNKNOWN), worker.lastFailure());
      assertFalse(worker.isReady());
      assertFalse(worker.initialReadiness().isDone());
    } finally {
      worker.stop();
      worker.drained().get(5, TimeUnit.SECONDS);
      timer.shutdownNow();
      assertTrue(timer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void readinessRequiresEventPinsAHealthyWorkerAndAnOpenTailer() {
    var history = mock(EventHistoryWorker.class);
    var tailer = mock(SharedEventTailer.class);
    when(tailer.isClosed()).thenReturn(false, true);

    assertFalse(M3TableGroupRuntime.eventHistoryReady(false, history, tailer));
    assertFalse(M3TableGroupRuntime.eventHistoryReady(true, history, tailer),
        "a worker that has not completed its initial cycle cannot make the runtime ready");

    when(history.isReady()).thenReturn(true);
    assertTrue(M3TableGroupRuntime.eventHistoryReady(true, history, tailer));
    assertFalse(M3TableGroupRuntime.eventHistoryReady(true, history, tailer),
        "a closed tailer revokes runtime readiness");
  }

  @Test
  void ownerLossBeforeEventHistoryWorkerInstallationRejectsLateWorker() {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null);
      var expiry = mock(LeaseExpiryWorker.class);
      var history = mock(EventHistoryWorker.class);
      pending.startExpiryWorker(expiry);

      pending.ownerLost();

      verify(expiry).stop();
      assertThrows(IllegalStateException.class, () -> pending.installEventHistoryWorker(history));
      verify(history, never()).start();
    }
  }

  @Test
  void ownerLossBeforeInstallationRejectsBothWorkers() {
    try (var scope = RequestScope.withoutDeadline()) {
      var pending = new M3TableGroupRuntime.Pending(scope, null);
      var expiry = mock(LeaseExpiryWorker.class);
      var history = mock(EventHistoryWorker.class);
      pending.ownerLost();

      assertThrows(IllegalStateException.class, () -> pending.startExpiryWorker(expiry));
      assertThrows(IllegalStateException.class, () -> pending.installEventHistoryWorker(history));
      verify(expiry, never()).start();
      verify(history, never()).start();
    }
  }
}
