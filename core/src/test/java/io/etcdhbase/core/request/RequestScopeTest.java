package io.etcdhbase.core.request;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class RequestScopeTest {
  @Test
  void resourceRejectionCorrelationPropagatesToExistingChildrenAndDetachedContinuations() {
    RequestScope request = RequestScope.withoutDeadline();
    RequestScope child = request.childWithTimeoutNanos(1_000);
    RequestScope continuation = request.forkWithTimeout(Duration.ofSeconds(1));
    var observed = new ArrayList<RequestScope.ResourceRejection>();
    UUID traceId = UUID.fromString("4fdd2996-6c6b-4815-b284-d6a3317a10ab");
    var capacity = new RequestScope.ResourceCapacitySnapshot(
        RequestScope.ResourceScope.GROUP, RequestScope.ResourceDimension.MEMORY_BYTES,
        80, 100, 30);
    try {
      request.attachResourceRejectionObserver(traceId, "KV_UNARY", observed::add);
      child.recordResourceRejection(
          RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION, capacity);
      continuation.recordResourceRejection(
          RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION, capacity);

      assertEquals(2, observed.size());
      assertEquals(traceId, observed.get(0).traceId());
      assertEquals("KV_UNARY", observed.get(1).methodClass());
      assertEquals(capacity, observed.get(0).capacity());
    } finally {
      continuation.close();
      child.close();
      request.close();
    }
  }

  @Test
  void resourceRejectionObservationIsOptionalAndCannotReplaceRequestFailure() {
    RequestScope withoutCorrelation = RequestScope.withoutDeadline();
    var capacity = new RequestScope.ResourceCapacitySnapshot(
        RequestScope.ResourceScope.ACCOUNT, RequestScope.ResourceDimension.MEMORY_BYTES,
        10, 10, 1);
    withoutCorrelation.recordResourceRejection(
        RequestScope.ResourceRejectionReason.BUDGET_MEMORY_RESERVATION, capacity);
    withoutCorrelation.attachResourceRejectionObserver(UUID.randomUUID(), "KV_UNARY",
        ignored -> { throw new IllegalStateException("diagnostic sink failed"); });

    assertThrows(IllegalArgumentException.class,
        () -> withoutCorrelation.recordResourceRejection(
            RequestScope.ResourceRejectionReason.BUDGET_MEMORY_RESERVATION,
            new RequestScope.ResourceCapacitySnapshot(RequestScope.ResourceScope.ACCOUNT,
                RequestScope.ResourceDimension.MEMORY_BYTES, -1, 10, 1)));
    withoutCorrelation.recordResourceRejection(
        RequestScope.ResourceRejectionReason.BUDGET_MEMORY_RESERVATION, capacity);
    withoutCorrelation.close();
  }

  @Test
  void backupWriterTicketIsInheritedAndCannotBeReboundAfterClose() {
    RequestScope parent = RequestScope.withoutDeadline();
    var ticket = new BackupWriterTicket(UUID.fromString("00000000-0000-0000-0000-000000000201"),
        "test-group", ByteKey.copyOf(new byte[32]), 3, "owner", 7,
        BackupWriterTicket.Kind.OWNER_MUTATION);
    var otherTicket = new BackupWriterTicket(UUID.fromString("00000000-0000-0000-0000-000000000202"),
        "test-group", ByteKey.copyOf(new byte[32]), 3, "owner", 7,
        BackupWriterTicket.Kind.OWNER_MUTATION);

    parent.attachBackupWriterTicket(ticket);
    parent.attachBackupWriterTicket(ticket);
    RequestScope child = parent.childWithTimeoutNanos(1_000);
    try {
      assertEquals(Optional.of(ticket), child.backupWriterTicket());
      child.attachBackupWriterTicket(ticket);
      assertThrows(IllegalStateException.class, () -> child.attachBackupWriterTicket(otherTicket));
      assertThrows(IllegalStateException.class, () -> parent.attachBackupWriterTicket(otherTicket));

      parent.close();
      assertThrows(IllegalStateException.class, () -> parent.attachBackupWriterTicket(ticket));
    } finally {
      child.close();
      parent.close();
    }
  }

  @Test
  void snapshotsLogicalStorageCostsAndRejectsBackwardsDeltas() {
    RequestScope scope = RequestScope.withoutDeadline();
    RequestScope.StorageCostSnapshot before = scope.storageCostSnapshot();
    scope.recordStorageOperation(17);
    scope.recordStorageOperation(23);

    RequestScope.StorageCostSnapshot total = scope.storageCostSnapshot();
    assertEquals(new RequestScope.StorageCostSnapshot(2, 40), total.minus(before));
    assertThrows(IllegalArgumentException.class, () -> total.minus(
        new RequestScope.StorageCostSnapshot(3, 40)));
    assertThrows(IllegalArgumentException.class, () -> scope.recordStorageOperation(-1));
  }

  @Test
  void storageOperationGateAdmitsBeforeStartAndOnlyCountsStartedOperations() {
    RequestScope parent = RequestScope.withoutDeadline();
    AtomicInteger admissionAttempts = new AtomicInteger();
    RequestScope bounded = parent.childWithStorageOperationGate(
        ignored -> admissionAttempts.incrementAndGet() == 1);
    AtomicInteger starts = new AtomicInteger();

    assertEquals(RequestScope.StorageOperationStart.STARTED,
        bounded.startStorageOperationIfOpen(11, starts::incrementAndGet));
    assertEquals(RequestScope.StorageOperationStart.BUDGET_EXHAUSTED,
        bounded.startStorageOperationIfOpen(13, starts::incrementAndGet));

    assertEquals(2, admissionAttempts.get());
    assertEquals(1, starts.get(), "a rejected operation must not invoke its starter");
    assertEquals(new RequestScope.StorageCostSnapshot(1, 11), parent.storageCostSnapshot());
    assertThrows(IllegalStateException.class,
        () -> bounded.childWithStorageOperationGate(ignored -> true));
  }

  @Test
  void scanRpcStartsAreReportedOnlyAfterAdmission() {
    AtomicInteger attempts = new AtomicInteger();
    AtomicInteger scanStarts = new AtomicInteger();
    RequestScope.StorageOperationGate gate = new RequestScope.StorageOperationGate() {
      @Override
      public boolean tryStart(long logicalRequestPayloadBytes) {
        return attempts.incrementAndGet() == 1;
      }

      @Override
      public void onScanRpcStarted() {
        scanStarts.incrementAndGet();
      }
    };
    RequestScope scope = RequestScope.withoutDeadline().childWithStorageOperationGate(gate);

    assertEquals(RequestScope.StorageOperationStart.STARTED,
        scope.startStorageOperationIfOpen(0, scope::recordScanRpcStarted));
    assertEquals(RequestScope.StorageOperationStart.BUDGET_EXHAUSTED,
        scope.startStorageOperationIfOpen(0, scope::recordScanRpcStarted));

    assertEquals(1, scanStarts.get());
    scope.close();
  }

  @Test
  void operationGateChildUsesItsOwnDeadlineCappedByTheParent() {
    AtomicLong now = new AtomicLong(1);
    RequestScope parent = RequestScope.withTimeoutNanos(1_000, now::get);
    AtomicInteger starts = new AtomicInteger();
    RequestScope page = parent.childWithTimeoutAndStorageOperationGate(10,
        ignored -> true);

    assertTrue(page.isDirectChildOf(parent));
    assertEquals(10, page.remainingDeadlineNanos());
    now.addAndGet(10);

    assertEquals(RequestScope.StorageOperationStart.CLOSED,
        page.startStorageOperationIfOpen(0, starts::incrementAndGet));
    assertEquals(0, starts.get(), "an expired page must not start another storage operation");
    assertTrue(parent.remainingDeadlineNanos() > 0,
        "expiring the page deadline must not expire its parent");
    page.close();
    parent.close();
  }

  @Test
  void serviceContinuationSharesStorageAccountingButNotCancellation() {
    RequestScope requestScope = RequestScope.withoutDeadline();
    RequestScope serviceScope = requestScope.forkWithTimeout(Duration.ofSeconds(1));

    serviceScope.recordStorageOperation(29);

    assertEquals(new RequestScope.StorageCostSnapshot(1, 29), requestScope.storageCostSnapshot());
    requestScope.cancel();
    assertTrue(requestScope.isCancelled());
    assertFalse(serviceScope.isCancelled());
    serviceScope.close();
  }

  @Test
  void cancellationCannotOvertakeTheSendOwnershipHandoff() throws Exception {
    RequestScope scope = RequestScope.withoutDeadline();
    var starterEntered = new CountDownLatch(1);
    var releaseStarter = new CountDownLatch(1);
    var cancelEntered = new CountDownLatch(1);
    var started = CompletableFuture.supplyAsync(() -> scope.startIfOpen(() -> {
      starterEntered.countDown();
      await(releaseStarter);
    }));

    assertTrue(starterEntered.await(1, TimeUnit.SECONDS));
    var cancellation = CompletableFuture.supplyAsync(() -> {
      cancelEntered.countDown();
      return scope.cancel();
    });
    assertTrue(cancelEntered.await(1, TimeUnit.SECONDS));
    assertFalse(cancellation.isDone(), "cancel must wait until the atomic starter returns");

    releaseStarter.countDown();
    assertTrue(started.join());
    assertTrue(cancellation.join());
    assertTrue(scope.isClosed());
  }

  @Test
  void completionWaitsForAsyncAndLateCleanupWithoutBlockingReentrantClose() throws Exception {
    var scope = RequestScope.withoutDeadline();
    var pending = new java.util.concurrent.atomic.AtomicReference<Runnable>();
    scope.registerCleanup(scope::close);
    assertTrue(scope.closeAsync(pending::set));
    assertTrue(scope.isClosed());
    assertFalse(scope.cleanupCompletion().toCompletableFuture().isDone());
    scope.close();
    pending.get().run();
    assertTrue(scope.cleanupCompletion().toCompletableFuture().isDone());
    var fatal = new AssertionError("private-cleanup-error");
    assertSame(
        fatal,
        assertThrows(
            AssertionError.class,
            () ->
                scope.registerCleanup(
                    () -> {
                      throw fatal;
                    })));
    assertEquals(1, scope.cleanupFailureCount());
  }

  @Test
  void exposesCleanupFailureOutcomeWithoutChangingCompletionContract() {
    var scope = RequestScope.withoutDeadline();
    var firstCompletion = new CompletableFuture<Void>();
    var secondCompletion = new CompletableFuture<Void>();
    var firstFailure = new IOException("first cleanup failed");
    var secondFailure = new IOException("second cleanup failed");
    scope.registerScopedCleanup(() -> {}, firstCompletion);
    scope.registerScopedCleanup(() -> {}, secondCompletion);

    scope.close();
    firstCompletion.completeExceptionally(firstFailure);
    assertFalse(scope.cleanupCompletion().toCompletableFuture().isDone());
    assertFalse(scope.cleanupOutcomeCompletion().toCompletableFuture().isDone());
    secondCompletion.completeExceptionally(secondFailure);

    assertTrue(scope.cleanupCompletion().toCompletableFuture().isDone());
    assertEquals(2, scope.cleanupFailureCount());
    var observed = assertThrows(CompletionException.class,
        () -> scope.cleanupOutcomeCompletion().toCompletableFuture().join());
    assertSame(firstFailure, io.etcdhbase.core.error.CompletionFailures.unwrapCompletion(observed));
    assertEquals(1, firstFailure.getSuppressed().length);
    assertSame(secondFailure, firstFailure.getSuppressed()[0]);
  }

  @Test
  void rejectedCleanupExecutorRetainsTheCallersCleanupResponsibility() {
    var scope = RequestScope.withoutDeadline();
    var closes = new AtomicLong();
    scope.registerCleanup(closes::incrementAndGet);
    assertThrows(
        java.util.concurrent.RejectedExecutionException.class,
        () ->
            scope.closeAsync(
                task -> {
                  throw new java.util.concurrent.RejectedExecutionException();
                }));
    assertEquals(1, closes.get());
    assertTrue(scope.cleanupCompletion().toCompletableFuture().isDone());
  }

  @Test
  void cancellationWinsBeforeLateRegistrationAndAllCleanupStillRuns() throws Exception {
    RequestScope scope = RequestScope.withoutDeadline();
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    scope.registerCleanup(
        () -> {
          entered.countDown();
          release.await();
        });
    try (var executor = java.util.concurrent.Executors.newSingleThreadExecutor()) {
      var cancellation = executor.submit(scope::cancel);
      try {
        assertTrue(entered.await(2, java.util.concurrent.TimeUnit.SECONDS));
        AtomicLong closes = new AtomicLong();
        AutoCloseable late = closes::incrementAndGet;
        scope.registerCleanup(late);
        scope.registerCleanup(late);
        assertEquals(1, closes.get());
        assertTrue(scope.isCancelled());
        assertTrue(scope.isClosed());
        release.countDown();
        assertTrue(cancellation.get(2, java.util.concurrent.TimeUnit.SECONDS));
      } finally {
        release.countDown();
      }
    } finally {
      release.countDown();
    }
  }

  @Test
  void closesRemainingResourcesAfterFailuresIncludingFatalCleanup() {
    RequestScope scope = RequestScope.withoutDeadline();
    var fatal = new AssertionError("sensitive-error");
    AtomicLong closes = new AtomicLong();
    scope.registerCleanup(closes::incrementAndGet);
    scope.registerCleanup(
        () -> {
          throw fatal;
        });
    scope.registerCleanup(
        () -> {
          throw new IOException("sensitive-exception");
        });
    assertSame(fatal, assertThrows(AssertionError.class, scope::close));
    assertEquals(1, closes.get());
    assertEquals(2, scope.cleanupFailureCount());
    scope.close();
  }

  @Test
  void tracksOwnedFuturesButCancelsOnlyTheDependentOfSharedWork() {
    RequestScope scope = RequestScope.withoutDeadline();
    CompletableFuture<String> shared = new CompletableFuture<>();
    var dependent = scope.track(shared.copy());
    scope.cancel();
    assertTrue(dependent.isCancelled());
    assertFalse(shared.isCancelled());
    shared.complete("still-shared");
    assertEquals("still-shared", shared.join());
    assertTrue(scope.track(new CompletableFuture<>()).isCancelled());
  }

  @Test
  void monotonicDeadlineSurvivesNanoTimeWrapAndLongTimeoutsStayBounded() {
    AtomicLong now = new AtomicLong(Long.MAX_VALUE - 5);
    RequestScope scope = new RequestScope(10, now::get);
    now.addAndGet(7);
    assertEquals(3, scope.remainingDeadlineNanos());
    now.addAndGet(4);
    assertTrue(scope.isDeadlineExceeded());
    assertTrue(RequestScope.withTimeout(Duration.ofSeconds(Long.MAX_VALUE)).hasDeadline());
  }

  @Test
  void closesRegisteredResourcesOnceInReverseOrder() {
    RequestScope scope = RequestScope.withoutDeadline();
    List<Integer> closed = new ArrayList<>();
    AutoCloseable first = () -> closed.add(1);
    AutoCloseable second = () -> closed.add(2);

    scope.registerCleanup(first);
    scope.registerCleanup(first);
    scope.registerCleanup(second);
    scope.close();
    scope.close();

    assertEquals(List.of(2, 1), closed);
    assertTrue(scope.isClosed());
  }

  @Test
  void closesLateRegistrationsImmediatelyAndOnlyOnce() {
    RequestScope scope = RequestScope.withoutDeadline();
    List<String> closed = new ArrayList<>();
    AutoCloseable resource = () -> closed.add("closed");
    scope.close();

    scope.registerCleanup(resource);
    scope.registerCleanup(resource);

    assertEquals(List.of("closed"), closed);
  }

  @Test
  void cancellationClosesResourcesAndIsIdempotent() {
    RequestScope scope = RequestScope.withoutDeadline();
    AtomicLong closes = new AtomicLong();
    scope.registerCleanup(closes::incrementAndGet);

    assertTrue(scope.cancel());
    assertFalse(scope.cancel());
    scope.close();

    assertTrue(scope.isCancelled());
    assertEquals(1, closes.get());
  }

  @Test
  void usesMonotonicTimeForRemainingDeadline() {
    AtomicLong now = new AtomicLong(100);
    RequestScope scope = new RequestScope(10, now::get);

    assertEquals(10, scope.remainingDeadlineNanos());
    now.addAndGet(11);
    assertTrue(scope.isDeadlineExceeded());
    assertEquals(0, scope.remainingDeadlineNanos());
  }

  @Test
  void childDeadlineUsesOneClockSampleAndNeverExtendsParentBudget() {
    AtomicLong now = new AtomicLong();
    AtomicInteger samples = new AtomicInteger();
    RequestScope parent = new RequestScope(500, () -> {
      samples.incrementAndGet();
      return now.getAndAdd(100);
    });

    RequestScope child = parent.childWithTimeoutNanos(1_000);

    assertEquals(2, samples.get(), "parent and child deadlines should each sample the clock once");
    assertEquals(300, child.remainingDeadlineNanos());
  }

  @Test
  void boundsAndRejectsInvalidTimeouts() {
    assertEquals(Long.MAX_VALUE, RequestScope.withoutDeadline().remainingDeadlineNanos());
    assertThrows(
        IllegalArgumentException.class, () -> RequestScope.withTimeout(Duration.ofNanos(-1)));
  }

  @Test
  void operationCompletionClosesScopeWithoutReplacingItsFailure() {
    RequestScope scope = RequestScope.withoutDeadline();
    IOException cleanupFailure = new IOException("credential-must-not-be-logged");
    IOException operationFailure = new IOException("operation failed");
    scope.registerCleanup(
        () -> {
          throw cleanupFailure;
        });
    CompletableFuture<String> operation = new CompletableFuture<>();

    CompletableFuture<String> owned = scope.own(operation).toCompletableFuture();
    operation.completeExceptionally(operationFailure);

    CompletionException observed = assertThrows(CompletionException.class, owned::join);
    assertSame(operationFailure, observed.getCause());
    assertEquals(1, scope.cleanupFailureCount());
    assertTrue(scope.isClosed());
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
  }
}
