package io.etcdhbase.core.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.bytes.KeyRange;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.ReadProjection;
import io.etcdhbase.core.storage.ScanCleanupFailure;
import io.etcdhbase.core.storage.ScanRequest;
import io.etcdhbase.core.storage.StoredRecord;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class DirectRecordReaderTest {
  private enum EarlyCompletion { CANCELLED, TIMED_OUT, FALLBACK }

  @Test
  void responseCancellationClosesItsLateResultWithoutClosingTheRequest() throws Exception {
    assertAbandonedLateResultClosed(EarlyCompletion.CANCELLED);
  }

  @Test
  void responseTimeoutClosesItsLateResultWithoutCancellingTheProducer() throws Exception {
    assertAbandonedLateResultClosed(EarlyCompletion.TIMED_OUT);
  }

  @Test
  void responseFallbackClosesItsLateResultWithoutCancellingTheProducer() throws Exception {
    assertAbandonedLateResultClosed(EarlyCompletion.FALLBACK);
  }

  @Test
  void repeatedReadsUseTheBackendAndRetainedResultsOwnTheirOutputBytes() throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline(); var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      RecordReader reader = new DirectRecordReader(store, account, 1024);
      for (int attempt = 0; attempt < 2; attempt++) {
        try (var result = reader.read(record.key(), 7, ReadProjection.FULL).join()) {
          assertTrue(result.record().orElseThrow().hasValue());
          assertEquals(1024, budget.snapshot().allocatedBytes());
          assertThrows(CompletionException.class, () -> reader.read(record.key(), 7, ReadProjection.FULL).join());
        }
        assertEquals(0, budget.snapshot().allocatedBytes());
      }
      assertEquals(2, store.gets.size(), "neither caching nor request coalescing is enabled");
    }
  }

  @Test
  void preparationKeepsTheReadOpenUntilItsExplicitFinalValidation() throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline();
        var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var reader = new DirectRecordReader(store, account, 1024);
      try (var result = reader.readForPreparation(record.key(), 7, ReadProjection.FULL).join()) {
        assertTrue(result.record().orElseThrow().hasValue());
        assertEquals(0, store.finishReadCalls, "preparation must keep the pin active");
        store.finishReadFuture = CompletableFuture.failedFuture(new IllegalStateException("pin revoked"));
        assertThrows(CompletionException.class, () -> store.finishRead().join());
        assertEquals(1, store.finishReadCalls);
      }
    }
  }

  @Test
  void scannerBackedPointReadKeepsItsScannerBudgetUntilTheProducerStops() throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    store.pointUsesScanner = true;
    store.pending = new CompletableFuture<>();
    var limits = new BudgetManager.Limits(2, 0, 2, 1, 1, 0, 8192);
    var budget = new BudgetManager(limits, Map.of("public", limits), limits);
    var reservation = new BudgetManager.Reservation(0, 1, 1024, 1024);
    try (var firstScope = RequestScope.withoutDeadline();
         var firstAccount = budget.admit("public", firstScope, reservation);
         var secondScope = RequestScope.withoutDeadline();
         var secondAccount = budget.admit("public", secondScope, reservation)) {
      var first = new DirectRecordReader(store, firstAccount, 1024)
          .readForPreparation(record.key(), 7, ReadProjection.FULL);
      assertEquals(1, budget.snapshot().scanners());
      var secondReader = new DirectRecordReader(store, secondAccount, 1024);
      var rejected = assertThrows(CompletionException.class,
          () -> secondReader.readForPreparation(record.key(), 7, ReadProjection.FULL).join());
      assertEquals(BackendFailure.Category.RESOURCE_LIMIT,
          assertInstanceOf(BackendFailure.class, rejected.getCause()).category());
      firstScope.cancel();
      assertEquals(1, budget.snapshot().scanners(), "cancelling a waiter cannot release its scanner");
      store.pending.complete(Optional.of(record));
      assertThrows(CompletionException.class, first::join);
      assertEquals(0, budget.snapshot().scanners());
      try (var accepted = secondReader.readForPreparation(record.key(), 7, ReadProjection.FULL).join()) {
        assertTrue(accepted.record().isPresent());
      }
    }
  }

  @Test
  void scannerBackedPointReadRetiresCapacityWhenCleanupIsUnknown() throws Exception {
    var store = new FrozenRecordStore(List.of(List.of()));
    store.pointUsesScanner = true;
    var failure = new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    failure.addSuppressed(new ScanCleanupFailure(new IllegalStateException("scanner close is unknown")));
    store.pending = CompletableFuture.failedFuture(failure);
    var limits = new BudgetManager.Limits(2, 0, 2, 1, 1, 0, 8192);
    var budget = new BudgetManager(limits, Map.of("public", limits), limits);
    var reservation = new BudgetManager.Reservation(0, 1, 1024, 1024);
    try (var scope = RequestScope.withoutDeadline();
         var account = budget.admit("public", scope, reservation)) {
      var reader = new DirectRecordReader(store, account, 1024);
      assertThrows(CompletionException.class,
          () -> reader.readForPreparation(ByteKey.empty(), 1, ReadProjection.METADATA).join());
      assertEquals(1, budget.snapshot().retiredScanners());
      assertEquals(1, budget.snapshot().scanners());
    }
  }

  @Test
  void scannerBackedPointReadReleasesCapacityAfterOperationFailureWithConfirmedCleanup() throws Exception {
    var store = new FrozenRecordStore(List.of(List.of()));
    store.pointUsesScanner = true;
    store.pending = CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    var limits = new BudgetManager.Limits(2, 0, 2, 1, 1, 0, 8192);
    var budget = new BudgetManager(limits, Map.of("public", limits), limits);
    try (var scope = RequestScope.withoutDeadline();
         var account = budget.admit("public", scope, new BudgetManager.Reservation(0, 1, 1024, 1024))) {
      var reader = new DirectRecordReader(store, account, 1024);
      assertThrows(CompletionException.class,
          () -> reader.readForPreparation(ByteKey.empty(), 1, ReadProjection.METADATA).join());
      assertEquals(0, budget.snapshot().retiredScanners());
      assertEquals(0, budget.snapshot().scanners());
    }
  }

  @Test
  void cancellationCannotReleaseIoBeforeTheBackendCompletesAndAbandonedResultsAreClosed() throws Exception {
    var store = new FrozenRecordStore(List.of(List.of()));
    store.pending = new CompletableFuture<>();
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline()) {
      var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024));
      var reader = new DirectRecordReader(store, account, 1024);
      var result = reader.read(ByteKey.empty(), 1, ReadProjection.METADATA);
      result.cancel(false);
      scope.cancel();
      assertFalse(store.pending.isCancelled());
      assertEquals(1, budget.snapshot().operations());
      assertFalse(account.termination().toCompletableFuture().isDone());
      store.pending.complete(Optional.empty());
      account.termination().toCompletableFuture().join();
      assertEquals(0, budget.snapshot().allocatedBytes());
      assertEquals(0, budget.snapshot().requests());
    }
  }

  @Test
  void missingRecordsAreRealAbsenceWhileMissingValuesAndBackendErrorsRemainErrors() throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline(); var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var reader = new DirectRecordReader(store, account, 1024);
      try (var absent = reader.read(ByteKey.empty(), 7, ReadProjection.METADATA).join()) {
        assertTrue(absent.record().isEmpty());
      }
      var backendFailure = new IllegalStateException("synthetic");
      store.pending = CompletableFuture.failedFuture(backendFailure);
      var observed = assertThrows(CompletionException.class,
          () -> reader.read(record.key(), 7, ReadProjection.FULL).join());
      assertSame(backendFailure, observed.getCause());
      store.pending = CompletableFuture.completedFuture(Optional.of(StoredRecord.metadataOnly(record.key(), record.metadata())));
      assertThrows(CompletionException.class, () -> reader.read(record.key(), 7, ReadProjection.FULL).join());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void fatalStartupReleasesReservedOutputAndScopeCloseInvalidatesDeliveredResults() throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline(); var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var reader = new DirectRecordReader(store, account, 1024);
      store.fatal = true;
      assertThrows(AssertionError.class, () -> reader.read(record.key(), 7, ReadProjection.FULL));
      assertEquals(0, budget.snapshot().allocatedBytes());
      store.fatal = false;
      var result = reader.read(record.key(), 7, ReadProjection.FULL).join();
      scope.cancel();
      assertThrows(IllegalStateException.class, result::record);
      account.termination().toCompletableFuture().join();
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void outputCleanupFailureDoesNotLeaveInvalidResultPending() throws Exception {
    var requested = ScanFixtures.live(1, 16).key();
    var mismatched = ScanFixtures.live(2, 16);
    var store = new FrozenRecordStore(List.of(List.of(mismatched)));
    store.pending = CompletableFuture.completedFuture(Optional.of(mismatched));
    var budget = ScanFixtures.budget();
    var cleanupFailure = failOnOutputRelease(budget);
    try (var scope = RequestScope.withoutDeadline();
        var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var response = new DirectRecordReader(store, account, 1024).read(requested, 7, ReadProjection.FULL);

      assertTrue(response.isDone(), "cleanup failure must not strand the public response");
      var observed = assertThrows(CompletionException.class, response::join);
      var primary = assertInstanceOf(IllegalStateException.class, observed.getCause());
      assertSuppressedCleanupFailure(primary, cleanupFailure);
      assertFalse(scope.isClosed());
      assertEquals(0, budget.snapshot().operations());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void outputCleanupFailureDoesNotReplaceBackendFailure() throws Exception {
    var store = new FrozenRecordStore(List.of(List.of()));
    store.pending = new CompletableFuture<>();
    var budget = ScanFixtures.budget();
    var cleanupFailure = failOnOutputRelease(budget);
    try (var scope = RequestScope.withoutDeadline();
        var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var response = new DirectRecordReader(store, account, 1024).read(ByteKey.empty(), 7, ReadProjection.METADATA);
      var backendFailure = new IllegalStateException("synthetic backend failure");
      store.pending.completeExceptionally(backendFailure);

      assertTrue(response.isDone(), "cleanup failure must not strand the public response");
      var observed = assertThrows(CompletionException.class, response::join);
      assertSame(backendFailure, observed.getCause());
      assertSuppressedCleanupFailure(backendFailure, cleanupFailure);
      assertFalse(scope.isClosed());
      assertEquals(0, budget.snapshot().operations());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void completionWrapperSuppressedFailureSurvivesUnwrap() throws Exception {
    var store = new FrozenRecordStore(List.of(List.of()));
    store.pending = new CompletableFuture<>();
    var budget = ScanFixtures.budget();
    var outputCleanupFailure = failOnOutputRelease(budget);
    try (var scope = RequestScope.withoutDeadline();
        var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var response = new DirectRecordReader(store, account, 1024).read(ByteKey.empty(), 7, ReadProjection.METADATA);
      var backendFailure = new BackendFailure(BackendFailure.Category.UNAVAILABLE);
      var producerFailure = new CompletionException(backendFailure);
      var upstreamCleanupFailure = new AssertionError("synthetic upstream cleanup notification");
      producerFailure.addSuppressed(upstreamCleanupFailure);

      store.pending.completeExceptionally(producerFailure);

      assertTrue(response.isDone(), "the public response must settle after cleanup");
      var observed = assertThrows(CompletionException.class, response::join);
      assertSame(backendFailure, observed.getCause());
      var suppressed = backendFailure.getSuppressed();
      assertEquals(2, suppressed.length);
      assertSame(upstreamCleanupFailure, suppressed[0]);
      assertSame(outputCleanupFailure, suppressed[1]);
      assertFalse(scope.isClosed());
      assertEquals(0, budget.snapshot().operations());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void cleanupErrorFromActualSchedulerSurvivesPointReadUnwrap() throws Exception {
    var limits = new BudgetManager.Limits(4, 4, 1, 1, 1, 4096, 8192);
    var budget = new BudgetManager(limits, Map.of("alpha", limits, "beta", limits), limits);
    var reservation = new BudgetManager.Reservation(512, 512, 512, 1024);
    var store = new FrozenRecordStore(List.of(List.of()));
    store.pending = new CompletableFuture<>();
    var backendFailure = new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    var scanStartFailure = new AssertionError("synthetic scan-start failure");
    try (var pointScope = RequestScope.withoutDeadline();
        var pointAccount = budget.admit("alpha", pointScope, reservation);
        var scanScope = RequestScope.withoutDeadline();
        var scanAccount = budget.admit("beta", scanScope, reservation);
        var scheduler = new ScanScheduler(budget, Duration.ofMinutes(1))) {
      var response = new DirectRecordReader(store, pointAccount, 1024)
          .read(ByteKey.empty(), 7, ReadProjection.METADATA);
      var queued = scheduler.bind(request -> { throw scanStartFailure; }, scanAccount)
          .startScan(new ScanRequest(0, KeyRange.all(), Optional.empty(), 7,
              ReadProjection.METADATA, 1, 512, 32));

      assertEquals(1, budget.snapshot().queued());
      store.pending.completeExceptionally(new CompletionException(backendFailure));

      assertTrue(response.isDone(), "the public response must settle after scheduler cleanup fails");
      var observed = assertThrows(CompletionException.class, response::join);
      assertSame(backendFailure, observed.getCause());
      assertSuppressedCleanupFailure(backendFailure, scanStartFailure);
      assertTrue(queued.completion().toCompletableFuture().isCompletedExceptionally());
      assertEquals(0, budget.snapshot().queued());
      assertEquals(0, budget.snapshot().operations());
      assertEquals(0, budget.snapshot().scanners());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void outputCleanupFailureDoesNotMaskFatalStartupError() throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    var budget = ScanFixtures.budget();
    var cleanupFailure = failOnOutputRelease(budget);
    try (var scope = RequestScope.withoutDeadline();
        var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var reader = new DirectRecordReader(store, account, 1024);
      store.fatal = true;

      var observed = assertThrows(AssertionError.class,
          () -> reader.read(record.key(), 7, ReadProjection.FULL));
      assertEquals("synthetic fatal backend startup", observed.getMessage());
      assertSuppressedCleanupFailure(observed, cleanupFailure);
      assertFalse(scope.isClosed());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  private static void assertAbandonedLateResultClosed(EarlyCompletion completion) throws Exception {
    var record = ScanFixtures.live(1, 16);
    var store = new FrozenRecordStore(List.of(List.of(record)));
    store.pending = new CompletableFuture<>();
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline();
        var account = budget.admit("public", scope, ScanFixtures.memory(1, 1024))) {
      var reader = new DirectRecordReader(store, account, 1024);
      var response = reader.read(record.key(), 7, ReadProjection.FULL);
      completeEarly(response, completion);
      assertFalse(store.pending.isCancelled());
      assertEquals(1, budget.snapshot().operations());
      assertEquals(account.reservation().io() + 1024, budget.snapshot().allocatedBytes());
      store.pending.complete(Optional.of(record));
      assertEquals(0, budget.snapshot().operations());
      assertEquals(0, budget.snapshot().allocatedBytes());
      assertFalse(scope.isClosed());
      assertTrue(account.isActive());
      try (var subsequent = reader.read(record.key(), 7, ReadProjection.FULL).join()) {
        assertEquals(record.key(), subsequent.record().orElseThrow().key());
      }
      assertEquals(2, store.gets.size());
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  private static void completeEarly(CompletableFuture<PointResult> response, EarlyCompletion completion)
      throws Exception {
    switch (completion) {
      case CANCELLED -> assertTrue(response.cancel(false));
      case TIMED_OUT -> {
        response.orTimeout(0, TimeUnit.NANOSECONDS);
        var failure = assertThrows(ExecutionException.class, () -> response.get(10, TimeUnit.SECONDS));
        assertInstanceOf(TimeoutException.class, failure.getCause());
      }
      case FALLBACK -> assertNull(response.completeOnTimeout(null, 0, TimeUnit.NANOSECONDS)
          .get(10, TimeUnit.SECONDS));
    }
  }

  private static AssertionError failOnOutputRelease(BudgetManager budget) {
    var thrown = new AtomicBoolean();
    var cleanupFailure = new AssertionError("synthetic output release notification");
    budget.onRelease(() -> {
      var snapshot = budget.snapshot();
      if (snapshot.allocatedBytes() == 0 && snapshot.operations() == 0 && thrown.compareAndSet(false, true)) {
        throw cleanupFailure;
      }
    });
    return cleanupFailure;
  }

  private static void assertSuppressedCleanupFailure(Throwable primary, AssertionError cleanupFailure) {
    assertEquals(1, primary.getSuppressed().length);
    assertSame(cleanupFailure, primary.getSuppressed()[0]);
  }
}
