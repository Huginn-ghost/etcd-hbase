package io.etcdhbase.core.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.ReadProjection;
import io.etcdhbase.core.storage.ScanOperation;
import io.etcdhbase.core.storage.ScanSource;
import io.etcdhbase.core.storage.StoragePage;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ExistsExecutorTest {
  @Test
  void aPositiveCanStopBeforeOtherBucketsAndDoesNotFetchAnyValues() throws Exception {
    var live = ScanFixtures.live(2, 8192);
    var source = new FrozenScanSource(List.of(List.of(ScanFixtures.record(new byte[] {1}, true)), List.of(live), List.of(ScanFixtures.live(3, 8192))));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline(); var account = budget.admit("public", scope, ScanFixtures.memory(1, 4096));
        var scheduler = new ScanScheduler(budget, Duration.ofSeconds(1));
        var executor = new ExistsExecutor(scheduler.bind(source, account), ScanFixtures.template(), 3, scope)) {
      assertEquals(1, executor.execute().join().count());
      assertEquals(2, source.requests.size());
      assertTrue(source.requests.stream().allMatch(request -> request.projection() == ReadProjection.METADATA));
      assertEquals(0, budget.snapshot().allocatedBytes());
    }
  }

  @Test
  void aNegativeRequiresAllBucketsAndErrorsNeverBecomeZero() throws Exception {
    var source = new FrozenScanSource(List.of(List.of(), List.of(ScanFixtures.record(new byte[] {1}, true)), List.of()));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline(); var account = budget.admit("public", scope, ScanFixtures.memory(1, 4096));
        var scheduler = new ScanScheduler(budget, Duration.ofSeconds(1));
        var executor = new ExistsExecutor(scheduler.bind(source, account), ScanFixtures.template(), 3, scope)) {
      assertEquals(0, executor.execute().join().count());
      assertEquals(3, source.requests.size());
    }
    ScanSource failing = request -> new ScanOperation() {
      @Override public CompletionStage<StoragePage> completion() { return CompletableFuture.failedStage(new IllegalStateException("synthetic")); }
      @Override public void close() {}
    };
    try (var scope = RequestScope.withoutDeadline(); var executor = new ExistsExecutor(failing, ScanFixtures.template(), 3, scope)) {
      assertThrows(CompletionException.class, () -> executor.execute().join());
    }
  }

  @Test
  void pointExistenceReadsMetadataAtTheRequestedRevisionAndReturnsOnlyZeroOrOne() throws Exception {
    var key = ByteKey.copyOf(new byte[] {1});
    var store = new FrozenRecordStore(List.of(List.of(ScanFixtures.live(1, 8192))));
    var budget = ScanFixtures.budget();
    try (var scope = RequestScope.withoutDeadline(); var account = budget.admit("public", scope, ScanFixtures.memory(1, 4096))) {
      assertEquals(1, ExistsExecutor.point(store, key, 7, account).join());
      assertEquals(List.of(new FrozenRecordStore.Get(key, 7, ReadProjection.METADATA)), store.gets);
      assertEquals(0, budget.snapshot().allocatedBytes());
      assertEquals(0, ExistsExecutor.point(store, ByteKey.empty(), 7, account).join());
    }
  }

  @Test
  void cancellationSettlesBeforeFatalCleanupEscapesAndRepeatedCloseRemainsSafe() {
    var physical = new CompletableFuture<StoragePage>();
    var closes = new AtomicInteger();
    var fatal = new AssertionError("synthetic fatal close failure");
    try (var scope = RequestScope.withoutDeadline();
        var executor = new ExistsExecutor(controlled(physical, closes, fatal),
            ScanFixtures.template(), 1, scope)) {
      var query = executor.execute();
      assertFalse(query.isDone());
      assertSame(fatal, assertThrows(AssertionError.class, executor::close));
      assertTrue(query.isDone());
      var failure = assertInstanceOf(BackendFailure.class,
          assertThrows(CompletionException.class, query::join).getCause());
      assertEquals(BackendFailure.Category.CANCELLED, failure.category());
      assertEquals(List.of(fatal), List.of(failure.getSuppressed()));
      executor.close();
      scope.close();
      assertTrue(scope.cleanupCompletion().toCompletableFuture().isDone());
      assertEquals(1, closes.get());
      assertTrue(physical.complete(new StoragePage(List.of(ScanFixtures.live(1, 0)), true, new StoragePage.Cost(1, 1, 1))));
      assertTrue(query.isCompletedExceptionally());
      assertSame(failure, assertThrows(CompletionException.class, query::join).getCause());
      assertEquals(1, closes.get());
    }
  }

  @Test
  void cancellationCompletesWithNormalOrExceptionalCleanupWithoutReturningZero() {
    for (Throwable cleanup : new Throwable[] {null, new IllegalStateException("synthetic close failure")}) {
      var physical = new CompletableFuture<StoragePage>();
      var closes = new AtomicInteger();
      try (var scope = RequestScope.withoutDeadline();
          var executor = new ExistsExecutor(controlled(physical, closes, cleanup),
              ScanFixtures.template(), 1, scope)) {
        var query = executor.execute();
        executor.close();
        var failure = assertInstanceOf(BackendFailure.class,
            assertThrows(CompletionException.class, query::join).getCause());
        assertEquals(BackendFailure.Category.CANCELLED, failure.category());
        assertEquals(cleanup == null ? List.of() : List.of(cleanup), List.of(failure.getSuppressed()));
        executor.close();
        assertEquals(1, closes.get());
      }
    }
  }

  @Test
  void aPositivePageWithFatalCleanupFailsInsteadOfReportingExistence() {
    var physical = new CompletableFuture<StoragePage>();
    var closes = new AtomicInteger();
    var fatal = new AssertionError("synthetic positive-page close failure");
    try (var scope = RequestScope.withoutDeadline();
        var executor = new ExistsExecutor(controlled(physical, closes, fatal),
            ScanFixtures.template(), 1, scope)) {
      var query = executor.execute();
      physical.complete(new StoragePage(List.of(ScanFixtures.live(1, 0)), true, new StoragePage.Cost(1, 1, 1)));
      assertTrue(query.isDone());
      assertSame(fatal, assertThrows(CompletionException.class, query::join).getCause());
      executor.close();
      assertEquals(1, closes.get());
    }
  }

  @Test
  void aBackendFailureRetainsItsCauseWhenPhysicalCleanupAlsoFailsFatally() {
    var physical = new CompletableFuture<StoragePage>();
    var closes = new AtomicInteger();
    var fatal = new AssertionError("synthetic backend close failure");
    var backend = new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    try (var scope = RequestScope.withoutDeadline();
        var executor = new ExistsExecutor(controlled(physical, closes, fatal),
            ScanFixtures.template(), 1, scope)) {
      var query = executor.execute();
      physical.completeExceptionally(backend);
      assertTrue(query.isDone());
      assertSame(backend, assertThrows(CompletionException.class, query::join).getCause());
      assertTrue(List.of(backend.getSuppressed()).contains(fatal));
      executor.close();
      assertEquals(1, closes.get());
    }
  }

  @Test
  void finalPinnedReadPreservesAnAsynchronousFatalError() {
    var store = new FrozenRecordStore(List.of(List.of(ScanFixtures.live(1, 0))));
    var finish = new CompletableFuture<Void>();
    var fatal = new AssertionError("synthetic asynchronous pin completion fatal");
    store.finishReadFuture = finish;
    try (var scope = RequestScope.withoutDeadline();
        var executor = new ExistsExecutor(store, ScanFixtures.template(), 1, scope, store)) {
      var query = executor.execute();
      assertFalse(query.isDone());
      finish.completeExceptionally(fatal);

      assertSame(fatal, assertThrows(CompletionException.class, query::join).getCause());
      assertEquals(1, store.finishReadCalls);
    }
  }

  @Test
  void finalPinnedReadPreservesAnAsynchronousBackendFailure() {
    var store = new FrozenRecordStore(List.of(List.of(ScanFixtures.live(1, 0))));
    var backend = new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    store.finishReadFuture = CompletableFuture.failedFuture(backend);
    try (var scope = RequestScope.withoutDeadline();
        var executor = new ExistsExecutor(store, ScanFixtures.template(), 1, scope, store)) {
      var query = executor.execute();

      assertSame(backend, assertThrows(CompletionException.class, query::join).getCause());
      assertEquals(1, store.finishReadCalls);
    }
  }

  @Test
  void finalPinnedReadPreservesASynchronouslyThrownError() {
    var store = new FrozenRecordStore(List.of(List.of(ScanFixtures.live(1, 0))));
    var fatal = new AssertionError("synthetic synchronous pin completion fatal");
    store.synchronousFinishReadError = fatal;
    var physical = new CompletableFuture<StoragePage>();
    var closes = new AtomicInteger();
    try (var scope = RequestScope.withoutDeadline();
        var executor = new ExistsExecutor(controlled(physical, closes, null),
            ScanFixtures.template(), 1, scope, store)) {
      var query = executor.execute();
      physical.complete(new StoragePage(List.of(ScanFixtures.live(1, 0)), true,
          new StoragePage.Cost(1, 1, 1)));

      assertSame(fatal, assertThrows(CompletionException.class, query::join).getCause());
      assertEquals(1, store.finishReadCalls);
      assertEquals(1, closes.get());
    }
  }

  private static ScanSource controlled(CompletableFuture<StoragePage> physical, AtomicInteger closes,
      Throwable closeFailure) {
    return request -> new ScanOperation() {
      private boolean closed;
      @Override public CompletionStage<StoragePage> completion() { return physical; }
      @Override public synchronized void close() {
        if (closed) return;
        closed = true;
        closes.incrementAndGet();
        if (closeFailure instanceof Error fatal) throw fatal;
        if (closeFailure instanceof RuntimeException failure) throw failure;
      }
    };
  }
}
