package io.etcdhbase.core.lease;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class EmptyLeaseExpiryWindowProofTest {
  @Test
  void proofRequiresAllBucketsAndBindsStoreCheckpointsAndScope() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      var calls = new AtomicInteger();
      var records = new TestStore((bucket, start, stop) -> {
        assertEquals(calls.getAndIncrement(), bucket);
        assertEquals(100L, start);
        assertEquals(201L, stop);
        return emptyPage();
      });
      var before = checkpoint(10, 9, 3, 100, 100);
      var after = checkpoint(11, 10, 3, 200, 201);
      var account = account(scope, 10);
      var observed = new AtomicInteger();
      var proof = EmptyLeaseExpiryWindowProof.capture(records, before, after, scope, account,
          ignored -> observed.incrementAndGet()).join().orElseThrow();
      assertEquals(3, calls.get());
      assertEquals(3, observed.get());
      assertTrue(proof.proves(records, before, after, scope));
      assertFalse(proof.proves(new TestStore((bucket, start, stop) -> emptyPage()), before, after, scope));
      assertFalse(proof.proves(records, before, checkpoint(12, 11, 3, 200, 201), scope));
      try (var unrelated = RequestScope.withTimeout(Duration.ofSeconds(5))) {
        assertFalse(proof.proves(records, before, after, unrelated));
      }
      try (var child = scope.childWithTimeoutNanos(Duration.ofSeconds(1).toNanos())) {
        assertTrue(proof.proves(records, before, after, child));
      }
      assertThrows(IllegalArgumentException.class,
          () -> LeaseExpiryCheckpoint.requireForwardProgress(before, after));
    }
  }

  @Test
  void liveCandidateOrUnfinishedPageCannotProduceProof() throws Exception {
    for (boolean live : new boolean[] {true, false}) {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
        var identity = ByteKey.copyOf(new byte[] {1});
        var page = live
            ? new SystemRecordPage(List.of(new SystemRecordEntry(identity, identity)), Optional.of(identity), true, 2)
            : new SystemRecordPage(List.of(), Optional.of(identity), false, 1, 1, 1, List.of(identity));
        var records = new TestStore((bucket, start, stop) -> page);
        var result = EmptyLeaseExpiryWindowProof.capture(records, checkpoint(10, 9, 2, 100, 100),
            checkpoint(11, 10, 2, 200, 201), scope, account(scope, 10), ignored -> {}).join();
        assertTrue(result.isEmpty());
      }
    }
  }

  @Test
  void budgetExhaustionCannotProduceProof() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      var records = new TestStore((bucket, start, stop) -> emptyPage());
      assertThrows(CompletionException.class, () -> EmptyLeaseExpiryWindowProof.capture(records,
          checkpoint(10, 9, 2, 100, 100), checkpoint(11, 10, 2, 200, 201),
          scope, account(scope, 1), ignored -> {}).join());
    }
  }

  private static LeaseExpiryCheckpoint checkpoint(long sequence, long protectedSequence, int buckets,
      long trustedTime, long position) {
    return new LeaseExpiryCheckpoint(1, sequence, buckets, protectedSequence, trustedTime,
        LeaseExpiryCheckpoint.idleAt(position));
  }

  private static SystemRecordPage emptyPage() {
    return new SystemRecordPage(List.of(), Optional.empty(), true, 0);
  }

  private static BudgetManager.Account account(RequestScope scope, long pages) throws Exception {
    var limits = new BudgetManager.Limits(4, 4, 4, 4, 4, 1_000_000, 16L << 20);
    return new BudgetManager(limits, Map.of("group", limits), limits).admit("group", scope,
        new BudgetManager.Reservation(4096, 64L << 10, 1L << 20, 0, 0),
        new BudgetManager.ReadLimits(100, 1L << 20, 100, pages, 100));
  }

  private interface Window { SystemRecordPage scan(int bucket, long start, long stop); }

  private record TestStore(Window window) implements SystemRecordStore {
    @Override public CompletableFuture<SystemRecordPage> scanExpiryWindow(int bucket, long start, long stop,
        Optional<ByteKey> after, int maximumEntries, long maximumBytes, RequestScope scope) {
      assertTrue(after.isEmpty());
      assertEquals(1, maximumEntries);
      return CompletableFuture.completedFuture(window.scan(bucket, start, stop));
    }
    @Override public CompletableFuture<Optional<ByteKey>> read(SystemRecordType type, ByteKey identity,
        RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public int bucket(SystemRecordType type, ByteKey identity) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<CreateResult> createIfAbsent(SystemRecordType type, ByteKey identity,
        ByteKey value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Boolean> compareAndSet(SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) { throw new UnsupportedOperationException(); }
  }
}
