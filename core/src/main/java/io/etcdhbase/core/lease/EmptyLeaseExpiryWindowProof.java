package io.etcdhbase.core.lease;

import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Request-scoped evidence that every bucket of one closed expiry window was empty. */
public final class EmptyLeaseExpiryWindowProof {
  public static final int MAX_BUCKETS = 16;
  private static final long SCAN_BYTES = 32L << 10;
  private static final long PAGE_MEMORY = 48L << 10;
  private final SystemRecordStore records;
  private final LeaseExpiryCheckpoint before;
  private final LeaseExpiryCheckpoint after;
  private final RequestScope scope;

  private EmptyLeaseExpiryWindowProof(SystemRecordStore records, LeaseExpiryCheckpoint before,
      LeaseExpiryCheckpoint after, RequestScope scope) {
    this.records = records;
    this.before = before;
    this.after = after;
    this.scope = scope;
  }

  /** Scans sequentially under the caller's bounded account; a non-empty page is not evidence. */
  public static CompletableFuture<Optional<EmptyLeaseExpiryWindowProof>> capture(
      SystemRecordStore records, LeaseExpiryCheckpoint before, LeaseExpiryCheckpoint after,
      RequestScope scope, BudgetManager.Account account, Consumer<SystemRecordPage> observedPage) {
    Objects.requireNonNull(records, "records");
    Objects.requireNonNull(before, "before");
    Objects.requireNonNull(after, "after");
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(account, "account");
    Objects.requireNonNull(observedPage, "observedPage");
    if (!account.belongsTo(scope)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("expiry proof account differs from scope"));
    }
    try {
      requireEmptyAdvance(before, after);
    } catch (IllegalArgumentException invalid) {
      return CompletableFuture.failedFuture(invalid);
    }
    if (before.bucketCount() > MAX_BUCKETS) return CompletableFuture.completedFuture(Optional.empty());
    final BudgetManager.Lease memory;
    try {
      memory = account.tryRetain(BudgetManager.Memory.PAGE, PAGE_MEMORY)
          .orElseThrow(() -> new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      retainUntilDrain(scope, memory);
      retainUntilDrain(scope, account.tryRetain(BudgetManager.Memory.IO, SCAN_BYTES)
          .orElseThrow(() -> new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT)));
      retainUntilDrain(scope, account.tryAcquire(BudgetManager.Work.scan())
          .orElseThrow(() -> new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT)));
    } catch (BackendFailure | RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    var drained = new CompletableFuture<Void>();
    if (!scope.startIfOpen(() -> scope.trackPhysicalProducer(drained))) {
      return CompletableFuture.failedFuture(new BackendFailure(scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
    }
    CompletableFuture<Optional<EmptyLeaseExpiryWindowProof>> operation;
    try {
      operation = scan(records, before, after, scope, account, observedPage, 0)
          .thenApply(empty -> empty ? Optional.of(new EmptyLeaseExpiryWindowProof(records, before, after, scope))
              : Optional.empty());
    } catch (RuntimeException | Error failure) {
      drained.complete(null);
      throw failure;
    }
    operation.whenComplete((ignored, failure) -> drained.complete(null));
    return operation.copy();
  }

  /** A proof cannot authorize another store, checkpoint pair, or unrelated request. */
  public boolean proves(SystemRecordStore expectedRecords, LeaseExpiryCheckpoint expectedBefore,
      LeaseExpiryCheckpoint expectedAfter, RequestScope expectedScope) {
    return records == expectedRecords && before.equals(expectedBefore) && after.equals(expectedAfter)
        && (scope == expectedScope || expectedScope.isDirectChildOf(scope))
        && !scope.isClosed() && !scope.isDeadlineExceeded();
  }

  public boolean belongsTo(RequestScope expectedScope) {
    return scope == expectedScope && !scope.isClosed() && !scope.isDeadlineExceeded();
  }

  private static CompletableFuture<Boolean> scan(SystemRecordStore records, LeaseExpiryCheckpoint before,
      LeaseExpiryCheckpoint after, RequestScope scope, BudgetManager.Account account,
      Consumer<SystemRecordPage> observedPage, int bucket) {
    if (bucket == before.bucketCount()) return CompletableFuture.completedFuture(true);
    if (scope.isClosed() || scope.isDeadlineExceeded()) return CompletableFuture.failedFuture(
        new BackendFailure(scope.isDeadlineExceeded() ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
    return records.scanExpiryWindow(bucket, before.position().windowStartInclusive(),
        after.position().windowStartInclusive(), Optional.empty(), 1, SCAN_BYTES, scope).thenCompose(page -> {
          try {
            account.chargeInternalScanPage(page.physicalRows(), page.encodedBytes(), page.scanRpcCalls());
            observedPage.accept(page);
          } catch (BackendFailure | RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
          }
          if (!page.entries().isEmpty() || !page.exhausted()) return CompletableFuture.completedFuture(false);
          return scan(records, before, after, scope, account, observedPage, bucket + 1);
        });
  }

  private static void requireEmptyAdvance(LeaseExpiryCheckpoint before, LeaseExpiryCheckpoint after) {
    if (!before.position().idle() || !after.position().idle()
        || after.position().windowStartInclusive() <= before.position().windowStartInclusive()
        || after.ownerEpoch() < before.ownerEpoch() || after.sequence() <= before.sequence()
        || after.bucketCount() != before.bucketCount() || after.protectedSequence() < before.protectedSequence()
        || after.protectedSequence() < before.sequence()
        || after.protectedSequence() == Long.MAX_VALUE || after.sequence() != after.protectedSequence() + 1
        || after.trustedTimeLowerEpochMillis() < before.trustedTimeLowerEpochMillis()) {
      throw new IllegalArgumentException("invalid empty expiry window progress");
    }
  }

  private static void retainUntilDrain(RequestScope scope, BudgetManager.Lease lease) {
    var released = new CompletableFuture<Void>();
    try {
      scope.registerScopedCleanup(() -> scope.physicalProducersCompletion().whenComplete(
          (ignored, failure) -> releaseLease(lease, released)), released);
    } catch (RuntimeException | Error failure) {
      lease.close();
      throw failure;
    }
  }

  private static void releaseLease(BudgetManager.Lease lease, CompletableFuture<Void> released) {
    try {
      lease.close();
      released.complete(null);
    } catch (RuntimeException | Error cleanup) {
      released.completeExceptionally(cleanup);
    }
  }
}
