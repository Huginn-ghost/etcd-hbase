package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.lease.ExpiryCandidateIdentity;
import io.etcdhbase.core.lease.ExpiryCandidateRecord;
import io.etcdhbase.core.lease.LeaseExpiryCandidateGcPlanner;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Retires only stale expiry-index rows after the J43 and J52 evidence is re-read. */
final class HBaseLeaseExpiryCandidateGcAdapter {
  static final int MAX_PAGE_ENTRIES = 64;
  static final long MAX_PAGE_BYTES = 1L << 20;
  static final int MAX_PAGE_STORAGE_OPERATIONS = 4_096;
  static final long MAX_PAGE_REQUEST_PAYLOAD_BYTES = 1L << 20;
  static final int MAX_PROTECTED_VIEW_SEQUENCES = 128;

  /**
   * The completion flag applies only to the requested bucket within the expiry window.
   * Cursor output is safe to persist only through the last confirmed tombstone or retirement.
   */
  record PageResult(Optional<ByteKey> nextAfterIdentity, boolean bucketComplete,
      int confirmedRetirements, Optional<LeaseExpiryCandidateGcPlanner.Assessment> deferred,
      boolean retirementUnconfirmed, boolean budgetExhausted) {
    PageResult {
      Objects.requireNonNull(nextAfterIdentity, "nextAfterIdentity");
      Objects.requireNonNull(deferred, "deferred");
      if (confirmedRetirements < 0 || deferred.isPresent() && retirementUnconfirmed
          || bucketComplete && (deferred.isPresent() || retirementUnconfirmed || budgetExhausted)) {
        throw new IllegalArgumentException("invalid Lease expiry GC page result");
      }
    }
  }

  /** Exact observed cost for a bounded expiry-window scan. */
  record ScanCost(long physicalRows, long encodedBytes, long scanRpcCalls) {
    ScanCost {
      if (physicalRows < 0 || encodedBytes < 0 || scanRpcCalls < 1) {
        throw new IllegalArgumentException("invalid Lease expiry GC scan cost");
      }
    }
  }

  record BudgetSnapshot(int startedOperations, long requestPayloadBytes, long scanPhysicalRows,
      long scanEncodedBytes, long scanRpcCalls, long startedScanRpcCalls, boolean exhausted) {}

  /**
   * One page-wide admission budget. Every HBase operation start, including scan continuations,
   * consumes it; the bounded scan also reserves its maximum row and result-byte cost before start.
   * The required duration is applied to a child request scope and capped by its parent deadline.
   */
  static class PageBudget implements RequestScope.StorageOperationGate {
    private final long maximumDurationNanos;
    private final int maximumStorageOperations;
    private final long maximumRequestPayloadBytes;
    private final int maximumScanRows;
    private final long maximumScanBytes;
    private int startedOperations;
    private long requestPayloadBytes;
    private int scanRowsReserved;
    private long scanBytesReserved;
    private int scanRowsUsed;
    private long scanBytesUsed;
    private long scanRpcCalls;
    private long startedScanRpcCalls;
    private boolean exhausted;

    PageBudget(long maximumDurationNanos) {
      this(maximumDurationNanos, MAX_PAGE_STORAGE_OPERATIONS,
          MAX_PAGE_REQUEST_PAYLOAD_BYTES, MAX_PAGE_ENTRIES + 1, MAX_PAGE_BYTES);
    }

    PageBudget(long maximumDurationNanos, int maximumStorageOperations,
        long maximumRequestPayloadBytes, int maximumScanRows, long maximumScanBytes) {
      if (maximumDurationNanos <= 0 || maximumDurationNanos == Long.MAX_VALUE
          || maximumStorageOperations < 0 || maximumRequestPayloadBytes < 0
          || maximumScanRows < 0 || maximumScanBytes < 0) {
        throw new IllegalArgumentException("invalid Lease expiry GC page budget");
      }
      this.maximumDurationNanos = maximumDurationNanos;
      this.maximumStorageOperations = maximumStorageOperations;
      this.maximumRequestPayloadBytes = maximumRequestPayloadBytes;
      this.maximumScanRows = maximumScanRows;
      this.maximumScanBytes = maximumScanBytes;
    }

    long maximumDurationNanos() {
      return maximumDurationNanos;
    }

    @Override
    public synchronized boolean tryStart(long logicalRequestPayloadBytes) {
      if (logicalRequestPayloadBytes < 0) {
        throw new IllegalArgumentException("storage request payload bytes must not be negative");
      }
      if (exhausted || startedOperations >= maximumStorageOperations
          || logicalRequestPayloadBytes > maximumRequestPayloadBytes - requestPayloadBytes) {
        exhausted = true;
        return false;
      }
      startedOperations++;
      requestPayloadBytes += logicalRequestPayloadBytes;
      return true;
    }

    synchronized Optional<ScanReservation> reserveScan(int maximumEntries, long maximumBytes) {
      int reservedRows = Math.addExact(maximumEntries, 1);
      if (exhausted || reservedRows > maximumScanRows - scanRowsUsed - scanRowsReserved
          || maximumBytes > maximumScanBytes - scanBytesUsed - scanBytesReserved) {
        exhausted = true;
        return Optional.empty();
      }
      scanRowsReserved += reservedRows;
      scanBytesReserved += maximumBytes;
      return Optional.of(new ScanReservation(this, reservedRows, maximumBytes,
          startedScanRpcCalls));
    }

    @Override
    public synchronized void onScanRpcStarted() {
      startedScanRpcCalls = Math.addExact(startedScanRpcCalls, 1);
    }

    private synchronized void completeScan(ScanReservation reservation, ScanCost cost) {
      reservation.requireOwner(this);
      if (reservation.settled) throw new IllegalStateException("scan reservation was already settled");
      if (cost.physicalRows() > reservation.reservedRows
          || cost.encodedBytes() > reservation.reservedBytes) {
        throw new IllegalStateException("expiry scan exceeded its admitted page budget");
      }
      long admittedScanRpcCalls = startedScanRpcCalls - reservation.startedScanRpcCalls;
      if (cost.scanRpcCalls() != admittedScanRpcCalls) {
        throw new IllegalStateException("expiry scan RPC count differs from admitted scan starts");
      }
      scanRowsReserved -= reservation.reservedRows;
      scanBytesReserved -= reservation.reservedBytes;
      scanRowsUsed = Math.addExact(scanRowsUsed, Math.toIntExact(cost.physicalRows()));
      scanBytesUsed = Math.addExact(scanBytesUsed, cost.encodedBytes());
      scanRpcCalls = Math.addExact(scanRpcCalls, cost.scanRpcCalls());
      reservation.settled = true;
    }

    private synchronized void releaseScan(ScanReservation reservation) {
      reservation.requireOwner(this);
      if (reservation.settled) return;
      scanRowsReserved -= reservation.reservedRows;
      scanBytesReserved -= reservation.reservedBytes;
      reservation.settled = true;
    }

    synchronized void exhaust() {
      exhausted = true;
    }

    synchronized boolean isExhausted() {
      return exhausted;
    }

    synchronized BudgetSnapshot snapshot() {
      return new BudgetSnapshot(startedOperations, requestPayloadBytes, scanRowsUsed,
          scanBytesUsed, scanRpcCalls, startedScanRpcCalls, exhausted);
    }
  }

  private static final class ScanReservation implements AutoCloseable {
    private final PageBudget owner;
    private final int reservedRows;
    private final long reservedBytes;
    private final long startedScanRpcCalls;
    private boolean settled;

    private ScanReservation(PageBudget owner, int reservedRows, long reservedBytes,
        long startedScanRpcCalls) {
      this.owner = owner;
      this.reservedRows = reservedRows;
      this.reservedBytes = reservedBytes;
      this.startedScanRpcCalls = startedScanRpcCalls;
    }

    void complete(ScanCost cost) {
      owner.completeScan(this, cost);
    }

    private void requireOwner(PageBudget expected) {
      if (owner != expected) throw new IllegalArgumentException("foreign scan reservation");
    }

    @Override
    public void close() {
      owner.releaseScan(this);
    }
  }

  private final HBaseSystemRecordStore records;

  HBaseLeaseExpiryCandidateGcAdapter(HBaseSystemRecordStore records) {
    this.records = Objects.requireNonNull(records, "records");
  }

  CompletableFuture<PageResult> processWindow(int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, Optional<ByteKey> afterIdentity,
      int maximumEntries, long maximumBytes, PageBudget pageBudget,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    Objects.requireNonNull(window, "window");
    Objects.requireNonNull(afterIdentity, "afterIdentity");
    Objects.requireNonNull(pageBudget, "pageBudget");
    Objects.requireNonNull(permit, "permit");
    Objects.requireNonNull(scope, "scope");
    if (bucket < 0 || bucket >= records.bucketCount()
        || maximumEntries < 1 || maximumEntries > MAX_PAGE_ENTRIES
        || maximumBytes < 1 || maximumBytes > MAX_PAGE_BYTES) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("Lease expiry GC page is outside its bounds"));
    }

    final RequestScope pageScope;
    final SystemRecordRetirement.Permit pagePermit;
    try {
      permit.requireUsable(records.profileFingerprint(), scope);
      pageScope = scope.childWithTimeoutAndStorageOperationGate(
          pageBudget.maximumDurationNanos(), pageBudget);
      pagePermit = permit.deriveForChildScope(pageScope);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    scope.trackPhysicalProducer(pageScope.physicalProducersCompletion());
    var pageCleanup = scope.registerScopedCleanup(pageScope, pageScope.physicalProducersCompletion());
    CompletableFuture<PageResult> work;
    try {
      work = processReadyWindow(pagePermit, pageScope, bucket, window, afterIdentity,
          maximumEntries, maximumBytes, pageBudget);
    } catch (RuntimeException failure) {
      work = CompletableFuture.failedFuture(failure);
    }
    return work.exceptionallyCompose(failure -> {
      if (isStorageBudgetExceeded(failure)) {
        pageBudget.exhaust();
        return CompletableFuture.completedFuture(budgetResult(afterIdentity, 0, false));
      }
      return CompletableFuture.failedFuture(CompletionFailures.unwrapCompletion(failure));
    }).whenComplete((ignored, failure) -> {
      try {
        pageCleanup.close();
      } catch (Exception cleanupFailure) {
        if (failure != null) failure.addSuppressed(cleanupFailure);
        else throw new CompletionException(cleanupFailure);
      }
    });
  }

  private CompletableFuture<PageResult> processReadyWindow(SystemRecordRetirement.Permit permit,
      RequestScope scope, int bucket, LeaseExpiryCandidateGcPlanner.ExpiryWindow window,
      Optional<ByteKey> afterIdentity, int maximumEntries, long maximumBytes,
      PageBudget pageBudget) {
    return readControlState(scope).thenCompose(control ->
        processControlState(control, permit, scope, bucket, window, afterIdentity,
            maximumEntries, maximumBytes, pageBudget));
  }

  private CompletableFuture<CommitState> readControlState(RequestScope scope) {
    return records.controlStore().read(scope).thenApply(found -> found.orElseThrow(
        () -> new IllegalStateException("missing Lease expiry GC control state")).state());
  }

  private CompletableFuture<PageResult> processControlState(CommitState control,
      SystemRecordRetirement.Permit permit, RequestScope scope, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, Optional<ByteKey> afterIdentity,
      int maximumEntries, long maximumBytes, PageBudget pageBudget) {
    if (!control.supportsLeaseExpiryCheckpoints() || !records.supportsLeaseExpiryCheckpoints()) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("Lease expiry GC requires durable J43 checkpoints"));
    }
    if (control.ownerEpoch() != permit.authority().owner().epoch()
        || control.ownerInstance().filter(permit.authority().owner().instance()::equals).isEmpty()) {
      return CompletableFuture.failedFuture(
          new io.etcdhbase.core.error.BackendFailure(
              io.etcdhbase.core.error.BackendFailure.Category.UNAVAILABLE));
    }
    if (control.publication().isPresent()
        || control.publishedSequence() > control.finalizedSequence()) {
      return CompletableFuture.completedFuture(new PageResult(afterIdentity, false, 0,
          Optional.of(new LeaseExpiryCandidateGcPlanner.Assessment(
              LeaseExpiryCandidateGcPlanner.Decision.RETAIN,
              LeaseExpiryCandidateGcPlanner.Reason.PENDING_LEASE_WORK)), false, false));
    }
    if (permit.safeSequence() > control.finalizedSequence()) {
      return CompletableFuture.failedFuture(new IllegalStateException(
          "Lease expiry GC permit is ahead of finalized control state"));
    }
    return validateAuthorityAndScan(control, permit, scope, bucket, window, afterIdentity,
        maximumEntries, maximumBytes, pageBudget);
  }

  private CompletableFuture<PageResult> validateAuthorityAndScan(CommitState control,
      SystemRecordRetirement.Permit permit, RequestScope scope, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, Optional<ByteKey> afterIdentity,
      int maximumEntries, long maximumBytes, PageBudget pageBudget) {
    var authority = new SystemRecordGcAuthority(records);
    return authority.validate(permit, scope).thenCompose(protections ->
        readCheckpoint(control.finalizedSequence(), scope).thenCompose(checkpoint ->
            scanEligibleWindow(control, checkpoint, protections, permit, scope, bucket, window,
                afterIdentity, maximumEntries, maximumBytes, pageBudget)));
  }

  private CompletableFuture<PageResult> scanEligibleWindow(CommitState control,
      LeaseExpiryCheckpoint checkpoint, List<SnapshotGcBoundary.Protection> protections,
      SystemRecordRetirement.Permit permit, RequestScope scope, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, Optional<ByteKey> afterIdentity,
      int maximumEntries, long maximumBytes, PageBudget pageBudget) {
    var windowBlock = assessWindow(checkpoint, window, control.ownerEpoch(),
        control.finalizedSequence());
    if (windowBlock.isPresent()) {
      return CompletableFuture.completedFuture(new PageResult(afterIdentity, false, 0,
          windowBlock, false, false));
    }
    Optional<ScanReservation> reservation = pageBudget.reserveScan(maximumEntries, maximumBytes);
    if (reservation.isEmpty()) {
      return CompletableFuture.completedFuture(budgetResult(afterIdentity, 0, false));
    }
    ScanReservation scanReservation = reservation.orElseThrow();
    return records.scanExpiryWindow(bucket, window.startInclusive(), window.stopExclusive(),
            afterIdentity, maximumEntries, maximumBytes, scope)
        .thenCompose(page -> {
          ScanCost cost = new ScanCost(page.physicalRows(), page.encodedBytes(),
              page.scanRpcCalls());
          scanReservation.complete(cost);
          if (pageBudget.isExhausted()) {
            return CompletableFuture.completedFuture(budgetResult(afterIdentity, 0, false));
          }
          return processEntries(page, bucket, window, control, checkpoint, permit,
              protections, scope, 0, 0, afterIdentity, pageBudget);
        }).whenComplete((ignored, failure) -> {
          if (failure != null) scanReservation.close();
        });
  }

  private CompletableFuture<LeaseExpiryCheckpoint> readCheckpoint(long finalizedSequence,
      RequestScope scope) {
    return records.latestAtOrBefore(SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
        LeaseExpiryCheckpoint.routePrefix(), finalizedSequence, scope).thenApply(found -> {
          SystemRecordEntry entry = found.orElseThrow(
              () -> new IllegalStateException("finalized Lease expiry checkpoint is missing"));
          LeaseExpiryCheckpoint checkpoint = LeaseExpiryCheckpoint.decode(entry.value());
          if (LeaseExpiryCheckpoint.sequence(entry.identity()) != checkpoint.sequence()
              || checkpoint.sequence() > finalizedSequence) {
            throw new IllegalStateException("Lease expiry checkpoint identity is not finalized");
          }
          if (checkpoint.bucketCount() != records.bucketCount()) {
            throw new IllegalStateException("Lease expiry checkpoint bucket count differs from storage");
          }
          return checkpoint;
        });
  }

  private CompletableFuture<Optional<LeaseState>> readLease(long leaseId, long sequence,
      RequestScope scope) {
    return records.latestAtOrBefore(SystemRecordType.LEASE_STATE,
        LeaseRecordIdentity.routePrefix(leaseId), sequence, scope).thenApply(found -> {
          if (found.isEmpty()) return Optional.empty();
          SystemRecordEntry entry = found.orElseThrow();
          LeaseState state = LeaseStateMessages.decode(entry.value());
          if (LeaseRecordIdentity.leaseId(entry.identity()) != leaseId
              || LeaseRecordIdentity.sequence(entry.identity()) != state.sequence()
              || state.identity().leaseId() != leaseId || state.sequence() > sequence) {
            throw new IllegalStateException("Lease state differs from its finalized version identity");
          }
          return Optional.of(state);
        });
  }

  private CompletableFuture<List<LeaseExpiryCandidateGcPlanner.ProtectedView>> readProtectedViews(
      ExpiryCandidateIdentity candidate, ExpiryCandidateRecord candidateRecord,
      long finalizedSequence, List<SnapshotGcBoundary.Protection> protections,
      PageBudget pageBudget, RequestScope scope) {
    final List<Long> sequences;
    try {
      sequences = protectedViewSequences(protections);
    } catch (HBaseRequestCompletion.StorageOperationBudgetExceeded failure) {
      pageBudget.exhaust();
      return CompletableFuture.failedFuture(failure);
    }
    var views = new ArrayList<LeaseExpiryCandidateGcPlanner.ProtectedView>(sequences.size());
    CompletableFuture<Void> pending = CompletableFuture.completedFuture(null);
    for (long sequence : sequences) {
      if (sequence == 0 || sequence > finalizedSequence) {
        views.add(new LeaseExpiryCandidateGcPlanner.ProtectedView(sequence, false));
        continue;
      }
      pending = pending.thenCompose(ignored -> readLease(candidate.leaseId(), sequence, scope)
          .thenAccept(state -> views.add(new LeaseExpiryCandidateGcPlanner.ProtectedView(sequence,
              state.filter(value -> references(value, candidate, candidateRecord)).isPresent()))));
    }
    return pending.thenApply(ignored -> List.copyOf(views));
  }

  static List<Long> protectedViewSequences(List<SnapshotGcBoundary.Protection> protections) {
    var sequences = new LinkedHashSet<Long>();
    for (SnapshotGcBoundary.Protection protection : protections) {
      if (sequences.add(protection.requiredSequence())
          && sequences.size() > MAX_PROTECTED_VIEW_SEQUENCES) {
        throw new HBaseRequestCompletion.StorageOperationBudgetExceeded();
      }
    }
    return List.copyOf(sequences);
  }

  private CompletableFuture<PageResult> processEntries(SystemRecordPage page, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, CommitState control,
      LeaseExpiryCheckpoint checkpoint, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope, int index,
      int confirmedRetirements, Optional<ByteKey> lastConfirmedIdentity,
      PageBudget pageBudget) {
    if (index == page.entries().size()) {
      Optional<ByteKey> next = page.lastIdentity().isPresent()
          ? page.lastIdentity() : lastConfirmedIdentity;
      return CompletableFuture.completedFuture(new PageResult(next, page.exhausted(),
          confirmedRetirements, Optional.empty(), false, false));
    }

    return processEntry(page, bucket, window, control, checkpoint, permit, protections, scope,
        index, confirmedRetirements, lastConfirmedIdentity, pageBudget)
        .exceptionallyCompose(failure -> handleEntryFailure(failure, lastConfirmedIdentity,
            confirmedRetirements, pageBudget));
  }

  private CompletableFuture<PageResult> processEntry(SystemRecordPage page, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, CommitState control,
      LeaseExpiryCheckpoint checkpoint, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope, int index,
      int confirmedRetirements, Optional<ByteKey> lastConfirmedIdentity,
      PageBudget pageBudget) {
    SystemRecordEntry entry = page.entries().get(index);
    ExpiryCandidateIdentity candidate = ExpiryCandidateIdentity.decode(entry.identity());
    ExpiryCandidateRecord candidateRecord = ExpiryCandidateRecord.decode(entry.value());
    if (records.bucket(SystemRecordType.EXPIRY_CANDIDATE, entry.identity()) != bucket) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("Lease expiry page contains a candidate from another bucket"));
    }
    return assessCandidate(candidate, candidateRecord, control, checkpoint, window, permit,
        protections, scope, pageBudget)
        .thenCompose(assessment -> {
          if (!assessment.mayRetireCandidateOnly()) {
            return CompletableFuture.completedFuture(new PageResult(lastConfirmedIdentity, false,
                confirmedRetirements, Optional.of(assessment), false, false));
          }
          return retireCandidate(page, bucket, window, control, checkpoint, permit, protections,
              scope, index, entry, confirmedRetirements, lastConfirmedIdentity, pageBudget);
        });
  }

  private CompletableFuture<LeaseExpiryCandidateGcPlanner.Assessment> assessCandidate(
      ExpiryCandidateIdentity candidate, ExpiryCandidateRecord candidateRecord,
      CommitState control, LeaseExpiryCheckpoint checkpoint,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope,
      PageBudget pageBudget) {
    return readLease(candidate.leaseId(), control.finalizedSequence(), scope).thenCompose(lease ->
        readProtectedViews(candidate, candidateRecord, control.finalizedSequence(), protections,
            pageBudget, scope).thenApply(views -> LeaseExpiryCandidateGcPlanner.assess(candidate,
                candidateRecord, lease, checkpoint, window, control.ownerEpoch(),
                control.finalizedSequence(), permit.safeSequence(), views,
                // J43 selects revocation and checkpoint progress together; the finalized
                // control and passed-window checks above rule out a separate durable todo here.
                false)));
  }

  private CompletableFuture<PageResult> retireCandidate(SystemRecordPage page, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, CommitState control,
      LeaseExpiryCheckpoint checkpoint, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope, int index,
      SystemRecordEntry entry, int confirmedRetirements,
      Optional<ByteKey> lastConfirmedIdentity, PageBudget pageBudget) {
    return retireExact(entry, permit, scope)
        .handle((confirmed, failure) -> classifyRetirementOutcome(page, bucket, window, control,
            checkpoint, permit, protections, scope, index, entry, confirmedRetirements,
            lastConfirmedIdentity, pageBudget, confirmed, failure))
        .thenCompose(result -> result);
  }

  private CompletableFuture<PageResult> classifyRetirementOutcome(SystemRecordPage page,
      int bucket, LeaseExpiryCandidateGcPlanner.ExpiryWindow window, CommitState control,
      LeaseExpiryCheckpoint checkpoint, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope, int index,
      SystemRecordEntry entry, int confirmedRetirements,
      Optional<ByteKey> lastConfirmedIdentity, PageBudget pageBudget, Boolean confirmed,
      Throwable failure) {
    if (failure != null) {
      return handleRetirementFailure(failure, lastConfirmedIdentity, confirmedRetirements,
          pageBudget);
    }
    if (!Boolean.TRUE.equals(confirmed)) {
      return CompletableFuture.completedFuture(new PageResult(lastConfirmedIdentity, false,
          confirmedRetirements, Optional.empty(), true, false));
    }
    return continueAfterConfirmedRetirement(page, bucket, window, control, checkpoint, permit,
        protections, scope, index, entry, confirmedRetirements, pageBudget);
  }

  private CompletableFuture<PageResult> handleRetirementFailure(Throwable failure,
      Optional<ByteKey> lastConfirmedIdentity, int confirmedRetirements, PageBudget pageBudget) {
    if (isStorageBudgetExceeded(failure)) {
      pageBudget.exhaust();
      return CompletableFuture.completedFuture(
          budgetResult(lastConfirmedIdentity, confirmedRetirements, true));
    }
    return CompletableFuture.failedFuture(CompletionFailures.unwrapCompletion(failure));
  }

  private CompletableFuture<PageResult> continueAfterConfirmedRetirement(SystemRecordPage page,
      int bucket, LeaseExpiryCandidateGcPlanner.ExpiryWindow window, CommitState control,
      LeaseExpiryCheckpoint checkpoint, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope, int index,
      SystemRecordEntry entry, int confirmedRetirements, PageBudget pageBudget) {
    return processEntries(page, bucket, window, control, checkpoint, permit, protections, scope,
        index + 1, confirmedRetirements + 1, Optional.of(entry.identity()), pageBudget);
  }

  private CompletableFuture<PageResult> handleEntryFailure(Throwable failure,
      Optional<ByteKey> lastConfirmedIdentity, int confirmedRetirements, PageBudget pageBudget) {
    if (isStorageBudgetExceeded(failure)) {
      pageBudget.exhaust();
      return CompletableFuture.completedFuture(
          budgetResult(lastConfirmedIdentity, confirmedRetirements, false));
    }
    return CompletableFuture.failedFuture(CompletionFailures.unwrapCompletion(failure));
  }

  private static boolean isStorageBudgetExceeded(Throwable failure) {
    return CompletionFailures.unwrapCompletion(failure)
        instanceof HBaseRequestCompletion.StorageOperationBudgetExceeded;
  }

  private static PageResult budgetResult(Optional<ByteKey> lastConfirmedIdentity,
      int confirmedRetirements, boolean retirementUnconfirmed) {
    return new PageResult(lastConfirmedIdentity, false, confirmedRetirements,
        Optional.empty(), retirementUnconfirmed, true);
  }

  private CompletableFuture<Boolean> retireExact(SystemRecordEntry entry,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    return records.read(SystemRecordType.EXPIRY_CANDIDATE, entry.identity(), scope)
        .thenCompose(current -> {
          if (current.isPresent() && !current.orElseThrow().equals(entry.value())) {
            return CompletableFuture.completedFuture(false);
          }
          if (current.isEmpty()) {
            return records.readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
                entry.identity(), scope).thenCompose(tombstone -> tombstone.isPresent()
                    ? retireObserved(entry, permit, scope)
                    : CompletableFuture.completedFuture(false));
          }
          return retireObserved(entry, permit, scope);
        });
  }

  private CompletableFuture<Boolean> retireObserved(SystemRecordEntry entry,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    return records.retire(SystemRecordType.EXPIRY_CANDIDATE, entry.identity(), entry.value(),
        permit, SystemRecordRetirement.Reason.UNREFERENCED_CLOSURE, scope)
        .thenApply(outcome -> outcome.retiredNow() || outcome.alreadyRetired());
  }

  private static Optional<LeaseExpiryCandidateGcPlanner.Assessment> assessWindow(
      LeaseExpiryCheckpoint checkpoint, LeaseExpiryCandidateGcPlanner.ExpiryWindow window,
      long currentOwnerEpoch, long finalizedSequence) {
    return LeaseExpiryCandidateGcPlanner.windowBlockReason(checkpoint, window,
        currentOwnerEpoch, finalizedSequence).map(reason -> new LeaseExpiryCandidateGcPlanner.Assessment(
            LeaseExpiryCandidateGcPlanner.Decision.RETAIN, reason));
  }

  private static boolean references(LeaseState state, ExpiryCandidateIdentity candidate,
      ExpiryCandidateRecord candidateRecord) {
    return state.identity().leaseId() == candidate.leaseId()
        && state.identity().incarnation() == candidate.incarnation()
        && state.renewalGeneration() == candidate.renewalGeneration()
        && state.deadlineEpochMillis() == candidate.deadlineEpochMillis()
        && state.expiryCandidateSequence() == candidateRecord.stateSequence();
  }
}
