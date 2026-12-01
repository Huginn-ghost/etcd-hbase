package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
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

/** Retires only stale expiry-index rows after the J43 and J52 evidence is re-read. */
final class HBaseLeaseExpiryCandidateGcAdapter {
  static final int MAX_PAGE_ENTRIES = 64;
  static final long MAX_PAGE_BYTES = 1L << 20;

  /**
   * The completion flag applies only to the requested bucket within the expiry window.
   * Cursor output is safe to persist only through the last confirmed tombstone or retirement.
   */
  record PageResult(Optional<ByteKey> nextAfterIdentity, boolean bucketComplete,
      int confirmedRetirements, Optional<LeaseExpiryCandidateGcPlanner.Assessment> deferred,
      boolean retirementUnconfirmed) {
    PageResult {
      Objects.requireNonNull(nextAfterIdentity, "nextAfterIdentity");
      Objects.requireNonNull(deferred, "deferred");
      if (confirmedRetirements < 0 || deferred.isPresent() && retirementUnconfirmed
          || bucketComplete && (deferred.isPresent() || retirementUnconfirmed)) {
        throw new IllegalArgumentException("invalid Lease expiry GC page result");
      }
    }
  }

  /** Exact storage cost for the scan page, delivered before its records are processed. */
  record ScanCost(long physicalRows, long encodedBytes, long scanRpcCalls) {
    ScanCost {
      if (physicalRows < 0 || encodedBytes < 0 || scanRpcCalls < 1) {
        throw new IllegalArgumentException("invalid Lease expiry GC scan cost");
      }
    }
  }

  @FunctionalInterface
  interface PageBudget {
    void charge(ScanCost cost) throws BackendFailure;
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

    try {
      permit.requireUsable(records.profileFingerprint(), scope);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return records.controlStore().read(scope).thenCompose(found -> {
      CommitState control = found.orElseThrow(
          () -> new IllegalStateException("missing Lease expiry GC control state")).state();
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
                LeaseExpiryCandidateGcPlanner.Reason.PENDING_LEASE_WORK)), false));
      }
      if (permit.safeSequence() > control.finalizedSequence()) {
        return CompletableFuture.failedFuture(new IllegalStateException(
            "Lease expiry GC permit is ahead of finalized control state"));
      }

      var authority = new SystemRecordGcAuthority(records);
      return authority.validate(permit, scope).thenCompose(protections ->
          readCheckpoint(control.finalizedSequence(), scope).thenCompose(checkpoint -> {
            var windowBlock = assessWindow(checkpoint, window, control.ownerEpoch(),
                control.finalizedSequence());
            if (windowBlock.isPresent()) {
              return CompletableFuture.completedFuture(new PageResult(afterIdentity, false, 0,
                  windowBlock, false));
            }
            return records.scanExpiryWindow(bucket, window.startInclusive(),
                window.stopExclusive(), afterIdentity, maximumEntries, maximumBytes, scope)
                .thenCompose(page -> {
                  ScanCost cost = new ScanCost(page.physicalRows(), page.encodedBytes(),
                      page.scanRpcCalls());
                  try {
                    pageBudget.charge(cost);
                  } catch (BackendFailure failure) {
                    return CompletableFuture.failedFuture(failure);
                  }
                  return processEntries(page, bucket, window, control, checkpoint,
                      permit, protections, scope, 0, 0, afterIdentity);
                });
          }));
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
      RequestScope scope) {
    var sequences = new LinkedHashSet<Long>();
    for (SnapshotGcBoundary.Protection protection : protections) {
      sequences.add(protection.requiredSequence());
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

  private CompletableFuture<PageResult> processEntries(SystemRecordPage page, int bucket,
      LeaseExpiryCandidateGcPlanner.ExpiryWindow window, CommitState control,
      LeaseExpiryCheckpoint checkpoint, SystemRecordRetirement.Permit permit,
      List<SnapshotGcBoundary.Protection> protections, RequestScope scope, int index,
      int confirmedRetirements, Optional<ByteKey> lastConfirmedIdentity) {
    if (index == page.entries().size()) {
      Optional<ByteKey> next = page.lastIdentity().isPresent()
          ? page.lastIdentity() : lastConfirmedIdentity;
      return CompletableFuture.completedFuture(new PageResult(next, page.exhausted(),
          confirmedRetirements, Optional.empty(), false));
    }

    SystemRecordEntry entry = page.entries().get(index);
    ExpiryCandidateIdentity candidate = ExpiryCandidateIdentity.decode(entry.identity());
    ExpiryCandidateRecord candidateRecord = ExpiryCandidateRecord.decode(entry.value());
    if (records.bucket(SystemRecordType.EXPIRY_CANDIDATE, entry.identity()) != bucket) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("Lease expiry page contains a candidate from another bucket"));
    }
    return readLease(candidate.leaseId(), control.finalizedSequence(), scope).thenCompose(lease ->
        readProtectedViews(candidate, candidateRecord, control.finalizedSequence(), protections, scope)
            .thenCompose(views -> {
              var assessment = LeaseExpiryCandidateGcPlanner.assess(candidate, candidateRecord,
                  lease, checkpoint, window, control.ownerEpoch(), control.finalizedSequence(),
                  permit.safeSequence(), views,
                  // J43 selects revocation and checkpoint progress together; the finalized
                  // control and passed-window checks above rule out a separate durable todo here.
                  false);
              if (!assessment.mayRetireCandidateOnly()) {
                return CompletableFuture.completedFuture(new PageResult(lastConfirmedIdentity,
                    false, confirmedRetirements, Optional.of(assessment), false));
              }
              return retireExact(entry, permit, scope).thenCompose(confirmed -> {
                if (!confirmed) {
                  return CompletableFuture.completedFuture(new PageResult(lastConfirmedIdentity,
                      false, confirmedRetirements, Optional.empty(), true));
                }
                return processEntries(page, bucket, window, control,
                    checkpoint, permit, protections, scope, index + 1,
                    confirmedRetirements + 1, Optional.of(entry.identity()));
              });
            }));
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
    if (checkpoint.ownerEpoch() > currentOwnerEpoch) {
      return retained(LeaseExpiryCandidateGcPlanner.Reason.OWNER_EPOCH_CHANGED);
    }
    if (checkpoint.sequence() > finalizedSequence) {
      return retained(LeaseExpiryCandidateGcPlanner.Reason.CHECKPOINT_NOT_FINALIZED);
    }
    if (window.stopExclusive() > LeaseExpiryCheckpoint.closedWindowStopExclusive(
        checkpoint.trustedTimeLowerEpochMillis())) {
      return retained(LeaseExpiryCandidateGcPlanner.Reason.EXPIRY_WINDOW_NOT_CLOSED);
    }
    if (checkpoint.position().windowStartInclusive() < window.stopExclusive()) {
      return retained(LeaseExpiryCandidateGcPlanner.Reason.EXPIRY_WINDOW_NOT_SCANNED);
    }
    return Optional.empty();
  }

  private static Optional<LeaseExpiryCandidateGcPlanner.Assessment> retained(
      LeaseExpiryCandidateGcPlanner.Reason reason) {
    return Optional.of(new LeaseExpiryCandidateGcPlanner.Assessment(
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
