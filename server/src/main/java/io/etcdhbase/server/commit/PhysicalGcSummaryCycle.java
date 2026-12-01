package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService.OwnerToken;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.HistoryGcCheckpointStore;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

/** One history-worker-owned receipt page, followed by an owner-fenced all-domain control CAS. */
final class PhysicalGcSummaryCycle {
  private static final BudgetManager.Reservation MEMORY =
      new BudgetManager.Reservation(16L << 10, 1L << 20, 1L << 20, 1L << 20, 1L << 20);
  private static final BudgetManager.ReadLimits READS =
      new BudgetManager.ReadLimits(16, 1L << 20, 16, 1, 16);
  private final String group;
  private final Supplier<Optional<OwnerToken>> owner;
  private final CommitControlStore control;
  private final SystemRecordStore records;
  private final HistoryGcCheckpointStore history;
  private final GcCheckpointStore system;
  private final GcCheckpoint.RegistryBinding registries;
  private final int historyBuckets;
  private final int systemBuckets;
  private final BudgetManager budgets;
  private final Clock clock;
  private final RequestMetrics metrics;
  private PhysicalGcReceiptScan scan;

  private sealed interface Step permits Deferred, Started, Scanned {}
  private record Deferred(Outcome outcome) implements Step {}
  private record Started(PhysicalGcReceiptScan scan) implements Step {}
  private record Scanned(PhysicalGcReceiptScan scan, Optional<PhysicalGcReceiptScan.Receipt> receipt) implements Step {}

  PhysicalGcSummaryCycle(String group, Supplier<Optional<OwnerToken>> owner, CommitControlStore control,
      SystemRecordStore records, HistoryGcCheckpointStore history, GcCheckpointStore system,
      GcCheckpoint.RegistryBinding registries, int historyBuckets, int systemBuckets,
      BudgetManager budgets, Clock clock, RequestMetrics metrics) {
    this.group = Objects.requireNonNull(group, "group");
    this.owner = Objects.requireNonNull(owner, "owner");
    this.control = Objects.requireNonNull(control, "control");
    this.records = Objects.requireNonNull(records, "records");
    this.history = Objects.requireNonNull(history, "history");
    this.system = Objects.requireNonNull(system, "system");
    this.registries = Objects.requireNonNull(registries, "registries");
    if (historyBuckets < 1 || historyBuckets > 65_536 || systemBuckets < 1 || systemBuckets > 65_536) {
      throw new IllegalArgumentException("invalid physical summary topology");
    }
    this.historyBuckets = historyBuckets;
    this.systemBuckets = systemBuckets;
    this.budgets = Objects.requireNonNull(budgets, "budgets");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
  }

  CompletableFuture<Outcome> run(RequestScope scope) {
    var token = owner.get();
    if (token.isEmpty()) { scan = null; return CompletableFuture.completedFuture(Outcome.IDLE); }
    var page = new DrainingRequestScope(scope);
    CompletableFuture<Step> work;
    try {
      GcPageAdmission.admit(budgets, group, page.scope(), MEMORY, READS);
      work = observe(token.orElseThrow(), page.scope());
    } catch (BackendFailure failure) {
      work = failure.category() == BackendFailure.Category.RESOURCE_LIMIT
          ? CompletableFuture.completedFuture(new Deferred(backlog())) : CompletableFuture.failedFuture(failure);
    } catch (RuntimeException | Error failure) {
      work = CompletableFuture.failedFuture(failure);
    }
    return page.finish(work).thenCompose(step -> advance(step, token.orElseThrow(), scope));
  }

  private CompletableFuture<Step> observe(OwnerToken token, RequestScope scope) {
    return control.read(scope).<Step>thenCompose(found -> {
      var state = found.orElseThrow(() -> new IllegalStateException("missing physical GC control")).state();
      requireOwner(state, token, scope);
      if (state.compactOperationId().isEmpty() || selectedSummaryPresent(state)) {
        return CompletableFuture.completedFuture(new Deferred(Outcome.IDLE));
      }
      if (scan != null && matches(scan, state, token)) {
        var active = scan;
        return active.readNext(scope).thenApply(receipt -> new Scanned(active, receipt));
      }
      return records.read(SystemRecordType.COMPACTION, ByteKey.copyOf(state.compactOperationId().orElseThrow().bytes()), scope)
          .<Step>thenApply(encoded -> {
            var target = CompactionOperation.decode(encoded.orElseThrow(
                () -> new IllegalStateException("selected Compact operation is missing")));
            if (!target.profile().equals(registries.profile())
                || !state.compactOperationId().equals(Optional.of(target.id())) || state.compactRevision() != target.revision()
                || target.ownerEpoch() > state.ownerEpoch() || target.baseSequence() > state.finalizedSequence()
                || Math.addExact(target.controlVersion(), 1) > state.stateVersion()) {
              throw new IllegalArgumentException("selected Compact operation differs");
            }
            if (target.stage() == CompactionOperation.Stage.PREPARED) return new Deferred(Outcome.IDLE);
            if (target.stage() != CompactionOperation.Stage.LOGICAL) {
              throw new IllegalArgumentException("selected Compact operation is not logical");
            }
            return new Started(new PhysicalGcReceiptScan(group, target, token, state.authorizationBarrierGeneration(),
                registries, history, system, historyBuckets, systemBuckets));
          });
    });
  }

  private CompletableFuture<Outcome> advance(Step step, OwnerToken token, RequestScope scope) {
    if (scope.isClosed() || scope.isDeadlineExceeded()) {
      scan = null;
      return CompletableFuture.failedFuture(new BackendFailure(scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
    }
    if (owner.get().filter(token::equals).isEmpty()) {
      scan = null;
      return CompletableFuture.completedFuture(Outcome.IDLE);
    }
    if (step instanceof Deferred deferred) {
      if (deferred.outcome() == Outcome.IDLE) scan = null;
      return CompletableFuture.completedFuture(deferred.outcome());
    }
    if (step instanceof Started started) {
      scan = started.scan();
      return CompletableFuture.completedFuture(Outcome.PROGRESSED);
    }
    var scanned = (Scanned) step;
    if (scanned.receipt().isEmpty()) return CompletableFuture.completedFuture(Outcome.IDLE);
    scanned.scan().accept(scanned.receipt().orElseThrow());
    if (!scanned.scan().complete()) return CompletableFuture.completedFuture(Outcome.PROGRESSED);
    var summary = scanned.scan().finish();
    scan = null;
    return publish(summary, token, scope);
  }

  private CompletableFuture<Outcome> publish(PhysicalCompactionSummary summary, OwnerToken token, RequestScope scope) {
    try {
      GcPageAdmission.admit(budgets, group, scope, MEMORY, READS, new BudgetManager.Work(0, 1, 0, 1, 0));
    } catch (BackendFailure failure) {
      return failure.category() == BackendFailure.Category.RESOURCE_LIMIT
          ? CompletableFuture.completedFuture(backlog()) : CompletableFuture.failedFuture(failure);
    }
    return control.read(scope).thenCompose(found -> {
      var observed = found.orElseThrow(() -> new IllegalStateException("missing physical GC control"));
      var state = observed.state();
      requireOwner(state, token, scope);
      if (!state.compactOperationId().equals(Optional.of(summary.operationId()))
          || state.compactRevision() != summary.targetRevision()
          || state.authorizationBarrierGeneration() != summary.authorizationGeneration() || selectedSummaryPresent(state)) {
        return CompletableFuture.completedFuture(Outcome.IDLE);
      }
      return control.compareAndSet(observed, state.publishPhysicalCompaction(summary), scope)
          .thenApply(updated -> updated ? Outcome.PROGRESSED : Outcome.IDLE);
    });
  }

  private boolean selectedSummaryPresent(CommitState state) {
    return state.physicalCompactionSummary().filter(summary -> state.compactOperationId().equals(Optional.of(summary.operationId()))
        && summary.targetRevision() == state.compactRevision()
        && summary.registries().equals(registries) && summary.historyBuckets() == historyBuckets
        && summary.systemBuckets() == systemBuckets).isPresent();
  }

  private boolean matches(PhysicalGcReceiptScan active, CommitState state, OwnerToken token) {
    return active.owner().equals(token) && state.compactOperationId().equals(Optional.of(active.target().id()))
        && state.compactRevision() == active.target().revision()
        && state.authorizationBarrierGeneration() == active.authorization();
  }

  private Outcome backlog() { metrics.recordGcBacklog(); return Outcome.BACKLOG; }

  private void requireOwner(CommitState state, OwnerToken token, RequestScope scope) {
    if (owner.get().filter(token::equals).isEmpty() || state.ownerEpoch() != token.epoch()
        || !state.ownerInstance().equals(Optional.of(token.instance())) || state.ownerLeaseExpired(clock.millis())
        || !state.profileFingerprint().equals(registries.profile()) || !state.supportsAuthorizationBarrier()
        || !state.eventRegistryNamespace().equals(Optional.of(registries.eventNamespace()))
        || scope.isClosed() || scope.isDeadlineExceeded()) {
      throw new CompletionException(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
  }
}
