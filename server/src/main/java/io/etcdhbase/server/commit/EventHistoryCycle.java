package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Runs owner-only legacy backfill before the read-only shared tailer. */
final class EventHistoryCycle {
  private final String tableGroup;
  private final EventBackfillCycle backfill;
  private final EventTailerCycle tailer;
  private final CommitControlStore control;
  private final RequestMetrics metrics;
  private final AtomicBoolean backfillComplete = new AtomicBoolean();

  EventHistoryCycle(String tableGroup, EventBackfillCycle backfill, EventTailerCycle tailer,
      CommitControlStore control, RequestMetrics metrics) {
    this.tableGroup = Objects.requireNonNull(tableGroup, "tableGroup");
    this.backfill = Objects.requireNonNull(backfill, "backfill");
    this.tailer = Objects.requireNonNull(tailer, "tailer");
    this.control = Objects.requireNonNull(control, "control");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    if (tableGroup.isBlank()) throw new IllegalArgumentException("event history table group is required");
  }

  CompletableFuture<EventHistoryWorker.CycleResult> run(
      Optional<CommitOwnerService.OwnerToken> owner, RequestScope scope) {
    Objects.requireNonNull(owner, "owner");
    Objects.requireNonNull(scope, "scope");
    if (backfillComplete.get() || owner.isEmpty()) return tailer.run(owner, scope);
    var token = owner.orElseThrow();
    return BackupWriterTicketGuard.runForWorker(control, tableGroup, token,
        BackupWriterTicket.Kind.EVENT_BACKFILL,
        BackupWriterTicketGuard.EVENT_HISTORY_BACKFILL_WORKER, scope,
        admitted -> backfill.run(token, admitted).handle(EventHistoryCycle::settleBackfillAttempt))
        .handle((result, failure) -> {
          if (failure != null) {
            Throwable cause = unwrapBackfillFailure(failure);
            metrics.recordEventBackfillFailure(cause instanceof BackendFailure backend
                ? backend.category() : BackendFailure.Category.UNKNOWN);
            throw new CompletionException(cause);
          }
          if (result.progressed()) metrics.recordEventBackfillStep(result.complete());
          if (result.complete()) backfillComplete.set(true);
          return result;
        }).thenCompose(result -> {
          if (!result.complete()) {
            return CompletableFuture.completedFuture(
                new EventHistoryWorker.CycleResult(result.progressed(), false));
          }
          return tailer.run(owner, scope);
        });
  }

  private static EventBackfillCycle.CycleResult settleBackfillAttempt(
      EventBackfillCycle.CycleResult result, Throwable failure) {
    if (failure == null) return result;
    Throwable cause = unwrapBackfillFailure(failure);
    if (isPublicationInFlight(cause)) return new EventBackfillCycle.CycleResult(false, false);
    throw new CompletionException(cause);
  }

  private static Throwable unwrapBackfillFailure(Throwable failure) {
    Throwable current = failure;
    while (true) {
      current = CompletionFailures.unwrapCompletionPreservingSuppressed(current);
      if (!(current instanceof ExecutionException execution) || execution.getCause() == null) {
        return current;
      }
      Throwable cause = execution.getCause();
      for (Throwable suppressed : execution.getSuppressed()) {
        if (suppressed != cause) cause.addSuppressed(suppressed);
      }
      current = cause;
    }
  }

  private static boolean isPublicationInFlight(Throwable failure) {
    if (!(failure instanceof BackendFailure backend)
        || backend.category() != BackendFailure.Category.UNAVAILABLE
        || backend.getCause() == null || failure.getSuppressed().length != 0
        || !(backend.getCause() instanceof EventBackfillCycle.ReadinessFailure readiness)) {
      return false;
    }
    return readiness.code() == EventBackfillCycle.ReadinessFailureCode.PUBLICATION_IN_FLIGHT;
  }
}
