package io.etcdhbase.server.commit;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import java.util.concurrent.CompletableFuture;
import java.util.Optional;

/** Shares the existing history worker, draining its page before checking a summary receipt. */
final class PhysicalGcMaintenanceCycle {
  private final HistoryGcCycle history;
  private final Optional<PhysicalGcSummaryCycle> summary;

  PhysicalGcMaintenanceCycle(HistoryGcCycle history, Optional<PhysicalGcSummaryCycle> summary) {
    this.history = history;
    this.summary = summary;
  }

  CompletableFuture<Outcome> run(RequestScope scope) {
    if (summary.isEmpty()) return history.run(scope);
    var page = new DrainingRequestScope(scope);
    CompletableFuture<Outcome> work;
    try { work = history.run(page.scope()); }
    catch (RuntimeException | Error failure) { work = CompletableFuture.failedFuture(failure); }
    return page.finish(work).thenCompose(historyResult -> summary.orElseThrow().run(scope)
        .thenApply(summaryResult -> combine(historyResult, summaryResult)));
  }

  private static Outcome combine(Outcome history, Outcome summary) {
    if (history == Outcome.BACKLOG || summary == Outcome.BACKLOG) return Outcome.BACKLOG;
    return history == Outcome.PROGRESSED || summary == Outcome.PROGRESSED ? Outcome.PROGRESSED : Outcome.IDLE;
  }
}
