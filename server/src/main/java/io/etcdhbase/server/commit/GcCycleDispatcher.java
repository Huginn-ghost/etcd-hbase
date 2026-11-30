package io.etcdhbase.server.commit;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Alternates physical Compact GC and online preparation GC under one bounded worker schedule. */
final class GcCycleDispatcher {
  private final Function<RequestScope, CompletableFuture<Outcome>> physical;
  private final Function<RequestScope, CompletableFuture<Outcome>> online;
  private boolean onlineNext;

  GcCycleDispatcher(Function<RequestScope, CompletableFuture<Outcome>> physical,
      Function<RequestScope, CompletableFuture<Outcome>> online) {
    this.physical = Objects.requireNonNull(physical, "physical");
    this.online = Objects.requireNonNull(online, "online");
  }

  CompletableFuture<Outcome> run(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    Function<RequestScope, CompletableFuture<Outcome>> selected;
    synchronized (this) {
      selected = onlineNext ? online : physical;
      onlineNext = !onlineNext;
    }
    return selected.apply(scope);
  }
}
