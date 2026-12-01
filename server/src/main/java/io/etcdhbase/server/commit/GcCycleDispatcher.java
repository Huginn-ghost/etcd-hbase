package io.etcdhbase.server.commit;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Gives physical Compact GC two bounded pages per online preparation page on one worker. */
final class GcCycleDispatcher {
  private static final int PHYSICAL_CYCLES_PER_ONLINE_CYCLE = 2;
  private final Function<RequestScope, CompletableFuture<Outcome>> physical;
  private final Function<RequestScope, CompletableFuture<Outcome>> online;
  private int physicalCycles;

  GcCycleDispatcher(Function<RequestScope, CompletableFuture<Outcome>> physical,
      Function<RequestScope, CompletableFuture<Outcome>> online) {
    this.physical = Objects.requireNonNull(physical, "physical");
    this.online = Objects.requireNonNull(online, "online");
  }

  CompletableFuture<Outcome> run(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    Function<RequestScope, CompletableFuture<Outcome>> selected;
    synchronized (this) {
      if (physicalCycles == PHYSICAL_CYCLES_PER_ONLINE_CYCLE) {
        physicalCycles = 0;
        selected = online;
      } else {
        physicalCycles++;
        selected = physical;
      }
    }
    return selected.apply(scope);
  }
}
