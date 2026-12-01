package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class GcCycleDispatcherTest {
  @Test
  void prioritizesPhysicalProgressAndStillSchedulesOnlineGcWhenPhysicalBacklogs() {
    var calls = new ArrayList<String>();
    var dispatcher = new GcCycleDispatcher(scope -> {
      calls.add("physical");
      return CompletableFuture.completedFuture(Outcome.BACKLOG);
    }, scope -> {
      calls.add("online");
      return CompletableFuture.completedFuture(Outcome.PROGRESSED);
    });

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(1))) {
      assertEquals(Outcome.BACKLOG, dispatcher.run(scope).join());
      assertEquals(Outcome.BACKLOG, dispatcher.run(scope).join());
      assertEquals(Outcome.PROGRESSED, dispatcher.run(scope).join());
      assertEquals(java.util.List.of("physical", "physical", "online"), calls);
      assertEquals(Outcome.BACKLOG, dispatcher.run(scope).join());
      assertEquals(Outcome.BACKLOG, dispatcher.run(scope).join());
      assertEquals(Outcome.PROGRESSED, dispatcher.run(scope).join());
      assertEquals(java.util.List.of("physical", "physical", "online",
          "physical", "physical", "online"), calls);
    }
  }
}
