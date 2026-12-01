package io.etcdhbase.core.membership;

import io.etcdhbase.core.request.RequestScope;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Read-only view of the bounded maintenance alarm catalog. */
public interface MaintenanceAlarmReader {
  CompletableFuture<Optional<MaintenanceAlarm>> read(
      MaintenanceAlarm.Type type, RequestScope scope);

  CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope scope);
}
