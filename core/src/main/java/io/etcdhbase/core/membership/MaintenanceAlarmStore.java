package io.etcdhbase.core.membership;

import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Durable point store for at most one immutable alarm record per alarm type. */
public interface MaintenanceAlarmStore {
  enum CreateResult { CREATED, ALREADY_PRESENT, CONFLICT }

  CompletableFuture<Optional<MaintenanceAlarm>> read(
      MaintenanceAlarm.Type type, RequestScope scope);

  /** ALREADY_PRESENT means the durable value is byte-for-byte equal to the proposal. */
  CompletableFuture<CreateResult> createIfAbsent(MaintenanceAlarm alarm, RequestScope scope);
}
