package io.etcdhbase.core.membership;

import io.etcdhbase.core.request.RequestScope;
import java.util.concurrent.CompletableFuture;

/** Writes one immutable first-evidence alarm for a type and returns its durable winner. */
public interface MaintenanceAlarmWriter {
  CompletableFuture<MaintenanceAlarm> record(MaintenanceAlarm proposed, RequestScope scope);
}
