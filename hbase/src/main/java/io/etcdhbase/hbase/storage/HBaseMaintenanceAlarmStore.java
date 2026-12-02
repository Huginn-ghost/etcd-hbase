package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.MaintenanceAlarmMessages;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Persists one immutable alarm value per type using the system-record store's HBase CAS. */
public final class HBaseMaintenanceAlarmStore implements MaintenanceAlarmStore {
  private final SystemRecordStore records;

  public HBaseMaintenanceAlarmStore(SystemRecordStore records) {
    this.records = Objects.requireNonNull(records, "records");
  }

  @Override
  public CompletableFuture<Optional<MaintenanceAlarm>> read(
      MaintenanceAlarm.Type type, RequestScope scope) {
    Objects.requireNonNull(type, "type");
    Objects.requireNonNull(scope, "scope");
    return records.read(SystemRecordType.MAINTENANCE_ALARM, identity(type), scope)
        .thenApply(value -> value.map(encoded -> decode(type, encoded)));
  }

  @Override
  public CompletableFuture<CreateResult> createIfAbsent(
      MaintenanceAlarm alarm, RequestScope scope) {
    Objects.requireNonNull(alarm, "alarm");
    Objects.requireNonNull(scope, "scope");
    ByteKey encoded = ByteKey.copyOf(MaintenanceAlarmMessages.encode(alarm));
    return records.createIfAbsent(SystemRecordType.MAINTENANCE_ALARM,
        identity(alarm.type()), encoded, scope).thenApply(result -> switch (result) {
          case CREATED -> CreateResult.CREATED;
          case ALREADY_PRESENT -> CreateResult.ALREADY_PRESENT;
          case CONFLICT -> CreateResult.CONFLICT;
        });
  }

  private static MaintenanceAlarm decode(MaintenanceAlarm.Type expectedType, ByteKey encoded) {
    MaintenanceAlarm alarm = MaintenanceAlarmMessages.decode(encoded.bytes());
    if (alarm.type() != expectedType) {
      throw new IllegalArgumentException("maintenance alarm row contains a different type");
    }
    return alarm;
  }

  private static ByteKey identity(MaintenanceAlarm.Type type) {
    return ByteKey.copyOf(new byte[] {(byte) type.storageCode()});
  }
}
