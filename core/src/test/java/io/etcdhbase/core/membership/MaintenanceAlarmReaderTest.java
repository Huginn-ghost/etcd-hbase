package io.etcdhbase.core.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class MaintenanceAlarmReaderTest {
  @Test
  void rejectsUnboundedOrUnclassifiedEvidence() {
    assertThrows(IllegalArgumentException.class,
        () -> new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT, "UPPERCASE", fingerprint(1), 1));
    assertThrows(IllegalArgumentException.class,
        () -> new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT,
            "x".repeat(65), fingerprint(1), 1));
    assertThrows(IllegalArgumentException.class,
        () -> new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT,
            "test.fixture", ByteKey.empty(), 1));
    assertThrows(IllegalArgumentException.class,
        () -> new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT,
            "private/path", fingerprint(1), 1));
    assertThrows(IllegalArgumentException.class,
        () -> new MaintenanceAlarm(MaintenanceAlarm.Type.NOSPACE,
            "test.fixture", fingerprint(1), -1));
    assertThrows(IllegalArgumentException.class,
        () -> MaintenanceAlarm.Type.fromStorageCode(3));
  }

  @Test
  void readsOnlyPresentAlarmTypesInStableOrder() {
    var store = new InMemoryAlarmStore();
    var corrupt = new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT,
        "hbase.materialization.row-fence.digest", fingerprint(2), 20);
    var nospace = new MaintenanceAlarm(MaintenanceAlarm.Type.NOSPACE,
        "hbase.persisted.capacity.reject", fingerprint(1), 10);
    store.records.put(corrupt.type(), corrupt);
    store.records.put(nospace.type(), nospace);
    var service = new MaintenanceAlarmService(store);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      assertEquals(Optional.of(corrupt), service.read(MaintenanceAlarm.Type.CORRUPT, scope).join());
      assertEquals(List.of(nospace, corrupt), service.readAll(scope).join());
      store.records.remove(nospace.type());
      assertTrue(service.readAll(scope).join().contains(corrupt));
      assertEquals(1, service.readAll(scope).join().size());
    }
  }

  private static ByteKey fingerprint(int value) {
    byte[] bytes = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    bytes[0] = (byte) value;
    return ByteKey.copyOf(bytes);
  }

  private static final class InMemoryAlarmStore implements MaintenanceAlarmStore {
    private final Map<MaintenanceAlarm.Type, MaintenanceAlarm> records =
        new EnumMap<>(MaintenanceAlarm.Type.class);

    @Override
    public CompletableFuture<Optional<MaintenanceAlarm>> read(
        MaintenanceAlarm.Type type, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(records.get(type)));
    }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        MaintenanceAlarm alarm, RequestScope scope) {
      MaintenanceAlarm current = records.putIfAbsent(alarm.type(), alarm);
      if (current == null) return CompletableFuture.completedFuture(CreateResult.CREATED);
      return CompletableFuture.completedFuture(current.equals(alarm)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }
  }
}
