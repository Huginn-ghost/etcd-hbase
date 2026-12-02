package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmStore;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class HBaseMaintenanceAlarmStoreTest {
  @Test
  void mapsAlarmTypesToOneCasBackedSystemRecordAndReadsTheWinner() {
    var records = new InMemorySystemRecordStore();
    var store = new HBaseMaintenanceAlarmStore(records);
    var first = alarm(1);
    var duplicate = alarm(1);
    var conflict = alarm(2);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      assertEquals(MaintenanceAlarmStore.CreateResult.CREATED,
          store.createIfAbsent(first, scope).join());
      assertEquals(MaintenanceAlarmStore.CreateResult.CONFLICT,
          store.createIfAbsent(conflict, scope).join());
      assertEquals(Optional.of(first), store.read(MaintenanceAlarm.Type.CORRUPT, scope).join());
      assertEquals(MaintenanceAlarmStore.CreateResult.ALREADY_PRESENT,
          store.createIfAbsent(duplicate, scope).join());
      assertEquals(1, records.values.size());
      assertEquals(SystemRecordType.MAINTENANCE_ALARM, records.lastType);
    }
  }

  @Test
  void preservesPermissionDenialFromTheUnderlyingSystemRecordStore() {
    var records = new InMemorySystemRecordStore();
    records.createFailure = new BackendFailure(BackendFailure.Category.PERMISSION);
    var store = new HBaseMaintenanceAlarmStore(records);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      var failure = assertThrows(CompletionException.class,
          () -> store.createIfAbsent(alarm(3), scope).join());
      assertEquals(BackendFailure.Category.PERMISSION,
          ((BackendFailure) CompletionFailures.unwrapCompletion(failure)).category());
      assertEquals(0, records.values.size());
    }
  }

  private static MaintenanceAlarm alarm(int evidenceByte) {
    byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    fingerprint[0] = (byte) evidenceByte;
    return new MaintenanceAlarm(MaintenanceAlarm.Type.CORRUPT, "test.fixture",
        ByteKey.copyOf(fingerprint), 100);
  }

  private static final class InMemorySystemRecordStore implements SystemRecordStore {
    private final Map<Key, ByteKey> values = new HashMap<>();
    private SystemRecordType lastType;
    private BackendFailure createFailure;

    @Override
    public CompletableFuture<Optional<ByteKey>> read(
        SystemRecordType type, ByteKey identity, RequestScope scope) {
      lastType = type;
      return CompletableFuture.completedFuture(
          Optional.ofNullable(values.get(new Key(type, identity))));
    }

    @Override
    public int bucket(SystemRecordType type, ByteKey identity) {
      lastType = type;
      return 0;
    }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
      lastType = type;
      if (createFailure != null) return CompletableFuture.failedFuture(createFailure);
      Key key = new Key(type, identity);
      ByteKey existing = values.putIfAbsent(key, value);
      if (existing == null) return CompletableFuture.completedFuture(CreateResult.CREATED);
      return CompletableFuture.completedFuture(existing.equals(value)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) {
      lastType = type;
      Key key = new Key(type, identity);
      if (!Optional.ofNullable(values.get(key)).equals(expected)) {
        return CompletableFuture.completedFuture(false);
      }
      values.put(key, replacement);
      return CompletableFuture.completedFuture(true);
    }

    private record Key(SystemRecordType type, ByteKey identity) {}
  }
}
