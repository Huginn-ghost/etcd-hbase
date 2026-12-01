package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmService;
import io.etcdhbase.core.membership.MaintenanceAlarmStore;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.junit.jupiter.api.Test;

/** Real HBase CAS, descriptor gating, durable readback, and ambiguous-ack recovery. */
class HBaseMaintenanceAlarmStoreIT {
  @Test
  void storesBoundedAlarmsAndRecoversAnUnknownCreateAcknowledgement() throws Exception {
    try (var environment = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(2))) {
      AsyncConnection connection = M1TestEnvironment.await(environment.factory()
          .connectionFor(environment.identity()).toCompletableFuture());
      TableDescriptor before = M1TestEnvironment.await(
          connection.getAdmin().getDescriptor(environment.system().table()));
      assertFalse(environment.system().supportsMaintenanceAlarms(before));
      var legacyRecords = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), environment.system(), scope));
      assertFalse(legacyRecords.supportsMaintenanceAlarms());
      var legacyStore = new HBaseMaintenanceAlarmStore(legacyRecords);
      assertThrows(IllegalStateException.class,
          () -> legacyStore.createIfAbsent(alarm(MaintenanceAlarm.Type.CORRUPT, 9), scope));

      TableDescriptor enabled = environment.system().withMaintenanceAlarmCapability(before);
      M1TestEnvironment.await(connection.getAdmin().modifyTable(enabled));
      TableDescriptor persistedDescriptor = M1TestEnvironment.await(
          connection.getAdmin().getDescriptor(environment.system().table()));
      assertTrue(environment.system().supportsMaintenanceAlarms(persistedDescriptor));

      var records = M1TestEnvironment.await(HBaseSystemRecordStore.open(environment.factory(),
          environment.identity(), environment.system(), scope));
      assertTrue(records.supportsMaintenanceAlarms());
      var store = new HBaseMaintenanceAlarmStore(records);
      var first = alarm(MaintenanceAlarm.Type.NOSPACE, 1);
      var duplicate = alarm(MaintenanceAlarm.Type.NOSPACE, 1);
      var conflict = alarm(MaintenanceAlarm.Type.NOSPACE, 2);

      assertEquals(MaintenanceAlarmStore.CreateResult.CREATED,
          store.createIfAbsent(first, scope).join());
      assertEquals(MaintenanceAlarmStore.CreateResult.ALREADY_PRESENT,
          store.createIfAbsent(duplicate, scope).join());
      assertEquals(MaintenanceAlarmStore.CreateResult.CONFLICT,
          store.createIfAbsent(conflict, scope).join());
      assertEquals(Optional.of(first), store.read(MaintenanceAlarm.Type.NOSPACE, scope).join());

      var reopenedRecords = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), environment.system(), scope));
      var reopenedStore = new HBaseMaintenanceAlarmStore(reopenedRecords);
      assertEquals(Optional.of(first),
          reopenedStore.read(MaintenanceAlarm.Type.NOSPACE, scope).join());

      var unknownAcknowledgement = new MaintenanceAlarmService(new HBaseMaintenanceAlarmStore(
          new CommitThenUnknownSystemRecordStore(reopenedRecords)));
      var corrupt = alarm(MaintenanceAlarm.Type.CORRUPT, 3);
      assertEquals(corrupt, unknownAcknowledgement.record(corrupt, scope).join());
      assertEquals(Optional.of(corrupt),
          reopenedStore.read(MaintenanceAlarm.Type.CORRUPT, scope).join());
    }
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type, int evidenceByte) {
    byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    fingerprint[0] = (byte) evidenceByte;
    return new MaintenanceAlarm(type, "test.fixture", ByteKey.copyOf(fingerprint), 100);
  }

  private static final class CommitThenUnknownSystemRecordStore implements SystemRecordStore {
    private final SystemRecordStore delegate;
    private final AtomicBoolean loseNextCreateAcknowledgement = new AtomicBoolean(true);

    private CommitThenUnknownSystemRecordStore(SystemRecordStore delegate) {
      this.delegate = delegate;
    }

    @Override
    public CompletableFuture<Optional<ByteKey>> read(
        SystemRecordType type, ByteKey identity, RequestScope scope) {
      return delegate.read(type, identity, scope);
    }

    @Override
    public int bucket(SystemRecordType type, ByteKey identity) {
      return delegate.bucket(type, identity);
    }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        SystemRecordType type, ByteKey identity, ByteKey value,
        RequestScope scope) {
      return delegate.createIfAbsent(type, identity, value, scope).thenCompose(result -> {
        if (result == CreateResult.CREATED
            && loseNextCreateAcknowledgement.compareAndSet(true, false)) {
          return CompletableFuture.failedFuture(
              new BackendFailure(BackendFailure.Category.UNKNOWN));
        }
        return CompletableFuture.completedFuture(result);
      });
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(
        SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) {
      return delegate.compareAndSet(type, identity, expected, replacement, scope);
    }
  }
}
