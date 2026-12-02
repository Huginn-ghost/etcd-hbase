package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmWriter;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.RevisionTimestamp;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.hbase.codec.StorageMessages;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.AsyncTableBuilder;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.ipc.RemoteException;
import org.junit.jupiter.api.Test;

class HBaseMaterializationStoreTest {
  private static final String PLAN = "a".repeat(64);

  @Test
  void actualMaterializationWriteRecordsNospaceForExactRemoteQuotaFailure() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var table = mock(AsyncTable.class);
    doReturn(CompletableFuture.completedFuture(Result.EMPTY_RESULT))
        .when(table).get(any(Get.class));
    var remoteFailure = new RemoteException(
        "org.apache.hadoop.hbase.quotas.SpaceLimitingException", "quota rejected the write");
    doReturn(CompletableFuture.<CheckAndMutateResult>failedFuture(remoteFailure))
        .when(table).checkAndMutate(any(CheckAndMutate.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, writer, table, scope);
      var candidate = candidate();
      var failure = assertThrows(CompletionException.class,
          () -> store.applySelected(decision(candidate), candidate, scope).join());
      var backendFailure = assertInstanceOf(BackendFailure.class, failure.getCause());
      assertEquals(BackendFailure.Category.UNAVAILABLE, backendFailure.category());
      assertSame(remoteFailure, backendFailure.getCause());
    }

    assertEquals(MaintenanceAlarm.Type.NOSPACE, recorded.get().type());
  }

  @Test
  void actualNativeRowValidationRecordsCorruptForPersistedQualifierMismatch() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var table = mock(AsyncTable.class);
    var corruptRow = Result.create(List.of(new KeyValue(new byte[] {1}, new byte[] {'d'},
        new byte[] {'x'}, 1L, new byte[] {1})));
    doReturn(CompletableFuture.completedFuture(corruptRow)).when(table).get(any(Get.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, writer, table, scope);
      var failure = assertThrows(CompletionException.class,
          () -> store.preflight(candidate(), scope).join());
      assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

    assertEquals(MaintenanceAlarm.Type.CORRUPT, recorded.get().type());
  }

  @Test
  void nativeGcBetweenReadsRetriesWithoutRecordingCorruption() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var older = candidate();
    var latest = nextCandidate(older);
    var beforeGc = new ArrayList<Cell>(nativeCells(primary, older, 0, false));
    beforeGc.addAll(nativeCells(primary, latest, 0, false));
    var table = mock(AsyncTable.class);
    doReturn(CompletableFuture.completedFuture(Result.create(beforeGc)),
        CompletableFuture.completedFuture(Result.create(nativeCells(primary, latest, 7, true))),
        CompletableFuture.completedFuture(Result.create(nativeCells(primary, latest, 7, false))),
        CompletableFuture.completedFuture(Result.create(nativeCells(primary, latest, 7, true))))
        .when(table).get(any(Get.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, recordingWriter(recorded), table, scope);
      assertDoesNotThrow(() -> store.preflight(latest, scope).join());
    }

    assertNull(recorded.get());
    verify(table, times(4)).get(any(Get.class));
  }

  @Test
  void nativeGcRemovingPreviouslyObservedVersionRetriesWithoutCorruption() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var older = candidate();
    var latest = nextCandidate(older);
    var table = mock(AsyncTable.class);
    doReturn(CompletableFuture.completedFuture(Result.create(nativeCells(primary, older, 0, false))),
        CompletableFuture.completedFuture(Result.EMPTY_RESULT),
        CompletableFuture.completedFuture(Result.create(nativeCells(primary, latest, 7, false))),
        CompletableFuture.completedFuture(Result.create(nativeCells(primary, latest, 7, true))))
        .when(table).get(any(Get.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, recordingWriter(recorded), table, scope);
      assertDoesNotThrow(() -> store.preflight(latest, scope).join());
    }

    assertNull(recorded.get());
    verify(table, times(4)).get(any(Get.class));
  }

  @Test
  void continuouslyChangingNativeFenceStopsWithoutRecordingCorruption() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var candidate = candidate();
    var table = mock(AsyncTable.class);
    var reads = new AtomicInteger();
    org.mockito.Mockito.doAnswer(ignored -> CompletableFuture.completedFuture(Result.create(
        nativeCells(primary, candidate, reads.getAndIncrement() % 2 == 0 ? 0 : 1, true))))
        .when(table).get(any(Get.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, recordingWriter(recorded), table, scope);
      var failure = assertThrows(CompletionException.class,
          () -> store.preflight(candidate, scope).join());
      assertEquals(BackendFailure.Category.RESOURCE_LIMIT,
          assertInstanceOf(BackendFailure.class, failure.getCause()).category());
    }

    assertNull(recorded.get());
    assertEquals(64, reads.get());
  }

  @Test
  void stableNativeFenceWithMissingOrInvalidDataStillRecordsCorruption() {
    for (int damage = 0; damage < 3; damage++) {
      var salt = new HashSaltStrategy();
      var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
          StorageTableBinding.Layout.NATIVE, salt);
      var candidate = candidate();
      var versions = Result.create(nativeCells(primary, candidate, 0, false));
      var damaged = new ArrayList<Cell>(nativeCells(primary, candidate, 0, true));
      if (damage == 0) damaged.remove(0);
      if (damage == 1) damaged.remove(2);
      if (damage == 2) {
        var badRecord = StoredRecord.live(candidate.record().key(), candidate.record().metadata(),
            new byte[] {8});
        damaged.set(2, new KeyValue(primary.codec().encode(candidate.record().key(), 2),
            primary.family(), HBaseMaterializationStore.VALUE, RevisionTimestamp.timestamp(2),
            StorageMessages.value(badRecord)));
      }
      var table = mock(AsyncTable.class);
      doReturn(CompletableFuture.completedFuture(versions),
          CompletableFuture.completedFuture(Result.create(damaged)))
          .when(table).get(any(Get.class));
      var recorded = new AtomicReference<MaintenanceAlarm>();

      try (var scope = RequestScope.withoutDeadline()) {
        var store = openWithAlarmWriter(salt, primary, recordingWriter(recorded), table, scope);
        var failure = assertThrows(CompletionException.class,
            () -> store.preflight(candidate, scope).join());
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
      }
      assertEquals(MaintenanceAlarm.Type.CORRUPT, recorded.get().type());
    }
  }

  @Test
  void stableInvalidNativeFenceStillRecordsCorruption() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var candidate = candidate();
    var cells = new ArrayList<Cell>(nativeCells(primary, candidate, 0, false));
    cells.set(1, new KeyValue(primary.codec().encode(candidate.record().key(), 2),
        primary.family(), HBaseMaterializationStore.CURRENT_FENCE, RevisionTimestamp.timestamp(2),
        new byte[] {0}));
    var table = mock(AsyncTable.class);
    doReturn(CompletableFuture.completedFuture(Result.create(cells))).when(table).get(any(Get.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, recordingWriter(recorded), table, scope);
      var failure = assertThrows(CompletionException.class,
          () -> store.preflight(candidate, scope).join());
      assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }
    assertEquals(MaintenanceAlarm.Type.CORRUPT, recorded.get().type());
  }

  @Test
  void nativeFenceRetiredBetweenReadsIsRejectedWithoutCorruptionAlarm() {
    var salt = new HashSaltStrategy();
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var candidate = candidate();
    var retired = new ArrayList<Cell>(nativeCells(primary, candidate, 0, false));
    var fence = new RowFenceMessages.Fence(RowFenceMessages.RowKind.NATIVE,
        RowFenceMessages.State.RETIRED, 1, candidate.transactionId(), 2,
        candidate.contentDigest(), 1, candidate.ownerEpoch(), candidate.baseSequence());
    retired.set(1, new KeyValue(primary.codec().encode(candidate.record().key(), 2),
        primary.family(), HBaseMaterializationStore.CURRENT_FENCE, RevisionTimestamp.timestamp(2),
        RowFenceMessages.encode(fence)));
    var table = mock(AsyncTable.class);
    doReturn(CompletableFuture.completedFuture(Result.create(nativeCells(primary, candidate, 0, false))),
        CompletableFuture.completedFuture(Result.create(retired)),
        CompletableFuture.completedFuture(Result.create(retired))).when(table).get(any(Get.class));
    var recorded = new AtomicReference<MaintenanceAlarm>();

    try (var scope = RequestScope.withoutDeadline()) {
      var store = openWithAlarmWriter(salt, primary, recordingWriter(recorded), table, scope);
      var failure = assertThrows(CompletionException.class,
          () -> store.preflight(candidate, scope).join());
      assertInstanceOf(IllegalStateException.class, failure.getCause());
    }
    assertNull(recorded.get());
  }

  private static MaintenanceAlarmWriter recordingWriter(AtomicReference<MaintenanceAlarm> recorded) {
    return (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };
  }

  private static PreparedCandidate nextCandidate(PreparedCandidate previous) {
    byte[] value = {10};
    var record = StoredRecord.live(previous.record().key(),
        new StorageMetadata(1, 3, 2, 0, StorageMetadata.State.LIVE, value.length), value);
    return new PreparedCandidate(TransactionId.create(), 1, 1, 2, record);
  }

  private static List<Cell> nativeCells(StorageTableBinding binding, PreparedCandidate candidate,
      long maintenanceGeneration, boolean includeValue) {
    long revision = candidate.record().metadata().modificationRevision();
    long timestamp = RevisionTimestamp.timestamp(revision);
    byte[] row = binding.codec().encode(candidate.record().key(), revision);
    var fence = new RowFenceMessages.Fence(RowFenceMessages.RowKind.NATIVE,
        RowFenceMessages.State.PRESENT, candidate.baseSequence() + 1, candidate.transactionId(),
        revision, candidate.contentDigest(), maintenanceGeneration, candidate.ownerEpoch(),
        candidate.baseSequence());
    List<Cell> cells = new ArrayList<>();
    cells.add(new KeyValue(row, binding.family(), HBaseMaterializationStore.METADATA, timestamp,
        StorageMessages.metadata(candidate.record().metadata())));
    cells.add(new KeyValue(row, binding.family(), HBaseMaterializationStore.CURRENT_FENCE, timestamp,
        RowFenceMessages.encode(fence)));
    if (includeValue) {
      cells.add(new KeyValue(row, binding.family(), HBaseMaterializationStore.VALUE, timestamp,
          StorageMessages.value(candidate.record())));
    }
    return cells;
  }

  @Test
  void rejectsInvalidStorageDescriptorDuringTableGroupStartup() {
    var salt = new HashSaltStrategy();
    var system = new SystemTableBinding(TableName.valueOf("group_system"), new byte[] {'s'},
        "group-a", "salt-a", salt);
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var identity = new AuthorizedBackendIdentity("provider", "subject", "context",
        new AuthenticationScope("group-a", "profile-a"), Set.of("group-a"), 0);
    var systemTable = ownedDescriptor(systemDescriptor(system, salt));
    var primaryTable = ownedDescriptor(primary.descriptor());
    var ttlFamily = ColumnFamilyDescriptorBuilder.newBuilder(
        primaryTable.getColumnFamily(primary.family())).setTimeToLive(60).build();
    var invalidPrimaryTable = TableDescriptorBuilder.newBuilder(primaryTable)
        .modifyColumnFamily(ttlFamily).build();
    var connection = mock(AsyncConnection.class);
    var admin = mock(AsyncAdmin.class);
    var factory = mock(HBaseConnectionFactory.class);
    doReturn(CompletableFuture.completedFuture(connection)).when(factory).connectionFor(identity);
    doReturn(admin).when(connection).getAdmin();
    doReturn(CompletableFuture.completedFuture(systemTable)).when(admin).getDescriptor(system.table());
    doReturn(CompletableFuture.completedFuture(invalidPrimaryTable))
        .when(admin).getDescriptor(primary.table());

    try (var scope = RequestScope.withoutDeadline()) {
      var failure = assertThrows(CompletionException.class, () ->
          HBaseMaterializationStore.openForTableGroup(factory, identity, system, primary,
              Optional.empty(), scope).join());
      var backendFailure = assertInstanceOf(BackendFailure.class, failure.getCause());
      assertInstanceOf(IllegalArgumentException.class, backendFailure.getCause());
      verify(admin).getDescriptor(system.table());
      verify(admin).getDescriptor(primary.table());
    }
  }

  @Test
  void requiresSystemAndDataTablesToBelongToTheSameProvisionedGroup() {
    var salt = new HashSaltStrategy();
    var system = new SystemTableBinding(TableName.valueOf("group_system"), new byte[] {'s'},
        "group-a", "salt-a", salt);
    var primary = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, salt);
    var systemTable = ownedDescriptor(systemDescriptor(system, salt));
    var dataTable = ownedDescriptor(primary.descriptor());

    assertDoesNotThrow(() -> HBaseMaterializationStore.validateTableGroupDescriptors(
        system, systemTable, primary, dataTable, Optional.empty()));
    for (var attribute : List.of("etcdhbase.m0.table-group-id",
        "etcdhbase.m0.backend-cluster-id", "etcdhbase.m0.plan-fingerprint",
        "etcdhbase.m0.history-layout", "etcdhbase.m0.salt-profile-id",
        "etcdhbase.m0.schema-version")) {
      var foreign = TableDescriptorBuilder.newBuilder(dataTable).setValue(attribute, "other").build();
      assertThrows(IllegalArgumentException.class,
          () -> HBaseMaterializationStore.validateTableGroupDescriptors(
              system, systemTable, primary, foreign, Optional.empty()), attribute);
    }
    var missing = TableDescriptorBuilder.newBuilder(dataTable)
        .removeValue("etcdhbase.m0.plan-fingerprint").build();
    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.validateTableGroupDescriptors(
            system, systemTable, primary, missing, Optional.empty()));
  }

  @Test
  void requiresTheCurrentTableToBelongToTheHistoryGroup() {
    var salt = new HashSaltStrategy();
    var system = new SystemTableBinding(TableName.valueOf("group_system"), new byte[] {'s'},
        "group-a", "salt-a", salt);
    var history = new StorageTableBinding(TableName.valueOf("group_history"), new byte[] {'h'},
        StorageTableBinding.Layout.HISTORY, salt);
    var current = new StorageTableBinding(TableName.valueOf("group_current"), new byte[] {'d'},
        StorageTableBinding.Layout.CURRENT, salt);
    var systemTable = historyLayout(ownedDescriptor(systemDescriptor(system, salt)));
    var historyTable = historyLayout(ownedDescriptor(history.descriptor()));
    var currentTable = historyLayout(ownedDescriptor(current.descriptor()));

    assertDoesNotThrow(() -> HBaseMaterializationStore.validateTableGroupDescriptors(
        system, systemTable, history, historyTable, Optional.of(currentTable)));
    var foreignCurrent = TableDescriptorBuilder.newBuilder(currentTable)
        .setValue("etcdhbase.m0.table-group-id", "foreign").build();
    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.validateTableGroupDescriptors(
            system, systemTable, history, historyTable, Optional.of(foreignCurrent)));
    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.validateTableGroupDescriptors(
            system, systemTable, history, historyTable, Optional.empty()));
  }

  private static TableDescriptor systemDescriptor(SystemTableBinding binding, HashSaltStrategy salt) {
    return TableDescriptorBuilder.newBuilder(binding.table())
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(binding.family())
            .setMaxVersions(1).build())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.salt-strategy-id", salt.profile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version", "1")
        .setValue("etcdhbase.m0.salt-bucket-count", "16")
        .setValue("etcdhbase.m0.salt-width-bytes", "2")
        .setValue("etcdhbase.m0.record-categories",
            "CONTROL,INVOCATION,CANDIDATE,MANIFEST,DECISION,SNAPSHOT_PIN,RESULT")
        .build();
  }

  private static TableDescriptor ownedDescriptor(TableDescriptor descriptor) {
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setValue("etcdhbase.m0.table-group-id", "group-a")
        .setValue("etcdhbase.m0.backend-cluster-id", "fixture-cluster")
        .setValue("etcdhbase.m0.plan-fingerprint", PLAN)
        .setValue("etcdhbase.m0.history-layout", "NATIVE_CELL_VERSIONS")
        .setValue("etcdhbase.m0.salt-profile-id", "salt-a")
        .setValue("etcdhbase.m0.schema-version", "1")
        .build();
  }

  private static HBaseMaterializationStore openWithAlarmWriter(HashSaltStrategy salt,
      StorageTableBinding primary, MaintenanceAlarmWriter writer, AsyncTable<?> table,
      RequestScope scope) {
    var system = new SystemTableBinding(TableName.valueOf("group_system"), new byte[] {'s'},
        "group-a", "salt-a", salt);
    var identity = new AuthorizedBackendIdentity("provider", "subject", "context",
        new AuthenticationScope("group-a", "profile-a"), Set.of("group-a"), 0);
    TableDescriptor systemTable = system.withMaintenanceAlarmCapability(
        ownedDescriptor(systemDescriptor(system, salt)));
    TableDescriptor primaryTable = ownedDescriptor(primary.descriptor());
    var connection = mock(AsyncConnection.class);
    var admin = mock(AsyncAdmin.class);
    var factory = mock(HBaseConnectionFactory.class);
    AsyncTableBuilder<?> builder = mock(AsyncTableBuilder.class, RETURNS_SELF);
    doReturn(CompletableFuture.completedFuture(connection)).when(factory).connectionFor(identity);
    doReturn(admin).when(connection).getAdmin();
    doReturn(CompletableFuture.completedFuture(systemTable)).when(admin).getDescriptor(system.table());
    doReturn(CompletableFuture.completedFuture(primaryTable)).when(admin).getDescriptor(primary.table());
    doReturn(builder).when(connection).getTableBuilder(primary.table());
    doReturn(table).when(builder).build();
    return HBaseMaterializationStore.openForTableGroup(factory, identity, system, primary,
        Optional.empty(), Optional.of(writer), scope).join();
  }

  private static PreparedCandidate candidate() {
    var transaction = TransactionId.create();
    var key = ByteKey.copyOf(new byte[] {7});
    byte[] value = {9};
    var record = StoredRecord.live(key,
        new StorageMetadata(1, 2, 1, 0, StorageMetadata.State.LIVE, value.length), value);
    return new PreparedCandidate(transaction, 1, 0, 1, record);
  }

  private static CommitDecision decision(PreparedCandidate candidate) {
    return new CommitDecision(candidate.transactionId(), InvocationId.create(),
        candidate.baseSequence() + 1, candidate.baseRevision(),
        candidate.record().metadata().modificationRevision(), ByteKey.copyOf(new byte[] {1}),
        candidate.contentDigest(), true);
  }

  private static TableDescriptor historyLayout(TableDescriptor descriptor) {
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setValue("etcdhbase.m0.history-layout", "SEPARATE_HISTORY_TABLE").build();
  }
  @Test
  void rejectsOversizedUnknownQualifierBeforeAccessingItsBackingArray() {
    var binding = new StorageTableBinding(TableName.valueOf("synthetic"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, new HashSaltStrategy());
    var row = Result.create(List.of(guardedQualifier(cell(), 4097)));

    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.validateQualifiers(
            binding, row, RowFenceMessages.RowKind.NATIVE));
  }

  @Test
  void rejectsOversizedCellsBeforeAccessingTheirBackingArrays() {
    Cell cell = cell();

    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.copyMetadata(guardedValue(cell, 4097)));
    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.copyValuePayload(guardedValue(cell,
            StorageMessages.MAX_VALUE_BYTES + 129)));
    assertThrows(IllegalArgumentException.class,
        () -> HBaseMaterializationStore.copyFence(guardedValue(cell,
            RowFenceMessages.MAX_BYTES + 1)));
  }

  private static Cell cell() {
    return new KeyValue(new byte[] {1}, new byte[] {'d'}, new byte[] {'q'}, 1L, new byte[] {1});
  }

  private static Cell guardedQualifier(Cell cell, int length) {
    return (Cell) Proxy.newProxyInstance(Cell.class.getClassLoader(), new Class<?>[] {Cell.class},
        (proxy, method, arguments) -> {
          if (method.getName().equals("getQualifierLength")) return length;
          if (method.getName().equals("getQualifierArray")) {
            throw new AssertionError("oversized cell qualifier accessed before rejection");
          }
          return method.invoke(cell, arguments);
        });
  }

  private static Cell guardedValue(Cell cell, int length) {
    return (Cell) Proxy.newProxyInstance(Cell.class.getClassLoader(), new Class<?>[] {Cell.class},
        (proxy, method, arguments) -> {
          if (method.getName().equals("getValueLength")) return length;
          if (method.getName().equals("getValueArray")) {
            throw new AssertionError("oversized cell value accessed before rejection");
          }
          return method.invoke(cell, arguments);
        });
  }
}
