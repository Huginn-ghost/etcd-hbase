package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.HBaseGenerationRebuildImporter.StorageTablePair;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.MaterializationStore;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.RetirementTombstone;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.lease.LeaseEnumerationPointer;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.lease.LeaseIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.GenerationRebuildProgress;
import io.etcdhbase.core.maintenance.GenerationRebuildProgressStore;
import io.etcdhbase.core.maintenance.RestoreRoot;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.codec.RevisionTimestamp;
import io.etcdhbase.hbase.codec.SystemRecordRetirementMessages;
import io.etcdhbase.hbase.storage.HBaseGenerationRebuildProgressStore;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseStorageTableImporter;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.HBaseSystemTableImporter;
import io.etcdhbase.hbase.storage.M3TestEnvironment;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

/** Real MiniCluster coverage for J53.4 retained-closure import and durable restore-root proof. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(value = 900, unit = TimeUnit.SECONDS)
class J53GenerationRebuildIT {
  private static final byte[] DATA_FAMILY = {'d'};
  private static final byte[] SYSTEM_FAMILY = {'s'};
  private static final byte[] STORAGE_VALUE = {'v'};
  private static final byte[] SYSTEM_VALUE = {'r'};
  private static final byte[] SYSTEM_TOMBSTONE = {'t'};
  private static final byte[] RETIRED_VALUE_GUARD = {0};
  private static final long RETIREMENT_TIMESTAMP = Long.MAX_VALUE - 1;
  private static final long OPERATION_TIMEOUT_SECONDS = 120;
  private static final Duration FIXTURE_TIMEOUT = Duration.ofMinutes(4);
  private static final String SYSTEM_TABLE_ID = "system";
  private static final String SYSTEM_STREAM_ID = "system:system";

  private M3TestEnvironment sourceEnvironment;
  private AsyncConnection connection;
  private StorageTableBinding sourceNative;
  private SystemTableBinding sourceSystem;
  private HBaseSystemRecordStore sourceRecords;
  private ByteKey leaseStateIdentity;
  private LeaseState expectedLeaseState;
  private ByteKey retiredWorksetIdentity;
  private RetirementTombstone expectedRetirement;
  private ByteKey deleteMarkerKey;

  @BeforeAll
  void startMiniClusterAndProvisionSourceClosure() throws Exception {
    sourceEnvironment = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY, 1);
    try {
      connection = await(sourceEnvironment.factory().connectionFor(sourceEnvironment.identity()));
      sourceSystem = sourceEnvironment.system();
      TableDescriptor sourceDescriptor = await(
          connection.getAdmin().getDescriptor(sourceSystem.table()));
      TableDescriptor upgraded = sourceSystem.withAuxiliaryCapability(sourceDescriptor);
      upgraded = sourceSystem.withLeaseBindingCapability(upgraded);
      upgraded = sourceSystem.withLeaseExpiryCheckpointCapability(upgraded);
      upgraded = sourceSystem.withEventRevisionIndexCapability(upgraded);
      await(connection.getAdmin().modifyTable(upgraded));
      try (RequestScope scope = RequestScope.withTimeout(FIXTURE_TIMEOUT)) {
        sourceRecords = await(HBaseSystemRecordStore.open(sourceEnvironment.factory(),
            sourceEnvironment.identity(), sourceSystem, scope));
        seedRetainedAndExcludedSystemRecords(scope);
        seedStorageRows(scope);
      }
    } catch (Exception | Error failure) {
      try {
        sourceEnvironment.close();
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  @AfterAll
  void stopMiniCluster() throws Exception {
    if (sourceEnvironment != null) sourceEnvironment.close();
  }

  @Test
  void importsRetainedClosureAcrossSaltProfilesAndPersistsVerifiedRestoreRoot() throws Exception {
    long targetClusterId = sourceEnvironment.clusterId() + 1;
    if (targetClusterId == 0) targetClusterId = 1;
    Fixture fixture = createFixture(16, "complete", targetClusterId);
    assertNotEquals(sourceEnvironment.clusterId(), fixture.plan().target().clusterId());
    RestoreRoot root = importAndReopenVerifiedRoot(fixture);
    assertStorageBindingsUseTargetSalt(fixture);
    assertRetainedAndExcludedSystemRecords(fixture, root);
    assertDeleteMarkerAndRejectTimestampTampering(fixture);
  }

  private RestoreRoot importAndReopenVerifiedRoot(Fixture fixture) throws Exception {
    RestoreRoot root = importer(fixture, fixture.progressStore()).importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem());
    assertEquals(3, root.tableProofs().size());
    assertEquals(4, root.pageCheckpoints().size());
    RestoreRoot.SystemRecordTypeProof identityProof = systemProof(
        root, SystemRecordType.TABLE_GROUP_IDENTITY);
    assertNotEquals(identityProof.sourceDigest(), identityProof.targetDigest(),
        "restore-root retains the actual source and target identity digests");
    assertTrue(root.pageCheckpoints().stream().allMatch(
        GenerationRebuildProgress.PageCheckpoint::complete));
    assertEquals(GenerationRebuildProgress.Stage.TARGET_VERIFIED,
        fixture.progressStore().load(fixture.plan(), fixture.sourceCut())
            .orElseThrow().completedStage().orElseThrow());

    HBaseGenerationRebuildProgressStore reopenedProgress = new HBaseGenerationRebuildProgressStore(
        connection, fixture.progressTable(), operationTimeout());
    RestoreRoot durableRoot = reopenedProgress.loadRoot(fixture.plan(), fixture.sourceCut())
        .orElseThrow();
    assertTrue(Arrays.equals(root.encode(), durableRoot.encode()));
    assertEquals(RestoreRoot.FORMAT_VERSION, durableRoot.formatVersion());

    RestoreRoot resumedRoot = importer(fixture, reopenedProgress).importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem());
    assertArrayEquals(durableRoot.encode(), resumedRoot.encode(),
        "reopening a verified operation must validate and return the same root");
    return root;
  }

  @Test
  void resumesV4RootFromEveryDurableImportStage() throws Exception {
    assertResumesHistoricalRootFromEveryStage(4);
  }

  @Test
  void resumesV5RootFromEveryDurableImportStage() throws Exception {
    assertResumesHistoricalRootFromEveryStage(5);
  }

  private void assertResumesHistoricalRootFromEveryStage(int version) throws Exception {
    for (GenerationRebuildProgress.Stage stage : List.of(
        GenerationRebuildProgress.Stage.IMPORT_STARTED,
        GenerationRebuildProgress.Stage.DATA_IMPORTED,
        GenerationRebuildProgress.Stage.TARGET_VERIFIED)) {
      Fixture fixture = createFixture(16, "legacy_v" + version + "_" + stage.name().toLowerCase());
      RestoreRoot root = interruptAfterLegacyRoot(fixture, version);
      GenerationRebuildProgress before = fixture.progressStore()
          .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
      if (stage != GenerationRebuildProgress.Stage.IMPORT_STARTED) {
        GenerationRebuildProgress imported = before.dataImported(root);
        assertTrue(fixture.progressStore().compareAndSet(before, imported));
        before = imported;
      }
      if (stage == GenerationRebuildProgress.Stage.TARGET_VERIFIED) {
        GenerationRebuildProgress verified = before.targetVerified(root);
        assertTrue(fixture.progressStore().compareAndSet(before, verified));
        before = verified;
      }

      RestoreRoot resumed = importer(fixture, fixture.progressStore()).importAndVerify(
          fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
          fixture.targetSystem());
      GenerationRebuildProgress after = fixture.progressStore()
          .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
      assertArrayEquals(root.encode(), resumed.encode(), stage.name());
      assertArrayEquals(root.encode(), fixture.progressStore()
          .loadRoot(fixture.plan(), fixture.sourceCut()).orElseThrow().encode());
      assertEquals(before.pageCheckpoints(), after.pageCheckpoints());
      assertEquals(before.receipts(), after.receipts().subList(0, before.receipts().size()));
      assertEquals(GenerationRebuildProgress.Stage.TARGET_VERIFIED,
          after.completedStage().orElseThrow());
      assertEquals(Optional.of(root.digest()),
          after.resultDigest(GenerationRebuildProgress.Stage.TARGET_VERIFIED));
    }
  }

  @Test
  void rejectsNewSystemDomainDuringV4ResumeWithoutChangingRootOrProgress() throws Exception {
    Fixture fixture = createFixture(16, "legacy_extra_type");
    RestoreRoot root = interruptAfterLegacyRoot(fixture);
    GenerationRebuildProgress before = fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
    ByteKey identity = ByteKey.copyOf(new byte[] {'x'});
    for (SystemTableBinding binding : List.of(sourceSystem, fixture.targetSystem())) {
      byte[] row = binding.row(SystemRecordType.MEMBER_DIRECTORY_ROOT, identity);
      await(connection.getTable(binding.table()).put(new Put(row)
          .addColumn(binding.family(), SYSTEM_VALUE, new byte[] {1})));
      try {
        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> importer(fixture, fixture.progressStore()).importAndVerify(
                fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
                fixture.targetSystem()));
        assertTrue(failure.getMessage().contains("outside the restore-root domain"));
        assertTrue(before.sameState(fixture.progressStore()
            .load(fixture.plan(), fixture.sourceCut()).orElseThrow()));
        assertArrayEquals(root.encode(), fixture.progressStore()
            .loadRoot(fixture.plan(), fixture.sourceCut()).orElseThrow().encode());
      } finally {
        await(connection.getTable(binding.table()).delete(new Delete(row)));
      }
    }
  }

  @Test
  void v6ProvesButDoesNotCopyActiveMarker() throws Exception {
    long targetClusterId = sourceEnvironment.clusterId() + 1;
    if (targetClusterId == 0) targetClusterId = 1;
    Fixture fixture = createFixture(16, "active_marker", targetClusterId);
    byte[] row = sourceSystem.row(SystemRecordType.BOOTSTRAP_ACTIVE, ByteKey.copyOf(new byte[] {'a'}));
    await(connection.getTable(sourceSystem.table()).put(new Put(row)
        .addColumn(sourceSystem.family(), SYSTEM_VALUE, new byte[] {1})));
    try {
      RestoreRoot root = importAndReopenVerifiedRoot(fixture);
      assertEquals(6, root.formatVersion());
      assertEquals(1, systemProof(root, SystemRecordType.BOOTSTRAP_ACTIVE).sourceRowCount());
      assertEquals(0, systemProof(root, SystemRecordType.BOOTSTRAP_ACTIVE).targetRowCount());
      assertFalse(rawRowExists(fixture.targetSystem().table(), fixture.targetSystem().row(
          SystemRecordType.BOOTSTRAP_ACTIVE, ByteKey.copyOf(new byte[] {'a'})),
          fixture.targetSystem().family()));
    } finally {
      await(connection.getTable(sourceSystem.table()).delete(new Delete(row)));
    }
  }

  @Test
  void v5ResumePreservesRootAndRejectsActiveOutsideHistoricalDomain() throws Exception {
    Fixture fixture = createFixture(16, "v5_active");
    RestoreRoot root = interruptAfterLegacyRoot(fixture, 5);
    GenerationRebuildProgress before = fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
    ByteKey identity = ByteKey.copyOf(new byte[] {'x'});
    for (SystemTableBinding binding : List.of(sourceSystem, fixture.targetSystem())) {
      byte[] row = binding.row(SystemRecordType.BOOTSTRAP_ACTIVE, identity);
      await(connection.getTable(binding.table()).put(new Put(row)
          .addColumn(binding.family(), SYSTEM_VALUE, new byte[] {1})));
      try {
        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> importer(fixture, fixture.progressStore()).importAndVerify(
                fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
                fixture.targetSystem()));
        assertTrue(failure.getMessage().contains("outside the restore-root domain"));
        assertTrue(before.sameState(fixture.progressStore()
            .load(fixture.plan(), fixture.sourceCut()).orElseThrow()));
        assertArrayEquals(root.encode(), fixture.progressStore()
            .loadRoot(fixture.plan(), fixture.sourceCut()).orElseThrow().encode());
      } finally {
        await(connection.getTable(binding.table()).delete(new Delete(row)));
      }
    }
    RestoreRoot resumed = importer(fixture, fixture.progressStore()).importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem, fixture.targetSystem());
    assertArrayEquals(root.encode(), resumed.encode());
    assertEquals(GenerationRebuildProgress.Stage.TARGET_VERIFIED, fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow().completedStage().orElseThrow());
  }

  private RestoreRoot interruptAfterLegacyRoot(Fixture fixture) throws Exception {
    return interruptAfterLegacyRoot(fixture, 4);
  }

  private RestoreRoot interruptAfterLegacyRoot(Fixture fixture, int version) throws Exception {
    var fault = new PersistLegacyRootThenInterruptStore(fixture.progressStore(), version);
    assertThrows(IOException.class, () -> importer(fixture, fault).importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem()));
    RestoreRoot root = fixture.progressStore().loadRoot(fixture.plan(), fixture.sourceCut())
        .orElseThrow();
    assertEquals(version, root.formatVersion());
    assertEquals(GenerationRebuildProgress.Stage.IMPORT_STARTED, fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow().completedStage().orElseThrow());
    return root;
  }

  private void assertStorageBindingsUseTargetSalt(Fixture fixture) {
    for (StorageTablePair pair : fixture.storagePairs()) {
      ByteKey sourceRow = ByteKey.copyOf(pair.source().codec().encode(
          ByteKey.copyOf(new byte[] {'j', '5', '3', '-', pair.tableId().getBytes()[0]}), 2));
      ByteKey targetRow = ByteKey.copyOf(pair.target().codec().encode(
          ByteKey.copyOf(new byte[] {'j', '5', '3', '-', pair.tableId().getBytes()[0]}), 2));
      assertNotEquals(sourceRow, targetRow, pair.tableId() + " row key must use the target salt profile");
    }

    ByteKey sourceLeaseRow = ByteKey.copyOf(sourceSystem.row(
        SystemRecordType.LEASE_STATE, leaseStateIdentity));
    ByteKey targetLeaseRow = ByteKey.copyOf(fixture.targetSystem().row(
        SystemRecordType.LEASE_STATE, leaseStateIdentity));
    assertNotEquals(sourceLeaseRow, targetLeaseRow);
  }

  private void assertRetainedAndExcludedSystemRecords(Fixture fixture, RestoreRoot root)
      throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(FIXTURE_TIMEOUT)) {
      HBaseSystemRecordStore targetRecords = await(HBaseSystemRecordStore.open(
          sourceEnvironment.factory(), sourceEnvironment.identity(), fixture.targetSystem(), scope));
      ByteKey persistedLease = await(targetRecords.read(
          SystemRecordType.LEASE_STATE, leaseStateIdentity, scope)).orElseThrow();
      assertEquals(expectedLeaseState.deadlineEpochMillis(),
          LeaseStateMessages.decode(persistedLease).deadlineEpochMillis());
      ByteKey importedIdentity = await(targetRecords.read(SystemRecordType.TABLE_GROUP_IDENTITY,
          ByteKey.copyOf(new byte[] {'c'}), scope)).orElseThrow();
      byte[] encodedIdentity = importedIdentity.bytes();
      assertEquals(1 + Long.BYTES, encodedIdentity.length);
      assertEquals(1, Byte.toUnsignedInt(encodedIdentity[0]));
      assertEquals(fixture.plan().target().clusterId(), ByteBuffer.wrap(encodedIdentity).getLong(1));
      assertEquals(Optional.of(expectedRetirement), await(targetRecords.readTombstone(
          SystemRecordType.WORKSET, retiredWorksetIdentity, scope)));
    }

    assertTrue(rawRowExists(fixture.targetSystem().table(), fixture.targetSystem().row(
        SystemRecordType.LEASE_STATE, leaseStateIdentity), fixture.targetSystem().family()));
    for (SystemRecordType excluded : List.of(SystemRecordType.CONTROL,
        SystemRecordType.RECOVERY_CHECKPOINT, SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT, SystemRecordType.COMPACTION)) {
      ByteKey identity = excludedIdentity(excluded);
      assertFalse(rawRowExists(fixture.targetSystem().table(),
          fixture.targetSystem().row(excluded, identity), fixture.targetSystem().family()),
          excluded + " must not enter the retained target closure");
      assertEquals(0, systemProof(root, excluded).targetRowCount());
    }
  }

  private void assertDeleteMarkerAndRejectTimestampTampering(Fixture fixture) throws Exception {
    StorageTableBinding nativeTarget = fixture.storagePairs().stream()
        .filter(pair -> pair.tableId().equals("native"))
        .findFirst().orElseThrow().target();
    byte[] importedDeleteRow = nativeTarget.codec().encode(deleteMarkerKey, 4);
    List<Cell> deleteCells = rawCells(nativeTarget.table(), importedDeleteRow, DATA_FAMILY);
    assertTrue(deleteCells.stream().anyMatch(cell ->
        cell.getType().getCode() == KeyValue.Type.Delete.getCode()));

    byte[] identityRow = fixture.targetSystem().row(SystemRecordType.TABLE_GROUP_IDENTITY,
        ByteKey.copyOf(new byte[] {'c'}));
    List<Cell> identityCells = rawCells(fixture.targetSystem().table(), identityRow, SYSTEM_FAMILY);
    assertEquals(1, identityCells.size());
    Cell identityCell = identityCells.getFirst();
    Put changedTimestamp = new Put(identityRow).setDurability(Durability.SYNC_WAL)
        .addColumn(SYSTEM_FAMILY, SYSTEM_VALUE, Math.addExact(identityCell.getTimestamp(), 1),
            CellUtil.cloneValue(identityCell));
    await(connection.getTable(fixture.targetSystem().table()).put(changedTimestamp));
    TableDescriptor sourceSystemDescriptor = await(
        connection.getAdmin().getDescriptor(sourceSystem.table()));
    TableDescriptor targetSystemDescriptor = await(
        connection.getAdmin().getDescriptor(fixture.targetSystem().table()));
    assertThrows(IllegalStateException.class, () -> HBaseSystemTableImporter.verifyImportedTable(
        connection, fixture.plan(), sourceSystem, fixture.targetSystem(), sourceSystemDescriptor,
        targetSystemDescriptor, limits(fixture.pageRows())),
        "cross-cluster ID normalization must still compare other identity-cell fields");
  }

  @Test
  void rejectsOversizedSourceRowWithoutAdvancingThePageOrPublishingRoot() throws Exception {
    Fixture fixture = createFixture(1, "oversized_row");
    var bounded = new HBaseStorageTableImporter.Limits(1, 2L << 20, 128, 1,
        1_000, 64L << 20, operationTimeout());
    var importer = new HBaseGenerationRebuildImporter(connection, fixture.progressStore(), bounded);

    assertThrows(IllegalArgumentException.class, () -> importer.importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem()));
    GenerationRebuildProgress progress = fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
    assertEquals(GenerationRebuildProgress.Stage.IMPORT_STARTED,
        progress.completedStage().orElseThrow());
    assertTrue(progress.pageCheckpoints().isEmpty(), "the failed page must not advance a cursor");
    assertTrue(fixture.progressStore().loadRoot(fixture.plan(), fixture.sourceCut()).isEmpty());
  }

  @Test
  void refusesToPersistRestoreRootWithPageReceiptsDifferentFromDurableProgress() throws Exception {
    Fixture fixture = createFixture(16, "root_page_mismatch");
    MismatchedRootStore mismatchedRootStore = new MismatchedRootStore(fixture.progressStore());

    assertThrows(IllegalArgumentException.class, () -> importer(fixture, mismatchedRootStore)
        .importAndVerify(fixture.plan(), fixture.sourceCut(), fixture.storagePairs(),
            sourceSystem, fixture.targetSystem()));

    GenerationRebuildProgress progress = fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
    assertEquals(GenerationRebuildProgress.Stage.IMPORT_STARTED,
        progress.completedStage().orElseThrow());
    assertTrue(progress.pageCheckpoints().stream()
        .allMatch(GenerationRebuildProgress.PageCheckpoint::complete));
    assertTrue(fixture.progressStore().loadRoot(fixture.plan(), fixture.sourceCut()).isEmpty(),
        "an inconsistent root must be rejected before it becomes immutable");
    RestoreRoot submittedRoot = mismatchedRootStore.submittedRoot();
    assertNotNull(submittedRoot);
    assertThrows(IllegalStateException.class, () -> fixture.progressStore().compareAndSet(
        progress, progress.dataImported(submittedRoot)),
        "progress must not become DATA_IMPORTED before its root is durable");
    assertTrue(fixture.progressStore().loadRoot(fixture.plan(), fixture.sourceCut()).isEmpty());
  }

  @Test
  void resumesAfterSecondSystemPageCasFailureWithExactRowsAndNoEarlyRoot() throws Exception {
    Fixture fixture = createFixture(1, "resume");
    FailSecondSystemPageStore fault = new FailSecondSystemPageStore(
        fixture.progressStore(), SYSTEM_STREAM_ID);

    assertThrows(IOException.class, () -> importer(fixture, fault).importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem()));
    assertNotNull(fault.failedSourceRow());

    GenerationRebuildProgress interrupted = fixture.progressStore()
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
    GenerationRebuildProgress.PageCheckpoint checkpoint = interrupted
        .pageCheckpoint(SYSTEM_STREAM_ID).orElseThrow();
    assertEquals(1, checkpoint.pageCount(), "the rejected second CAS must not advance the cursor");
    assertTrue(fixture.progressStore().loadRoot(fixture.plan(), fixture.sourceCut()).isEmpty());

    var decoded = sourceSystem.keyCodec().decode(fault.failedSourceRow().bytes());
    assertTrue(GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES
        .contains(decoded.type()));
    byte[] durableTargetRow = fixture.targetSystem().row(decoded.type(), decoded.identity());
    List<ByteKey> beforeRetry = visibleCellValues(fixture.targetSystem().table(), durableTargetRow,
        fixture.targetSystem().family());
    assertFalse(beforeRetry.isEmpty(), "the second page row must have been written before its failed CAS");

    RestoreRoot root = importer(fixture, fixture.progressStore()).importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem());
    List<ByteKey> afterRetry = visibleCellValues(fixture.targetSystem().table(), durableTargetRow,
        fixture.targetSystem().family());
    assertEquals(beforeRetry, afterRetry, "resume must accept the exact existing row");
    assertTrue(Arrays.equals(root.encode(), fixture.progressStore()
        .loadRoot(fixture.plan(), fixture.sourceCut()).orElseThrow().encode()));
    assertEquals(GenerationRebuildProgress.Stage.TARGET_VERIFIED,
        fixture.progressStore().load(fixture.plan(), fixture.sourceCut())
            .orElseThrow().completedStage().orElseThrow());
  }

  @Test
  void durableProgressCasFailurePreservesTheWinningCursorAndAllowsRetry() throws Exception {
    Fixture fixture = createFixture(1, "progress_cas_retry");
    HBaseGenerationRebuildProgressStore progressStore = fixture.progressStore();
    GenerationRebuildProgress initial = GenerationRebuildProgress.begin(
        fixture.plan(), fixture.sourceCut());
    assertTrue(progressStore.createIfAbsent(initial));

    GenerationRebuildProgress validated = initial.targetValidatedEmpty();
    assertTrue(progressStore.compareAndSet(initial, validated));
    GenerationRebuildProgress started = validated.importStarted();
    assertTrue(progressStore.compareAndSet(validated, started));

    List<String> streamIds = fixture.plan().importStreamIds();
    assertTrue(streamIds.size() >= 2);
    ByteKey firstCursor = ByteKey.copyOf(new byte[] {1});
    ByteKey retryCursor = ByteKey.copyOf(new byte[] {2});
    ByteKey pageDigest = ByteKey.copyOf(new byte[32]);
    GenerationRebuildProgress winningUpdate = started.pageImported(streamIds.get(0),
        Optional.of(firstCursor), 1, 1, 1, pageDigest, false);
    GenerationRebuildProgress staleUpdate = started.pageImported(streamIds.get(1),
        Optional.of(retryCursor), 1, 1, 1, pageDigest, false);

    assertTrue(progressStore.compareAndSet(started, winningUpdate));
    assertFalse(progressStore.compareAndSet(started, staleUpdate),
        "a stale durable snapshot must lose the progress CAS");

    GenerationRebuildProgress durableWinner = progressStore
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow();
    assertTrue(winningUpdate.sameState(durableWinner));
    GenerationRebuildProgress retriedUpdate = durableWinner.pageImported(streamIds.get(1),
        Optional.of(retryCursor), 1, 1, 1, pageDigest, false);
    assertTrue(progressStore.compareAndSet(durableWinner, retriedUpdate));
    assertTrue(retriedUpdate.sameState(progressStore
        .load(fixture.plan(), fixture.sourceCut()).orElseThrow()));
  }

  @Test
  void rejectsBindingCodecAndDescriptorMismatchesBeforeProgressOrTargetWrites() throws Exception {
    Fixture fixture = createFixture(16, "reject");
    HBaseGenerationRebuildImporter importer = importer(fixture, fixture.progressStore());

    SystemTableBinding wrongBinding = new SystemTableBinding(fixture.targetSystem().table(),
        SYSTEM_FAMILY, sourceSystem.tableGroupId(), "wrong-j53-salt-profile",
        fixture.targetSystemSalt());
    assertThrows(IllegalArgumentException.class, () -> importer.importAndVerify(
        fixture.plan(), fixture.sourceCut(), fixture.storagePairs(), sourceSystem, wrongBinding));
    assertNoProgressOrTargetWrites(fixture, fixture.plan());

    GenerationRebuildPlan.SystemTableMapping mapping = fixture.plan().systemTableMapping();
    GenerationRebuildPlan.SystemTableMapping wrongCodec = new GenerationRebuildPlan.SystemTableMapping(
        mapping.tableId(), mapping.sourcePhysicalTable(), mapping.targetPhysicalTable(),
        mapping.sourceBindingFingerprint(), mapping.targetBindingFingerprint(),
        mapping.sourceKeyCodecFormat(), mapping.targetKeyCodecFormat() + 1,
        mapping.retainedRecordTypes());
    GenerationRebuildPlan badCodecPlan = new GenerationRebuildPlan(
        UUID.randomUUID(), fixture.plan().tableGroupIdentity(), fixture.plan().source(),
        fixture.plan().target(), fixture.plan().tableMappings(), wrongCodec);
    assertThrows(IllegalArgumentException.class, () -> importer.importAndVerify(
        badCodecPlan, fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem()));
    assertNoProgressOrTargetWrites(fixture, badCodecPlan);

    GenerationRebuildPlan.Generation target = fixture.plan().target();
    byte[] wrongDigestBytes = target.descriptorDigest().bytes();
    wrongDigestBytes[0] ^= 1;
    GenerationRebuildPlan.Generation wrongDescriptor = new GenerationRebuildPlan.Generation(
        target.generationId(), target.clusterId(), target.profileFingerprint(),
        ByteKey.copyOf(wrongDigestBytes), target.physicalTables());
    GenerationRebuildPlan badDescriptorPlan = new GenerationRebuildPlan(
        UUID.randomUUID(), fixture.plan().tableGroupIdentity(), fixture.plan().source(),
        wrongDescriptor, fixture.plan().tableMappings(), fixture.plan().systemTableMapping());
    assertThrows(IllegalArgumentException.class, () -> importer.importAndVerify(
        badDescriptorPlan, fixture.sourceCut(), fixture.storagePairs(), sourceSystem,
        fixture.targetSystem()));
    assertNoProgressOrTargetWrites(fixture, badDescriptorPlan);
  }

  private void seedRetainedAndExcludedSystemRecords(RequestScope scope) throws Exception {
    LeaseIdentity leaseIdentity = new LeaseIdentity(29, 3);
    expectedLeaseState = LeaseState.grant(leaseIdentity, 30, 4_000_000_000L, 51);
    leaseStateIdentity = LeaseRecordIdentity.stateVersion(leaseIdentity.leaseId(),
        expectedLeaseState.sequence());
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.LEASE_STATE, leaseStateIdentity,
        LeaseStateMessages.encode(expectedLeaseState), scope)));
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.LEASE_ENUMERATION, LeaseRecordIdentity.enumeration(leaseIdentity.leaseId()),
        new LeaseEnumerationPointer(expectedLeaseState.sequence()).encode(), scope)));
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.AUXILIARY, ByteKey.copyOf(new byte[] {1}),
        ByteKey.copyOf(new byte[] {11, 12}), scope)));
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.AUXILIARY, ByteKey.copyOf(new byte[] {2}),
        ByteKey.copyOf(new byte[] {21, 22}), scope)));

    LeaseExpiryCheckpoint expiryCheckpoint = new LeaseExpiryCheckpoint(1, 2, 1, 0,
        10_000, LeaseExpiryCheckpoint.idleAt(10_000));
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
        LeaseExpiryCheckpoint.versionIdentity(expiryCheckpoint.sequence()),
        expiryCheckpoint.encode(), scope)));

    io.etcdhbase.core.commit.EventIndexBackfillCheckpoint backfill =
        new io.etcdhbase.core.commit.EventIndexBackfillCheckpoint(1, 2, 1, 1, 1,
            1, 1, 1, 0, ByteKey.copyOf(new byte[16]));
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
        io.etcdhbase.core.commit.EventIndexBackfillCheckpoint.versionIdentity(backfill.sequence()),
        backfill.encode(), scope)));
    assertEquals(SystemRecordStore.CreateResult.CREATED, await(sourceRecords.createIfAbsent(
        SystemRecordType.RECOVERY_CHECKPOINT, ByteKey.copyOf(new byte[] {3}),
        ByteKey.copyOf(new byte[] {31}), scope)));

    retiredWorksetIdentity = ByteKey.copyOf(new byte[] {53, 1});
    expectedRetirement = new RetirementTombstone(SystemRecordType.WORKSET,
        retiredWorksetIdentity, ByteKey.copyOf(new byte[32]), 1, InvocationId.create(),
        SystemRecordRetirement.Reason.UNREFERENCED_CLOSURE, 3, 2);
    Put retired = new Put(sourceSystem.row(SystemRecordType.WORKSET, retiredWorksetIdentity))
        .setDurability(Durability.SYNC_WAL)
        .addColumn(sourceSystem.family(), SYSTEM_VALUE, RETIREMENT_TIMESTAMP, RETIRED_VALUE_GUARD)
        .addColumn(sourceSystem.family(), SYSTEM_TOMBSTONE, RETIREMENT_TIMESTAMP,
            SystemRecordRetirementMessages.encode(expectedRetirement));
    await(connection.getTable(sourceSystem.table()).put(retired));
    assertEquals(Optional.of(expectedRetirement), await(sourceRecords.readTombstone(
        SystemRecordType.WORKSET, retiredWorksetIdentity, scope)));

    putRawSystemRecord(SystemRecordType.COMPACTION, ByteKey.copyOf(new byte[] {54}),
        ByteKey.copyOf(new byte[] {41}));
  }

  private void seedStorageRows(RequestScope scope) throws Exception {
    ByteKey historyKey = ByteKey.copyOf(new byte[] {'h', 0, (byte) 0xff});
    apply(sourceEnvironment.materialization(), liveCandidate(historyKey, 0, 1, 2, 1,
        new byte[] {7, 8}), scope);
    apply(sourceEnvironment.materialization(), tombstoneCandidate(historyKey, 1, 2, 3, 1), scope);

    sourceNative = new StorageTableBinding(TableName.valueOf("j53_source_native_"
        + UUID.randomUUID().toString().replace("-", "")), DATA_FAMILY,
        StorageTableBinding.Layout.NATIVE, sourceEnvironment.salt());
    await(connection.getAdmin().createTable(sourceNative.descriptor()));
    HBaseMaterializationStore nativeMaterializer = await(HBaseMaterializationStore.open(
        sourceEnvironment.factory(), sourceEnvironment.identity(), sourceNative, Optional.empty(), scope));
    ByteKey nativeKey = ByteKey.copyOf(new byte[] {'n', 0, (byte) 0xff});
    apply(nativeMaterializer, liveCandidate(nativeKey, 0, 1, 2, 1,
        new byte[] {17, 18}), scope);
    apply(nativeMaterializer, tombstoneCandidate(nativeKey, 1, 2, 3, 1), scope);

    deleteMarkerKey = ByteKey.copyOf(new byte[] {'d', 'e', 'l', 'e', 't', 'e', 0, (byte) 0xff});
    byte[] deleteRow = sourceNative.codec().encode(deleteMarkerKey, 4);
    Delete marker = new Delete(deleteRow).setDurability(Durability.SYNC_WAL)
        .addColumn(sourceNative.family(), STORAGE_VALUE, RevisionTimestamp.timestamp(4));
    await(connection.getTable(sourceNative.table()).delete(marker));
    assertTrue(rawRowExists(sourceNative.table(), deleteRow, sourceNative.family()));
  }

  private Fixture createFixture(int pageRows, String label) throws Exception {
    return createFixture(pageRows, label, sourceEnvironment.clusterId());
  }

  private Fixture createFixture(int pageRows, String label, long targetClusterId) throws Exception {
    String suffix = label + "_" + UUID.randomUUID().toString().replace("-", "");
    SaltProfile targetProfile = new SaltProfile(HashSaltStrategy.STRATEGY_ID, 1, 17, 3);
    HashSaltStrategy targetSalt = new HashSaltStrategy(targetProfile);
    List<StorageTablePair> pairs = new ArrayList<>();
    StorageTableBinding sourceHistory = sourceEnvironment.primary();
    StorageTableBinding sourceCurrent = sourceEnvironment.current().orElseThrow();
    StorageTableBinding targetHistory = new StorageTableBinding(
        TableName.valueOf("j53_" + suffix + "_history"), DATA_FAMILY,
        StorageTableBinding.Layout.HISTORY, targetSalt);
    StorageTableBinding targetCurrent = new StorageTableBinding(
        TableName.valueOf("j53_" + suffix + "_current"), DATA_FAMILY,
        StorageTableBinding.Layout.CURRENT, targetSalt);
    StorageTableBinding targetNative = new StorageTableBinding(
        TableName.valueOf("j53_" + suffix + "_native"), DATA_FAMILY,
        StorageTableBinding.Layout.NATIVE, targetSalt);
    for (StorageTableBinding target : List.of(targetHistory, targetCurrent, targetNative)) {
      await(connection.getAdmin().createTable(target.descriptor()));
    }
    pairs.add(new StorageTablePair("history", sourceHistory, targetHistory));
    pairs.add(new StorageTablePair("current", sourceCurrent, targetCurrent));
    pairs.add(new StorageTablePair("native", sourceNative, targetNative));

    TableName targetSystemTable = TableName.valueOf("j53_" + suffix + "_system");
    SystemTableBinding targetSystem = new SystemTableBinding(targetSystemTable, SYSTEM_FAMILY,
        sourceSystem.tableGroupId(), "m3-fixture-target-salt", targetSalt);
    TableDescriptor sourceSystemDescriptor = await(
        connection.getAdmin().getDescriptor(sourceSystem.table()));
    await(connection.getAdmin().createTable(systemDescriptor(targetSystem, sourceSystemDescriptor)));

    List<TableDescriptor> sourceDescriptors = new ArrayList<>();
    List<TableDescriptor> targetDescriptors = new ArrayList<>();
    List<GenerationRebuildPlan.TableMapping> mappings = new ArrayList<>();
    for (StorageTablePair pair : pairs) {
      sourceDescriptors.add(await(connection.getAdmin().getDescriptor(pair.source().table())));
      targetDescriptors.add(await(connection.getAdmin().getDescriptor(pair.target().table())));
      RestoreRoot.DerivedDomain domain = switch (pair.source().layout()) {
        case CURRENT -> RestoreRoot.DerivedDomain.CURRENT_ROW_GUARD;
        case HISTORY -> RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD;
        case NATIVE -> RestoreRoot.DerivedDomain.NATIVE_ROW_GUARD;
      };
      mappings.add(new GenerationRebuildPlan.TableMapping(pair.tableId(), physical(pair.source().table()),
          physical(pair.target().table()), List.of(domain)));
    }
    sourceDescriptors.add(sourceSystemDescriptor);
    TableDescriptor targetSystemDescriptor = await(
        connection.getAdmin().getDescriptor(targetSystem.table()));
    targetDescriptors.add(targetSystemDescriptor);

    ByteKey sourceDescriptorDigest = HBaseGenerationRebuildImporter.descriptorDigest(sourceDescriptors);
    ByteKey targetDescriptorDigest = HBaseGenerationRebuildImporter.descriptorDigest(targetDescriptors);
    List<ByteKey> sourceTables = new ArrayList<>(pairs.stream()
        .map(pair -> physical(pair.source().table())).toList());
    sourceTables.add(physical(sourceSystem.table()));
    List<ByteKey> targetTables = new ArrayList<>(pairs.stream()
        .map(pair -> physical(pair.target().table())).toList());
    targetTables.add(physical(targetSystem.table()));
    GenerationRebuildPlan.Generation sourceGeneration = new GenerationRebuildPlan.Generation(
        1, sourceEnvironment.clusterId(), sourceSystem.profileFingerprint(), sourceDescriptorDigest,
        sourceTables);
    GenerationRebuildPlan.Generation targetGeneration = new GenerationRebuildPlan.Generation(
        2, targetClusterId, targetSystem.profileFingerprint(), targetDescriptorDigest,
        targetTables);
    GenerationRebuildPlan.SystemTableMapping systemMapping =
        new GenerationRebuildPlan.SystemTableMapping(SYSTEM_TABLE_ID,
            physical(sourceSystem.table()), physical(targetSystem.table()),
            sourceSystem.profileFingerprint(), targetSystem.profileFingerprint(),
            sourceSystem.keyCodec().formatVersion(), targetSystem.keyCodec().formatVersion(),
            GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES);
    GenerationRebuildPlan plan = new GenerationRebuildPlan(UUID.randomUUID(),
        ByteKey.copyOf(sourceSystem.tableGroupId().getBytes(java.nio.charset.StandardCharsets.UTF_8)),
        sourceGeneration, targetGeneration, mappings, systemMapping);
    RestoreRoot.SourceCut sourceCut = new RestoreRoot.SourceCut(sourceEnvironment.clusterId(),
        1, 1, 1, 1, 1, 1, 0);

    TableName progressTable = TableName.valueOf("j53_" + suffix + "_progress");
    await(connection.getAdmin().createTable(HBaseGenerationRebuildProgressStore.descriptor(progressTable)));
    HBaseGenerationRebuildProgressStore progressStore =
        new HBaseGenerationRebuildProgressStore(connection, progressTable, operationTimeout());
    return new Fixture(plan, sourceCut, List.copyOf(pairs), targetSystem, targetSalt,
        progressTable, progressStore, pageRows);
  }

  private static TableDescriptor systemDescriptor(SystemTableBinding binding,
      TableDescriptor sourceDescriptor) {
    var builder = TableDescriptorBuilder.newBuilder(binding.table())
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(binding.family())
            .setMaxVersions(1).setTimeToLive(HConstants.FOREVER).build())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.table-group-id", binding.tableGroupId())
        .setValue("etcdhbase.m0.salt-profile-id", "m3-fixture-target-salt")
        .setValue("etcdhbase.m0.salt-strategy-id", binding.saltProfile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version",
            Integer.toString(binding.saltProfile().encodingVersion()))
        .setValue("etcdhbase.m0.salt-bucket-count",
            Integer.toString(binding.saltProfile().bucketCount()))
        .setValue("etcdhbase.m0.salt-width-bytes",
            Integer.toString(binding.saltProfile().saltWidthBytes()))
        .setValue("etcdhbase.m0.record-categories",
            sourceDescriptor.getValue("etcdhbase.m0.record-categories"))
        .setValue("etcdhbase.m4.auxiliary-format",
            sourceDescriptor.getValue("etcdhbase.m4.auxiliary-format"))
        .setValue("etcdhbase.m4.event-index-format",
            sourceDescriptor.getValue("etcdhbase.m4.event-index-format"));
    TableDescriptor descriptor = builder.build();
    binding.validate(descriptor);
    if (!binding.supportsAuxiliary(descriptor) || !binding.supportsLeaseBindings(descriptor)
        || !binding.supportsLeaseExpiryCheckpoints(descriptor)
        || !binding.supportsEventRevisionIndex(descriptor)) {
      throw new IllegalStateException("target system table does not declare the retained closure capabilities");
    }
    return descriptor;
  }

  private void putRawSystemRecord(SystemRecordType type, ByteKey identity, ByteKey value)
      throws Exception {
    Put put = new Put(sourceSystem.row(type, identity)).setDurability(Durability.SYNC_WAL)
        .addColumn(sourceSystem.family(), SYSTEM_VALUE, 1L, value.bytes());
    await(connection.getTable(sourceSystem.table()).put(put));
  }

  private void assertNoProgressOrTargetWrites(Fixture fixture, GenerationRebuildPlan plan)
      throws Exception {
    assertTrue(fixture.progressStore().load(plan, fixture.sourceCut()).isEmpty());
    assertTrue(fixture.progressStore().loadRoot(plan, fixture.sourceCut()).isEmpty());
    for (StorageTablePair pair : fixture.storagePairs()) {
      HBaseStorageTableImporter.requireRawEmpty(connection, pair.target(), limits(fixture.pageRows()));
    }
    HBaseSystemTableImporter.requireRawEmpty(connection, fixture.targetSystem(),
        limits(fixture.pageRows()));
  }

  private HBaseGenerationRebuildImporter importer(Fixture fixture,
      GenerationRebuildProgressStore progressStore) {
    return new HBaseGenerationRebuildImporter(connection, progressStore,
        limits(fixture.pageRows()));
  }

  private HBaseStorageTableImporter.Limits limits(int pageRows) {
    return new HBaseStorageTableImporter.Limits(pageRows, 2L << 20, 128, 1L << 20,
        1_000, 64L << 20, operationTimeout());
  }

  private static Duration operationTimeout() {
    return Duration.ofSeconds(OPERATION_TIMEOUT_SECONDS);
  }

  private static ByteKey physical(TableName table) {
    return ByteKey.copyOf(table.getName());
  }

  private static ByteKey excludedIdentity(SystemRecordType type) {
    return switch (type) {
      case CONTROL -> ByteKey.copyOf("m1".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      case LEASE_EXPIRY_CHECKPOINT -> LeaseExpiryCheckpoint.versionIdentity(2);
      case EVENT_INDEX_BACKFILL_CHECKPOINT ->
          io.etcdhbase.core.commit.EventIndexBackfillCheckpoint.versionIdentity(2);
      default -> ByteKey.copyOf(new byte[] {
          (byte) (type.id() & 0xff), (byte) ((type.id() >>> 8) & 0xff)});
    };
  }

  private static RestoreRoot.SystemRecordTypeProof systemProof(RestoreRoot root,
      SystemRecordType type) {
    return root.systemTableProof().recordTypeProofs().stream()
        .filter(proof -> proof.type() == type).findFirst().orElseThrow();
  }

  private boolean rawRowExists(TableName tableName, byte[] row, byte[] family) throws Exception {
    try (ResultScanner scanner = connection.getTable(tableName).getScanner(new Scan()
        .withStartRow(row, true).withStopRow(row, true).setRaw(true).readAllVersions()
        .setLimit(1).addFamily(family))) {
      Result result = scanner.next();
      return result != null && result.rawCells() != null && result.rawCells().length > 0;
    }
  }

  private List<Cell> rawCells(TableName tableName, byte[] row, byte[] family) throws Exception {
    try (ResultScanner scanner = connection.getTable(tableName).getScanner(new Scan()
        .withStartRow(row, true).withStopRow(row, true).setRaw(true).readAllVersions()
        .setLimit(1).addFamily(family))) {
      Result result = scanner.next();
      return result == null || result.rawCells() == null
          ? List.of() : List.of(result.rawCells());
    }
  }

  private List<ByteKey> visibleCellValues(TableName tableName, byte[] row, byte[] family)
      throws Exception {
    Result result = await(connection.getTable(tableName).get(new Get(row).addFamily(family)));
    if (result.isEmpty()) return List.of();
    return Arrays.stream(result.rawCells()).map(org.apache.hadoop.hbase.CellUtil::cloneValue)
        .map(ByteKey::copyOf).toList();
  }

  private static void apply(HBaseMaterializationStore materializer,
      PreparedCandidate candidate, RequestScope scope) throws Exception {
    await(materializer.preflight(candidate, scope));
    assertEquals(MaterializationStore.ApplyResult.APPLIED,
        await(materializer.applySelected(decision(candidate), candidate, scope)));
  }

  private static PreparedCandidate liveCandidate(ByteKey key, long baseSequence,
      long baseRevision, long revision, long createRevision, byte[] value) {
    StoredRecord record = StoredRecord.live(key,
        new StorageMetadata(createRevision, revision, 1, 0,
            StorageMetadata.State.LIVE, value.length), value);
    return new PreparedCandidate(TransactionId.create(), 1, baseSequence, baseRevision, record);
  }

  private static PreparedCandidate tombstoneCandidate(ByteKey key, long baseSequence,
      long baseRevision, long revision, long createRevision) {
    StoredRecord record = StoredRecord.metadataOnly(key,
        new StorageMetadata(createRevision, revision, 2, 0,
            StorageMetadata.State.TOMBSTONE, 0));
    return new PreparedCandidate(TransactionId.create(), 1, baseSequence, baseRevision, record);
  }

  private static CommitDecision decision(PreparedCandidate candidate) {
    byte[] root = ByteBuffer.allocate(17).put(candidate.transactionId().bytes()).put((byte) 3).array();
    return new CommitDecision(candidate.transactionId(), InvocationId.create(),
        candidate.baseSequence() + 1, candidate.baseRevision(),
        candidate.record().metadata().modificationRevision(), ByteKey.copyOf(root),
        candidate.contentDigest(), true);
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(OPERATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  private record Fixture(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      List<StorageTablePair> storagePairs, SystemTableBinding targetSystem,
      HashSaltStrategy targetSystemSalt, TableName progressTable,
      HBaseGenerationRebuildProgressStore progressStore, int pageRows) {}

  private static final class PersistLegacyRootThenInterruptStore
      implements GenerationRebuildProgressStore {
    private final GenerationRebuildProgressStore delegate;
    private final int version;

    private PersistLegacyRootThenInterruptStore(GenerationRebuildProgressStore delegate, int version) {
      this.delegate = delegate;
      this.version = version;
    }

    @Override
    public Optional<GenerationRebuildProgress> load(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut) throws IOException {
      return delegate.load(plan, sourceCut);
    }

    @Override
    public Optional<RestoreRoot> loadRoot(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut) throws IOException {
      return delegate.loadRoot(plan, sourceCut);
    }

    @Override
    public boolean createIfAbsent(GenerationRebuildProgress initial) throws IOException {
      return delegate.createIfAbsent(initial);
    }

    @Override
    public boolean compareAndSet(GenerationRebuildProgress expected,
        GenerationRebuildProgress replacement) throws IOException {
      return delegate.compareAndSet(expected, replacement);
    }

    @Override
    public boolean createRootIfAbsent(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
        RestoreRoot root) throws IOException {
      try {
        RestoreRoot legacy = HistoricalRestoreRootFixture.fromCurrent(root, plan, version);
        if (!delegate.createRootIfAbsent(plan, sourceCut, legacy)) {
          throw new IOException("failed to create the historical root");
        }
      } catch (IOException failure) {
        throw failure;
      } catch (Exception failure) {
        throw new IOException("cannot create historical root fixture", failure);
      }
      throw new IOException("simulated interruption after durable root");
    }
  }

  private static final class MismatchedRootStore implements GenerationRebuildProgressStore {
    private final GenerationRebuildProgressStore delegate;
    private RestoreRoot submittedRoot;

    private MismatchedRootStore(GenerationRebuildProgressStore delegate) {
      this.delegate = delegate;
    }

    @Override
    public Optional<GenerationRebuildProgress> load(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut) throws IOException {
      return delegate.load(plan, sourceCut);
    }

    @Override
    public Optional<RestoreRoot> loadRoot(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut) throws IOException {
      return delegate.loadRoot(plan, sourceCut);
    }

    @Override
    public boolean createIfAbsent(GenerationRebuildProgress initial) throws IOException {
      return delegate.createIfAbsent(initial);
    }

    @Override
    public boolean compareAndSet(GenerationRebuildProgress expected,
        GenerationRebuildProgress replacement) throws IOException {
      return delegate.compareAndSet(expected, replacement);
    }

    @Override
    public boolean createRootIfAbsent(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut, RestoreRoot root) throws IOException {
      submittedRoot = root;
      List<GenerationRebuildProgress.PageCheckpoint> checkpoints =
          new ArrayList<>(root.pageCheckpoints());
      GenerationRebuildProgress.PageCheckpoint checkpoint = checkpoints.getFirst();
      byte[] changedDigest = checkpoint.rollingDigest().bytes();
      changedDigest[0] ^= 1;
      checkpoints.set(0, new GenerationRebuildProgress.PageCheckpoint(checkpoint.streamId(),
          checkpoint.lastSourceRow(), checkpoint.pageCount(), checkpoint.sourceRows(),
          checkpoint.sourceCells(), checkpoint.sourceBytes(), ByteKey.copyOf(changedDigest),
          checkpoint.complete()));
      RestoreRoot mismatched = RestoreRoot.create(plan, sourceCut, root.tableProofs(),
          root.systemTableProof(), checkpoints);
      return delegate.createRootIfAbsent(plan, sourceCut, mismatched);
    }

    private RestoreRoot submittedRoot() {
      return submittedRoot;
    }
  }

  private static final class FailSecondSystemPageStore implements GenerationRebuildProgressStore {
    private final GenerationRebuildProgressStore delegate;
    private final String streamId;
    private ByteKey failedSourceRow;

    private FailSecondSystemPageStore(GenerationRebuildProgressStore delegate, String streamId) {
      this.delegate = delegate;
      this.streamId = streamId;
    }

    @Override
    public Optional<GenerationRebuildProgress> load(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut) throws IOException {
      return delegate.load(plan, sourceCut);
    }

    @Override
    public Optional<RestoreRoot> loadRoot(GenerationRebuildPlan plan,
        RestoreRoot.SourceCut sourceCut) throws IOException {
      return delegate.loadRoot(plan, sourceCut);
    }

    @Override
    public boolean createIfAbsent(GenerationRebuildProgress initial) throws IOException {
      return delegate.createIfAbsent(initial);
    }

    @Override
    public boolean compareAndSet(GenerationRebuildProgress expected,
        GenerationRebuildProgress replacement) throws IOException {
      Optional<GenerationRebuildProgress.PageCheckpoint> checkpoint =
          replacement.pageCheckpoint(streamId);
      if (failedSourceRow == null && checkpoint.filter(value -> value.pageCount() == 2).isPresent()) {
        failedSourceRow = checkpoint.orElseThrow().lastSourceRow().orElseThrow();
        return false;
      }
      return delegate.compareAndSet(expected, replacement);
    }

    @Override
    public boolean createRootIfAbsent(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
        RestoreRoot root) throws IOException {
      return delegate.createRootIfAbsent(plan, sourceCut, root);
    }

    private ByteKey failedSourceRow() {
      return failedSourceRow;
    }
  }
}
