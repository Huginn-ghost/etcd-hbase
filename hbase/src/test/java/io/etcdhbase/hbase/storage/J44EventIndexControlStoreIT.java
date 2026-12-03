package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.EventHistoryRegistryUpgrade;
import io.etcdhbase.core.commit.EventIndexBackfillCheckpoint;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

class J44EventIndexControlStoreIT {
  @Test
  void eventRegistryUpgradeResolvesLostAcknowledgementAfterStrongReadAndStoreReopen() throws Exception {
    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      var fixture = createEventIndexFixture(environment, "j55_lost_ack");
      var control = initializeEventIndexControlStore(environment, fixture, scope);
      var beforeRegistryUpgrade = M1TestEnvironment.await(control.read(scope)).orElseThrow();
      var records = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), fixture.binding(), scope));
      var pinConfiguration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
      var clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
      var lostAcknowledgement = new LostEventRegistryUpgradeAcknowledgement(control);

      var selected = M1TestEnvironment.await(new EventHistoryRegistryUpgrade(
          records, lostAcknowledgement, pinConfiguration, clock)
          .upgrade(new CommitOwnerService.OwnerToken(
              "owner", beforeRegistryUpgrade.state().ownerEpoch()), scope));

      assertTrue(lostAcknowledgement.injectedAfterAcceptedUpgrade());
      var stronglyRead = lostAcknowledgement.recoveryRead().orElseThrow();
      assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, stronglyRead.state().formatVersion());
      assertEquals(selected.owner().epoch(), stronglyRead.state().ownerEpoch());
      assertTrue(stronglyRead.state().eventRegistryNamespace().isPresent());

      var reopenedStore = M1TestEnvironment.await(HBaseCommitControlStore.open(
          environment.factory(), environment.identity(), fixture.binding(), scope));
      var reopened = M1TestEnvironment.await(reopenedStore.read(scope)).orElseThrow();
      assertArrayEquals(stronglyRead.comparisonToken(), reopened.comparisonToken());
      assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, reopened.state().formatVersion());
      var reopenedRegistry = M1TestEnvironment.await(EventHistoryPinManager.openSelected(
          records, reopenedStore, pinConfiguration, clock, scope));
      assertEquals(selected.registry().registryIdentity(), reopenedRegistry.registryIdentity());
      System.out.println(
          "j55-mini-cluster format-upgrade-unknown-ack=after-accepted-hbase-cas "
              + "recovery=strong-read-and-store-reopen exact-state=true status=passed");
    }
  }

  @Test
  void rejectsEventRegistryFormatDowngradeOnRealHBaseStore() throws Exception {
    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      var fixture = createEventIndexFixture(environment, "j55_downgrade");
      var control = initializeEventIndexControlStore(environment, fixture, scope);
      var beforeRegistryUpgrade = M1TestEnvironment.await(control.read(scope)).orElseThrow();
      var records = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), fixture.binding(), scope));
      var pinConfiguration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
      var clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
      var selected = M1TestEnvironment.await(new EventHistoryRegistryUpgrade(
          records, control, pinConfiguration, clock)
          .upgrade(new CommitOwnerService.OwnerToken(
              "owner", beforeRegistryUpgrade.state().ownerEpoch()), scope));
      var current = M1TestEnvironment.await(control.read(scope)).orElseThrow();
      var currentState = current.state();
      assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, currentState.formatVersion());
      assertTrue(currentState.eventRegistryNamespace().isPresent());
      assertTrue(currentState.physicalCompactionSummary().isEmpty());

      var downgraded = CommitState.restore(
          CommitState.EVENT_INDEX_FORMAT_VERSION,
          currentState.profileFingerprint(),
          currentState.ownerInstance(),
          currentState.ownerEpoch(),
          currentState.ownerLeaseDeadlineEpochMillis(),
          Math.addExact(currentState.stateVersion(), 1),
          currentState.publishedSequence(),
          currentState.publishedRevision(),
          currentState.finalizedSequence(),
          currentState.finalizedRevision(),
          currentState.publication(),
          currentState.compactRevision(),
          Optional.empty(),
          Optional.empty(),
          0,
          currentState.supportsAuthorizationBarrier(),
          currentState.authorizationBarrierGeneration(),
          currentState.compactOperationId());
      assertEquals(CommitState.EVENT_INDEX_FORMAT_VERSION, downgraded.formatVersion());
      assertEquals(Math.addExact(currentState.stateVersion(), 1), downgraded.stateVersion());

      var failure = assertThrows(ExecutionException.class,
          () -> M1TestEnvironment.await(control.compareAndSet(current, downgraded, scope)));
      assertEquals(IllegalArgumentException.class, failure.getCause().getClass());
      assertEquals("invalid control format upgrade", failure.getCause().getMessage());
      var afterAttempt = M1TestEnvironment.await(control.read(scope)).orElseThrow();
      assertArrayEquals(current.comparisonToken(), afterAttempt.comparisonToken());
      assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, afterAttempt.state().formatVersion());
      var reopenedRegistry = M1TestEnvironment.await(EventHistoryPinManager.openSelected(
          records, control, pinConfiguration, clock, scope));
      assertEquals(selected.registry().registryIdentity(), reopenedRegistry.registryIdentity());
      System.out.println(
          "j55-mini-cluster format-downgrade-cas=6-to-5 rejected=true "
              + "persisted-state-unchanged=true status=passed");
    }
  }

  @Test
  void requiresDescriptorAndReopenedStoreForFencedControlUpgrade() throws Exception {
    byte[] family = {'s'};
    var salt = new HashSaltStrategy();
    var table = TableName.valueOf("j44_" + UUID.randomUUID().toString().replace("-", ""));
    var binding = new SystemTableBinding(table, family, "j44-control", "j44-salt", salt);
    var descriptor = TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(family)
            .setTimeToLive(HConstants.FOREVER).setMaxVersions(1).build())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.table-group-id", "j44-control")
        .setValue("etcdhbase.m0.salt-profile-id", "j44-salt")
        .setValue("etcdhbase.m0.salt-strategy-id", salt.profile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version", Integer.toString(salt.profile().encodingVersion()))
        .setValue("etcdhbase.m0.salt-bucket-count", Integer.toString(salt.profile().bucketCount()))
        .setValue("etcdhbase.m0.salt-width-bytes", Integer.toString(salt.profile().saltWidthBytes()))
        .setValue("etcdhbase.m0.record-categories",
            "CONTROL,INVOCATION,CANDIDATE,MANIFEST,DECISION,SNAPSHOT_PIN,RESULT")
        .build();
    descriptor = binding.withLeaseExpiryCheckpointCapability(
        binding.withLeaseBindingCapability(binding.withAuxiliaryCapability(descriptor)));

    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      environment.create(table, descriptor, salt.splitKeys().toArray(byte[][]::new));
      var oldStore = M1TestEnvironment.await(HBaseCommitControlStore.open(
          environment.factory(), environment.identity(), binding, scope));
      assertFalse(oldStore.supportsEventRevisionIndex());
      assertTrue(M1TestEnvironment.await(oldStore.initializeIfAbsent(
          CommitState.initial(binding.profileFingerprint(), 1), scope)));
      var initial = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
      var sizedInitial = M1TestEnvironment.await(oldStore.readWithSize(scope));
      var measuredInitial = sizedInitial.value().orElseThrow();
      assertArrayEquals(initial.comparisonToken(), measuredInitial.comparisonToken());
      assertEquals((long) binding.controlRow().length + initial.comparisonToken().length,
          sizedInitial.encodedBytes());
      var claimed = initial.state().claimOwner("owner", 10, 100);
      assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(initial, claimed, scope)));
      var snapshot = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
      var auxiliary = snapshot.state().upgradeAuxiliaryFormat("owner", snapshot.state().ownerEpoch(), 11);
      assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(snapshot, auxiliary, scope)));
      snapshot = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
      var bindings = snapshot.state().upgradeLeaseBindingFormat("owner", snapshot.state().ownerEpoch(), 12);
      assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(snapshot, bindings, scope)));
      snapshot = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
      var expiry = snapshot.state().upgradeLeaseExpiryFormat("owner", snapshot.state().ownerEpoch(), 13);
      assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(snapshot, expiry, scope)));

      var beforeUpgrade = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
      var eventIndex = beforeUpgrade.state().upgradeEventIndexFormat("owner",
          beforeUpgrade.state().ownerEpoch(), 14);
      assertThrows(ExecutionException.class,
          () -> M1TestEnvironment.await(oldStore.compareAndSet(beforeUpgrade, eventIndex, scope)));
      environment.connection().getAdmin().modifyTable(binding.withEventRevisionIndexCapability(descriptor)).join();
      assertThrows(ExecutionException.class,
          () -> M1TestEnvironment.await(oldStore.compareAndSet(beforeUpgrade, eventIndex, scope)));
      var newStore = M1TestEnvironment.await(HBaseCommitControlStore.open(
          environment.factory(), environment.identity(), binding, scope));
      assertTrue(newStore.supportsEventRevisionIndex());
      assertTrue(M1TestEnvironment.await(newStore.compareAndSet(beforeUpgrade, eventIndex, scope)));
      assertThrows(ExecutionException.class, () -> M1TestEnvironment.await(oldStore.read(scope)));
      assertTrue(M1TestEnvironment.await(newStore.read(scope)).orElseThrow()
          .state().supportsEventRevisionIndex());
      assertFalse(M1TestEnvironment.await(oldStore.compareAndSet(beforeUpgrade,
          beforeUpgrade.state().heartbeat("owner", beforeUpgrade.state().ownerEpoch(), 200), scope)));

      var beforeInvalidCandidate = M1TestEnvironment.await(newStore.read(scope)).orElseThrow();
      var beforeInvalidState = beforeInvalidCandidate.state();
      assertEquals(CommitState.EVENT_INDEX_FORMAT_VERSION, beforeInvalidState.formatVersion());
      byte[] pendingNamespaceBytes = new byte[16];
      pendingNamespaceBytes[0] = 0x51;
      var pendingNamespace = ByteKey.copyOf(pendingNamespaceBytes);
      var reservedCandidate = beforeInvalidState.reserveEventRegistry(
          "owner", beforeInvalidState.ownerEpoch(), 20, pendingNamespace);
      assertTrue(M1TestEnvironment.await(newStore.compareAndSet(
          beforeInvalidCandidate, reservedCandidate, scope)));
      var reservedSnapshot = M1TestEnvironment.await(newStore.read(scope)).orElseThrow();
      assertEquals(Optional.of(pendingNamespace), reservedSnapshot.state().pendingEventRegistryNamespace());
      byte[] invalidNamespaceBytes = new byte[16];
      invalidNamespaceBytes[0] = 0x52;
      var invalidRegistryNamespace = ByteKey.copyOf(invalidNamespaceBytes);
      var unreservedCandidate = CommitState.restore(
          CommitState.EVENT_REGISTRY_FORMAT_VERSION,
          reservedSnapshot.state().profileFingerprint(),
          reservedSnapshot.state().ownerInstance(),
          Math.addExact(reservedSnapshot.state().ownerEpoch(), 1),
          reservedSnapshot.state().ownerLeaseDeadlineEpochMillis(),
          Math.addExact(reservedSnapshot.state().stateVersion(), 1),
          reservedSnapshot.state().publishedSequence(),
          reservedSnapshot.state().publishedRevision(),
          reservedSnapshot.state().finalizedSequence(),
          reservedSnapshot.state().finalizedRevision(),
          reservedSnapshot.state().publication(),
          reservedSnapshot.state().compactRevision(),
          Optional.of(invalidRegistryNamespace),
          Optional.empty(),
          reservedSnapshot.state().eventRegistryAttempts(),
          reservedSnapshot.state().supportsAuthorizationBarrier(),
          reservedSnapshot.state().authorizationBarrierGeneration());
      var invalidCandidateFailure = assertThrows(ExecutionException.class,
          () -> M1TestEnvironment.await(newStore.compareAndSet(
              reservedSnapshot, unreservedCandidate, scope)));
      assertEquals(IllegalArgumentException.class, invalidCandidateFailure.getCause().getClass());
      assertEquals("invalid control format upgrade", invalidCandidateFailure.getCause().getMessage());
      var afterInvalidCandidate = M1TestEnvironment.await(newStore.read(scope)).orElseThrow();
      assertArrayEquals(reservedSnapshot.comparisonToken(), afterInvalidCandidate.comparisonToken());
      assertEquals(CommitState.EVENT_INDEX_FORMAT_VERSION, afterInvalidCandidate.state().formatVersion());
      assertTrue(afterInvalidCandidate.state().eventRegistryNamespace().isEmpty());
      assertEquals(Optional.of(pendingNamespace), afterInvalidCandidate.state().pendingEventRegistryNamespace());

      var records = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), binding, scope));
      var pinConfiguration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
      var clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
      var selected = M1TestEnvironment.await(new EventHistoryRegistryUpgrade(
          records, newStore, pinConfiguration, clock)
          .upgrade(new CommitOwnerService.OwnerToken(
              "owner", afterInvalidCandidate.state().ownerEpoch()), scope));
      var selectedState = M1TestEnvironment.await(newStore.read(scope)).orElseThrow().state();
      assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, selectedState.formatVersion());
      assertEquals(selected.owner().epoch(), selectedState.ownerEpoch());
      var reopened = M1TestEnvironment.await(EventHistoryPinManager.openSelected(
          records, newStore, pinConfiguration, clock, scope));
      assertEquals(selected.registry().registryIdentity(), reopened.registryIdentity());

      var first = new EventIndexBackfillCheckpoint(1, 8, 2, 7, 2, 10, 10, 11, 4, ByteKey.copyOf(new byte[16]));
      var second = new EventIndexBackfillCheckpoint(1, 9, 2, 7, 3, 10, 10, 11, 4, ByteKey.copyOf(new byte[16]));
      var type = SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT;
      records.createIfAbsent(type, EventIndexBackfillCheckpoint.versionIdentity(8), first.encode(), scope).join();
      records.createIfAbsent(type, EventIndexBackfillCheckpoint.versionIdentity(9), second.encode(), scope).join();
      var prefix = EventIndexBackfillCheckpoint.routePrefix();
      assertTrue(records.latestAtOrBefore(type, prefix, 7, scope).join().isEmpty());
      assertEquals(first, EventIndexBackfillCheckpoint.decode(
          records.latestAtOrBefore(type, prefix, 8, scope).join().orElseThrow().value()));
      assertEquals(second, EventIndexBackfillCheckpoint.decode(
          records.latestAtOrBefore(type, prefix, 12, scope).join().orElseThrow().value()));
    }
  }

  private static EventIndexFixture createEventIndexFixture(
      M1TestEnvironment environment, String tableGroupId) throws Exception {
    byte[] family = {'s'};
    var salt = new HashSaltStrategy();
    var table = TableName.valueOf(tableGroupId + "_" + UUID.randomUUID().toString().replace("-", ""));
    var binding = new SystemTableBinding(
        table, family, tableGroupId, tableGroupId + "-salt", salt);
    var descriptor = TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(family)
            .setTimeToLive(HConstants.FOREVER).setMaxVersions(1).build())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.table-group-id", tableGroupId)
        .setValue("etcdhbase.m0.salt-profile-id", tableGroupId + "-salt")
        .setValue("etcdhbase.m0.salt-strategy-id", salt.profile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version", Integer.toString(salt.profile().encodingVersion()))
        .setValue("etcdhbase.m0.salt-bucket-count", Integer.toString(salt.profile().bucketCount()))
        .setValue("etcdhbase.m0.salt-width-bytes", Integer.toString(salt.profile().saltWidthBytes()))
        .setValue("etcdhbase.m0.record-categories",
            "CONTROL,INVOCATION,CANDIDATE,MANIFEST,DECISION,SNAPSHOT_PIN,RESULT")
        .build();
    descriptor = binding.withLeaseExpiryCheckpointCapability(
        binding.withLeaseBindingCapability(binding.withAuxiliaryCapability(descriptor)));
    environment.create(table, descriptor, salt.splitKeys().toArray(byte[][]::new));
    return new EventIndexFixture(binding, descriptor);
  }

  private static HBaseCommitControlStore initializeEventIndexControlStore(
      M1TestEnvironment environment, EventIndexFixture fixture, RequestScope scope) throws Exception {
    var binding = fixture.binding();
    var oldStore = M1TestEnvironment.await(HBaseCommitControlStore.open(
        environment.factory(), environment.identity(), binding, scope));
    assertFalse(oldStore.supportsEventRevisionIndex());
    assertTrue(M1TestEnvironment.await(oldStore.initializeIfAbsent(
        CommitState.initial(binding.profileFingerprint(), 1), scope)));
    var initial = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
    var claimed = initial.state().claimOwner("owner", 10, 100);
    assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(initial, claimed, scope)));
    var snapshot = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
    var auxiliary = snapshot.state().upgradeAuxiliaryFormat("owner", snapshot.state().ownerEpoch(), 11);
    assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(snapshot, auxiliary, scope)));
    snapshot = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
    var bindings = snapshot.state().upgradeLeaseBindingFormat("owner", snapshot.state().ownerEpoch(), 12);
    assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(snapshot, bindings, scope)));
    snapshot = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
    var expiry = snapshot.state().upgradeLeaseExpiryFormat("owner", snapshot.state().ownerEpoch(), 13);
    assertTrue(M1TestEnvironment.await(oldStore.compareAndSet(snapshot, expiry, scope)));

    var beforeEventIndexUpgrade = M1TestEnvironment.await(oldStore.read(scope)).orElseThrow();
    var eventIndex = beforeEventIndexUpgrade.state().upgradeEventIndexFormat(
        "owner", beforeEventIndexUpgrade.state().ownerEpoch(), 14);
    assertThrows(ExecutionException.class,
        () -> M1TestEnvironment.await(oldStore.compareAndSet(beforeEventIndexUpgrade, eventIndex, scope)));
    var eventIndexDescriptor = binding.withEventRevisionIndexCapability(fixture.descriptor());
    environment.connection().getAdmin().modifyTable(eventIndexDescriptor).join();
    assertThrows(ExecutionException.class,
        () -> M1TestEnvironment.await(oldStore.compareAndSet(beforeEventIndexUpgrade, eventIndex, scope)));

    var upgradedStore = M1TestEnvironment.await(HBaseCommitControlStore.open(
        environment.factory(), environment.identity(), binding, scope));
    assertTrue(upgradedStore.supportsEventRevisionIndex());
    assertTrue(M1TestEnvironment.await(upgradedStore.compareAndSet(
        beforeEventIndexUpgrade, eventIndex, scope)));
    return upgradedStore;
  }

  private record EventIndexFixture(SystemTableBinding binding, TableDescriptor descriptor) {}

  private static final class LostEventRegistryUpgradeAcknowledgement implements CommitControlStore {
    private final CommitControlStore delegate;
    private final AtomicBoolean injectedAfterAcceptedUpgrade = new AtomicBoolean();
    private final AtomicReference<ControlSnapshot> recoveryRead = new AtomicReference<>();

    LostEventRegistryUpgradeAcknowledgement(CommitControlStore delegate) {
      this.delegate = delegate;
    }

    @Override
    public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      return delegate.read(scope).thenApply(found -> {
        if (injectedAfterAcceptedUpgrade.get()) found.ifPresent(recoveryRead::set);
        return found;
      });
    }

    @Override
    public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState, RequestScope scope) {
      return delegate.initializeIfAbsent(initialState, scope);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(
        ControlSnapshot observed, CommitState replacement, RequestScope scope) {
      CompletableFuture<Boolean> applied = delegate.compareAndSet(observed, replacement, scope);
      if (replacement.formatVersion() != CommitState.EVENT_REGISTRY_FORMAT_VERSION) return applied;
      return applied.thenCompose(accepted -> {
        if (!Boolean.TRUE.equals(accepted)
            || !injectedAfterAcceptedUpgrade.compareAndSet(false, true)) {
          return CompletableFuture.completedFuture(accepted);
        }
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      });
    }

    boolean injectedAfterAcceptedUpgrade() {
      return injectedAfterAcceptedUpgrade.get();
    }

    Optional<ControlSnapshot> recoveryRead() {
      return Optional.ofNullable(recoveryRead.get());
    }
  }
}
