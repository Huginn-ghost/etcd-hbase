package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SnapshotPinManagerTest {
  private static final ByteKey PROFILE = digest(3);
  private static final ByteKey AUTHORIZATION = digest(9);

  @Test
  void restoreAcceptsOnlyASealedPristinePinRegistry() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 3, Duration.ofMinutes(1));
    try (RequestScope scope = scope()) {
      assertThrows(CompletionException.class,
          () -> SnapshotPinManager.readSealedConfiguration(records, scope).join());
      var registry = SnapshotPinManager.initializeFresh(records, configuration, scope).join();
      assertEquals(configuration, SnapshotPinManager.readSealedConfiguration(records, scope).join());
      for (var row : records.rows.entrySet()) {
        assertTrue(registry.validatesPristineRestoreRecord(
            row.getKey().identity(), row.getValue(), scope).join());
      }
      var pin = registry.register(stableView(5), scope).join();
      assertTrue(records.rows.entrySet().stream().anyMatch(row ->
          !registry.validatesPristineRestoreRecord(row.getKey().identity(), row.getValue(), scope).join()),
          "a live pin must not be accepted as an unopened restored target");
      pin.close();
      pin.releaseCompletion().toCompletableFuture().join();
    }
  }

  @Test
  void resultOnlyTransactionPinUsesExplicitShardFormatAndRejectsLegacyLabelling() {
    var transaction = TransactionId.create();
    var slot = SnapshotPinShard.Slot.active(1, ByteKey.copyOf(InvocationId.create().bytes()),
        Long.MAX_VALUE, Long.MAX_VALUE, PROFILE, 1000,
        Optional.of(transaction), Optional.empty(), Optional.empty());
    var shard = new SnapshotPinShard(0, 1, 0, 0, List.of(slot));
    byte[] encoded = SnapshotPinRecordCodec.encodeShard(shard).bytes();
    assertEquals(3, ByteBuffer.wrap(encoded).getInt(4));
    var decoded = SnapshotPinRecordCodec.decodeShard(ByteKey.copyOf(encoded));
    assertEquals(Optional.of(transaction), decoded.slots().getFirst().transactionId());
    assertTrue(decoded.slots().getFirst().rootIdentity().isEmpty());
    for (int legacy : new int[] {1, 2}) {
      ByteBuffer.wrap(encoded).putInt(4, legacy);
      int bodyLength = encoded.length - 32;
      byte[] checksum = ManifestDigest.sha256(Arrays.copyOf(encoded, bodyLength)).bytes();
      System.arraycopy(checksum, 0, encoded, bodyLength, checksum.length);
      assertThrows(IllegalArgumentException.class, () ->
          SnapshotPinRecordCodec.decodeShard(ByteKey.copyOf(encoded)));
    }
  }

  @Test
  void onlyEventPinsExposeEventPromotionCapability() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 3, Duration.ofMinutes(1));
    try (RequestScope scope = scope()) {
      var snapshots = SnapshotPinManager.initializeFresh(records, configuration, scope).join();
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      ReadViewPinRegistry.Pin ordinary = snapshots.register(stableView(5), scope).join();
      ReadViewPinRegistry.Pin auxiliary = snapshots.registerAuxiliary(stableView(5), scope).join();
      var requirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.empty(), Optional.empty());
      ReadViewPinRegistry.Pin event = events.register(requirement, scope).join();
      assertFalse(ordinary instanceof EventHistoryPinManager.Pin);
      assertFalse(auxiliary instanceof EventHistoryPinManager.Pin);
      assertInstanceOf(EventHistoryPinManager.Pin.class, event);
      ordinary.close();
      auxiliary.close();
      event.close();
      ordinary.releaseCompletion().toCompletableFuture().join();
      auxiliary.releaseCompletion().toCompletableFuture().join();
      event.releaseCompletion().toCompletableFuture().join();
    }
  }

  @Test
  void backupPinVerifierRecognizesOnlyRowsOwnedByTheOpenedRegistries() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 3, Duration.ofMinutes(1));
    try (RequestScope scope = scope()) {
      var snapshots = SnapshotPinManager.initializeFresh(records, configuration, scope).join();
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      for (var row : records.rows.entrySet()) {
        if (row.getKey().type() != SystemRecordType.SNAPSHOT_PIN) continue;
        boolean validSnapshot = snapshots.validatesBackupRecord(row.getKey().identity(), row.getValue());
        boolean validWatch = events.validatesBackupRecord(row.getKey().identity(), row.getValue());
        assertTrue(validSnapshot || validWatch, "every durable pin row belongs to an opened registry");
        assertFalse(validSnapshot && validWatch, "pin row identity cannot belong to both registries");
      }
      var unknown = ByteKey.copyOf(new byte[] {0x55, 0x6e, 0x6b, 0x6e, 0x6f, 0x77, 0x6e});
      assertFalse(snapshots.validatesBackupRecord(unknown, ByteKey.copyOf(new byte[] {1})));
      assertFalse(events.validatesBackupRecord(unknown, ByteKey.copyOf(new byte[] {1})));
    }
  }

  @Test
  void eventHistoryUsesAnIndependentDurableBoundaryAndRetainsItsExactRoot() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
    try (RequestScope scope = scope()) {
      var snapshots = SnapshotPinManager.initializeFresh(records, configuration, scope).join();
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      var root = new EventReference(ByteKey.copyOf(new byte[] {7}), digest(4), 0, 0, 1, 8, 1, 0);
      var transaction = TransactionId.create();
      var requirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.of(transaction), Optional.of(root));
      var pin = events.register(requirement, scope).join();
      var boundary = events.advanceRegistrationFloors(8, 6, scope).join();
      assertEquals(5, boundary.safeRevision());
      assertEquals(3, boundary.safeSequence());
      assertEquals(root.identity(), boundary.protections().getFirst().rootIdentity().orElseThrow());
      assertEquals(root.digest(), boundary.protections().getFirst().rootDigest().orElseThrow());
      assertEquals(transaction, boundary.protections().getFirst().transactionId().orElseThrow());
      assertTrue(snapshots.readBoundary(scope).join().protections().isEmpty());
      var reopened = EventHistoryPinManager.open(records, configuration, Clock.systemUTC(), scope).join();
      assertEquals(boundary, reopened.readBoundary(scope).join());
      assertInstanceOf(IllegalStateException.class, failure(() -> reopened.register(requirement, scope).join()));
      pin.renew(scope).join();
      pin.complete(scope).join();
      assertEquals(8, reopened.readBoundary(scope).join().safeRevision());
      assertEquals(6, reopened.readBoundary(scope).join().safeSequence());
    }
  }

  @Test
  void eventHistoryRootPromotionSurvivesAnUnknownCasReplyAndIsIdempotent() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
    var root = new EventReference(ByteKey.copyOf(new byte[] {7}), digest(4), 0, 0, 1, 8, 1, 0);
    var transaction = TransactionId.create();
    try (RequestScope scope = scope()) {
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      var previous = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.empty(), Optional.empty());
      var promotedRequirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.of(transaction), Optional.of(root));
      var pin = events.register(previous, scope).join();
      var before = events.readBoundary(scope).join().protections().getFirst();
      assertTrue(before.rootIdentity().isEmpty());
      var wrongAuthorization = new EventHistoryPinManager.Requirement(5, 3, digest(10),
          Optional.of(transaction), Optional.of(root));
      assertInstanceOf(IllegalArgumentException.class,
          failure(() -> pin.promoteRoot(previous, wrongAuthorization, scope).join()));
      assertTrue(events.readBoundary(scope).join().protections().getFirst().rootIdentity().isEmpty());
      records.loseNextCasReplyAfterWrite();

      pin.promoteRoot(previous, promotedRequirement, scope).join();

      var promoted = events.readBoundary(scope).join();
      var protection = promoted.protections().getFirst();
      assertEquals(before.requiredRevision(), protection.requiredRevision());
      assertEquals(before.requiredSequence(), protection.requiredSequence());
      assertEquals(Optional.of(transaction), protection.transactionId());
      assertEquals(Optional.of(root.identity()), protection.rootIdentity());
      assertEquals(Optional.of(root.digest()), protection.rootDigest());
      assertEquals(promotedRequirement.digest(), records.rootPin(root).viewDigest());
      var reopened = EventHistoryPinManager.open(records, configuration, Clock.systemUTC(), scope).join();
      assertEquals(promoted, reopened.readBoundary(scope).join(),
          "the promoted event root must be in the durable pin shard");

      pin.promoteRoot(previous, promotedRequirement, scope).join();
      pin.renew(scope).join();
      assertEquals(promotedRequirement.digest(), records.rootPin(root).viewDigest(),
          "renewal must preserve the promoted root digest");
      var differentRoot = new EventReference(ByteKey.copyOf(new byte[] {8}), digest(5), 0, 0, 1, 8, 1, 0);
      var differentRequirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.of(transaction), Optional.of(differentRoot));
      assertInstanceOf(IllegalStateException.class, failure(
          () -> pin.promoteRoot(previous, differentRequirement, scope).join()));
      pin.close();
      pin.releaseCompletion().toCompletableFuture().join();
      assertTrue(reopened.readBoundary(scope).join().protections().isEmpty());
    }
  }

  @Test
  void eventHistoryRootPromotionRetriesWhenRenewWinsTheShardCas() throws Exception {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
    var root = new EventReference(ByteKey.copyOf(new byte[] {7}), digest(4), 0, 0, 1, 8, 1, 0);
    var transaction = TransactionId.create();
    try (RequestScope scope = scope()) {
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      var previous = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.empty(), Optional.empty());
      var promotedRequirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.of(transaction), Optional.of(root));
      var pin = events.register(previous, scope).join();
      records.pauseNextCompareAndSet();
      CompletableFuture<Void> entered = records.casEntered();
      CompletableFuture<Void> promotion = pin.promoteRoot(previous, promotedRequirement, scope);
      entered.get(5, TimeUnit.SECONDS);

      pin.renew(scope).join();
      records.releaseCompareAndSet();
      promotion.get(5, TimeUnit.SECONDS);

      var protection = events.readBoundary(scope).join().protections().getFirst();
      assertEquals(5, protection.requiredRevision());
      assertEquals(3, protection.requiredSequence());
      assertEquals(Optional.of(transaction), protection.transactionId());
      assertEquals(Optional.of(root.identity()), protection.rootIdentity());
      pin.close();
      pin.releaseCompletion().toCompletableFuture().join();
    }
  }

  @Test
  void closingAnEventHistoryPinDuringRootPromotionDoesNotResurrectItsProtection() throws Exception {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
    var root = new EventReference(ByteKey.copyOf(new byte[] {7}), digest(4), 0, 0, 1, 8, 1, 0);
    var transaction = TransactionId.create();
    try (RequestScope scope = scope()) {
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      var previous = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.empty(), Optional.empty());
      var promotedRequirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.of(transaction), Optional.of(root));
      var pin = events.register(previous, scope).join();
      records.pauseNextCompareAndSet();
      CompletableFuture<Void> entered = records.casEntered();
      CompletableFuture<Void> promotion = pin.promoteRoot(previous, promotedRequirement, scope);
      entered.get(5, TimeUnit.SECONDS);

      pin.close();
      pin.releaseCompletion().toCompletableFuture().get(5, TimeUnit.SECONDS);
      records.releaseCompareAndSet();

      Throwable failure = failure(promotion::join);
      assertEquals(BackendFailure.Category.CANCELLED,
          assertInstanceOf(BackendFailure.class, failure).category());
      assertTrue(events.readBoundary(scope).join().protections().isEmpty());
    }
  }

  @Test
  void eventPinRegistrationLosingTheGcFloorRaceFailsClosed() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofMinutes(1));
    try (RequestScope scope = scope()) {
      var events = EventHistoryPinManager.initializeFresh(records, configuration, Clock.systemUTC(), scope).join();
      var requirement = new EventHistoryPinManager.Requirement(5, 3, AUTHORIZATION,
          Optional.empty(), Optional.empty());
      records.pauseNextCompareAndSet();
      var entered = records.casEntered();
      var registering = events.register(requirement, scope);
      entered.join();
      events.advanceRegistrationFloors(8, 6, scope).join();
      records.releaseCompareAndSet();
      assertInstanceOf(IllegalStateException.class, failure(registering::join));
      assertTrue(events.readBoundary(scope).join().protections().isEmpty());
    }
  }

  @Test
  void durableFloorsProtectExistingViewsAndRejectNewOlderViews() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(3, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());
    ReadView oldView = stableView(5);

    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.register(oldView, scope).join();
      SnapshotGcBoundary advanced = manager.advanceRegistrationFloors(8, 4, scope).join();
      assertEquals(5, advanced.safeRevision());
      assertEquals(4, advanced.safeSequence());
      assertEquals(1, advanced.protections().size());
      assertEquals(5, advanced.protections().getFirst().requiredRevision());

      SnapshotPinManager reopened = SnapshotPinManager.open(records,
          new SnapshotPinConfiguration(3, 2, Duration.ofSeconds(2)), scope).join();
      SnapshotGcBoundary afterReopen = reopened.readBoundary(scope).join();
      assertEquals(5, afterReopen.safeRevision());
      assertEquals(4, afterReopen.safeSequence());
      assertEquals(advanced.protections(), afterReopen.protections(),
          "reopening must preserve active pins and durable floors");

      Throwable rejected = failure(() -> manager.register(stableView(7), scope).join());
      assertInstanceOf(IllegalStateException.class, rejected);

      pin.complete(scope).join();
      SnapshotGcBoundary afterCompletion = reopened.readBoundary(scope).join();
      assertEquals(8, afterCompletion.safeRevision());
      assertEquals(4, afterCompletion.safeSequence());
      assertTrue(afterCompletion.protections().isEmpty());
    }
  }

  @Test
  void backfillUsesAnEligibleShardButCannotRegisterBelowAllAdmissionFloors() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 1, Duration.ofSeconds(20));
    var manager = open(records, configuration, Clock.systemUTC());
    try (RequestScope scope = scope()) {
      manager.advanceRegistrationFloors(3, 4, scope).join();
      ByteKey identity = activeShardIdentity(records, 0);
      ByteKey encoded = records.value(SystemRecordType.SNAPSHOT_PIN, identity);
      var shard = SnapshotPinRecordCodec.decodeShard(encoded);
      var advanced = shard.update(6, 7, shard.slots());
      assertTrue(records.compareAndSet(SystemRecordType.SNAPSHOT_PIN, identity,
          Optional.of(encoded), SnapshotPinRecordCodec.encodeShard(advanced), scope).join());

      var pin = manager.registerBackfill(3, 4, AUTHORIZATION, scope).join();
      var full = assertInstanceOf(BackendFailure.class,
          failure(() -> manager.registerBackfill(3, 4, AUTHORIZATION, scope).join()));
      assertEquals(BackendFailure.Category.RESOURCE_LIMIT, full.category());
      var protectedBoundary = manager.advanceRegistrationFloors(6, 7, scope).join();
      assertEquals(1, protectedBoundary.protections().getFirst().shard());
      assertEquals(3, protectedBoundary.safeRevision());
      assertEquals(4, protectedBoundary.safeSequence());
      assertInstanceOf(IllegalStateException.class,
          failure(() -> manager.registerBackfill(3, 4, AUTHORIZATION, scope).join()));
      pin.close();
      pin.releaseCompletion().toCompletableFuture().join();
      var releasedBoundary = manager.readBoundary(scope).join();
      assertEquals(6, releasedBoundary.safeRevision());
      assertEquals(7, releasedBoundary.safeSequence());
      assertTrue(releasedBoundary.protections().isEmpty());
    }
  }

  @Test
  void selectedMetadataDecisionUsesItsOwnSequenceBoundaryAndReference() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());
    ReadView selected = selectedMetadataView(5);

    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.register(selected, scope).join();
      SnapshotGcBoundary boundary = manager.advanceRegistrationFloors(8, 3, scope).join();
      assertEquals(5, boundary.safeRevision());
      assertEquals(1, boundary.safeSequence());
      assertEquals(1, boundary.protections().size());
      SnapshotGcBoundary.Protection protection = boundary.protections().getFirst();
      assertEquals(1, protection.requiredSequence());
      assertTrue(protection.transactionId().isPresent());
      assertTrue(protection.rootIdentity().isPresent());
      assertTrue(protection.rootDigest().isPresent());

      Throwable rejected = failure(() -> manager.register(selectedMetadataView(5), scope).join());
      assertInstanceOf(IllegalStateException.class, rejected);
      pin.close();
      pin.releaseCompletion().toCompletableFuture().join();
    }
  }

  @Test
  void auxiliaryPinRetainsStableSequenceWithoutASelectedRootAcrossReopen() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());
    var stable = new ReadView(PROFILE, AUTHORIZATION, 3, 3, 5, 5, 0,
        Optional.empty(), Optional.empty(), 0);
    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.registerAuxiliary(stable, scope).join();
      SnapshotGcBoundary boundary = manager.advanceRegistrationFloors(8, 5, scope).join();
      assertEquals(3, boundary.safeSequence());
      assertEquals(3, boundary.protections().getFirst().requiredSequence());
      assertTrue(boundary.protections().getFirst().transactionId().isEmpty());
      var reopened = SnapshotPinManager.open(records, configuration, scope).join();
      assertEquals(boundary, reopened.readBoundary(scope).join());
      assertInstanceOf(IllegalStateException.class,
          failure(() -> reopened.registerAuxiliary(stable, scope).join()));
      pin.complete(scope).join();
      assertEquals(5, reopened.readBoundary(scope).join().safeSequence());
    }
  }

  @Test
  void auxiliaryPinProtectsStableBaseAndSelectedRootTogether() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());
    TransactionId transaction = TransactionId.create();
    ManifestRoot root = ManifestRoot.create(transaction, 1, 3, 5, 0, 0, Optional.empty());
    var decision = new CommitDecision(transaction, InvocationId.create(), 4, 5, 5,
        root.systemIdentity(), root.digest(), false);
    var selected = new ReadView(PROFILE, AUTHORIZATION, 4, 3, 5, 5, 0,
        Optional.of(decision), Optional.of(root), 0);
    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.registerAuxiliary(selected, scope).join();
      var boundary = manager.advanceRegistrationFloors(8, 6, scope).join();
      assertEquals(3, boundary.safeSequence());
      assertEquals(transaction, boundary.protections().getFirst().transactionId().orElseThrow());
      assertEquals(root.systemIdentity(), boundary.protections().getFirst().rootIdentity().orElseThrow());
      pin.complete(scope).join();
    }
  }

  @Test
  void shardCodecKeepsLegacyFormatUnlessSequenceHasNoSelectedRoot() {
    var empty = new SnapshotPinShard(0, 1, 0, 0, java.util.List.of(SnapshotPinShard.Slot.empty()));
    var legacy = SnapshotPinRecordCodec.encodeShard(empty);
    assertEquals(1, java.nio.ByteBuffer.wrap(legacy.bytes()).getInt(4));
    assertEquals(empty, SnapshotPinRecordCodec.decodeShard(legacy));
    var slot = SnapshotPinShard.Slot.active(1, ByteKey.copyOf(new byte[16]), 5, 3,
        digest(1), 1000, Optional.empty(), Optional.empty(), Optional.empty());
    var auxiliary = new SnapshotPinShard(0, 2, 0, 0, java.util.List.of(slot));
    var encoded = SnapshotPinRecordCodec.encodeShard(auxiliary);
    assertEquals(2, java.nio.ByteBuffer.wrap(encoded.bytes()).getInt(4));
    assertEquals(auxiliary, SnapshotPinRecordCodec.decodeShard(encoded));
  }

  @Test
  void freeslotIsPreferredOverRevokingAnExpiredPin() {
    var records = new MemoryRecords();
    var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(1));
    SnapshotPinManager manager = open(records, configuration, clock);

    try (RequestScope scope = scope()) {
      manager.register(stableView(5), scope).join();
      clock.advance(Duration.ofSeconds(2));
      ReadViewPinRegistry.Pin second = manager.register(stableView(6), scope).join();
      assertTrue(second != null);
      // 过期 pin 仍保留为 ACTIVE：注册未触发整行撤销，优先用了空闲 slot。
      assertEquals(2, records.shardSlotStatuses(0).stream()
          .filter(status -> status == SnapshotPinShard.Status.ACTIVE).count());
    }
  }

  @Test
  void expiredSlotRevocationSurvivesShortContention() {
    var records = new MemoryRecords();
    var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(1));
    SnapshotPinManager manager = open(records, configuration, clock);

    try (RequestScope scope = scope()) {
      manager.register(stableView(5), scope).join();
      clock.advance(Duration.ofSeconds(2));
      records.refuseNextCasWrites(3);
      ReadViewPinRegistry.Pin renewed = manager.register(stableView(6), scope).join();
      assertTrue(renewed != null);
    }
  }

  @Test
  void persistedRevocationContentionReportsRetryableUnavailability() {
    var records = new MemoryRecords();
    var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(1));
    SnapshotPinManager manager = open(records, configuration, clock);

    try (RequestScope scope = scope()) {
      manager.register(stableView(5), scope).join();
      clock.advance(Duration.ofSeconds(2));
      records.refuseNextCasWrites(Integer.MAX_VALUE);
      BackendFailure contended = assertInstanceOf(BackendFailure.class,
          failure(() -> manager.register(stableView(6), scope).join()));
      assertEquals(BackendFailure.Category.UNAVAILABLE, contended.category());
    }
  }

  @Test
  void expiryAloneDoesNotReleaseProtectionAndRevocationFencesTheOldLease() {
    var records = new MemoryRecords();
    var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(1));
    SnapshotPinManager manager = open(records, configuration, clock);

    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.register(stableView(5), scope).join();
      manager.advanceRegistrationFloors(9, 4, scope).join();
      clock.advance(Duration.ofSeconds(2));
      SnapshotGcBoundary expiredButNotRevoked = manager.readBoundary(scope).join();
      assertEquals(5, expiredButNotRevoked.safeRevision());
      assertEquals(4, expiredButNotRevoked.safeSequence());
      assertEquals(1, expiredButNotRevoked.protections().size());

      SnapshotGcBoundary revoked = manager.revokeExpiredPins(scope).join();
      assertTrue(revoked.protections().isEmpty());
      assertEquals(9, revoked.safeRevision());
      assertEquals(4, revoked.safeSequence());
      assertInstanceOf(BackendFailure.class, failure(() -> pin.renew(scope).join()));
    }
  }

  @Test
  void terminalSlotCanBeReusedOnlyWithANewerFencingGeneration() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin first = manager.register(stableView(5), scope).join();
      Throwable capacity = failure(() -> manager.register(stableView(6), scope).join());
      assertInstanceOf(BackendFailure.class, capacity);
      assertEquals(BackendFailure.Category.RESOURCE_LIMIT,
          ((BackendFailure) capacity).category());

      first.complete(scope).join();
      ReadViewPinRegistry.Pin second = manager.register(stableView(6), scope).join();
      assertTrue(second.generation() > first.generation());
      assertInstanceOf(BackendFailure.class, failure(() -> first.renew(scope).join()));
      second.complete(scope).join();
    }
  }

  @Test
  void registrationExhaustionPreservesTheLastCasFailureAfterReadback() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());
    try (var scope = RequestScope.withoutDeadline()) {
      var timeout = new BackendFailure(BackendFailure.Category.TIMEOUT);
      records.casFailure = timeout;
      var exhausted = assertInstanceOf(BackendFailure.class,
          failure(() -> manager.register(stableView(5), scope).join()));
      assertEquals(BackendFailure.Category.UNKNOWN, exhausted.category());
      assertEquals(timeout, exhausted.getCause());
      assertTrue(manager.readBoundary(scope).join().protections().isEmpty());
    }
  }

  @Test
  void unknownCasRepliesAreResolvedFromTheDurableSlot() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      records.loseNextCasReplyAfterWrite();
      ReadViewPinRegistry.Pin pin = manager.register(stableView(5), scope).join();
      assertEquals(1, manager.readBoundary(scope).join().protections().size());

      records.loseNextCasReplyAfterWrite();
      pin.complete(scope).join();
      assertTrue(manager.readBoundary(scope).join().protections().isEmpty());
      pin.releaseCompletion().toCompletableFuture().join();
    }
  }

  @Test
  void registrationRacesFloorAdvanceOnTheSameShardCas() throws Exception {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());
    records.pauseNextShardReads(2);

    CompletableFuture<Optional<ReadViewPinRegistry.Pin>> registration = CompletableFuture.supplyAsync(
        () -> registerUnlessFloorAdvanced(manager));
    CompletableFuture<SnapshotGcBoundary> floorAdvance = CompletableFuture.supplyAsync(() -> {
      try (RequestScope scope = scope()) {
        return manager.advanceRegistrationFloors(6, 0, scope).join();
      }
    });

    SnapshotGcBoundary boundary = floorAdvance.get(5, TimeUnit.SECONDS);
    Optional<ReadViewPinRegistry.Pin> pin = registration.get(5, TimeUnit.SECONDS);
    if (pin.isPresent()) {
      assertEquals(5, boundary.safeRevision());
      assertEquals(1, boundary.protections().size());
      pin.orElseThrow().close();
      pin.orElseThrow().releaseCompletion().toCompletableFuture().join();
    } else {
      assertEquals(6, boundary.safeRevision());
      assertTrue(boundary.protections().isEmpty());
    }
  }

  private static Optional<ReadViewPinRegistry.Pin> registerUnlessFloorAdvanced(
      SnapshotPinManager manager) {
    try (RequestScope scope = scope()) {
      try {
        return Optional.of(manager.register(stableView(5), scope).join());
      } catch (CompletionException rejected) {
        Throwable cause = CompletionFailures.unwrapCompletion(rejected);
        if (cause instanceof IllegalStateException
            && "read view is below the durable snapshot registration floor".equals(cause.getMessage())) {
          return Optional.empty();
        }
        throw rejected;
      }
    }
  }

  @Test
  void storedConfigurationIsImmutableAndShardRowsMustBeComplete() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 2, Duration.ofSeconds(2));
    open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      Throwable mismatch = failure(() -> SnapshotPinManager.open(records,
          new SnapshotPinConfiguration(2, 3, Duration.ofSeconds(2)), scope).join());
      assertInstanceOf(IllegalStateException.class, mismatch);
      SnapshotPinManager manager = SnapshotPinManager.open(records, configuration, scope).join();
      assertEquals(0, manager.readBoundary(scope).join().safeRevision());
      ByteKey missingShard = activeShardIdentity(records, 1);
      records.remove(SystemRecordType.SNAPSHOT_PIN, missingShard);
      assertInstanceOf(IllegalStateException.class,
          failure(() -> manager.readBoundary(scope).join()));
      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, missingShard),
          "reopen must not replace a missing configured shard with an empty row");
    }
  }

  @Test
  void interruptedInitialShardCreationCanResumeBeforeTheConfigurationReadyMarker() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 2, Duration.ofSeconds(2));
    records.failNextShardCreate(1);

    try (RequestScope scope = scope()) {
      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.initializeFresh(records, configuration, scope).join()));
      assertTrue(records.containsAnyShard(0));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()),
          "the ready marker is written only after every initial shard exists");
      assertFalse(records.containsAnyShard(1));

      SnapshotPinManager reopened = SnapshotPinManager.open(records, configuration, scope).join();
      SnapshotGcBoundary boundary = reopened.readBoundary(scope).join();
      assertEquals(0, boundary.safeRevision());
      assertEquals(0, boundary.safeSequence());
      assertTrue(records.contains(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()));
    }
  }

  @Test
  void unknownInitializationReservationCanBeRetried() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    records.loseNextCasReplyAfterWrite();

    try (RequestScope scope = scope()) {
      BackendFailure unknown = assertInstanceOf(BackendFailure.class,
          failure(() -> SnapshotPinManager.initializeFresh(records, configuration, scope).join()));
      assertEquals(BackendFailure.Category.UNKNOWN, unknown.category());
      assertEquals(0, SnapshotPinManager.open(records, configuration, scope).join()
          .readBoundary(scope).join().safeRevision());
    }
  }

  @Test
  void unknownInitializationSealIsResolvedFromTheDurableWitness() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    records.loseNextSealReplyAfterWrite();

    try (RequestScope scope = scope()) {
      SnapshotPinManager manager = SnapshotPinManager.initializeFresh(records, configuration, scope).join();
      assertEquals(0, manager.readBoundary(scope).join().safeRevision());
      assertEquals(0, SnapshotPinManager.open(records, configuration, scope).join()
          .readBoundary(scope).join().safeRevision());
    }
  }

  @Test
  void definiteInitializationSealFailureKeepsItsCategory() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    records.failNextSealBeforeWrite(BackendFailure.Category.PERMISSION);

    try (RequestScope scope = scope()) {
      BackendFailure denied = assertInstanceOf(BackendFailure.class,
          failure(() -> SnapshotPinManager.initializeFresh(records, configuration, scope).join()));
      assertEquals(BackendFailure.Category.PERMISSION, denied.category());
      assertEquals(0, SnapshotPinManager.open(records, configuration, scope).join()
          .readBoundary(scope).join().safeRevision());
    }
  }

  @Test
  void cancelledOpenDoesNotCreateInitializationState() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    RequestScope scope = scope();
    scope.close();

    BackendFailure cancelled = assertInstanceOf(BackendFailure.class,
        failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
    assertEquals(BackendFailure.Category.CANCELLED, cancelled.category());
    assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, initializationIdentity()));
  }

  @Test
  void emptyStoreRequiresExplicitBootstrap() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));

    try (RequestScope scope = scope()) {
      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, initializationIdentity()));
      assertEquals(0, SnapshotPinManager.initializeFresh(records, configuration, scope).join()
          .readBoundary(scope).join().safeRevision());
    }
  }

  @Test
  void abandonedInitializationGenerationsAreBounded() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 1, Duration.ofSeconds(2));

    try (RequestScope scope = scope()) {
      for (int attempt = 0; attempt < 32; attempt++) {
        records.failNextShardCreate(1);
        assertInstanceOf(IllegalStateException.class,
            failure(() -> SnapshotPinManager.initializeFresh(records, configuration, scope).join()));
      }
      assertEquals(32, records.countShardRows(0));
      BackendFailure exhausted = assertInstanceOf(BackendFailure.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertEquals(BackendFailure.Category.RESOURCE_LIMIT, exhausted.category());
      assertEquals(32, records.countShardRows(0));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()));
    }
  }

  @Test
  void legacyShardWithoutConfigurationFailsClosed() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    ByteKey legacy = ByteKey.copyOf(java.nio.ByteBuffer.allocate(Integer.BYTES * 2)
        .putInt(1).putInt(0).array());

    try (RequestScope scope = scope()) {
      records.createIfAbsent(SystemRecordType.SNAPSHOT_PIN, legacy,
          ByteKey.copyOf(new byte[] {1}), scope).join();
      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.initializeFresh(records, configuration, scope).join()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, initializationIdentity()));
    }
  }

  @Test
  void legacyConfigurationRequiresExplicitMigration() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    ByteKey legacy = ByteKey.copyOf(java.util.HexFormat.of().parseHex(
        "5350433100000001000000010000000100000000000007d0"
            + "eadf97e14e5dce29fc77ab614c34877e6e882de742275f7bc8a0fea717da58bc"));

    try (RequestScope scope = scope()) {
      records.createIfAbsent(SystemRecordType.SNAPSHOT_PIN, configurationIdentity(), legacy, scope).join();
      assertInstanceOf(IllegalArgumentException.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertEquals(legacy, records.value(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, initializationIdentity()));
    }
  }

  @Test
  void missingInitializationWitnessCannotReopenConfiguredShards() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      manager.advanceRegistrationFloors(8, 4, scope).join();
      records.remove(SystemRecordType.SNAPSHOT_PIN, initializationIdentity());
      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertEquals(8, manager.readBoundary(scope).join().safeRevision());
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, initializationIdentity()));
    }
  }

  @Test
  void missingBothMetadataRecordsDoesNotBootstrapAnActiveRegistry() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      manager.advanceRegistrationFloors(8, 4, scope).join();
      records.remove(SystemRecordType.SNAPSHOT_PIN, configurationIdentity());
      records.remove(SystemRecordType.SNAPSHOT_PIN, initializationIdentity());

      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, initializationIdentity()));
      assertEquals(8, manager.readBoundary(scope).join().safeRevision());
    }
  }

  @Test
  void missingConfigurationCannotReinitializeNonEmptyShardState() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      manager.advanceRegistrationFloors(8, 4, scope).join();
      records.remove(SystemRecordType.SNAPSHOT_PIN, configurationIdentity());

      assertInstanceOf(IllegalStateException.class,
          failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
      assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, configurationIdentity()),
          "a missing ready marker cannot legitimize non-empty shard state");
      SnapshotGcBoundary retained = manager.readBoundary(scope).join();
      assertEquals(8, retained.safeRevision());
      assertEquals(4, retained.safeSequence());
    }
  }

  @Test
  void missingConfigurationAndShardCannotChangeAnActiveRegistryBeforeOpenFails() {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 2, Duration.ofSeconds(2));
    SnapshotPinManager manager = open(records, configuration, Clock.systemUTC());

    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.register(stableView(5), scope).join();
      try {
        SnapshotGcBoundary before = manager.advanceRegistrationFloors(8, 4, scope).join();
        int retainedIndex = before.protections().getFirst().shard();
        ByteKey retainedShard = activeShardIdentity(records, retainedIndex);
        ByteKey retainedValue = records.value(SystemRecordType.SNAPSHOT_PIN, retainedShard);
        ByteKey missingShard = activeShardIdentity(records, 1 - retainedIndex);
        records.remove(SystemRecordType.SNAPSHOT_PIN, configurationIdentity());
        records.remove(SystemRecordType.SNAPSHOT_PIN, missingShard);

        assertInstanceOf(IllegalStateException.class,
            failure(() -> SnapshotPinManager.open(records, configuration, scope).join()));
        assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, missingShard),
            "a failed reopen must not recreate the missing shard before finding durable state");
        assertEquals(retainedValue, records.value(SystemRecordType.SNAPSHOT_PIN, retainedShard));
        assertInstanceOf(IllegalStateException.class, failure(() -> manager.readBoundary(scope).join()));
        assertOlderViewsRejected(manager, scope);
      } finally {
        pin.close();
        pin.releaseCompletion().toCompletableFuture().join();
      }
    }
  }

  @Test
  void lateInitialCreateCannotRestoreAMissingShardOfAnEstablishedRegistry() throws Exception {
    var records = new MemoryRecords();
    var configuration = new SnapshotPinConfiguration(2, 2, Duration.ofSeconds(2));

    try (RequestScope scope = scope()) {
      records.pauseNextShardCreates(2);
      CompletableFuture<SnapshotPinManager> delayed =
          SnapshotPinManager.initializeFresh(records, configuration, scope);
      try {
        records.createEntered().get(5, TimeUnit.SECONDS);
        SnapshotPinManager established = SnapshotPinManager.open(records, configuration, scope).join();
        ReadViewPinRegistry.Pin pin = established.register(stableView(5), scope).join();
        try {
          SnapshotGcBoundary advanced = established.advanceRegistrationFloors(8, 4, scope).join();
          assertEquals(5, advanced.safeRevision());
          assertEquals(4, advanced.safeSequence());
          int retainedIndex = advanced.protections().getFirst().shard();
          ByteKey missingShard = activeShardIdentity(records, 1 - retainedIndex);
          ByteKey retainedShard = activeShardIdentity(records, retainedIndex);
          ByteKey retainedValue = records.value(SystemRecordType.SNAPSHOT_PIN, retainedShard);
          records.remove(SystemRecordType.SNAPSHOT_PIN, missingShard);
          records.releaseCreate();

          assertFalse(records.contains(SystemRecordType.SNAPSHOT_PIN, missingShard),
              "a delayed first-initialization write must not recreate the established shard");
          assertEquals(retainedValue, records.value(SystemRecordType.SNAPSHOT_PIN, retainedShard));
          assertInstanceOf(IllegalStateException.class,
              failure(() -> established.readBoundary(scope).join()));
          assertInstanceOf(IllegalStateException.class, failure(delayed::join));
          assertOlderViewsRejected(established, scope);
        } finally {
          pin.close();
          pin.releaseCompletion().toCompletableFuture().join();
        }
      } finally {
        records.releaseCreate();
      }
    }
  }

  @Test
  void corruptedDurableShardFailsClosed() {
    var records = new MemoryRecords();
    SnapshotPinManager manager = open(records,
        new SnapshotPinConfiguration(1, 2, Duration.ofSeconds(2)), Clock.systemUTC());
    records.corrupt(SystemRecordType.SNAPSHOT_PIN, activeShardIdentity(records, 0));

    try (RequestScope scope = scope()) {
      assertInstanceOf(IllegalArgumentException.class,
          failure(() -> manager.readBoundary(scope).join()));
    }
  }

  @Test
  void completionCasLosingToDurableRevocationCannotReportSuccess() throws Exception {
    var records = new MemoryRecords();
    var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
    SnapshotPinManager manager = open(records,
        new SnapshotPinConfiguration(1, 1, Duration.ofSeconds(1)), clock);

    try (RequestScope scope = scope()) {
      ReadViewPinRegistry.Pin pin = manager.register(stableView(5), scope).join();
      records.pauseNextCompareAndSet();
      CompletableFuture<Void> casEntered = records.casEntered();
      CompletableFuture<Void> completion = pin.complete(scope);
      casEntered.get(5, TimeUnit.SECONDS);

      clock.advance(Duration.ofSeconds(2));
      SnapshotGcBoundary revoked = manager.revokeExpiredPins(scope).join();
      assertTrue(revoked.protections().isEmpty());

      records.releaseCompareAndSet();
      BackendFailure rejected = assertInstanceOf(BackendFailure.class,
          failure(() -> completion.join()));
      assertEquals(BackendFailure.Category.CANCELLED, rejected.category());
      assertTrue(manager.readBoundary(scope).join().protections().isEmpty());

      pin.close();
      pin.releaseCompletion().toCompletableFuture().join();
    }
  }

  private static SnapshotPinManager open(MemoryRecords records,
      SnapshotPinConfiguration configuration, Clock clock) {
    try (RequestScope scope = scope()) {
      return SnapshotPinManager.initializeFresh(records, configuration, clock, scope).join();
    }
  }

  private static ReadView stableView(long revision) {
    return ReadView.capture(CommitState.initial(PROFILE, revision), revision, AUTHORIZATION,
        Optional.empty(), Optional.empty());
  }

  private static ReadView selectedMetadataView(long revision) {
    TransactionId transaction = TransactionId.create();
    ManifestRoot root = ManifestRoot.create(transaction, 1, 0, revision, 0, 0, Optional.empty());
    PublicationSlot slot = new PublicationSlot(transaction, InvocationId.create(), 1,
        0, revision, 1, revision, false, root.systemIdentity(), root.digest());
    CommitState selected = CommitState.initial(PROFILE, revision)
        .claimOwner("pin-test-owner", 1, 10)
        .publish(slot);
    return ReadView.capture(selected, revision, AUTHORIZATION,
        Optional.of(CommitDecision.from(slot)), Optional.of(root));
  }

  private static RequestScope scope() { return RequestScope.withTimeout(Duration.ofSeconds(5)); }

  private static void assertOlderViewsRejected(SnapshotPinManager manager, RequestScope scope) {
    for (int attempt = 0; attempt < 8; attempt++) {
      assertInstanceOf(IllegalStateException.class,
          failure(() -> manager.register(stableView(5), scope).join()));
    }
  }

  private static ByteKey digest(int value) {
    byte[] bytes = new byte[32];
    java.util.Arrays.fill(bytes, (byte) value);
    return ByteKey.copyOf(bytes);
  }

  private static Throwable failure(Runnable action) {
    try {
      action.run();
    } catch (CompletionException failure) {
      Throwable cause = failure.getCause();
      return cause == null ? failure : cause;
    }
    throw new AssertionError("expected operation to fail");
  }

  private static final class MemoryRecords implements SystemRecordStore {
    private final Map<RecordKey, ByteKey> rows = new HashMap<>();
    private volatile CyclicBarrier readBarrier;
    private final AtomicInteger pausedReads = new AtomicInteger();
    private final AtomicBoolean loseCasReplyAfterWrite = new AtomicBoolean();
    private int refuseCasWrites;
    private BackendFailure casFailure;
    private final AtomicBoolean loseSealReplyAfterWrite = new AtomicBoolean();
    private BackendFailure.Category failSealBeforeWrite;
    private Integer nextFailedShard;
    private int pausedShardCreates;
    private CompletableFuture<Void> createEntered;
    private CompletableFuture<Void> releaseCreate;
    private volatile CompletableFuture<Void> casEntered;
    private volatile CompletableFuture<Void> releaseCas;

    @Override
    public CompletableFuture<Optional<ByteKey>> read(
        SystemRecordType type, ByteKey identity, RequestScope scope) {
      Optional<ByteKey> value;
      synchronized (this) {
        value = Optional.ofNullable(rows.get(new RecordKey(type, identity)));
      }
      if (type == SystemRecordType.SNAPSHOT_PIN && pausedReads.getAndUpdate(count ->
          Math.max(0, count - 1)) > 0) {
        try {
          readBarrier.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return CompletableFuture.failedFuture(interrupted);
        } catch (BrokenBarrierException | TimeoutException failure) {
          return CompletableFuture.failedFuture(failure);
        }
      }
      return CompletableFuture.completedFuture(value);
    }

    @Override
    public int bucket(SystemRecordType type, ByteKey identity) { return 0; }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
      RecordKey key = new RecordKey(type, identity);
      CompletableFuture<Void> release;
      synchronized (this) {
        if (pausedShardCreates == 0 || shardIndex(key) < 0) return createNow(key, value);
        pausedShardCreates--;
        release = releaseCreate;
        if (pausedShardCreates == 0) createEntered.complete(null);
      }
      return release.thenCompose(ignored -> createNow(key, value));
    }

    private synchronized CompletableFuture<CreateResult> createNow(RecordKey key, ByteKey value) {
      if (matchesShard(key, nextFailedShard)) {
        nextFailedShard = null;
        return CompletableFuture.failedFuture(new IllegalStateException("synthetic create failure"));
      }
      ByteKey existing = rows.get(key);
      if (existing == null) {
        rows.put(key, value);
        return CompletableFuture.completedFuture(CreateResult.CREATED);
      }
      return CompletableFuture.completedFuture(existing.equals(value)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(SystemRecordType type,
        ByteKey identity, Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) {
      CompletableFuture<Void> entered = casEntered;
      CompletableFuture<Void> release = releaseCas;
      if (entered != null && casEntered == entered) {
        casEntered = null;
        entered.complete(null);
        return release.thenCompose(ignored ->
            compareAndSetNow(type, identity, expected, replacement));
      }
      return compareAndSetNow(type, identity, expected, replacement);
    }

    private synchronized CompletableFuture<Boolean> compareAndSetNow(SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement) {
      if (casFailure != null) return CompletableFuture.failedFuture(casFailure);
      if (refuseCasWrites > 0) {
        refuseCasWrites--;
        return CompletableFuture.completedFuture(false);
      }
      RecordKey key = new RecordKey(type, identity);
      ByteKey existing = rows.get(key);
      if (!expected.equals(Optional.ofNullable(existing))) return CompletableFuture.completedFuture(false);
      boolean seal = identity.equals(initializationIdentity())
          && SnapshotPinRecordCodec.decodeInitialization(replacement).sealedRegistryId().isPresent();
      if (seal && failSealBeforeWrite != null) {
        BackendFailure.Category category = failSealBeforeWrite;
        failSealBeforeWrite = null;
        return CompletableFuture.failedFuture(new BackendFailure(category));
      }
      rows.put(key, replacement);
      boolean lostSeal = seal && loseSealReplyAfterWrite.compareAndSet(true, false);
      if (loseCasReplyAfterWrite.compareAndSet(true, false) || lostSeal) {
        return CompletableFuture.failedFuture(
            new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }

    private void pauseNextShardReads(int count) {
      readBarrier = new CyclicBarrier(count);
      pausedReads.set(count);
    }

    private void refuseNextCasWrites(int attempts) { refuseCasWrites = attempts; }

    private java.util.List<SnapshotPinShard.Status> shardSlotStatuses(int shard) {
      for (var entry : rows.entrySet()) {
        if (entry.getKey().type() != SystemRecordType.SNAPSHOT_PIN) continue;
        SnapshotPinShard decoded;
        try {
          decoded = SnapshotPinRecordCodec.decodeShard(entry.getValue());
        } catch (RuntimeException notAShard) {
          continue;
        }
        if (decoded.shard() == shard) {
          return decoded.slots().stream().map(SnapshotPinShard.Slot::status).toList();
        }
      }
      throw new IllegalStateException("shard record is missing");
    }

    private void loseNextCasReplyAfterWrite() { loseCasReplyAfterWrite.set(true); }
    private void loseNextSealReplyAfterWrite() { loseSealReplyAfterWrite.set(true); }
    private synchronized void failNextSealBeforeWrite(BackendFailure.Category category) {
      failSealBeforeWrite = category;
    }

    private void pauseNextCompareAndSet() {
      casEntered = new CompletableFuture<>();
      releaseCas = new CompletableFuture<>();
    }

    private CompletableFuture<Void> casEntered() { return casEntered; }
    private void releaseCompareAndSet() { releaseCas.complete(null); }

    private synchronized void corrupt(SystemRecordType type, ByteKey identity) {
      RecordKey key = new RecordKey(type, identity);
      byte[] value = rows.get(key).bytes();
      value[value.length - 1] ^= 0x1;
      rows.put(key, ByteKey.copyOf(value));
    }

    private synchronized void remove(SystemRecordType type, ByteKey identity) {
      rows.remove(new RecordKey(type, identity));
    }

    private synchronized boolean contains(SystemRecordType type, ByteKey identity) {
      return rows.containsKey(new RecordKey(type, identity));
    }

    private synchronized void failNextShardCreate(int shard) {
      nextFailedShard = shard;
    }

    private synchronized void pauseNextShardCreates(int count) {
      pausedShardCreates = count;
      createEntered = new CompletableFuture<>();
      releaseCreate = new CompletableFuture<>();
    }

    private synchronized boolean containsAnyShard(int shard) {
      return rows.keySet().stream().anyMatch(key -> matchesShard(key, shard));
    }

    private synchronized long countShardRows(int shard) {
      return rows.keySet().stream().filter(key -> matchesShard(key, shard)).count();
    }

    private synchronized ByteKey value(SystemRecordType type, ByteKey identity) {
      return java.util.Objects.requireNonNull(rows.get(new RecordKey(type, identity)));
    }

    private synchronized SnapshotPinShard.Slot rootPin(EventReference root) {
      for (var entry : rows.entrySet()) {
        byte[] identity = entry.getKey().identity().bytes();
        byte[] eventPinPrefix = {0x45, 0x56, 0x50, 0x49, 0x4e, 0x01, 0x00};
        if (entry.getKey().type() != SystemRecordType.SNAPSHOT_PIN
            || identity.length != eventPinPrefix.length + Integer.BYTES * 2 + 16
            || !java.util.Arrays.equals(eventPinPrefix,
                java.util.Arrays.copyOf(identity, eventPinPrefix.length))
            || java.nio.ByteBuffer.wrap(identity, eventPinPrefix.length, Integer.BYTES).getInt() != 2) {
          continue;
        }
        SnapshotPinShard shard = SnapshotPinRecordCodec.decodeShard(entry.getValue());
        for (SnapshotPinShard.Slot slot : shard.slots()) {
          if (slot.rootIdentity().filter(root.identity()::equals).isPresent()
              && slot.rootDigest().filter(root.digest()::equals).isPresent()) {
            return slot;
          }
        }
      }
      throw new AssertionError("event root pin was not persisted");
    }

    private static boolean matchesShard(RecordKey key, Integer shard) {
      return shard != null && shardIndex(key) == shard;
    }

    private static int shardIndex(RecordKey key) {
      if (key.type() != SystemRecordType.SNAPSHOT_PIN) return -1;
      byte[] identity = key.identity().bytes();
      if (identity.length != Integer.BYTES * 2 + 16
          || java.nio.ByteBuffer.wrap(identity).getInt() != 2) return -1;
      return java.nio.ByteBuffer.wrap(identity).getInt(identity.length - Integer.BYTES);
    }

    private CompletableFuture<Void> createEntered() { return createEntered; }
    private void releaseCreate() { releaseCreate.complete(null); }
  }

  private record RecordKey(SystemRecordType type, ByteKey identity) {}

  private static ByteKey activeShardIdentity(MemoryRecords records, int shard) {
    ByteKey encoded = records.value(SystemRecordType.SNAPSHOT_PIN, configurationIdentity());
    ByteKey registryId = SnapshotPinRecordCodec.decodeConfiguration(encoded).registryId();
    return ByteKey.copyOf(java.nio.ByteBuffer.allocate(Integer.BYTES * 2 + 16)
        .putInt(2).put(registryId.bytes()).putInt(shard).array());
  }

  private static ByteKey configurationIdentity() {
    return ByteKey.copyOf(new byte[] {0x53, 0x50, 0x49, 0x4e, 0x01, 0x00});
  }

  private static ByteKey initializationIdentity() {
    return ByteKey.copyOf(new byte[] {0x53, 0x50, 0x49, 0x4e, 0x01, 0x01});
  }

  private static final class MutableClock extends Clock {
    private Instant current;

    private MutableClock(Instant current) { this.current = current; }
    private void advance(Duration duration) { current = current.plus(duration); }
    @Override public ZoneId getZone() { return ZoneId.of("UTC"); }
    @Override public Clock withZone(ZoneId zone) { return this; }
    @Override public Instant instant() { return current; }
  }
}
