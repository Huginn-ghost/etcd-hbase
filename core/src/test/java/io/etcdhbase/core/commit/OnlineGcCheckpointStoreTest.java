package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class OnlineGcCheckpointStoreTest {
  private static final String GROUP = "online-gc-group";
  private static final GcCheckpoint.RegistryBinding REGISTRIES = new GcCheckpoint.RegistryBinding(
      ByteKey.copyOf(new byte[32]), ByteKey.copyOf(new byte[16]),
      ByteKey.copyOf(new byte[16]), ByteKey.copyOf(new byte[16]));
  private static final GcCheckpoint.Plan PLAN = new GcCheckpoint.Plan(
      InvocationId.create(), 3, 20, 16, REGISTRIES);

  @Test
  void onlineCompletionDoesNotAppearInCompactPhysicalCheckpointNamespace() {
    var records = new MemoryRecords();
    var online = new OnlineGcCheckpointStore(records);
    var physical = new GcCheckpointStore(records);
    try (var scope = scope()) {
      var fencing = claim(online, proposal(2), scope);
      assertTrue(online.advance(fencing, page(true, Optional.empty()), scope).join());
      var scanning = claim(online, proposal(2), scope);
      assertEquals(GcCheckpoint.Phase.SCANNING, scanning.checkpoint().phase());
      assertTrue(online.advance(scanning, page(true, Optional.empty()), scope).join());

      var completed = online.read(GROUP, SystemRecordClosure.Domain.INVOCATION, 0, scope).join().orElseThrow();
      assertTrue(completed.completion().covers(16, 20));
      assertTrue(physical.read(GROUP, SystemRecordClosure.Domain.INVOCATION, 0, scope).join().isEmpty());
    }
  }

  @Test
  void onlyOnlineNamespaceAcceptsPreparationProofProgress() {
    var records = new MemoryRecords();
    var online = new OnlineGcCheckpointStore(records);
    var physical = new GcCheckpointStore(records);
    var proof = new SystemRecordClosure.Proof(ByteKey.copyOf(new byte[] {9}),
        ByteKey.copyOf(new byte[32]), SystemRecordClosure.ProofStage.PREPARATION_CANDIDATE,
        0, Optional.empty(), 0, 0);
    var page = new SystemRecordClosure.Page(SystemRecordClosure.Domain.INVOCATION,
        1, 0, Optional.empty(), false, 0, Optional.of(proof));

    try (var scope = scope()) {
      var onlineFencing = claim(online, proposal(2), scope);
      assertTrue(online.advance(onlineFencing, page(true, Optional.empty()), scope).join());
      var onlineHeld = claim(online, proposal(2), scope);
      assertTrue(online.advance(onlineHeld, page, scope).join());
      assertEquals(Optional.of(proof), online.read(GROUP, SystemRecordClosure.Domain.INVOCATION,
          0, scope).join().orElseThrow().proof());

      var physicalFencing = assertInstanceOf(GcCheckpointStore.Held.class,
          physical.claim(proposal(2), scope).join());
      assertTrue(physical.advance(physicalFencing, page(true, Optional.empty()), scope).join());
      var physicalHeld = assertInstanceOf(GcCheckpointStore.Held.class,
          physical.claim(proposal(2), scope).join());
      assertThrows(IllegalArgumentException.class, () -> physical.advance(physicalHeld, page, scope));
      assertTrue(physical.read(GROUP, SystemRecordClosure.Domain.INVOCATION, 0, scope)
          .join().orElseThrow().proof().isEmpty());
    }
  }

  @Test
  void aNewOwnerRefencesTheShardAndAnOldWorkerCannotAdvanceIt() {
    var online = new OnlineGcCheckpointStore(new MemoryRecords());
    try (var scope = scope()) {
      var first = claim(online, proposal(2), scope);
      var cursor = ByteKey.copyOf(new byte[] {7});
      assertTrue(online.advance(first, page(false, Optional.of(cursor)), scope).join());

      var takeover = claim(online, proposal(3), scope);
      assertEquals(GcCheckpoint.Phase.FENCING, takeover.checkpoint().phase());
      assertEquals(GcCheckpoint.Position.start(), takeover.checkpoint().fencePosition());
      assertFalse(online.advance(first, page(false, Optional.of(cursor)), scope).join());
    }
  }

  @Test
  void completedShardStartsANewSweepAtTheBeginningWithoutChangingCompact() {
    var online = new OnlineGcCheckpointStore(new MemoryRecords());
    try (var scope = scope()) {
      var fencing = claim(online, proposal(2), scope);
      assertTrue(online.advance(fencing, page(true, Optional.empty()), scope).join());
      var scanning = claim(online, proposal(2), scope);
      var last = ByteKey.copyOf(new byte[] {7});
      assertTrue(online.advance(scanning, page(true, Optional.of(last)), scope).join());

      var nextSweep = claim(online, proposal(2), scope);
      assertEquals(1, nextSweep.checkpoint().sweep());
      assertEquals(GcCheckpoint.Position.start(), nextSweep.checkpoint().position());
      assertEquals(GcCheckpoint.Phase.SCANNING, nextSweep.checkpoint().phase());
      assertFalse(online.advance(scanning, page(true, Optional.of(last)), scope).join());
    }
  }

  private static GcCheckpoint proposal(long epoch) {
    return new GcCheckpoint(GROUP, SystemRecordClosure.Domain.INVOCATION, epoch, 0, 1, PLAN,
        GcCheckpoint.Position.start(), GcCheckpoint.Position.start(), GcCheckpoint.Phase.FENCING,
        0, 0, false, 0, GcCheckpoint.Completion.none());
  }

  private static GcCheckpointStore.Held claim(
      OnlineGcCheckpointStore store, GcCheckpoint proposed, RequestScope scope) {
    return assertInstanceOf(GcCheckpointStore.Held.class, store.claim(proposed, scope).join());
  }

  private static SystemRecordClosure.Page page(boolean exhausted, Optional<ByteKey> lastIdentity) {
    return new SystemRecordClosure.Page(SystemRecordClosure.Domain.INVOCATION, 0, 0,
        lastIdentity, exhausted, 0);
  }

  private static RequestScope scope() { return RequestScope.withTimeout(Duration.ofMinutes(1)); }

  private static final class MemoryRecords implements SystemRecordStore {
    private final ConcurrentHashMap<Key, ByteKey> values = new ConcurrentHashMap<>();

    @Override
    public CompletableFuture<Optional<ByteKey>> read(SystemRecordType type, ByteKey identity, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(values.get(new Key(type, identity))));
    }

    @Override
    public int bucket(SystemRecordType type, ByteKey identity) { return 0; }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
      ByteKey previous = values.putIfAbsent(new Key(type, identity), value);
      if (previous == null) return CompletableFuture.completedFuture(CreateResult.CREATED);
      return CompletableFuture.completedFuture(previous.equals(value)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) {
      var updated = new AtomicBoolean();
      values.compute(new Key(type, identity), (key, current) -> {
        if (java.util.Objects.equals(current, expected.orElse(null))) {
          updated.set(true);
          return replacement;
        }
        return current;
      });
      return CompletableFuture.completedFuture(updated.get());
    }

    private record Key(SystemRecordType type, ByteKey identity) {}
  }
}
