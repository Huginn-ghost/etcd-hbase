package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BackupConsistentCutCoordinatorTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  void closureVerifierAbsenceIsPersistedAsBlockedAndNeverReturnedAsSuccess() {
    var control = new MemoryControl(readyState());
    var coordinator = new BackupConsistentCutCoordinator(
        new BackupMaintenanceOperationStore(control), (request, scope) ->
            CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE)),
        Duration.ofSeconds(1), 1);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000091");

    try (var scope = RequestScope.withoutDeadline()) {
      Throwable failure = assertThrows(CompletionException.class,
          () -> coordinator.establish(operationId, scope).join()).getCause();
      var status = new BackupMaintenanceOperationStore(control).read(operationId, scope).join();

      var backend = assertInstanceOf(BackendFailure.class, failure);
      assertEquals(BackendFailure.Category.UNAVAILABLE, backend.category());
      assertEquals(BackupMaintenanceFence.Phase.BLOCKED, status.phase());
      assertEquals("CLOSURE_PROOF_UNKNOWN", status.blockedReason());
      assertTrue(status.cut().isEmpty());
      assertEquals(status.publishedSequence(), status.finalizedSequence());
      assertEquals(status.publishedRevision(), status.finalizedRevision());
      assertEquals(0, status.outstandingWriters());

      assertThrows(CompletionException.class,
          () -> coordinator.establish(operationId, scope).join());
      var retried = new BackupMaintenanceOperationStore(control).read(operationId, scope).join();
      assertEquals(operationId, retried.operationId());
      assertEquals(status.generation(), retried.generation());
      assertEquals("CLOSURE_PROOF_UNKNOWN", retried.blockedReason());
      assertTrue(retried.cut().isEmpty());
    }
  }

  @Test
  void drainTimeoutIsDurableAndRetainsTheOldWriterTicket() {
    var state = readyState();
    var control = new MemoryControl(state.admitBackupWriter(new BackupWriterTicket(
        UUID.fromString("00000000-0000-0000-0000-000000000092"), "table-group", PROFILE, 1,
        "owner", state.ownerEpoch(), BackupWriterTicket.Kind.EVENT_BACKFILL)));
    var coordinator = new BackupConsistentCutCoordinator(
        new BackupMaintenanceOperationStore(control), (request, scope) ->
            CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE)),
        Duration.ofMillis(15), 1);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000093");

    try (var scope = RequestScope.withoutDeadline()) {
      Throwable failure = assertThrows(CompletionException.class,
          () -> coordinator.establish(operationId, scope).join()).getCause();
      var status = new BackupMaintenanceOperationStore(control).read(operationId, scope).join();

      var backend = assertInstanceOf(BackendFailure.class, failure);
      assertEquals(BackendFailure.Category.TIMEOUT, backend.category());
      assertEquals(BackupMaintenanceFence.Phase.BLOCKED, status.phase());
      assertEquals("DRAIN_TIMEOUT", status.blockedReason());
      assertEquals(1, status.outstandingWriters());
      assertTrue(status.cut().isEmpty());
    }
  }

  @Test
  void cancellationPersistsBlockedAndDoesNotReleaseWriterTicket() throws Exception {
    var state = readyState();
    var control = new MemoryControl(state.admitBackupWriter(new BackupWriterTicket(
        UUID.fromString("00000000-0000-0000-0000-000000000094"), "table-group", PROFILE, 1,
        "owner", state.ownerEpoch(), BackupWriterTicket.Kind.WATCH_UPDATE)));
    var coordinator = new BackupConsistentCutCoordinator(
        new BackupMaintenanceOperationStore(control), (request, child) ->
            CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE)),
        Duration.ofSeconds(1), 5);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000095");
    var scope = RequestScope.withoutDeadline();

    var operation = coordinator.establish(operationId, scope);
    scope.cancel();
    Throwable failure = assertThrows(CompletionException.class, operation::join).getCause();
    var status = new BackupMaintenanceOperationStore(control)
        .read(operationId, RequestScope.withoutDeadline()).join();
    scope.close();

    var backend = assertInstanceOf(BackendFailure.class, failure);
    assertEquals(BackendFailure.Category.CANCELLED, backend.category());
    assertEquals(BackupMaintenanceFence.Phase.BLOCKED, status.phase());
    assertEquals("DRAIN_CANCELLED", status.blockedReason());
    assertEquals(1, status.outstandingWriters());
  }

  private static CommitState readyState() {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(PROFILE, 7).claimOwner("owner", 10, 100)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  private static final class MemoryControl implements CommitControlStore {
    private final AtomicReference<CommitState> state;
    private MemoryControl(CommitState initial) { state = new AtomicReference<>(initial); }
    @Override public Optional<String> tableGroupId() { return Optional.of("table-group"); }
    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      var current = state.get();
      return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(current, token(current))));
    }
    @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState,
        RequestScope scope) {
      return CompletableFuture.failedFuture(new UnsupportedOperationException());
    }
    @Override public CompletableFuture<Boolean> compareAndSet(ControlSnapshot observed,
        CommitState replacement, RequestScope scope) {
      if (state.get().stateVersion() != observed.state().stateVersion()) {
        return CompletableFuture.completedFuture(false);
      }
      state.set(replacement);
      return CompletableFuture.completedFuture(true);
    }
    private byte[] token(CommitState current) {
      return java.nio.ByteBuffer.allocate(Long.BYTES).putLong(current.stateVersion()).array();
    }
  }
}
