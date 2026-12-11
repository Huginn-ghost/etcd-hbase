package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BackupSelectedDrainTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);
  private static final UUID TRANSACTION = UUID.fromString("00000000-0000-0000-0000-000000000121");

  @Test
  void closureVerifierWaitsForSelectedPublicationAndAsyncWriterDrain() throws Exception {
    var ready = readyState();
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000122");
    long ticketGeneration = ready.formatVersion() < CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
        ? 1 : ready.backupFenceGeneration();
    var selected = ready.admitBackupWriter(new BackupWriterTicket(ticketId, "table-group", PROFILE,
        ticketGeneration, "owner", ready.ownerEpoch(), BackupWriterTicket.Kind.PRODUCER))
        .publish(new PublicationSlot(new TransactionId(TRANSACTION), new InvocationId(
            UUID.fromString("00000000-0000-0000-0000-000000000123")), ready.ownerEpoch(),
            0, 7, 1, 8, true, ByteKey.copyOf(new byte[] {1}), ByteKey.copyOf(new byte[32])));
    var control = new MemoryControl(selected);
    var operations = new BackupMaintenanceOperationStore(control);
    var requestSeen = new AtomicReference<BackupClosureVerifier.Request>();
    var verifierCalled = new CountDownLatch(1);
    var coordinator = new BackupConsistentCutCoordinator(operations, (request, scope) -> {
      requestSeen.set(request);
      verifierCalled.countDown();
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }, Duration.ofSeconds(3), 20);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000124");

    try (var scope = RequestScope.withoutDeadline()) {
      CompletableFuture<BackupMaintenanceOperationStore.Status> operation =
          coordinator.establish(operationId, scope);
      assertFalse(verifierCalled.await(50, TimeUnit.MILLISECONDS),
          "selected publication and durable writer ticket must hold the verifier behind drain");
      assertFalse(operation.isDone());

      mutate(control, state -> state.finalizePublication(new TransactionId(TRANSACTION)));
      mutate(control, state -> state.releaseBackupWriter(ticketId));

      assertTrue(verifierCalled.await(2, TimeUnit.SECONDS));
      Throwable failure = assertThrows(CompletionException.class, operation::join).getCause();
      assertInstanceOf(BackendFailure.class, failure);
      var request = requestSeen.get();
      assertEquals(operationId, request.operationId());
      assertEquals(1, request.sequence());
      assertEquals(8, request.revision());

      var blocked = operations.read(operationId, scope).join();
      assertEquals(BackupMaintenanceFence.Phase.BLOCKED, blocked.phase());
      assertEquals("CLOSURE_PROOF_UNKNOWN", blocked.blockedReason());
      assertEquals(blocked.publishedSequence(), blocked.finalizedSequence());
      assertEquals(blocked.publishedRevision(), blocked.finalizedRevision());
      assertFalse(blocked.publicationPending());
      assertEquals(0, blocked.outstandingWriters());
      assertTrue(blocked.cut().isEmpty(), "a failed verifier must never publish a cut");
    }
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

  private static void mutate(MemoryControl control,
      java.util.function.UnaryOperator<CommitState> transition) {
    CommitState observed = control.state.get();
    CommitState replacement = transition.apply(observed);
    try (var scope = RequestScope.withoutDeadline()) {
      assertTrue(control.compareAndSet(new ControlSnapshot(observed, control.token(observed)),
          replacement, scope).join());
    }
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
      while (true) {
        CommitState current = state.get();
        if (current.stateVersion() != observed.state().stateVersion()) {
          return CompletableFuture.completedFuture(false);
        }
        if (state.compareAndSet(current, replacement)) return CompletableFuture.completedFuture(true);
      }
    }
    private byte[] token(CommitState current) {
      return java.nio.ByteBuffer.allocate(Long.BYTES).putLong(current.stateVersion()).array();
    }
  }
}
