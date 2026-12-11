package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BackupMaintenanceOperationStoreTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  void retryAfterUnknownBeginAcknowledgementReadsBackSameOperation() {
    var control = new MemoryControl(readyState());
    control.unknownAfterWrite = true;
    var operations = new BackupMaintenanceOperationStore(control);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000071");

    try (var scope = RequestScope.withoutDeadline()) {
      var begun = operations.begin(operationId, scope).join();
      // A new store instance models a command-process restart after the CAS acknowledgement was lost.
      var retried = new BackupMaintenanceOperationStore(control).begin(operationId, scope).join();

      assertEquals(operationId, begun.operationId());
      assertEquals(begun, retried);
      assertEquals(BackupMaintenanceFence.Phase.FENCING, retried.phase());
      assertEquals(1, control.casCount.get());
      assertEquals(1, retried.generation());
    }
  }

  @Test
  void drainingWaitsForSelectedPublicationAndOutstandingWriterBeforeClosure() {
    var ready = readyState();
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000075");
    var ticket = new BackupWriterTicket(ticketId, "table-group", PROFILE, 1, "owner", ready.ownerEpoch(),
        BackupWriterTicket.Kind.OWNER_MUTATION);
    var selected = ready.admitBackupWriter(ticket).publish(new io.etcdhbase.core.commit.PublicationSlot(
        new io.etcdhbase.core.commit.TransactionId(UUID.fromString(
            "00000000-0000-0000-0000-000000000072")),
        new io.etcdhbase.core.commit.InvocationId(UUID.fromString(
            "00000000-0000-0000-0000-000000000073")),
        ready.ownerEpoch(), 0, 7, 1, 8, true, ByteKey.copyOf(new byte[] {1}),
        ByteKey.copyOf(new byte[32])));
    var control = new MemoryControl(selected);
    var operations = new BackupMaintenanceOperationStore(control);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000074");

    try (var scope = RequestScope.withoutDeadline()) {
      operations.begin(operationId, scope).join();
      var waiting = operations.markDraining(operationId, scope).join();
      assertTrue(waiting.publicationPending());
      assertEquals(1, waiting.outstandingWriters());
      assertFalse(waiting.publishedSequence() == waiting.finalizedSequence());
      assertThrows(IllegalStateException.class,
          () -> control.state.get().beginBackupClosure(operationId));

      mutate(control, state -> state.finalizePublication(new io.etcdhbase.core.commit.TransactionId(
          UUID.fromString("00000000-0000-0000-0000-000000000072"))));
      mutate(control, state -> state.releaseBackupWriter(ticketId));
      var drained = operations.beginClosure(operationId, scope).join();
      assertEquals(BackupMaintenanceFence.Phase.VERIFYING_CLOSURE, drained.phase());
      assertEquals(drained.publishedSequence(), drained.finalizedSequence());
      assertEquals(drained.publishedRevision(), drained.finalizedRevision());
    }
  }

  @Test
  void blockIsDurableAndCannotBeReportedAsACutOrThawed() {
    var control = new MemoryControl(readyState());
    var operations = new BackupMaintenanceOperationStore(control);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000076");

    try (var scope = RequestScope.withoutDeadline()) {
      operations.begin(operationId, scope).join();
      operations.markDraining(operationId, scope).join();
      var blocked = operations.block(operationId, "CLOSURE_PROOF_MISSING", scope).join();
      var recovered = operations.read(operationId, scope).join();

      assertEquals(BackupMaintenanceFence.Phase.BLOCKED, blocked.phase());
      assertEquals("CLOSURE_PROOF_MISSING", recovered.blockedReason());
      assertTrue(recovered.cut().isEmpty());
      assertTrue(recovered.outstandingWriters() == 0);
      assertEquals(BackupMaintenanceFence.Phase.BLOCKED, operations.begin(operationId, scope).join().phase());
      assertFalse(control.state.get().backupMaintenanceFence().orElseThrow().phase()
          == BackupMaintenanceFence.Phase.ABORTED);
    }
  }

  @Test
  void abortRejectsAnOutstandingTicketAndOnlyThawsAfterItsRelease() {
    var control = new MemoryControl(readyState());
    var operations = new BackupMaintenanceOperationStore(control);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000077");
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000078");

    try (var scope = RequestScope.withoutDeadline()) {
      mutate(control, state -> state.admitBackupWriter(new BackupWriterTicket(ticketId, "table-group", PROFILE, 1,
          "owner", state.ownerEpoch(), BackupWriterTicket.Kind.PRODUCER)));
      operations.begin(operationId, scope).join();
      var failure = assertThrows(CompletionException.class, () -> operations.abort(operationId, scope).join());
      assertTrue(failure.getCause() instanceof IllegalStateException);
      mutate(control, state -> state.releaseBackupWriter(ticketId));
      var aborted = operations.abort(operationId, scope).join();
      assertEquals(BackupMaintenanceFence.Phase.ABORTED, aborted.phase());
      var reopened = control.state.get().admitBackupWriter(new BackupWriterTicket(
          UUID.fromString("00000000-0000-0000-0000-000000000079"), "table-group", PROFILE,
          control.state.get().backupFenceGeneration(), "owner", control.state.get().ownerEpoch(),
          BackupWriterTicket.Kind.PRODUCER));
      assertEquals(1, reopened.backupWriterTickets().size());
    }
  }

  @Test
  void safeAbortAllowsANewOperationAndKeepsOldOperationIdentityIsolated() {
    var control = new MemoryControl(readyState());
    var operations = new BackupMaintenanceOperationStore(control);
    UUID firstId = UUID.fromString("00000000-0000-0000-0000-00000000007a");
    UUID nextId = UUID.fromString("00000000-0000-0000-0000-00000000007b");

    try (var scope = RequestScope.withoutDeadline()) {
      var first = operations.begin(firstId, scope).join();
      operations.abort(firstId, scope).join();
      var next = operations.begin(nextId, scope).join();

      assertEquals(BackupMaintenanceFence.Phase.FENCING, next.phase());
      assertEquals(first.generation() + 1, next.generation());
      assertEquals(nextId, next.operationId());
      assertThrows(CompletionException.class, () -> operations.begin(firstId, scope).join());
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
    private final AtomicInteger casCount = new AtomicInteger();
    private volatile boolean unknownAfterWrite;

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
      casCount.incrementAndGet();
      if (state.get().stateVersion() != observed.state().stateVersion()) {
        return CompletableFuture.completedFuture(false);
      }
      state.set(replacement);
      if (unknownAfterWrite) {
        unknownAfterWrite = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }

    private byte[] token(CommitState current) {
      return java.nio.ByteBuffer.allocate(Long.BYTES).putLong(current.stateVersion()).array();
    }
  }
}
