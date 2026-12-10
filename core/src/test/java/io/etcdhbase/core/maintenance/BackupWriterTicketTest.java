package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketManager;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BackupWriterTicketTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  void unknownAcquireAcknowledgementReadsBackAndReusesTheSameTicket() {
    var control = new MemoryControl(readyState());
    control.unknownAfterNextWrite = true;
    var manager = new BackupWriterTicketManager(control);
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000061");

    try (var scope = RequestScope.withoutDeadline()) {
      var first = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.OWNER_MUTATION,
          "owner", control.state.get().ownerEpoch(), scope).join();
      var retry = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.OWNER_MUTATION,
          "owner", control.state.get().ownerEpoch(), scope).join();

      assertEquals(first, retry);
      assertEquals(1, control.casCalls.get());
      assertTrue(manager.isAdmitted(first, scope).join());
    }
  }

  @Test
  void ticketAdmissionMustMatchTheBoundTableGroup() {
    var control = new MemoryControl(readyState());
    var manager = new BackupWriterTicketManager(control);
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000068");

    try (var scope = RequestScope.withoutDeadline()) {
      var wrongGroup = manager.acquire(ticketId, "another-group", BackupWriterTicket.Kind.GC,
          "owner", control.state.get().ownerEpoch(), scope);

      assertInstanceOf(BackendFailure.class, failure(wrongGroup));
      assertEquals(0, control.casCalls.get());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    }
  }

  @Test
  void unknownWriterOutcomeRetainsItsDurableTicket() {
    var control = new MemoryControl(readyState());
    var owner = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    try (var scope = RequestScope.withoutDeadline()) {
      var operation = BackupWriterTicketWork.run(control, "test-group", owner,
          BackupWriterTicket.Kind.OWNER_MUTATION, scope,
          ignored -> CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN)));

      assertInstanceOf(BackendFailure.class, failure(operation));
      assertEquals(1, control.state.get().backupWriterTickets().size(),
          "an indeterminate writer outcome must keep maintenance from draining past it");
    }
  }

  @Test
  void definitiveAuthenticationRejectionReleasesTicketButUnavailableDependencyRetainsIt() {
    var rejectedControl = new MemoryControl(readyState());
    var owner = new CommitOwnerService.OwnerToken("owner", rejectedControl.state.get().ownerEpoch());
    try (var scope = RequestScope.withoutDeadline()) {
      var rejected = BackupWriterTicketWork.run(rejectedControl, "test-group", owner,
          BackupWriterTicket.Kind.COMPACTION, scope,
          ignored -> CompletableFuture.failedFuture(
              new AuthSessionException(AuthSessionException.Reason.INVALID_TOKEN)));

      assertInstanceOf(AuthSessionException.class, failure(rejected));
      assertTrue(rejectedControl.state.get().backupWriterTickets().isEmpty());
    }

    var unavailableControl = new MemoryControl(readyState());
    var unavailableOwner = new CommitOwnerService.OwnerToken(
        "owner", unavailableControl.state.get().ownerEpoch());
    try (var scope = RequestScope.withoutDeadline()) {
      var unavailable = BackupWriterTicketWork.run(unavailableControl, "test-group", unavailableOwner,
          BackupWriterTicket.Kind.COMPACTION, scope,
          ignored -> CompletableFuture.failedFuture(
              new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE)));

      assertInstanceOf(AuthSessionException.class, failure(unavailable));
      assertEquals(1, unavailableControl.state.get().backupWriterTickets().size());
    }
  }

  @Test
  void freezeCasClosesAdmissionButKeepsExistingTicketUntilPhysicalDrain() {
    var control = new MemoryControl(readyState());
    var manager = new BackupWriterTicketManager(control);
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000062");
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000063");

    try (var scope = RequestScope.withoutDeadline()) {
      var ticket = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.EVENT_BACKFILL,
          "owner", control.state.get().ownerEpoch(), scope).join();
      mutate(control, state -> state.beginBackupMaintenance(operationId));

      assertTrue(manager.isAdmitted(ticket, scope).join());
      var denied = manager.acquire(UUID.fromString("00000000-0000-0000-0000-000000000064"), "test-group",
          BackupWriterTicket.Kind.GC, "owner", control.state.get().ownerEpoch(), scope);
      assertInstanceOf(BackendFailure.class, failure(denied));
      assertEquals(1, control.state.get().backupWriterTickets().size());

      manager.release(ticket, scope).join();
      assertFalse(manager.isAdmitted(ticket, scope).join());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    }
  }

  @Test
  void expiredOrChangedOwnerTicketCannotBeReusedAfterSafeAbort() {
    var control = new MemoryControl(readyState());
    var manager = new BackupWriterTicketManager(control);
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000065");
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000066");

    try (var scope = RequestScope.withoutDeadline()) {
      var ticket = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.LEASE_EXPIRY,
          "owner", control.state.get().ownerEpoch(), scope).join();
      mutate(control, state -> state.beginBackupMaintenance(operationId));
      manager.release(ticket, scope).join();
      mutate(control, state -> state.abortBackupMaintenance(operationId));
      mutate(control, state -> state.claimOwner("next-owner", 100, 200));

      assertFalse(manager.isAdmitted(ticket, scope).join());
      var oldOwnerRetry = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.LEASE_EXPIRY,
          "owner", ticket.ownerEpoch(), scope);
      assertInstanceOf(BackendFailure.class, failure(oldOwnerRetry));
    }
  }

  @Test
  void ownerTakeoverCannotChangeTheFenceOwnerBeforeVerifiedAbort() {
    var frozen = readyState().beginBackupMaintenance(
        UUID.fromString("00000000-0000-0000-0000-000000000067"));

    assertThrows(IllegalStateException.class,
        () -> frozen.claimOwner("next-owner", 100, 200));
  }

  @Test
  void newOwnerCanRebindOnlyTheTicketForTheSelectedPublication() {
    var initial = readyState();
    var invocation = new io.etcdhbase.core.commit.InvocationId(
        UUID.fromString("00000000-0000-0000-0000-000000000069"));
    UUID ticketId = BackupWriterTicketWork.ticketIdForInvocation(invocation);
    var control = new MemoryControl(initial);
    var manager = new BackupWriterTicketManager(control);
    var slot = new io.etcdhbase.core.commit.PublicationSlot(
        new io.etcdhbase.core.commit.TransactionId(UUID.fromString(
            "00000000-0000-0000-0000-00000000006a")), invocation, initial.ownerEpoch(),
        initial.publishedSequence(), initial.publishedRevision(), initial.publishedSequence() + 1,
        initial.publishedRevision() + 1, true, ByteKey.copyOf(new byte[] {1}), ByteKey.copyOf(new byte[32]));

    try (var scope = RequestScope.withoutDeadline()) {
      var oldTicket = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.OWNER_MUTATION,
          "owner", initial.ownerEpoch(), scope).join();
      mutate(control, state -> state.publish(slot));
      mutate(control, state -> state.claimOwner("next-owner", 100, 200));

      var recovered = manager.acquire(ticketId, "test-group", BackupWriterTicket.Kind.OWNER_MUTATION,
          "next-owner", control.state.get().ownerEpoch(), scope).join();

      assertEquals(ticketId, recovered.ticketId());
      assertEquals("next-owner", recovered.ownerInstance());
      assertTrue(manager.isAdmitted(recovered, scope).join());
      assertEquals(1, control.state.get().backupWriterTickets().size());
      assertFalse(manager.isAdmitted(oldTicket, scope).join());
    }
  }

  private static CommitState readyState() {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(PROFILE, 1).claimOwner("owner", 10, 50)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  private static Throwable failure(CompletableFuture<?> future) {
    return assertThrows(java.util.concurrent.CompletionException.class, future::join).getCause();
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
    private final AtomicInteger casCalls = new AtomicInteger();
    private volatile boolean unknownAfterNextWrite;

    private MemoryControl(CommitState initial) { state = new AtomicReference<>(initial); }

    @Override public Optional<String> tableGroupId() { return Optional.of("test-group"); }

    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      CommitState current = state.get();
      return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(current, token(current))));
    }

    @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState,
        RequestScope scope) {
      return CompletableFuture.failedFuture(new UnsupportedOperationException());
    }

    @Override public CompletableFuture<Boolean> compareAndSet(ControlSnapshot observed,
        CommitState replacement, RequestScope scope) {
      casCalls.incrementAndGet();
      if (state.get().stateVersion() != observed.state().stateVersion()) {
        return CompletableFuture.completedFuture(false);
      }
      state.set(replacement);
      if (unknownAfterNextWrite) {
        unknownAfterNextWrite = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }

    private byte[] token(CommitState current) {
      return java.nio.ByteBuffer.allocate(Long.BYTES).putLong(current.stateVersion()).array();
    }
  }
}
