package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketManager;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BackupWriterFenceTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  void durableOperationFenceRetainsExistingGcTicketAndRejectsNewWatchWriter() {
    var control = new MemoryControl(readyState());
    var tickets = new BackupWriterTicketManager(control);
    var operations = new BackupMaintenanceOperationStore(control);
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000111");
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000112");

    try (var scope = RequestScope.withoutDeadline()) {
      BackupWriterTicket gc = tickets.acquire(ticketId, "table-group",
          BackupWriterTicket.Kind.GC, "owner", control.state.get().ownerEpoch(), scope).join();
      var fencing = operations.begin(operationId, scope).join();
      var retry = new BackupMaintenanceOperationStore(control).begin(operationId, scope).join();

      assertEquals(fencing, retry);
      assertEquals(BackupMaintenanceFence.Phase.FENCING, fencing.phase());
      assertEquals(1, fencing.outstandingWriters());
      assertTrue(tickets.isAdmitted(gc, scope).join(),
          "a ticket linearized before freeze remains valid while it drains");

      Throwable rejected = assertThrows(CompletionException.class, () -> tickets.acquire(
          UUID.fromString("00000000-0000-0000-0000-000000000113"), "table-group",
          BackupWriterTicket.Kind.WATCH_UPDATE, "owner", gc.ownerEpoch(), scope).join()).getCause();
      assertInstanceOf(BackendFailure.class, rejected);
      assertFalseTicketWasNotCreated(control, ticketId);

      tickets.release(gc, scope).join();
      var drained = operations.read(operationId, scope).join();
      assertEquals(0, drained.outstandingWriters());
      assertEquals(operationId, drained.operationId());
    }
  }

  private static void assertFalseTicketWasNotCreated(MemoryControl control, UUID originalTicket) {
    assertEquals(1, control.state.get().backupWriterTickets().size());
    assertEquals(originalTicket, control.state.get().backupWriterTickets().getFirst().ticketId());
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
