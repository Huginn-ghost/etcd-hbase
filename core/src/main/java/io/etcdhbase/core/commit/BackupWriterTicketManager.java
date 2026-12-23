package io.etcdhbase.core.commit;

import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** Acquires and releases writer admission in the same durable CAS domain as the backup fence. */
public final class BackupWriterTicketManager {
  private static final int MAX_CAS_ATTEMPTS = 32;

  private final CommitControlStore control;

  public BackupWriterTicketManager(CommitControlStore control) {
    this.control = Objects.requireNonNull(control, "control");
  }

  /**
   * Rejects requests already fenced before they consume local queue capacity. This read is only
   * an early filter; the ticket CAS in {@link #acquire} remains the authoritative admission.
   */
  public CompletableFuture<Boolean> mayEnterLocalQueue(UUID ticketId, String tableGroupId,
      BackupWriterTicket.Kind kind, long expectedOwnerEpoch, RequestScope scope) {
    Objects.requireNonNull(ticketId, "ticketId");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(scope, "scope");
    if (control.tableGroupId().filter(tableGroupId::equals).isEmpty()) {
      return CompletableFuture.completedFuture(false);
    }
    var inherited = scope.backupWriterTicket();
    if (inherited.isPresent()) {
      return isAdmitted(inherited.orElseThrow(), scope);
    }
    return control.read(scope).thenApply(found -> found.filter(snapshot ->
        mayEnterLocalQueue(snapshot.state(), ticketId, tableGroupId, kind, expectedOwnerEpoch))
        .isPresent());
  }

  private static boolean mayEnterLocalQueue(CommitState state, UUID ticketId,
      String tableGroupId, BackupWriterTicket.Kind kind, long expectedOwnerEpoch) {
    if (!BackupWriterTicketWork.supportsWriterTickets(state)) return true;
    if (state.ownerInstance().isEmpty() || state.ownerEpoch() != expectedOwnerEpoch) return false;
    String ownerInstance = state.ownerInstance().orElseThrow();
    var existing = state.backupWriterTickets().stream()
        .filter(ticket -> ticket.ticketId().equals(ticketId)).findFirst();
    if (existing.isPresent()) {
      BackupWriterTicket ticket = existing.orElseThrow();
      boolean alreadyBoundToOwner = ticket.tableGroupId().equals(tableGroupId)
          && ticket.kind() == kind
          && ticket.ownerInstance().equals(ownerInstance)
          && ticket.ownerEpoch() == expectedOwnerEpoch
          && ticket.profileFingerprint().equals(state.profileFingerprint());
      return alreadyBoundToOwner || canRebindSelectedPublication(
          state, ticket, tableGroupId, ownerInstance, expectedOwnerEpoch, kind);
    }
    return state.backupMaintenanceFence().filter(BackupMaintenanceFence::admissionClosed).isEmpty()
        && state.retainedBackupWriterTickets().size() < CommitState.MAX_BACKUP_WRITER_TICKETS;
  }

  private static boolean canRebindSelectedPublication(CommitState state, BackupWriterTicket existing,
      String tableGroupId, String ownerInstance, long ownerEpoch, BackupWriterTicket.Kind kind) {
    if (!existing.tableGroupId().equals(tableGroupId)) return false;
    try {
      state.rebindSelectedPublicationWriter(reboundTicket(
          state, existing, tableGroupId, ownerInstance, ownerEpoch, kind));
      return true;
    } catch (IllegalArgumentException | IllegalStateException | ArithmeticException rejected) {
      return false;
    }
  }

  private static BackupWriterTicket reboundTicket(CommitState state, BackupWriterTicket existing,
      String tableGroupId, String ownerInstance, long ownerEpoch, BackupWriterTicket.Kind kind) {
    long generation = state.backupMaintenanceFence()
        .filter(BackupMaintenanceFence::admissionClosed)
        .map(ignored -> existing.generation()).orElse(state.backupFenceGeneration());
    return new BackupWriterTicket(existing.ticketId(), tableGroupId,
        state.profileFingerprint(), generation, ownerInstance, ownerEpoch, kind);
  }

  /** The caller creates ticketId once and reuses it across retries and unknown acknowledgements. */
  public CompletableFuture<BackupWriterTicket> acquire(UUID ticketId, String tableGroupId,
      BackupWriterTicket.Kind kind, String ownerInstance, long ownerEpoch, RequestScope scope) {
    Objects.requireNonNull(ticketId, "ticketId");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(ownerInstance, "ownerInstance");
    Objects.requireNonNull(scope, "scope");
    if (control.tableGroupId().filter(tableGroupId::equals).isEmpty()) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    return acquire(ticketId, tableGroupId, kind, ownerInstance, ownerEpoch, scope, 0);
  }

  private CompletableFuture<BackupWriterTicket> acquire(UUID ticketId, String tableGroupId,
      BackupWriterTicket.Kind kind, String ownerInstance, long ownerEpoch, RequestScope scope, int attempt) {
    if (attempt >= MAX_CAS_ATTEMPTS) return unknown();
    return control.read(scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.failedFuture(
          new IllegalStateException("authoritative commit control state is missing"));
      ControlSnapshot observed = found.orElseThrow();
      CommitState state = observed.state();
      var existing = state.backupWriterTickets().stream()
          .filter(ticket -> ticket.ticketId().equals(ticketId)).findFirst();
      if (existing.isPresent()) {
        BackupWriterTicket ticket = existing.orElseThrow();
        if (ticket.tableGroupId().equals(tableGroupId) && ticket.kind() == kind
            && ticket.ownerInstance().equals(ownerInstance)
            && ticket.ownerEpoch() == ownerEpoch && ticket.profileFingerprint().equals(state.profileFingerprint())) {
          return CompletableFuture.completedFuture(ticket);
        }
        if (state.ownerInstance().filter(ownerInstance::equals).isEmpty()
            || state.ownerEpoch() != ownerEpoch) {
          return CompletableFuture.failedFuture(
              new IllegalStateException("backup ticket ID is already bound"));
        }
        BackupWriterTicket rebound;
        CommitState replacement;
        try {
          rebound = reboundTicket(state, ticket, tableGroupId, ownerInstance, ownerEpoch, kind);
          replacement = state.rebindSelectedPublicationWriter(rebound);
        } catch (IllegalArgumentException | IllegalStateException | ArithmeticException invalid) {
          return CompletableFuture.failedFuture(invalid);
        }
        return control.compareAndSet(observed, replacement, scope)
            .handle((updated, failure) -> new CasResult(updated, failure))
            .thenCompose(result -> resolveAcquire(rebound, scope, attempt, result));
      }
      if (state.ownerInstance().filter(ownerInstance::equals).isEmpty() || state.ownerEpoch() != ownerEpoch) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      long generation = state.formatVersion() < CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
          ? 1 : state.backupFenceGeneration();
      BackupWriterTicket ticket = new BackupWriterTicket(ticketId, tableGroupId,
          state.profileFingerprint(), generation,
          ownerInstance, ownerEpoch, kind);
      final CommitState replacement;
      try {
        replacement = state.admitBackupWriter(ticket);
      } catch (IllegalStateException fenced) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE, fenced));
      } catch (IllegalArgumentException | ArithmeticException rejected) {
        return CompletableFuture.failedFuture(rejected);
      }
      return control.compareAndSet(observed, replacement, scope)
          .handle((updated, failure) -> new CasResult(updated, failure))
          .thenCompose(result -> resolveAcquire(ticket, scope, attempt, result));
    });
  }

  private CompletableFuture<BackupWriterTicket> resolveAcquire(BackupWriterTicket ticket,
      RequestScope scope, int attempt, CasResult result) {
    if (Boolean.TRUE.equals(result.updated())) return CompletableFuture.completedFuture(ticket);
    return control.read(scope).thenCompose(found -> {
      if (found.isEmpty()) return unknown();
      var current = found.orElseThrow().state();
      var persisted = current.backupWriterTickets().stream()
          .filter(candidate -> candidate.ticketId().equals(ticket.ticketId())).findFirst();
      if (persisted.isPresent()) {
        return persisted.orElseThrow().equals(ticket)
            ? CompletableFuture.completedFuture(ticket)
            : CompletableFuture.failedFuture(new IllegalStateException("backup ticket ID is already bound"));
      }
      if (result.failure() != null && !isRetryable(result.failure())) {
        return CompletableFuture.failedFuture(CompletionFailures.unwrapCompletion(result.failure()));
      }
      return acquire(ticket.ticketId(), ticket.tableGroupId(), ticket.kind(), ticket.ownerInstance(),
          ticket.ownerEpoch(), scope, attempt + 1);
    });
  }

  /** Release is idempotent and succeeds only after a strong read confirms absence. */
  public CompletableFuture<Void> release(BackupWriterTicket ticket, RequestScope scope) {
    Objects.requireNonNull(ticket, "ticket");
    Objects.requireNonNull(scope, "scope");
    return release(ticket, scope, 0);
  }

  private CompletableFuture<Void> release(BackupWriterTicket ticket, RequestScope scope, int attempt) {
    if (attempt >= MAX_CAS_ATTEMPTS) return unknown();
    return control.read(scope).thenCompose(found -> {
      if (found.isEmpty()) return unknown();
      ControlSnapshot observed = found.orElseThrow();
      var persisted = observed.state().backupWriterTickets().stream()
          .filter(candidate -> candidate.ticketId().equals(ticket.ticketId())).findFirst();
      if (persisted.isEmpty()) return CompletableFuture.completedFuture(null);
      if (!persisted.orElseThrow().equals(ticket)) {
        return CompletableFuture.failedFuture(new IllegalStateException("backup ticket identity differs"));
      }
      CommitState replacement;
      try {
        replacement = observed.state().releaseBackupWriter(ticket.ticketId());
      } catch (IllegalArgumentException | IllegalStateException | ArithmeticException failure) {
        return CompletableFuture.failedFuture(failure);
      }
      return control.compareAndSet(observed, replacement, scope)
          .handle((updated, failure) -> new CasResult(updated, failure))
          .thenCompose(result -> {
            if (Boolean.TRUE.equals(result.updated())) return CompletableFuture.completedFuture(null);
            if (result.failure() != null && !isRetryable(result.failure())) {
              return CompletableFuture.failedFuture(CompletionFailures.unwrapCompletion(result.failure()));
            }
            return release(ticket, scope, attempt + 1);
          });
    });
  }

  /** Validates a ticket at a storage commit boundary; the ticket must still be outstanding. */
  public CompletableFuture<Boolean> isAdmitted(BackupWriterTicket ticket, RequestScope scope) {
    Objects.requireNonNull(ticket, "ticket");
    Objects.requireNonNull(scope, "scope");
    if (control.tableGroupId().filter(ticket.tableGroupId()::equals).isEmpty()) {
      return CompletableFuture.completedFuture(false);
    }
    return control.read(scope).thenApply(found -> found.filter(snapshot -> {
      CommitState state = snapshot.state();
      boolean ticketGenerationCurrent = ticket.generation() == state.backupFenceGeneration();
      boolean ticketWasAdmittedBeforeFreeze = state.backupMaintenanceFence()
          .filter(fence -> fence.phase() != BackupMaintenanceFence.Phase.ABORTED
              && fence.generation() == state.backupFenceGeneration()
              && fence.generation() > 0
              && ticket.generation() == fence.generation() - 1)
          .isPresent();
      return state.profileFingerprint().equals(ticket.profileFingerprint())
          && (ticketGenerationCurrent || ticketWasAdmittedBeforeFreeze)
          && state.ownerInstance().filter(ticket.ownerInstance()::equals).isPresent()
          && state.ownerEpoch() == ticket.ownerEpoch()
          && state.backupWriterTickets().contains(ticket);
    }).isPresent());
  }

  private static boolean isRetryable(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    return cause instanceof BackendFailure backend && switch (backend.category()) {
      case TIMEOUT, CANCELLED, UNAVAILABLE, UNKNOWN -> true;
      default -> false;
    };
  }

  private static <T> CompletableFuture<T> unknown() {
    return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
  }

  private record CasResult(Boolean updated, Throwable failure) {}
}
