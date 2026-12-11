package io.etcdhbase.core.commit;

import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Predicate;

/** Runs one async writer, using a durable ticket whenever the control format supports it. */
public final class BackupWriterTicketWork {
  private static final Duration RELEASE_TIMEOUT = Duration.ofSeconds(5);

  private BackupWriterTicketWork() {}

  /** Returns the same durable admission identity for every retry of an invocation. */
  public static UUID ticketIdForInvocation(InvocationId invocationId) {
    Objects.requireNonNull(invocationId, "invocationId");
    return UUID.nameUUIDFromBytes(("etcdhbase:commit-invocation:" + invocationId.value())
        .getBytes(StandardCharsets.UTF_8));
  }

  public static <T> CompletableFuture<T> run(CommitControlStore control, String tableGroupId,
      CommitOwnerService.OwnerToken owner, BackupWriterTicket.Kind kind, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation) {
    return run(control, tableGroupId, owner, kind, UUID.randomUUID(), parent, operation);
  }

  /** Uses a stable ID when supported; legacy controls retain their existing writer behavior. */
  public static <T> CompletableFuture<T> run(CommitControlStore control, String tableGroupId,
      CommitOwnerService.OwnerToken owner, BackupWriterTicket.Kind kind, UUID ticketId,
      RequestScope parent, Function<RequestScope, CompletableFuture<T>> operation) {
    return run(control, tableGroupId, owner, kind, ticketId, parent, operation, ignored -> true);
  }

  /** Runs legacy workers until the control format can durably admit J57.2 writer tickets. */
  public static <T> CompletableFuture<T> runForWorker(CommitControlStore control,
      String tableGroupId, CommitOwnerService.OwnerToken owner, BackupWriterTicket.Kind kind,
      UUID ticketId, RequestScope parent, Function<RequestScope, CompletableFuture<T>> operation) {
    Objects.requireNonNull(control, "control");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(owner, "owner");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(ticketId, "ticketId");
    Objects.requireNonNull(parent, "parent");
    Objects.requireNonNull(operation, "operation");
    if (parent.backupWriterTicket().isPresent()) {
      return run(control, tableGroupId, owner, kind, ticketId, parent, operation);
    }
    return control.read(parent).thenCompose(found -> {
      if (found.isEmpty()) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return runForObservedState(control, tableGroupId, owner, kind, ticketId,
          found.orElseThrow().state(), parent, operation, ignored -> true, true);
    });
  }

  /**
   * Uses a durable completion predicate when the result may describe work that remains selected.
   * A false predicate returns the observation while retaining its ticket for a stable retry.
   */
  public static <T> CompletableFuture<T> run(CommitControlStore control, String tableGroupId,
      CommitOwnerService.OwnerToken owner, BackupWriterTicket.Kind kind, UUID ticketId,
      RequestScope parent, Function<RequestScope, CompletableFuture<T>> operation,
      Predicate<? super T> releaseWhenComplete) {
    Objects.requireNonNull(control, "control");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(owner, "owner");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(ticketId, "ticketId");
    Objects.requireNonNull(parent, "parent");
    Objects.requireNonNull(operation, "operation");
    Objects.requireNonNull(releaseWhenComplete, "releaseWhenComplete");
    var existing = parent.backupWriterTicket();
    if (existing.isPresent()) {
      BackupWriterTicket ticket = existing.orElseThrow();
      if (!ticket.tableGroupId().equals(tableGroupId)) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return new BackupWriterTicketManager(control).isAdmitted(ticket, parent).thenCompose(admitted -> admitted
          ? invoke(operation, parent)
          : CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
    }
    return control.read(parent).thenCompose(found -> {
      if (found.isEmpty()) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return runForObservedState(control, tableGroupId, owner, kind, ticketId,
          found.orElseThrow().state(), parent, operation, releaseWhenComplete,
          kind == BackupWriterTicket.Kind.COMPACTION);
    });
  }

  private static <T> CompletableFuture<T> runForObservedState(CommitControlStore control,
      String tableGroupId, CommitOwnerService.OwnerToken owner, BackupWriterTicket.Kind kind,
      UUID ticketId, CommitState state, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation,
      Predicate<? super T> releaseWhenComplete, boolean allowLegacyWork) {
    if (control.tableGroupId().filter(tableGroupId::equals).isEmpty() || !owns(state, owner)) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    if (!supportsWriterTickets(state)) {
      return allowLegacyWork ? invoke(operation, parent)
          : CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    return runWithTicket(control, tableGroupId, owner, kind, ticketId, parent,
        operation, releaseWhenComplete);
  }

  private static <T> CompletableFuture<T> runWithTicket(CommitControlStore control,
      String tableGroupId, CommitOwnerService.OwnerToken owner, BackupWriterTicket.Kind kind,
      UUID ticketId, RequestScope parent, Function<RequestScope, CompletableFuture<T>> operation,
      Predicate<? super T> releaseWhenComplete) {
    var tickets = new BackupWriterTicketManager(control);
    return tickets.acquire(ticketId, tableGroupId, kind, owner.instance(), owner.epoch(), parent)
        .thenCompose(ticket -> {
          try {
            return runAdmitted(tickets, ticket, parent, operation, releaseWhenComplete);
          } catch (RuntimeException | Error setupFailure) {
            return releaseAfterSetupFailure(tickets, ticket, parent, setupFailure);
          }
        });
  }

  /** Carries a durable ticket for supported formats while preserving legacy writer behavior. */
  public static <T> CompletableFuture<T> runForCurrentOwner(CommitControlStore control,
      String tableGroupId, BackupWriterTicket.Kind kind, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation) {
    return runForCurrentOwner(control, tableGroupId, kind, UUID.randomUUID(), parent, operation);
  }

  /** Acquires by a stable caller ID before dispatching to a local or remote owner lane. */
  public static <T> CompletableFuture<T> runForCurrentOwner(CommitControlStore control,
      String tableGroupId, BackupWriterTicket.Kind kind, UUID ticketId, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation) {
    return runForCurrentOwner(control, tableGroupId, kind, ticketId, parent, operation,
        ignored -> true);
  }

  /** Uses a caller-owned completion predicate and stable ticket ID for unresolved selected work. */
  public static <T> CompletableFuture<T> runForCurrentOwner(CommitControlStore control,
      String tableGroupId, BackupWriterTicket.Kind kind, UUID ticketId, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation, Predicate<? super T> releaseWhenComplete) {
    Objects.requireNonNull(control, "control");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(ticketId, "ticketId");
    Objects.requireNonNull(parent, "parent");
    Objects.requireNonNull(operation, "operation");
    Objects.requireNonNull(releaseWhenComplete, "releaseWhenComplete");
    var inherited = parent.backupWriterTicket();
    if (inherited.isPresent()) {
      BackupWriterTicket ticket = inherited.orElseThrow();
      if (!ticket.tableGroupId().equals(tableGroupId)) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return new BackupWriterTicketManager(control).isAdmitted(ticket, parent).thenCompose(admitted ->
          admitted ? invoke(operation, parent)
              : CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
    }
    return control.read(parent).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      CommitState state = found.orElseThrow().state();
      if (!supportsWriterTickets(state)) {
        if (control.tableGroupId().filter(tableGroupId::equals).isEmpty()) {
          return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
        }
        return invoke(operation, parent);
      }
      if (state.ownerInstance().isEmpty()) return CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      CommitOwnerService.OwnerToken owner = new CommitOwnerService.OwnerToken(
          state.ownerInstance().orElseThrow(), state.ownerEpoch());
      return runForObservedState(control, tableGroupId, owner, kind, ticketId, state,
          parent, operation, releaseWhenComplete, false);
    });
  }

  /**
   * Resumes the durable invocation ticket with the writer kind admitted before publication
   * selection, rather than assigning recovery work a synthetic kind.
   */
  static <T> CompletableFuture<T> runForSelectedPublication(
      CommitControlStore control, String tableGroupId, InvocationId invocationId, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation,
      Predicate<? super T> releaseWhenComplete) {
    Objects.requireNonNull(control, "control");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(invocationId, "invocationId");
    Objects.requireNonNull(parent, "parent");
    Objects.requireNonNull(operation, "operation");
    Objects.requireNonNull(releaseWhenComplete, "releaseWhenComplete");
    if (control.tableGroupId().filter(tableGroupId::equals).isEmpty()) return unavailable();

    UUID ticketId = ticketIdForInvocation(invocationId);
    return control.read(parent).thenCompose(found -> {
      if (found.isEmpty()) return unavailable();
      CommitState state = found.orElseThrow().state();
      boolean selectedInvocation = state.publication()
          .filter(slot -> slot.invocationId().equals(invocationId)).isPresent();
      if (!selectedInvocation) return unavailable();
      if (!supportsWriterTickets(state)) {
        return parent.backupWriterTicket().isEmpty() ? invoke(operation, parent) : unavailable();
      }

      Optional<BackupWriterTicket> selectedTicket = state.backupWriterTickets().stream()
          .filter(candidate -> candidate.ticketId().equals(ticketId)).findFirst();
      if (selectedTicket.isEmpty()) return unavailable();
      BackupWriterTicket ticket = selectedTicket.orElseThrow();
      if (!ticket.tableGroupId().equals(tableGroupId)
          || !ticket.profileFingerprint().equals(state.profileFingerprint())) {
        return unavailable();
      }
      var inherited = parent.backupWriterTicket();
      if (inherited.isPresent()) {
        if (!ticket.equals(inherited.orElseThrow())) return unavailable();
        return new BackupWriterTicketManager(control).isAdmitted(ticket, parent)
            .thenCompose(admitted -> admitted ? invoke(operation, parent) : unavailable());
      }
      if (state.ownerInstance().isEmpty()) return unavailable();

      CommitOwnerService.OwnerToken owner = new CommitOwnerService.OwnerToken(
          state.ownerInstance().orElseThrow(), state.ownerEpoch());
      return runForObservedState(control, tableGroupId, owner, ticket.kind(), ticketId, state,
          parent, operation, releaseWhenComplete, false);
    });
  }

  private static boolean owns(CommitState state, CommitOwnerService.OwnerToken owner) {
    return state.ownerInstance().filter(owner.instance()::equals).isPresent()
        && state.ownerEpoch() == owner.epoch();
  }

  static boolean supportsWriterTickets(CommitState state) {
    return state.formatVersion() >= CommitState.EVENT_REGISTRY_FORMAT_VERSION
        && state.supportsAuthorizationBarrier()
        && state.supportsEventRevisionIndex()
        && state.eventRegistryNamespace().isPresent();
  }

  private static <T> CompletableFuture<T> invoke(Function<RequestScope, CompletableFuture<T>> operation,
      RequestScope scope) {
    try {
      var reference = new java.util.concurrent.atomic.AtomicReference<CompletableFuture<T>>();
      if (!scope.startIfOpen(() -> reference.set(operation.apply(scope)))) {
        return CompletableFuture.failedFuture(new BackendFailure(scope.isDeadlineExceeded()
            ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
      }
      CompletableFuture<T> result = reference.get();
      return result == null ? CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.UNKNOWN)) : result;
    } catch (RuntimeException | Error failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  private static <T> CompletableFuture<T> unavailable() {
    return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
  }

  private static <T> CompletableFuture<T> runAdmitted(BackupWriterTicketManager tickets,
      BackupWriterTicket ticket, RequestScope parent,
      Function<RequestScope, CompletableFuture<T>> operation, Predicate<? super T> releaseWhenComplete) {
    RequestScope child = parent.childWithTimeoutNanos(parent.remainingDeadlineNanos());
    child.attachBackupWriterTicket(ticket);
    CompletableFuture<Void> drained = CompletableFuture.allOf(
        child.cleanupOutcomeCompletion().toCompletableFuture(),
        child.physicalProducersCompletion().toCompletableFuture());
    RequestScope.ScopedCleanup registration = parent.registerScopedCleanup(
        () -> {
          if (parent.isCancelled()) child.cancel();
          else child.close();
        }, drained);
    CompletableFuture<T> work = invoke(operation, child);
    return work.handle((value, failure) -> new WorkResult<>(value, failure))
        .thenCompose(result -> {
          Throwable closeFailure = null;
          try {
            registration.close();
          } catch (Exception failure) {
            closeFailure = failure;
          }
          Throwable closeFailureFinal = closeFailure;
          return drained.handle((ignored, drainFailure) -> {
            if (drainFailure != null) throw new java.util.concurrent.CompletionException(
                CompletionFailures.unwrapCompletion(drainFailure));
            return null;
          }).thenCompose(ignored -> {
            Throwable failure = result.failure() == null ? null
                : CompletionFailures.unwrapCompletion(result.failure());
            if (closeFailureFinal != null) failure = combine(failure, closeFailureFinal);
            if (failure == null && !releaseWhenComplete.test(result.value())) {
              return CompletableFuture.completedFuture(result.value());
            }
            if (failure != null && !safeToRelease(failure)) {
              // A terminal request error does not prove the backend rejected an async mutation.
              // Keep the durable ticket so maintenance remains blocked until an operator can
              // establish that the old writer is fenced and its outcome is known.
              return CompletableFuture.failedFuture(failure);
            }
            Throwable finalFailure = failure;
            return releaseAfterDrain(tickets, ticket, parent).thenCompose(released -> finalFailure == null
                ? CompletableFuture.completedFuture(result.value())
                : CompletableFuture.failedFuture(finalFailure));
          });
        });
  }

  private static CompletableFuture<Void> releaseAfterDrain(BackupWriterTicketManager tickets,
      BackupWriterTicket ticket, RequestScope parent) {
    RequestScope cleanup = parent.forkWithTimeout(RELEASE_TIMEOUT);
    return tickets.release(ticket, cleanup).handle((released, releaseFailure) -> {
      cleanup.close();
      if (releaseFailure != null) throw new java.util.concurrent.CompletionException(
          CompletionFailures.unwrapCompletion(releaseFailure));
      return null;
    });
  }

  private static boolean safeToRelease(Throwable failure) {
    if (failure instanceof AuthSessionException auth) {
      return switch (auth.reason()) {
        case INVALID_CREDENTIALS, PERMISSION_DENIED, INVALID_TOKEN, RESOURCE_LIMIT -> true;
        case DEPENDENCY_UNAVAILABLE -> false;
      };
    }
    if (!(failure instanceof BackendFailure backend)) return false;
    return switch (backend.category()) {
      case AUTHENTICATION, INVALID_AUTH_TOKEN, PERMISSION, RESOURCE_LIMIT -> true;
      case UNAVAILABLE, TIMEOUT, CANCELLED, UNKNOWN -> false;
    };
  }

  private static <T> CompletableFuture<T> releaseAfterSetupFailure(BackupWriterTicketManager tickets,
      BackupWriterTicket ticket, RequestScope parent, Throwable setupFailure) {
    RequestScope cleanup;
    try {
      cleanup = parent.forkWithTimeout(RELEASE_TIMEOUT);
    } catch (RuntimeException | Error cleanupSetupFailure) {
      setupFailure.addSuppressed(cleanupSetupFailure);
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN,
          setupFailure));
    }
    return tickets.release(ticket, cleanup).handle((ignored, releaseFailure) -> {
      cleanup.close();
      if (releaseFailure != null) setupFailure.addSuppressed(
          CompletionFailures.unwrapCompletion(releaseFailure));
      if (setupFailure instanceof Error error) throw error;
      throw new java.util.concurrent.CompletionException(setupFailure);
    });
  }

  private static Throwable combine(Throwable primary, Throwable additional) {
    if (primary == null) return additional;
    if (additional != null && additional != primary) primary.addSuppressed(additional);
    return primary;
  }

  private record WorkResult<T>(T value, Throwable failure) {}
}
