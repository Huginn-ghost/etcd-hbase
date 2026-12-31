package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketManager;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitFinalizer;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationRepository;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Resumes the selected control-row publication before a background writer retries its next cycle. */
final class SelectedPublicationRecovery {
  private static final Logger LOG = LoggerFactory.getLogger(SelectedPublicationRecovery.class);

  private SelectedPublicationRecovery() {}

  static CompletableFuture<Void> resumeIfPending(CommitControlStore control,
      InvocationRepository invocations, CommitFinalizer finalizer,
      CommitOwnerService.OwnerToken owner, Clock clock, RequestScope scope) {
    return resumeIfPending(control, invocations, finalizer, owner, clock, scope,
        BackupWriterTicket.Kind.EVENT_BACKFILL, BackupWriterTicketGuard.EVENT_HISTORY_BACKFILL_WORKER);
  }

  static CompletableFuture<Void> resumeIfPending(CommitControlStore control,
      InvocationRepository invocations, CommitFinalizer finalizer,
      CommitOwnerService.OwnerToken owner, Clock clock, RequestScope scope,
      BackupWriterTicket.Kind workerKind, String workerName) {
    return validateWorkerAdmission(control, owner, scope, workerKind, workerName).thenCompose(admitted ->
        admitted ? resumeFromControl(control, invocations, finalizer, owner, clock, scope)
            : rejected("worker_admission"));
  }

  private static CompletableFuture<Boolean> validateWorkerAdmission(
      CommitControlStore control, CommitOwnerService.OwnerToken owner, RequestScope scope,
      BackupWriterTicket.Kind workerKind, String workerName) {
    Optional<BackupWriterTicket> inherited = scope.backupWriterTicket();
    if (inherited.isEmpty()) return CompletableFuture.completedFuture(true);
    BackupWriterTicket ticket = inherited.orElseThrow();
    Optional<String> tableGroupId = control.tableGroupId();
    if (ticket.kind() != workerKind || tableGroupId.isEmpty()) {
      return CompletableFuture.completedFuture(false);
    }
    String tableGroup = tableGroupId.orElseThrow();
    UUID expectedTicketId = BackupWriterTicketGuard.workerTicketId(tableGroup, owner,
        workerKind, workerName);
    if (!ticket.ticketId().equals(expectedTicketId)
        || !ticket.tableGroupId().equals(tableGroup)) {
      return CompletableFuture.completedFuture(false);
    }
    return new BackupWriterTicketManager(control).isAdmitted(ticket, scope);
  }

  private static CompletableFuture<Void> resumeFromControl(CommitControlStore control,
      InvocationRepository invocations, CommitFinalizer finalizer,
      CommitOwnerService.OwnerToken owner, Clock clock, RequestScope scope) {
    return control.read(scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.failedFuture(
          new IllegalStateException("authoritative M2 control state is missing"));
      CommitState state = found.orElseThrow().state();
      if (state.publication().isEmpty()) return CompletableFuture.completedFuture(null);
      PublicationSlot slot = state.publication().orElseThrow();
      if (!activeOwner(state, slot, owner, clock)) return rejected("owner_fence");
      if (LOG.isDebugEnabled()) {
        UUID expected = BackupWriterTicketWork.ticketIdForInvocation(slot.invocationId());
        boolean present = state.backupWriterTickets().stream()
            .anyMatch(ticket -> ticket.ticketId().equals(expected));
        LOG.debug("selected publication recovery format_version={} ticket_present={}",
            state.formatVersion(), present);
      }
      return invocations.read(slot.invocationId(), scope).thenCompose(stored ->
          resumeBinding(control, finalizer, owner, slot, stored, scope));
    });
  }

  private static CompletableFuture<Void> resumeBinding(CommitControlStore control,
      CommitFinalizer finalizer, CommitOwnerService.OwnerToken owner, PublicationSlot slot,
      Optional<InvocationBinding> stored, RequestScope scope) {
    if (stored.isEmpty()) return CompletableFuture.failedFuture(
        new IllegalStateException("selected publication has no durable invocation binding"));
    InvocationBinding invocation = stored.orElseThrow();
    if (!matches(slot, invocation)) return CompletableFuture.failedFuture(
        new IllegalStateException("selected publication differs from its durable invocation binding"));
    var selected = new CommitOutcomeResolver.Resolution(CommitOutcomeResolver.State.SELECTED_PENDING,
        Optional.of(CommitDecision.from(slot)), Optional.empty());
    return finishWithInvocationTicket(finalizer, invocation, selected, scope)
        .whenComplete((result, failure) -> {
          if (failure == null) {
            LOG.debug("selected publication finalize state={}", result.state());
          } else if (unwrap(failure) instanceof BackendFailure backend) {
            LOG.debug("selected publication finalize failed backend_category={}", backend.category());
          } else {
            LOG.debug("selected publication finalize failed");
          }
        })
        .thenCompose(result -> verifyFinalized(control, owner, slot, result, scope));
  }

  private static CompletableFuture<CommitOutcomeResolver.Resolution> finishWithInvocationTicket(
      CommitFinalizer finalizer, InvocationBinding invocation,
      CommitOutcomeResolver.Resolution selected, RequestScope workerScope) {
    Optional<BackupWriterTicket> workerTicket = workerScope.backupWriterTicket();
    if (workerTicket.isEmpty()) return finalizer.finish(invocation, selected, workerScope);
    UUID invocationTicketId = BackupWriterTicketWork.ticketIdForInvocation(invocation.invocationId());
    if (workerTicket.orElseThrow().ticketId().equals(invocationTicketId)) return unavailable();
    return finishInDetachedScope(finalizer, invocation, selected, workerScope);
  }

  private static CompletableFuture<CommitOutcomeResolver.Resolution> finishInDetachedScope(
      CommitFinalizer finalizer, InvocationBinding invocation,
      CommitOutcomeResolver.Resolution selected, RequestScope workerScope) {
    AtomicReference<DetachedFinalization> detached = new AtomicReference<>();
    final boolean started;
    try {
      started = workerScope.startIfOpen(() -> detached.set(startDetachedFinalization(
          finalizer, invocation, selected, workerScope)));
    } catch (RuntimeException | Error failure) {
      return CompletableFuture.failedFuture(failure);
    }
    if (!started) {
      BackendFailure.Category category = workerScope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED;
      return CompletableFuture.failedFuture(new BackendFailure(category));
    }
    DetachedFinalization continuation = detached.get();
    if (continuation == null) return CompletableFuture.failedFuture(
        new BackendFailure(BackendFailure.Category.UNKNOWN));
    return settleDetachedFinalization(continuation);
  }

  private static DetachedFinalization startDetachedFinalization(CommitFinalizer finalizer,
      InvocationBinding invocation, CommitOutcomeResolver.Resolution selected,
      RequestScope workerScope) {
    // The invocation scope acquires its selected ticket. The worker scope still
    // owns cancellation and drain.
    RequestScope invocationScope = workerScope.forkWithTimeout(
        Duration.ofNanos(workerScope.remainingDeadlineNanos()));
    CompletableFuture<Void> drained = CompletableFuture.allOf(
        invocationScope.cleanupOutcomeCompletion().toCompletableFuture(),
        invocationScope.physicalProducersCompletion().toCompletableFuture());
    RequestScope.ScopedCleanup registration = workerScope.registerScopedCleanup(
        () -> closeInvocationScope(workerScope, invocationScope), drained);
    CompletableFuture<CommitOutcomeResolver.Resolution> work;
    try {
      work = Objects.requireNonNull(finalizer.finish(invocation, selected, invocationScope),
          "finalizer returned no completion");
    } catch (RuntimeException | Error failure) {
      work = CompletableFuture.failedFuture(failure);
    }
    return new DetachedFinalization(registration, drained, work);
  }

  private static void closeInvocationScope(RequestScope workerScope, RequestScope invocationScope) {
    if (workerScope.isCancelled()) invocationScope.cancel();
    else invocationScope.close();
  }

  private static CompletableFuture<CommitOutcomeResolver.Resolution> settleDetachedFinalization(
      DetachedFinalization continuation) {
    return continuation.work().handle((result, failure) -> {
      Throwable workFailure = unwrap(failure);
      Throwable registrationFailure = closeRegistration(continuation.registration());
      return new FinalizationResult(result, combine(workFailure, registrationFailure));
    }).thenCompose(result -> continuation.drained().handle((ignored, drainFailure) -> {
      Throwable failure = combine(result.failure(), unwrap(drainFailure));
      if (failure != null) {
        if (failure instanceof Error fatal) throw fatal;
        throw new CompletionException(failure);
      }
      return result.result();
    }));
  }

  private static Throwable closeRegistration(RequestScope.ScopedCleanup registration) {
    try {
      registration.close();
      return null;
    } catch (Exception | Error failure) {
      return failure;
    }
  }

  private static Throwable unwrap(Throwable failure) {
    return failure == null ? null : CompletionFailures.unwrapCompletionPreservingSuppressed(failure);
  }

  private static Throwable combine(Throwable primary, Throwable additional) {
    if (primary == null) return additional;
    if (additional != null && additional != primary) primary.addSuppressed(additional);
    return primary;
  }

  private static CompletableFuture<Void> rejected(String phase) {
    LOG.debug("selected publication recovery rejected phase={}", phase);
    return unavailable();
  }

  private static CompletableFuture<Void> verifyFinalized(CommitControlStore control,
      CommitOwnerService.OwnerToken owner, PublicationSlot selected,
      CommitOutcomeResolver.Resolution result, RequestScope scope) {
    CommitDecision expected = CommitDecision.from(selected);
    if (result.state() != CommitOutcomeResolver.State.SELECTED_FINALIZED
        || result.decision().filter(expected::equals).isEmpty()) {
      return rejected("finalizer_decision");
    }
    return control.read(scope).thenApply(found -> {
      CommitState state = found.orElseThrow(
          () -> new IllegalStateException("authoritative M2 control state disappeared")).state();
      boolean epochMatches = state.ownerEpoch() == owner.epoch();
      boolean instanceMatches = state.ownerInstance().filter(owner.instance()::equals).isPresent();
      boolean publicationPresent = state.publication().isPresent();
      boolean publishedSequenceReady = state.publishedSequence() >= selected.sequence();
      boolean finalizedSequenceReady = state.finalizedSequence() >= selected.sequence();
      boolean publishedRevisionReady = state.publishedRevision() >= selected.revision();
      boolean finalizedRevisionReady = state.finalizedRevision() >= selected.revision();
      if (!epochMatches || !instanceMatches || publicationPresent
          || !publishedSequenceReady || !finalizedSequenceReady
          || !publishedRevisionReady || !finalizedRevisionReady) {
        LOG.debug("selected publication recovery rejected phase=finalized_control"
                + " epoch_matches={} instance_matches={} publication_present={}"
                + " published_sequence_ok={} finalized_sequence_ok={}"
                + " published_revision_ok={} finalized_revision_ok={}",
            epochMatches, instanceMatches, publicationPresent, publishedSequenceReady,
            finalizedSequenceReady, publishedRevisionReady, finalizedRevisionReady);
        throw new java.util.concurrent.CompletionException(
            new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return null;
    });
  }

  private static boolean activeOwner(CommitState state, PublicationSlot slot,
      CommitOwnerService.OwnerToken owner, Clock clock) {
    return state.ownerEpoch() == owner.epoch()
        && state.ownerInstance().filter(owner.instance()::equals).isPresent()
        && !state.ownerLeaseExpired(clock.millis())
        && slot.ownerEpoch() == owner.epoch();
  }

  private static boolean matches(PublicationSlot slot, InvocationBinding invocation) {
    boolean recoverable = invocation.state() == InvocationBinding.State.SEALED
        || invocation.state() == InvocationBinding.State.SELECTED
        || invocation.state() == InvocationBinding.State.WINDOW_CLOSED;
    return recoverable && invocation.invocationId().equals(slot.invocationId())
        && invocation.transactionId().equals(slot.transactionId())
        && invocation.preparedOwnerEpoch() == slot.ownerEpoch()
        && invocation.baseSequence() == slot.baseSequence()
        && invocation.baseRevision() == slot.baseRevision()
        && invocation.manifestRoot().filter(slot.manifestRoot()::equals).isPresent();
  }

  private static <T> CompletableFuture<T> unavailable() {
    return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
  }

  private record DetachedFinalization(RequestScope.ScopedCleanup registration,
      CompletableFuture<Void> drained,
      CompletableFuture<CommitOutcomeResolver.Resolution> work) {}

  private record FinalizationResult(CommitOutcomeResolver.Resolution result, Throwable failure) {}
}
