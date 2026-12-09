package io.etcdhbase.server.commit;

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
import io.etcdhbase.core.request.RequestScope;
import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Resumes the selected control-row publication before a background writer retries its next cycle. */
final class SelectedPublicationRecovery {
  private SelectedPublicationRecovery() {}

  static CompletableFuture<Void> resumeIfPending(CommitControlStore control,
      InvocationRepository invocations, CommitFinalizer finalizer,
      CommitOwnerService.OwnerToken owner, Clock clock, RequestScope scope) {
    return control.read(scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.failedFuture(
          new IllegalStateException("authoritative M2 control state is missing"));
      CommitState state = found.orElseThrow().state();
      if (state.publication().isEmpty()) return CompletableFuture.completedFuture(null);
      PublicationSlot slot = state.publication().orElseThrow();
      if (!activeOwner(state, slot, owner, clock)) return unavailable();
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
    return finalizer.finish(invocation, selected, scope).thenCompose(result ->
        verifyFinalized(control, owner, slot, result, scope));
  }

  private static CompletableFuture<Void> verifyFinalized(CommitControlStore control,
      CommitOwnerService.OwnerToken owner, PublicationSlot selected,
      CommitOutcomeResolver.Resolution result, RequestScope scope) {
    CommitDecision expected = CommitDecision.from(selected);
    if (result.state() != CommitOutcomeResolver.State.SELECTED_FINALIZED
        || result.decision().filter(expected::equals).isEmpty()) {
      return unavailable();
    }
    return control.read(scope).thenApply(found -> {
      CommitState state = found.orElseThrow(
          () -> new IllegalStateException("authoritative M2 control state disappeared")).state();
      if (state.ownerEpoch() != owner.epoch()
          || state.ownerInstance().filter(owner.instance()::equals).isEmpty()
          || state.publication().isPresent()
          || state.publishedSequence() < selected.sequence()
          || state.finalizedSequence() < selected.sequence()
          || state.publishedRevision() < selected.revision()
          || state.finalizedRevision() < selected.revision()) {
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
}
