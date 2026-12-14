package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.MutationOperationEnvelope;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.lease.LeaseExpiryStepCommand;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Processes one internal expiry step on the same fenced mutation lane as user writes. */
public final class LeaseExpiryStepOwnerProcessor implements MutationForwardReceiver.MutationProcessor {
  private final String tableGroup;
  private final Supplier<Optional<CommitOwnerService.OwnerToken>> owner;
  private final BudgetManager budgets;
  private final BudgetManager.Reservation reservation;
  private final LeaseExpiryStepExecutor executor;
  private final CommitOutcomeResolver outcomes;
  private final InvocationService invocations;
  private final LeaseOwnerRejectionRecorder rejections;
  private final CommitDiagnostic diagnostic;

  public LeaseExpiryStepOwnerProcessor(String tableGroup,
      Supplier<Optional<CommitOwnerService.OwnerToken>> owner,
      BudgetManager budgets, BudgetManager.Reservation reservation,
      LeaseExpiryStepExecutor executor, CommitOutcomeResolver outcomes,
      InvocationService invocations, Clock clock) {
    this(tableGroup, owner, budgets, reservation, executor, outcomes, invocations, clock,
        CommitDiagnostic.disabledSink());
  }

  LeaseExpiryStepOwnerProcessor(String tableGroup,
      Supplier<Optional<CommitOwnerService.OwnerToken>> owner,
      BudgetManager budgets, BudgetManager.Reservation reservation,
      LeaseExpiryStepExecutor executor, CommitOutcomeResolver outcomes,
      InvocationService invocations, Clock clock, Consumer<String> diagnostic) {
    this.tableGroup = Objects.requireNonNull(tableGroup, "tableGroup");
    this.owner = Objects.requireNonNull(owner, "owner");
    this.budgets = Objects.requireNonNull(budgets, "budgets");
    this.reservation = Objects.requireNonNull(reservation, "reservation");
    this.executor = Objects.requireNonNull(executor, "executor");
    this.outcomes = Objects.requireNonNull(outcomes, "outcomes");
    this.invocations = Objects.requireNonNull(invocations, "invocations");
    this.rejections = new LeaseOwnerRejectionRecorder(outcomes,
        this.invocations, owner,
        Objects.requireNonNull(clock, "clock"));
    this.diagnostic = CommitDiagnostic.from(diagnostic);
    if (tableGroup.isBlank()) throw new IllegalArgumentException("table group is required");
  }

  @Override
  public CompletableFuture<OwnerForwarding.Reply> resolveStale(MutationForwardRequest request,
      InvocationBinding binding, MutationForwardReceiver.VerifiedAuthorization authorization,
      RequestScope scope) {
    return outcomes.resolve(binding, scope).thenCompose(resolution -> {
      if (resolution.state() != CommitOutcomeResolver.State.NOT_SELECTED) {
        return unknown("processor-stale-outcome-unresolved", BackendFailure.Category.UNAVAILABLE);
      }
      return invocations.transition(binding, binding.notSelected(
          resolution.notSelectedProof().orElseThrow()), scope)
          .<OwnerForwarding.Reply>thenApply(stored -> stored.state() == InvocationBinding.State.NOT_SELECTED
              ? new OwnerForwarding.Rejected(BackendFailure.Category.UNAVAILABLE)
              : new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE));
    }).exceptionally(failure -> new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE));
  }

  @Override
  public CompletableFuture<OwnerForwarding.Reply> process(MutationForwardRequest request,
      InvocationBinding binding, MutationForwardReceiver.VerifiedAuthorization authorization,
      RequestScope scope) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(authorization, "authorization");
    Objects.requireNonNull(scope, "scope");
    diagnostic.record("processor-enter");
    AuthorizedBackendIdentity identity = authorization.identity();
    Optional<CommitOwnerService.OwnerToken> currentOwner = owner.get();
    if (currentOwner.isEmpty()) return unknown("processor-owner-not-active", BackendFailure.Category.UNAVAILABLE);
    CommitOwnerService.OwnerToken activeOwner = currentOwner.orElseThrow();
    if (!tableGroup.equals(request.tableGroupId())
        || request.expectedOwnerEpoch() != activeOwner.epoch()
        || !request.invocationId().equals(binding.invocationId())
        || !request.requestDigest().equals(binding.requestDigest())
        || !request.authorizationScopeDigest().equals(binding.authorizationScopeDigest())
        || !identity.scope().tableGroupId().equals(tableGroup)
        || !identity.allowedTableGroupIds().contains(tableGroup)) {
      return unknown("processor-request-or-owner-mismatch", BackendFailure.Category.PERMISSION);
    }
    if (scope.isClosed() || scope.isDeadlineExceeded()) {
      return unknown("processor-scope-closed", scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED);
    }
    final LeaseExpiryStepCommand command;
    try {
      command = LeaseExpiryStepCommand.decode(ByteKey.copyOf(
          MutationOperationEnvelope.leaseExpiryStepBytes(request.operationBytes())));
    } catch (IllegalArgumentException malformed) {
      return unknown("processor-command-malformed", BackendFailure.Category.UNKNOWN);
    }
    if (binding.state() == InvocationBinding.State.SELECTED
        || binding.state() == InvocationBinding.State.SEALED) {
      diagnostic.record("processor-resolve-selected-invocation");
      return outcomes.resolve(binding, scope).handle((resolution, failure) ->
          {
            boolean finalized = failure == null
                && resolution.state() == CommitOutcomeResolver.State.SELECTED_FINALIZED;
            diagnostic.record(finalized ? "processor-selected-receipt"
                : "processor-selected-outcome-unresolved");
            return finalized ? receipt(request) : unknownReply(failure);
          });
    }
    if (binding.state() == InvocationBinding.State.NO_CHANGES) {
      diagnostic.record("processor-no-change-receipt");
      return CompletableFuture.completedFuture(receipt(request));
    }
    if (binding.state() == InvocationBinding.State.NOT_SELECTED
        || binding.state() == InvocationBinding.State.WINDOW_CLOSED) {
      diagnostic.record("processor-known-rejection:" + binding.state());
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Rejected(BackendFailure.Category.UNAVAILABLE));
    }
    if (binding.state() != InvocationBinding.State.PREPARING) {
      return unknown("processor-unexpected-binding-state:" + binding.state(),
          BackendFailure.Category.UNKNOWN);
    }
    final BudgetManager.Account account;
    try {
      account = budgets.admitReserved(tableGroup, scope, reservation,
          new BudgetManager.ReadLimits(20_000, 64L << 20, 64, 64, 20_000));
    } catch (BackendFailure failure) {
      return unknown("processor-budget-admission", failure.category());
    }
    diagnostic.record("processor-executor-dispatch");
    return executor.executeNew(command, binding, activeOwner, identity,
        authorization.publicationProof(), scope, account)
        .handle((invocation, failure) -> handleOutcome(request, binding, invocation, failure, scope))
        .thenCompose(result -> result);
  }

  private CompletableFuture<OwnerForwarding.Reply> handleOutcome(MutationForwardRequest request,
      InvocationBinding binding, InvocationId invocation, Throwable failure, RequestScope scope) {
    if (failure == null) {
      boolean matches = request.invocationId().equals(invocation);
      diagnostic.record(matches ? "processor-executor-receipt" : "processor-receipt-id-mismatch");
      return CompletableFuture.completedFuture(matches
          ? receipt(request) : new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
    }
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    BackendFailure.Category category = cause instanceof BackendFailure backend
        ? backend.category() : BackendFailure.Category.UNAVAILABLE;
    diagnostic.record("processor-executor-failure:" + category + ":"
        + cause.getClass().getSimpleName() + "@" + failureOrigin(cause));
    if (Boolean.getBoolean("etcdhbase.m4.debug.failures")) {
      System.err.println("[M4 diagnostic] Lease expiry step owner failure: " + cause.getClass().getName());
      cause.printStackTrace(System.err);
    }
    return rejections.persist(binding, scope).handle((persisted, persistFailure) -> {
      if (persistFailure != null) {
        Throwable persistCause = CompletionFailures.unwrapCompletion(persistFailure);
        diagnostic.record("processor-rejection-persist-failed:" + persistCause.getClass().getSimpleName());
        return (OwnerForwarding.Reply) unknownReply(cause);
      }
      diagnostic.record(Boolean.TRUE.equals(persisted)
          ? "processor-known-rejection-persisted:" + category
          : "processor-rejection-not-proven:" + category);
      return Boolean.TRUE.equals(persisted)
          ? new OwnerForwarding.Rejected(category)
          : new OwnerForwarding.Unknown(category);
    });
  }

  private static OwnerForwarding.Completed receipt(MutationForwardRequest request) {
    return new OwnerForwarding.Completed(request.invocationId().bytes());
  }

  private CompletableFuture<OwnerForwarding.Reply> unknown(String stage, BackendFailure.Category category) {
    diagnostic.record(stage + ":" + category);
    return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(category));
  }

  private static String failureOrigin(Throwable failure) {
    for (StackTraceElement frame : failure.getStackTrace()) {
      if (frame.getClassName().startsWith("io.etcdhbase.")) {
        String className = frame.getClassName();
        int packageSeparator = className.lastIndexOf('.');
        String simpleName = packageSeparator < 0 ? className : className.substring(packageSeparator + 1);
        return simpleName + "." + frame.getMethodName() + ":" + frame.getLineNumber();
      }
    }
    return "unknown-origin";
  }

  private static OwnerForwarding.Unknown unknownReply(Throwable failure) {
    if (failure == null) return new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN);
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    if (cause instanceof BackendFailure backend) return new OwnerForwarding.Unknown(backend.category());
    if (cause instanceof CancellationException) {
      return new OwnerForwarding.Unknown(BackendFailure.Category.CANCELLED);
    }
    return new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN);
  }
}
