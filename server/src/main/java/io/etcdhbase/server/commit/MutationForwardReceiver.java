package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketManager;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitAuthorizationProof;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.MutationOperationEnvelope;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** Revalidates a forwarded request at the owner before dispatching it to the commit kernel. */
public final class MutationForwardReceiver {
  private static final long MAX_LOCAL_TIMEOUT_NANOS = MutationForwardRequest.MAX_TIMEOUT_NANOS;

  public record VerifiedAuthorization(
      AuthorizedBackendIdentity identity, ByteKey authorizationScopeDigest,
      CommitAuthorizationProof publicationProof, Runnable retireUserIdentity) {
    /** Service-only authorization has no session identity to retire. */
    public VerifiedAuthorization(AuthorizedBackendIdentity identity, ByteKey authorizationScopeDigest,
        CommitAuthorizationProof publicationProof) {
      this(identity, authorizationScopeDigest, publicationProof, () -> { });
    }

    public VerifiedAuthorization {
      Objects.requireNonNull(identity, "identity");
      Objects.requireNonNull(authorizationScopeDigest, "authorizationScopeDigest");
      Objects.requireNonNull(publicationProof, "publicationProof");
      Objects.requireNonNull(retireUserIdentity, "retireUserIdentity");
      if (authorizationScopeDigest.length() != 32) {
        throw new IllegalArgumentException("authorization scope digest must be SHA-256");
      }
    }
  }

  @FunctionalInterface
  public interface AuthorizationResolver {
    /**
     * Authenticates the transport peer and resolves the opaque context reference. The peer value
     * must come from the authenticated channel, never from an untrusted request field.
     */
    CompletableFuture<VerifiedAuthorization> verifyAndResolve(
        String authenticatedPeerIdentity, MutationForwardRequest request,
        long expectedAuthorizationBarrierGeneration, RequestScope scope);
  }

  @FunctionalInterface
  public interface MutationProcessor {
    /**
     * Processes or resolves this durable invocation. Implementations must use the returned
     * binding and never allocate a second txnId for the same invocation. They may be invoked
     * before returning Rejected, but only when they can prove no mutation was dispatched for
     * the invocation.
     */
    CompletableFuture<OwnerForwarding.Reply> process(
        MutationForwardRequest request,
        InvocationBinding binding,
        VerifiedAuthorization authorization,
        RequestScope scope);

    default CompletableFuture<OwnerForwarding.Reply> resolveStale(
        MutationForwardRequest request, InvocationBinding binding,
        VerifiedAuthorization authorization, RequestScope scope) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE));
    }
  }

  private final CommitControlStore control;
  private final InvocationService invocations;
  private final AuthorizationResolver authorizations;
  private final MutationProcessor processor;
  private final Clock clock;
  private final BackupWriterTicketManager backupWriterTickets;
  private final CommitDiagnostic diagnostic;

  public MutationForwardReceiver(
      CommitControlStore control,
      InvocationService invocations,
      AuthorizationResolver authorizations,
      MutationProcessor processor) {
    this(control, invocations, authorizations, processor, Clock.systemUTC(),
        CommitDiagnostic.disabledSink());
  }

  MutationForwardReceiver(CommitControlStore control, InvocationService invocations,
      AuthorizationResolver authorizations, MutationProcessor processor, Consumer<String> diagnostic) {
    this(control, invocations, authorizations, processor, Clock.systemUTC(), diagnostic);
  }

  MutationForwardReceiver(
      CommitControlStore control,
      InvocationService invocations,
      AuthorizationResolver authorizations,
      MutationProcessor processor,
      Clock clock) {
    this(control, invocations, authorizations, processor, clock,
        CommitDiagnostic.disabledSink());
  }

  private MutationForwardReceiver(
      CommitControlStore control,
      InvocationService invocations,
      AuthorizationResolver authorizations,
      MutationProcessor processor,
      Clock clock,
      Consumer<String> diagnostic) {
    this.control = Objects.requireNonNull(control, "control");
    this.invocations = Objects.requireNonNull(invocations, "invocations");
    this.authorizations = Objects.requireNonNull(authorizations, "authorizations");
    this.processor = Objects.requireNonNull(processor, "processor");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.diagnostic = CommitDiagnostic.from(diagnostic);
    this.backupWriterTickets = new BackupWriterTicketManager(control);
  }

  CommitControlStore controlStore() { return control; }

  /** A returned Rejected reply guarantees no mutation was dispatched for this invocation. */
  public CompletableFuture<OwnerForwarding.Reply> receive(
      String authenticatedPeerIdentity, MutationForwardRequest request, RequestScope scope) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(scope, "scope");
    diagnostic.record("receiver-enter");
    long requestBudget = Math.min(request.remainingTimeoutNanos(), MAX_LOCAL_TIMEOUT_NANOS);
    RequestScope effectiveScope = scope.childWithTimeoutNanos(requestBudget);
    CompletableFuture<Void> producerDrain = CompletableFuture.allOf(
        effectiveScope.cleanupOutcomeCompletion().toCompletableFuture(),
        effectiveScope.physicalProducersCompletion().toCompletableFuture());
    CompletableFuture<Void> effectiveDrain = producerDrain;
    CompletableFuture<Void> receiverDrain = new CompletableFuture<>();
    RequestScope.ScopedCleanup parentRegistration = scope.registerScopedCleanup(
        () -> {
          if (scope.isCancelled()) effectiveScope.cancel();
          else effectiveScope.close();
        },
        receiverDrain);
    var ticketReference = new AtomicReference<BackupWriterTicket>();
    CompletableFuture<OwnerForwarding.Reply> execution;
    try {
      execution = receiveWithinScope(authenticatedPeerIdentity, request, effectiveScope, ticketReference);
    } catch (RuntimeException | Error failure) {
      try {
        closeScopeRegistration(parentRegistration);
      } catch (RuntimeException | Error cleanupFailure) {
        if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
      }
      finishReceiverDrain(effectiveDrain, receiverDrain, ticketReference.get(), scope, true);
      throw failure;
    }
    CompletableFuture<OwnerForwarding.Reply> receiverResponse = execution
        .handle((reply, failure) -> new ForwardResult(reply, failure))
        .thenApply(result -> {
          if (result.failure() != null) recordFailure("receiver-execution", result.failure());
          Throwable cleanupFailure = null;
          try {
            closeScopeRegistration(parentRegistration);
          } catch (RuntimeException | Error failure) {
            cleanupFailure = failure;
          }
          Throwable operationFailure = result.failure() == null ? null
              : CompletionFailures.unwrapCompletion(result.failure());
          boolean retainTicket = cleanupFailure != null
              || operationFailure != null && !safeToRelease(operationFailure)
              || result.reply() instanceof OwnerForwarding.Unknown unknown
                  && uncertain(unknown.category());
          finishReceiverDrain(effectiveDrain, receiverDrain, ticketReference.get(), scope,
              retainTicket);

          Throwable failure = combine(operationFailure, cleanupFailure);
          if (failure != null) {
            BackendFailure.Category failureCategory = category(failure);
            recordDiagnostic("receiver-final-unknown:" + failureCategory);
            return new OwnerForwarding.Unknown(failureCategory);
          }
          OwnerForwarding.Reply reply = Objects.requireNonNull(result.reply(), "owner returned no reply");
          if (diagnosticEnabled && reply instanceof OwnerForwarding.Unknown unknown) {
            recordDiagnostic("receiver-final-unknown:" + unknown.category());
          } else if (diagnosticEnabled) {
            recordDiagnostic("receiver-final-reply:" + reply.getClass().getSimpleName());
          }
          return reply;
        });
    // Keep receiver cleanup attached if the RPC cancels the response future it receives.
    return receiverResponse.thenApply(reply -> reply);
  }

  private void finishReceiverDrain(CompletableFuture<Void> effectiveDrain,
      CompletableFuture<Void> receiverDrain, BackupWriterTicket ticket, RequestScope scope,
      boolean retainTicket) {
    effectiveDrain.whenComplete((ignored, drainFailure) -> {
      if (drainFailure != null) {
        Throwable cause = CompletionFailures.unwrapCompletion(drainFailure);
        recordFailure("receiver-drain", cause);
        receiverDrain.completeExceptionally(cause);
        return;
      }
      if (retainTicket) {
        receiverDrain.complete(null);
        return;
      }
      CompletableFuture<Void> release;
      try {
        release = releaseTicket(ticket, scope);
      } catch (RuntimeException | Error failure) {
        recordFailure("receiver-ticket-release", failure);
        receiverDrain.completeExceptionally(failure);
        return;
      }
      release.whenComplete((released, releaseFailure) -> {
        if (releaseFailure == null) {
          receiverDrain.complete(null);
          return;
        }
        Throwable cause = CompletionFailures.unwrapCompletion(releaseFailure);
        recordFailure("receiver-ticket-release", cause);
        receiverDrain.completeExceptionally(cause);
      });
    });
  }

  private void finishTicketAfterDrain(ForwardResult result, Throwable closeFailure,
      CompletableFuture<Void> producerDrain,
      CompletableFuture<Void> ticketSettlement,
      AtomicReference<BackupWriterTicket> ticketReference, RequestScope scope) {
    producerDrain.handle((ignored, drainFailure) -> unwrapOrNull(drainFailure))
        .thenCompose(drainFailure -> settleAfterProducerDrain(result, closeFailure, drainFailure,
            ticketReference, scope))
        .whenComplete((ignored, failure) -> completeTicketSettlement(
            ticketSettlement, failure));
  }

  private Throwable closeParentScopeRegistration(RequestScope.ScopedCleanup registration) {
    try {
      closeScopeRegistration(registration);
      return null;
    } catch (RuntimeException | Error failure) {
      return failure;
    }
  }

  private CompletableFuture<Void> settleAfterProducerDrain(ForwardResult result,
      Throwable closeFailure, Throwable drainFailure,
      AtomicReference<BackupWriterTicket> ticketReference, RequestScope scope) {
    Throwable operationFailure = unwrapOrNull(result.failure());
    boolean unresolved = drainFailure != null || closeFailure != null
        || operationFailure != null && !safeToRelease(operationFailure)
        || result.reply() instanceof OwnerForwarding.Unknown unknown
            && uncertain(unknown.category());
    return releaseTicketIfResolved(unresolved, ticketReference.get(), scope)
        .whenComplete((ignored, releaseFailure) -> recordTicketReleaseFailure(releaseFailure));
  }

  private CompletableFuture<Void> releaseTicketIfResolved(boolean unresolved,
      BackupWriterTicket ticket, RequestScope scope) {
    if (unresolved) return CompletableFuture.completedFuture(null);
    try {
      return releaseTicket(ticket, scope);
    } catch (RuntimeException | Error releaseStartFailure) {
      return CompletableFuture.failedFuture(releaseStartFailure);
    }
  }

  private OwnerForwarding.Reply projectRequestReply(ForwardResult result, Throwable closeFailure) {
    Throwable failure = unwrapOrNull(result.failure());
    failure = combine(failure, closeFailure);
    if (failure != null) {
      BackendFailure.Category failureCategory = category(failure);
      diagnostic.record("receiver-final-unknown:" + failureCategory);
      return new OwnerForwarding.Unknown(failureCategory);
    }
    OwnerForwarding.Reply reply = Objects.requireNonNull(result.reply(), "owner returned no reply");
    if (diagnostic.enabled() && reply instanceof OwnerForwarding.Unknown unknown) {
      diagnostic.record("receiver-final-unknown:" + unknown.category());
    } else if (diagnostic.enabled()) {
      diagnostic.record("receiver-final-reply:" + reply.getClass().getSimpleName());
    }
    return reply;
  }

  private void recordTicketReleaseFailure(Throwable releaseFailure) {
    if (releaseFailure != null) recordFailure("receiver-ticket-release", releaseFailure);
  }

  private static Throwable unwrapOrNull(Throwable failure) {
    return failure == null ? null : CompletionFailures.unwrapCompletion(failure);
  }

  private static void completeTicketSettlement(
      CompletableFuture<Void> ticketSettlement, Throwable failure) {
    if (failure == null) ticketSettlement.complete(null);
    else ticketSettlement.completeExceptionally(CompletionFailures.unwrapCompletion(failure));
  }

  private CompletableFuture<OwnerForwarding.Reply> receiveWithinScope(
      String authenticatedPeerIdentity, MutationForwardRequest request, RequestScope scope,
      AtomicReference<BackupWriterTicket> ticketReference) {
    if (!validPeerIdentity(authenticatedPeerIdentity)
        || request.hopCount() != MutationForwardRequest.MAX_HOPS) {
      diagnostic.record("receiver-peer-or-hop-rejected");
      return unknown(BackendFailure.Category.PERMISSION);
    }
    if (scope.isDeadlineExceeded() || scope.isClosed()) {
      diagnostic.record("receiver-scope-inactive");
      return unknown(scopeFailureCategory(scope));
    }
    diagnostic.record("receiver-control-read");
    return control.read(scope).handle((snapshot, failure) -> new ControlRead(snapshot, failure))
        .thenCompose(read -> {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            return unknown(scopeFailureCategory(scope));
          }
          if (read.failure() != null) {
            recordFailure("receiver-control-read", read.failure());
            return unknown(category(read.failure()));
          }
          if (read.snapshot().isEmpty()) {
            diagnostic.record("receiver-control-row-missing");
            return unknown(BackendFailure.Category.UNAVAILABLE);
          }
          CommitState state = read.snapshot().orElseThrow().state();
          if (!isCurrentOwner(state, request.expectedOwnerEpoch())
              || state.publication().isPresent()) {
            diagnostic.record(!isCurrentOwner(state, request.expectedOwnerEpoch())
                ? "receiver-owner-epoch-or-lease-rejected"
                : "receiver-publication-barrier-rejected");
            return unknown(BackendFailure.Category.UNAVAILABLE);
          }
          return authorizeAndBind(authenticatedPeerIdentity, request, scope, state, ticketReference);
        });
  }

  private CompletableFuture<OwnerForwarding.Reply> authorizeAndBind(
      String peerIdentity, MutationForwardRequest request, RequestScope scope, CommitState observed,
      AtomicReference<BackupWriterTicket> ticketReference) {
    CompletableFuture<VerifiedAuthorization> authorization;
    try {
      var authorizationReference = new AtomicReference<CompletableFuture<VerifiedAuthorization>>();
      if (!scope.startIfOpen(() -> authorizationReference.set(
          authorizations.verifyAndResolve(peerIdentity, request,
              observed.authorizationBarrierGeneration(), scope)))) {
        return unknown(scopeFailureCategory(scope));
      }
      authorization = authorizationReference.get();
    } catch (RuntimeException failure) {
      recordFailure("receiver-authorization-start", failure);
      return unknown(scope.isDeadlineExceeded() || scope.isClosed()
          ? scopeFailureCategory(scope) : category(failure));
    }
    if (authorization == null) {
      diagnostic.record("receiver-authorization-missing-future");
      return unknown(BackendFailure.Category.UNKNOWN);
    }
    return authorization.handle((verified, failure) -> new AuthorizationResult(verified, failure))
        .thenCompose(result -> {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            return unknown(scopeFailureCategory(scope));
          }
          if (result.failure() != null) {
            recordFailure("receiver-authorization-resolution", result.failure());
            return unknown(category(result.failure()));
          }
          if (!matchesAuthorization(request, result.authorization())
              || result.authorization().publicationProof().authorizationBarrierGeneration()
                  != observed.authorizationBarrierGeneration()) {
            diagnostic.record("receiver-authorization-mismatch");
            return unknown(BackendFailure.Category.PERMISSION);
          }
          diagnostic.record("receiver-authorization-verified");
          return acquireWriterTicket(request, scope, observed, ticketReference)
              .whenComplete((ignored, failure) -> {
                if (failure != null) recordFailure("receiver-writer-ticket", failure);
                else diagnostic.record("receiver-writer-ticket-admitted");
              })
              .thenCompose(ignored -> {
                InvocationBinding proposed = InvocationBinding.begin(
                    request.invocationId(), request.requestDigest(),
                    result.authorization().authorizationScopeDigest(), TransactionId.create(),
                    observed.ownerEpoch(), observed.publishedSequence(), observed.publishedRevision());
                return bindAndDispatch(request, scope, observed, result.authorization(), proposed);
              });
        });
  }

  private CompletableFuture<Void> acquireWriterTicket(MutationForwardRequest request,
      RequestScope scope, CommitState observed, AtomicReference<BackupWriterTicket> ticketReference) {
    if (observed.formatVersion() < CommitState.EVENT_REGISTRY_FORMAT_VERSION
        || !observed.supportsAuthorizationBarrier()) {
      // Older control formats cannot start J57 maintenance and remain a read-compatible legacy group.
      return CompletableFuture.completedFuture(null);
    }
    final MutationOperationEnvelope.Kind operationKind;
    try {
      operationKind = MutationOperationEnvelope.kind(request.operationBytes());
    } catch (IllegalArgumentException malformed) {
      return CompletableFuture.failedFuture(malformed);
    }
    BackupWriterTicket.Kind ticketKind = writerKind(operationKind);
    var inherited = scope.backupWriterTicket();
    if (inherited.isPresent()) {
      BackupWriterTicket ticket = inherited.orElseThrow();
      if (!ticket.tableGroupId().equals(request.tableGroupId()) || ticket.kind() != ticketKind
          || observed.ownerInstance().filter(ticket.ownerInstance()::equals).isEmpty()
          || ticket.ownerEpoch() != observed.ownerEpoch()) {
        diagnostic.record("receiver-inherited-writer-ticket-owner-or-kind-mismatch");
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return backupWriterTickets.isAdmitted(ticket, scope).thenCompose(admitted -> {
        diagnostic.record(admitted ? "receiver-inherited-writer-ticket-admitted"
            : "receiver-inherited-writer-ticket-not-admitted");
        return admitted ? CompletableFuture.completedFuture(null)
            : CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      });
    }
    if (observed.ownerInstance().isEmpty()) {
      return unknown(BackendFailure.Category.UNAVAILABLE).thenApply(ignored -> null);
    }
    diagnostic.record("receiver-writer-ticket-acquire-start");
    return backupWriterTickets.acquire(
        BackupWriterTicketWork.ticketIdForInvocation(request.invocationId()), request.tableGroupId(),
        ticketKind,
        observed.ownerInstance().orElseThrow(), observed.ownerEpoch(), scope).thenCompose(ticket -> {
          ticketReference.set(ticket);
          scope.attachBackupWriterTicket(ticket);
          if (scope.isClosed() || scope.isDeadlineExceeded()) {
            return CompletableFuture.failedFuture(new BackendFailure(scopeFailureCategory(scope)));
          }
          return CompletableFuture.completedFuture(null);
        });
  }

  private CompletableFuture<Void> releaseTicket(BackupWriterTicket ticket, RequestScope scope) {
    if (ticket == null) return CompletableFuture.completedFuture(null);
    RequestScope cleanupScope = scope.forkWithTimeout(Duration.ofSeconds(5));
    return backupWriterTickets.release(ticket, cleanupScope)
        .whenComplete((ignored, failure) -> cleanupScope.close());
  }

  private static BackupWriterTicket.Kind writerKind(MutationOperationEnvelope.Kind kind) {
    return switch (kind) {
      case PUT, TRANSACTION, DELETE_RANGE -> BackupWriterTicket.Kind.OWNER_MUTATION;
      case LEASE_GRANT -> BackupWriterTicket.Kind.LEASE_GRANT;
      case LEASE_KEEP_ALIVE -> BackupWriterTicket.Kind.LEASE_RENEWAL;
      case LEASE_REVOKE -> BackupWriterTicket.Kind.LEASE_REVOCATION;
      case LEASE_EXPIRY_STEP -> BackupWriterTicket.Kind.LEASE_EXPIRY;
      case COMPACT -> throw new IllegalArgumentException("Compact is not a forwarded mutation");
    };
  }

  private static Throwable combine(Throwable primary, Throwable additional) {
    if (primary == null) return additional;
    if (additional != null && additional != primary) primary.addSuppressed(additional);
    return primary;
  }

  private static boolean safeToRelease(Throwable failure) {
    if (!(failure instanceof BackendFailure backend)) return false;
    return switch (backend.category()) {
      case AUTHENTICATION, INVALID_AUTH_TOKEN, PERMISSION, RESOURCE_LIMIT -> true;
      case UNAVAILABLE, TIMEOUT, CANCELLED, UNKNOWN -> false;
    };
  }

  private static boolean uncertain(BackendFailure.Category category) {
    return switch (category) {
      case UNAVAILABLE, TIMEOUT, CANCELLED, UNKNOWN -> true;
      case AUTHENTICATION, INVALID_AUTH_TOKEN, PERMISSION, RESOURCE_LIMIT -> false;
    };
  }

  private CompletableFuture<OwnerForwarding.Reply> bindAndDispatch(
      MutationForwardRequest request,
      RequestScope scope,
      CommitState observed,
      VerifiedAuthorization authorization,
      InvocationBinding proposed) {
    CompletableFuture<InvocationBinding> bound;
    try {
      var bindingReference = new AtomicReference<CompletableFuture<InvocationBinding>>();
      if (!scope.startIfOpen(() -> bindingReference.set(invocations.bindOrJoin(proposed, scope)))) {
        return unknown(scopeFailureCategory(scope));
      }
      bound = bindingReference.get();
    } catch (RuntimeException failure) {
      recordFailure("receiver-invocation-bind-start", failure);
      return unknown(scope.isDeadlineExceeded() || scope.isClosed()
          ? scopeFailureCategory(scope) : category(failure));
    }
    if (bound == null) {
      diagnostic.record("receiver-invocation-bind-missing-future");
      return unknown(BackendFailure.Category.UNKNOWN);
    }
    diagnostic.record("receiver-invocation-bind-start");
    return bound.handle((binding, failure) -> new BindingResult(binding, failure))
        .thenCompose(result -> {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            return unknown(scopeFailureCategory(scope));
          }
          if (result.failure() != null) {
            recordFailure("receiver-invocation-bind", result.failure());
            return unknown(category(result.failure()));
          }
          if (diagnostic.enabled()) {
            diagnostic.record("receiver-invocation-binding:" + result.binding().state());
          }
          return verifyOwnerBeforeDispatch(request, scope, observed, authorization, result.binding());
        });
  }

  private static boolean bindingBelongsToObservedAttempt(
      InvocationBinding binding, CommitState observed) {
    if (binding.state() != InvocationBinding.State.PREPARING) {
      return true;
    }
    // A SEALED invocation may already have been selected and archived before its reply was lost.
    // Let the operation processor resolve that durable outcome; it must not prepare the old base
    // again. Only PREPARING bindings can still be dispatched as new work under the observed base.
    return binding.preparedOwnerEpoch() == observed.ownerEpoch()
        && binding.baseSequence() == observed.publishedSequence()
        && binding.baseRevision() == observed.publishedRevision();
  }

  private CompletableFuture<OwnerForwarding.Reply> verifyOwnerBeforeDispatch(
      MutationForwardRequest request,
      RequestScope scope,
      CommitState observed,
      VerifiedAuthorization authorization,
      InvocationBinding binding) {
    return control.read(scope).handle((snapshot, failure) -> new ControlRead(snapshot, failure))
        .thenCompose(read -> {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            return unknown(scopeFailureCategory(scope));
          }
          if (read.failure() != null) {
            recordFailure("receiver-pre-dispatch-control-read", read.failure());
            return unknown(category(read.failure()));
          }
          if (read.snapshot().isEmpty()) {
            diagnostic.record("receiver-pre-dispatch-control-row-missing");
            return unknown(BackendFailure.Category.UNAVAILABLE);
          }
          CommitState current = read.snapshot().orElseThrow().state();
          if (!isCurrentOwner(current, request.expectedOwnerEpoch())
              || !current.ownerInstance().equals(observed.ownerInstance())
              || current.publication().isPresent()
              || current.publishedSequence() != observed.publishedSequence()
              || current.publishedRevision() != observed.publishedRevision()) {
            diagnostic.record("receiver-pre-dispatch-owner-or-base-changed");
            return unknown(BackendFailure.Category.UNAVAILABLE);
          }
          // Only PREPARING work can still be dispatched as a new mutation. A non-preparing
          // invocation may already have a durable selected outcome that its processor must resolve.
          if (binding.state() == InvocationBinding.State.PREPARING
              && authorization.publicationProof().authorizationBarrierGeneration()
                  != current.authorizationBarrierGeneration()) {
            diagnostic.record("receiver-pre-dispatch-auth-barrier-changed");
            return unknown(BackendFailure.Category.PERMISSION);
          }
          diagnostic.record("receiver-processor-dispatch");
          var processingReference = new AtomicReference<CompletableFuture<OwnerForwarding.Reply>>();
          try {
            if (!scope.startIfOpen(() -> processingReference.set(
                bindingBelongsToObservedAttempt(binding, observed)
                    ? processor.process(request, binding, authorization, scope)
                    : processor.resolveStale(request, binding, authorization, scope)))) {
              return unknown(scopeFailureCategory(scope));
            }
          } catch (RuntimeException failure) {
            return unknown(scope.isDeadlineExceeded() || scope.isClosed()
                ? scopeFailureCategory(scope) : category(failure));
          }
          CompletableFuture<OwnerForwarding.Reply> processing = processingReference.get();
          if (processing == null) {
            diagnostic.record("receiver-processor-missing-future");
            return unknown(BackendFailure.Category.UNKNOWN);
          }
          return processing.whenComplete((reply, failure) -> {
            if (failure != null) recordFailure("receiver-processor", failure);
            else if (diagnostic.enabled() && reply instanceof OwnerForwarding.Unknown unknown) {
              diagnostic.record("receiver-processor-unknown:" + unknown.category());
            } else if (diagnostic.enabled()) {
              diagnostic.record("receiver-processor-reply:" + reply.getClass().getSimpleName());
            }
          });
        });
  }

  private boolean isCurrentOwner(CommitState state, long expectedEpoch) {
    return state.ownerInstance().isPresent() && state.ownerEpoch() == expectedEpoch
        && !state.ownerLeaseExpired(clock.millis());
  }

  private static boolean matchesAuthorization(
      MutationForwardRequest request, VerifiedAuthorization verified) {
    if (verified == null) return false;
    AuthorizedBackendIdentity identity = verified.identity();
    // The reference belongs to the caller's process-local auth context. A receiving replica
    // resolves it through its trusted peer/provider boundary; comparing it with this process's
    // local reference would reject the same authorized identity on every other replica.
    return identity.scope().tableGroupId().equals(request.tableGroupId())
        && identity.allowedTableGroupIds().contains(request.tableGroupId())
        && verified.authorizationScopeDigest().equals(request.authorizationScopeDigest());
  }

  private static boolean validPeerIdentity(String identity) {
    return identity != null && !identity.isBlank() && identity.length() <= 512
        && identity.codePoints().noneMatch(Character::isISOControl);
  }

  private CompletableFuture<OwnerForwarding.Reply> unknown(BackendFailure.Category category) {
    diagnostic.record("receiver-unknown:" + category);
    return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(category));
  }

  private void recordFailure(String stage, Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    diagnostic.record(stage + "-failure:" + category(cause) + ":"
        + cause.getClass().getSimpleName());
  }

  private static void closeScopeRegistration(RequestScope.ScopedCleanup registration) {
    try {
      registration.close();
    } catch (Exception failure) {
      throw new IllegalStateException("failed to close forwarded request scope", failure);
    }
  }

  private static BackendFailure.Category scopeFailureCategory(RequestScope scope) {
    return scope.isDeadlineExceeded()
        ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED;
  }

  private static BackendFailure.Category category(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    return cause instanceof BackendFailure backend
        ? backend.category() : BackendFailure.Category.UNKNOWN;
  }

  private record ControlRead(Optional<ControlSnapshot> snapshot, Throwable failure) {}
  private record ForwardResult(OwnerForwarding.Reply reply, Throwable failure) {}
  private record AuthorizationResult(VerifiedAuthorization authorization, Throwable failure) {}
  private record BindingResult(InvocationBinding binding, Throwable failure) {}
}
