package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketManager;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.MutationOperationEnvelope;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;

/** Serializes forwarded mutations before the receiver captures and binds their logical base. */
public final class MutationOwnerLane {
  private static final long ENVELOPE_ALLOWANCE = 1024;

  private final String tableGroup;
  private final SerialMutationQueue queue;
  private final MutationForwardReceiver receiver;
  private final LongSupplier nanoTime;
  private final RequestMetrics metrics;

  public MutationOwnerLane(String tableGroup, SerialMutationQueue queue,
      MutationForwardReceiver receiver) {
    this(tableGroup, queue, receiver, System::nanoTime, new RequestMetrics());
  }

  public MutationOwnerLane(String tableGroup, SerialMutationQueue queue,
      MutationForwardReceiver receiver, RequestMetrics metrics) {
    this(tableGroup, queue, receiver, System::nanoTime, metrics);
  }

  MutationOwnerLane(String tableGroup, SerialMutationQueue queue,
      MutationForwardReceiver receiver, LongSupplier nanoTime) {
    this(tableGroup, queue, receiver, nanoTime, new RequestMetrics());
  }

  private MutationOwnerLane(String tableGroup, SerialMutationQueue queue,
      MutationForwardReceiver receiver, LongSupplier nanoTime, RequestMetrics metrics) {
    this.tableGroup = Objects.requireNonNull(tableGroup, "tableGroup");
    this.queue = Objects.requireNonNull(queue, "queue");
    this.receiver = Objects.requireNonNull(receiver, "receiver");
    this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    if (tableGroup.isBlank()) throw new IllegalArgumentException("table group is required");
  }

  /**
   * A completed reply contains only the original invocation ID; the caller resolves its durable
   * result separately under its own response budget. Queue lifecycle remains with the runtime.
   */
  public CompletableFuture<OwnerForwarding.Reply> receive(String peerIdentity,
      MutationForwardRequest request, RequestScope scope) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(scope, "scope");
    if (!tableGroup.equals(request.tableGroupId())) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.PERMISSION));
    }
    final MutationOperationEnvelope.Kind operationKind;
    try { operationKind = MutationOperationEnvelope.kind(request.operationBytes()); }
    catch (IllegalArgumentException malformed) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
    }
    if (operationKind == MutationOperationEnvelope.Kind.COMPACT) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.PERMISSION));
    }
    long entered = nanoTime.getAsLong();
    long bytes = ENVELOPE_ALLOWANCE + 8L * request.operationBytes().length()
        + 2L * request.authorizationContextReference().length() + 2L * tableGroup.length();
    boolean reserved = operationKind == MutationOperationEnvelope.Kind.LEASE_REVOKE
        || operationKind == MutationOperationEnvelope.Kind.LEASE_EXPIRY_STEP;
    BackupWriterTicket.Kind ticketKind = writerKind(operationKind);
    var ticketId = BackupWriterTicketWork.ticketIdForInvocation(request.invocationId());
    try {
      java.util.function.Function<RequestScope, CompletableFuture<OwnerForwarding.Reply>> work = serviceScope -> {
        long elapsed = nanoTime.getAsLong() - entered;
        if (operationKind == MutationOperationEnvelope.Kind.PUT) {
          metrics.recordPutStage(RequestMetrics.PutStage.QUEUE, Math.max(0, elapsed));
        } else if (operationKind == MutationOperationEnvelope.Kind.LEASE_KEEP_ALIVE) {
          metrics.recordLeaseRenewalStage(
              RequestMetrics.LeaseRenewalStage.QUEUE, Math.max(0, elapsed));
        } else if (operationKind == MutationOperationEnvelope.Kind.LEASE_REVOKE
            || operationKind == MutationOperationEnvelope.Kind.LEASE_EXPIRY_STEP) {
          metrics.recordLeaseRevocationStage(
              RequestMetrics.LeaseRevocationStage.QUEUE, Math.max(0, elapsed));
        } else if (operationKind != MutationOperationEnvelope.Kind.LEASE_GRANT) {
          metrics.recordTxnStage(RequestMetrics.TxnStage.QUEUE, Math.max(0, elapsed));
        }
        long remaining = elapsed < 0 || elapsed >= request.remainingTimeoutNanos()
            ? 0 : Math.min(request.remainingTimeoutNanos() - elapsed, serviceScope.remainingDeadlineNanos());
        if (remaining <= 0) {
          return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.TIMEOUT));
        }
        MutationForwardRequest delivered = new MutationForwardRequest(request.tableGroupId(),
            request.invocationId(), request.requestDigest(), request.authorizationScopeDigest(),
            request.authorizationContextReference(), request.expectedOwnerEpoch(), remaining,
            request.hopCount(), request.operationBytes());
        return BackupWriterTicketWork.runForCurrentOwner(receiver.controlStore(), tableGroup,
            ticketKind, ticketId,
            serviceScope,
            admitted -> receiver.receive(peerIdentity, delivered, admitted)
                .thenApply(reply -> validateReceipt(request, reply)),
            reply -> !(reply instanceof OwnerForwarding.Unknown unknown
                && uncertain(unknown.category())));
      };
      java.util.function.Function<RequestScope, CompletableFuture<OwnerForwarding.Reply>> enqueue =
          admitted -> {
            CompletableFuture<OwnerForwarding.Reply> submitted = reserved
                ? queue.submitReserved(bytes, admitted, work)
                : queue.submit(bytes, admitted, work);
            return submitted.handle((reply, failure) -> {
              if (failure == null) return reply;
              if (Boolean.getBoolean("etcdhbase.m4.debug.failures")) {
                Throwable cause = CompletionFailures.unwrapCompletion(failure);
                System.err.println("[M4 diagnostic] Mutation owner lane failure: " + cause.getClass().getName());
                cause.printStackTrace(System.err);
              }
              return new OwnerForwarding.Unknown(category(failure));
            });
          };
      return new BackupWriterTicketManager(receiver.controlStore())
          .mayEnterLocalQueue(ticketId, tableGroup, ticketKind,
              request.expectedOwnerEpoch(), scope)
          .thenCompose(admitted -> admitted
              ? enqueue.apply(scope)
              : CompletableFuture.completedFuture(
                  new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE)))
          .exceptionally(failure -> new OwnerForwarding.Unknown(category(failure)));
    } catch (RuntimeException failure) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(category(failure)));
    }
  }

  private static OwnerForwarding.Reply validateReceipt(
      MutationForwardRequest request, OwnerForwarding.Reply reply) {
    if (reply instanceof OwnerForwarding.Completed completed
        && (completed.operationResultSize() != 16
            || !Arrays.equals(completed.operationResult(), request.invocationId().bytes()))) {
      return new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN);
    }
    return Objects.requireNonNull(reply, "owner returned no reply");
  }

  private static BackupWriterTicket.Kind writerKind(MutationOperationEnvelope.Kind kind) {
    return switch (kind) {
      case PUT, TRANSACTION, DELETE_RANGE -> BackupWriterTicket.Kind.OWNER_MUTATION;
      case LEASE_GRANT -> BackupWriterTicket.Kind.LEASE_GRANT;
      case LEASE_KEEP_ALIVE -> BackupWriterTicket.Kind.LEASE_RENEWAL;
      case LEASE_REVOKE -> BackupWriterTicket.Kind.LEASE_REVOCATION;
      case LEASE_EXPIRY_STEP -> BackupWriterTicket.Kind.LEASE_EXPIRY;
      case COMPACT -> throw new IllegalArgumentException("Compact is not a mutation-lane operation");
    };
  }

  private static BackendFailure.Category category(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    if (cause instanceof BackendFailure backend) return backend.category();
    if (cause instanceof CancellationException) return BackendFailure.Category.CANCELLED;
    return BackendFailure.Category.UNKNOWN;
  }

  private static boolean uncertain(BackendFailure.Category category) {
    return switch (category) {
      case UNAVAILABLE, TIMEOUT, CANCELLED, UNKNOWN -> true;
      case AUTHENTICATION, INVALID_AUTH_TOKEN, PERMISSION, RESOURCE_LIMIT -> false;
    };
  }
}
