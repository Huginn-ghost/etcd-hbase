package io.etcdhbase.admin.backup;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Fences writers, drains the table group, verifies its closure and persists one cut. */
public final class BackupConsistentCutCoordinator {
  private static final Duration BLOCK_TIMEOUT = Duration.ofSeconds(5);
  private final BackupMaintenanceOperationStore operations;
  private final BackupClosureVerifier closureVerifier;
  private final Duration drainTimeout;
  private final long pollMillis;

  /** Fail-closed constructor retained for callers that have not assembled a table-group verifier. */
  public BackupConsistentCutCoordinator(BackupMaintenanceOperationStore operations) {
    this(operations, (request, scope) -> CompletableFuture.failedFuture(
        new BackendFailure(BackendFailure.Category.UNAVAILABLE)), Duration.ofSeconds(30), 25);
  }

  public BackupConsistentCutCoordinator(BackupMaintenanceOperationStore operations,
      BackupClosureVerifier closureVerifier) {
    this(operations, closureVerifier, Duration.ofSeconds(30), 25);
  }

  BackupConsistentCutCoordinator(BackupMaintenanceOperationStore operations,
      BackupClosureVerifier closureVerifier, Duration drainTimeout, long pollMillis) {
    this.operations = Objects.requireNonNull(operations, "operations");
    this.closureVerifier = Objects.requireNonNull(closureVerifier, "closureVerifier");
    this.drainTimeout = Objects.requireNonNull(drainTimeout, "drainTimeout");
    if (drainTimeout.isNegative() || drainTimeout.isZero()
        || pollMillis < 1 || pollMillis > 1_000) {
      throw new IllegalArgumentException("invalid maintenance drain limits");
    }
    this.pollMillis = pollMillis;
  }

  /** The maintenance fence remains active after cut establishment for J57.3 to consume. */
  public CompletableFuture<BackupMaintenanceOperationStore.Status> establish(
      UUID operationId, RequestScope scope) {
    Objects.requireNonNull(operationId, "operationId");
    Objects.requireNonNull(scope, "scope");
    long deadline = deadlineAfter(drainTimeout);
    return operations.begin(operationId, scope)
        .thenCompose(status -> status.phase() == BackupMaintenanceFence.Phase.CUT_ESTABLISHED
            ? CompletableFuture.completedFuture(status)
            : continueOperation(operationId, scope, deadline, status))
        .exceptionallyCompose(failure -> failOperation(operationId, scope, failure));
  }

  private CompletableFuture<BackupMaintenanceOperationStore.Status> continueOperation(
      UUID operationId, RequestScope scope, long deadline,
      BackupMaintenanceOperationStore.Status initial) {
    return CompletableFuture.completedFuture(initial)
        .thenCompose(status -> status.phase() == BackupMaintenanceFence.Phase.BLOCKED
            ? operations.resume(operationId, scope) : CompletableFuture.completedFuture(status))
        .thenCompose(ignored -> operations.markDraining(operationId, scope))
        .thenCompose(status -> drain(operationId, scope, deadline, status))
        .thenCompose(status -> operations.beginClosure(operationId, scope))
        .thenCompose(status -> verifyAndPublishCut(operationId, status, scope, deadline));
  }

  private CompletableFuture<BackupMaintenanceOperationStore.Status> drain(UUID operationId,
      RequestScope scope, long deadline, BackupMaintenanceOperationStore.Status status) {
    if (status.phase() == BackupMaintenanceFence.Phase.BLOCKED
        || status.phase() == BackupMaintenanceFence.Phase.ABORTED) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    if (status.phase() == BackupMaintenanceFence.Phase.VERIFYING_CLOSURE) {
      return CompletableFuture.completedFuture(status);
    }
    if (scope.isCancelled() || scope.isClosed()) {
      return blockAndFail(operationId, "DRAIN_CANCELLED", scope,
          new BackendFailure(BackendFailure.Category.CANCELLED));
    }
    if (scope.isDeadlineExceeded() || System.nanoTime() - deadline >= 0) {
      return blockAndFail(operationId, "DRAIN_TIMEOUT", scope,
          new BackendFailure(BackendFailure.Category.TIMEOUT));
    }
    if (status.outstandingWriters() == 0 && !status.publicationPending()
        && status.publishedSequence() == status.finalizedSequence()
        && status.publishedRevision() == status.finalizedRevision()) {
      return CompletableFuture.completedFuture(status);
    }
    return CompletableFuture.runAsync(() -> { }, CompletableFuture.delayedExecutor(
        pollMillis, TimeUnit.MILLISECONDS)).thenCompose(ignored -> operations.read(operationId, scope))
        .thenCompose(current -> drain(operationId, scope, deadline, current));
  }

  private CompletableFuture<BackupMaintenanceOperationStore.Status> verifyAndPublishCut(
      UUID operationId, BackupMaintenanceOperationStore.Status status, RequestScope scope,
      long deadline) {
    if (status.phase() == BackupMaintenanceFence.Phase.CUT_ESTABLISHED) {
      return CompletableFuture.completedFuture(status);
    }
    if (status.phase() != BackupMaintenanceFence.Phase.VERIFYING_CLOSURE
        || status.outstandingWriters() != 0 || status.publicationPending()
        || status.publishedSequence() != status.finalizedSequence()
        || status.publishedRevision() != status.finalizedRevision()) {
      return blockAndFail(operationId, "CLOSURE_PRECONDITION_CHANGED", scope,
          new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    long remainingNanos = deadline - System.nanoTime();
    if (scope.isCancelled() || scope.isClosed() || scope.isDeadlineExceeded() || remainingNanos <= 0) {
      boolean timedOut = scope.isDeadlineExceeded() || remainingNanos <= 0;
      return blockAndFail(operationId, timedOut ? "CLOSURE_TIMEOUT" : "CLOSURE_CANCELLED",
          scope, new BackendFailure(scope.isDeadlineExceeded()
              || remainingNanos <= 0 ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
    }

    RequestScope closureScope;
    try {
      closureScope = scope.forkWithTimeout(Duration.ofNanos(remainingNanos));
    } catch (RuntimeException | Error setupFailure) {
      return blockAndFail(operationId, "CLOSURE_SCOPE_UNAVAILABLE", scope,
          new BackendFailure(BackendFailure.Category.UNKNOWN, setupFailure));
    }

    var request = new BackupClosureVerifier.Request(status.operationId(), status.generation(),
        status.tableGroupId(), status.profileFingerprint(), status.ownerInstance(), status.ownerEpoch(),
        status.publishedSequence(), status.publishedRevision());
    CompletableFuture<ByteKey> verification;
    try {
      verification = Objects.requireNonNull(closureVerifier.verify(request, closureScope),
          "closure verifier returned no future");
    } catch (RuntimeException | Error failure) {
      verification = CompletableFuture.failedFuture(failure);
    }
    return verification.thenCompose(digest -> {
      if (digest == null || digest.length() != 32) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      if (closureScope.isCancelled() || closureScope.isClosed() || closureScope.isDeadlineExceeded()
          || System.nanoTime() - deadline >= 0) {
        return CompletableFuture.failedFuture(new BackendFailure(scope.isDeadlineExceeded()
            || System.nanoTime() - deadline >= 0
                ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
      }
      return operations.establishCut(operationId, request, digest, closureScope);
    }).whenComplete((ignored, failure) -> closureScope.close()).exceptionallyCompose(failure -> {
      Throwable cause = CompletionFailures.unwrapCompletion(failure);
      return blockAndFail(operationId, closureFailureReason(cause), scope,
          cause instanceof BackendFailure backend ? backend
              : new BackendFailure(BackendFailure.Category.UNKNOWN, cause));
    });
  }

  private CompletableFuture<BackupMaintenanceOperationStore.Status> failOperation(UUID operationId,
      RequestScope scope, Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    return blockAndFail(operationId, failureReason(cause), scope,
        cause instanceof BackendFailure backend ? backend
            : new BackendFailure(BackendFailure.Category.UNKNOWN, cause));
  }

  private CompletableFuture<BackupMaintenanceOperationStore.Status> blockAndFail(UUID operationId,
      String reason, RequestScope parent, BackendFailure original) {
    RequestScope cleanup;
    try {
      cleanup = parent.forkWithTimeout(BLOCK_TIMEOUT);
    } catch (RuntimeException | Error cleanupSetupFailure) {
      original.addSuppressed(cleanupSetupFailure);
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN, original));
    }
    return operations.block(operationId, reason, cleanup).handle((status, failure) -> {
      cleanup.close();
      if (failure != null) {
        original.addSuppressed(CompletionFailures.unwrapCompletion(failure));
        throw new java.util.concurrent.CompletionException(
            new BackendFailure(BackendFailure.Category.UNKNOWN, original));
      }
      throw new java.util.concurrent.CompletionException(original);
    });
  }

  private static String closureFailureReason(Throwable failure) {
    if (failure instanceof BackendFailure backend) {
      return switch (backend.category()) {
        case TIMEOUT -> "CLOSURE_TIMEOUT";
        case CANCELLED -> "CLOSURE_CANCELLED";
        default -> "CLOSURE_PROOF_UNKNOWN";
      };
    }
    return "CLOSURE_PROOF_UNKNOWN";
  }

  private static String failureReason(Throwable failure) {
    if (failure instanceof BackendFailure backend) {
      return switch (backend.category()) {
        case TIMEOUT -> "DRAIN_TIMEOUT";
        case CANCELLED -> "DRAIN_CANCELLED";
        default -> "OPERATION_STATE_UNKNOWN";
      };
    }
    return "OPERATION_STATE_UNKNOWN";
  }

  private static long deadlineAfter(Duration duration) {
    long now = System.nanoTime();
    long nanos;
    try {
      nanos = duration.toNanos();
    } catch (ArithmeticException overflow) {
      nanos = Long.MAX_VALUE;
    }
    long deadline = now + nanos;
    return deadline < now ? Long.MAX_VALUE : deadline;
  }
}
