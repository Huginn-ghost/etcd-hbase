package io.etcdhbase.admin;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Waits for an operation, without claiming that cancellation rolls back a server procedure. */
final class HBaseOperationAwaiter {
  static final Duration OPERATION_TIMEOUT = Duration.ofSeconds(30);

  private HBaseOperationAwaiter() {}

  static <T> T await(CompletableFuture<T> operation, Duration timeout) throws Exception {
    try {
      return operation.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
    } catch (TimeoutException expired) {
      operation.cancel(true);
      throw expired;
    } catch (InterruptedException interrupted) {
      operation.cancel(true);
      Thread.currentThread().interrupt();
      throw interrupted;
    } catch (ExecutionException failed) {
      if (failed.getCause() instanceof Exception cause) {
        throw cause;
      }
      if (failed.getCause() instanceof Error cause) {
        throw cause;
      }
      throw new IllegalStateException("HBase initialization operation failed", failed.getCause());
    }
  }

  /**
   * Waits for a caller-owned resource. A late result is closed after timeout, interruption, or
   * cancellation; cancelling the stage here could hide that result from the cleanup callback.
   */
  static <T extends AutoCloseable> T awaitOwned(
      CompletionStage<T> operation, Duration timeout) throws Exception {
    Objects.requireNonNull(operation, "operation");
    Objects.requireNonNull(timeout, "timeout");
    try {
      return operation.toCompletableFuture().get(timeout.toNanos(), TimeUnit.NANOSECONDS);
    } catch (TimeoutException | InterruptedException waitFailure) {
      closeLateResult(operation, waitFailure);
      if (waitFailure instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw waitFailure;
    } catch (CancellationException cancelled) {
      closeLateResult(operation, cancelled);
      throw cancelled;
    } catch (ExecutionException failed) {
      if (failed.getCause() instanceof Exception cause) {
        throw cause;
      }
      if (failed.getCause() instanceof Error cause) {
        throw cause;
      }
      throw new IllegalStateException("HBase resource acquisition failed", failed.getCause());
    }
  }

  private static <T extends AutoCloseable> void closeLateResult(
      CompletionStage<T> operation, Exception waitFailure) {
    try {
      operation.whenCompleteAsync(
          (resource, completionFailure) -> {
            if (resource == null) {
              return;
            }
            try {
              resource.close();
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              addSuppressed(waitFailure, interrupted);
            } catch (Exception closeFailure) {
              addSuppressed(waitFailure, closeFailure);
            }
          });
    } catch (RuntimeException registrationFailure) {
      addSuppressed(waitFailure, registrationFailure);
    }
  }

  private static void addSuppressed(Throwable failure, Throwable suppressed) {
    if (failure != suppressed) {
      failure.addSuppressed(suppressed);
    }
  }
}
