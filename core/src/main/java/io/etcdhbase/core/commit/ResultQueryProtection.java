package io.etcdhbase.core.commit;

import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** Owns a query pin until materialization is validated or a stopped request's producers drain. */
final class ResultQueryProtection {
  private final ReadViewPinRegistry.Pin pin;
  private final RequestScope scope;
  private final ResultQueryPinRenewal renewal;
  private final RequestScope.ScopedCleanup cleanup;
  private final CompletableFuture<Void> released = new CompletableFuture<>();
  private volatile boolean materialized;

  ResultQueryProtection(ReadViewPinRegistry.Pin pin, RequestScope scope, Duration lease) {
    this.pin = pin;
    this.scope = scope;
    renewal = new ResultQueryPinRenewal(pin, scope, lease);
    cleanup = scope.registerScopedCleanup(this::release, released);
    renewal.start();
  }

  CompletableFuture<Void> beforeRead() {
    return pin.renew(scope);
  }

  <T> CompletableFuture<T> read(Supplier<CompletableFuture<T>> operation) {
    return beforeRead().thenCompose(ignored -> operation.get());
  }

  /** No storage-backed view escapes: after this CAS the complete bytes are owned in memory. */
  CompletableFuture<Void> complete() {
    return renewal.stop().exceptionallyCompose(failure -> {
      Throwable cause = CompletionFailures.unwrapCompletion(failure);
      if (cause instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(new ResultQueryUnavailable(
          ResultQueryUnavailable.Reason.PROTECTION_UNAVAILABLE, cause));
    }).thenCompose(ignored -> pin.complete(scope)).thenRun(() -> {
      materialized = true;
      try {
        cleanup.close();
      } catch (Exception failure) {
        throw new IllegalStateException("result query protection did not close", failure);
      }
    });
  }

  private void release() {
    if (materialized) {
      released.complete(null);
      return;
    }
    scope.physicalProducersCompletion().whenComplete((ignored, failure) ->
        renewal.stop().whenComplete((stopped, renewalFailure) -> {
          if (failure != null) {
            if (renewalFailure != null && renewalFailure != failure) failure.addSuppressed(renewalFailure);
            released.completeExceptionally(failure);
          } else releasePin(renewalFailure);
        }));
  }

  private void releasePin(Throwable priorFailure) {
    try {
      pin.close();
    } catch (RuntimeException | Error failure) {
      // Scope cleanup must observe release failure even if a fatal error leaves this callback.
      if (priorFailure != null && priorFailure != failure) priorFailure.addSuppressed(failure);
      released.completeExceptionally(priorFailure == null ? failure : priorFailure);
      if (failure instanceof Error fatal) throw fatal;
      return;
    }
    pin.releaseCompletion().whenComplete((ignored, failure) -> {
      if (failure != null && priorFailure != null && failure != priorFailure) priorFailure.addSuppressed(failure);
      if (failure == null && priorFailure == null) released.complete(null);
      else released.completeExceptionally(priorFailure == null ? failure : priorFailure);
    });
  }
}
