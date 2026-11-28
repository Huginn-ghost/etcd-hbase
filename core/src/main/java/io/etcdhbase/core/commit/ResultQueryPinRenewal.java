package io.etcdhbase.core.commit;

import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** One query owns one bounded virtual worker, including renewal while cancelled IO drains. */
final class ResultQueryPinRenewal {
  private final ReadViewPinRegistry.Pin pin;
  private final RequestScope request;
  private final Duration lease;
  private final CountDownLatch stopping = new CountDownLatch(1);
  private final CompletableFuture<Void> drained = new CompletableFuture<>();
  private final Thread worker;

  ResultQueryPinRenewal(ReadViewPinRegistry.Pin pin, RequestScope request, Duration lease) {
    this.pin = pin;
    this.request = request;
    this.lease = lease;
    worker = Thread.ofVirtual().name("result-query-pin-renewal").unstarted(this::run);
  }

  // Fatal startup/renewal errors settle cleanup observation before retaining their propagation.
  void start() {
    try {
      worker.start();
    } catch (RuntimeException | Error failure) {
      drained.completeExceptionally(failure);
      request.cancel();
      throw failure;
    }
  }

  CompletableFuture<Void> stop() {
    stopping.countDown();
    return drained.copy();
  }

  private void run() {
    try {
      while (stopping.getCount() != 0) {
        renew();
        if (stopping.getCount() != 0) pause();
      }
      finish(null);
    } catch (RuntimeException failure) {
      request.cancel();
      finish(CompletionFailures.unwrapCompletion(failure));
    } catch (Error fatal) {
      request.cancel();
      finish(fatal);
      throw fatal;
    }
  }

  private void renew() {
    // The request may already be cancelled. This owned service scope has a fresh deadline and
    // shares cost accounting; physical renewal IO drains before the worker reports completion.
    var renewalScope = request.forkWithTimeout(lease);
    Throwable prior = null;
    try {
      pin.renew(renewalScope).join();
    } catch (RuntimeException | Error failure) {
      prior = failure;
      throw failure;
    } finally {
      try {
        renewalScope.close();
        // Only this query-owned virtual worker blocks, never an HBase callback.
        renewalScope.physicalProducersCompletion().toCompletableFuture().join();
      } catch (RuntimeException | Error cleanup) {
        if (prior == null) throw cleanup;
        if (cleanup != prior) prior.addSuppressed(cleanup);
      }
    }
  }

  private void finish(Throwable failure) {
    if (failure == null) drained.complete(null);
    else drained.completeExceptionally(failure);
  }

  private void pause() {
    try {
      stopping.await(Math.max(1, lease.toMillis() / 3), TimeUnit.MILLISECONDS);
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("result query renewal interrupted", stopped);
    }
  }
}
