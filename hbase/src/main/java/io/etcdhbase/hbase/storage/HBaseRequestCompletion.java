package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.error.HBaseFailures;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Separates a request's cancellable result from the HBase producer's actual completion. */
final class HBaseRequestCompletion {
  /** Signals that bounded internal work was stopped before this storage operation was started. */
  static final class StorageOperationBudgetExceeded extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private HBaseRequestCompletion() {}

  static <T> CompletableFuture<T> startRequest(
      RequestScope scope, Supplier<CompletableFuture<T>> startProducer) {
    return startRequest(scope, 0, startProducer);
  }

  /** Starts one logical HBase client operation with counted row, range and cell payload bytes. */
  static <T> CompletableFuture<T> startRequest(
      RequestScope scope, long logicalRequestPayloadBytes,
      Supplier<CompletableFuture<T>> startProducer) {
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(startProducer, "startProducer");
    if (logicalRequestPayloadBytes < 0) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("logical request payload bytes must not be negative"));
    }
    try {
      if (scope.isDeadlineExceeded()) throw new TimeoutException();
      if (scope.isClosed()) throw new CancellationException();
      return bindRequestToProducer(scope, logicalRequestPayloadBytes, startProducer);
    } catch (Exception failure) {
      return CompletableFuture.failedFuture(HBaseFailures.classify(failure));
    }
  }

  static <T> CompletableFuture<T> bindRequestToProducer(
      RequestScope scope, Supplier<CompletableFuture<T>> startProducer) {
    return bindRequestToProducer(scope, 0, startProducer);
  }

  private static <T> CompletableFuture<T> bindRequestToProducer(
      RequestScope scope, long logicalRequestPayloadBytes,
      Supplier<CompletableFuture<T>> startProducer) {
    var request = new CompletableFuture<T>();
    var actualCompletion = new CompletableFuture<Void>();
    scope.trackPhysicalProducer(actualCompletion);
    var registration = scope.registerScopedCleanup(
        () -> request.completeExceptionally(new BackendFailure(scope.isDeadlineExceeded()
            ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED)),
        actualCompletion);
    AtomicReference<CompletableFuture<T>> producerReference = new AtomicReference<>();
    RequestScope.StorageOperationStart start;
    try {
      start = scope.startStorageOperationIfOpen(logicalRequestPayloadBytes, () -> {
        producerReference.set(Objects.requireNonNull(startProducer.get(), "producer"));
      });
    } catch (Exception failure) {
      request.completeExceptionally(HBaseFailures.classify(failure));
      actualCompletion.complete(null);
      closeRegistration(registration, request);
      return request;
    } catch (Error fatal) {
      // No producer future owns physical completion; settle startup cleanup, then rethrow the fatal.
      request.completeExceptionally(fatal);
      actualCompletion.complete(null);
      closeRegistration(registration, request);
      throw fatal;
    }
    if (start == RequestScope.StorageOperationStart.BUDGET_EXHAUSTED) {
      request.completeExceptionally(new StorageOperationBudgetExceeded());
      actualCompletion.complete(null);
      closeRegistration(registration, request);
      return request;
    }
    if (start == RequestScope.StorageOperationStart.CLOSED) {
      request.completeExceptionally(new BackendFailure(scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
      actualCompletion.complete(null);
      closeRegistration(registration, request);
      return request;
    }
    CompletableFuture<T> producer = producerReference.get();
    producer.whenComplete((value, failure) -> {
      if (failure != null) {
        request.completeExceptionally(HBaseFailures.classify(failure));
      } else if (scope.isDeadlineExceeded()) {
        request.completeExceptionally(new BackendFailure(BackendFailure.Category.TIMEOUT));
      } else if (scope.isClosed()) {
        request.completeExceptionally(new BackendFailure(BackendFailure.Category.CANCELLED));
      } else {
        request.complete(value);
      }
      actualCompletion.complete(null);
      closeRegistration(registration, request);
    });
    return request;
  }

  private static void closeRegistration(RequestScope.ScopedCleanup registration,
      CompletableFuture<?> request) {
    try {
      registration.close();
    } catch (Exception failureToClose) {
      request.completeExceptionally(HBaseFailures.classify(failureToClose));
    }
  }
}
