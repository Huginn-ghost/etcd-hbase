package io.etcdhbase.grpc;

import com.google.protobuf.MessageLite;
import io.etcdhbase.core.request.RequestScope;
import io.grpc.Context;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.time.Duration;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Enforces bounded admission and propagates client/server deadlines into request-owned resources.
 */
public final class RequestScopeInterceptor implements ServerInterceptor, AutoCloseable {
  private record AdmissionAttempt(Status rejection, boolean capacityExhausted,
      int activeAtRejection) { }

  @FunctionalInterface
  public interface ResourceRejectionRecorder {
    void recordResourceRejection(RequestScope.ResourceRejection rejection);
  }

  static final Context.Key<RequestScope> SCOPE = Context.key("etcd-hbase-request-scope");
  static final Context.Key<String> TRACE = Context.key("etcd-hbase-trace-id");
  static final Context.Key<String> AUTH_TOKEN = Context.key("etcd-hbase-auth-token");
  private final ScheduledExecutorService scheduler;
  private final Semaphore admission;
  private final Object gate = new Object();
  private final Set<RequestLifecycle<?, ?>> activeLifecycles = new HashSet<>();
  private final CompletableFuture<Void> drained = new CompletableFuture<>();
  private final java.util.concurrent.ThreadPoolExecutor cleanupExecutor;
  private boolean closing;
  private final int maxConcurrentRequests;
  private final Duration timeout;
  private final int maxRequestBytes;
  private final RequestCompletionRecorder recorder;
  private final Function<String, Optional<Status>> runtimeAdmission;
  private final AtomicLong observationFailures = new AtomicLong();

  public RequestScopeInterceptor(
      ScheduledExecutorService scheduler,
      int maxConcurrentRequests,
      Duration timeout,
      int maxRequestBytes,
      RequestCompletionRecorder recorder) {
    this(scheduler, maxConcurrentRequests, timeout, maxRequestBytes, recorder,
        ignored -> Optional.empty());
  }

  public RequestScopeInterceptor(
      ScheduledExecutorService scheduler,
      int maxConcurrentRequests,
      Duration timeout,
      int maxRequestBytes,
      RequestCompletionRecorder recorder,
      Function<String, Optional<Status>> admission) {
    this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    this.timeout = Objects.requireNonNull(timeout, "timeout");
    this.recorder = Objects.requireNonNull(recorder, "recorder");
    this.runtimeAdmission = Objects.requireNonNull(admission, "admission");
    if (maxConcurrentRequests < 1
        || maxRequestBytes < 1
        || timeout.isNegative()
        || timeout.isZero()
        || timeout.compareTo(Duration.ofMinutes(10)) > 0) {
      throw new IllegalArgumentException("invalid request budget");
    }
    this.admission = new Semaphore(maxConcurrentRequests);
    int cleanupWorkers = Math.min(maxConcurrentRequests, 4);
    this.cleanupExecutor =
        new java.util.concurrent.ThreadPoolExecutor(
            cleanupWorkers,
            cleanupWorkers,
            0,
            TimeUnit.MILLISECONDS,
            new java.util.concurrent.ArrayBlockingQueue<>(maxConcurrentRequests),
            Thread.ofPlatform().daemon().name("grpc-request-cleanup-", 0).factory());
    this.maxConcurrentRequests = maxConcurrentRequests;
    this.maxRequestBytes = maxRequestBytes;
  }

  public static RequestScope currentScope() {
    return Objects.requireNonNull(SCOPE.get(), "request scope is available only inside an RPC");
  }

  public static String currentTraceId() {
    return Objects.requireNonNull(TRACE.get(), "trace ID is available only inside an RPC");
  }

  /** The raw token is request-scoped and must never be copied into diagnostics or durable state. */
  public static Optional<String> currentAuthToken() {
    return Optional.ofNullable(AUTH_TOKEN.get());
  }

  public int activeRequests() {
    return maxConcurrentRequests - admission.availablePermits();
  }

  /** Completes after admission is closed and every admitted request has released its resources. */
  public CompletionStage<Void> drained() { return drained.minimalCompletionStage(); }

  public long observationFailureCount() {
    return observationFailures.get();
  }

  @Override
  public <RequestT, ResponseT> ServerCall.Listener<RequestT> interceptCall(
      ServerCall<RequestT, ResponseT> call,
      Metadata headers,
      ServerCallHandler<RequestT, ResponseT> next) {
    String fullMethodName = call.getMethodDescriptor().getFullMethodName();
    AdmissionAttempt attempt = acquire(fullMethodName);
    Status rejected = attempt.rejection();
    var methodClass =
        RequestLifecycle.classifyMethod(fullMethodName);
    if (rejected != null) {
      if (rejected.getCode() == Status.Code.UNAVAILABLE
          && fullMethodName.equals("etcdserverpb.Lease/LeaseKeepAlive")
          && call.getMethodDescriptor().getType() == io.grpc.MethodDescriptor.MethodType.BIDI_STREAMING
          && reserveDeferredRejection()) {
        if ("table-group data path is not ready (RECOVERY_UNAVAILABLE)".equals(rejected.getDescription())) {
          return awaitKeepAliveRecovery(call, headers, next, fullMethodName, methodClass);
        }
        return rejectAfterFirstMessage(call, fullMethodName, methodClass, rejected);
      }
      if (attempt.capacityExhausted()) {
        UUID traceId = UUID.randomUUID();
        try (var scope = RequestScope.withTimeout(timeout)) {
          scope.attachResourceRejectionObserver(traceId, methodClass.name(),
              this::recordResourceRejection);
          scope.recordResourceRejection(
              RequestScope.ResourceRejectionReason.GRPC_CONCURRENT_REQUEST_LIMIT,
              new RequestScope.ResourceCapacitySnapshot(RequestScope.ResourceScope.RPC,
                  RequestScope.ResourceDimension.CONCURRENT_REQUESTS,
                  attempt.activeAtRejection(), maxConcurrentRequests, 1));
          record(
              methodClass,
              RequestCompletionRecorder.Outcome.RESOURCE_EXHAUSTED,
              traceId.toString(),
              scope,
              0);
        }
      }
      call.close(rejected, new Metadata());
      return new ServerCall.Listener<>() {};
    }
    RequestLifecycle<RequestT, ResponseT> lifecycle = null;
    Context.CancellableContext context = null;
    try {
      context = call.getMethodDescriptor().getType()
              == io.grpc.MethodDescriptor.MethodType.BIDI_STREAMING
          ? Context.current().withCancellation()
          : Context.current().withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS, scheduler);
      lifecycle = new RequestLifecycle<>(call, context, fullMethodName, methodClass,
          maxRequestBytes, this);
      if (!register(lifecycle)) {
        lifecycle.reject(Status.UNAVAILABLE.withDescription("runtime is draining"));
        return new ServerCall.Listener<>() {};
      }
      var requestScope = new AtomicReference<RequestScope>();
      var listener = lifecycle.start(headers, observedHandler(next, methodClass, requestScope));
      return observeOversizedMessages(listener, requestScope.get());
    } catch (RuntimeException failure) {
      if (lifecycle != null) lifecycle.fail(failure);
      else {
        if (context != null) context.close();
        release(null);
        call.close(
            Status.INTERNAL.withDescription("request initialization failed"), new Metadata());
      }
      return new ServerCall.Listener<>() {};
    } catch (Error failure) {
      if (lifecycle == null) {
        if (context != null) context.close();
        release(null);
      } else lifecycle.finish(Status.INTERNAL);
      throw failure;
    }
  }

  private <RequestT, ResponseT> ServerCall.Listener<RequestT> awaitKeepAliveRecovery(
      ServerCall<RequestT, ResponseT> call, Metadata headers,
      ServerCallHandler<RequestT, ResponseT> next, String method,
      RequestCompletionRecorder.MethodClass methodClass) {
    Context.CancellableContext context = null;
    RequestLifecycle<RequestT, ResponseT> lifecycle = null;
    try {
      context = Context.current().withCancellation();
      lifecycle = new RequestLifecycle<>(call, context, method, methodClass, maxRequestBytes, this);
      if (!register(lifecycle)) {
        lifecycle.reject(Status.UNAVAILABLE.withDescription("runtime is draining"));
        return new ServerCall.Listener<>() {};
      }
      var requestScope = new AtomicReference<RequestScope>();
      var listener = lifecycle.awaitRecovery(headers,
          observedHandler(next, methodClass, requestScope), scheduler, timeout);
      return observeOversizedMessages(listener, requestScope.get());
    } catch (RuntimeException failure) {
      if (lifecycle != null) lifecycle.fail(failure);
      else {
        if (context != null) context.close();
        release(null);
        call.close(Status.INTERNAL.withDescription("request initialization failed"), new Metadata());
      }
      return new ServerCall.Listener<>() {};
    } catch (Error failure) {
      if (lifecycle != null) lifecycle.finish(Status.INTERNAL);
      else {
        if (context != null) context.close();
        release(null);
      }
      throw failure;
    }
  }

  Optional<Status> recoveryAdmission(String method) {
    synchronized (gate) {
      if (closing) return Optional.of(Status.UNAVAILABLE.withDescription("runtime is draining"));
      try {
        return Objects.requireNonNull(runtimeAdmission.apply(method), "admission result");
      } catch (RuntimeException failure) {
        observationFailures.incrementAndGet();
        return Optional.of(Status.UNAVAILABLE.withDescription("runtime admission is unavailable"));
      }
    }
  }

  private boolean reserveDeferredRejection() {
    synchronized (gate) {
      return !closing && admission.tryAcquire();
    }
  }

  private <RequestT, ResponseT> ServerCall.Listener<RequestT> rejectAfterFirstMessage(
      ServerCall<RequestT, ResponseT> call, String method,
      RequestCompletionRecorder.MethodClass methodClass, Status rejected) {
    Context.CancellableContext context = null;
    RequestLifecycle<RequestT, ResponseT> lifecycle = null;
    try {
      // Rejected streams are bounded by the normal request timeout and admission capacity.
      context = Context.current().withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS, scheduler);
      lifecycle = new RequestLifecycle<>(call, context, method, methodClass, maxRequestBytes, this);
      if (!register(lifecycle)) {
        lifecycle.reject(Status.UNAVAILABLE.withDescription("runtime is draining"));
        return new ServerCall.Listener<>() {};
      }
      return lifecycle.rejectAfterFirstMessage(rejected);
    } catch (RuntimeException | Error failure) {
      if (lifecycle != null) lifecycle.fail(failure instanceof RuntimeException runtime
          ? runtime : new IllegalStateException("request initialization failed"));
      else {
        if (context != null) context.close();
        release(null);
        call.close(Status.INTERNAL.withDescription("request initialization failed"), new Metadata());
      }
      if (failure instanceof Error fatal) throw fatal;
      return new ServerCall.Listener<>() {};
    }
  }

  /** Returns null after acquiring a permit, or a status that rejected the call. */
  private AdmissionAttempt acquire(String fullMethodName) {
    synchronized (gate) {
      if (closing) {
        return new AdmissionAttempt(Status.UNAVAILABLE.withDescription("runtime is draining"), false, 0);
      }
      try {
        Optional<Status> rejected = Objects.requireNonNull(
            runtimeAdmission.apply(fullMethodName), "admission result");
        if (rejected.isPresent()) return new AdmissionAttempt(rejected.orElseThrow(), false, 0);
      } catch (RuntimeException failure) {
        observationFailures.incrementAndGet();
        return new AdmissionAttempt(
            Status.UNAVAILABLE.withDescription("runtime admission is unavailable"), false, 0);
      }
      if (admission.tryAcquire()) return new AdmissionAttempt(null, false, 0);
      return new AdmissionAttempt(
          Status.RESOURCE_EXHAUSTED.withDescription("request capacity exhausted"), true,
          maxConcurrentRequests - admission.availablePermits());
    }
  }

  private <RequestT, ResponseT> ServerCallHandler<RequestT, ResponseT> observedHandler(
      ServerCallHandler<RequestT, ResponseT> next,
      RequestCompletionRecorder.MethodClass methodClass,
      AtomicReference<RequestScope> requestScope) {
    return (call, headers) -> {
      RequestScope scope = currentScope();
      scope.attachResourceRejectionObserver(UUID.fromString(currentTraceId()),
          methodClass.name(), this::recordResourceRejection);
      requestScope.set(scope);
      return next.startCall(call, headers);
    };
  }

  private <RequestT> ServerCall.Listener<RequestT> observeOversizedMessages(
      ServerCall.Listener<RequestT> listener, RequestScope scope) {
    if (scope == null) return listener;
    var recorded = new AtomicBoolean();
    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
      @Override
      public void onMessage(RequestT message) {
        recordOversizedMessage(scope, message, recorded);
        super.onMessage(message);
      }
    };
  }

  private void recordOversizedMessage(RequestScope scope, Object message,
      AtomicBoolean recorded) {
    if (!(message instanceof MessageLite wire)
        || wire.getSerializedSize() <= maxRequestBytes
        || !recorded.compareAndSet(false, true)) return;
    long attemptedBytes = Math.min((long) wire.getSerializedSize(), (long) maxRequestBytes + 1);
    scope.recordResourceRejection(RequestScope.ResourceRejectionReason.GRPC_REQUEST_BYTES_LIMIT,
        new RequestScope.ResourceCapacitySnapshot(RequestScope.ResourceScope.RPC,
            RequestScope.ResourceDimension.REQUEST_BYTES, 0, maxRequestBytes, attemptedBytes));
  }

  private void recordResourceRejection(RequestScope.ResourceRejection rejection) {
    if (!(recorder instanceof ResourceRejectionRecorder observer)) return;
    try {
      observer.recordResourceRejection(rejection);
    } catch (RuntimeException failure) {
      observationFailures.incrementAndGet();
    }
  }

  private boolean register(RequestLifecycle<?, ?> lifecycle) {
    synchronized (gate) {
      if (closing) return false;
      activeLifecycles.add(lifecycle);
      return true;
    }
  }

  boolean acceptsInboundMessages() {
    synchronized (gate) {
      return !closing;
    }
  }

  /** Closes listener admission before existing request scopes are cancelled. */
  public void stopAcceptingRequests() {
    boolean allDrained;
    synchronized (gate) {
      closing = true;
      allDrained = activeRequests() == 0;
      if (allDrained) cleanupExecutor.shutdown();
      gate.notifyAll();
    }
    if (allDrained) drained.complete(null);
  }

  /** Cancels request scopes; selected continuations own detached service recovery scopes. */
  public void cancelInFlightRequests() {
    RequestLifecycle<?, ?>[] active;
    synchronized (gate) {
      active = activeLifecycles.toArray(RequestLifecycle<?, ?>[]::new);
    }
    Throwable failure = null;
    for (RequestLifecycle<?, ?> lifecycle : active) {
      try {
        lifecycle.cancelForDrain();
      } catch (RuntimeException | Error cancellationFailure) {
        if (failure == null) failure = cancellationFailure;
        else if (failure != cancellationFailure) failure.addSuppressed(cancellationFailure);
      }
    }
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof RuntimeException problem) throw problem;
  }

  void executeCleanup(Runnable cleanup) {
    // At most maxConcurrentRequests calls hold permits, and each submits exactly one task.
    cleanupExecutor.execute(cleanup);
  }

  void release(RequestLifecycle<?, ?> lifecycle) {
    boolean allDrained;
    synchronized (gate) {
      if (lifecycle != null) activeLifecycles.remove(lifecycle);
      admission.release();
      allDrained = closing && activeRequests() == 0;
      if (allDrained) cleanupExecutor.shutdown();
      gate.notifyAll();
    }
    if (allDrained) drained.complete(null);
  }

  @Override
  public void close() {
    closeUntil(System.nanoTime() + TimeUnit.SECONDS.toNanos(10));
  }

  /** Waits only until the caller's absolute monotonic shutdown deadline. */
  public void closeUntil(long deadlineNanos) {
    stopAcceptingRequests();
    try {
      drained.get(remainingNanos(deadlineNanos), TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("request cleanup drain interrupted", interrupted);
    } catch (TimeoutException timeout) {
      throw new IllegalStateException(
          "request scopes did not drain before the shared shutdown deadline; active requests="
              + activeRequests() + "; permits remain held until physical producers stop",
          timeout);
    } catch (ExecutionException failure) {
      throw new IllegalStateException("request cleanup drain failed", failure.getCause());
    }
    try {
      if (!cleanupExecutor.awaitTermination(remainingNanos(deadlineNanos), TimeUnit.NANOSECONDS)) {
        throw new IllegalStateException(
            "request cleanup workers did not terminate before the shared shutdown deadline");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("request cleanup shutdown interrupted", interrupted);
    }
  }

  private static long remainingNanos(long deadlineNanos) {
    return Math.max(0, deadlineNanos - System.nanoTime());
  }

  void record(
      RequestCompletionRecorder.MethodClass methodClass,
      RequestCompletionRecorder.Outcome outcome,
      String traceId,
      RequestScope scope,
      long elapsedNanos) {
    try {
      recorder.recordCompletion(methodClass, outcome, traceId, scope, elapsedNanos);
    } catch (RuntimeException failure) {
      observationFailures.incrementAndGet();
    }
  }
}
