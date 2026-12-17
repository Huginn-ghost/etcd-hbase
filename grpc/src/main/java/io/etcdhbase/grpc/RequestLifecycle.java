package io.etcdhbase.grpc;

import com.google.protobuf.MessageLite;
import etcdserverpb.Rpc;
import io.etcdhbase.core.request.RequestScope;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** One call owns a scope, context listener, deadline timer and admission permit. */
final class RequestLifecycle<RequestT, ResponseT> {
  private final Context.CancellableContext context;
  private final RequestScope scope;
  private final String fullMethodName;
  private final String traceId = UUID.randomUUID().toString();
  private final long startedNanos = System.nanoTime();
  private final RequestCompletionRecorder.MethodClass methodClass;
  private final RequestScopeInterceptor owner;
  private final int maxRequestBytes;
  private final AtomicBoolean finished = new AtomicBoolean();
  private final AtomicBoolean transportClosed = new AtomicBoolean();
  private Status transportCloseStatus;
  private final AtomicBoolean requestBytesRejected = new AtomicBoolean();
  private final Object transportGate = new Object();
  private boolean sending;
  private Status deferredCloseStatus;
  private Metadata deferredCloseTrailers;
  private final ServerCall<RequestT, ResponseT> observedCall;
  private final Context.CancellationListener cancellation;

  RequestLifecycle(
      ServerCall<RequestT, ResponseT> call,
      Context.CancellableContext context,
      String fullMethodName,
      RequestCompletionRecorder.MethodClass methodClass,
      int maxRequestBytes,
      RequestScopeInterceptor owner) {
    this.context = context;
    this.fullMethodName = fullMethodName;
    this.owner = owner;
    this.methodClass = methodClass;
    this.maxRequestBytes = maxRequestBytes;
    var deadline = context.getDeadline();
    this.scope = deadline == null
        ? RequestScope.withoutDeadline()
        : RequestScope.withTimeout(Duration.ofNanos(
            Math.max(0, deadline.timeRemaining(TimeUnit.NANOSECONDS))));
    scope.attachResourceRejectionObserver(UUID.fromString(traceId), methodClass.name(),
        owner::recordResourceRejection);
    this.observedCall =
        new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
          @Override
          public void sendMessage(ResponseT message) {
            var sendDrained = new CompletableFuture<Void>();
            synchronized (transportGate) {
              if (transportClosed.get()) return;
              if (sending) throw new IllegalStateException("concurrent response sends");
              if (!scope.startIfOpen(() -> scope.trackPhysicalProducer(sendDrained))) return;
              sending = true;
            }
            try {
              super.sendMessage(message);
            } finally {
              Status closeStatus;
              Metadata closeTrailers;
              synchronized (transportGate) {
                sending = false;
                closeStatus = deferredCloseStatus;
                closeTrailers = deferredCloseTrailers;
                deferredCloseStatus = null;
                deferredCloseTrailers = null;
              }
              try {
                if (closeStatus != null) super.close(closeStatus, closeTrailers);
              } finally {
                sendDrained.complete(null);
              }
            }
          }

          @Override
          public void close(Status status, Metadata trailers) {
            boolean deferred;
            synchronized (transportGate) {
              if (!transportClosed.compareAndSet(false, true)) return;
              transportCloseStatus = status;
              deferred = sending;
              if (deferred) {
                deferredCloseStatus = status;
                deferredCloseTrailers = trailers;
              }
            }
            try {
              if (!deferred) super.close(status, trailers);
            } finally {
              finish(status);
            }
          }
        };
    this.cancellation = ignored -> observedCall.close(cancelledStatus(), new Metadata());
  }

  private boolean requestExceedsByteLimit(Object message) {
    if (!(message instanceof MessageLite wire) || wire.getSerializedSize() <= maxRequestBytes) {
      return false;
    }
    if (requestBytesRejected.compareAndSet(false, true)) {
      long attempted = Math.min((long) wire.getSerializedSize(), (long) maxRequestBytes + 1);
      scope.recordResourceRejection(RequestScope.ResourceRejectionReason.GRPC_REQUEST_BYTES_LIMIT,
          new RequestScope.ResourceCapacitySnapshot(RequestScope.ResourceScope.RPC,
              RequestScope.ResourceDimension.REQUEST_BYTES, 0, maxRequestBytes, attempted));
    }
    return true;
  }

  ServerCall.Listener<RequestT> start(
      Metadata headers, ServerCallHandler<RequestT, ResponseT> next) {
    context.addListener(cancellation, Runnable::run);
    if (finished.get()) return new ServerCall.Listener<>() {};
    final java.util.Optional<String> authToken;
    try {
      authToken = EtcdAuthTokenMetadata.read(headers);
    } catch (RuntimeException malformedMetadata) {
      observedCall.close(
          Status.UNAUTHENTICATED.withDescription("etcdserver: invalid auth token"),
          new Metadata());
      return new ServerCall.Listener<>() {};
    }
    var requestContext = context.withValue(RequestScopeInterceptor.SCOPE, scope)
        .withValue(RequestScopeInterceptor.TRACE, traceId);
    if (authToken.isPresent()) {
      requestContext = requestContext.withValue(
          RequestScopeInterceptor.AUTH_TOKEN, authToken.orElseThrow());
    }
    var listener = Contexts.interceptCall(requestContext, observedCall, headers, next);
    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
      @Override
      public void onMessage(RequestT message) {
        if (!owner.acceptsInboundMessages() && !isWatchCancel(message)) {
          observedCall.close(
              Status.UNAVAILABLE.withDescription("runtime is draining"), new Metadata());
          return;
        }
        if (requestExceedsByteLimit(message)) {
          observedCall.close(
              Status.RESOURCE_EXHAUSTED.withDescription("request byte budget exceeded"),
              new Metadata());
          return;
        }
        run(() -> super.onMessage(message));
      }

      @Override
      public void onHalfClose() {
        run(super::onHalfClose);
      }

      @Override
      public void onReady() {
        run(super::onReady);
      }

      @Override
      public void onCancel() {
        try {
          super.onCancel();
        } catch (RuntimeException failure) {
          fail(failure);
        } finally {
          finish(cancelledStatus());
        }
      }

      @Override
      public void onComplete() {
        try {
          super.onComplete();
        } catch (RuntimeException failure) {
          fail(failure);
        } finally {
          finish(completionStatusOr(Status.OK));
        }
      }

      private void run(Runnable callback) {
        if (finished.get()) return;
        try {
          callback.run();
        } catch (RuntimeException failure) {
          fail(failure);
        } catch (Error failure) {
          finish(Status.INTERNAL);
          throw failure;
        }
      }
    };
  }

  private boolean isWatchCancel(RequestT message) {
    return "etcdserverpb.Watch/Watch".equals(fullMethodName)
        && message instanceof Rpc.WatchRequest watchRequest
        && watchRequest.getRequestUnionCase()
            == Rpc.WatchRequest.RequestUnionCase.CANCEL_REQUEST;
  }

  void fail(RuntimeException failure) {
    observedCall.close(
        io.etcdhbase.grpc.protocol.ErrorProjection.project(failure).getStatus(), new Metadata());
  }

  void reject(Status status) {
    observedCall.close(status, new Metadata());
  }

  /** Rejects a bounded stream after the peer has sent a request, without invoking the service. */
  ServerCall.Listener<RequestT> rejectAfterFirstMessage(Status status) {
    context.addListener(cancellation, Runnable::run);
    if (finished.get()) return new ServerCall.Listener<>() {};
    observedCall.request(1);
    return new ServerCall.Listener<>() {
      @Override public void onMessage(RequestT ignored) { reject(status); }
      @Override public void onHalfClose() { reject(status); }
      @Override public void onCancel() { finish(cancelledStatus()); }
      @Override public void onComplete() { finish(completionStatusOr(Status.OK)); }
    };
  }

  /** Holds one bounded KeepAlive request until recovery permits the ordinary handler to start. */
  ServerCall.Listener<RequestT> awaitRecovery(Metadata headers,
      ServerCallHandler<RequestT, ResponseT> next, ScheduledExecutorService scheduler,
      Duration timeout) {
    context.addListener(cancellation, Runnable::run);
    if (finished.get()) return new ServerCall.Listener<>() {};
    class Pending extends ServerCall.Listener<RequestT> {
      private ServerCall.Listener<RequestT> delegate;
      private RequestT first;
      private boolean halfClosed;
      private boolean ready;
      private volatile ScheduledFuture<?> retry;
      private volatile ScheduledFuture<?> deadline;

      synchronized void begin() {
        if (finished.get()) return;
        deadline = scheduler.schedule(() -> launch(this::expire),
            timeout.toNanos(), TimeUnit.NANOSECONDS);
        // Cancellation can finish the lifecycle before schedule() publishes the future.
        if (finished.get()) {
          deadline.cancel(false);
          return;
        }
        observedCall.request(1);
      }

      private synchronized void expire() {
        if (delegate == null && !finished.get()) reject(Status.DEADLINE_EXCEEDED);
      }

      @Override public synchronized void onMessage(RequestT message) {
        if (finished.get()) return;
        if (delegate != null) { delegate.onMessage(message); return; }
        if (requestExceedsByteLimit(message)) {
          reject(Status.RESOURCE_EXHAUSTED.withDescription("request byte budget exceeded"));
          return;
        }
        first = message;
        launch(this::poll);
      }

      private void launch(Runnable action) {
        var settled = new CompletableFuture<Void>();
        if (!scope.startIfOpen(() -> scope.trackPhysicalProducer(settled))) return;
        try {
          Thread.ofVirtual().name("grpc-recovery-admission").start(() -> {
            try { action.run(); }
            finally { settled.complete(null); }
          });
        } catch (RuntimeException | Error failure) {
          settled.complete(null);
          throw failure;
        }
      }

      private synchronized void poll() {
        retry = null;
        if (finished.get() || delegate != null || first == null) return;
        var rejected = owner.recoveryAdmission(fullMethodName);
        if (rejected.isPresent()) {
          var status = rejected.orElseThrow();
          if (status.getCode() != Status.Code.UNAVAILABLE
              || "runtime is draining".equals(status.getDescription())) {
            reject(status);
            return;
          }
          try {
            retry = scheduler.schedule(() -> launch(this::poll), 100, TimeUnit.MILLISECONDS);
            if (finished.get()) retry.cancel(false);
          }
          catch (RuntimeException failure) { fail(failure); }
          return;
        }
        deadline.cancel(false);
        context.removeListener(cancellation);
        try {
          delegate = start(headers, next);
          delegate.onMessage(first);
          first = null;
          if (halfClosed) delegate.onHalfClose();
          if (ready) delegate.onReady();
        } catch (RuntimeException failure) { fail(failure); }
      }

      @Override public synchronized void onHalfClose() {
        if (delegate != null) delegate.onHalfClose();
        else if (first == null) reject(Status.UNAVAILABLE.withDescription("recovery unavailable"));
        else halfClosed = true;
      }
      @Override public synchronized void onReady() {
        if (delegate != null) delegate.onReady();
        else ready = true;
      }
      @Override public synchronized void onCancel() {
        cancelTimers();
        if (delegate != null) delegate.onCancel();
        else finish(cancelledStatus());
      }
      @Override public synchronized void onComplete() {
        cancelTimers();
        if (delegate != null) delegate.onComplete();
        else finish(completionStatusOr(Status.OK));
      }
      private void cancelTimers() {
        var pendingDeadline = deadline;
        var pendingRetry = retry;
        if (pendingDeadline != null) pendingDeadline.cancel(false);
        if (pendingRetry != null) pendingRetry.cancel(false);
      }
    }
    var pending = new Pending();
    context.addListener(ignored -> pending.cancelTimers(), Runnable::run);
    pending.begin();
    return pending;
  }

  void cancelForDrain() {
    context.cancel(null);
  }

  private Status completionStatusOr(Status fallback) {
    synchronized (transportGate) {
      return transportCloseStatus == null ? fallback : transportCloseStatus;
    }
  }

  void finish(Status status) {
    if (!finished.compareAndSet(false, true)) return;
    context.removeListener(cancellation);
    var contextClosed = new java.util.concurrent.CompletableFuture<Void>();
    CompletableFuture.allOf(
            scope.cleanupCompletion().toCompletableFuture(),
            scope.physicalProducersCompletion().toCompletableFuture(),
            contextClosed)
        .whenComplete(
            (ignored, drainFailure) -> {
              owner.release(this);
              owner.record(
                  methodClass,
                  classifyOutcome(status),
                  traceId,
                  scope,
                  Math.max(0, System.nanoTime() - startedNanos));
            });
    Runnable closeContext =
        () -> {
          try {
            context.close();
          } finally {
            contextClosed.complete(null);
          }
        };
    java.util.concurrent.Executor executor =
        cleanup ->
            owner.executeCleanup(
                () -> {
                  try {
                    cleanup.run();
                  } finally {
                    closeContext.run();
                  }
                });
    boolean started =
        status.getCode() == Status.Code.CANCELLED
                || status.getCode() == Status.Code.DEADLINE_EXCEEDED
            ? scope.cancelAsync(executor)
            : scope.closeAsync(executor);
    if (!started) owner.executeCleanup(closeContext);
  }

  private Status cancelledStatus() {
    var deadline = context.getDeadline();
    return deadline != null && deadline.isExpired()
        ? Status.DEADLINE_EXCEEDED : Status.CANCELLED;
  }

  static RequestCompletionRecorder.MethodClass classifyMethod(String method) {
    int separator = method.indexOf('/');
    String service = separator < 0 ? method : method.substring(0, separator);
    return switch (service) {
      case "etcdserverpb.Auth" -> RequestCompletionRecorder.MethodClass.AUTHENTICATION;
      case "etcdserverpb.KV" -> RequestCompletionRecorder.MethodClass.KV_UNARY;
      case "etcdserverpb.Watch" -> RequestCompletionRecorder.MethodClass.WATCH_STREAM;
      case "etcdserverpb.Lease" -> RequestCompletionRecorder.MethodClass.LEASE;
      case "etcdserverpb.Maintenance", "etcdserverpb.Cluster" ->
          RequestCompletionRecorder.MethodClass.ADMINISTRATION;
      default -> RequestCompletionRecorder.MethodClass.OTHER;
    };
  }

  static RequestCompletionRecorder.Outcome classifyOutcome(Status status) {
    return switch (status.getCode()) {
      case OK -> RequestCompletionRecorder.Outcome.SUCCESS;
      case CANCELLED -> RequestCompletionRecorder.Outcome.CANCELLED;
      case DEADLINE_EXCEEDED -> RequestCompletionRecorder.Outcome.DEADLINE_EXCEEDED;
      case UNIMPLEMENTED -> RequestCompletionRecorder.Outcome.UNIMPLEMENTED;
      case RESOURCE_EXHAUSTED -> RequestCompletionRecorder.Outcome.RESOURCE_EXHAUSTED;
      case INVALID_ARGUMENT -> RequestCompletionRecorder.Outcome.INVALID_ARGUMENT;
      case PERMISSION_DENIED, UNAUTHENTICATED ->
          RequestCompletionRecorder.Outcome.PERMISSION_DENIED;
      case FAILED_PRECONDITION, NOT_FOUND, OUT_OF_RANGE, ALREADY_EXISTS ->
          RequestCompletionRecorder.Outcome.REQUEST_REJECTED;
      default -> RequestCompletionRecorder.Outcome.BACKEND_FAILURE;
    };
  }
}
