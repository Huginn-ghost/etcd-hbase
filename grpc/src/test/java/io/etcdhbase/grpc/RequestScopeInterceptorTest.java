package io.etcdhbase.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import etcdserverpb.Rpc;
import io.etcdhbase.core.request.RequestScope;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import io.grpc.protobuf.ProtoUtils;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class RequestScopeInterceptorTest {
  @Test
  void bidiStreamCanOutliveDefaultRequestTimeoutUntilCancelled() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofMillis(40), 1024, RequestCompletionRecorder.NOOP);
    try {
      var call = newCall(MethodDescriptor.MethodType.BIDI_STREAMING);
      var terminalStatus = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, terminalStatus, terminated);
      ServerCall.Listener<byte[]> listener = interceptor.interceptCall(call, new Metadata(),
          emptyHandler());

      assertFalse(terminated.await(150, TimeUnit.MILLISECONDS),
          "the default unary deadline must not close a long-lived bidi stream");
      listener.onCancel();
      interceptor.close();
      assertEquals(0, interceptor.activeRequests());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void drainDefersTransportCloseUntilResponseSendReturns() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(5), 1024, RequestCompletionRecorder.NOOP);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var closed = new CountDownLatch(1);
    var call = newCall(MethodDescriptor.MethodType.UNARY);
    doAnswer(invocation -> { entered.countDown(); release.await(); return null; })
        .when(call).sendMessage(any());
    observeClose(call, new AtomicReference<>(), closed);
    var observed = new AtomicReference<ServerCall<byte[], byte[]>>();
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      interceptor.interceptCall(call, new Metadata(), (wrapped, headers) -> {
        observed.set(wrapped);
        return new ServerCall.Listener<>() {};
      });
      var sending = executor.submit(() -> observed.get().sendMessage(new byte[] {1}));
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      interceptor.stopAcceptingRequests();
      interceptor.cancelInFlightRequests();
      assertFalse(closed.await(100, TimeUnit.MILLISECONDS));
      assertFalse(interceptor.drained().toCompletableFuture().isDone());
      release.countDown();
      sending.get(2, TimeUnit.SECONDS);
      assertTrue(closed.await(2, TimeUnit.SECONDS));
      interceptor.drained().toCompletableFuture().get(2, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      executor.shutdownNow();
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void drainStopsNewCallsAndCancelsExistingStreamScopes() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 2,
        Duration.ofSeconds(1), 1024, RequestCompletionRecorder.NOOP);
    try {
      var activeCall = newKeepAliveCall();
      var activeStatus = new AtomicReference<Status>();
      var activeTerminated = new CountDownLatch(1);
      observeClose(activeCall, activeStatus, activeTerminated);
      interceptor.interceptCall(activeCall, new Metadata(),
          (ignoredCall, ignoredHeaders) -> new ServerCall.Listener<>() {});

      interceptor.stopAcceptingRequests();
      interceptor.cancelInFlightRequests();

      assertTrue(activeTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.CANCELLED, activeStatus.get().getCode());

      var newCall = newCall(MethodDescriptor.MethodType.UNARY);
      var newStatus = new AtomicReference<Status>();
      var newTerminated = new CountDownLatch(1);
      observeClose(newCall, newStatus, newTerminated);
      interceptor.interceptCall(newCall, new Metadata(), emptyHandler());
      assertTrue(newTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, newStatus.get().getCode());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void drainRejectsKeepAliveChildrenButAllowsWatchCancellation() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 2,
        Duration.ofSeconds(1), 1024, RequestCompletionRecorder.NOOP);
    var keepAliveCall = newKeepAliveCall();
    var keepAliveStatus = new AtomicReference<Status>();
    var keepAliveTerminated = new CountDownLatch(1);
    var keepAliveMessages = new AtomicInteger();
    observeClose(keepAliveCall, keepAliveStatus, keepAliveTerminated);
    ServerCall.Listener<Rpc.LeaseKeepAliveRequest> keepAliveListener =
        interceptor.interceptCall(keepAliveCall, new Metadata(),
            (ignoredCall, ignoredHeaders) -> new ServerCall.Listener<>() {
              @Override public void onMessage(Rpc.LeaseKeepAliveRequest request) {
                keepAliveMessages.incrementAndGet();
              }
            });

    var watchCall = newWatchCall();
    var watchStatus = new AtomicReference<Status>();
    var watchTerminated = new CountDownLatch(1);
    var watchMessages = new AtomicInteger();
    observeClose(watchCall, watchStatus, watchTerminated);
    ServerCall.Listener<Rpc.WatchRequest> watchListener =
        interceptor.interceptCall(watchCall, new Metadata(),
            (ignoredCall, ignoredHeaders) -> new ServerCall.Listener<>() {
              @Override public void onMessage(Rpc.WatchRequest request) {
                watchMessages.incrementAndGet();
              }
            });

    try {
      interceptor.stopAcceptingRequests();

      keepAliveListener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(7).build());
      watchListener.onMessage(Rpc.WatchRequest.newBuilder()
          .setCancelRequest(Rpc.WatchCancelRequest.newBuilder().setWatchId(9)).build());
      watchListener.onMessage(Rpc.WatchRequest.newBuilder()
          .setCreateRequest(Rpc.WatchCreateRequest.getDefaultInstance()).build());

      assertTrue(keepAliveTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, keepAliveStatus.get().getCode());
      assertEquals(0, keepAliveMessages.get());
      assertTrue(watchTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, watchStatus.get().getCode());
      assertEquals(1, watchMessages.get(), "only Watch cancel may pass the drain gate");

      interceptor.cancelInFlightRequests();
      interceptor.drained().toCompletableFuture().get(1, TimeUnit.SECONDS);
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void drainKeepsRequestAdmittedUntilItsPhysicalProducerStops() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorder = new RecordingRecorder();
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 1024, recorder);
    var physicalProducer = new CompletableFuture<Void>();
    try {
      var activeCall = newKeepAliveCall();
      var activeStatus = new AtomicReference<Status>();
      var activeTerminated = new CountDownLatch(1);
      var activeScope = new AtomicReference<RequestScope>();
      observeClose(activeCall, activeStatus, activeTerminated);
      interceptor.interceptCall(activeCall, new Metadata(), (ignoredCall, ignoredHeaders) -> {
        activeScope.set(RequestScopeInterceptor.currentScope());
        return new ServerCall.Listener<>() {};
      });
      activeScope.get().trackPhysicalProducer(physicalProducer);

      var saturatedCall = newCall(MethodDescriptor.MethodType.UNARY);
      var saturatedStatus = new AtomicReference<Status>();
      var saturatedTerminated = new CountDownLatch(1);
      observeClose(saturatedCall, saturatedStatus, saturatedTerminated);
      interceptor.interceptCall(saturatedCall, new Metadata(), emptyHandler());
      assertTrue(saturatedTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.RESOURCE_EXHAUSTED, saturatedStatus.get().getCode());
      var rejection = recorder.rejections.get(0);
      assertEquals(RequestScope.ResourceRejectionReason.GRPC_CONCURRENT_REQUEST_LIMIT,
          rejection.reason());
      assertEquals(RequestScope.ResourceDimension.CONCURRENT_REQUESTS,
          rejection.capacity().dimension());
      assertEquals(1, rejection.capacity().used());
      assertEquals(1, rejection.capacity().capacity());
      assertEquals(rejection.traceId().toString(), recorder.lastCompletionTraceId);
      assertEquals(1, interceptor.activeRequests(),
          "capacity rejection must not release the admitted request's physical producer hold");

      interceptor.stopAcceptingRequests();
      interceptor.cancelInFlightRequests();

      assertTrue(activeTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.CANCELLED, activeStatus.get().getCode());
      assertEquals(1, interceptor.activeRequests(),
          "the request permit must cover its still-running backend producer");
      assertFalse(interceptor.drained().toCompletableFuture().isDone());

      var newCall = newCall(MethodDescriptor.MethodType.UNARY);
      var newStatus = new AtomicReference<Status>();
      var newTerminated = new CountDownLatch(1);
      observeClose(newCall, newStatus, newTerminated);
      interceptor.interceptCall(newCall, new Metadata(), emptyHandler());
      assertTrue(newTerminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, newStatus.get().getCode());

      assertThrows(IllegalStateException.class,
          () -> interceptor.closeUntil(System.nanoTime() - 1));
      assertEquals(1, interceptor.activeRequests(),
          "deadline expiry must not release a permit while its physical producer is active");
      assertFalse(interceptor.drained().toCompletableFuture().isDone());

      physicalProducer.complete(null);
      interceptor.drained().toCompletableFuture().get(1, TimeUnit.SECONDS);
      interceptor.closeUntil(System.nanoTime() + TimeUnit.SECONDS.toNanos(1));
      assertEquals(0, interceptor.activeRequests());
    } finally {
      physicalProducer.complete(null);
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void unaryCallsStillUseTheConfiguredRequestTimeout() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofMillis(40), 1024, RequestCompletionRecorder.NOOP);
    try {
      var call = newCall(MethodDescriptor.MethodType.UNARY);
      var terminalStatus = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, terminalStatus, terminated);
      interceptor.interceptCall(call, new Metadata(), emptyHandler());

      assertTrue(terminated.await(2, TimeUnit.SECONDS), "unary call did not honor its deadline");
      assertEquals(Status.Code.DEADLINE_EXCEEDED, terminalStatus.get().getCode());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void deadlineStatusSurvivesSynchronousTransportCompletionCallback() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(30), 1024, RequestCompletionRecorder.NOOP);
    var call = newCall(MethodDescriptor.MethodType.UNARY);
    var listener = new AtomicReference<ServerCall.Listener<byte[]>>();
    var observedCall = new AtomicReference<ServerCall<byte[], byte[]>>();
    var scope = new AtomicReference<RequestScope>();
    var closedStatus = new AtomicReference<Status>();
    doAnswer(invocation -> {
      closedStatus.set(invocation.getArgument(0));
      listener.get().onComplete();
      return null;
    }).when(call).close(any(), any());

    try {
      listener.set(interceptor.interceptCall(call, new Metadata(), (wrapped, headers) -> {
        observedCall.set(wrapped);
        scope.set(RequestScopeInterceptor.currentScope());
        return new ServerCall.Listener<>() {};
      }));

      observedCall.get().close(Status.DEADLINE_EXCEEDED, new Metadata());

      assertEquals(Status.Code.DEADLINE_EXCEEDED, closedStatus.get().getCode());
      assertTrue(scope.get().isCancelled());
      interceptor.close();
      assertEquals(0, interceptor.activeRequests());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void bidiStreamStillHonorsAnExplicitClientDeadline() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 1024, RequestCompletionRecorder.NOOP);
    var clientContext = Context.current().withDeadlineAfter(80, TimeUnit.MILLISECONDS, scheduler);
    try {
      var call = newCall(MethodDescriptor.MethodType.BIDI_STREAMING);
      var terminalStatus = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, terminalStatus, terminated);
      var listener = new AtomicReference<ServerCall.Listener<byte[]>>();
      clientContext.run(() -> listener.set(interceptor.interceptCall(
          call, new Metadata(), emptyHandler())));

      assertTrue(terminated.await(2, TimeUnit.SECONDS), "client deadline did not close the bidi stream");
      assertEquals(Status.Code.DEADLINE_EXCEEDED, terminalStatus.get().getCode());
    } finally {
      clientContext.close();
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void bidiStreamAppliesRequestByteLimitToEachMessage() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorder = new RecordingRecorder();
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 2, recorder);
    var call = newKeepAliveCall();
    var closed = new AtomicReference<Status>();
    var terminated = new CountDownLatch(1);
    observeClose(call, closed, terminated);
    var received = new AtomicInteger();
    ServerCall.Listener<Rpc.LeaseKeepAliveRequest> listener = interceptor.interceptCall(
        call, new Metadata(), (ignoredCall, ignoredHeaders) -> new ServerCall.Listener<>() {
          @Override
          public void onMessage(Rpc.LeaseKeepAliveRequest request) {
            received.incrementAndGet();
          }
        });

    try {
      Rpc.LeaseKeepAliveRequest request = Rpc.LeaseKeepAliveRequest.newBuilder().setID(1).build();
      assertTrue(request.getSerializedSize() <= 2);
      for (int message = 0; message < 4; message++) listener.onMessage(request);
      assertEquals(4, received.get(), "a long-lived stream must not accumulate message bytes");
      assertTrue(recorder.rejections.isEmpty(),
          "an in-budget message must not be diagnosed as rejected");
      Rpc.LeaseKeepAliveRequest oversized =
          Rpc.LeaseKeepAliveRequest.newBuilder().setID(300).build();
      assertTrue(oversized.getSerializedSize() > 2);
      listener.onMessage(oversized);

      assertEquals(4, received.get(), "the rejected oversized message must not reach the service");
      assertEquals(Status.Code.RESOURCE_EXHAUSTED, closed.get().getCode());
      assertEquals(1, recorder.rejections.size());
      var rejection = recorder.rejections.get(0);
      assertEquals(RequestScope.ResourceRejectionReason.GRPC_REQUEST_BYTES_LIMIT,
          rejection.reason());
      assertEquals("LEASE", rejection.methodClass());
      assertEquals(2, rejection.capacity().capacity());
      assertEquals(3, rejection.capacity().attempted());
      assertTrue(recorder.completionRecorded.await(5, TimeUnit.SECONDS),
          "request completion should be recorded after asynchronous scope cleanup");
      assertEquals(rejection.traceId().toString(), recorder.lastCompletionTraceId);
      listener.onCancel();
      interceptor.close();
      assertEquals(0, interceptor.activeRequests());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void oversizedFirstKeepAliveDuringRecoveryRecordsByteRejection() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorder = new RecordingRecorder();
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(5), 2,
        recorder, method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription(
            "table-group data path is not ready (RECOVERY_UNAVAILABLE)")));
    try {
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      var call = newKeepAliveCall();
      observeClose(call, closed, terminated);
      var listener = interceptor.interceptCall(call, new Metadata(), (unused, headers) -> {
        throw new AssertionError("recovery must not enter service");
      });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(300).build());
      assertTrue(terminated.await(2, TimeUnit.SECONDS));
      assertEquals(Status.Code.RESOURCE_EXHAUSTED, closed.get().getCode());
      assertEquals(1, recorder.rejections.size());
      assertEquals(RequestScope.ResourceRejectionReason.GRPC_REQUEST_BYTES_LIMIT,
          recorder.rejections.get(0).reason());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
    }
  }

  @Test
  void oversizedKeepAliveAfterRecoveryRecordsByteRejection() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorder = new RecordingRecorder();
    var unavailable = new java.util.concurrent.atomic.AtomicBoolean(true);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(5), 2,
        recorder, method -> unavailable.get()
            ? java.util.Optional.of(Status.UNAVAILABLE.withDescription(
                "table-group data path is not ready (RECOVERY_UNAVAILABLE)"))
            : java.util.Optional.empty());
    try {
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      var received = new CountDownLatch(1);
      var call = newKeepAliveCall();
      observeClose(call, closed, terminated);
      var listener = interceptor.interceptCall(call, new Metadata(), (unused, headers) ->
          new ServerCall.Listener<Rpc.LeaseKeepAliveRequest>() {
            @Override public void onMessage(Rpc.LeaseKeepAliveRequest request) {
              received.countDown();
            }
          });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(1).build());
      unavailable.set(false);
      assertTrue(received.await(2, TimeUnit.SECONDS));
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(300).build());
      assertTrue(terminated.await(2, TimeUnit.SECONDS));
      assertEquals(Status.Code.RESOURCE_EXHAUSTED, closed.get().getCode());
      assertEquals(1, recorder.rejections.size());
      assertEquals(RequestScope.ResourceRejectionReason.GRPC_REQUEST_BYTES_LIMIT,
          recorder.rejections.get(0).reason());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
    }
  }

  @Test
  void oversizedMessageAfterDrainIsNotRecordedAsByteRejection() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorder = new RecordingRecorder();
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(5), 2, recorder);
    try {
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      var call = newKeepAliveCall();
      observeClose(call, closed, terminated);
      var listener = interceptor.interceptCall(call, new Metadata(), (unused, headers) ->
          new ServerCall.Listener<Rpc.LeaseKeepAliveRequest>() {});
      interceptor.stopAcceptingRequests();
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(300).build());
      assertTrue(terminated.await(2, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, closed.get().getCode());
      assertTrue(recorder.rejections.isEmpty());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
    }
  }

  @Test
  void runtimeAdmissionRejectsBeforeRequestResourcesOrService() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorder = new RecordingRecorder();
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 1024, recorder,
        method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription("runtime not ready")));
    try {
      var call = newCall(MethodDescriptor.MethodType.UNARY);
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, closed, terminated);
      var entered = new AtomicInteger();
      interceptor.interceptCall(call, new Metadata(), (unusedCall, ignoredHeaders) -> {
        entered.incrementAndGet();
        return new ServerCall.Listener<>() {};
      });

      assertTrue(terminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, closed.get().getCode());
      assertEquals("runtime not ready", closed.get().getDescription());
      assertEquals(0, entered.get());
      assertEquals(0, interceptor.activeRequests());
      assertTrue(recorder.rejections.isEmpty(),
          "non-ResourceExhausted runtime admission failures have a different source");
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void recoveryKeepAliveWaitsForAdmissionThenPreservesLongLivedStream() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var unavailable = new java.util.concurrent.atomic.AtomicBoolean(true);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(2), 1024,
        RequestCompletionRecorder.NOOP, method -> unavailable.get()
            ? java.util.Optional.of(Status.UNAVAILABLE.withDescription(
                "table-group data path is not ready (RECOVERY_UNAVAILABLE)"))
            : java.util.Optional.empty());
    try {
      var call = newKeepAliveCall();
      var closed = new CountDownLatch(1);
      observeClose(call, new AtomicReference<>(), closed);
      var entered = new CountDownLatch(1);
      var received = new CountDownLatch(1);
      var delivered = new AtomicReference<Rpc.LeaseKeepAliveRequest>();
      var listener = interceptor.interceptCall(call, new Metadata(), (unused, headers) -> {
        entered.countDown();
        return new ServerCall.Listener<>() {
          @Override public void onMessage(Rpc.LeaseKeepAliveRequest request) {
            delivered.set(request);
            received.countDown();
          }
        };
      });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(42).build());
      assertFalse(entered.await(120, TimeUnit.MILLISECONDS));
      unavailable.set(false);
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      assertTrue(received.await(1, TimeUnit.SECONDS));
      assertEquals(42, delivered.get().getID());
      assertFalse(closed.await(2100, TimeUnit.MILLISECONDS));
      listener.onCancel();
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void cancellationDuringRecoveryDeadlineRegistrationDoesNotLeaveTimerQueued() throws Exception {
    var scheduling = new CountDownLatch(1);
    var continueScheduling = new CountDownLatch(1);
    var scheduler = new ScheduledThreadPoolExecutor(1) {
      @Override public java.util.concurrent.ScheduledFuture<?> schedule(
          Runnable task, long delay, TimeUnit unit) {
        scheduling.countDown();
        try { continueScheduling.await(); }
        catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new java.util.concurrent.RejectedExecutionException(interrupted);
        }
        return super.schedule(task, delay, unit);
      }
    };
    scheduler.setRemoveOnCancelPolicy(true);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(30), 1024,
        RequestCompletionRecorder.NOOP, method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription(
            "table-group data path is not ready (RECOVERY_UNAVAILABLE)")));
    var caller = java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      var call = newKeepAliveCall();
      var closed = new CountDownLatch(1);
      observeClose(call, new AtomicReference<>(), closed);
      var admitted = caller.submit(() -> interceptor.interceptCall(call, new Metadata(), (unused, headers) -> {
        throw new AssertionError("cancelled request entered the service");
      }));
      assertTrue(scheduling.await(2, TimeUnit.SECONDS));
      interceptor.stopAcceptingRequests();
      interceptor.cancelInFlightRequests();
      assertTrue(closed.await(2, TimeUnit.SECONDS));
      continueScheduling.countDown();
      admitted.get(2, TimeUnit.SECONDS);
      interceptor.drained().toCompletableFuture().get(2, TimeUnit.SECONDS);
      assertTrue(scheduler.getQueue().isEmpty(), "cancelled request must not retain a deadline task");
    } finally {
      continueScheduling.countDown();
      caller.shutdownNow();
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void cancellationDuringRecoveryRetryRegistrationDoesNotLeaveTimerQueued() throws Exception {
    var schedulingRetry = new CountDownLatch(1);
    var continueScheduling = new CountDownLatch(1);
    var scheduler = new ScheduledThreadPoolExecutor(1) {
      @Override public java.util.concurrent.ScheduledFuture<?> schedule(
          Runnable task, long delay, TimeUnit unit) {
        if (unit == TimeUnit.MILLISECONDS && delay == 100) {
          schedulingRetry.countDown();
          try { continueScheduling.await(); }
          catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new java.util.concurrent.RejectedExecutionException(interrupted);
          }
        }
        return super.schedule(task, delay, unit);
      }
    };
    scheduler.setRemoveOnCancelPolicy(true);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(30), 1024,
        RequestCompletionRecorder.NOOP, method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription(
            "table-group data path is not ready (RECOVERY_UNAVAILABLE)")));
    try {
      var call = newKeepAliveCall();
      var closed = new CountDownLatch(1);
      observeClose(call, new AtomicReference<>(), closed);
      var listener = interceptor.interceptCall(call, new Metadata(), (unused, headers) -> {
        throw new AssertionError("cancelled request entered the service");
      });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(42).build());
      assertTrue(schedulingRetry.await(2, TimeUnit.SECONDS));
      interceptor.stopAcceptingRequests();
      interceptor.cancelInFlightRequests();
      assertTrue(closed.await(2, TimeUnit.SECONDS));
      continueScheduling.countDown();
      interceptor.drained().toCompletableFuture().get(2, TimeUnit.SECONDS);
      assertTrue(scheduler.getQueue().isEmpty(), "cancelled request must not retain a retry task");
    } finally {
      continueScheduling.countDown();
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void cancellingRecoveryKeepAliveReleasesAdmissionAndCannotEnterService() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    scheduler.setRemoveOnCancelPolicy(true);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(10), 1024,
        RequestCompletionRecorder.NOOP, method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription(
            "table-group data path is not ready (RECOVERY_UNAVAILABLE)")));
    try {
      var listener = interceptor.interceptCall(newKeepAliveCall(), new Metadata(), (unused, headers) -> {
        throw new AssertionError("cancelled request entered the service");
      });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(42).build());
      listener.onCancel();
      interceptor.stopAcceptingRequests();
      interceptor.drained().toCompletableFuture().get(2, TimeUnit.SECONDS);
      assertEquals(0, interceptor.activeRequests());
      assertTrue(scheduler.getQueue().isEmpty());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void recoveryKeepAliveDrainWaitsForInFlightDeliveryWithoutBlockingCancellation() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var unavailable = new java.util.concurrent.atomic.AtomicBoolean(true);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(5), 1024,
        RequestCompletionRecorder.NOOP, method -> unavailable.get()
            ? java.util.Optional.of(Status.UNAVAILABLE.withDescription(
                "table-group data path is not ready (RECOVERY_UNAVAILABLE)"))
            : java.util.Optional.empty());
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var caller = java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      var listener = interceptor.interceptCall(newKeepAliveCall(), new Metadata(), (unused, headers) ->
          new ServerCall.Listener<>() {
            @Override public void onMessage(Rpc.LeaseKeepAliveRequest request) {
              entered.countDown();
              try { release.await(); }
              catch (InterruptedException failure) { Thread.currentThread().interrupt(); }
            }
          });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(42).build());
      unavailable.set(false);
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      interceptor.stopAcceptingRequests();
      caller.submit(interceptor::cancelInFlightRequests).get(1, TimeUnit.SECONDS);
      assertFalse(interceptor.drained().toCompletableFuture().isDone());
      release.countDown();
      interceptor.drained().toCompletableFuture().get(2, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      caller.shutdownNow();
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void recoveryKeepAliveExpiresWithoutEnteringService() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofMillis(120), 1024,
        RequestCompletionRecorder.NOOP, method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription(
            "table-group data path is not ready (RECOVERY_UNAVAILABLE)")));
    try {
      var call = newKeepAliveCall();
      var status = new AtomicReference<Status>();
      var closed = new CountDownLatch(1);
      observeClose(call, status, closed);
      var listener = interceptor.interceptCall(call, new Metadata(), (unused, headers) -> {
        throw new AssertionError("service entered while recovery is unavailable");
      });
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(42).build());
      assertTrue(closed.await(2, TimeUnit.SECONDS));
      assertEquals(Status.Code.DEADLINE_EXCEEDED, status.get().getCode());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void unavailableKeepAliveRejectsAfterFirstMessageWithoutEnteringService() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(2), 1024, RequestCompletionRecorder.NOOP,
        method -> java.util.Optional.of(Status.UNAVAILABLE.withDescription("recovery unavailable")));
    try {
      var call = newKeepAliveCall();
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, closed, terminated);
      var entered = new AtomicInteger();
      var listener = interceptor.interceptCall(call, new Metadata(), (unusedCall, ignoredHeaders) -> {
        entered.incrementAndGet();
        return new ServerCall.Listener<>() {};
      });
      assertEquals(1, interceptor.activeRequests());
      assertFalse(terminated.await(100, TimeUnit.MILLISECONDS));
      listener.onMessage(Rpc.LeaseKeepAliveRequest.newBuilder().setID(42).build());
      assertTrue(terminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, closed.get().getCode());
      assertEquals("recovery unavailable", closed.get().getDescription());
      assertEquals(0, entered.get());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void unavailableKeepAliveWithoutMessageReleasesItsBoundedAdmission() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofMillis(100), 1024, RequestCompletionRecorder.NOOP,
        method -> java.util.Optional.of(Status.UNAVAILABLE));
    try {
      var call = newKeepAliveCall();
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, closed, terminated);
      interceptor.interceptCall(call, new Metadata(), (unusedCall, ignoredHeaders) -> {
        throw new AssertionError("rejected call entered the service");
      });
      assertTrue(terminated.await(2, TimeUnit.SECONDS));
      assertEquals(Status.Code.DEADLINE_EXCEEDED, closed.get().getCode());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void pendingUnavailableKeepAliveIsBoundedAndCancelledDuringDrain() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(10), 1024, RequestCompletionRecorder.NOOP,
        method -> java.util.Optional.of(Status.UNAVAILABLE));
    try {
      var first = newKeepAliveCall();
      var firstStatus = new AtomicReference<Status>();
      var firstClosed = new CountDownLatch(1);
      observeClose(first, firstStatus, firstClosed);
      interceptor.interceptCall(first, new Metadata(), (unusedCall, ignoredHeaders) -> {
        throw new AssertionError("rejected call entered the service");
      });

      var second = newKeepAliveCall();
      var secondStatus = new AtomicReference<Status>();
      var secondClosed = new CountDownLatch(1);
      observeClose(second, secondStatus, secondClosed);
      interceptor.interceptCall(second, new Metadata(), (unusedCall, ignoredHeaders) -> {
        throw new AssertionError("rejected call entered the service");
      });
      assertTrue(secondClosed.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, secondStatus.get().getCode());
      assertEquals(1, interceptor.activeRequests());

      interceptor.stopAcceptingRequests();
      interceptor.cancelInFlightRequests();
      assertTrue(firstClosed.await(1, TimeUnit.SECONDS));
      interceptor.drained().toCompletableFuture().get(2, TimeUnit.SECONDS);
      assertEquals(0, interceptor.activeRequests());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void runtimeAdmissionObservationFailureFailsClosed() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 1024, RequestCompletionRecorder.NOOP,
        method -> { throw new IllegalStateException("health source failed"); });
    try {
      var call = newCall(MethodDescriptor.MethodType.UNARY);
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      observeClose(call, closed, terminated);
      var entered = new AtomicInteger();
      interceptor.interceptCall(call, new Metadata(), (unusedCall, ignoredHeaders) -> {
        entered.incrementAndGet();
        return new ServerCall.Listener<>() {};
      });

      assertTrue(terminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAVAILABLE, closed.get().getCode());
      assertEquals("runtime admission is unavailable", closed.get().getDescription());
      assertEquals(1, interceptor.observationFailureCount());
      assertEquals(0, entered.get());
      assertEquals(0, interceptor.activeRequests());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void carriesEtcdTokenMetadataOnlyInsideTheRequestContext() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 1024, RequestCompletionRecorder.NOOP);
    try {
      var headers = new Metadata();
      headers.put(EtcdAuthTokenMetadata.key(), "opaque-test-token");
      var observed = new AtomicReference<java.util.Optional<String>>();
      ServerCall.Listener<byte[]> listener = interceptor.interceptCall(newCall(
          MethodDescriptor.MethodType.UNARY), headers, (call, ignoredHeaders) -> {
            observed.set(RequestScopeInterceptor.currentAuthToken());
            return new ServerCall.Listener<>() {};
          });

      assertEquals(java.util.Optional.of("opaque-test-token"), observed.get());
      listener.onCancel();
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void rejectsDuplicateEtcdTokenMetadataWithoutEnteringTheService() throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(1), 1024, RequestCompletionRecorder.NOOP);
    try {
      var headers = new Metadata();
      headers.put(EtcdAuthTokenMetadata.key(), "first-token");
      headers.put(EtcdAuthTokenMetadata.key(), "second-token");
      var closed = new AtomicReference<Status>();
      var terminated = new CountDownLatch(1);
      var call = newCall(MethodDescriptor.MethodType.UNARY);
      observeClose(call, closed, terminated);
      var entered = new AtomicInteger();
      interceptor.interceptCall(call, headers,
          (unusedCall, ignoredHeaders) -> {
            entered.incrementAndGet();
            return new ServerCall.Listener<>() {};
          });

      assertTrue(terminated.await(1, TimeUnit.SECONDS));
      assertEquals(Status.Code.UNAUTHENTICATED, closed.get().getCode());
      assertEquals("etcdserver: invalid auth token", closed.get().getDescription());
      assertEquals(0, entered.get());
    } finally {
      interceptor.close();
      scheduler.shutdownNow();
      assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private static ServerCall<byte[], byte[]> newCall(MethodDescriptor.MethodType type) {
    var call = mock(ServerCall.class);
    when(call.getMethodDescriptor()).thenReturn(methodDescriptor(type));
    return call;
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static ServerCall<Rpc.LeaseKeepAliveRequest, Rpc.LeaseKeepAliveResponse> newKeepAliveCall() {
    var call = mock(ServerCall.class);
    when(call.getMethodDescriptor()).thenReturn(keepAliveMethodDescriptor());
    return call;
  }

  private static MethodDescriptor<Rpc.LeaseKeepAliveRequest, Rpc.LeaseKeepAliveResponse>
      keepAliveMethodDescriptor() {
    return MethodDescriptor.<Rpc.LeaseKeepAliveRequest, Rpc.LeaseKeepAliveResponse>newBuilder()
        .setType(MethodDescriptor.MethodType.BIDI_STREAMING)
        .setFullMethodName("etcdserverpb.Lease/LeaseKeepAlive")
        .setRequestMarshaller(ProtoUtils.marshaller(Rpc.LeaseKeepAliveRequest.getDefaultInstance()))
        .setResponseMarshaller(ProtoUtils.marshaller(Rpc.LeaseKeepAliveResponse.getDefaultInstance()))
        .build();
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static ServerCall<Rpc.WatchRequest, Rpc.WatchResponse> newWatchCall() {
    var call = mock(ServerCall.class);
    when(call.getMethodDescriptor()).thenReturn(watchMethodDescriptor());
    return call;
  }

  private static MethodDescriptor<Rpc.WatchRequest, Rpc.WatchResponse> watchMethodDescriptor() {
    return MethodDescriptor.<Rpc.WatchRequest, Rpc.WatchResponse>newBuilder()
        .setType(MethodDescriptor.MethodType.BIDI_STREAMING)
        .setFullMethodName("etcdserverpb.Watch/Watch")
        .setRequestMarshaller(ProtoUtils.marshaller(Rpc.WatchRequest.getDefaultInstance()))
        .setResponseMarshaller(ProtoUtils.marshaller(Rpc.WatchResponse.getDefaultInstance()))
        .build();
  }

  private static MethodDescriptor<byte[], byte[]> methodDescriptor(MethodDescriptor.MethodType type) {
    MethodDescriptor.Marshaller<byte[]> bytes = new MethodDescriptor.Marshaller<>() {
      @Override public java.io.InputStream stream(byte[] value) {
        return new ByteArrayInputStream(value);
      }

      @Override public byte[] parse(java.io.InputStream stream) {
        try {
          return stream.readAllBytes();
        } catch (IOException failure) {
          throw new IllegalArgumentException("test byte stream could not be read", failure);
        }
      }
    };
    return MethodDescriptor.<byte[], byte[]>newBuilder()
        .setType(type)
        .setFullMethodName("test.Service/Call")
        .setRequestMarshaller(bytes)
        .setResponseMarshaller(bytes)
        .build();
  }

  private static ServerCallHandler<byte[], byte[]> emptyHandler() {
    return (call, headers) -> new ServerCall.Listener<>() {};
  }

  private static <RequestT, ResponseT> void observeClose(ServerCall<RequestT, ResponseT> call,
      AtomicReference<Status> terminalStatus, CountDownLatch terminated) {
    doAnswer(invocation -> {
      terminalStatus.set(invocation.getArgument(0));
      terminated.countDown();
      return null;
    }).when(call).close(any(), any());
  }

  private static final class RecordingRecorder implements RequestCompletionRecorder,
      RequestScopeInterceptor.ResourceRejectionRecorder {
    private final List<RequestScope.ResourceRejection> rejections = new ArrayList<>();
    private final CountDownLatch completionRecorded = new CountDownLatch(1);
    private String lastCompletionTraceId;

    @Override
    public void recordCompletion(MethodClass methodClass, Outcome outcome, String traceId,
        RequestScope requestScope, long elapsedNanos) {
      lastCompletionTraceId = traceId;
      completionRecorded.countDown();
    }

    @Override
    public void recordResourceRejection(RequestScope.ResourceRejection rejection) {
      rejections.add(rejection);
    }
  }
}
