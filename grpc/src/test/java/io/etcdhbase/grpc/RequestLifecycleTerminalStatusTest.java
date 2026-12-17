package io.etcdhbase.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.core.request.RequestScope;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.Status;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class RequestLifecycleTerminalStatusTest {
  @Test
  void transportCompletionDuringDeadlineCloseKeepsCancellation() throws Exception {
    verifyCompletionDuringClose(Status.DEADLINE_EXCEEDED,
        RequestCompletionRecorder.Outcome.DEADLINE_EXCEEDED, true);
  }

  @Test
  void transportCompletionDuringErrorCloseKeepsOriginalOutcome() throws Exception {
    verifyCompletionDuringClose(Status.INTERNAL, RequestCompletionRecorder.Outcome.BACKEND_FAILURE, false);
  }

  private void verifyCompletionDuringClose(Status status, RequestCompletionRecorder.Outcome expected,
      boolean cancelled) throws Exception {
    var scheduler = new ScheduledThreadPoolExecutor(1);
    var recorded = new CountDownLatch(1);
    var outcome = new AtomicReference<RequestCompletionRecorder.Outcome>();
    var scope = new AtomicReference<RequestScope>();
    var observed = new AtomicReference<ServerCall<Rpc.RangeRequest, Rpc.RangeResponse>>();
    var listener = new AtomicReference<ServerCall.Listener<Rpc.RangeRequest>>();
    @SuppressWarnings("unchecked")
    ServerCall<Rpc.RangeRequest, Rpc.RangeResponse> call = mock(ServerCall.class);
    when(call.getMethodDescriptor()).thenReturn(KVGrpc.getRangeMethod());
    try (var interceptor = new RequestScopeInterceptor(scheduler, 1, Duration.ofSeconds(10),
        1024, (method, result, trace, request, elapsed) -> {
          outcome.set(result);
          recorded.countDown();
        })) {
      doAnswer(invocation -> {
        listener.get().onComplete();
        return null;
      }).when(call).close(any(Status.class), any(Metadata.class));
      listener.set(interceptor.interceptCall(call, new Metadata(), (wrapped, headers) -> {
        observed.set(wrapped);
        scope.set(RequestScopeInterceptor.currentScope());
        return new ServerCall.Listener<>() {};
      }));
      observed.get().close(status, new Metadata());
      assertTrue(recorded.await(5, TimeUnit.SECONDS));
      if (cancelled) assertTrue(scope.get().isCancelled());
      else assertFalse(scope.get().isCancelled());
      assertEquals(expected, outcome.get());
    } finally {
      scheduler.shutdownNow();
    }
  }
}
