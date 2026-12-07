package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/** Exercises real Netty serialization; the response is from an already committed fixture call. */
final class M3NettyResponseProbe {
  @FunctionalInterface
  interface Responder<T> {
    void send(RequestScope scope, StreamObserver<T> response) throws Exception;
  }

  private M3NettyResponseProbe() {}

  static void verifyCancellationDuringSerialization(Responder<Rpc.PutResponse> responder,
      LongSupplier allocatedBytes) throws Exception {
    verify(KVGrpc.getPutMethod(), Rpc.PutRequest.newBuilder()
        .setKey(com.google.protobuf.ByteString.copyFromUtf8("probe")).build(), responder, allocatedBytes, false);
  }

  static void verifyDrainDuringSerialization(Responder<Rpc.PutResponse> responder,
      LongSupplier allocatedBytes) throws Exception {
    verify(KVGrpc.getPutMethod(), Rpc.PutRequest.newBuilder()
        .setKey(com.google.protobuf.ByteString.copyFromUtf8("probe")).build(), responder, allocatedBytes, true);
  }

  static void verifyTxnCancellationDuringSerialization(Responder<Rpc.TxnResponse> responder,
      LongSupplier allocatedBytes) throws Exception {
    verify(KVGrpc.getTxnMethod(), Rpc.TxnRequest.getDefaultInstance(), responder, allocatedBytes, false);
  }

  private static <Request, Response> void verify(MethodDescriptor<Request, Response> original,
      Request request, Responder<Response> responder, LongSupplier allocatedBytes, boolean drain) throws Exception {
    var probe = new Probe<>(original, request, responder, allocatedBytes);
    try {
      probe.start();
      probe.verifyCancellation(drain);
    } finally {
      probe.close();
    }
  }

  /** Owns the server, client and executors for one serialization probe. */
  private static final class Probe<Request, Response> implements AutoCloseable {
    private final MethodDescriptor<Request, Response> original;
    private final Request request;
    private final Responder<Response> responder;
    private final LongSupplier allocatedBytes;
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch cancelled = new CountDownLatch(1);
    private final CountDownLatch completed = new CountDownLatch(1);
    private final AtomicReference<RequestScope> requestScope = new AtomicReference<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1);
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(1), Thread.ofPlatform().daemon().name("m3-netty-probe-", 0).factory());
    private final RequestScopeInterceptor interceptor = new RequestScopeInterceptor(scheduler, 1,
        Duration.ofSeconds(30), 1024, (method, outcome, trace, scope, elapsed) -> completed.countDown());
    private MethodDescriptor<Request, Response> descriptor;
    private Server server;
    private ManagedChannel channel;

    private Probe(MethodDescriptor<Request, Response> original, Request request,
        Responder<Response> responder, LongSupplier allocatedBytes) {
      this.original = original;
      this.request = request;
      this.responder = responder;
      this.allocatedBytes = allocatedBytes;
    }

    private void start() throws IOException {
      descriptor = original.toBuilder(original.getRequestMarshaller(),
          slowMarshaller(original.getResponseMarshaller(), entered, release)).build();
      server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
          .intercept(interceptor).addService(service()).build().start();
      channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
    }

    private ServerServiceDefinition service() {
      return ServerServiceDefinition.builder(KVGrpc.SERVICE_NAME)
          .addMethod(descriptor, ServerCalls.asyncUnaryCall((request, response) -> {
            RequestScope scope = RequestScopeInterceptor.currentScope();
            requestScope.set(scope);
            scope.registerCleanup(cancelled::countDown);
            workers.execute(() -> send(scope, response));
          })).build();
    }

    private void send(RequestScope scope, StreamObserver<Response> response) {
      try {
        responder.send(scope, response);
      } catch (Throwable problem) {
        failure.set(problem);
        if (!scope.isClosed()) response.onError(problem);
      }
    }

    private void verifyCancellation(boolean drain) throws Exception {
      ClientCall<Request, Response> call = channel.newCall(descriptor, CallOptions.DEFAULT);
      call.start(new ClientCall.Listener<>() {
        @Override public void onClose(Status status, Metadata trailers) {}
      }, new Metadata());
      call.request(1);
      call.sendMessage(request);
      call.halfClose();
      assertTrue(entered.await(10, TimeUnit.SECONDS), "Netty did not begin response serialization");
      if (drain) {
        interceptor.stopAcceptingRequests();
        interceptor.cancelInFlightRequests();
      } else {
        call.cancel("synthetic cancellation", null);
      }
      assertTrue(cancelled.await(10, TimeUnit.SECONDS), "server did not observe cancellation");
      assertTrue(allocatedBytes.getAsLong() > 0, "response bytes must remain accounted");
      assertFalse(requestScope.get().cleanupCompletion().toCompletableFuture().isDone());
      assertFalse(completed.await(100, TimeUnit.MILLISECONDS), "request permit was released early");
      if (drain) assertFalse(interceptor.drained().toCompletableFuture().isDone());
      release.countDown();
      requestScope.get().cleanupCompletion().toCompletableFuture().get(10, TimeUnit.SECONDS);
      assertTrue(completed.await(10, TimeUnit.SECONDS));
      if (drain) interceptor.drained().toCompletableFuture().get(10, TimeUnit.SECONDS);
      assertNull(failure.get());
    }

    @Override public void close() throws InterruptedException {
      release.countDown();
      if (channel != null) {
        channel.shutdownNow();
        channel.awaitTermination(10, TimeUnit.SECONDS);
      }
      if (server != null) {
        server.shutdownNow();
        server.awaitTermination(10, TimeUnit.SECONDS);
      }
      workers.shutdownNow();
      workers.awaitTermination(10, TimeUnit.SECONDS);
      interceptor.close();
      scheduler.shutdownNow();
      scheduler.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  private static <Response> MethodDescriptor.Marshaller<Response> slowMarshaller(
      MethodDescriptor.Marshaller<Response> delegate, CountDownLatch entered,
      CountDownLatch release) {
    return new MethodDescriptor.Marshaller<>() {
      @Override public InputStream stream(Response value) {
        return new FilterInputStream(delegate.stream(value)) {
          private final AtomicBoolean firstRead = new AtomicBoolean(true);

          @Override public int read() throws IOException {
            waitOnce();
            return in.read();
          }

          @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            waitOnce();
            return in.read(bytes, offset, length);
          }

          private void waitOnce() throws IOException {
            if (!firstRead.compareAndSet(true, false)) return;
            entered.countDown();
            try {
              if (!release.await(10, TimeUnit.SECONDS)) throw new IOException("serialization stalled");
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IOException("serialization interrupted", interrupted);
            }
          }
        };
      }

      @Override public Response parse(InputStream input) { return delegate.parse(input); }
    };
  }
}
