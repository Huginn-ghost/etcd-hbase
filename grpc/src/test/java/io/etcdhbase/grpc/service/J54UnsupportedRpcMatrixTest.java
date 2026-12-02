package io.etcdhbase.grpc.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import etcdserverpb.ClusterGrpc;
import etcdserverpb.MaintenanceGrpc;
import etcdserverpb.Rpc;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class J54UnsupportedRpcMatrixTest {
  private static final long CALL_TIMEOUT_SECONDS = 5;
  private static final MethodDescriptor.Marshaller<byte[]> BYTE_ARRAY_MARSHALLER =
      new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
          return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
          try {
            return stream.readAllBytes();
          } catch (IOException failure) {
            throw new UncheckedIOException(failure);
          }
        }
      };

  private Server server;
  private ManagedChannel channel;

  @BeforeEach
  void startInProcessServer() throws IOException {
    String serverName = InProcessServerBuilder.generateName();
    server =
        InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .addService(new ClusterService())
            .addService(new MaintenanceService())
            .build()
            .start();
    channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
  }

  @AfterEach
  void stopInProcessServer() throws InterruptedException {
    try {
      if (channel != null) {
        channel.shutdownNow();
        assertTrue(
            channel.awaitTermination(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS),
            "in-process channel did not terminate");
      }
    } finally {
      if (server != null) {
        server.shutdownNow();
        assertTrue(
            server.awaitTermination(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS),
            "in-process server did not terminate");
      }
    }
  }

  @Test
  void unsupportedClusterMemberMutationsReturnUnimplementedWithoutResponses() throws Exception {
    ClusterGrpc.ClusterStub cluster = ClusterGrpc.newStub(channel);

    assertUnimplemented(
        "Cluster.MemberAdd",
        (StreamObserver<Rpc.MemberAddResponse> observer) ->
            cluster.memberAdd(Rpc.MemberAddRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Cluster.MemberRemove",
        (StreamObserver<Rpc.MemberRemoveResponse> observer) ->
            cluster.memberRemove(Rpc.MemberRemoveRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Cluster.MemberUpdate",
        (StreamObserver<Rpc.MemberUpdateResponse> observer) ->
            cluster.memberUpdate(Rpc.MemberUpdateRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Cluster.MemberPromote",
        (StreamObserver<Rpc.MemberPromoteResponse> observer) ->
            cluster.memberPromote(Rpc.MemberPromoteRequest.getDefaultInstance(), observer));
  }

  @Test
  void unsupportedMaintenanceRpcsReturnUnimplementedWithoutResponses() throws Exception {
    MaintenanceGrpc.MaintenanceStub maintenance = MaintenanceGrpc.newStub(channel);

    assertUnimplemented(
        "Maintenance.MoveLeader",
        (StreamObserver<Rpc.MoveLeaderResponse> observer) ->
            maintenance.moveLeader(Rpc.MoveLeaderRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Maintenance.Defragment",
        (StreamObserver<Rpc.DefragmentResponse> observer) ->
            maintenance.defragment(Rpc.DefragmentRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Maintenance.Hash",
        (StreamObserver<Rpc.HashResponse> observer) ->
            maintenance.hash(Rpc.HashRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Maintenance.HashKV",
        (StreamObserver<Rpc.HashKVResponse> observer) ->
            maintenance.hashKV(Rpc.HashKVRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Maintenance.Snapshot",
        (StreamObserver<Rpc.SnapshotResponse> observer) ->
            maintenance.snapshot(Rpc.SnapshotRequest.getDefaultInstance(), observer));
    assertUnimplemented(
        "Maintenance.Downgrade",
        (StreamObserver<Rpc.DowngradeResponse> observer) ->
            maintenance.downgrade(Rpc.DowngradeRequest.getDefaultInstance(), observer));
  }

  @Test
  void lockAndElectionMethodsAreUnregisteredAndReturnUnimplemented() throws Exception {
    assertUnregisteredService("v3lockpb.Lock/Lock", MethodDescriptor.MethodType.UNARY);
    assertUnregisteredService("v3lockpb.Lock/Unlock", MethodDescriptor.MethodType.UNARY);
    assertUnregisteredService("v3electionpb.Election/Campaign", MethodDescriptor.MethodType.UNARY);
    assertUnregisteredService("v3electionpb.Election/Proclaim", MethodDescriptor.MethodType.UNARY);
    assertUnregisteredService("v3electionpb.Election/Leader", MethodDescriptor.MethodType.UNARY);
    assertUnregisteredService(
        "v3electionpb.Election/Observe", MethodDescriptor.MethodType.SERVER_STREAMING);
    assertUnregisteredService("v3electionpb.Election/Resign", MethodDescriptor.MethodType.UNARY);
  }

  private void assertUnregisteredService(String fullMethodName, MethodDescriptor.MethodType type)
      throws Exception {
    MethodDescriptor<byte[], byte[]> method =
        MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(type)
            .setFullMethodName(fullMethodName)
            .setRequestMarshaller(BYTE_ARRAY_MARSHALLER)
            .setResponseMarshaller(BYTE_ARRAY_MARSHALLER)
            .build();

    assertUnimplemented(
        fullMethodName,
        (StreamObserver<byte[]> observer) -> {
          var call = channel.newCall(method, CallOptions.DEFAULT);
          if (type == MethodDescriptor.MethodType.UNARY) {
            ClientCalls.asyncUnaryCall(call, new byte[0], observer);
          } else if (type == MethodDescriptor.MethodType.SERVER_STREAMING) {
            ClientCalls.asyncServerStreamingCall(call, new byte[0], observer);
          } else {
            throw new IllegalArgumentException("Unsupported method type: " + type);
          }
        });
  }

  private <ResponseT> void assertUnimplemented(String method, RpcCall<ResponseT> invocation)
      throws Exception {
    CallResult<ResponseT> result = new CallResult<>();
    invocation.invoke(result);

    assertTrue(
        result.terminated.await(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS),
        method + " did not terminate");
    assertEquals(0, result.responseCount.get(), method + " returned a response");
    assertEquals(1, result.terminalCount.get(), method + " terminated more than once");
    assertFalse(result.completed.get(), method + " completed successfully");
    Throwable failure = result.failure.get();
    assertNotNull(failure, method + " did not fail");
    assertEquals(Status.Code.UNIMPLEMENTED, Status.fromThrowable(failure).getCode(), method);
  }

  @FunctionalInterface
  private interface RpcCall<ResponseT> {
    void invoke(StreamObserver<ResponseT> observer);
  }

  private static final class CallResult<ResponseT> implements StreamObserver<ResponseT> {
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final AtomicInteger responseCount = new AtomicInteger();
    private final AtomicInteger terminalCount = new AtomicInteger();
    private final AtomicBoolean completed = new AtomicBoolean();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    @Override
    public void onNext(ResponseT response) {
      responseCount.incrementAndGet();
    }

    @Override
    public void onError(Throwable error) {
      failure.set(error);
      terminalCount.incrementAndGet();
      terminated.countDown();
    }

    @Override
    public void onCompleted() {
      completed.set(true);
      terminalCount.incrementAndGet();
      terminated.countDown();
    }
  }
}
