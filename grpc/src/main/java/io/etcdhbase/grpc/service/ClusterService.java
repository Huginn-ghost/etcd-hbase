package io.etcdhbase.grpc.service;

import etcdserverpb.ClusterGrpc;
import etcdserverpb.Rpc;
import io.grpc.stub.StreamObserver;
import java.util.Objects;
import java.util.function.BiConsumer;

/** M0 Cluster service surface with explicit handlers for the implemented operations. */
public final class ClusterService extends ClusterGrpc.ClusterImplBase {
  private final BiConsumer<Rpc.MemberListRequest, StreamObserver<Rpc.MemberListResponse>>
      memberListHandler;

  /** Keeps the protocol-only skeleton explicitly unimplemented. */
  public ClusterService() {
    this.memberListHandler = null;
  }

  /** Installs the table-group member-list handler; member mutation RPCs remain unimplemented. */
  public ClusterService(
      BiConsumer<Rpc.MemberListRequest, StreamObserver<Rpc.MemberListResponse>> memberListHandler) {
    this.memberListHandler = Objects.requireNonNull(memberListHandler, "memberListHandler");
  }

  @Override
  public void memberAdd(
      Rpc.MemberAddRequest request, StreamObserver<Rpc.MemberAddResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Cluster.MemberAdd");
  }

  @Override
  public void memberRemove(
      Rpc.MemberRemoveRequest request, StreamObserver<Rpc.MemberRemoveResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Cluster.MemberRemove");
  }

  @Override
  public void memberUpdate(
      Rpc.MemberUpdateRequest request, StreamObserver<Rpc.MemberUpdateResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Cluster.MemberUpdate");
  }

  @Override
  public void memberList(
      Rpc.MemberListRequest request, StreamObserver<Rpc.MemberListResponse> responseObserver) {
    if (memberListHandler == null) {
      UnimplementedStreams.failUnary(responseObserver, "Cluster.MemberList");
    } else {
      memberListHandler.accept(request, responseObserver);
    }
  }

  @Override
  public void memberPromote(
      Rpc.MemberPromoteRequest request,
      StreamObserver<Rpc.MemberPromoteResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Cluster.MemberPromote");
  }
}
