package io.etcdhbase.grpc.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import etcdserverpb.Rpc;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ClusterServiceTest {
  @Test
  void memberListRemainsUnimplementedWithoutAnInstalledHandler() {
    AtomicReference<Throwable> failure = new AtomicReference<>();
    new ClusterService().memberList(Rpc.MemberListRequest.getDefaultInstance(), observer(
        new AtomicReference<>(), failure, new AtomicInteger()));

    assertEquals(Status.Code.UNIMPLEMENTED, Status.fromThrowable(failure.get()).getCode());
  }

  @Test
  void memberListDelegatesToTheInstalledHandler() {
    Rpc.MemberListRequest request = Rpc.MemberListRequest.newBuilder()
        .setLinearizable(false)
        .build();
    Rpc.MemberListResponse expected = Rpc.MemberListResponse.newBuilder().build();
    AtomicReference<Rpc.MemberListResponse> response = new AtomicReference<>();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicInteger completed = new AtomicInteger();
    ClusterService service = new ClusterService((actualRequest, actualObserver) -> {
      assertSame(request, actualRequest);
      actualObserver.onNext(expected);
      actualObserver.onCompleted();
    });

    service.memberList(request, observer(response, failure, completed));

    assertSame(expected, response.get());
    assertNull(failure.get());
    assertEquals(1, completed.get());
  }

  private static StreamObserver<Rpc.MemberListResponse> observer(
      AtomicReference<Rpc.MemberListResponse> response, AtomicReference<Throwable> failure,
      AtomicInteger completed) {
    return new StreamObserver<>() {
      @Override
      public void onNext(Rpc.MemberListResponse value) {
        response.set(value);
      }

      @Override
      public void onError(Throwable value) {
        failure.set(value);
      }

      @Override
      public void onCompleted() {
        completed.incrementAndGet();
      }
    };
  }
}
