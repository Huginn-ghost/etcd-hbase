package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import etcdserverpb.MaintenanceGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.grpc.service.MaintenanceService;
import io.etcdhbase.server.EtcdctlTestSupport;
import io.etcdhbase.server.observability.RequestMetrics;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises the no-owner Status projection through gRPC and the pinned etcdctl client. */
@Timeout(60)
class M3MaintenanceNoOwnerStatusIT {
  private static final String TABLE_GROUP = "status-no-owner";
  private static final long CLUSTER_ID = 101;
  private static final long MEMBER_ID = 202;
  private static final ByteKey FINGERPRINT = ByteKey.copyOf(new byte[32]);

  @Test
  void rawGrpcAndEtcdctlProjectNoOwnerWithoutInventingRaftLeadership() throws Exception {
    RequestMetrics metrics = new RequestMetrics();
    AtomicInteger ownerLookups = new AtomicInteger();
    CommitState state = CommitState.initial(FINGERPRINT, 37);
    MaintenanceAlarmReader alarms = new MaintenanceAlarmReader() {
      @Override
      public CompletableFuture<Optional<io.etcdhbase.core.membership.MaintenanceAlarm>> read(
          io.etcdhbase.core.membership.MaintenanceAlarm.Type type, RequestScope scope) {
        return CompletableFuture.completedFuture(Optional.empty());
      }

      @Override
      public CompletableFuture<List<io.etcdhbase.core.membership.MaintenanceAlarm>> readAll(
          RequestScope scope) {
        return CompletableFuture.completedFuture(List.of());
      }
    };
    var configuration = new M3MaintenanceStatusReader.Configuration(
        TABLE_GROUP, CLUSTER_ID, MEMBER_ID, "0.1.0-test", 3, metrics, Clock.systemUTC(),
        Optional::empty,
        (ownerInstance, scope) -> {
          ownerLookups.incrementAndGet();
          return CompletableFuture.completedFuture(OptionalLong.empty());
        });
    var statusReader = new M3MaintenanceStatusReader(control(state), alarms,
        scope -> CompletableFuture.completedFuture(HBaseTableGroupSizeReader.Sizes.available(11, 13)),
        configuration);
    var service = new MaintenanceService(alarms,
        (authToken, scope) -> CompletableFuture.completedFuture(
            new MaintenanceService.MaintenanceRequestAccess() {
              @Override
              public CompletableFuture<Void> revalidate(RequestScope requestScope) {
                return CompletableFuture.completedFuture(null);
              }

              @Override
              public void releaseAfterPhysicalDrain(RequestScope requestScope) { }
            }),
        scope -> CompletableFuture.completedFuture(Rpc.ResponseHeader.newBuilder()
            .setClusterId(CLUSTER_ID).setMemberId(MEMBER_ID).setRevision(37).build()),
        statusReader);

    var deadlines = new ScheduledThreadPoolExecutor(1);
    deadlines.setRemoveOnCancelPolicy(true);
    deadlines.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    var requests = new RequestScopeInterceptor(deadlines, 4, Duration.ofSeconds(10),
        1 << 20, metrics);
    io.grpc.Server server = null;
    ManagedChannel channel = null;
    try {
      server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
          .maxInboundMessageSize(1 << 20)
          .intercept(requests)
          .addService(service)
          .build()
          .start();
      channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
          .usePlaintext()
          .build();
      Rpc.StatusResponse response = MaintenanceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(10, TimeUnit.SECONDS)
          .status(Rpc.StatusRequest.getDefaultInstance());

      assertEquals(CLUSTER_ID, response.getHeader().getClusterId());
      assertEquals(MEMBER_ID, response.getHeader().getMemberId());
      assertEquals(37, response.getHeader().getRevision());
      assertEquals(0, response.getLeader());
      assertEquals(11, response.getDbSize());
      assertEquals(13, response.getDbSizeInUse());
      assertTrue(response.getErrorsList().contains("current commit owner unavailable"));
      assertTrue(response.getErrorsList().contains(
          "Raft metrics unavailable: this service does not use Raft"));
      assertFalse(response.getErrorsList().contains("table-group size metrics unavailable"));
      assertEquals(0, ownerLookups.get());

      String output = EtcdctlTestSupport.run(server.getPort(),
          "endpoint", "status", "--write-out=json");
      EtcdctlTestSupport.assertStatusMatches(output, response);
    } finally {
      if (channel != null) {
        channel.shutdownNow();
        assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
      }
      if (server != null) {
        server.shutdownNow();
        assertTrue(server.awaitTermination(10, TimeUnit.SECONDS));
      }
      deadlines.shutdownNow();
      assertTrue(deadlines.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  private static CommitControlStore control(CommitState state) {
    return new CommitControlStore() {
      @Override
      public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
        return CompletableFuture.completedFuture(Optional.of(
            new ControlSnapshot(state, new byte[] {1})));
      }

      @Override
      public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState,
          RequestScope scope) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
      }

      @Override
      public CompletableFuture<Boolean> compareAndSet(ControlSnapshot observed,
          CommitState replacement, RequestScope scope) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
      }
    };
  }
}
