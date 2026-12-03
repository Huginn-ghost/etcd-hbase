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
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.grpc.service.MaintenanceService;
import io.etcdhbase.server.EtcdctlTestSupport;
import io.etcdhbase.server.observability.RequestMetrics;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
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
    try (var fixture = NoOwnerStatusFixture.start()) {
      Rpc.StatusResponse response = fixture.readStatusViaRawGrpc();

      assertNoOwnerStatus(response, fixture.ownerLookupCount());
      EtcdctlTestSupport.assertStatusMatches(fixture.readStatusViaEtcdctl(), response);
    }
  }

  private static void assertNoOwnerStatus(Rpc.StatusResponse response, int ownerLookups) {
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
    assertEquals(0, ownerLookups);
  }

  private static MaintenanceAlarmReader emptyAlarmReader() {
    return new MaintenanceAlarmReader() {
      @Override
      public CompletableFuture<Optional<MaintenanceAlarm>> read(
          MaintenanceAlarm.Type type, RequestScope scope) {
        return CompletableFuture.completedFuture(Optional.empty());
      }

      @Override
      public CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope scope) {
        return CompletableFuture.completedFuture(List.of());
      }
    };
  }

  private static M3MaintenanceStatusReader createStatusReader(
      MaintenanceAlarmReader alarms, RequestMetrics metrics, AtomicInteger ownerLookups) {
    CommitState state = CommitState.initial(FINGERPRINT, 37);
    var configuration = new M3MaintenanceStatusReader.Configuration(
        TABLE_GROUP, CLUSTER_ID, MEMBER_ID, "0.1.0-test", 3, metrics, Clock.systemUTC(),
        Optional::empty,
        (ownerInstance, scope) -> {
          ownerLookups.incrementAndGet();
          return CompletableFuture.completedFuture(OptionalLong.empty());
        });
    return new M3MaintenanceStatusReader(control(state), alarms,
        scope -> CompletableFuture.completedFuture(HBaseTableGroupSizeReader.Sizes.available(11, 13)),
        configuration);
  }

  private static MaintenanceService createMaintenanceService(
      RequestMetrics metrics, AtomicInteger ownerLookups) {
    MaintenanceAlarmReader alarms = emptyAlarmReader();
    M3MaintenanceStatusReader statusReader = createStatusReader(alarms, metrics, ownerLookups);
    return new MaintenanceService(alarms,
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

  private static final class NoOwnerStatusFixture implements AutoCloseable {
    private final RequestMetrics metrics = new RequestMetrics();
    private final AtomicInteger ownerLookups = new AtomicInteger();
    private final ScheduledThreadPoolExecutor deadlines = createDeadlineExecutor();
    private final RequestScopeInterceptor requests = new RequestScopeInterceptor(deadlines, 4,
        Duration.ofSeconds(10), 1 << 20, metrics);
    private final MaintenanceService service = createMaintenanceService(metrics, ownerLookups);
    private Server server;
    private ManagedChannel channel;

    private static NoOwnerStatusFixture start() throws Exception {
      var fixture = new NoOwnerStatusFixture();
      try {
        fixture.server = startGrpcServer(fixture.service, fixture.requests);
        fixture.channel = openChannel(fixture.server.getPort());
        return fixture;
      } catch (Exception | Error failure) {
        fixture.closeAfterFailure(failure);
        throw failure;
      }
    }

    private static ScheduledThreadPoolExecutor createDeadlineExecutor() {
      var executor = new ScheduledThreadPoolExecutor(1);
      executor.setRemoveOnCancelPolicy(true);
      executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
      return executor;
    }

    private static Server startGrpcServer(
        MaintenanceService service, RequestScopeInterceptor requests) throws IOException {
      return NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
          .maxInboundMessageSize(1 << 20)
          .intercept(requests)
          .addService(service)
          .build()
          .start();
    }

    private static ManagedChannel openChannel(int port) {
      return NettyChannelBuilder.forAddress("127.0.0.1", port)
          .usePlaintext()
          .build();
    }

    Rpc.StatusResponse readStatusViaRawGrpc() {
      return MaintenanceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(10, TimeUnit.SECONDS)
          .status(Rpc.StatusRequest.getDefaultInstance());
    }

    String readStatusViaEtcdctl() throws Exception {
      return EtcdctlTestSupport.run(server.getPort(),
          "endpoint", "status", "--write-out=json");
    }

    int ownerLookupCount() {
      return ownerLookups.get();
    }

    private void closeAfterFailure(Throwable failure) {
      try {
        close();
      } catch (Exception cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      }
    }

    @Override
    public void close() throws Exception {
      Exception cleanupFailure = null;
      cleanupFailure = closeAndRecord(cleanupFailure, this::stopChannel);
      cleanupFailure = closeAndRecord(cleanupFailure, this::stopServer);
      cleanupFailure = closeAndRecord(cleanupFailure, requests::close);
      cleanupFailure = closeAndRecord(cleanupFailure, this::stopDeadlines);
      if (cleanupFailure != null) throw cleanupFailure;
    }

    private void stopChannel() throws InterruptedException {
      if (channel == null) return;
      channel.shutdownNow();
      if (!channel.awaitTermination(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("test gRPC channel did not terminate");
      }
    }

    private void stopServer() throws InterruptedException {
      if (server == null) return;
      server.shutdownNow();
      if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("test gRPC server did not terminate");
      }
    }

    private void stopDeadlines() throws InterruptedException {
      deadlines.shutdownNow();
      if (!deadlines.awaitTermination(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("test deadline executor did not terminate");
      }
    }

    private static Exception closeAndRecord(Exception priorFailure, CleanupStep step) {
      try {
        step.run();
      } catch (Exception cleanupFailure) {
        if (priorFailure == null) return cleanupFailure;
        priorFailure.addSuppressed(cleanupFailure);
      }
      return priorFailure;
    }

    @FunctionalInterface
    private interface CleanupStep {
      void run() throws Exception;
    }
  }
}
