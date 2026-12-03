package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import etcdserverpb.MaintenanceGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.CredentialEnvelope;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.EtcdAuthTokenMetadata;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.hbase.codec.MaintenanceAlarmMessages;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class M3TableGroupRuntimeMaintenanceServiceTest {
  private static final String TABLE_GROUP = "alarm-group";
  private static final String AUTH_TOKEN = "opaque-alarm-token";
  private static final long CLUSTER_ID = 101;
  private static final long MEMBER_ID = 202;
  private static final long PUBLISHED_REVISION = 37;
  private static final AuthenticationScope AUTH_SCOPE =
      new AuthenticationScope(TABLE_GROUP, "alarm-profile");
  private static final ByteKey SERVICE_AUTHORIZATION = ByteKey.copyOf(new byte[32]);

  @Test
  void readsExistingAlarmRecordsWithJ50AuthorizationAndAuthoritativeHeader() throws Exception {
    try (var fixture = new AlarmReadFixture()) {
      Rpc.AlarmResponse response = fixture.readAlarms();

      fixture.assertAuthoritativeResponse(response);
      fixture.assertJ50AuthorizationAndReadOrder();
      fixture.assertAlarmRecordsWereNotWritten();
      fixture.awaitRequestCleanup();
      fixture.assertAuthorizedIdentitiesReleased();
    }
  }

  @Test
  void keepsAlarmUnimplementedWhenSystemRecordCapabilityIsAbsent() throws Exception {
    var records = mock(HBaseSystemRecordStore.class);
    when(records.supportsMaintenanceAlarms()).thenReturn(false);
    var control = mock(HBaseCommitControlStore.class);
    var stores = mock(TableGroupStores.class);
    when(stores.records()).thenReturn(records);
    when(stores.control()).thenReturn(control);

    var service = M3TableGroupRuntime.createMaintenanceService(stores, TABLE_GROUP,
        identity("service", "service-context"), SERVICE_AUTHORIZATION, null,
        ignored -> {}, MEMBER_ID);

    try (var rpc = new RpcFixture(service)) {
      var failure = assertThrows(StatusRuntimeException.class, rpc::getAlarmsWithoutToken);
      assertEquals(Status.Code.UNIMPLEMENTED, failure.getStatus().getCode());
    }

    verify(records, never()).read(any(), any(), any());
    verify(control, never()).read(any(RequestScope.class));
  }

  private static CompletableFuture<Optional<ByteKey>> record(MaintenanceAlarm alarm) {
    return CompletableFuture.completedFuture(
        Optional.of(ByteKey.copyOf(MaintenanceAlarmMessages.encode(alarm))));
  }

  private static ByteKey alarmIdentity(MaintenanceAlarm.Type type) {
    return ByteKey.copyOf(new byte[] {(byte) type.storageCode()});
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type, int fingerprintByte) {
    byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    fingerprint[0] = (byte) fingerprintByte;
    return new MaintenanceAlarm(type, "maintenance-test", ByteKey.copyOf(fingerprint), 1);
  }

  private static AuthSession authSession() {
    var envelope = new CredentialEnvelope("key-1", CredentialEnvelope.CURRENT_AAD_VERSION,
        new byte[CredentialEnvelope.NONCE_BYTES], new byte[CredentialEnvelope.TAG_BYTES]);
    return new AuthSession(ByteKey.copyOf(new byte[16]), ByteKey.copyOf(new byte[32]),
        ByteKey.copyOf(new byte[32]), "trust-domain", "hbase-provider", AUTH_SCOPE,
        ByteKey.copyOf(new byte[32]), 0, 1, 1, Long.MAX_VALUE, 0, 1,
        AuthSession.Status.ACTIVE, envelope);
  }

  private static AuthSessionService.ResolvedIdentity resolvedIdentity(AuthSession session,
      AuthorizedBackendIdentity identity) {
    var resolved = mock(AuthSessionService.ResolvedIdentity.class);
    when(resolved.session()).thenReturn(session);
    when(resolved.identity()).thenReturn(identity);
    when(resolved.release()).thenReturn(CompletableFuture.completedFuture(null));
    return resolved;
  }

  private static AuthorizedBackendIdentity identity(String subject, String context) {
    return new AuthorizedBackendIdentity("hbase-provider", subject, context,
        AUTH_SCOPE, Set.of(TABLE_GROUP), 1);
  }

  private static final class AlarmReadFixture implements AutoCloseable {
    private final HBaseSystemRecordStore records;
    private final HBaseCommitControlStore control;
    private final AuthSessionService sessions;
    private final AuthSession session;
    private final AuthSessionService.ResolvedIdentity authorized;
    private final AuthSessionService.ResolvedIdentity revalidated;
    private final RpcFixture rpc;

    private AlarmReadFixture() throws Exception {
      records = mock(HBaseSystemRecordStore.class);
      when(records.supportsMaintenanceAlarms()).thenReturn(true);
      control = mock(HBaseCommitControlStore.class);
      var stores = mock(TableGroupStores.class);
      when(stores.records()).thenReturn(records);
      when(stores.control()).thenReturn(control);
      when(stores.clusterId()).thenReturn(CLUSTER_ID);
      var state = CommitState.initial(ByteKey.copyOf(new byte[32]), PUBLISHED_REVISION);
      when(control.read(any(RequestScope.class))).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(state, new byte[] {1}))));

      stubAlarmRecord(MaintenanceAlarm.Type.NOSPACE, 1);
      stubAlarmRecord(MaintenanceAlarm.Type.CORRUPT, 2);

      sessions = mock(AuthSessionService.class);
      session = authSession();
      var tokenIdentity = identity("customer", "token-context");
      authorized = resolvedIdentity(session, tokenIdentity);
      revalidated = resolvedIdentity(session, tokenIdentity);
      when(sessions.resolve(eq(AUTH_TOKEN), any(RequestScope.class)))
          .thenReturn(CompletableFuture.completedFuture(authorized));
      when(sessions.resolveByDigest(eq(session.tokenDigest()), any(RequestScope.class)))
          .thenReturn(CompletableFuture.completedFuture(revalidated));

      var service = M3TableGroupRuntime.createMaintenanceService(stores, TABLE_GROUP,
          identity("service", "service-context"), SERVICE_AUTHORIZATION, sessions,
          ignored -> {}, MEMBER_ID);
      clearInvocations(records, control, sessions);
      rpc = new RpcFixture(service);
    }

    private void stubAlarmRecord(MaintenanceAlarm.Type type, int fingerprintByte) {
      when(records.read(eq(SystemRecordType.MAINTENANCE_ALARM),
          eq(alarmIdentity(type)), any(RequestScope.class)))
          .thenReturn(record(alarm(type, fingerprintByte)));
    }

    private Rpc.AlarmResponse readAlarms() {
      return rpc.getAlarms(AUTH_TOKEN);
    }

    private void assertAuthoritativeResponse(Rpc.AlarmResponse response) {
      assertEquals(CLUSTER_ID, response.getHeader().getClusterId());
      assertEquals(MEMBER_ID, response.getHeader().getMemberId());
      assertEquals(PUBLISHED_REVISION, response.getHeader().getRevision());
      assertEquals(2, response.getAlarmsCount());
      assertEquals(MEMBER_ID, response.getAlarms(0).getMemberID());
      assertEquals(Rpc.AlarmType.NOSPACE, response.getAlarms(0).getAlarm());
      assertEquals(MEMBER_ID, response.getAlarms(1).getMemberID());
      assertEquals(Rpc.AlarmType.CORRUPT, response.getAlarms(1).getAlarm());
    }

    private void assertJ50AuthorizationAndReadOrder() {
      InOrder order = inOrder(sessions, control, records);
      order.verify(sessions).resolve(eq(AUTH_TOKEN), any(RequestScope.class));
      order.verify(control).read(any(RequestScope.class));
      order.verify(records).read(eq(SystemRecordType.MAINTENANCE_ALARM),
          eq(alarmIdentity(MaintenanceAlarm.Type.NOSPACE)), any(RequestScope.class));
      order.verify(records).read(eq(SystemRecordType.MAINTENANCE_ALARM),
          eq(alarmIdentity(MaintenanceAlarm.Type.CORRUPT)), any(RequestScope.class));
      order.verify(sessions).resolveByDigest(eq(session.tokenDigest()), any(RequestScope.class));
    }

    private void assertAlarmRecordsWereNotWritten() {
      verify(records, never()).createIfAbsent(any(), any(), any(), any());
      verify(records, never()).compareAndSet(any(), any(), any(), any(), any());
    }

    private void awaitRequestCleanup() {
      rpc.awaitRequestCleanup();
    }

    private void assertAuthorizedIdentitiesReleased() {
      verify(authorized).release();
      verify(revalidated).release();
    }

    @Override
    public void close() throws Exception {
      rpc.close();
    }
  }

  private static final class RpcFixture implements AutoCloseable {
    private final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1);
    private final RequestScopeInterceptor requests = new RequestScopeInterceptor(deadlines, 4,
        Duration.ofSeconds(5), 1 << 20, new RequestMetrics());
    private final Server server;
    private final ManagedChannel channel;

    private RpcFixture(io.etcdhbase.grpc.service.MaintenanceService service) throws Exception {
      deadlines.setRemoveOnCancelPolicy(true);
      deadlines.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
      server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
          .maxInboundMessageSize(1 << 20)
          .intercept(requests)
          .addService(service)
          .build()
          .start();
      channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
          .usePlaintext()
          .build();
    }

    Rpc.AlarmResponse getAlarms(String token) {
      var headers = new Metadata();
      headers.put(EtcdAuthTokenMetadata.key(), token);
      return MaintenanceGrpc.newBlockingStub(channel)
          .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
          .withDeadlineAfter(5, TimeUnit.SECONDS)
          .alarm(alarmRequest());
    }

    Rpc.AlarmResponse getAlarmsWithoutToken() {
      return MaintenanceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(5, TimeUnit.SECONDS)
          .alarm(alarmRequest());
    }

    private void awaitRequestCleanup() {
      requests.close();
    }

    private static Rpc.AlarmRequest alarmRequest() {
      return Rpc.AlarmRequest.newBuilder()
          .setAction(Rpc.AlarmRequest.AlarmAction.GET)
          .setMemberID(0)
          .setAlarm(Rpc.AlarmType.NONE)
          .build();
    }

    @Override
    public void close() throws Exception {
      channel.shutdown();
      if (!channel.awaitTermination(3, TimeUnit.SECONDS)) {
        channel.shutdownNow();
        if (!channel.awaitTermination(3, TimeUnit.SECONDS)) {
          throw new IllegalStateException("test gRPC channel did not terminate");
        }
      }
      server.shutdown();
      if (!server.awaitTermination(3, TimeUnit.SECONDS)) {
        server.shutdownNow();
        if (!server.awaitTermination(3, TimeUnit.SECONDS)) {
          throw new IllegalStateException("test gRPC server did not terminate");
        }
      }
      requests.close();
      deadlines.shutdown();
      if (!deadlines.awaitTermination(3, TimeUnit.SECONDS)) {
        deadlines.shutdownNow();
        if (!deadlines.awaitTermination(3, TimeUnit.SECONDS)) {
          throw new IllegalStateException("test deadline executor did not terminate");
        }
      }
    }
  }
}
