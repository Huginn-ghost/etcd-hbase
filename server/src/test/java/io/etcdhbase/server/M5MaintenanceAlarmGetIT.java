package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import etcdserverpb.MaintenanceGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.membership.MaintenanceAlarmStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.service.AuthService;
import io.etcdhbase.grpc.service.ClusterService;
import io.etcdhbase.grpc.service.KvService;
import io.etcdhbase.grpc.service.LeaseService;
import io.etcdhbase.grpc.service.MaintenanceService;
import io.etcdhbase.grpc.service.WatchService;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseMaintenanceAlarmStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** J54 Alarm GET wire and durable-read acceptance against a real table-group store. */
@Timeout(600)
class M5MaintenanceAlarmGetIT {
  private static final SnapshotPinConfiguration PINS =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));
  private static final RuntimeConfiguration.ResourceBudgets RESOURCES =
      new RuntimeConfiguration.ResourceBudgets(65_536, 2, 30_000, 4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS);
  private static final Duration RPC_TIMEOUT = Duration.ofSeconds(15);

  @Test
  void rawGrpcAndEtcdctlReadPersistedAlarmsWithoutChangingCatalogOrRevision() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        runLayout(cluster, file);
      }
    }
  }

  @Test
  void statusAndAlarmReadsStayIsolatedBetweenTableGroups() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      int clientPort = cluster.clientConfiguration()
          .getInt("hbase.zookeeper.property.clientPort", -1);
      InitializationConfiguration initialization = initializationWithTwoGroups(
          "history-table.json", clientPort);
      M3RuntimeConfiguration activation = M3TableGroupRuntimeIT.activation("1");
      PreparedGroup first = prepareGroup(cluster, initialization, "status-a", activation, true);
      PreparedGroup second = prepareGroup(cluster, initialization, "status-b", activation, false);
      RuntimeConfiguration runtime = runtimeConfiguration(initialization, List.of(
          listener("status-a", first.tableGroupId()), listener("status-b", second.tableGroupId())));

      try (RuntimeServer server = RuntimeServer.startM3(runtime, activation)) {
        assertTrue(server.dataReady());
        assertEquals(2, server.boundListeners().size());
        Rpc.StatusResponse firstStatus = assertGroupEndpointReads(server, 0, first, true);
        Rpc.StatusResponse secondStatus = assertGroupEndpointReads(server, 1, second, false);
        assertNotEquals(firstStatus.getHeader().getClusterId(),
            secondStatus.getHeader().getClusterId());
      }
    }
  }

  @Test
  void rawGrpcAuthorizationDenialDoesNotReadAlarmRecords() throws Exception {
    var reads = new AtomicInteger();
    MaintenanceAlarmReader alarmReader = new MaintenanceAlarmReader() {
      @Override
      public CompletableFuture<Optional<MaintenanceAlarm>> read(
          MaintenanceAlarm.Type type, RequestScope scope) {
        reads.incrementAndGet();
        return CompletableFuture.completedFuture(Optional.empty());
      }

      @Override
      public CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope scope) {
        reads.incrementAndGet();
        return CompletableFuture.completedFuture(List.of());
      }
    };
    var service = new MaintenanceService(alarmReader,
        (token, scope) -> CompletableFuture.failedFuture(
            new BackendFailure(BackendFailure.Category.PERMISSION)),
        scope -> CompletableFuture.completedFuture(Rpc.ResponseHeader.newBuilder()
            .setClusterId(1).setMemberId(1).setRevision(1).build()));

    try (Bootstrap server = Bootstrap.startConfigured(listener("j54-alarm-denied", "denied"),
        RESOURCES, new KvService(), new LeaseService(), new WatchService(), new AuthService(),
        new ClusterService(), service, new RequestMetrics())) {
      ManagedChannel channel = channel(server);
      try {
        StatusRuntimeException failure = assertThrows(StatusRuntimeException.class,
            () -> maintenanceStub(channel).alarm(getAllAlarmsRequest()));
        assertEquals(Status.Code.PERMISSION_DENIED, Status.fromThrowable(failure).getCode());
        assertEquals("etcdserver: permission denied", Status.fromThrowable(failure).getDescription());
        assertEquals(0, reads.get());
      } finally {
        close(channel);
      }
    }
  }

  private static void runLayout(TemporaryHBaseClusterProcess cluster, String file)
      throws Exception {
    int clientPort = cluster.clientConfiguration()
        .getInt("hbase.zookeeper.property.clientPort", -1);
    InitializationConfiguration initialization = initialization(file, clientPort);
    var plan = M3TableGroupPlan.from(TableGroupPlanFactory.create(initialization, "local", null));
    var authentication = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(),
            authentication, cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
            1, 1, Duration.ofSeconds(30));
         var credentials = new BackendCredentials("m5-alarm-get-fixture", new char[0])) {
      var identity = provider.authenticate(credentials, authentication)
          .toCompletableFuture().get(30, TimeUnit.SECONDS);
      M3RuntimeConfiguration activation = M3TableGroupRuntimeIT.activation("1");
      var initialized = M3TableGroupInitializer.initializeFresh(plan,
          "sha256:" + plan.source().fingerprint(), identity, provider,
          activation.pinConfiguration());
      enableMaintenanceAlarms(cluster, plan);
      persistAlarms(provider, identity, plan);

      AlarmSnapshot before = readSnapshot(provider, identity, plan);
      RuntimeConfiguration runtimeConfiguration = runtimeConfiguration(initialization);
      try (RuntimeServer server = RuntimeServer.startM3(runtimeConfiguration, activation)) {
        assertTrue(server.dataReady());
        int port = server.boundListeners().getFirst().port();
        ManagedChannel channel = channel(port);
        try {
          assertResponses(maintenanceStub(channel), initialized.clusterId(),
              activation.memberIdBits(), before.publishedRevision());
          Rpc.StatusResponse expectedStatus = assertStatus(maintenanceStub(channel), server,
              plan.source().tableGroupId(),
              initialized.clusterId(), activation.memberIdBits(), before.publishedRevision());
          String output = runEtcdctlAlarmList(port);
          assertTrue(output.contains("NOSPACE"), "etcdctl output did not contain NOSPACE");
          assertTrue(output.contains("CORRUPT"), "etcdctl output did not contain CORRUPT");
          EtcdctlTestSupport.assertStatusMatches(runEtcdctlEndpointStatus(port), expectedStatus);
        } finally {
          close(channel);
        }
      }
      assertEquals(before, readSnapshot(provider, identity, plan),
          "Alarm GET and etcdctl alarm list must not mutate persisted alarms or revision");
    }
  }

  private static InitializationConfiguration initialization(String file, int clientPort)
      throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "j05", file)));
    String namespace = "m5_alarm_" + java.util.UUID.randomUUID().toString().replace("-", "");
    ObjectNode backend = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    backend.put("namespace", namespace).put("quorum", "127.0.0.1")
        .put("client_port", clientPort);
    ObjectNode salt = (ObjectNode) tree.withArray("salt_profiles").get(0);
    String saltId = "crc32-sixteen-buckets";
    salt.put("id", saltId).put("bucket_count", 16);
    var splitKeys = salt.putArray("split_keys_hex");
    for (int bucket = 1; bucket < 16; bucket++) {
      splitKeys.add(String.format("%04x", bucket));
    }
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("salt_profile_id", saltId);
    ((ObjectNode) group.get("system_table")).set("split_keys_hex", splitKeys.deepCopy());
    for (var candidate : group.withArray("history_candidates")) {
      for (var table : candidate.withArray("tables")) {
        ((ObjectNode) table).set("split_keys_hex", splitKeys.deepCopy());
      }
    }
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    return new InitializationConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  private static RuntimeConfiguration runtimeConfiguration(InitializationConfiguration initial) {
    return runtimeConfiguration(initial, List.of(listener("j54-alarm-get", "local")));
  }

  private static RuntimeConfiguration runtimeConfiguration(InitializationConfiguration initial,
      List<RuntimeConfiguration.Listener> listeners) {
    return new RuntimeConfiguration(initial.schemaVersion(), listeners, initial.hbaseProfiles(),
        initial.saltProfiles(), initial.tableGroups(), RESOURCES);
  }

  private static InitializationConfiguration initializationWithTwoGroups(
      String file, int clientPort) throws Exception {
    InitializationConfiguration initial = initialization(file, clientPort);
    var sourceProfile = initial.hbaseProfiles().getFirst();
    var sourceGroup = initial.tableGroups().getFirst();
    var firstProfile = copyProfile(sourceProfile, "status-a-hbase", sourceProfile.namespace() + "_a");
    var secondProfile = copyProfile(sourceProfile, "status-b-hbase", sourceProfile.namespace() + "_b");
    var firstGroup = copyGroup(sourceGroup, "status-a", firstProfile.id());
    var secondGroup = copyGroup(sourceGroup, "status-b", secondProfile.id());
    return new InitializationConfiguration(initial.schemaVersion(),
        List.of(firstProfile, secondProfile), initial.saltProfiles(), List.of(firstGroup, secondGroup));
  }

  private static InitializationConfiguration.HBaseProfile copyProfile(
      InitializationConfiguration.HBaseProfile source, String id, String namespace) {
    return new InitializationConfiguration.HBaseProfile(id, source.quorum(), source.clientPort(),
        namespace, source.authenticationMode(), source.credentialReference());
  }

  private static InitializationConfiguration.TableGroup copyGroup(
      InitializationConfiguration.TableGroup source, String id, String profileId) {
    return new InitializationConfiguration.TableGroup(id, source.schemaVersion(), profileId,
        source.saltProfileId(), source.identityProviderId(), source.historyLayout(),
        source.systemTable(), source.historyCandidates());
  }

  private static PreparedGroup prepareGroup(TemporaryHBaseClusterProcess cluster,
      InitializationConfiguration initialization, String tableGroupId,
      M3RuntimeConfiguration activation, boolean persistAlarms) throws Exception {
    M3TableGroupPlan plan = M3TableGroupPlan.from(
        TableGroupPlanFactory.create(initialization, tableGroupId, null));
    AuthenticationScope authentication = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(),
            authentication, cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
            1, 1, Duration.ofSeconds(30));
        var credentials = new BackendCredentials("m5-j54-status-" + tableGroupId, new char[0])) {
      var identity = provider.authenticate(credentials, authentication)
          .toCompletableFuture().get(30, TimeUnit.SECONDS);
      var initialized = M3TableGroupInitializer.initializeFresh(plan,
          "sha256:" + plan.source().fingerprint(), identity, provider,
          activation.pinConfiguration());
      enableMaintenanceAlarms(cluster, plan);
      if (persistAlarms) persistAlarms(provider, identity, plan);
      AlarmSnapshot snapshot = readSnapshot(provider, identity, plan);
      if (!persistAlarms) {
        assertTrue(snapshot.noSpace().isEmpty());
        assertTrue(snapshot.corrupt().isEmpty());
      }
      return new PreparedGroup(tableGroupId, plan, initialized.clusterId(),
          snapshot.publishedRevision());
    }
  }

  private static Rpc.StatusResponse assertGroupEndpointReads(RuntimeServer server, int index,
      PreparedGroup expected, boolean alarmsActive) throws Exception {
    var bound = server.boundListeners().get(index);
    assertEquals(expected.tableGroupId(), bound.tableGroupId());
    ManagedChannel channel = channel(bound.port());
    try {
      MaintenanceGrpc.MaintenanceBlockingStub stub = maintenanceStub(channel);
      long startedAt = System.currentTimeMillis();
      Rpc.StatusResponse status = stub.status(Rpc.StatusRequest.getDefaultInstance());
      long completedAt = System.currentTimeMillis();
      assertGroupStatus(status, server.metrics().get(index), expected, alarmsActive,
          startedAt, completedAt);

      Rpc.AlarmResponse alarmResponse = stub.alarm(getAllAlarmsRequest());
      assertEquals(expected.clusterId(), alarmResponse.getHeader().getClusterId());
      assertEquals(expected.publishedRevision(), alarmResponse.getHeader().getRevision());
      assertEquals(alarmsActive ? 2 : 0, alarmResponse.getAlarmsCount());

      String alarmOutput = runEtcdctlAlarmList(bound.port());
      assertEquals(alarmsActive, alarmOutput.contains("NOSPACE"), alarmOutput);
      assertEquals(alarmsActive, alarmOutput.contains("CORRUPT"), alarmOutput);
      EtcdctlTestSupport.assertStatusMatches(runEtcdctlEndpointStatus(bound.port()), status);
      return status;
    } finally {
      close(channel);
    }
  }

  private static void assertGroupStatus(Rpc.StatusResponse status, RequestMetrics metrics,
      PreparedGroup expected, boolean alarmsActive, long startedAt, long completedAt) {
    assertEquals(expected.clusterId(), status.getHeader().getClusterId());
    assertEquals(1, status.getHeader().getMemberId());
    assertEquals(expected.publishedRevision(), status.getHeader().getRevision());
    assertEquals(1, status.getLeader());
    assertFalse(status.getVersion().isBlank());
    assertEquals(0, status.getRaftIndex());
    assertEquals(0, status.getRaftTerm());
    assertEquals(0, status.getRaftAppliedIndex());
    assertFalse(status.getIsLearner());
    assertTrue(status.getErrorsList().contains(
        "Raft metrics unavailable: this service does not use Raft"));
    assertEquals(alarmsActive, status.getErrorsList().contains("NOSPACE alarm active"));
    assertEquals(alarmsActive, status.getErrorsList().contains("CORRUPT alarm active"));

    var sample = metrics.tableGroupSizeSample().orElseThrow();
    assertEquals(expected.tableGroupId(), sample.tableGroupId());
    assertEquals(3, sample.physicalTableCount());
    assertTrue(sample.sampledAtEpochMillis() >= startedAt);
    assertTrue(sample.sampledAtEpochMillis() <= completedAt);
    boolean sizeMetricsUnavailable = status.getErrorsList()
        .contains("table-group size metrics unavailable");
    assertEquals(!sizeMetricsUnavailable, sample.available());
    assertEquals(sample.available() ? sample.compressedBytes() : 0, status.getDbSize());
    assertEquals(sample.available() ? sample.uncompressedBytes() : 0, status.getDbSizeInUse());
  }

  private record PreparedGroup(String tableGroupId, M3TableGroupPlan plan, long clusterId,
      long publishedRevision) { }

  private static void assertResponses(MaintenanceGrpc.MaintenanceBlockingStub stub,
      long clusterId, long memberId, long revision) {
    Rpc.AlarmResponse all = stub.alarm(getAllAlarmsRequest());
    assertEquals(clusterId, all.getHeader().getClusterId());
    assertEquals(memberId, all.getHeader().getMemberId());
    assertEquals(revision, all.getHeader().getRevision());
    assertEquals(2, all.getAlarmsCount());
    assertEquals(memberId, all.getAlarms(0).getMemberID());
    assertEquals(Rpc.AlarmType.NOSPACE, all.getAlarms(0).getAlarm());
    assertEquals(Rpc.AlarmType.CORRUPT, all.getAlarms(1).getAlarm());

    Rpc.AlarmResponse memberMismatch = stub.alarm(alarmRequest(memberId + 1, Rpc.AlarmType.NONE));
    assertEquals(all.getHeader(), memberMismatch.getHeader());
    assertEquals(0, memberMismatch.getAlarmsCount());

    Rpc.AlarmResponse noSpace = stub.alarm(alarmRequest(0, Rpc.AlarmType.NOSPACE));
    assertEquals(1, noSpace.getAlarmsCount());
    assertEquals(Rpc.AlarmType.NOSPACE, noSpace.getAlarms(0).getAlarm());
    Rpc.AlarmResponse corrupt = stub.alarm(alarmRequest(0, Rpc.AlarmType.CORRUPT));
    assertEquals(1, corrupt.getAlarmsCount());
    assertEquals(Rpc.AlarmType.CORRUPT, corrupt.getAlarms(0).getAlarm());

    assertGrpcFailure(stub, Rpc.AlarmRequest.newBuilder().setActionValue(99)
        .setAlarm(Rpc.AlarmType.NONE).build(), Status.Code.INVALID_ARGUMENT,
        "etcdserver: unknown alarm action");
    assertGrpcFailure(stub, Rpc.AlarmRequest.newBuilder()
        .setAction(Rpc.AlarmRequest.AlarmAction.GET).setAlarmValue(99).build(),
        Status.Code.INVALID_ARGUMENT, "etcdserver: unknown alarm type");
    for (var action : List.of(Rpc.AlarmRequest.AlarmAction.ACTIVATE,
        Rpc.AlarmRequest.AlarmAction.DEACTIVATE)) {
      assertGrpcFailure(stub, Rpc.AlarmRequest.newBuilder().setAction(action)
          .setAlarm(Rpc.AlarmType.NONE).build(), Status.Code.UNIMPLEMENTED, null);
    }
  }

  private static Rpc.StatusResponse assertStatus(MaintenanceGrpc.MaintenanceBlockingStub stub,
      RuntimeServer server, String tableGroupId, long clusterId, long memberId, long revision) {
    long startedAt = System.currentTimeMillis();
    Rpc.StatusResponse response = stub.status(Rpc.StatusRequest.getDefaultInstance());
    long completedAt = System.currentTimeMillis();

    assertEquals(clusterId, response.getHeader().getClusterId());
    assertEquals(memberId, response.getHeader().getMemberId());
    assertEquals(revision, response.getHeader().getRevision());
    assertEquals(memberId, response.getLeader());
    assertFalse(response.getVersion().isBlank());
    assertFalse(response.getVersion().contains("${"));
    assertEquals(0, response.getRaftIndex());
    assertEquals(0, response.getRaftTerm());
    assertEquals(0, response.getRaftAppliedIndex());
    assertFalse(response.getIsLearner());
    assertTrue(response.getErrorsList().contains(
        "Raft metrics unavailable: this service does not use Raft"));
    assertTrue(response.getErrorsList().contains("NOSPACE alarm active"));
    assertTrue(response.getErrorsList().contains("CORRUPT alarm active"));

    var sample = server.metrics().getFirst().tableGroupSizeSample().orElseThrow();
    assertEquals(tableGroupId, sample.tableGroupId());
    assertTrue(sample.physicalTableCount() > 0);
    assertTrue(sample.available(), "expected every physical table region to have live metrics");
    assertTrue(sample.sampledAtEpochMillis() >= startedAt);
    assertTrue(sample.sampledAtEpochMillis() <= completedAt);
    assertEquals(sample.compressedBytes(), response.getDbSize());
    assertEquals(sample.uncompressedBytes(), response.getDbSizeInUse());
    assertFalse(response.getErrorsList().contains("table-group size metrics unavailable"));
    return response;
  }

  private static void enableMaintenanceAlarms(TemporaryHBaseClusterProcess cluster,
      io.etcdhbase.admin.M3TableGroupPlan plan) throws Exception {
    try (AsyncConnection connection = await(
        ConnectionFactory.createAsyncConnection(cluster.clientConfiguration()))) {
      var admin = connection.getAdmin();
      TableDescriptor descriptor = await(admin.getDescriptor(plan.system().table()));
      await(admin.modifyTable(plan.system().withMaintenanceAlarmCapability(descriptor)));
    }
  }

  private static void persistAlarms(HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      io.etcdhbase.admin.M3TableGroupPlan plan) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var records = await(HBaseSystemRecordStore.open(provider, identity, plan.system(), scope));
      assertTrue(records.supportsMaintenanceAlarms());
      var alarms = new HBaseMaintenanceAlarmStore(records);
      assertEquals(MaintenanceAlarmStore.CreateResult.CREATED,
          await(alarms.createIfAbsent(alarm(MaintenanceAlarm.Type.NOSPACE, 17), scope)));
      assertEquals(MaintenanceAlarmStore.CreateResult.CREATED,
          await(alarms.createIfAbsent(alarm(MaintenanceAlarm.Type.CORRUPT, 18), scope)));
    }
  }

  private static AlarmSnapshot readSnapshot(HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      io.etcdhbase.admin.M3TableGroupPlan plan) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var records = await(HBaseSystemRecordStore.open(provider, identity, plan.system(), scope));
      var alarms = new HBaseMaintenanceAlarmStore(records);
      var control = await(HBaseCommitControlStore.open(provider, identity, plan.system(), scope));
      long revision = await(control.read(scope)).orElseThrow().state().publishedRevision();
      return new AlarmSnapshot(await(alarms.read(MaintenanceAlarm.Type.NOSPACE, scope)),
          await(alarms.read(MaintenanceAlarm.Type.CORRUPT, scope)), revision);
    }
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type, int fingerprintByte) {
    byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    Arrays.fill(fingerprint, (byte) fingerprintByte);
    return new MaintenanceAlarm(type, "m5.j54.5b", ByteKey.copyOf(fingerprint),
        System.currentTimeMillis());
  }

  private static String runEtcdctlAlarmList(int port) throws Exception {
    return EtcdctlTestSupport.run(port, "alarm", "list");
  }

  private static String runEtcdctlEndpointStatus(int port) throws Exception {
    return EtcdctlTestSupport.run(port, "endpoint", "status", "--write-out=json");
  }

  private static void assertGrpcFailure(MaintenanceGrpc.MaintenanceBlockingStub stub,
      Rpc.AlarmRequest request, Status.Code expectedCode, String expectedDescription) {
    StatusRuntimeException failure = assertThrows(StatusRuntimeException.class,
        () -> stub.alarm(request));
    Status status = Status.fromThrowable(failure);
    assertEquals(expectedCode, status.getCode());
    if (expectedDescription != null) assertEquals(expectedDescription, status.getDescription());
  }

  private static Rpc.AlarmRequest getAllAlarmsRequest() {
    return alarmRequest(0, Rpc.AlarmType.NONE);
  }

  private static Rpc.AlarmRequest alarmRequest(long memberId, Rpc.AlarmType type) {
    return Rpc.AlarmRequest.newBuilder().setAction(Rpc.AlarmRequest.AlarmAction.GET)
        .setMemberID(memberId).setAlarm(type).build();
  }

  private static RuntimeConfiguration.Listener listener(String name, String tableGroupId) {
    return new RuntimeConfiguration.Listener(name, "127.0.0.1", 0, tableGroupId);
  }

  private static ManagedChannel channel(Bootstrap server) {
    return channel(server.boundListener().port());
  }

  private static ManagedChannel channel(int port) {
    return NettyChannelBuilder.forAddress("127.0.0.1", port)
        .usePlaintext().build();
  }

  private static MaintenanceGrpc.MaintenanceBlockingStub maintenanceStub(ManagedChannel channel) {
    return MaintenanceGrpc.newBlockingStub(channel).withDeadlineAfter(
        RPC_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
  }

  private static void close(ManagedChannel channel) throws InterruptedException {
    channel.shutdownNow();
    assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
  }

  private static <T> T await(CompletableFuture<T> future) throws Exception {
    return future.get(30, TimeUnit.SECONDS);
  }

  private record AlarmSnapshot(Optional<MaintenanceAlarm> noSpace,
      Optional<MaintenanceAlarm> corrupt, long publishedRevision) { }
}
