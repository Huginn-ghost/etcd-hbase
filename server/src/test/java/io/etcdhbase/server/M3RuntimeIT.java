package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.net.BindException;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Exercises the configured server activation against a disposable HBase cluster. */
@Timeout(300)
class M3RuntimeIT {
  // Keep this result-query regression within the existing scanner queue-wait activation bound.
  private static final Duration LONG_QUERY_DEADLINE = Duration.ofMinutes(5);
  @TempDir Path directory;

  @Test
  void startsConfiguredServiceAndRecoversWithStableHeaders() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      var initialization = initialization(cluster.clientConfiguration()
          .getInt("hbase.zookeeper.property.clientPort", -1));
      var source = TableGroupPlanFactory.create(initialization, "local", null);
      var plan = M3TableGroupPlan.from(source);
      var authScope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
      try (var initializer = new HBaseBackendIdentityProvider(source.identityProviderId(), authScope,
              cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
              (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
              1, 1, Duration.ofSeconds(30));
           var credentials = new BackendCredentials("m3-initializer", new char[0])) {
        var identity = initializer.authenticate(credentials, authScope).toCompletableFuture().get(30, TimeUnit.SECONDS);
        var firstActivation = activation("9223372036854775808");
        var initialized = M3TableGroupInitializer.initializeFresh(plan,
            "sha256:" + source.fingerprint(), identity, initializer, firstActivation.pinConfiguration());
        var config = new RuntimeConfiguration(initialization.schemaVersion(),
            List.of(new RuntimeConfiguration.Listener("m3-local", "127.0.0.1", 0, "local")),
            initialization.hbaseProfiles(), initialization.saltProfiles(), initialization.tableGroups(),
            new RuntimeConfiguration.ResourceBudgets(65_536, 2, 30_000, 4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS));
        RuntimeObservation firstRun = startConfiguredRuntime(config, firstActivation, initialized.clusterId());
        verifyPutMetrics(firstRun.metrics());
        verifyEmbeddedRestart(plan, initializer, identity, config, firstRun.response());
        M3TableGroupRuntimeIT.waitForLeaseExpiry(plan, initializer, identity);
        verifyChildProcessRestarts(initialization, plan, initializer, identity,
            firstRun.response().getHeader().getClusterId());
      }
    }
  }

  @Test
  void developmentQuickstartInitializesAndServesPinnedEtcdctlPutAndGet() throws Exception {
    Path samples = Path.of("..").toAbsolutePath().normalize().resolve("config/examples/j59");
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      int hbasePort = cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1);
      Path initialization = quickstartConfig(samples, "development-initialize.json", hbasePort);
      Path runtime = quickstartConfig(samples, "development-server.json", hbasePort);
      String fingerprint = runQuickstartAdmin("plan", "--config", initialization.toString(),
          "--table-group", "local", "--pin-registry", "2:16:60000").lines()
          .filter(line -> line.startsWith("confirmation_fingerprint: "))
          .map(line -> line.substring("confirmation_fingerprint: ".length())).findFirst().orElseThrow();
      assertTrue(fingerprint.matches("sha256:[a-f0-9]{64}"));
      runQuickstartAdmin("apply", "--config", initialization.toString(), "--confirm-table-group", "local",
          "--confirm-plan", fingerprint, "--pin-registry", "2:16:60000");
      try (var runtimeInput = Files.newInputStream(runtime);
           var activationInput = Files.newInputStream(samples.resolve("development-activation.json"));
           var server = RuntimeServer.startM3(
               new io.etcdhbase.server.config.RuntimeConfigurationLoader().load(runtimeInput),
               new io.etcdhbase.server.config.M3RuntimeConfigurationLoader().load(activationInput))) {
        int port = server.boundListeners().getFirst().port();
        assertTrue(server.dataReady());
        assertEquals("OK", EtcdctlTestSupport.run(port, "put", "j59/hello", "local").strip());
        assertEquals(List.of("j59/hello", "local"),
            EtcdctlTestSupport.run(port, "get", "j59/hello").lines().toList());
      }
    }
  }

  private Path quickstartConfig(Path samples, String name, int hbasePort) throws Exception {
    var config = (ObjectNode) new ObjectMapper().readTree(Files.readString(samples.resolve(name)));
    ((ObjectNode) config.withArray("hbase_profiles").get(0)).put("client_port", hbasePort);
    if (config.has("listeners")) {
      ((ObjectNode) config.withArray("listeners").get(0)).put("port", 0);
    }
    return Files.writeString(directory.resolve(name), config.toString());
  }

  private String runQuickstartAdmin(String... arguments) throws Exception {
    var command = new java.util.ArrayList<>(List.of(
        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-cp", System.getProperty("java.class.path"),
        io.etcdhbase.admin.M3InitializeTablesCommand.class.getName(), "init"));
    command.addAll(List.of(arguments));
    Path log = directory.resolve("quickstart-" + arguments[0] + ".log");
    Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    try {
      assertTrue(process.waitFor(90, TimeUnit.SECONDS), "development initialization timed out");
      String output = Files.readString(log);
      assertEquals(0, process.exitValue(), output);
      return output;
    } finally {
      if (process.isAlive()) stopRuntimeProcess(process);
    }
  }

  @Test
  void longDeadlinePutAndTxnResolveTheirCommittedResultsWithAShorterPinLease() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      var initialization = initialization(cluster.clientConfiguration()
          .getInt("hbase.zookeeper.property.clientPort", -1));
      var source = TableGroupPlanFactory.create(initialization, "local", null);
      var plan = M3TableGroupPlan.from(source);
      var authScope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
      var activation = new M3RuntimeConfiguration("1", 3_000, 300, 60_000, 30_000,
          512L << 20, 1_572_864, 2, 16, 10_000);
      try (var initializer = new HBaseBackendIdentityProvider(source.identityProviderId(), authScope,
              cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
              (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
              1, 1, Duration.ofSeconds(30));
          var credentials = new BackendCredentials("m3-initializer", new char[0])) {
        var identity = initializer.authenticate(credentials, authScope).toCompletableFuture().get(30, TimeUnit.SECONDS);
        M3TableGroupInitializer.initializeFresh(plan, "sha256:" + source.fingerprint(), identity,
            initializer, activation.pinConfiguration());
        var configuration = new RuntimeConfiguration(initialization.schemaVersion(),
            List.of(new RuntimeConfiguration.Listener("long-result", "127.0.0.1", 0, "local")),
            initialization.hbaseProfiles(), initialization.saltProfiles(), initialization.tableGroups(),
            new RuntimeConfiguration.ResourceBudgets(65_536, 2,
                Math.toIntExact(LONG_QUERY_DEADLINE.toMillis()), 4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS));
        try (var server = RuntimeServer.startM3(configuration, activation)) {
          verifyLongDeadlineWrites(server.boundListeners().getFirst().port());
        }
      }
    }
  }

  @Test
  void healthConfigurationStartsWithRuntimeAndRollsBackAnOccupiedPort() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      var initialization = initialization(cluster.clientConfiguration()
          .getInt("hbase.zookeeper.property.clientPort", -1));
      var source = TableGroupPlanFactory.create(initialization, "local", null);
      var plan = M3TableGroupPlan.from(source);
      var scope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
      var activation = activation("1");
      try (var initializer = new HBaseBackendIdentityProvider(source.identityProviderId(), scope,
              cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
              (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
              1, 1, Duration.ofSeconds(30));
           var credentials = new BackendCredentials("m3-initializer", new char[0])) {
        var identity = initializer.authenticate(credentials, scope).toCompletableFuture().get(30, TimeUnit.SECONDS);
        M3TableGroupInitializer.initializeFresh(plan,
            "sha256:" + source.fingerprint(), identity, initializer, activation.pinConfiguration());

        var loopback = InetAddress.getByName("127.0.0.1");
        RuntimeConfiguration configuration;
        try (var occupied = new ServerSocket(0, 1, loopback)) {
          int grpcPort;
          try (var reservation = new ServerSocket(0, 1, loopback)) {
            grpcPort = reservation.getLocalPort();
          }
          try (var input = Files.newInputStream(writeRuntimeConfiguration(initialization, grpcPort))) {
            configuration = new RuntimeConfigurationLoader().load(input, Map.of(
                "ETCD_HBASE_HEALTH_BIND_HOST", "127.0.0.1",
                "ETCD_HBASE_HEALTH_PORT", Integer.toString(occupied.getLocalPort())));
          }
          assertThrows(BindException.class, () -> RuntimeServer.startM3(configuration, activation));
          try (var released = new ServerSocket(grpcPort, 1, loopback)) {
            assertEquals(grpcPort, released.getLocalPort());
          }
        }
        M3TableGroupRuntimeIT.waitForLeaseExpiry(plan, initializer, identity);
        try (var server = RuntimeServer.startM3(configuration, activation);
             var client = HttpClient.newHttpClient()) {
          assertTrue(server.dataReady());
          var probe = HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
              + configuration.health().port() + "/readyz")).timeout(Duration.ofSeconds(5)).build();
          assertEquals(200, client.send(probe, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
        try (var released = new ServerSocket(configuration.health().port(), 1, loopback)) {
          assertEquals(configuration.health().port(), released.getLocalPort());
        }
      }
    }
  }

  private static void verifyLongDeadlineWrites(int port) throws Exception {
    var channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    try {
      var client = KVGrpc.newBlockingStub(channel)
          .withDeadlineAfter(LONG_QUERY_DEADLINE.toMillis(), TimeUnit.MILLISECONDS);
      var first = ByteString.copyFromUtf8("long-result-put");
      var second = ByteString.copyFromUtf8("long-result-txn");
      var value = ByteString.copyFromUtf8("original");
      var put = client.put(Rpc.PutRequest.newBuilder().setKey(first).setValue(value).build());
      assertEquals(2, put.getHeader().getRevision());
      var txn = client.txn(Rpc.TxnRequest.newBuilder().addSuccess(Rpc.RequestOp.newBuilder()
          .setRequestPut(Rpc.PutRequest.newBuilder().setKey(second).setValue(value))).build());
      assertTrue(txn.getSucceeded());
      assertEquals(3, txn.getHeader().getRevision());
      var read = client.range(Rpc.RangeRequest.newBuilder().setKey(first).build());
      assertEquals(3, read.getHeader().getRevision());
      assertEquals(value, read.getKvs(0).getValue());
    } finally {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private RuntimeObservation startConfiguredRuntime(
      RuntimeConfiguration configuration, M3RuntimeConfiguration activation, long clusterId) throws Exception {
    var server = RuntimeServer.startM3(configuration, activation);
    var metrics = server.metrics().getFirst();
    Rpc.PutResponse first;
    try {
      assertTrue(server.dataReady());
      first = put(server, "before");
      assertEquals(clusterId, first.getHeader().getClusterId());
      assertEquals(Long.MIN_VALUE, first.getHeader().getMemberId());
      assertEquals(2, first.getHeader().getRevision());
      var read = txnRead(server);
      assertTrue(read.getSucceeded());
      assertEquals(2, read.getHeader().getRevision());
      assertEquals(ByteString.copyFromUtf8("before"),
          read.getResponses(0).getResponseRange().getKvs(0).getValue());
    } finally {
      server.close();
    }
    assertFalse(server.dataReady());
    return new RuntimeObservation(first, metrics);
  }

  private static void verifyPutMetrics(RequestMetrics metrics) {
    for (var stage : RequestMetrics.PutStage.values()) {
      assertTrue(metrics.putStages().get(stage).count() > 0, "missing observed stage " + stage);
    }
    assertTrue(metrics.putOutputBytes() > 0);
    assertTrue(metrics.txnStages().get(RequestMetrics.TxnStage.COMPARE_AND_PREPARE).count() > 0);
    assertTrue(metrics.txnOutputBytes() > 0);
  }

  private static void verifyEmbeddedRestart(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider initializer, AuthorizedBackendIdentity identity,
      RuntimeConfiguration configuration, Rpc.PutResponse first) throws Exception {
    M3TableGroupRuntimeIT.waitForLeaseExpiry(plan, initializer, identity);
    try (var restarted = RuntimeServer.startM3(configuration, activation("2"))) {
      var second = put(restarted, "after");
      assertEquals(first.getHeader().getClusterId(), second.getHeader().getClusterId());
      assertEquals(2, second.getHeader().getMemberId());
      assertEquals(3, second.getHeader().getRevision());
      assertTrue(second.hasPrevKv());
      assertEquals(ByteString.copyFromUtf8("before"), second.getPrevKv().getValue());
    }
  }

  private void verifyChildProcessRestarts(InitializationConfiguration initialization,
      M3TableGroupPlan plan, HBaseBackendIdentityProvider initializer,
      AuthorizedBackendIdentity identity, long clusterId) throws Exception {
    int port;
    try (var reservation = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
      port = reservation.getLocalPort();
    }
    Path runtimeFile = writeRuntimeConfiguration(initialization, port);
    Process firstChild = startRuntimeProcess(runtimeFile, writeActivation("3"), "first");
    try {
      var third = put(port, "child-one");
      assertEquals(clusterId, third.getHeader().getClusterId());
      assertEquals(3, third.getHeader().getMemberId());
      assertEquals(4, third.getHeader().getRevision());
      assertEquals(ByteString.copyFromUtf8("after"), third.getPrevKv().getValue());
    } finally {
      stopRuntimeProcess(firstChild);
    }
    M3TableGroupRuntimeIT.waitForLeaseExpiry(plan, initializer, identity);
    Process secondChild = startRuntimeProcess(runtimeFile, writeActivation("4"), "second");
    try {
      var fourth = put(port, "child-two");
      assertEquals(clusterId, fourth.getHeader().getClusterId());
      assertEquals(4, fourth.getHeader().getMemberId());
      assertEquals(5, fourth.getHeader().getRevision());
      assertEquals(ByteString.copyFromUtf8("child-one"), fourth.getPrevKv().getValue());
    } finally {
      stopRuntimeProcess(secondChild);
    }
  }

  private record RuntimeObservation(Rpc.PutResponse response, RequestMetrics metrics) {}

  private static Rpc.PutResponse put(RuntimeServer server, String value) throws Exception {
    return put(server.boundListeners().getFirst().port(), value);
  }

  private static Rpc.TxnResponse txnRead(RuntimeServer server) throws Exception {
    var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.boundListeners().getFirst().port())
        .usePlaintext().build();
    try {
      var key = ByteString.copyFromUtf8("configured-runtime-key");
      var compare = Rpc.Compare.newBuilder().setKey(ByteString.copyFromUtf8("configured-runtime-"))
          .setRangeEnd(ByteString.copyFromUtf8("configured-runtime."))
          .setTarget(Rpc.Compare.CompareTarget.VERSION).setResult(Rpc.Compare.CompareResult.GREATER)
          .setVersion(0).build();
      return KVGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS).txn(
          Rpc.TxnRequest.newBuilder().addCompare(compare).addSuccess(Rpc.RequestOp.newBuilder()
              .setRequestRange(Rpc.RangeRequest.newBuilder().setKey(key))).build());
    } finally {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  private static Rpc.PutResponse put(int port, String value) throws Exception {
    var channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    try {
      return KVGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS).put(
          Rpc.PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("configured-runtime-key"))
              .setValue(ByteString.copyFromUtf8(value)).setPrevKv(true).build());
    } finally {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  private Path writeRuntimeConfiguration(InitializationConfiguration initial, int port) throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "m3", "server.json")));
    var profile = initial.hbaseProfiles().getFirst();
    ((ObjectNode) tree.withArray("hbase_profiles").get(0))
        .put("namespace", profile.namespace()).put("client_port", profile.clientPort());
    ((ObjectNode) tree.withArray("listeners").get(0)).put("port", port);
    Path file = directory.resolve("server.json");
    Files.write(file, mapper.writeValueAsBytes(tree));
    return file;
  }

  private Path writeActivation(String memberId) throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "m3", "activation.json")));
    tree.put("member_id", memberId).put("owner_lease_ms", 3_000).put("heartbeat_ms", 300);
    Path file = directory.resolve("activation-" + memberId + ".json");
    Files.write(file, mapper.writeValueAsBytes(tree));
    return file;
  }

  private Process startRuntimeProcess(Path runtime, Path activation, String name) throws Exception {
    Path log = directory.resolve("runtime-" + name + ".log");
    var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-cp", System.getProperty("java.class.path"), RuntimeServer.class.getName(),
        "--config", runtime.toString(), "--m3-config", activation.toString())
        .redirectErrorStream(true).redirectOutput(log.toFile());
    Process process = builder.start();
    boolean ready = false;
    try {
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
      while (System.nanoTime() - until < 0) {
        if (!process.isAlive()) throw new AssertionError("runtime process exited before readiness; see " + log);
        if (Files.exists(log) && Files.readString(log).contains("data_readiness=READY")) {
          ready = true;
          return process;
        }
        Thread.sleep(100);
      }
      throw new AssertionError("runtime process did not become ready; see " + log);
    } finally {
      if (!ready) stopRuntimeProcess(process);
    }
  }

  private static void stopRuntimeProcess(Process process) throws Exception {
    if (process.isAlive()) process.destroyForcibly();
    assertTrue(process.waitFor(10, TimeUnit.SECONDS));
  }

  private static M3RuntimeConfiguration activation(String memberId) {
    return new M3RuntimeConfiguration(memberId, 3_000, 300, 60_000, 30_000,
        512L << 20, 1_572_864, 2, 16, 60_000);
  }

  private static InitializationConfiguration initialization(int port) throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "j05", "native-cell-versions.json")));
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("namespace", "m3_server_" + UUID.randomUUID().toString().replace("-", ""))
        .put("quorum", "127.0.0.1").put("client_port", port);
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    return new InitializationConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }
}
