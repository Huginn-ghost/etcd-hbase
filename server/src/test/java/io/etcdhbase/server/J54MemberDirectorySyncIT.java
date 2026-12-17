package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import etcdserverpb.ClusterGrpc;
import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.DevelopmentHBaseConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseDeploymentBindingStore;
import io.etcdhbase.hbase.storage.HBaseMemberDirectoryStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.server.auth.J50DeploymentBindingAuthorizer;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.M3RuntimeConfigurationLoader;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.membership.DeploymentBindingLifecycle;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.server.membership.MemberDirectoryService;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.security.access.Permission.Action;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Proves Go client discovery and endpoint removal against two real M3 listeners. */
@Timeout(600)
class J54MemberDirectorySyncIT {
  private static final int MAX_OWNER_START_ATTEMPTS = 3;
  private static final Duration MEMBER_TTL = Duration.ofMinutes(8);
  private static final Duration REQUEST_TIMEOUT = Duration.ofMinutes(8);
  private static final RuntimeConfiguration.ResourceBudgets RESOURCES =
      new RuntimeConfiguration.ResourceBudgets(65_536, 2, 30_000,
          4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS);

  @TempDir Path directory;

  @Test
  void goClientSyncsDirectoryAndRemovesExpiredAndRevokedEndpoints() throws Exception {
    Path root = WireProcesses.repositoryRoot();
    String developmentPrincipal = UserGroupInformation.getCurrentUser().getShortUserName();
    try (var cluster =
        TemporaryHBaseClusterProcess.startWithSimpleAuthorization(developmentPrincipal);
        var ownerACertificate = TestTlsCertificate.create(directory, "owner-a");
        var ownerBCertificate = TestTlsCertificate.create(directory, "owner-b")) {
      var hbaseConfiguration = cluster.clientConfiguration();
      InitializationConfiguration initialization = initialization(root,
          hbaseConfiguration.getInt("hbase.zookeeper.property.clientPort", -1));
      var source = TableGroupPlanFactory.create(initialization, "local", null);
      M3TableGroupPlan plan = M3TableGroupPlan.from(source);
      var identityConfiguration = DevelopmentHBaseConfiguration.create(source.hbaseProfile());
      AuthenticationScope authenticationScope = new AuthenticationScope(
          source.tableGroupId(), source.hbaseProfile().id());

      try (var identities =
          new HBaseBackendIdentityProvider(
              source.identityProviderId(),
              authenticationScope,
              identityConfiguration,
              HBaseAuthenticators.simpleDevelopment(),
              (connection, ignored) ->
                  connection.getAdmin().listNamespaces().thenApply(names -> null),
              1,
              1,
              Duration.ofSeconds(30))) {
        AuthorizedBackendIdentity identity;
        try (var credentials = new BackendCredentials(developmentPrincipal, new char[0])) {
          identity = identities.authenticate(credentials, authenticationScope)
              .toCompletableFuture()
              .get(30, TimeUnit.SECONDS);
        }
        M3RuntimeConfiguration baseActivation = activation("101");
        M3TableGroupInitializer.initializeFresh(plan, "sha256:" + source.fingerprint(),
            identity, identities, baseActivation.pinConfiguration());
        enableMemberDirectoryCapabilities(plan, identities, identity);

        runMemberDirectoryScenario(root, initialization, source.tableGroupId(), plan,
            identities, identity, ownerACertificate, ownerBCertificate);
        verifyDirectoryAndAuxiliaryManifest(plan, identities, identity);
      }
    }
  }

  private void runMemberDirectoryScenario(Path root, InitializationConfiguration initialization,
      String tableGroupId, M3TableGroupPlan plan,
      HBaseBackendIdentityProvider identities, AuthorizedBackendIdentity identity,
      TestTlsCertificate ownerACertificate, TestTlsCertificate ownerBCertificate)
      throws Exception {
    RuntimeConfiguration runtime = runtimeConfiguration(initialization, tableGroupId);
    M3RuntimeConfiguration activationA = activation("101");
    M3RuntimeConfiguration activationB = activation("102");

    try (OwnerServers owners = startOwnerServersWithRetry(
            runtime, activationA, activationB, ownerACertificate, ownerBCertificate);
        RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      RuntimeServer memberA = owners.memberA();
      RuntimeServer memberB = owners.memberB();
      assertTrue(memberA.dataReady(), "first M3 member did not become ready");
      assertTrue(memberB.dataReady(), "second M3 member did not become ready");

      DirectorySyncFixture fixture = prepareDirectorySyncFixture(
          memberA, memberB, tableGroupId, plan, identities, identity, scope);
      verifyPublishedDirectory(fixture, plan, identities, scope);
      verifyInitialGoSync(fixture, root);
      expireMemberAndVerifyDirectory(fixture, root, scope);
      revokeMemberAndVerifyDirectory(fixture, root, scope);
    }
  }

  private OwnerServers startOwnerServersWithRetry(RuntimeConfiguration runtime,
      M3RuntimeConfiguration activationA, M3RuntimeConfiguration activationB,
      TestTlsCertificate ownerACertificate, TestTlsCertificate ownerBCertificate)
      throws IOException {
    IOException lastBindFailure = null;
    for (int attempt = 0; attempt < MAX_OWNER_START_ATTEMPTS; attempt++) {
      try {
        return startOwnerServers(runtime, activationA, activationB,
            ownerACertificate, ownerBCertificate);
      } catch (IOException failure) {
        if (!isAddressAlreadyInUse(failure)) throw failure;
        lastBindFailure = failure;
      }
    }
    throw new IOException("J54 owner listeners remained unavailable after bounded retries",
        lastBindFailure);
  }

  private OwnerServers startOwnerServers(RuntimeConfiguration runtime,
      M3RuntimeConfiguration activationA, M3RuntimeConfiguration activationB,
      TestTlsCertificate ownerACertificate, TestTlsCertificate ownerBCertificate)
      throws IOException {
    OwnerPorts ports = availableOwnerPorts();
    var peers = List.of(
        new M3RuntimeConfiguration.OwnerPeer("owner-a", "127.0.0.1", ports.memberA(), "owner-a"),
        new M3RuntimeConfiguration.OwnerPeer("owner-b", "127.0.0.1", ports.memberB(), "owner-b"));
    Path trustedPeers = directory.resolve("trusted-owner-peers.pem");
    Files.writeString(trustedPeers,
        Files.readString(ownerACertificate.certificate()) + System.lineSeparator()
            + Files.readString(ownerBCertificate.certificate()));
    var ownerAForwarding = new M3RuntimeConfiguration.OwnerForwardingSettings(
        "127.0.0.1", ports.memberA(), ownerACertificate.certificate().toString(),
        ownerACertificate.privateKey().toString(), trustedPeers.toString(), peers);
    var ownerBForwarding = new M3RuntimeConfiguration.OwnerForwardingSettings(
        "127.0.0.1", ports.memberB(), ownerBCertificate.certificate().toString(),
        ownerBCertificate.privateKey().toString(), trustedPeers.toString(), peers);

    RuntimeServer memberA = RuntimeServer.startM3(runtime,
        ownerActivation(activationA, "owner-a", ownerAForwarding));
    try {
      RuntimeServer memberB = RuntimeServer.startM3(runtime,
          ownerActivation(activationB, "owner-b", ownerBForwarding));
      return new OwnerServers(memberA, memberB);
    } catch (IOException | RuntimeException | Error failure) {
      closeAfterStartupFailure(memberA, failure);
      throw failure;
    }
  }

  private static OwnerPorts availableOwnerPorts() throws IOException {
    for (int attempt = 0; attempt < MAX_OWNER_START_ATTEMPTS; attempt++) {
      int memberA = availablePort();
      int memberB = availablePort();
      if (memberA != memberB) return new OwnerPorts(memberA, memberB);
    }
    throw new IOException("could not allocate distinct J54 owner listener ports");
  }

  private static boolean isAddressAlreadyInUse(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause.getMessage() != null && cause.getMessage().contains("Address already in use")) {
        return true;
      }
    }
    return false;
  }

  private static void closeAfterStartupFailure(RuntimeServer server, Throwable failure) {
    try {
      server.close();
    } catch (RuntimeException | Error cleanup) {
      if (cleanup != failure) failure.addSuppressed(cleanup);
    }
  }

  private DirectorySyncFixture prepareDirectorySyncFixture(RuntimeServer memberA,
      RuntimeServer memberB, String tableGroupId, M3TableGroupPlan plan,
      HBaseBackendIdentityProvider identities, AuthorizedBackendIdentity identity,
      RequestScope scope) throws Exception {
    String endpointA = endpoint(memberA);
    String endpointB = endpoint(memberB);
    String key = "j54-member-directory-" + UUID.randomUUID();
    String value = "go-client-sync-get";
    put(memberA, key, value);

    HBaseSystemRecordStore records = await(
        HBaseSystemRecordStore.open(identities, identity, plan.system(), scope));
    var bindings = new HBaseDeploymentBindingStore(records);
    var directoryLifecycle = new MemberDirectoryLifecycle(
        new HBaseMemberDirectoryStore(records), bindings, Clock.systemUTC());
    J50DeploymentBindingAuthorizer authorizer =
        new J50DeploymentBindingAuthorizer(identities);
    MemberDirectoryService memberServiceA = memberService(identity, tableGroupId,
        101, 1, endpointA, "member-a", authorizer, bindings, directoryLifecycle);
    MemberDirectoryService memberServiceB = memberService(identity, tableGroupId,
        102, 1, endpointB, "member-b", authorizer, bindings, directoryLifecycle);

    await(memberServiceA.registerAndPublish(identity, scope));
    await(memberServiceB.registerAndPublish(identity, scope));
    return new DirectorySyncFixture(tableGroupId, endpointA, endpointB, key, value,
        identity, memberA, memberB, bindings, directoryLifecycle, memberServiceA, authorizer);
  }

  private static void verifyPublishedDirectory(DirectorySyncFixture fixture,
      M3TableGroupPlan plan, HBaseBackendIdentityProvider identities, RequestScope scope)
      throws Exception {
    var readAccess = new ArrayList<HBaseAccessVerifiers.TableAccess>();
    readAccess.add(new HBaseAccessVerifiers.TableAccess(
        plan.system().table(), Set.of(Action.READ)));
    readAccess.add(new HBaseAccessVerifiers.TableAccess(
        plan.primary().table(), Set.of(Action.READ)));
    plan.current().ifPresent(current -> readAccess.add(
        new HBaseAccessVerifiers.TableAccess(current.table(), Set.of(Action.READ))));
    var backendConnection = await(identities.connectionFor(fixture.identity()));
    await(HBaseAccessVerifiers.tablePermissions(readAccess)
        .verify(backendConnection, fixture.identity().scope()));

    HBaseCommitControlStore control = await(HBaseCommitControlStore.open(
        identities, fixture.identity(), plan.system(), scope));
    var publishedControl = await(control.read(scope));
    assertTrue(publishedControl.isPresent(),
        "MemberList must have a published revision barrier");
    var directorySnapshot = await(fixture.directoryLifecycle().readWithRevision(
        fixture.tableGroupId(), scope,
        () -> control.read(scope).thenApply(found -> found.map(snapshot ->
            snapshot.state().publishedRevision()).orElseThrow(
                () -> new IllegalStateException("published revision is absent")))));
    assertEquals(Set.of(101L, 102L), directorySnapshot.directory().members().stream()
        .map(MemberDirectoryLifecycle.Member::memberId).collect(Collectors.toSet()),
        "the strong directory read must retain both registered members");

    Set<String> expectedMembers = Set.of(fixture.endpointA(), fixture.endpointB());
    assertEquals(expectedMembers, clientUrls(memberList(fixture.memberA())),
        "member A must serve the complete strong directory");
    assertEquals(expectedMembers, clientUrls(memberList(fixture.memberB())),
        "member B must serve the same strong directory");
  }

  private void verifyInitialGoSync(DirectorySyncFixture fixture, Path root) throws Exception {
    runGoSync(root, "sync-from-member-a", List.of(fixture.endpointA()),
        List.of(fixture.endpointA(), fixture.endpointB()), fixture.key(), fixture.value());
    runGoSync(root, "sync-from-member-b", List.of(fixture.endpointB()),
        List.of(fixture.endpointA(), fixture.endpointB()), fixture.key(), fixture.value());
  }

  private void expireMemberAndVerifyDirectory(DirectorySyncFixture fixture, Path root,
      RequestScope scope) throws Exception {
    expireBindingInFixture(fixture.bindings(),
        new DeploymentBinding.Key("j54-test", fixture.tableGroupId(), 102), scope);
    await(fixture.memberServiceA().renewAndPublish(fixture.identity(), scope));
    assertEquals(Set.of(fixture.endpointA()), clientUrls(memberList(fixture.memberA())),
        "member A must stop advertising the expired member");
    assertEquals(Set.of(fixture.endpointA()), clientUrls(memberList(fixture.memberB())),
        "member B must serve the same directory after its binding expires");
    runGoSync(root, "sync-after-expiry", List.of(fixture.endpointA(), fixture.endpointB()),
        List.of(fixture.endpointA()), fixture.key(), fixture.value());
  }

  private void revokeMemberAndVerifyDirectory(DirectorySyncFixture fixture, Path root,
      RequestScope scope) throws Exception {
    MemberDirectoryService replacementMemberServiceB = memberService(fixture.identity(),
        fixture.tableGroupId(), 102, 2, fixture.endpointB(), "member-b", fixture.authorizer(),
        fixture.bindings(), fixture.directoryLifecycle());
    await(replacementMemberServiceB.registerAndPublish(fixture.identity(), scope));
    assertEquals(Set.of(fixture.endpointA(), fixture.endpointB()),
        clientUrls(memberList(fixture.memberA())),
        "a newer member incarnation must be advertised again");

    await(replacementMemberServiceB.revokeAndWithdraw(fixture.identity(), scope));
    assertEquals(Set.of(fixture.endpointA()), clientUrls(memberList(fixture.memberA())),
        "member A must stop advertising the revoked member");
    assertEquals(Set.of(fixture.endpointA()), clientUrls(memberList(fixture.memberB())),
        "member B must serve the same directory after revocation");
    runGoSync(root, "sync-after-revocation", List.of(fixture.endpointA(), fixture.endpointB()),
        List.of(fixture.endpointA()), fixture.key(), fixture.value());
  }

  private record DirectorySyncFixture(String tableGroupId, String endpointA, String endpointB,
      String key, String value, AuthorizedBackendIdentity identity,
      RuntimeServer memberA, RuntimeServer memberB, HBaseDeploymentBindingStore bindings,
      MemberDirectoryLifecycle directoryLifecycle, MemberDirectoryService memberServiceA,
      J50DeploymentBindingAuthorizer authorizer) { }

  private record OwnerPorts(int memberA, int memberB) { }

  private record OwnerServers(RuntimeServer memberA, RuntimeServer memberB)
      implements AutoCloseable {
    @Override
    public void close() {
      Throwable failure = null;
      try {
        memberB.close();
      } catch (RuntimeException | Error cleanup) {
        failure = cleanup;
      }
      try {
        memberA.close();
      } catch (RuntimeException | Error cleanup) {
        if (failure == null) failure = cleanup;
        else if (cleanup != failure) failure.addSuppressed(cleanup);
      }
      if (failure instanceof RuntimeException runtimeFailure) throw runtimeFailure;
      if (failure instanceof Error errorFailure) throw errorFailure;
    }
  }

  private static MemberDirectoryService memberService(AuthorizedBackendIdentity identity,
      String tableGroup, long memberId, long incarnation, String endpoint, String instance,
      J50DeploymentBindingAuthorizer authorizer, HBaseDeploymentBindingStore bindings,
      MemberDirectoryLifecycle directoryLifecycle) throws Exception {
    var configuration = new DeploymentMemberConfiguration("j54-test", tableGroup, memberId,
        incarnation,
        identity.providerId(), "j54-test-realm", identity.scope().connectionProfileId(),
        digest("dataset:" + tableGroup), digest("instance:" + instance), Set.of("read", "write"),
        List.of(URI.create(endpoint)), MEMBER_TTL.toMillis());
    return new MemberDirectoryService(configuration,
        new DeploymentBindingLifecycle(bindings, authorizer, configuration), directoryLifecycle);
  }

  private static void expireBindingInFixture(HBaseDeploymentBindingStore bindings,
      DeploymentBinding.Key key, RequestScope scope) throws Exception {
    DeploymentBinding current = await(bindings.read(key, scope)).orElseThrow();
    // Seed an expired absolute deadline without waiting for a wall-clock TTL
    // in this integration test.
    long expiredAtEpochMillis = Math.max(1, System.currentTimeMillis() - 1_000);
    DeploymentBinding expired = new DeploymentBinding(current.trustDomain(),
        current.tableGroupId(), current.memberId(), current.incarnation(),
        current.datasetDigest(), current.backendIdentityDigest(), current.instanceDigest(),
        current.permissions(), current.clientUrls(), expiredAtEpochMillis,
        Math.addExact(current.version(), 1), current.phase());
    assertTrue(await(bindings.compareAndSet(key, Optional.of(current), expired, scope)),
        "test fixture could not install an expired binding");
  }

  private static void enableMemberDirectoryCapabilities(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider identities, AuthorizedBackendIdentity identity) throws Exception {
    AsyncConnection connection = identities.connectionFor(identity)
        .toCompletableFuture().get(30, TimeUnit.SECONDS);
    TableDescriptor descriptor = connection.getAdmin().getDescriptor(plan.system().table())
        .get(30, TimeUnit.SECONDS);
    assertManifestMatchesCategories(descriptor);
    TableDescriptor enabled = plan.system().withMemberDirectoryCapability(
        plan.system().withDeploymentBindingCapability(descriptor));
    assertTrue(plan.system().supportsDeploymentBindings(enabled));
    assertTrue(plan.system().supportsMemberDirectory(enabled));
    assertManifestMatchesCategories(enabled);
    connection.getAdmin().modifyTable(enabled).get(30, TimeUnit.SECONDS);
  }

  private static void verifyDirectoryAndAuxiliaryManifest(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider identities, AuthorizedBackendIdentity identity) throws Exception {
    AsyncConnection connection = identities.connectionFor(identity)
        .toCompletableFuture().get(30, TimeUnit.SECONDS);
    TableDescriptor descriptor = connection.getAdmin().getDescriptor(plan.system().table())
        .get(30, TimeUnit.SECONDS);
    assertTrue(plan.system().supportsDeploymentBindings(descriptor));
    assertTrue(plan.system().supportsMemberDirectory(descriptor));
    assertTrue(plan.system().supportsAuxiliary(descriptor));
    assertManifestMatchesCategories(descriptor);
  }

  private static void assertManifestMatchesCategories(TableDescriptor descriptor) {
    String encoded = descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE);
    assertTrue(encoded != null, "fresh system table must declare its schema manifest");
    Set<String> manifestCategories = SchemaCapabilityManifest.parse(encoded).capabilities().stream()
        .map(SchemaCapability::id)
        .filter(id -> id.startsWith("system.record."))
        .map(id -> id.substring("system.record.".length()))
        .collect(Collectors.toSet());
    Set<String> categories = Set.of(descriptor.getValue("etcdhbase.m0.record-categories").split(","));
    assertEquals(categories, manifestCategories);
  }

  private static InitializationConfiguration initialization(Path root, int clientPort) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    Path example = root.resolve("config/examples/j05/native-cell-versions.json");
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(example));
    ((ObjectNode) tree.withArray("hbase_profiles").get(0))
        .put("namespace", "j54_member_directory_" + UUID.randomUUID().toString().replace("-", ""))
        .put("quorum", "127.0.0.1")
        .put("client_port", clientPort);
    ObjectNode system = (ObjectNode) tree.withArray("table_groups").get(0).get("system_table");
    boolean hasResultCategory = false;
    for (var category : system.withArray("record_categories")) {
      if (category.asText().equals("RESULT")) {
        hasResultCategory = true;
        break;
      }
    }
    if (!hasResultCategory) system.withArray("record_categories").add("RESULT");
    return new InitializationConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  private static RuntimeConfiguration runtimeConfiguration(
      InitializationConfiguration initialization, String tableGroup) {
    return new RuntimeConfiguration(initialization.schemaVersion(),
        List.of(new RuntimeConfiguration.Listener("j54-member-directory", "127.0.0.1", 0,
            tableGroup)), initialization.hbaseProfiles(), initialization.saltProfiles(),
        initialization.tableGroups(), RESOURCES);
  }

  private static M3RuntimeConfiguration activation(String memberId) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    Path example = WireProcesses.repositoryRoot().resolve("config/examples/m4/activation.json");
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(example));
    tree.put("member_id", memberId).put("owner_lease_ms", 3_000).put("heartbeat_ms", 300);
    return new M3RuntimeConfigurationLoader(M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST)
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  private static M3RuntimeConfiguration ownerActivation(
      M3RuntimeConfiguration base, String instanceId,
      M3RuntimeConfiguration.OwnerForwardingSettings forwarding) {
    return new M3RuntimeConfiguration(base.memberId(), base.ownerLeaseMs(), base.heartbeatMs(),
        base.startupTimeoutMs(), base.shutdownTimeoutMs(), base.memoryBytes(),
        base.maxEtcdRequestBytes(), base.pinShards(), base.pinSlotsPerShard(), base.pinLeaseMs(),
        base.readCacheEnabled(), base.m4LeaseApiEnabled(), base.leaseMinTtlSeconds(),
        base.leaseClockUncertaintyMs(), base.leaseClockMaxDriftPpm(),
        base.leaseMaximumBindings(), base.leaseMaximumKeyBytes(), base.leaseMaximumRevokeCostBytes(),
        instanceId, forwarding, base.activationProfile(), base.resultWindowRetentionMs());
  }

  private static int availablePort() throws IOException {
    try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
      return socket.getLocalPort();
    }
  }

  private static String endpoint(RuntimeServer server) {
    return "http://127.0.0.1:" + server.boundListeners().getFirst().port();
  }

  private static void put(RuntimeServer server, String key, String value) throws Exception {
    var channel = NettyChannelBuilder.forAddress("127.0.0.1",
        server.boundListeners().getFirst().port()).usePlaintext().build();
    try {
      KVGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS).put(
          Rpc.PutRequest.newBuilder().setKey(ByteString.copyFrom(key, StandardCharsets.UTF_8))
              .setValue(ByteString.copyFromUtf8(value)).build());
    } finally {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS), "KV channel did not terminate");
    }
  }

  private static Rpc.MemberListResponse memberList(RuntimeServer server) throws Exception {
    var channel = NettyChannelBuilder.forAddress("127.0.0.1",
        server.boundListeners().getFirst().port()).usePlaintext().build();
    try {
      return ClusterGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
          .memberList(Rpc.MemberListRequest.newBuilder().setLinearizable(true).build());
    } finally {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS), "MemberList channel did not terminate");
    }
  }

  private static Set<String> clientUrls(Rpc.MemberListResponse response) {
    var urls = new LinkedHashSet<String>();
    response.getMembersList().forEach(member -> urls.addAll(member.getClientURLsList()));
    return Set.copyOf(urls);
  }

  private void runGoSync(Path root, String caseName, List<String> initialEndpoints,
      List<String> expectedEndpoints, String key, String value) throws Exception {
    Path log = directory.resolve(caseName + ".log");
    var process = new ProcessBuilder(root.resolve("scripts/dev/go-j03.sh").toString(),
        "-C", root.resolve("testkit/go").toString(), "test", "-tags", "j54memberdirectory",
        "./internal/scenario",
        "-run", "^TestJ54MemberDirectorySyncGet$", "-count=1", "-timeout=5m", "-v")
        .directory(root.toFile());
    process.environment().put("J54_SYNC_INITIAL_ENDPOINTS", String.join(",", initialEndpoints));
    process.environment().put("J54_SYNC_EXPECTED_ENDPOINTS", String.join(",", expectedEndpoints));
    process.environment().put("J54_SYNC_KEY", key);
    process.environment().put("J54_SYNC_VALUE", value);
    WireProcesses.run(process, log, Duration.ofMinutes(3));
    String output = Files.readString(log);
    assertTrue(output.contains("--- PASS: TestJ54MemberDirectorySyncGet"),
        () -> "Go client scenario did not execute for " + caseName + "; output:\n" + output);
    assertTrue(!output.contains("--- SKIP: TestJ54MemberDirectorySyncGet"),
        () -> "Go client scenario skipped for " + caseName + "; output:\n" + output);
    runEtcdctlMemberList(root, caseName, initialEndpoints, expectedEndpoints);
  }

  private void runEtcdctlMemberList(Path root, String caseName, List<String> endpoints,
      List<String> expectedEndpoints) throws Exception {
    String executable = System.getProperty("j54.etcdctl.bin");
    if (executable == null || executable.isBlank()) {
      if (Boolean.getBoolean("j54.etcdctl.required")) {
        throw new IOException("J54 requires etcdctl; set -Dj54.etcdctl.bin to the executable path");
      }
      return;
    }
    Path binary = Path.of(executable).toAbsolutePath();
    assertTrue(Files.isExecutable(binary), "configured etcdctl binary is not executable");
    Path log = directory.resolve(caseName + "-etcdctl.log");
    var process = new ProcessBuilder(binary.toString(),
        "--endpoints=" + String.join(",", endpoints),
        "--dial-timeout=10s", "--command-timeout=30s", "--write-out=json", "member", "list")
        .directory(root.toFile());
    process.environment().remove("ETCDCTL_BIN");
    process.environment().put("ETCDCTL_API", "3");
    WireProcesses.run(process, log, Duration.ofSeconds(45));

    JsonNode response = new ObjectMapper().readTree(Files.readString(log));
    JsonNode members = response.path("members");
    assertTrue(members.isArray(), "etcdctl member list did not return a members array");
    assertEquals(expectedEndpoints.size(), members.size(),
        "etcdctl member list returned an unexpected member count");
    var actualEndpoints = new LinkedHashSet<String>();
    for (JsonNode member : members) {
      JsonNode clientUrls = member.path("clientURLs");
      assertTrue(clientUrls.isArray(), "etcdctl member has no clientURLs array");
      clientUrls.forEach(url -> actualEndpoints.add(url.asText()));
    }
    assertEquals(Set.copyOf(expectedEndpoints), Set.copyOf(actualEndpoints),
        "etcdctl member list returned unexpected client endpoints");
  }

  private static ByteKey digest(String value) throws Exception {
    return ByteKey.copyOf(MessageDigest.getInstance("SHA-256")
        .digest(value.getBytes(StandardCharsets.UTF_8)));
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(60, TimeUnit.SECONDS);
  }
}
