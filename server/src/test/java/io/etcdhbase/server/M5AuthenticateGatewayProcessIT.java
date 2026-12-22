package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import etcdserverpb.AuthGrpc;
import etcdserverpb.KVGrpc;
import etcdserverpb.LeaseGrpc;
import etcdserverpb.Rpc;
import etcdserverpb.WatchGrpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.BootstrapPlan;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.server.membership.OwnerIdentityAssertion;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.EtcdAuthTokenMetadata;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.AuthControlBinding;
import io.etcdhbase.hbase.storage.HBaseDeploymentBindingStore;
import io.etcdhbase.hbase.storage.HBaseAuthControlInitializer;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseMemberDirectoryStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.M3RuntimeConfiguration.OwnerPeer;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.hbase.security.access.Permission.Action;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Exercises real cross-process Authenticate, KV gateways, owner forwarding, and reactivation. */
@Timeout(900)
class M5AuthenticateGatewayProcessIT {
  private static final String TABLE_GROUP = "m5-auth";
  private static final String HBASE_PROFILE = "m5-secure-hbase";
  private static final String PROVIDER_ID = "hbase";
  private static final String TRUST_DOMAIN = "m5-gateway-test";
  private static final String AUTH_CONTROL_TABLE = "auth_sessions";
  private static final String API_ID = "localhost";
  private static final String OWNER_A = "m5-owner-a";
  private static final String OWNER_B = "m5-owner-b";
  private static final String OWNER_C = "m5-owner-c";
  private static final int OWNER_LEASE_MS = 12_000;
  private static final int HEARTBEAT_MS = 1_000;
  private static final int FORCED_SHUTDOWN_TIMEOUT_MS = 1_000;
  private static final Set<PosixFilePermission> PRIVATE_FILE = EnumSet.of(
      PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);
  private static final ByteKey PIN_CONFIGURATION = ByteKey.copyOf(
      new byte[] {0x53, 0x50, 0x49, 0x4e, 0x01, 0x00});
  private static final ByteKey PIN_INITIALIZATION = ByteKey.copyOf(
      new byte[] {0x53, 0x50, 0x49, 0x4e, 0x01, 0x01});

  @TempDir Path temporary;

  void dynamicOldReplicaForwardsToNewOwner(Path temporaryDirectory) throws Exception {
    temporary = temporaryDirectory;
    Path repositoryRoot = WireProcesses.repositoryRoot();
    try (var cluster = TemporaryHBaseClusterProcess.startSecure();
         var apiCertificate = TestTlsCertificate.createWithDnsSans(
             temporary, API_ID, List.of(API_ID));
         var oldReplicaCertificate = TestTlsCertificate.createWithDnsSans(temporary, "old-replica",
             List.of("m52.old-replica.owner.ns.svc.cluster.local"));
         var newOwnerCertificate = TestTlsCertificate.createWithDnsSans(temporary, "new-owner",
             List.of("m53.new-owner.owner.ns.svc.cluster.local"))) {
      DynamicOwnerFixture fixture = prepareDynamicOwnerFixture(cluster, repositoryRoot,
          apiCertificate, oldReplicaCertificate, newOwnerCertificate);
      SecureOwnerEnvironment environment = fixture.environment();
      try (var ownerControl = openOwnerControl(environment.hbase(), environment.plan(),
          environment.adminPrincipal(), environment.adminKeytab());
           var runtimes = new RuntimeProcesses()) {
        OwnerPromotion promotion = promoteExpandedOwner(fixture, ownerControl, runtimes);
        assertForwardedWriteThroughOldReplica(fixture, promotion, ownerControl,
            apiCertificate.certificate());
      }
    }
  }

  private DynamicOwnerFixture prepareDynamicOwnerFixture(TemporaryHBaseClusterProcess cluster,
      Path repositoryRoot, TestTlsCertificate apiCertificate,
      TestTlsCertificate oldReplicaCertificate, TestTlsCertificate newOwnerCertificate)
      throws Exception {
    SecureOwnerEnvironment environment = initializeDynamicOwnerTableGroup(cluster, repositoryRoot);
    int oldApiPort = freePort();
    int newApiPort = freePort();

    KeyPair issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    Path issuerPublicKey = writeIssuerPublicKey(issuer);
    OwnerProcessConfiguration oldReplica = writeDynamicOwnerProcessConfiguration(environment,
        apiCertificate, issuer, issuerPublicKey, "old-replica", "old-pod-uid", 52, oldApiPort,
        oldReplicaCertificate, newOwnerCertificate);
    OwnerProcessConfiguration newOwner = writeDynamicOwnerProcessConfiguration(environment,
        apiCertificate, issuer, issuerPublicKey, "new-owner", "new-pod-uid", 53, newApiPort,
        newOwnerCertificate, oldReplicaCertificate);
    initializeRegistry(oldReplica.runtime(), repositoryRoot,
        environment.clusters().tableGroupClusterId());
    return new DynamicOwnerFixture(environment, oldReplica, newOwner);
  }

  private SecureOwnerEnvironment initializeDynamicOwnerTableGroup(
      TemporaryHBaseClusterProcess cluster, Path repositoryRoot) throws Exception {
    Configuration hbase = cluster.clientConfiguration();
    String realm = required(hbase, "etcdhbase.test.security.realm");
    String adminPrincipal = "admin@" + realm;
    Path adminKeytab = Path.of(required(hbase, "etcdhbase.test.security.admin.keytab"));
    Path krb5Configuration = Path.of(required(hbase, "etcdhbase.test.security.krb5"));
    Path hbaseSite = writeHBaseSite(hbase);
    SecretFiles secrets = writeSecrets(adminKeytab, realm);
    String namespace = "j213" + UUID.randomUUID().toString().replace("-", "");
    InitializationConfiguration initialization = initialization(repositoryRoot, namespace,
        hbase.getInt("hbase.zookeeper.property.clientPort", -1));
    M3TableGroupPlan plan = M3TableGroupPlan.from(
        TableGroupPlanFactory.create(initialization, TABLE_GROUP, null));
    var clusters = initializeTableGroup(hbase, plan, adminPrincipal, adminKeytab, activation("53"));
    enableMemberCapabilities(hbase, plan, adminPrincipal, adminKeytab);
    grantUserDataAccess(hbase, plan, adminPrincipal, adminKeytab);
    initializeAuthControl(hbase, plan, adminPrincipal, adminKeytab);
    return new SecureOwnerEnvironment(hbase, realm, adminPrincipal, adminKeytab,
        krb5Configuration, hbaseSite, secrets, initialization, plan, clusters);
  }

  private OwnerProcessConfiguration writeDynamicOwnerProcessConfiguration(
      SecureOwnerEnvironment environment, TestTlsCertificate apiCertificate,
      KeyPair issuer, Path issuerPublicKey, String nodeName, String podUid, long memberId,
      int apiPort, TestTlsCertificate certificate,
      TestTlsCertificate peerCertificate) throws Exception {
    int ownerPort = freePort();
    String configuredMemberId = Long.toString(memberId);
    PodIdentity identity = writePodIdentity(issuer, issuerPublicKey, nodeName, podUid,
        configuredMemberId, ownerPort, certificate);
    Path runtime = writeRuntimeConfiguration(environment.initialization(),
        environment.clusters().hbaseClusterId(), environment.adminPrincipal(),
        environment.secrets().directory(), environment.hbaseSite(), apiCertificate, apiPort);
    Path activation = writeDynamicActivation(nodeName, configuredMemberId, ownerPort,
        certificate, peerCertificate, apiPort, identity);
    return new OwnerProcessConfiguration(nodeName, memberId, podUid, apiPort, runtime, activation);
  }

  private OwnerPromotion promoteExpandedOwner(DynamicOwnerFixture fixture,
      OwnerControlReader ownerControl, RuntimeProcesses runtimes) throws Exception {
    SecureOwnerEnvironment environment = fixture.environment();
    ProcessNode oldReplica = startDynamicOwnerProcess(environment, fixture.oldReplica(), runtimes);
    long originalProcessId = oldReplica.pid();
    CommitState oldOwner = ownerControl.read();
    assertTrue(oldOwner.ownerInstance().isPresent(), "the original replica must acquire first");

    oldReplica.pause();
    CommitState expandedOwner;
    try {
      startDynamicOwnerProcess(environment, fixture.newOwner(), runtimes);
      expandedOwner = awaitOwnerDifferent(ownerControl,
          oldOwner.ownerInstance().orElseThrow(), Duration.ofSeconds(30));
    } finally {
      oldReplica.resume();
    }
    assertTrue(oldReplica.isAlive(), "the old replica must resume without restarting");
    assertEquals(originalProcessId, oldReplica.pid(), "the original runtime process must be reused");
    assertEquals(Set.of(fixture.oldReplica().memberId(), fixture.newOwner().memberId()),
        Set.copyOf(ownerControl.memberIds(TABLE_GROUP)));
    return new OwnerPromotion(expandedOwner);
  }

  private ProcessNode startDynamicOwnerProcess(SecureOwnerEnvironment environment,
      OwnerProcessConfiguration processConfiguration, RuntimeProcesses runtimes) throws Exception {
    return runtimes.start(processConfiguration.runtime(), processConfiguration.activation(),
        environment.hbaseSite(), environment.krb5Configuration(),
        "dynamic-" + processConfiguration.nodeName() + ".log", processConfiguration.apiPort(),
        false, Map.of("POD_UID", processConfiguration.podUid(), "POD_IP", "127.0.0.1"));
  }

  private void assertForwardedWriteThroughOldReplica(DynamicOwnerFixture fixture,
      OwnerPromotion promotion, OwnerControlReader ownerControl, Path apiCertificate)
      throws Exception {
    ManagedChannel channel = tlsChannel(fixture.oldReplica().apiPort(), apiCertificate);
    try {
      String token = AuthGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .authenticate(Rpc.AuthenticateRequest.newBuilder()
              .setName("alice@" + fixture.environment().realm())
              .setPassword(fixturePassword()).build())
          .getToken();
      CommitState before = ownerControl.read();
      assertEquals(promotion.expandedOwner().ownerInstance(), before.ownerInstance(),
          "the expanded Pod must keep the owner lease while the old replica writes");
      Rpc.PutResponse put = authenticatedKv(channel, token).withDeadlineAfter(60, TimeUnit.SECONDS)
          .put(Rpc.PutRequest.newBuilder()
              .setKey(ByteString.copyFromUtf8("j21.3-dynamic-owner-put"))
              .setValue(ByteString.copyFromUtf8("forwarded-to-expanded-owner")).build());
      CommitState after = ownerControl.read();
      assertEquals(fixture.oldReplica().memberId(), put.getHeader().getMemberId(),
          "the public response must retain the old replica's member identity");
      assertEquals(promotion.expandedOwner().ownerInstance(), after.ownerInstance());
      assertEquals(before.publishedRevision() + 1, after.publishedRevision());
      assertEquals(after.publishedRevision(), put.getHeader().getRevision());
      Rpc.RangeResponse readback = authenticatedKv(channel, token).withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder()
              .setKey(ByteString.copyFromUtf8("j21.3-dynamic-owner-put")).build());
      assertEquals("forwarded-to-expanded-owner", readback.getKvs(0).getValue().toStringUtf8());
    } finally {
      closeChannel(channel);
    }
  }

  private static CommitState awaitOwnerDifferent(OwnerControlReader control,
      String originalOwner, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    CommitState observed = control.read();
    while (System.nanoTime() < deadline) {
      if (observed.ownerInstance().filter(instance -> !instance.equals(originalOwner)).isPresent()
          && observed.ownerLeaseDeadlineEpochMillis() > System.currentTimeMillis()) {
        return observed;
      }
      Thread.sleep(100);
      observed = control.read();
    }
    throw new AssertionError("expanded replica did not acquire the expired owner lease");
  }

  @Test
  void activeRuntimeRequiresItsActualAuthControlBindingBeforeRecovery() throws Exception {
    Path root = WireProcesses.repositoryRoot();
    try (var cluster = TemporaryHBaseClusterProcess.startSecure();
         var apiCertificate = TestTlsCertificate.createWithDnsSans(temporary, API_ID, List.of(API_ID));
         var ownerCertificate = TestTlsCertificate.create(temporary, OWNER_A)) {
      Configuration hbase = cluster.clientConfiguration();
      String principal = "admin@" + required(hbase, "etcdhbase.test.security.realm");
      Path keytab = Path.of(required(hbase, "etcdhbase.test.security.admin.keytab"));
      Path krb5 = Path.of(required(hbase, "etcdhbase.test.security.krb5"));
      Path hbaseSite = writeHBaseSite(hbase);
      SecretFiles secrets = writeSecrets(keytab, required(hbase, "etcdhbase.test.security.realm"));
      String namespace = "m5active" + UUID.randomUUID().toString().replace("-", "");
      var initialization = initialization(root, namespace,
          hbase.getInt("hbase.zookeeper.property.clientPort", -1));
      var plan = M3TableGroupPlan.from(TableGroupPlanFactory.create(initialization, TABLE_GROUP, null));
      var activation = activation("51");
      var clusters = initializeTableGroup(hbase, plan, principal, keytab, activation);
      initializeAuthControl(hbase, plan, principal, keytab);
      initializeAuthControl(hbase, plan, principal, keytab, "auth_sessions_b", TRUST_DOMAIN);
      initializeAuthControl(hbase, plan, principal, keytab, "auth_sessions_c", "other-domain");
      publishActiveFixture(hbase, plan, principal, keytab, activation);

      int port = freePort();
      Path runtime = writeRuntimeConfiguration(initialization, clusters.hbaseClusterId(),
          principal, secrets.directory(), hbaseSite, apiCertificate, port);
      initializeRegistry(runtime, root, clusters.tableGroupClusterId());
      int ownerPort = freePort();
      Path peers = writeTrustedPeerCertificates(ownerCertificate);
      Path activationFile = writeActivation(root, OWNER_A, "51", ownerPort, ownerCertificate, peers,
          List.of(new OwnerPeer(OWNER_A, "127.0.0.1", ownerPort, OWNER_A)),
          false, OWNER_LEASE_MS, HEARTBEAT_MS);
      try (ProcessNode ignored = startRuntime(runtime, activationFile, hbaseSite, krb5,
          "active-a.log", port, false)) {
        assertTrue(ignored.pid() > 0);
      }
      deletePinMarkers(hbase, plan, principal, keytab);
      try (var control = openOwnerControl(hbase, plan, principal, keytab)) {
        byte[] before = control.snapshotToken();
        assertRejectedBinding(runtime, activationFile, hbaseSite, krb5, port, control,
            before, "table_name", "auth_sessions_b", false);
        assertRejectedBinding(runtime, activationFile, hbaseSite, krb5, port, control,
            before, "provider_id", "different-control-provider", false);
        assertRejectedBinding(runtime, activationFile, hbaseSite, krb5, port, control,
            before, "trust_domain", "other-domain", true);
      }
    }
  }

  @Test
  void authenticatesOnAThenUsesBGetPutTxnAndReactivatesAfterFullStop() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.BASELINE);
  }

  @Test
  void bothRuntimesRejectNewReadsAfterExternalAclRemoval() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.RANGE_ACL);
  }

  @Test
  void warmedCachesOnBothRuntimesRejectThePreviousCredentialGeneration() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.CACHE_ROTATION);
  }

  @Test
  void idleWatchesOnBothRuntimesEndAfterExternalAclRemoval() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.WATCH_ACL);
  }

  @Test
  void keepAlivesOnBothRuntimesRejectRequestsAfterExternalAclRemoval() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.KEEP_ALIVE_ACL);
  }

  @Test
  void ordinaryUserCompactViaStandbyIsDeniedWithoutPersistingWork() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.COMPACT_REJECTION);
  }

  @Test
  void forwardedCompactRequiresActualAdminAndRejectsRevocation() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.COMPACT_ACL);
  }

  @Test
  void authenticatesDuringRecoveryAndGatesDataUntilReady() throws Exception {
    exerciseAuthenticatedRuntimes(Scenario.STARTUP_READINESS);
  }

  @Test
  void sigtermCompletesShutdownHookAfterWithdrawingTheConfiguredMemberAdvertisement() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(
        System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).startsWith("windows"),
        "the package shutdown check sends POSIX SIGTERM");
    exerciseAuthenticatedRuntimes(Scenario.SIGTERM_SHUTDOWN);
  }

  @Test
  void sigtermDuringPackagedPutResponseFramingPreservesCommittedResult() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(
        System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).startsWith("windows"),
        "the package shutdown check sends POSIX SIGTERM");
    exerciseAuthenticatedRuntimes(Scenario.SIGTERM_OUTBOUND);
  }

  @Test
  void shutdownBudgetExpiryStopsOwnerRenewalBeforeForcedExitAndRecovery() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(
        System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).startsWith("windows"),
        "the package shutdown check sends POSIX SIGTERM");
    exerciseAuthenticatedRuntimes(Scenario.SIGTERM_OUTBOUND_FORCED);
  }

  private enum Scenario {
    BASELINE, CACHE_ROTATION, RANGE_ACL, WATCH_ACL, KEEP_ALIVE_ACL, COMPACT_REJECTION, COMPACT_ACL,
    STARTUP_READINESS, SIGTERM_SHUTDOWN, SIGTERM_OUTBOUND, SIGTERM_OUTBOUND_FORCED
  }

  private void exerciseAuthenticatedRuntimes(Scenario scenario) throws Exception {
    boolean cacheRotation = scenario == Scenario.CACHE_ROTATION;
    boolean publicTestLease = cacheRotation || scenario == Scenario.WATCH_ACL || scenario == Scenario.KEEP_ALIVE_ACL;
    Map<String, String> cacheEnvironment = cacheRotation ? Map.of("J51_3_CACHE_EVIDENCE", "true") : Map.of();
    boolean compactRejection = scenario == Scenario.COMPACT_REJECTION;
    int ownerLeaseMs = compactRejection ? 600_000 : OWNER_LEASE_MS;
    int heartbeatMs = compactRejection ? 180_000 : HEARTBEAT_MS;
    Path repositoryRoot = WireProcesses.repositoryRoot();
    try (var cluster = TemporaryHBaseClusterProcess.startSecure();
         var apiCertificate = TestTlsCertificate.createWithDnsSans(
             temporary, API_ID, List.of(API_ID));
         var ownerACertificate = TestTlsCertificate.create(temporary, OWNER_A);
         var ownerBCertificate = TestTlsCertificate.create(temporary, OWNER_B);
         var ownerCCertificate = TestTlsCertificate.create(temporary, OWNER_C)) {
      Configuration hbase = cluster.clientConfiguration();
      String realm = required(hbase, "etcdhbase.test.security.realm");
      String adminPrincipal = "admin@" + realm;
      Path adminKeytab = Path.of(required(hbase, "etcdhbase.test.security.admin.keytab"));
      Path krb5Configuration = Path.of(required(hbase, "etcdhbase.test.security.krb5"));
      Path hbaseSite = writeHBaseSite(hbase);
      SecretFiles secrets = writeSecrets(adminKeytab, realm);

      String namespace = "m5auth" + UUID.randomUUID().toString().replace("-", "");
      InitializationConfiguration initialization = initialization(
          repositoryRoot, namespace, hbase.getInt("hbase.zookeeper.property.clientPort", -1));
      M3TableGroupPlan plan = M3TableGroupPlan.from(
          TableGroupPlanFactory.create(initialization, TABLE_GROUP, null));
      M3RuntimeConfiguration bootstrapActivation = activation("51", ownerLeaseMs, heartbeatMs);
      var clusters = initializeTableGroup(
          hbase, plan, adminPrincipal, adminKeytab, bootstrapActivation);
      if (compactRejection || scenario == Scenario.COMPACT_ACL) {
        enableCompactCapabilities(hbase, plan, adminPrincipal, adminKeytab);
      }
      if (scenario == Scenario.SIGTERM_SHUTDOWN) {
        enableMemberCapabilities(hbase, plan, adminPrincipal, adminKeytab);
      }
      String hbaseClusterId = clusters.hbaseClusterId();
      grantUserDataAccess(hbase, plan, adminPrincipal, adminKeytab);
      initializeAuthControl(hbase, plan, adminPrincipal, adminKeytab);

      int apiPortA = freePort();
      int apiPortB = freePort();
      int apiPortC = freePort();
      Path apiServerFile = writeRuntimeConfiguration(initialization, hbaseClusterId,
          adminPrincipal, secrets.directory(), hbaseSite, apiCertificate, apiPortA);
      Path apiServerBFile = writeRuntimeConfiguration(initialization, hbaseClusterId,
          adminPrincipal, secrets.directory(), hbaseSite, apiCertificate, apiPortB);
      Path apiServerCFile = writeRuntimeConfiguration(initialization, hbaseClusterId,
          adminPrincipal, secrets.directory(), hbaseSite, apiCertificate, apiPortC);
      initializeRegistry(apiServerFile, repositoryRoot, clusters.tableGroupClusterId());

      int ownerAPort = freePort();
      int ownerBPort = freePort();
      int ownerCPort = freePort();
      Path trustedPeers = writeTrustedPeerCertificates(
          ownerACertificate, ownerBCertificate, ownerCCertificate);
      List<OwnerPeer> peers = List.of(
          new OwnerPeer(OWNER_A, "127.0.0.1", ownerAPort, OWNER_A),
          new OwnerPeer(OWNER_B, "127.0.0.1", ownerBPort, OWNER_B),
          new OwnerPeer(OWNER_C, "127.0.0.1", ownerCPort, OWNER_C));
      int shutdownTimeoutMs = scenario == Scenario.SIGTERM_OUTBOUND_FORCED
          ? FORCED_SHUTDOWN_TIMEOUT_MS : 30_000;
      Path activationA = writeActivation(repositoryRoot, OWNER_A, "51", ownerAPort,
          ownerACertificate, trustedPeers, peers, publicTestLease, ownerLeaseMs, heartbeatMs,
          shutdownTimeoutMs);
      if (scenario == Scenario.SIGTERM_SHUTDOWN) {
        activationA = enableMemberAdvertisement(activationA, OWNER_A, apiPortA);
      }
      Path activationB = writeActivation(repositoryRoot, OWNER_B, "52", ownerBPort,
          ownerBCertificate, trustedPeers, peers, publicTestLease, ownerLeaseMs, heartbeatMs);
      Path activationC = writeActivation(repositoryRoot, OWNER_C, "53", ownerCPort,
          ownerCCertificate, trustedPeers, peers, publicTestLease, ownerLeaseMs, heartbeatMs);

      ProcessNode processA = null;
      ProcessNode processB = null;
      ProcessNode processC = null;
      try (var ownerControl = openOwnerControl(hbase, plan, adminPrincipal, adminKeytab)) {
        assertTrue(ownerControl.read().ownerInstance().isEmpty(),
            "the unique test table group must have no owner before A starts");
      }
      Throwable primaryFailure = null;
      try {
        if (scenario == Scenario.SIGTERM_OUTBOUND
            || scenario == Scenario.SIGTERM_OUTBOUND_FORCED) {
          Path barrier = Files.createDirectory(temporary.resolve("outbound-barrier"));
          Path shutdownBlock = scenario == Scenario.SIGTERM_OUTBOUND_FORCED
              ? Files.createDirectory(temporary.resolve("shutdown-block")) : null;
          processA = startPackagedRuntimeMain(apiServerFile, activationA, hbaseSite,
              krb5Configuration, "runtime-outbound.log", apiPortA, j56PackageRuntimeDirectory(),
              barrier, shutdownBlock);
          verifySigtermDuringOutbound(processA, apiServerCFile, activationC, hbaseSite,
              krb5Configuration, apiCertificate.certificate(), realm, hbase, plan,
              adminPrincipal, adminKeytab, apiPortC, barrier, shutdownBlock,
              scenario == Scenario.SIGTERM_OUTBOUND_FORCED);
          processA = null;
          return;
        }
        if (scenario == Scenario.SIGTERM_SHUTDOWN) {
          processA = startPackagedRuntimeMain(apiServerFile, activationA, hbaseSite,
              krb5Configuration, "runtime-sigterm.log", apiPortA, j56PackageRuntimeDirectory());
          try (var ownerControl = openOwnerControl(hbase, plan, adminPrincipal, adminKeytab)) {
            assertEquals(List.of(1701L), ownerControl.memberIds(TABLE_GROUP),
                "the packaged runtime must publish its configured member before readiness");
          }
          processA.close();
          try (var ownerControl = openOwnerControl(hbase, plan, adminPrincipal, adminKeytab)) {
            ExecutionException unavailable = assertThrows(ExecutionException.class,
                () -> ownerControl.memberIds(TABLE_GROUP));
            assertTrue(unavailable.getCause() instanceof MemberDirectoryLifecycle.DirectoryFailure,
                "the withdrawn member directory must fail closed after SIGTERM");
            assertEquals(MemberDirectoryLifecycle.Reason.UNAVAILABLE,
                ((MemberDirectoryLifecycle.DirectoryFailure) unavailable.getCause()).reason());
          }
          return;
        }
        Path packagedRuntime = scenario == Scenario.STARTUP_READINESS
            ? j56PackageRuntimeDirectory() : null;
        processA = startRuntime(apiServerFile, activationA, hbaseSite, krb5Configuration,
            "runtime-a.log", apiPortA, publicTestLease, packagedRuntime,
            scenario == Scenario.STARTUP_READINESS, cacheEnvironment);
        if (scenario == Scenario.STARTUP_READINESS) {
          verifyStartupReadiness(processA, apiCertificate.certificate(), realm);
          return;
        }
        // Startup can upgrade the table capability; reopen the reader to observe it.
        try (var ownerControl = openOwnerControl(hbase, plan, adminPrincipal, adminKeytab)) {
          CommitState ownerAfterAStarts = ownerControl.read();
          assertTrue(ownerAfterAStarts.ownerInstance().isPresent(),
              "A must acquire the owner lease before B starts");
          assertTrue(ownerAfterAStarts.ownerLeaseDeadlineEpochMillis() > System.currentTimeMillis(),
              "A's persisted owner lease must still be active");

          processB = startRuntime(apiServerBFile, activationB, hbaseSite, krb5Configuration,
              "runtime-b.log", apiPortB, publicTestLease, null, false, cacheEnvironment);
          assertNotEquals(ProcessHandle.current().pid(), processA.pid());
          assertNotEquals(ProcessHandle.current().pid(), processB.pid());
          assertNotEquals(processA.pid(), processB.pid());
          assertSameOwner(ownerAfterAStarts, ownerControl.read(), "after B starts");

          String token = verifyAuthenticateOnAAndKvThroughB(processA.port(), processB.port(),
              apiCertificate.certificate(), realm, ownerControl, ownerAfterAStarts);
          if (scenario == Scenario.COMPACT_ACL) {
            verifyForwardedCompactAcl(hbase, plan, adminPrincipal, adminKeytab,
                processB.port(), apiCertificate.certificate(), token, ownerControl, ownerAfterAStarts);
          }
          if (scenario == Scenario.RANGE_ACL) {
            verifyExternalAclRemoval(hbase, plan, adminPrincipal, adminKeytab,
                processA.port(), processB.port(), apiCertificate.certificate(), token);
          }
          if (scenario == Scenario.WATCH_ACL) {
            verifyIdleWatchAclRemoval(hbase, plan, adminPrincipal, adminKeytab,
                processA.port(), processB.port(), apiCertificate.certificate(), token);
          }
          if (scenario == Scenario.KEEP_ALIVE_ACL) {
            verifyKeepAliveAclRemoval(hbase, plan, adminPrincipal, adminKeytab,
                processA.port(), processB.port(), apiCertificate.certificate(), token);
          }
          if (compactRejection) {
            verifyOrdinaryUserCompactRejection(processB.port(), apiCertificate.certificate(), token,
                ownerControl);
          }

          if (cacheRotation) {
            var range = Rpc.RangeRequest.newBuilder()
                .setKey(ByteString.copyFromUtf8("j50-cross-process-put")).build();
            warmReadCache(processA, apiCertificate.certificate(), token, range);
            warmReadCache(processB, apiCertificate.certificate(), token, range);
            rotateCacheTestCredentials(apiServerFile, apiServerCFile, secrets.directory(),
                repositoryRoot, clusters.tableGroupClusterId());
            verifyRotatedTokenRejected(processA, apiCertificate.certificate(), token, range);
            verifyRotatedTokenRejected(processB, apiCertificate.certificate(), token, range);
            processC = startRuntime(apiServerCFile, activationC, hbaseSite, krb5Configuration,
                "runtime-c.log", apiPortC, true, null, false, cacheEnvironment);
            ManagedChannel channel = tlsChannel(processC.port(), apiCertificate.certificate());
            try {
              String freshToken = AuthGrpc.newBlockingStub(channel)
                  .withDeadlineAfter(60, TimeUnit.SECONDS)
                  .authenticate(Rpc.AuthenticateRequest.newBuilder().setName("alice@" + realm)
                      .setPassword(fixturePassword()).build()).getToken();
              assertNotEquals(token, freshToken);
              assertEquals(1, authenticatedKv(channel, freshToken)
                  .withDeadlineAfter(60, TimeUnit.SECONDS).range(range).getKvsCount());
            } finally {
              closeChannel(channel);
            }
            verifyRotatedTokenRejected(processC, apiCertificate.certificate(), token, range);
            return;
          }
          if (compactRejection) return;
          // Stop the standby first so it cannot take over while A releases its owner lease.
          processB.close();
          processA.close();
          processB = null;
          processA = null;
          Thread.sleep(OWNER_LEASE_MS + HEARTBEAT_MS);

          processC = startRuntime(apiServerCFile, activationC, hbaseSite, krb5Configuration,
              "runtime-c.log", apiPortC, publicTestLease);
          verifyPersistedTokenOnRestartedReplica(
              processC.port(), apiCertificate.certificate(), token);
        }
      } catch (Exception | Error failure) {
        primaryFailure = failure;
        throw failure;
      } finally {
        closeProcesses(primaryFailure, processC, processB, processA);
      }
    }
  }

  private static void verifyForwardedCompactAcl(Configuration configuration, M3TableGroupPlan plan,
      String principal, Path keytab, int followerPort, Path certificate, String token,
      OwnerControlReader control, CommitState expectedOwner) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(principal, keytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      ManagedChannel channel = tlsChannel(followerPort, certificate);
      try {
        var kv = authenticatedKv(channel, token);
        var before = control.read();
        assertSameOwner(expectedOwner, before, "before denied follower Compact");
        long target = before.publishedRevision();
        long beforeRecords = control.countRecords(SystemRecordType.COMPACTION);
        assertCompactDenied(kv, target);
        assertCompactUnchanged(control, before, beforeRecords, expectedOwner);

        var admin = connection.getAdmin();
        grantCompactAdmin(admin, plan);
        assertForwardedCompactSelected(kv, target, control, expectedOwner, beforeRecords);
        verifyCompactAfterAdminRevocation(admin, plan, kv, control, expectedOwner);
      } finally {
        closeChannel(channel);
      }
    }
  }

  private static void grantCompactAdmin(AsyncAdmin admin, M3TableGroupPlan plan) throws Exception {
    for (var schema : plan.source().tables()) {
      var table = TableName.valueOf(plan.source().namespace(), schema.tableName());
      var permission = Permission.newBuilder(table).withActions(Action.ADMIN).build();
      admin.grant(new UserPermission("alice", permission), true).get(60, TimeUnit.SECONDS);
      waitForPermission(admin, permission, true);
    }
  }

  private static void assertForwardedCompactSelected(KVGrpc.KVBlockingStub kv, long target,
      OwnerControlReader control, CommitState expectedOwner, long beforeRecords) throws Exception {
    var result = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
        .compact(Rpc.CompactionRequest.newBuilder().setRevision(target).build());
    assertEquals(52, result.getHeader().getMemberId());
    assertEquals(target, result.getHeader().getRevision());
    var selected = control.read();
    assertSameOwner(expectedOwner, selected, "after authorized follower Compact");
    assertEquals(target, selected.compactRevision());
    assertTrue(selected.compactOperationId().isPresent());
    assertEquals(beforeRecords + 1, control.countRecords(SystemRecordType.COMPACTION));
  }

  private static void verifyCompactAfterAdminRevocation(AsyncAdmin admin, M3TableGroupPlan plan,
      KVGrpc.KVBlockingStub kv, OwnerControlReader control, CommitState expectedOwner) throws Exception {
    var permission = Permission.newBuilder(plan.primary().table()).withActions(Action.ADMIN).build();
    admin.revoke(new UserPermission("alice", permission)).get(60, TimeUnit.SECONDS);
    waitForPermission(admin, permission, false);
    var dataPermission = Permission.newBuilder(plan.primary().table())
        .withActions(Action.READ, Action.WRITE, Action.EXEC).build();
    waitForPermission(admin, dataPermission, true);
    // Exercise the same authenticated session after ADMIN is gone; data writes must still work.
    long next = kv.withDeadlineAfter(60, TimeUnit.SECONDS).put(Rpc.PutRequest.newBuilder()
        .setKey(ByteString.copyFromUtf8("j52-compact-after-revoke"))
        .setValue(ByteString.copyFromUtf8("new")).build()).getHeader().getRevision();
    var beforeRevoked = control.read();
    long recordsAfterGrant = control.countRecords(SystemRecordType.COMPACTION);
    assertCompactDenied(kv, next);
    assertCompactUnchanged(control, beforeRevoked, recordsAfterGrant, expectedOwner);
  }

  private static void assertCompactDenied(KVGrpc.KVBlockingStub kv, long revision) {
    var failure = assertThrows(StatusRuntimeException.class, () -> kv.withDeadlineAfter(60, TimeUnit.SECONDS)
        .compact(Rpc.CompactionRequest.newBuilder().setRevision(revision).build()));
    assertEquals(Status.Code.PERMISSION_DENIED, failure.getStatus().getCode());
  }

  private static void assertCompactUnchanged(OwnerControlReader control, CommitState before,
      long records, CommitState expectedOwner) throws Exception {
    var after = control.read();
    assertSameOwner(expectedOwner, after, "after denied follower Compact");
    assertEquals(before.compactRevision(), after.compactRevision());
    assertEquals(before.compactOperationId(), after.compactOperationId());
    assertEquals(records, control.countRecords(SystemRecordType.COMPACTION), "denial must not create a COMPACTION record");
  }

  private void verifyKeepAliveAclRemoval(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab, int portA, int portB, Path certificate,
      String token) throws Exception {
    ManagedChannel grantChannel = tlsChannel(portA, certificate);
    long leaseId;
    try {
      var metadata = new Metadata();
      metadata.put(EtcdAuthTokenMetadata.key(), token);
      var channel = ClientInterceptors.intercept(grantChannel,
          MetadataUtils.newAttachHeadersInterceptor(metadata));
      var granted = LeaseGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .leaseGrant(Rpc.LeaseGrantRequest.newBuilder().setTTL(300).build());
      leaseId = granted.getID();
      assertNotEquals(0, leaseId);
      assertTrue(granted.getTTL() > 0);
    } finally {
      closeChannel(grantChannel);
    }

    try (var first = new KeepAlive(portA, certificate, token);
         var second = new KeepAlive(portB, certificate, token);
         var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      first.send(leaseId);
      first.awaitInitialRenewal(leaseId);
      second.send(leaseId);
      second.awaitInitialRenewal(leaseId);

      var admin = connection.getAdmin();
      Permission permission = Permission.newBuilder(plan.primary().table())
          .withActions(Action.READ, Action.WRITE, Action.EXEC).build();
      var entry = new UserPermission("alice", permission);
      try {
        first.assertActive();
        second.assertActive();
        admin.revoke(entry).get(60, TimeUnit.SECONDS);
        waitForPermission(admin, permission, false);
        first.send(leaseId);
        second.send(leaseId);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        first.awaitPermissionDenied(deadline);
        second.awaitPermissionDenied(deadline);
      } finally {
        admin.grant(entry, false).get(60, TimeUnit.SECONDS);
        waitForPermission(admin, permission, true);
      }
    }
  }

  private static final class KeepAlive implements AutoCloseable {
    private final ManagedChannel channel;
    private final StreamObserver<Rpc.LeaseKeepAliveRequest> requests;
    private final CompletableFuture<Rpc.LeaseKeepAliveResponse> initial = new CompletableFuture<>();
    private final CompletableFuture<Throwable> afterInitial = new CompletableFuture<>();
    private final AtomicInteger responseCount = new AtomicInteger();

    private KeepAlive(int port, Path certificate, String token) throws Exception {
      channel = tlsChannel(port, certificate);
      var metadata = new Metadata();
      metadata.put(EtcdAuthTokenMetadata.key(), token);
      var stub = LeaseGrpc.newStub(ClientInterceptors.intercept(channel,
          MetadataUtils.newAttachHeadersInterceptor(metadata))).withDeadlineAfter(120, TimeUnit.SECONDS);
      try {
        requests = stub.leaseKeepAlive(new StreamObserver<>() {
          @Override public void onNext(Rpc.LeaseKeepAliveResponse response) {
            if (responseCount.incrementAndGet() == 1) initial.complete(response);
            else afterInitial.complete(new IllegalStateException("unauthorized KeepAlive response"));
          }
          @Override public void onError(Throwable failure) {
            initial.completeExceptionally(failure);
            afterInitial.complete(failure);
          }
          @Override public void onCompleted() {
            var failure = new IllegalStateException("KeepAlive ended without an authorization error");
            initial.completeExceptionally(failure);
            afterInitial.complete(failure);
          }
        });
      } catch (RuntimeException | Error failure) {
        channel.shutdownNow();
        throw failure;
      }
    }

    private void send(long leaseId) {
      requests.onNext(Rpc.LeaseKeepAliveRequest.newBuilder().setID(leaseId).build());
    }

    private void awaitInitialRenewal(long leaseId) throws Exception {
      var response = initial.get(60, TimeUnit.SECONDS);
      assertEquals(leaseId, response.getID());
      assertTrue(response.getTTL() > 0);
    }

    private void assertActive() {
      assertFalse(afterInitial.isDone(), "KeepAlive must remain active before ACL removal");
    }

    private void awaitPermissionDenied(long deadlineNanos) throws Exception {
      long remaining = Math.max(0, deadlineNanos - System.nanoTime());
      Throwable result = afterInitial.get(remaining, TimeUnit.NANOSECONDS);
      assertEquals(Status.Code.PERMISSION_DENIED, Status.fromThrowable(result).getCode());
      assertEquals(1, responseCount.get(), "revoked KeepAlive must not return a renewal");
    }

    @Override public void close() throws Exception {
      if (!afterInitial.isDone()) requests.onCompleted();
      closeChannel(channel);
    }
  }

  private void verifyIdleWatchAclRemoval(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab, int portA, int portB, Path certificate,
      String token) throws Exception {
    try (var first = new IdleWatch(portA, certificate, token);
         var second = new IdleWatch(portB, certificate, token);
         var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      first.awaitCreated();
      second.awaitCreated();
      var admin = connection.getAdmin();
      Permission permission = Permission.newBuilder(plan.primary().table())
          .withActions(Action.READ, Action.WRITE, Action.EXEC).build();
      var entry = new UserPermission("alice", permission);
      try {
        first.assertActive();
        second.assertActive();
        admin.revoke(entry).get(60, TimeUnit.SECONDS);
        waitForPermission(admin, permission, false);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        first.awaitPermissionDenied(deadline);
        second.awaitPermissionDenied(deadline);
      } finally {
        admin.grant(entry, false).get(60, TimeUnit.SECONDS);
        waitForPermission(admin, permission, true);
      }
    }
  }

  private static final class IdleWatch implements AutoCloseable {
    private final ManagedChannel channel;
    private final StreamObserver<Rpc.WatchRequest> requests;
    private final CompletableFuture<Void> created = new CompletableFuture<>();
    private final CompletableFuture<Throwable> terminated = new CompletableFuture<>();
    private final AtomicInteger events = new AtomicInteger();

    private IdleWatch(int port, Path certificate, String token) throws Exception {
      channel = tlsChannel(port, certificate);
      var metadata = new Metadata();
      metadata.put(EtcdAuthTokenMetadata.key(), token);
      var stub = WatchGrpc.newStub(ClientInterceptors.intercept(channel,
          MetadataUtils.newAttachHeadersInterceptor(metadata))).withDeadlineAfter(90, TimeUnit.SECONDS);
      try {
        requests = stub.watch(new StreamObserver<>() {
          @Override public void onNext(Rpc.WatchResponse response) {
            events.addAndGet(response.getEventsCount());
            if (response.getCanceled()) {
              var failure = new IllegalStateException("Watch was canceled without an authorization error");
              created.completeExceptionally(failure);
              terminated.complete(failure);
            } else if (response.getCreated()) {
              created.complete(null);
            }
          }
          @Override public void onError(Throwable failure) {
            created.completeExceptionally(failure);
            terminated.complete(failure);
          }
          @Override public void onCompleted() {
            var failure = new IllegalStateException("Watch ended without an authorization error");
            created.completeExceptionally(failure);
            terminated.complete(failure);
          }
        });
        requests.onNext(Rpc.WatchRequest.newBuilder().setCreateRequest(
            Rpc.WatchCreateRequest.newBuilder()
                .setKey(ByteString.copyFromUtf8("j51-idle-watch"))).build());
      } catch (RuntimeException | Error failure) {
        channel.shutdownNow();
        throw failure;
      }
    }

    private void awaitCreated() throws Exception {
      created.get(60, TimeUnit.SECONDS);
    }

    private void assertActive() {
      assertFalse(terminated.isDone(), "Watch must remain active before ACL removal");
    }

    private void awaitPermissionDenied(long deadlineNanos) throws Exception {
      long remaining = Math.max(0, deadlineNanos - System.nanoTime());
      Throwable failure = terminated.get(remaining, TimeUnit.NANOSECONDS);
      assertEquals(Status.Code.PERMISSION_DENIED, Status.fromThrowable(failure).getCode());
      assertEquals(0, events.get(), "idle Watch must not require a data event to recheck ACL");
    }

    @Override public void close() throws Exception {
      if (!terminated.isDone()) requests.onCompleted();
      closeChannel(channel);
    }
  }

  private static void warmReadCache(ProcessNode process, Path certificate, String token,
      Rpc.RangeRequest range) throws Exception {
    ManagedChannel channel = tlsChannel(process.port(), certificate);
    try {
      var client = authenticatedKv(channel, token).withDeadlineAfter(60, TimeUnit.SECONDS);
      long before = process.cacheHits();
      for (int attempt = 0; attempt < 8; attempt++) {
        assertEquals(1, client.range(range).getKvsCount());
        if (process.cacheHits() > before) return;
      }
      throw new AssertionError("the replica did not serve any authenticated cache hit on port "
          + process.port());
    } finally {
      closeChannel(channel);
    }
  }

  private static void verifyRotatedTokenRejected(ProcessNode process, Path certificate, String token,
      Rpc.RangeRequest range) throws Exception {
    long before = process.cacheHits();
    ManagedChannel channel = tlsChannel(process.port(), certificate);
    try {
      var client = authenticatedKv(channel, token).withDeadlineAfter(30, TimeUnit.SECONDS);
      var failure = assertThrows(StatusRuntimeException.class, () -> client.range(range));
      assertTrue(Set.of(Status.Code.UNAVAILABLE, Status.Code.PERMISSION_DENIED,
          Status.Code.UNAUTHENTICATED).contains(failure.getStatus().getCode()), failure::toString);
      assertEquals(before, process.cacheHits(), "the previous credential generation must not hit the cache");
    } finally {
      closeChannel(channel);
    }
  }

  private void rotateCacheTestCredentials(Path oldConfiguration, Path newConfiguration, Path secretDirectory,
      Path repository, long clusterId) throws Exception {
    var mapper = new ObjectMapper();
    var document = mapper.readTree(Files.readString(newConfiguration));
    var version = (ObjectNode) document.path("authentication").path("client_profiles").get(1)
        .path("credential_versions").get(0);
    version.put("generation", 2).put("credential_reference", "secret://alice-v2");
    Path nextCredential = secretDirectory.resolve("alice-v2");
    Files.copy(secretDirectory.resolve("alice-v1"), nextCredential);
    makePrivate(nextCredential);
    Files.writeString(newConfiguration, document.toString());
    var inventory = mapper.createObjectNode();
    inventory.putArray("groups").addObject()
        .put("configuration_file", newConfiguration.toAbsolutePath().toString())
        .put("table_group_id", TABLE_GROUP).put("cluster_id", Long.toUnsignedString(clusterId))
        .put("enabled", true);
    Path path = temporary.resolve("auth-inventory-v2.json");
    Files.writeString(path, inventory.toString());
    var output = new java.io.ByteArrayOutputStream();
    var error = new java.io.ByteArrayOutputStream();
    int result = AuthRegistryAdminCommand.run(new String[] {"update", "--config", oldConfiguration.toString(),
        "--m3-config", repository.resolve("config/examples/m3/activation.json").toString(),
        "--inventory", path.toString(), "--expected-generation", "1"},
        new java.io.PrintStream(output), new java.io.PrintStream(error), Map.of());
    assertEquals(0, result, () -> "credential configuration update failed: " + error);
  }

  private void verifyExternalAclRemoval(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab, int portA, int portB, Path certificate,
      String token) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      var admin = connection.getAdmin();
      Permission permission = Permission.newBuilder(plan.primary().table())
          .withActions(Action.READ, Action.WRITE, Action.EXEC).build();
      var entry = new UserPermission("alice", permission);
      try {
        admin.revoke(entry).get(60, TimeUnit.SECONDS);
        waitForPermission(admin, permission, false);
        for (int port : new int[] {portA, portB}) {
          ManagedChannel channel = tlsChannel(port, certificate);
          try {
            var failure = assertThrows(StatusRuntimeException.class,
                () -> authenticatedKv(channel, token).withDeadlineAfter(60, TimeUnit.SECONDS)
                    .range(Rpc.RangeRequest.newBuilder()
                        .setKey(ByteString.copyFromUtf8("j50-cross-process-put")).build()));
            assertEquals(Status.Code.PERMISSION_DENIED, failure.getStatus().getCode());
          } finally {
            closeChannel(channel);
          }
        }
      } finally {
        admin.grant(entry, false).get(60, TimeUnit.SECONDS);
        waitForPermission(admin, permission, true);
      }
    }
  }

  private static void waitForPermission(org.apache.hadoop.hbase.client.AsyncAdmin admin,
      Permission permission, boolean expected) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
    while (System.nanoTime() < deadline
        && !admin.hasUserPermissions("alice", List.of(permission))
            .get(30, TimeUnit.SECONDS).equals(List.of(expected))) {
      Thread.sleep(50);
    }
    assertEquals(List.of(expected), admin.hasUserPermissions("alice", List.of(permission))
        .get(30, TimeUnit.SECONDS), "HBase table permission did not converge");
  }

  private String verifyAuthenticateOnAAndKvThroughB(int portA, int portB,
      Path apiCertificate, String realm, OwnerControlReader ownerControl,
      CommitState expectedOwner) throws Exception {
    ManagedChannel channelA = tlsChannel(portA, apiCertificate);
    ManagedChannel channelB = tlsChannel(portB, apiCertificate);
    try {
      String token = AuthGrpc.newBlockingStub(channelA).withDeadlineAfter(60, TimeUnit.SECONDS)
          .authenticate(Rpc.AuthenticateRequest.newBuilder()
              .setName("alice@" + realm)
              .setPassword(fixturePassword())
              .build())
          .getToken();
      assertEquals(43, token.length(), "Authenticate must return only an opaque token");

      KVGrpc.KVBlockingStub localKv = authenticatedKv(channelA, token);
      KVGrpc.KVBlockingStub kv = authenticatedKv(channelB, token);
      ByteString putKey = ByteString.copyFromUtf8("j50-cross-process-put");
      ByteString putValue = ByteString.copyFromUtf8("authenticated-through-b");
      Rpc.RangeResponse localMissing = localKv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(putKey).build());
      assertEquals(0, localMissing.getKvsCount(),
          "the newly issued token must work on its authenticating replica");
      Rpc.RangeResponse missing = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(putKey).build());
      assertEquals(0, missing.getKvsCount());

      CommitState beforePut = ownerControl.read();
      assertSameOwner(expectedOwner, beforePut, "before B's Put");
      Rpc.PutResponse put = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .put(Rpc.PutRequest.newBuilder().setKey(putKey).setValue(putValue).build());
      assertEquals(52, put.getHeader().getMemberId(),
          "the response header must identify B, which received the Put request");
      CommitState afterPut = ownerControl.read();
      assertSameOwner(expectedOwner, afterPut, "after B's Put");
      assertTrue(afterPut.publishedSequence() > beforePut.publishedSequence(),
          "B's Put must publish while A remains the owner");
      assertEquals(beforePut.publishedRevision() + 1, afterPut.publishedRevision());
      assertEquals(afterPut.publishedRevision(), put.getHeader().getRevision());
      Rpc.RangeResponse readBack = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(putKey).build());
      assertEquals(1, readBack.getKvsCount());
      assertEquals(putValue, readBack.getKvs(0).getValue());

      ByteString txnKey = ByteString.copyFromUtf8("j50-cross-process-txn");
      ByteString txnValue = ByteString.copyFromUtf8("authenticated-txn-through-b");
      CommitState beforeTxn = ownerControl.read();
      assertSameOwner(expectedOwner, beforeTxn, "before B's transaction");
      Rpc.TxnResponse txn = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .txn(Rpc.TxnRequest.newBuilder()
              .addCompare(Rpc.Compare.newBuilder().setKey(txnKey)
                  .setTarget(Rpc.Compare.CompareTarget.VERSION)
                  .setResult(Rpc.Compare.CompareResult.EQUAL).setVersion(0).build())
              .addSuccess(Rpc.RequestOp.newBuilder().setRequestPut(Rpc.PutRequest.newBuilder()
                  .setKey(txnKey).setValue(txnValue).build()))
              .build());
      assertTrue(txn.getSucceeded());
      assertEquals(52, txn.getHeader().getMemberId(),
          "the response header must identify B, which received the transaction");
      CommitState afterTxn = ownerControl.read();
      assertSameOwner(expectedOwner, afterTxn, "after B's transaction");
      assertTrue(afterTxn.publishedSequence() > beforeTxn.publishedSequence(),
          "B's transaction must publish while A remains the owner");
      assertEquals(beforeTxn.publishedRevision() + 1, afterTxn.publishedRevision());
      assertEquals(afterTxn.publishedRevision(), txn.getHeader().getRevision());
      Rpc.RangeResponse txnReadBack = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(txnKey).build());
      assertEquals(1, txnReadBack.getKvsCount());
      assertEquals(txnValue, txnReadBack.getKvs(0).getValue());

      CommitState beforeDelete = ownerControl.read();
      assertSameOwner(expectedOwner, beforeDelete, "before B's DeleteRange");
      Rpc.DeleteRangeResponse deleted = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .deleteRange(Rpc.DeleteRangeRequest.newBuilder().setKey(txnKey).build());
      assertEquals(52, deleted.getHeader().getMemberId(),
          "the response header must identify B, which received DeleteRange");
      assertEquals(1, deleted.getDeleted(), "DeleteRange must remove the transaction's key");
      CommitState afterDelete = ownerControl.read();
      assertSameOwner(expectedOwner, afterDelete, "after B's DeleteRange");
      assertTrue(afterDelete.publishedSequence() > beforeDelete.publishedSequence(),
          "B's DeleteRange must publish while A remains the owner");
      assertEquals(beforeDelete.publishedRevision() + 1, afterDelete.publishedRevision());
      assertEquals(afterDelete.publishedRevision(), deleted.getHeader().getRevision());
      Rpc.RangeResponse deletedReadBack = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(txnKey).build());
      assertEquals(0, deletedReadBack.getKvsCount());
      return token;
    } finally {
      closeChannel(channelB);
      closeChannel(channelA);
    }
  }

  private static void assertSameOwner(CommitState expected, CommitState actual, String context) {
    assertTrue(expected.ownerInstance().isPresent(), "A must be the owner " + context);
    assertEquals(expected.ownerInstance(), actual.ownerInstance(),
        "the owner instance must remain A " + context);
    assertEquals(expected.ownerEpoch(), actual.ownerEpoch(),
        "the owner epoch must remain unchanged " + context);
    assertTrue(actual.ownerLeaseDeadlineEpochMillis() > System.currentTimeMillis(),
        "the persisted owner lease must remain active " + context);
  }

  private static OwnerControlReader openOwnerControl(Configuration configuration,
      M3TableGroupPlan plan, String adminPrincipal, Path adminKeytab) throws Exception {
    AuthenticationScope scope = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(), scope,
        configuration, HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
        2, 1, Duration.ofSeconds(30));
    try {
      var identity = provider.activateTrusted(() ->
          KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab))
          .toCompletableFuture().get(60, TimeUnit.SECONDS);
      try (var request = RequestScope.withTimeout(Duration.ofSeconds(60))) {
        var control = HBaseCommitControlStore.open(provider, identity, plan.system(), request)
            .get(60, TimeUnit.SECONDS);
        var records = HBaseSystemRecordStore.open(provider, identity, plan.system(), request)
            .get(60, TimeUnit.SECONDS);
        return new OwnerControlReader(provider, control, records, plan.system().saltProfile().bucketCount());
      }
    } catch (Exception | Error failure) {
      provider.close();
      throw failure;
    }
  }

  private static void verifyOrdinaryUserCompactRejection(int standbyPort, Path apiCertificate,
      String token, OwnerControlReader ownerControl) throws Exception {
    ManagedChannel channel = tlsChannel(standbyPort, apiCertificate);
    try {
      KVGrpc.KVBlockingStub alice = authenticatedKv(channel, token);
      CommitState before = ownerControl.read();
      int compactionRecordsBefore = ownerControl.countRecords(SystemRecordType.COMPACTION);
      assertEquals(0, before.compactRevision(), "the fresh group has no prior Compact selection");
      assertEquals(0, compactionRecordsBefore, "the fresh group has no prior Compact receipt");

      StatusRuntimeException denied = assertThrows(StatusRuntimeException.class,
          () -> alice.withDeadlineAfter(60, TimeUnit.SECONDS).compact(
              Rpc.CompactionRequest.newBuilder().setRevision(before.publishedRevision())
                  .setPhysical(true).build()));
      assertEquals(Status.Code.PERMISSION_DENIED, denied.getStatus().getCode(),
          "Alice has table data permissions but does not have management ADMIN permission");

      CommitState after = ownerControl.read();
      assertSameOwner(before, after, "after Alice's denied Compact through B");
      assertEquals(before.stateVersion(), after.stateVersion(),
          "the denied request must not write the owner control row");
      assertEquals(before.publishedSequence(), after.publishedSequence());
      assertEquals(before.publishedRevision(), after.publishedRevision());
      assertEquals(before.authorizationBarrierGeneration(), after.authorizationBarrierGeneration());
      assertEquals(before.compactRevision(), after.compactRevision());
      assertEquals(before.compactOperationId(), after.compactOperationId());
      assertEquals(before.physicalCompactionSummary(), after.physicalCompactionSummary());
      assertEquals(compactionRecordsBefore, ownerControl.countRecords(SystemRecordType.COMPACTION),
          "the owner must not create a durable COMPACTION operation for Alice");
    } finally {
      closeChannel(channel);
    }
  }

  private void verifyPersistedTokenOnRestartedReplica(int port, Path apiCertificate, String token)
      throws Exception {
    ManagedChannel channel = tlsChannel(port, apiCertificate);
    try {
      // A/B are both stopped. C must decrypt and reactivate Alice's persisted session locally.
      KVGrpc.KVBlockingStub kv = authenticatedKv(channel, token);
      Rpc.RangeResponse put = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder()
              .setKey(ByteString.copyFromUtf8("j50-cross-process-put")).build());
      assertEquals(1, put.getKvsCount());
      assertEquals(ByteString.copyFromUtf8("authenticated-through-b"), put.getKvs(0).getValue());

      Rpc.PutResponse resumedWrite = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .put(Rpc.PutRequest.newBuilder()
              .setKey(ByteString.copyFromUtf8("j50-after-full-stop"))
              .setValue(ByteString.copyFromUtf8("reactivated-on-c"))
              .build());
      assertEquals(53, resumedWrite.getHeader().getMemberId());
    } finally {
      closeChannel(channel);
    }
  }

  private static KVGrpc.KVBlockingStub authenticatedKv(ManagedChannel channel, String token) {
    var metadata = new Metadata();
    metadata.put(EtcdAuthTokenMetadata.key(), token);
    return KVGrpc.newBlockingStub(ClientInterceptors.intercept(channel,
        MetadataUtils.newAttachHeadersInterceptor(metadata)));
  }

  private static ManagedChannel tlsChannel(int port, Path apiCertificate) throws Exception {
    SslContext tls = GrpcSslContexts.configure(SslContextBuilder.forClient()
        .trustManager(apiCertificate.toFile())).build();
    return NettyChannelBuilder.forAddress("127.0.0.1", port)
        .sslContext(tls).overrideAuthority(API_ID).build();
  }

  private String fixturePassword() {
    return io.etcdhbase.hbase.probe.auth.PasswordDigestSaslServerFixture.FIXTURE_PASSWORD;
  }

  private static InitializationConfiguration initialization(Path repositoryRoot,
      String namespace, int clientPort) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    Path template = repositoryRoot.resolve("config/examples/j05/native-cell-versions.json");
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(template));
    ((ObjectNode) tree.withArray("hbase_profiles").get(0))
        .put("id", HBASE_PROFILE)
        .put("quorum", "127.0.0.1")
        .put("client_port", clientPort)
        .put("namespace", namespace)
        .put("authentication_mode", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "secret://admin.keytab");
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("id", TABLE_GROUP)
        .put("hbase_profile_id", HBASE_PROFILE)
        .put("identity_provider_id", PROVIDER_ID);
    ArrayNode categories = (ArrayNode) group.with("system_table").withArray("record_categories");
    if (java.util.stream.StreamSupport.stream(categories.spliterator(), false)
        .noneMatch(value -> value.asText().equals("RESULT"))) {
      categories.add("RESULT");
    }
    return new InitializationConfigurationLoader().load(
        new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  private static void enableCompactCapabilities(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      var admin = connection.getAdmin();
      var system = admin.getDescriptor(plan.system().table()).get(30, TimeUnit.SECONDS);
      admin.modifyTable(plan.system().withGcFencingCapability(
          plan.system().withCompactionCapability(system))).get(30, TimeUnit.SECONDS);
    }
  }

  private static void enableMemberCapabilities(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      var admin = connection.getAdmin();
      var system = admin.getDescriptor(plan.system().table()).get(30, TimeUnit.SECONDS);
      admin.modifyTable(plan.system().withMemberDirectoryCapability(
          plan.system().withDeploymentBindingCapability(system))).get(30, TimeUnit.SECONDS);
    }
  }

  private static InitializedClusters initializeTableGroup(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab, M3RuntimeConfiguration activation) throws Exception {
    AuthenticationScope scope = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    long tableGroupClusterId;
    try (var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(), scope,
        configuration, HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
        2, 1, Duration.ofSeconds(30))) {
      var identity = provider.activateTrusted(() ->
          KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab))
          .toCompletableFuture().get(60, TimeUnit.SECONDS);
      tableGroupClusterId = M3TableGroupInitializer.initializeFresh(plan,
          "sha256:" + plan.source().fingerprint(), identity, provider, activation.pinConfiguration()).clusterId();
    }
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      return new InitializedClusters(connection.getAdmin().getClusterMetrics()
          .get(60, TimeUnit.SECONDS).getClusterId(), tableGroupClusterId);
    }
  }

  private void initializeRegistry(Path runtime, Path repositoryRoot, long clusterId) throws Exception {
    var inventory = new ObjectMapper().createObjectNode();
    inventory.putArray("groups").addObject().put("configuration_file", runtime.toAbsolutePath().toString())
        .put("table_group_id", TABLE_GROUP).put("cluster_id", Long.toUnsignedString(clusterId))
        .put("enabled", true);
    Path path = temporary.resolve("auth-inventory.json");
    Files.writeString(path, inventory.toString());
    var output = new java.io.ByteArrayOutputStream();
    var error = new java.io.ByteArrayOutputStream();
    // These generated runtime files own their listener values; ambient overrides are unrelated.
    int result = AuthRegistryAdminCommand.run(new String[] {"initialize", "--config", runtime.toString(),
        "--m3-config", repositoryRoot.resolve("config/examples/m3/activation.json").toString(),
        "--inventory", path.toString()}, new java.io.PrintStream(output),
        new java.io.PrintStream(error), Map.of());
    assertEquals(0, result, "auth registry initialization failed: " + error);
  }

  private static void grantUserDataAccess(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
         var connection = ConnectionFactory.createAsyncConnection(configuration, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      var admin = connection.getAdmin();
      for (var schema : plan.source().tables()) {
        TableName table = TableName.valueOf(plan.source().namespace(), schema.tableName());
        Permission permission = Permission.newBuilder(table)
            .withActions(Action.READ, Action.WRITE, Action.EXEC).build();
        admin.grant(new UserPermission("alice", permission), false).get(60, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (System.nanoTime() < deadline
            && !admin.hasUserPermissions("alice", List.of(permission))
                .get(30, TimeUnit.SECONDS).equals(List.of(true))) {
          Thread.sleep(50);
        }
        assertEquals(List.of(true), admin.hasUserPermissions("alice", List.of(permission))
            .get(30, TimeUnit.SECONDS), "M3 table permission did not become visible: " + table);
      }
    }
  }

  private static void initializeAuthControl(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab) throws Exception {
    initializeAuthControl(configuration, plan, adminPrincipal, adminKeytab,
        AUTH_CONTROL_TABLE, TRUST_DOMAIN);
  }

  private static void initializeAuthControl(Configuration configuration, M3TableGroupPlan plan,
      String adminPrincipal, Path adminKeytab, String table, String trustDomain) throws Exception {
    var controlScope = new AuthenticationScope("auth-control", plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider("m5-control-bootstrap", controlScope,
        configuration, HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
        2, 1, Duration.ofSeconds(30))) {
      var operator = provider.activateTrusted(() ->
          KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab))
          .toCompletableFuture().get(60, TimeUnit.SECONDS);
      var saltProfile = plan.source().saltProfile();
      var salt = new HashSaltStrategy(new SaltProfile(saltProfile.strategyId(),
          saltProfile.encodingVersion(), saltProfile.bucketCount(), saltProfile.saltWidthBytes()));
      var binding = new AuthControlBinding(
          TableName.valueOf(plan.source().namespace(), table), trustDomain, salt);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(60))) {
        HBaseAuthControlInitializer.initializeFresh(provider, operator, binding, request)
            .get(60, TimeUnit.SECONDS);
      }
    }
  }

  private static void publishActiveFixture(Configuration hbase, M3TableGroupPlan plan,
      String principal, Path keytab, M3RuntimeConfiguration activation) throws Exception {
    var input = new BootstrapPlanInput(BootstrapPlanInput.CURRENT_SCHEMA_VERSION, "runtime-test", 1);
    var bootstrapPlan = BootstrapPlan.create(plan, activation.pinConfiguration(), input);
    var target = new BootstrapTargetBinding(plan.source().hbaseProfile().id(),
        plan.source().namespace(), plan.source().tableGroupId(), input.generation());
    var salt = plan.source().saltProfile();
    var binding = new AuthControlBinding(TableName.valueOf(plan.source().namespace(), AUTH_CONTROL_TABLE),
        TRUST_DOMAIN, new HashSaltStrategy(new SaltProfile(salt.strategyId(), salt.encodingVersion(),
            salt.bucketCount(), salt.saltWidthBytes())));
    String fingerprint = BootstrapAuthControlContext.authControlBindingFingerprint(binding,
        PROVIDER_ID, new AuthenticationScope("auth-control", HBASE_PROFILE));
    var registry = new BootstrapRegistryConfiguration("runtime-registry", "bootstrap_operations",
        "secret://test/runtime-registry", "env://TARGET_TABLE_DDL");
    var active = BootstrapRegistryRecord.newRegistration(registry, target, bootstrapPlan)
        .markTablesCreated().markMetadataReady(fingerprint).markActive();
    try (var operator = KerberosUserContext.fromKeytab(principal, keytab);
         var connection = ConnectionFactory.createAsyncConnection(hbase, operator.user())
             .get(60, TimeUnit.SECONDS);
         var control = openOwnerControl(hbase, plan, principal, keytab);
         var scope = RequestScope.withTimeout(Duration.ofSeconds(60))) {
      var admin = connection.getAdmin();
      for (var schema : plan.source().tables()) {
        var table = TableName.valueOf(plan.source().namespace(), schema.tableName());
        var descriptor = admin.getDescriptor(table).get(30, TimeUnit.SECONDS);
        admin.modifyTable(TableDescriptorBuilder.newBuilder(descriptor)
            .setValue("etcdhbase.bootstrap.format-version", "1")
            .setValue("etcdhbase.bootstrap.target-profile-id", target.targetProfileId())
            .setValue("etcdhbase.bootstrap.generation", Long.toString(target.generation()))
            .setValue("etcdhbase.bootstrap.plan-digest", bootstrapPlan.digest())
            .setValue("etcdhbase.bootstrap.operation-id", active.operationId()).build())
            .get(30, TimeUnit.SECONDS);
      }
      assertEquals(active, BootstrapActivationStore.publish(control.records, active, scope)
          .get(30, TimeUnit.SECONDS));
    }
  }

  private static void deletePinMarkers(Configuration hbase, M3TableGroupPlan plan,
      String principal, Path keytab) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(principal, keytab);
         var connection = ConnectionFactory.createAsyncConnection(hbase, operator.user())
             .get(60, TimeUnit.SECONDS)) {
      var table = connection.getTable(plan.system().table());
      table.delete(new Delete(plan.system().row(SystemRecordType.SNAPSHOT_PIN, PIN_CONFIGURATION)))
          .get(30, TimeUnit.SECONDS);
      table.delete(new Delete(plan.system().row(SystemRecordType.SNAPSHOT_PIN, PIN_INITIALIZATION)))
          .get(30, TimeUnit.SECONDS);
    }
  }

  private void assertRejectedBinding(Path runtime, Path activation, Path hbaseSite, Path krb5,
      int port, OwnerControlReader control, byte[] before, String field, String value,
      boolean changeTrustDomain) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode configuration = (ObjectNode) mapper.readTree(Files.readAllBytes(runtime));
    ObjectNode auth = (ObjectNode) configuration.get("authentication");
    if (changeTrustDomain) {
      auth.put(field, value);
      ((ObjectNode) auth.get("auth_control")).put("table_name", "auth_sessions_c");
    } else {
      ((ObjectNode) auth.get("auth_control")).put(field, value);
    }
    Path bad = temporary.resolve("bad-" + field + ".json");
    Files.write(bad, mapper.writeValueAsBytes(configuration));
    AssertionError failure = assertThrows(AssertionError.class, () ->
        startRuntime(bad, activation, hbaseSite, krb5, "bad-" + field + ".log", port, false));
    String expectedFailure = field.equals("provider_id")
        ? "backend identity provider factory is not available: " + value
        : "bootstrap ACTIVE auth-control binding differs or is missing";
    assertTrue(failure.getMessage().contains(expectedFailure), failure.getMessage());
    assertArrayEquals(before, control.snapshotToken());
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      assertTrue(control.records.read(SystemRecordType.SNAPSHOT_PIN, PIN_CONFIGURATION, scope)
          .get(30, TimeUnit.SECONDS).isEmpty());
      assertTrue(control.records.read(SystemRecordType.SNAPSHOT_PIN, PIN_INITIALIZATION, scope)
          .get(30, TimeUnit.SECONDS).isEmpty());
    }
  }

  private static ObjectNode authenticationConfiguration(ObjectMapper mapper,
      InitializationConfiguration initialization, String clusterId, String adminPrincipal,
      Path secretDirectory, Path hbaseSite) {
    ObjectNode auth = mapper.createObjectNode()
        .put("trust_domain", TRUST_DOMAIN)
        .put("session_ttl_millis", TimeUnit.MINUTES.toMillis(10))
        .put("session_slots", 16)
        .put("maximum_identity_containers", 8)
        .put("secret_directory", secretDirectory.toString());
    ObjectNode control = auth.putObject("auth_control")
        .put("hbase_profile_id", HBASE_PROFILE)
        .put("salt_profile_id", initialization.saltProfiles().getFirst().id())
        .put("table_name", AUTH_CONTROL_TABLE)
        .put("provider_id", PROVIDER_ID)
        .put("client_profile_id", "m5-admin-client");
    addAdminIdentity(control.putObject("identity"), adminPrincipal);

    ArrayNode clients = auth.putArray("client_profiles");
    ObjectNode adminClient = clients.addObject();
    addClientProfile(adminClient, "m5-admin-client", clusterId, hbaseSite);
    adminClient.put("backend_identity_domain", "fixture-realm");
    ObjectNode endpointClient = clients.addObject();
    addClientProfile(endpointClient, "m5-endpoint-client", clusterId, hbaseSite);
    endpointClient.put("backend_identity_domain", "fixture-realm");
    endpointClient.putArray("credential_versions").addObject()
        .put("principal", "alice@" + adminPrincipal.substring(adminPrincipal.indexOf('@') + 1))
        .put("generation", 1)
        .put("credential_reference", "secret://alice-v1");
    auth.putArray("endpoint_bindings").addObject()
        .put("table_group_id", TABLE_GROUP)
        .put("provider_id", PROVIDER_ID)
        .put("client_profile_id", "m5-endpoint-client");
    ObjectNode background = auth.putArray("background_identities").addObject()
        .put("table_group_id", TABLE_GROUP)
        .put("provider_id", PROVIDER_ID)
        .put("client_profile_id", "m5-admin-client");
    addAdminIdentity(background.putObject("identity"), adminPrincipal);
    background.putArray("allowed_table_group_ids").add(TABLE_GROUP);
    auth.putObject("credential_key_ring").put("active_key_id", "m5-test-key")
        .putArray("keys").addObject()
        .put("key_id", "m5-test-key")
        .put("secret_reference", "secret://credential.key");
    return auth;
  }

  private static void addAdminIdentity(ObjectNode identity, String adminPrincipal) {
    identity.put("source", "KERBEROS_KEYTAB")
        .put("principal", adminPrincipal)
        .put("credential_reference", "secret://admin.keytab");
  }

  private static void addClientProfile(ObjectNode profile, String id,
      String clusterId, Path hbaseSite) {
    profile.put("id", id)
        .put("hbase_profile_id", HBASE_PROFILE)
        .put("authenticator_id", "kerberos-password")
        .put("cluster_id", clusterId)
        .put("hbase_site_file", hbaseSite.toString());
  }

  private Path writeActivation(Path repositoryRoot, String instanceId, String memberId,
      int ownerPort, TestTlsCertificate certificate, Path trustedPeers,
      List<OwnerPeer> peers, boolean publicTestLease) throws Exception {
    return writeActivation(repositoryRoot, instanceId, memberId, ownerPort, certificate,
        trustedPeers, peers, publicTestLease, OWNER_LEASE_MS, HEARTBEAT_MS);
  }

  private Path writeActivation(Path repositoryRoot, String instanceId, String memberId,
      int ownerPort, TestTlsCertificate certificate, Path trustedPeers,
      List<OwnerPeer> peers, boolean publicTestLease, int ownerLeaseMs, int heartbeatMs) throws Exception {
    return writeActivation(repositoryRoot, instanceId, memberId, ownerPort, certificate,
        trustedPeers, peers, publicTestLease, ownerLeaseMs, heartbeatMs, 30_000);
  }

  private Path writeActivation(Path repositoryRoot, String instanceId, String memberId,
      int ownerPort, TestTlsCertificate certificate, Path trustedPeers,
      List<OwnerPeer> peers, boolean publicTestLease, int ownerLeaseMs, int heartbeatMs,
      int shutdownTimeoutMs) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        repositoryRoot.resolve(publicTestLease
            ? "config/examples/m4/activation.json" : "config/examples/m3/activation.json")));
    tree.put("member_id", memberId)
        .put("owner_lease_ms", ownerLeaseMs)
        .put("heartbeat_ms", heartbeatMs)
        .put("startup_timeout_ms", 90_000)
        .put("shutdown_timeout_ms", shutdownTimeoutMs)
        .put("owner_instance_id", instanceId);
    ObjectNode forwarding = tree.putObject("owner_forwarding")
        .put("bind_host", "127.0.0.1")
        .put("port", ownerPort)
        .put("certificate_file", certificate.certificate().toString())
        .put("private_key_file", certificate.privateKey().toString())
        .put("trusted_ca_file", trustedPeers.toString());
    ArrayNode peerArray = forwarding.putArray("peers");
    for (OwnerPeer peer : peers) {
      peerArray.addObject().put("instance_id", peer.instanceId())
          .put("host", peer.host()).put("port", peer.port())
          .put("peer_identity", peer.peerIdentity());
    }
    Path output = temporary.resolve("activation-" + instanceId + ".json");
    Files.write(output, mapper.writeValueAsBytes(tree));
    try (var input = Files.newInputStream(output)) {
      new io.etcdhbase.server.config.M3RuntimeConfigurationLoader(publicTestLease
          ? M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST
          : M3RuntimeConfiguration.ActivationProfile.PRODUCTION).load(input);
    }
    return output;
  }

  private Path writeIssuerPublicKey(KeyPair issuer) throws Exception {
    Path file = temporary.resolve("owner-issuer-public.pem");
    String encoded = Base64.getMimeEncoder(64, new byte[] {'\n'})
        .encodeToString(issuer.getPublic().getEncoded());
    Files.writeString(file, "-----BEGIN PUBLIC KEY-----\n" + encoded
        + "\n-----END PUBLIC KEY-----\n", StandardCharsets.US_ASCII);
    return file;
  }

  private PodIdentity writePodIdentity(KeyPair issuer, Path issuerPublicKey, String node,
      String podUid, String memberId, int ownerPort, TestTlsCertificate certificate) throws Exception {
    int member = Integer.parseUnsignedInt(memberId);
    String instanceId = "pod-instance-" + podUid;
    byte[] instanceDigest = MessageDigest.getInstance("SHA-256")
        .digest(instanceId.getBytes(StandardCharsets.UTF_8));
    String routeKey = "~" + Base64.getUrlEncoder().withoutPadding().encodeToString(instanceDigest);
    String tlsSan = "m" + memberId + "." + node + ".owner.ns.svc.cluster.local";
    long now = System.currentTimeMillis();
    java.security.cert.X509Certificate leaf;
    try (var input = Files.newInputStream(certificate.certificate())) {
      leaf = (java.security.cert.X509Certificate) java.security.cert.CertificateFactory
          .getInstance("X.509").generateCertificate(input);
    }
    byte[] certificateDigest = MessageDigest.getInstance("SHA-256").digest(leaf.getEncoded());
    var claims = new OwnerIdentityAssertion.Claims(TRUST_DOMAIN, TABLE_GROUP, member, 1,
        instanceId, routeKey, java.net.URI.create("grpc://127.0.0.1:" + ownerPort), tlsSan,
        podUid, now - 1_000, now + 120_000, ByteKey.copyOf(certificateDigest));
    Path root = temporary.resolve("owner-identity-" + node);
    Path assertions = Files.createDirectories(root.resolve("assertions"));
    Files.write(assertions.resolve(TABLE_GROUP + ".assertion"),
        OwnerIdentityAssertion.issue(claims, issuer.getPrivate()));
    return new PodIdentity(root, assertions, issuerPublicKey);
  }

  private Path writeDynamicActivation(String instanceId, String memberId, int ownerPort,
      TestTlsCertificate localCertificate, TestTlsCertificate peerCertificate, int apiPort,
      PodIdentity identity) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        WireProcesses.repositoryRoot().resolve("config/examples/m3/activation.json")));
    tree.put("member_id", memberId)
        .put("owner_lease_ms", OWNER_LEASE_MS)
        .put("heartbeat_ms", HEARTBEAT_MS)
        .put("startup_timeout_ms", 90_000)
        .put("shutdown_timeout_ms", 30_000);
    tree.remove("owner_instance_id");
    ObjectNode forwarding = tree.putObject("owner_forwarding")
        .put("bind_host", "0.0.0.0")
        .put("port", ownerPort)
        .put("certificate_file", localCertificate.certificate().toString())
        .put("private_key_file", localCertificate.privateKey().toString())
        .put("trusted_ca_file", peerCertificate.certificate().toString());
    forwarding.putArray("peers");
    forwarding.putObject("identity")
        .put("assertion_directory", identity.assertionDirectory().toString())
        .put("issuer_public_key_file", identity.issuerPublicKey().toString())
        .put("pod_uid_environment_variable", "POD_UID")
        .put("pod_address_environment_variable", "POD_IP");
    ObjectNode advertisement = tree.putArray("member_advertisements").addObject();
    advertisement.put("table_group_id", TABLE_GROUP)
        .put("binding_ttl_millis", 60_000)
        .put("identity_from_assertion", true);
    advertisement.putArray("client_urls").add("https://" + API_ID + ":" + apiPort);
    advertisement.putArray("permissions").add("read").add("write");
    Path output = temporary.resolve("dynamic-activation-" + instanceId + ".json");
    Files.write(output, mapper.writeValueAsBytes(tree));
    try (var input = Files.newInputStream(output)) {
      var configuration = new io.etcdhbase.server.config.M3RuntimeConfigurationLoader().load(input);
      assertTrue(configuration.ownerForwarding().peers().isEmpty(),
          "dynamic owner discovery must not rely on a static peer list");
    }
    return output;
  }

  private Path enableMemberAdvertisement(Path activationFile, String instanceId, int clientPort)
      throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(activationFile));
    ObjectNode advertisement = tree.putArray("member_advertisements").addObject();
    advertisement.put("table_group_id", TABLE_GROUP)
        .put("member_id", "1701")
        .put("incarnation", 1)
        .put("instance_id", instanceId)
        .put("binding_ttl_millis", 60_000);
    advertisement.putArray("client_urls").add("https://" + API_ID + ":" + clientPort);
    advertisement.putArray("permissions").add("read").add("write");
    Files.write(activationFile, mapper.writeValueAsBytes(tree));
    try (var input = Files.newInputStream(activationFile)) {
      new io.etcdhbase.server.config.M3RuntimeConfigurationLoader().load(input);
    }
    return activationFile;
  }

  private ProcessNode startRuntime(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, boolean publicTestLease) throws Exception {
    return startRuntime(runtime, activation, hbaseSite, krb5Configuration, logName,
        expectedPort, publicTestLease, null, false);
  }

  private ProcessNode startRuntime(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, boolean publicTestLease,
      Path packagedRuntime, boolean holdAtAuthenticationReady) throws Exception {
    return startRuntime(runtime, activation, hbaseSite, krb5Configuration, logName,
        expectedPort, publicTestLease, packagedRuntime, holdAtAuthenticationReady, Map.of());
  }

  private ProcessNode startRuntime(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, boolean publicTestLease,
      Map<String, String> environment) throws Exception {
    return startRuntime(runtime, activation, hbaseSite, krb5Configuration, logName,
        expectedPort, publicTestLease, null, false, environment, true);
  }

  private ProcessNode startRuntime(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, boolean publicTestLease,
      Path packagedRuntime, boolean holdAtAuthenticationReady,
      Map<String, String> extraEnvironment) throws Exception {
    return startRuntime(runtime, activation, hbaseSite, krb5Configuration, logName,
        expectedPort, publicTestLease, packagedRuntime, holdAtAuthenticationReady,
        extraEnvironment, false);
  }

  private ProcessNode startRuntime(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, boolean publicTestLease,
      Path packagedRuntime, boolean holdAtAuthenticationReady,
      Map<String, String> extraEnvironment, boolean clearRuntimeOverrideEnvironment)
      throws Exception {
    if (holdAtAuthenticationReady && packagedRuntime == null) {
      throw new IllegalArgumentException("J56.2 startup test requires the J56.1 runtime package");
    }
    Path log = temporary.resolve(logName);
    String classpath = packagedRuntime == null
        ? System.getProperty("java.class.path") : packagedRuntimeClasspath(packagedRuntime);
    var command = new java.util.ArrayList<>(List.of(
        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Djava.security.krb5.conf=" + krb5Configuration,
        "-cp", classpath,
        M5AuthenticateGatewayRuntimeProcess.class.getName(), runtime.toString(),
        activation.toString(), hbaseSite.toString(), krb5Configuration.toString()));
    if (publicTestLease) command.add("PUBLIC_TEST");
    if (holdAtAuthenticationReady) command.add("HOLD_AUTH_READY");
    ChildJvmCoverage.instrument(command);
    var builder = new ProcessBuilder(command)
        .directory(WireProcesses.repositoryRoot().toFile())
        .redirectErrorStream(true).redirectOutput(log.toFile());
    if (clearRuntimeOverrideEnvironment) {
      // Dynamic fixtures supply their own Pod identity and runtime configuration.
      builder.environment().keySet().removeIf(name -> name.startsWith("ETCD_HBASE_"));
    }
    builder.environment().remove("J56_TEST_RUNTIME_DIR");
    builder.environment().putAll(extraEnvironment);
    var process = builder.start();
    ProcessNode node = new ProcessNode(process, log, expectedPort, holdAtAuthenticationReady, false);
    try {
      if (holdAtAuthenticationReady) node.awaitAuthenticationReady();
      else node.awaitReady();
      return node;
    } catch (Exception | Error failure) {
      node.terminateAfterStartupFailure();
      throw failure;
    }
  }

  private ProcessNode startPackagedRuntimeMain(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, Path packagedRuntime)
      throws Exception {
    return startPackagedRuntimeMain(runtime, activation, hbaseSite, krb5Configuration,
        logName, expectedPort, packagedRuntime, null, null);
  }

  private ProcessNode startPackagedRuntimeMain(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, Path packagedRuntime, Path barrier)
      throws Exception {
    return startPackagedRuntimeMain(runtime, activation, hbaseSite, krb5Configuration,
        logName, expectedPort, packagedRuntime, barrier, null);
  }

  private ProcessNode startPackagedRuntimeMain(Path runtime, Path activation, Path hbaseSite,
      Path krb5Configuration, String logName, int expectedPort, Path packagedRuntime,
      Path barrier, Path shutdownBlock) throws Exception {
    Path log = temporary.resolve(logName);
    String classpath = packagedRuntimeClasspath(packagedRuntime);
    var command = new java.util.ArrayList<String>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    if (barrier != null) {
      Path byteBuddy = Path.of(net.bytebuddy.ByteBuddy.class.getProtectionDomain()
          .getCodeSource().getLocation().toURI()).toRealPath();
      classpath += System.getProperty("path.separator") + byteBuddy;
      command.add("-javaagent:" + createOutboundAgent());
      command.add("-Dj56.test.outbound.barrier=" + barrier.toAbsolutePath());
    }
    if (shutdownBlock != null) {
      command.add("-Dj56.test.shutdown.block=" + shutdownBlock.toAbsolutePath());
    }
    command.addAll(List.of("-Djava.security.krb5.conf=" + krb5Configuration,
        "-cp", classpath,
        M5RuntimeShutdownProcess.class.getName(), runtime.toString(), activation.toString(),
        hbaseSite.toString(), krb5Configuration.toString()));
    ChildJvmCoverage.instrument(command);
    var process = new ProcessBuilder(command)
        .directory(WireProcesses.repositoryRoot().toFile())
        .redirectErrorStream(true).redirectOutput(log.toFile()).start();
    ProcessNode node = new ProcessNode(process, log, expectedPort, false, true);
    try {
      node.awaitRuntimeServerReady();
      return node;
    } catch (Exception | Error failure) {
      node.terminateAfterStartupFailure();
      throw failure;
    }
  }

  private Path createOutboundAgent() throws IOException {
    Path jar = temporary.resolve("outbound-agent.jar");
    var manifest = new java.util.jar.Manifest();
    manifest.getMainAttributes().put(java.util.jar.Attributes.Name.MANIFEST_VERSION, "1.0");
    manifest.getMainAttributes().putValue("Premain-Class", M5OutboundBarrierAgent.class.getName());
    try (var output = new java.util.jar.JarOutputStream(Files.newOutputStream(jar), manifest)) {
      for (Class<?> type : List.of(M5OutboundBarrierAgent.class,
          M5OutboundBarrierAgent.FramingAdvice.class, M5OutboundBarrierAgent.AdmissionAdvice.class)) {
        String resource = type.getName().replace('.', '/') + ".class";
        output.putNextEntry(new java.util.jar.JarEntry(resource));
        try (var input = type.getClassLoader().getResourceAsStream(resource)) {
          if (input == null) throw new IOException("missing outbound agent class: " + resource);
          input.transferTo(output);
        }
        output.closeEntry();
      }
    }
    return jar;
  }

  private void verifySigtermDuringOutbound(ProcessNode process, Path replacementRuntime,
      Path replacementActivation, Path hbaseSite, Path krb5Configuration, Path certificate,
      String realm, Configuration hbase, M3TableGroupPlan plan, String adminPrincipal,
      Path adminKeytab, int replacementPort, Path barrier, Path shutdownBlock,
      boolean forceAfterBudget) throws Exception {
    ManagedChannel channel = tlsChannel(process.port(), certificate);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    ProcessNode replacement = null;
    ByteString key = ByteString.copyFromUtf8("j563-outbound-sigterm");
    ByteString value = ByteString.copyFromUtf8("committed-before-shutdown");
    long originalEpoch;
    try {
      String token = AuthGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .authenticate(Rpc.AuthenticateRequest.newBuilder().setName("alice@" + realm)
              .setPassword(fixturePassword()).build()).getToken();
      var kv = authenticatedKv(channel, token);
      try (var control = openOwnerControl(hbase, plan, adminPrincipal, adminKeytab)) {
        CommitState initial = control.read();
        long before = initial.publishedRevision();
        originalEpoch = initial.ownerEpoch();
        Files.writeString(barrier.resolve("arm"), "armed\n");
        var put = executor.submit(() -> kv.withDeadlineAfter(90, TimeUnit.SECONDS)
            .put(Rpc.PutRequest.newBuilder().setKey(key).setValue(value).build()));
        Path entered = barrier.resolve("entered");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.exists(entered) && System.nanoTime() < deadline && process.process.isAlive()) {
          Thread.sleep(50);
        }
        assertTrue(Files.exists(entered), "Put response never entered framing; log:\n" + process.readLog());
        String evidence = Files.readString(entered);
        Path emitter = Path.of(java.net.URI.create(evidence.lines().skip(1).findFirst().orElseThrow()))
            .toRealPath();
        assertTrue(emitter.startsWith(j56PackageRuntimeDirectory().resolve("lib").toRealPath())
                && emitter.toString().endsWith(".jar"),
            "Put response emitter must be loaded from the packaged runtime: " + evidence);
        assertFalse(put.isDone(), "the client response must still be blocked at the framing barrier");
        CommitState selected = control.read();
        assertEquals(before + 1, selected.publishedRevision(),
            "the Put must already be durably published before SIGTERM");
        process.process.destroy();
        Path stopped = barrier.resolve("admission-stopped");
        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!Files.exists(stopped) && System.nanoTime() < deadline && process.process.isAlive()) {
          Thread.sleep(50);
        }
        assertTrue(Files.exists(stopped), "SIGTERM did not reach listener drain; log:\n" + process.readLog());
        assertTrue(process.process.isAlive(), "shutdown must wait for the blocked response sender");
        assertFalse(process.readLog().contains(RuntimeServer.SHUTDOWN_COMPLETE_MARKER));
        var rejection = assertThrows(StatusRuntimeException.class, () ->
            kv.withDeadlineAfter(5, TimeUnit.SECONDS)
                .range(Rpc.RangeRequest.newBuilder().setKey(key).build()));
        assertTrue(rejection.getStatus().getCode() == Status.Code.UNAVAILABLE
                || rejection.getStatus().getCode() == Status.Code.CANCELLED,
            "new requests must be rejected during shutdown: " + rejection.getStatus());
        if (forceAfterBudget) {
          assertTrue(shutdownBlock != null, "forced shutdown requires the test hook barrier");
          Path hookEntered = shutdownBlock.resolve("hook-entered");
          long hookDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
          while (!Files.exists(hookEntered) && System.nanoTime() < hookDeadline
              && process.process.isAlive()) {
            Thread.sleep(50);
          }
          assertTrue(Files.exists(hookEntered),
              "the independent shutdown hook must hold the process for the forced-exit probe");

          Thread.sleep(FORCED_SHUTDOWN_TIMEOUT_MS + HEARTBEAT_MS * 2L);
          assertTrue(process.process.isAlive(), "the test hook must keep the process alive past budget");
          CommitState afterBudget = control.read();
          long frozenOwnerDeadline = afterBudget.ownerLeaseDeadlineEpochMillis();
          assertTrue(frozenOwnerDeadline > System.currentTimeMillis(),
              "deadline expiry must stop renewal while preserving the durable owner lease");
          long stableUntil = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(HEARTBEAT_MS * 2L);
          while (System.nanoTime() < stableUntil) {
            Thread.sleep(100);
            assertEquals(frozenOwnerDeadline, control.read().ownerLeaseDeadlineEpochMillis(),
                "production owner renewal must stop after the shutdown deadline");
          }

          process.forceTerminate();
          CommitState afterKill = control.read();
          assertEquals(originalEpoch, afterKill.ownerEpoch(),
              "forced process exit must preserve the old durable fencing epoch");
          assertEquals(before + 1, afterKill.publishedRevision(),
              "forced process exit must preserve the committed publication");
        } else {
          Files.writeString(barrier.resolve("release"), "release\n");
          process.close();
          try {
            assertEquals(before + 1, put.get(30, TimeUnit.SECONDS).getHeader().getRevision());
          } catch (ExecutionException failed) {
            Status.Code code = Status.fromThrowable(failed.getCause()).getCode();
            assertTrue(code == Status.Code.CANCELLED || code == Status.Code.UNAVAILABLE,
                "shutdown must not produce an unrelated Put failure: " + failed.getCause());
          }
        }
      }
      Thread.sleep(OWNER_LEASE_MS + HEARTBEAT_MS);
      replacement = startPackagedRuntimeMain(replacementRuntime, replacementActivation, hbaseSite,
          krb5Configuration, "runtime-outbound-replacement.log", replacementPort,
          j56PackageRuntimeDirectory());
      try (var control = openOwnerControl(hbase, plan, adminPrincipal, adminKeytab)) {
        assertTrue(control.read().ownerEpoch() > originalEpoch,
            "the replacement process must acquire a higher owner epoch");
      }
      ManagedChannel second = tlsChannel(replacement.port(), certificate);
      try {
        var result = authenticatedKv(second, token).withDeadlineAfter(60, TimeUnit.SECONDS)
            .range(Rpc.RangeRequest.newBuilder().setKey(key).build());
        assertEquals(1, result.getKvsCount());
        assertEquals(value, result.getKvs(0).getValue());
      } finally {
        closeChannel(second);
      }
    } finally {
      Files.writeString(barrier.resolve("release"), "release\n");
      if (shutdownBlock != null) {
        Files.writeString(shutdownBlock.resolve("release-shutdown"), "release\n");
        if (process.process.isAlive()) process.forceTerminate();
      }
      executor.shutdownNow();
      closeChannel(channel);
      closeProcess(replacement);
    }
  }

  private Path j56PackageRuntimeDirectory() {
    return M5RuntimePackageTestSupport.runtimeDirectory();
  }

  private String packagedRuntimeClasspath(Path packagedRuntime) throws Exception {
    Path fixtures = Path.of(io.etcdhbase.hbase.probe.auth.PasswordDigestSaslClientFixture.class
        .getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath();
    if (!(fixtures.endsWith(Path.of("target", "test-classes"))
        || fixtures.getFileName().toString().endsWith("-tests.jar"))) {
      throw new IllegalStateException("secure HBase fixture classpath is incomplete");
    }
    return M5RuntimePackageTestSupport.classpath(packagedRuntime)
        + System.getProperty("path.separator") + fixtures;
  }

  private void verifyStartupReadiness(ProcessNode process, Path apiCertificate, String realm)
      throws Exception {
    ManagedChannel channel = tlsChannel(process.port(), apiCertificate);
    try {
      String token = AuthGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .authenticate(Rpc.AuthenticateRequest.newBuilder()
              .setName("alice@" + realm)
              .setPassword(fixturePassword())
              .build())
          .getToken();
      assertEquals(43, token.length(), "Authenticate must return only an opaque token");

      KVGrpc.KVBlockingStub kv = authenticatedKv(channel, token);
      StatusRuntimeException recovering = assertThrows(StatusRuntimeException.class,
          () -> kv.withDeadlineAfter(60, TimeUnit.SECONDS)
              .range(Rpc.RangeRequest.newBuilder()
                  .setKey(ByteString.copyFromUtf8("j56-startup-readiness"))
                  .build()));
      assertEquals(Status.Code.UNAVAILABLE, recovering.getStatus().getCode());
      assertTrue(recovering.getStatus().getDescription().contains("RECOVERING"),
          "data RPC should expose the table-group recovery reason");

      process.releaseStartup();
      process.awaitReady();
      ByteString key = ByteString.copyFromUtf8("j56-startup-readiness");
      ByteString value = ByteString.copyFromUtf8("ready");
      kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .put(Rpc.PutRequest.newBuilder().setKey(key).setValue(value).build());
      var readBack = kv.withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(key).build());
      assertEquals(1, readBack.getKvsCount());
      assertEquals(value, readBack.getKvs(0).getValue());
    } finally {
      closeChannel(channel);
    }
  }

  private static String required(Configuration configuration, String property) {
    String value = configuration.get(property);
    if (value == null || value.isBlank()) throw new IllegalStateException("secure HBase fixture property is missing");
    return value;
  }

  private Path writeHBaseSite(Configuration configuration) throws IOException {
    Path destination = temporary.resolve("hbase-site.xml");
    try (var output = Files.newOutputStream(destination)) {
      configuration.writeXml(output);
    }
    return destination;
  }

  private SecretFiles writeSecrets(Path adminKeytab, String realm) throws Exception {
    Path directory = Files.createDirectory(temporary.resolve("secrets"));
    Path keytab = directory.resolve("admin.keytab");
    Files.copy(adminKeytab, keytab);
    makePrivate(keytab);
    Path aliceCredential = directory.resolve("alice-v1");
    Files.writeString(aliceCredential, "alice@" + realm + "\n" + fixturePassword(),
        StandardCharsets.UTF_8);
    makePrivate(aliceCredential);
    Path credentialKey = directory.resolve("credential.key");
    byte[] key = new byte[32];
    try {
      new SecureRandom().nextBytes(key);
      Files.write(credentialKey, key);
      makePrivate(credentialKey);
    } finally {
      Arrays.fill(key, (byte) 0);
    }
    return new SecretFiles(directory);
  }

  private Path writeTrustedPeerCertificates(TestTlsCertificate... certificates) throws IOException {
    Path trustedPeers = temporary.resolve("trusted-owner-peers.pem");
    String material = String.join(System.lineSeparator(), Arrays.stream(certificates)
        .map(certificate -> {
          try {
            return Files.readString(certificate.certificate());
          } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
          }
        }).toList());
    Files.writeString(trustedPeers, material + System.lineSeparator(), StandardCharsets.US_ASCII);
    return trustedPeers;
  }

  private Path writeRuntimeConfiguration(InitializationConfiguration initialization,
      String clusterId, String adminPrincipal, Path secretDirectory, Path hbaseSite,
      TestTlsCertificate certificate, int port) throws Exception {
    Path repositoryRoot = WireProcesses.repositoryRoot();
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        repositoryRoot.resolve("config/examples/m3/server.json")));
    ObjectMapper snakeMapper = new ObjectMapper()
        .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    ObjectNode init = (ObjectNode) snakeMapper.valueToTree(initialization);
    tree.set("hbase_profiles", init.withArray("hbase_profiles").deepCopy());
    tree.set("salt_profiles", init.withArray("salt_profiles").deepCopy());
    tree.set("table_groups", init.withArray("table_groups").deepCopy());
    ObjectNode listener = (ObjectNode) tree.withArray("listeners").get(0);
    listener.put("id", "m5-auth-listener")
        .put("bind_host", "127.0.0.1")
        .put("port", port)
        .put("table_group_id", TABLE_GROUP);
    listener.putObject("tls")
        .put("certificate_file", certificate.certificate().toString())
        .put("private_key_file", certificate.privateKey().toString());
    tree.set("authentication", authenticationConfiguration(mapper,
        initialization, clusterId, adminPrincipal, secretDirectory, hbaseSite));
    Path output = temporary.resolve("runtime-" + port + ".json");
    Files.write(output, mapper.writeValueAsBytes(tree));
    try (var input = Files.newInputStream(output)) {
      // Validate the generated fixture independently of the test runner's ambient overrides.
      new RuntimeConfigurationLoader().load(input, Map.of());
    }
    return output;
  }

  private static M3RuntimeConfiguration activation(String memberId) {
    return activation(memberId, OWNER_LEASE_MS, HEARTBEAT_MS);
  }

  private static M3RuntimeConfiguration activation(String memberId, int ownerLeaseMs, int heartbeatMs) {
    return new M3RuntimeConfiguration(memberId, ownerLeaseMs, heartbeatMs,
        90_000, 30_000, 512L << 20, 1_572_864, 2, 16, 60_000);
  }

  private static int freePort() throws IOException {
    try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
      return socket.getLocalPort();
    }
  }

  private static void closeChannel(ManagedChannel channel) throws InterruptedException {
    channel.shutdown();
    if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS), "test TLS channel did not terminate");
    }
  }

  static void closeProcesses(Throwable primaryFailure, AutoCloseable... processes) throws Exception {
    Throwable failure = primaryFailure;
    boolean interrupted = false;
    for (AutoCloseable process : processes) {
      if (process == null) continue;
      try {
        process.close();
      } catch (Exception | Error cleanup) {
        if (cleanup instanceof InterruptedException) interrupted = true;
        if (failure == null) failure = cleanup;
        else if (failure != cleanup) failure.addSuppressed(cleanup);
      }
    }
    if (interrupted) Thread.currentThread().interrupt();
    if (primaryFailure == null) {
      if (failure instanceof Exception exception) throw exception;
      if (failure instanceof Error fatal) throw fatal;
    }
  }

  private static void closeProcess(ProcessNode process) throws Exception {
    if (process != null) process.close();
  }

  private final class RuntimeProcesses implements AutoCloseable {
    private final List<ProcessNode> processes = new java.util.ArrayList<>();

    private ProcessNode start(Path runtime, Path activation, Path hbaseSite,
        Path krb5Configuration, String logName, int expectedPort, boolean publicTestLease,
        Map<String, String> environment) throws Exception {
      ProcessNode process = startRuntime(runtime, activation, hbaseSite, krb5Configuration,
          logName, expectedPort, publicTestLease, environment);
      processes.add(process);
      return process;
    }

    @Override
    public void close() throws Exception {
      var reversed = new java.util.ArrayList<AutoCloseable>(processes);
      java.util.Collections.reverse(reversed);
      closeProcesses(null, reversed.toArray(AutoCloseable[]::new));
    }
  }

  private static void makePrivate(Path file) throws IOException {
    try {
      Files.setPosixFilePermissions(file, PRIVATE_FILE);
    } catch (UnsupportedOperationException ignored) {
      // The temporary directory is private on platforms without POSIX file permissions.
    }
  }

  private record SecretFiles(Path directory) {}
  private record PodIdentity(Path directory, Path assertionDirectory, Path issuerPublicKey) {}

  private record InitializedClusters(String hbaseClusterId, long tableGroupClusterId) {}

  private record SecureOwnerEnvironment(Configuration hbase, String realm, String adminPrincipal,
      Path adminKeytab, Path krb5Configuration, Path hbaseSite, SecretFiles secrets,
      InitializationConfiguration initialization, M3TableGroupPlan plan,
      InitializedClusters clusters) {}

  private record OwnerProcessConfiguration(String nodeName, long memberId, String podUid,
      int apiPort, Path runtime, Path activation) {}

  private record DynamicOwnerFixture(SecureOwnerEnvironment environment,
      OwnerProcessConfiguration oldReplica, OwnerProcessConfiguration newOwner) {}

  private record OwnerPromotion(CommitState expandedOwner) {}

  private static final class OwnerControlReader implements AutoCloseable {
    private final HBaseBackendIdentityProvider provider;
    private final HBaseCommitControlStore control;
    private final HBaseSystemRecordStore records;
    private final int buckets;

    private OwnerControlReader(HBaseBackendIdentityProvider provider,
        HBaseCommitControlStore control, HBaseSystemRecordStore records, int buckets) {
      this.provider = provider;
      this.control = control;
      this.records = records;
      this.buckets = buckets;
    }

    CommitState read() throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        return control.read(scope).get(30, TimeUnit.SECONDS)
            .orElseThrow(() -> new IllegalStateException("M3 owner control row is missing")).state();
      }
    }

    byte[] snapshotToken() throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        return control.read(scope).get(30, TimeUnit.SECONDS).orElseThrow().comparisonToken();
      }
    }

    int countRecords(SystemRecordType type) throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(60))) {
        int count = 0;
        for (int bucket = 0; bucket < buckets; bucket++) {
          Optional<ByteKey> after = Optional.empty();
          while (true) {
            var page = records.scanBucket(type, bucket, after, 128, 1L << 20, scope)
                .get(30, TimeUnit.SECONDS);
            count = Math.addExact(count, page.entries().size());
            if (page.exhausted()) break;
            after = page.lastIdentity();
          }
        }
        return count;
      }
    }

    List<Long> memberIds(String tableGroup) throws Exception {
      var directory = new MemberDirectoryLifecycle(
          new HBaseMemberDirectoryStore(records), new HBaseDeploymentBindingStore(records),
          Clock.systemUTC());
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        return directory.read(tableGroup, scope).get(30, TimeUnit.SECONDS).members().stream()
            .map(MemberDirectoryLifecycle.Member::memberId).toList();
      }
    }

    @Override
    public void close() {
      provider.close();
    }
  }

  private static final class ProcessNode implements AutoCloseable {
    private final Process process;
    private final Path log;
    private final int expectedPort;
    private final boolean holdsAuthenticationReady;
    private final boolean usesProductionShutdownHook;
    private boolean closed;
    private boolean startupReleased;
    private boolean suspended;
    private int cacheQuery;

    private ProcessNode(Process process, Path log, int expectedPort,
        boolean holdsAuthenticationReady, boolean usesProductionShutdownHook) {
      this.process = process;
      this.log = log;
      this.expectedPort = expectedPort;
      this.holdsAuthenticationReady = holdsAuthenticationReady;
      this.usesProductionShutdownHook = usesProductionShutdownHook;
    }

    long pid() { return process.pid(); }
    int port() { return expectedPort; }
    boolean isAlive() { return process.isAlive(); }

    private void pause() throws Exception {
      if (!process.isAlive()) throw new IllegalStateException("cannot pause an exited runtime process");
      signal("-STOP");
      suspended = true;
    }

    private void resume() throws Exception {
      if (!suspended || !process.isAlive()) return;
      signal("-CONT");
      suspended = false;
    }

    private void signal(String signal) throws Exception {
      Process command = new ProcessBuilder("/bin/kill", signal, Long.toString(process.pid()))
          .redirectErrorStream(true).start();
      if (!command.waitFor(5, TimeUnit.SECONDS)) {
        command.destroyForcibly();
        throw new AssertionError("could not signal the test runtime process");
      }
      if (command.exitValue() != 0) {
        throw new AssertionError("could not signal the test runtime process: "
            + new String(command.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
      }
    }

    private long cacheHits() throws Exception {
      int query = ++cacheQuery;
      String prefix = "M5_CACHE_HITS\t" + query + "\t";
      process.getOutputStream().write(("CACHE_HITS " + query + "\n").getBytes(StandardCharsets.UTF_8));
      process.getOutputStream().flush();
      awaitMarker(prefix, "M5 runtime did not report a cache counter");
      return readLog().lines().filter(line -> line.startsWith(prefix))
          .findFirst().map(line -> Long.parseLong(line.substring(prefix.length()))).orElseThrow();
    }

    private void awaitReady() throws Exception {
      awaitMarker("M5_GATEWAY_READY\t" + expectedPort,
          "M5 runtime did not become ready");
    }

    private void awaitAuthenticationReady() throws Exception {
      if (!holdsAuthenticationReady) {
        throw new IllegalStateException("runtime process is not paused at authentication readiness");
      }
      awaitMarker("M5_GATEWAY_AUTH_READY\t" + expectedPort + "\tRECOVERING\tRECOVERING",
          "M5 runtime did not reach authentication readiness during recovery");
    }

    private void awaitRuntimeServerReady() throws Exception {
      if (!usesProductionShutdownHook) {
        throw new IllegalStateException("runtime process does not use the production shutdown hook");
      }
      awaitMarker("listeners=1 data_readiness=READY",
          "packaged RuntimeServer main did not become ready");
    }

    private void awaitMarker(String marker, String timeoutMessage) throws Exception {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
      while (System.nanoTime() < deadline) {
        if (Files.isRegularFile(log) && Files.readString(log).contains(marker)) return;
        if (!process.isAlive()) {
          throw new AssertionError("M5 runtime exited before readiness; log:\n" + readLog());
        }
        Thread.sleep(100);
      }
      throw new AssertionError(timeoutMessage + "; log:\n" + readLog());
    }

    private void releaseStartup() throws IOException {
      if (!holdsAuthenticationReady) {
        throw new IllegalStateException("runtime process is not paused at authentication readiness");
      }
      if (startupReleased) return;
      if (!process.isAlive()) {
        throw new IllegalStateException("runtime process exited before startup was released; log:\n"
            + readLog());
      }
      process.getOutputStream().write("RELEASE\n".getBytes(StandardCharsets.UTF_8));
      process.getOutputStream().flush();
      startupReleased = true;
    }

    private void terminateAfterStartupFailure() throws InterruptedException {
      process.descendants().forEach(ProcessHandle::destroyForcibly);
      process.destroyForcibly();
      process.waitFor(10, TimeUnit.SECONDS);
    }

    private void forceTerminate() throws InterruptedException {
      if (closed) return;
      closed = true;
      process.descendants().forEach(ProcessHandle::destroyForcibly);
      process.destroyForcibly();
      if (!process.waitFor(10, TimeUnit.SECONDS)) {
        throw new AssertionError("runtime process remained alive after forced termination; log:\n"
            + readLog());
      }
    }

    @Override
    public void close() throws Exception {
      if (closed) return;
      if (suspended) {
        try {
          resume();
        } catch (Exception | Error resumeFailure) {
          try {
            forceTerminate();
          } catch (InterruptedException terminationFailure) {
            resumeFailure.addSuppressed(terminationFailure);
          }
          throw resumeFailure;
        }
      }
      closed = true;
      if (!process.isAlive()) {
        if (usesProductionShutdownHook) {
          assertTrue(readLog().contains(RuntimeServer.SHUTDOWN_COMPLETE_MARKER),
              "packaged RuntimeServer did not complete its shutdown hook; log:\n" + readLog());
          return;
        }
        assertEquals(0, process.exitValue(), "M5 runtime exited unexpectedly; log:\n" + readLog());
        return;
      }
      if (usesProductionShutdownHook) {
        process.destroy();
        if (!process.waitFor(120, TimeUnit.SECONDS)) {
          process.descendants().forEach(ProcessHandle::destroyForcibly);
          process.destroyForcibly();
          process.waitFor(10, TimeUnit.SECONDS);
          throw new AssertionError("packaged RuntimeServer did not exit after SIGTERM; log:\n" + readLog());
        }
        String output = readLog();
        assertTrue(output.contains(RuntimeServer.SHUTDOWN_COMPLETE_MARKER),
            "shutdown hook did not report successful RuntimeServer.close; log:\n" + output);
        return;
      }
      if (holdsAuthenticationReady && !startupReleased) {
        try {
          releaseStartup();
          awaitReady();
        } catch (Exception | Error startupFailure) {
          terminateAfterStartupFailure();
          throw startupFailure;
        }
      }
      process.getOutputStream().write("STOP\n".getBytes(StandardCharsets.UTF_8));
      process.getOutputStream().flush();
      if (!process.waitFor(120, TimeUnit.SECONDS)) {
        process.descendants().forEach(ProcessHandle::destroyForcibly);
        process.destroyForcibly();
        process.waitFor(10, TimeUnit.SECONDS);
        throw new AssertionError("M5 runtime did not stop after the graceful-stop command; log:\n" + readLog());
      }
      String output = readLog();
      assertTrue(output.contains("M5_GATEWAY_STOPPED"),
          "M5 runtime did not report completed cleanup; log:\n" + output);
      assertEquals(0, process.exitValue(), "M5 runtime failed during cleanup; log:\n" + output);
    }

    private String readLog() {
      try {
        return Files.readString(log);
      } catch (IOException unavailable) {
        return "runtime log is unavailable";
      }
    }
  }
}
