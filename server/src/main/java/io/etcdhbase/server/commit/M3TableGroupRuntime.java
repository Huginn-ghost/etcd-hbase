package io.etcdhbase.server.commit;

import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.AuthorizationBarrierUpgrade;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitPlanVerifier;
import io.etcdhbase.core.commit.CommitPublisher;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.AuxiliaryFormatUpgrade;
import io.etcdhbase.core.commit.AuxiliaryLeasePlanVerifier;
import io.etcdhbase.core.commit.EventIndexFormatUpgrade;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.EventHistoryRegistryUpgrade;
import io.etcdhbase.core.commit.GcCoordinator;
import io.etcdhbase.core.commit.LeaseBindingFormatUpgrade;
import io.etcdhbase.core.commit.LeaseExpiryFormatUpgrade;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.LeaseBindingReader;
import io.etcdhbase.core.commit.LeaseBindingReadView;
import io.etcdhbase.core.commit.LeaseEnumerationReader;
import io.etcdhbase.core.commit.LeaseReadView;
import io.etcdhbase.core.commit.ManifestCatalog;
import io.etcdhbase.core.commit.ManifestPreparation;
import io.etcdhbase.core.commit.MutationOperationEnvelope;
import io.etcdhbase.core.commit.OnlineGcCheckpointStore;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.commit.RecoveryManager;
import io.etcdhbase.core.commit.ResultPreparation;
import io.etcdhbase.core.commit.SharedEventTailer;
import io.etcdhbase.core.commit.SelectedSequenceReader;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.UnchangedRangeProof;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.lease.LeaseIdAllocator;
import io.etcdhbase.core.lease.LeaseCostAdmission;
import io.etcdhbase.core.lease.LeaseTimeRules;
import io.etcdhbase.core.lease.LeaseTimeSource;
import io.etcdhbase.core.kv.RangeReadCache;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.membership.MaintenanceAlarmService;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.scan.ScanScheduler;
import io.etcdhbase.grpc.service.KvService;
import io.etcdhbase.grpc.service.ClusterService;
import io.etcdhbase.grpc.service.LeaseService;
import io.etcdhbase.grpc.service.MaintenanceService;
import io.etcdhbase.grpc.service.WatchService;
import io.etcdhbase.grpc.service.AuthService;
import io.etcdhbase.grpc.protocol.ResponseHeaderFactory;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.error.HBaseFailures;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseDeploymentBindingStore;
import io.etcdhbase.hbase.storage.HBaseMemberDirectoryStore;
import io.etcdhbase.hbase.storage.HBaseMaintenanceAlarmStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordClosure;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.server.config.M3MemoryReservations;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.server.auth.AuthenticateRpcHandler;
import io.etcdhbase.server.auth.AuthStatusRpcHandler;
import io.etcdhbase.server.auth.J50DeploymentBindingAuthorizer;
import io.etcdhbase.server.membership.DeploymentBindingLifecycle;
import io.etcdhbase.server.FailureCauseChain;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.server.membership.MemberDirectoryService;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.time.Duration;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongFunction;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Owns the local KV runtime for one validated table group; the caller owns its HBase factory. */
public final class M3TableGroupRuntime implements AutoCloseable {
  /** One bounded GC page; the worker loops shards rather than enlarging a single page. */
  private static final int SYSTEM_GC_PAGE_RECORDS = 64;
  private static final long GC_TIMEOUT_MILLIS = 30_000;
  private static final BudgetManager.Reservation REQUEST_MEMORY =
      M3MemoryReservations.REQUEST;
  // Lease requests retain proof-read headroom separately from ordinary KV requests.
  private static final BudgetManager.Reservation LEASE_REQUEST_MEMORY =
      LeaseBudgetProfile.LEASE_REQUEST_MEMORY;
  private static final BudgetManager.Reservation RECOVERY_MEMORY =
      LeaseBudgetProfile.RECOVERY_MEMORY;
  private static final Executor CLEANUP = task -> Thread.ofVirtual().name("m3-runtime-cleanup").start(task);
  private static final BiFunction<Long, Integer, LeaseTimeSource> SYSTEM_LEASE_TIME_SOURCE =
      (uncertaintyMillis, maximumDriftPpm) -> new BoundedSystemLeaseTimeSource(
          Clock.systemUTC(), uncertaintyMillis, maximumDriftPpm);

  private final Pending resources;
  private final KvService kvService;
  private final LeaseService leaseService;
  private final WatchService watchService;
  private final AuthService authService;
  private final ClusterService clusterService;
  private final MaintenanceService maintenanceService;
  private final Optional<LeaseTimeSource> leaseTime;
  private final long clusterId;
  private final long memberId;
  private final RequestMetrics metrics;
  private final MemberDirectoryService memberAdvertisement;
  private final AuthorizedBackendIdentity memberAdvertisementIdentity;

  private M3TableGroupRuntime(Pending resources, KvService kvService, LeaseService leaseService,
      WatchService watchService, AuthService authService, ClusterService clusterService,
      MaintenanceService maintenanceService,
      Optional<LeaseTimeSource> leaseTime, long clusterId, long memberId, RequestMetrics metrics,
      MemberDirectoryService memberAdvertisement,
      AuthorizedBackendIdentity memberAdvertisementIdentity) {
    this.resources = resources;
    this.kvService = kvService;
    this.leaseService = leaseService;
    this.watchService = watchService;
    this.authService = Objects.requireNonNull(authService, "authService");
    this.clusterService = Objects.requireNonNull(clusterService, "clusterService");
    this.maintenanceService = Objects.requireNonNull(maintenanceService, "maintenanceService");
    this.leaseTime = Objects.requireNonNull(leaseTime, "leaseTime");
    this.clusterId = clusterId;
    this.memberId = memberId;
    this.metrics = metrics;
    this.memberAdvertisement = memberAdvertisement;
    this.memberAdvertisementIdentity = memberAdvertisementIdentity;
  }

  /**
   * Opens an already initialized group and completes recovery before returning. The caller owns
   * the startup scope and factory and must not close the latter until startup and runtime physical
   * producers have drained, including when startup fails.
   */
  public static M3TableGroupRuntime open(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
      RuntimeConfiguration.ResourceBudgets limits, HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity, BudgetManager budgets, ScanScheduler scans,
      RequestScope startup) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        Optional.empty(), SYSTEM_LEASE_TIME_SOURCE, null, null, null);
  }

  /**
   * Publishes assembled RPC handlers before initial recovery finishes. The caller keeps data RPCs
   * behind its table-group readiness gate until this runtime reports ready.
   */
  public static M3TableGroupRuntime openDuringRuntimeStartup(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      BackendIdentityProvider memberAuthorizer,
      Optional<LongFunction<DeploymentMemberConfiguration>> memberConfiguration,
      BudgetManager budgets, ScanScheduler scans, RequestScope startup,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding, ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory, RequestMetrics metrics,
      Consumer<M3TableGroupRuntime> servicesReady,
      Optional<String> authControlBindingFingerprint) throws Exception {
    return openDuringRuntimeStartup(plan, activation, limits, connections, identity, memberAuthorizer,
        memberConfiguration, budgets, scans, startup, leaseTimeSourceFactory, ownerForwarding,
        leaseTimers, authSessionFactory, metrics, servicesReady, authControlBindingFingerprint, false);
  }

  /** Internal assembly for cache evidence. Public configuration retains its activation guard. */
  public static M3TableGroupRuntime openDuringRuntimeStartup(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      BackendIdentityProvider memberAuthorizer,
      Optional<LongFunction<DeploymentMemberConfiguration>> memberConfiguration,
      BudgetManager budgets, ScanScheduler scans, RequestScope startup,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding, ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory, RequestMetrics metrics,
      Consumer<M3TableGroupRuntime> servicesReady,
      Optional<String> authControlBindingFingerprint, boolean cacheEvidence) throws Exception {
    if (cacheEvidence && (activation.activationProfile() != M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST
        || authSessionFactory == null)) {
      throw new IllegalArgumentException("cache evidence requires the authenticated public test profile");
    }
    Optional<CacheLimits> cache = cacheEvidence ? Optional.of(publicCacheEvidenceLimits()) : Optional.empty();
    BiFunction<Long, Integer, LeaseTimeSource> timeSourceFactory = leaseTimeSourceFactory
        .<BiFunction<Long, Integer, LeaseTimeSource>>map(factory ->
            (uncertaintyMillis, ignoredDriftPpm) -> factory.apply(uncertaintyMillis))
        .orElse(SYSTEM_LEASE_TIME_SOURCE);
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        cache, timeSourceFactory, ownerForwarding, leaseTimers, authSessionFactory,
        metrics, servicesReady, authControlBindingFingerprint, memberAuthorizer,
        memberConfiguration);
  }

  private static CacheLimits publicCacheEvidenceLimits() {
    return new CacheLimits(1L << 20, 8, 8, 8, 8L << 20,
        new BudgetManager.Reservation(8192, 8192, 256L << 20, 8192, 8192),
        new BudgetManager.ReadLimits(1000, 4L << 30, 1000, 1000, 1000),
        8, 512L << 20, 8, Duration.ofSeconds(30).toNanos());
  }

  /** Preserves callers without configured deployment-member advertising. */
  public static M3TableGroupRuntime openDuringRuntimeStartup(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      BudgetManager budgets, ScanScheduler scans, RequestScope startup,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding, ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory, RequestMetrics metrics,
      Consumer<M3TableGroupRuntime> servicesReady,
      Optional<String> authControlBindingFingerprint) throws Exception {
    return openDuringRuntimeStartup(plan, activation, limits, connections, identity, null,
        Optional.empty(), budgets, scans, startup, leaseTimeSourceFactory, ownerForwarding,
        leaseTimers, authSessionFactory, metrics, servicesReady, authControlBindingFingerprint);
  }

  /** Opens the data path with durable session resolution for requests and owner forwarding. */
  public static M3TableGroupRuntime openAuthenticated(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      BudgetManager budgets, ScanScheduler scans, RequestScope startup,
      OwnerForwardingRuntime ownerForwarding, ScheduledExecutorService leaseTimers,
      LongFunction<AuthSessionService> authSessionFactory) throws Exception {
    Objects.requireNonNull(authSessionFactory, "authSessionFactory");
    return openAuthenticated(plan, activation, limits, connections, identity, budgets, scans,
        startup, ownerForwarding, leaseTimers,
        (clusterId, ignoredControl) -> authSessionFactory.apply(clusterId));
  }

  /** Opens authentication with the group control store used to install rotation barriers. */
  public static M3TableGroupRuntime openAuthenticated(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      BudgetManager budgets, ScanScheduler scans, RequestScope startup,
      OwnerForwardingRuntime ownerForwarding, ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory) throws Exception {
    return openAuthenticated(plan, activation, limits, connections, identity, budgets, scans,
        startup, ownerForwarding, leaseTimers, authSessionFactory, Optional.empty());
  }

  /** Uses the fingerprint of the auth-control store opened by trusted runtime assembly. */
  public static M3TableGroupRuntime openAuthenticated(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      BudgetManager budgets, ScanScheduler scans, RequestScope startup,
      OwnerForwardingRuntime ownerForwarding, ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory, Optional<String> authControlBindingFingerprint)
      throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        Optional.empty(), SYSTEM_LEASE_TIME_SOURCE, ownerForwarding, leaseTimers,
        Objects.requireNonNull(authSessionFactory, "authSessionFactory"), new RequestMetrics(),
        ignored -> {}, authControlBindingFingerprint);
  }

  /** Uses an explicit time source for runtime readiness and lease-boundary tests. */
  public static M3TableGroupRuntime openWithLeaseTimeSource(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, BudgetManager budgets,
      ScanScheduler scans, RequestScope startup,
      LongFunction<LeaseTimeSource> leaseTimeSourceFactory) throws Exception {
    return openWithLeaseTimeSource(plan, activation, limits, connections, identity, budgets, scans,
        startup, leaseTimeSourceFactory, null, null);
  }

  /** Uses an explicit Lease clock while retaining the process-shared owner and timer services. */
  public static M3TableGroupRuntime openWithLeaseTimeSource(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, BudgetManager budgets,
      ScanScheduler scans, RequestScope startup,
      LongFunction<LeaseTimeSource> leaseTimeSourceFactory, OwnerForwardingRuntime ownerForwarding,
      ScheduledExecutorService leaseTimers) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        Optional.empty(), (uncertaintyMillis, ignoredDriftPpm) ->
            leaseTimeSourceFactory.apply(uncertaintyMillis), ownerForwarding, leaseTimers, null);
  }

  /** Internal assembly path; public configuration still rejects cache activation. */
  static M3TableGroupRuntime open(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
      RuntimeConfiguration.ResourceBudgets limits, HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity, BudgetManager budgets, ScanScheduler scans,
      RequestScope startup, Optional<CacheLimits> cacheLimits) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        cacheLimits, SYSTEM_LEASE_TIME_SOURCE, null, null, null);
  }

  public static M3TableGroupRuntime open(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
      RuntimeConfiguration.ResourceBudgets limits, HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity, BudgetManager budgets, ScanScheduler scans,
      RequestScope startup, OwnerForwardingRuntime ownerForwarding) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        Optional.empty(), SYSTEM_LEASE_TIME_SOURCE, ownerForwarding, null, null);
  }

  /** Opens one table-group runtime with process-shared owner routing and Lease stream timers. */
  public static M3TableGroupRuntime open(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
      RuntimeConfiguration.ResourceBudgets limits, HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity, BudgetManager budgets, ScanScheduler scans,
      RequestScope startup, OwnerForwardingRuntime ownerForwarding,
      ScheduledExecutorService leaseTimers) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        Optional.empty(), SYSTEM_LEASE_TIME_SOURCE, ownerForwarding, leaseTimers, null);
  }

  private static M3TableGroupRuntime openInternal(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, BudgetManager budgets,
      ScanScheduler scans, RequestScope startup, Optional<CacheLimits> cacheLimits,
      BiFunction<Long, Integer, LeaseTimeSource> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding,
      ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        cacheLimits, leaseTimeSourceFactory, ownerForwarding, leaseTimers, authSessionFactory,
        new RequestMetrics(), ignored -> {}, Optional.empty(), null, Optional.empty());
  }

  private static M3TableGroupRuntime openInternal(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, BudgetManager budgets,
      ScanScheduler scans, RequestScope startup, Optional<CacheLimits> cacheLimits,
      BiFunction<Long, Integer, LeaseTimeSource> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding,
      ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory, RequestMetrics metrics,
      Consumer<M3TableGroupRuntime> servicesReady,
      Optional<String> authControlBindingFingerprint) throws Exception {
    return openInternal(plan, activation, limits, connections, identity, budgets, scans, startup,
        cacheLimits, leaseTimeSourceFactory, ownerForwarding, leaseTimers, authSessionFactory,
        metrics, servicesReady, authControlBindingFingerprint, null, Optional.empty());
  }

  private static M3TableGroupRuntime openInternal(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, BudgetManager budgets,
      ScanScheduler scans, RequestScope startup, Optional<CacheLimits> cacheLimits,
      BiFunction<Long, Integer, LeaseTimeSource> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding,
      ScheduledExecutorService leaseTimers,
      AuthSessionFactory authSessionFactory, RequestMetrics metrics,
      Consumer<M3TableGroupRuntime> servicesReady,
      Optional<String> authControlBindingFingerprint,
      BackendIdentityProvider memberAuthorizer,
      Optional<LongFunction<DeploymentMemberConfiguration>> memberConfiguration) throws Exception {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(activation, "activation");
    Objects.requireNonNull(limits, "limits");
    Objects.requireNonNull(connections, "connections");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(budgets, "budgets");
    Objects.requireNonNull(scans, "scans");
    Objects.requireNonNull(startup, "startup");
    Objects.requireNonNull(cacheLimits, "cacheLimits");
    Objects.requireNonNull(leaseTimeSourceFactory, "leaseTimeSourceFactory");
    Objects.requireNonNull(metrics, "metrics");
    Objects.requireNonNull(servicesReady, "servicesReady");
    Objects.requireNonNull(authControlBindingFingerprint, "authControlBindingFingerprint");
    Objects.requireNonNull(memberConfiguration, "memberConfiguration");
    if (memberConfiguration.isPresent() && memberAuthorizer == null) {
      throw new IllegalArgumentException("member advertisement requires its configured identity provider");
    }
    if (activation.m4LeaseApiEnabled()
        && activation.activationProfile() == M3RuntimeConfiguration.ActivationProfile.PRODUCTION
        && (authSessionFactory == null || plan.source().hbaseProfile().authenticationMode()
            != io.etcdhbase.admin.config.InitializationConfiguration.AuthenticationMode.CREDENTIAL_REFERENCE)) {
      throw new M3RuntimeConfiguration.LeaseActivationUnavailable();
    }
    if (limits.maxConcurrentRequests() < 1 || limits.maxConcurrentRequests() > 100_000
        || limits.requestDeadlineMs() < 1 || limits.requestDeadlineMs() > 600_000
        || limits.maxScannersPerTable() < 1 || limits.maxScannersPerTable() > 1024
        || limits.maxQueuedOwnerMutations() < 0
        || limits.maxQueuedOwnerMutations()
            > RuntimeConfiguration.ResourceBudgets.MAX_QUEUED_OWNER_MUTATIONS
        || activation.maxEtcdRequestBytes() > limits.maxRpcBytes()
        || limits.maxRpcBytes() > limits.maxRequestBytes() || limits.maxQueuedRequests() != 0) {
      throw new IllegalArgumentException("M3 transport or queue limits are incompatible");
    }
    Pending pending = null;
    try {
      var stores = await(TableGroupStores.openConfigured(connections, identity, plan,
          activation.pinConfiguration(), startup, authControlBindingFingerprint), startup);
      long memberClusterId = stores.clusterId();
      Optional<DeploymentMemberConfiguration> configuredMember =
          memberConfiguration.map(configFactory -> configFactory.apply(memberClusterId));
      AuthSessionService authSessions;
      if (!activation.m4LeaseApiEnabled()) {
        verifyLeaseDisabledFormat(stores, startup);
      }
      pending = new Pending(startup, leaseTimers);
      pending.initialize(plan, activation, limits, budgets);
      var invocations = new InvocationService(stores.invocations());
      var owners = new CommitOwnerService(stores.control());
      var recovery = new RecoveryManager(plan.system().profileFingerprint(), stores.control(), owners,
          stores.invocations(), stores.outcomes(), stores.finalizer());
      String instance = configuredOwnerInstance(activation, configuredMember);
      Runnable ownerLost = activation.ownerForwarding() == null ? pending::ownerLost : () -> {};
      var ownerFuture = activation.ownerForwarding() == null
          ? M3OwnerLease.acquire(recovery, owners, instance,
              Duration.ofMillis(activation.ownerLeaseMs()), Duration.ofMillis(activation.heartbeatMs()),
              Duration.ofMillis(2L * activation.heartbeatMs()), startup, ownerLost)
          : M3OwnerLease.acquireOrStandby(recovery, owners, instance,
              Duration.ofMillis(activation.ownerLeaseMs()), Duration.ofMillis(activation.heartbeatMs()),
              Duration.ofMillis(2L * activation.heartbeatMs()), startup, ownerLost);
      pending.trackOwner(ownerFuture);
      var owner = await(ownerFuture, startup);
      if (activation.m4LeaseApiEnabled()) {
        if (owner.isOwner()) {
          ensureM4LeaseBindingFormat(plan, connections, identity, stores, owner, startup);
          ensureM4LeaseExpiryFormat(plan, connections, identity, owner, startup);
          ensureM4EventIndexFormat(plan, connections, identity, owner, startup);
          stores = await(TableGroupStores.openConfigured(connections, identity, plan,
              activation.pinConfiguration(), startup, authControlBindingFingerprint), startup);
          verifyLeaseExpiryFormat(stores, startup);
          verifyEventIndexFormat(stores, startup);
          invocations = new InvocationService(stores.invocations());
          owners = new CommitOwnerService(stores.control());
          recovery = new RecoveryManager(plan.system().profileFingerprint(), stores.control(), owners,
              stores.invocations(), stores.outcomes(), stores.finalizer());
          await(owner.refreshServices(owners, recovery, startup), startup);
        } else {
          verifyLeaseExpiryFormat(stores, startup);
          verifyEventIndexFormat(stores, startup);
        }
        pending.eventPins = openEventRegistry(stores, activation, owner, startup);
      }
      if (configuredMember.isPresent()) {
        if (owner.isOwner()) {
          ensureMemberDirectoryFormat(plan, connections, identity, owner, startup);
          stores = await(TableGroupStores.openConfigured(connections, identity, plan,
              activation.pinConfiguration(), startup, authControlBindingFingerprint), startup);
        } else {
          verifyMemberDirectoryFormat(stores, startup);
        }
      }
      MemberDirectoryComponents memberComponents =
          configuredMember.isPresent()
              ? requireMemberDirectoryComponents(stores)
              : memberDirectoryComponents(stores);
      MemberDirectoryService memberAdvertisement = configuredMember.map(configuration -> {
        if (memberAuthorizer == null) {
          throw new IllegalStateException("member advertisement identity provider is not configured");
        }
        var bindingLifecycle = new DeploymentBindingLifecycle(memberComponents.bindings().orElseThrow(),
            new J50DeploymentBindingAuthorizer(memberAuthorizer), configuration);
        return new MemberDirectoryService(configuration, bindingLifecycle,
            memberComponents.directory().orElseThrow());
      }).orElse(null);
      ensureAuthorizationBarrier(stores, owner, startup);
      authSessions = authSessionFactory == null ? null
          : Objects.requireNonNull(authSessionFactory.create(stores.clusterId(), stores.control()),
              "authenticated session service");
      ByteKey authorization = authorizationDigest(identity);
      var business = assembleBusiness(plan, activation, connections, budgets, scans, pending, stores,
          invocations, owner, cacheLimits, leaseTimeSourceFactory, metrics);
      Optional<LeaseTimeSource> leaseTime = business.lease().map(LeaseComponents::time);
      if (business.lease().isPresent()) {
        verifyExistingLeaseLimits(plan, activation, budgets, stores, authorization,
            business.lease().orElseThrow(), startup);
      }
      var physicalHistory = assembleHistoryGc(plan, activation, limits, connections, identity,
          budgets, pending, stores, owner, business.metrics(), startup);
      ServiceComponents services = assembleService(plan, activation, limits, identity, authorization, budgets,
          pending, stores, invocations, owner, business, ownerForwarding, authSessions, connections,
          physicalHistory, memberAdvertisement, memberComponents.directory());
      var runtime = new M3TableGroupRuntime(pending, services.kvService(), services.leaseService(),
          services.watchService(), services.authService(), services.clusterService(),
          services.maintenanceService(), leaseTime, stores.clusterId(), activation.memberIdBits(),
          business.metrics(), memberAdvertisement, memberAdvertisement == null ? null : identity);
      servicesReady.accept(runtime);
      try {
        await(pending.initialReadiness(), startup);
      } catch (TimeoutException timeout) {
        TimeoutException diagnostic = new TimeoutException(
            "M3 startup readiness timed out: " + pending.readinessStatus());
        diagnostic.initCause(timeout);
        throw diagnostic;
      }
      if (!runtimeReady(owner.isReady(), leaseTime) || !pending.isReady()) {
        throw new java.util.concurrent.CompletionException(
            new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      startup.closeAsync(CLEANUP);
      await(CompletableFuture.allOf(startup.cleanupCompletion().toCompletableFuture(),
          startup.physicalProducersCompletion().toCompletableFuture()), startup);
      if (!runtimeReady(owner.isReady(), leaseTime) || !pending.isReady()) {
        throw new java.util.concurrent.CompletionException(
            new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return runtime;
    } catch (Exception failure) {
      throw new StartupException(failure, abort(startup, pending, failure), pending);
    } catch (Error fatal) {
      fatal.addSuppressed(new StartupCleanup(abort(startup, pending, fatal), pending));
      throw fatal;
    }
  }

  @FunctionalInterface
  public interface AuthSessionFactory {
    AuthSessionService create(long clusterId, CommitControlStore commitControlStore);
  }

  private static void verifyLeaseDisabledFormat(TableGroupStores stores, RequestScope startup)
      throws Exception {
    CommitState state = await(stores.control().read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (state.formatVersion() != CommitState.FORMAT_VERSION) {
      throw new IllegalStateException(
          "M4 Lease activation must remain enabled for a table group with auxiliary state");
    }
  }

  private static void ensureAuthorizationBarrier(
      TableGroupStores stores, M3OwnerLease ownerLease, RequestScope startup) throws Exception {
    CommitState current = await(stores.control().read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (ownerLease.isOwner() && !current.supportsAuthorizationBarrier()) {
      var owners = new CommitOwnerService(stores.control());
      await(ownerLease.transitionFence(owners,
          owner -> new AuthorizationBarrierUpgrade(stores.control())
              .enable(owner, Clock.systemUTC().millis(), startup), startup), startup);
    }
    CommitState verified = await(stores.control().read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (!verified.supportsAuthorizationBarrier()) {
      throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    }
    if (ownerLease.isOwner()) {
      CommitOwnerService.OwnerToken token = ownerLease.token();
      if (verified.ownerEpoch() != token.epoch()
          || verified.ownerInstance().filter(token.instance()::equals).isEmpty()
          || verified.ownerLeaseExpired(Clock.systemUTC().millis())) {
        throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
      }
    }
  }

  private static void ensureM4LeaseBindingFormat(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      TableGroupStores stores, M3OwnerLease ownerLease, RequestScope startup) throws Exception {
    if (!ownerLease.isReady()) {
      throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    }
    CommitState initial = await(stores.control().read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (!initial.supportsAuxiliaryRecords() && initial.formatVersion() != CommitState.FORMAT_VERSION) {
      throw new IllegalStateException("table-group control format cannot be activated for M4");
    }

    // HBase can interrupt system-row RPCs while a descriptor is modified. Fence that DDL against
    // periodic owner heartbeats, then verify the same owner through the updated table descriptor.
    // Descriptor and control-format capabilities advance separately, so reopen the CAS adapter
    // after each schema change to validate the capability snapshot it uses.
    CommitOwnerService initialOwners = new CommitOwnerService(stores.control());
    await(ownerLease.transitionFence(initialOwners,
        owner -> ensureAuxiliaryDescriptor(plan, connections, identity, startup)
            .thenApply(ignored -> owner), startup), startup);
    HBaseCommitControlStore auxiliaryControl = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    if (!auxiliaryControl.supportsAuxiliary()) {
      throw new IllegalStateException("M4 auxiliary descriptor capability is not available");
    }
    CommitOwnerService auxiliaryOwners = new CommitOwnerService(auxiliaryControl);
    CommitState auxiliaryState = await(auxiliaryControl.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (auxiliaryState.formatVersion() == CommitState.FORMAT_VERSION) {
      await(ownerLease.transitionFence(auxiliaryOwners,
          owner -> new AuxiliaryFormatUpgrade(auxiliaryControl)
              .upgrade(owner, Clock.systemUTC().millis(), startup), startup), startup);
    } else if (auxiliaryState.supportsAuxiliaryRecords()) {
      await(ownerLease.transitionFence(auxiliaryOwners,
          CompletableFuture::completedFuture, startup), startup);
    } else {
      throw new IllegalStateException("table-group control format cannot be activated for M4");
    }

    await(ownerLease.transitionFence(auxiliaryOwners,
        owner -> ensureLeaseBindingDescriptor(plan, connections, identity, startup)
            .thenApply(ignored -> owner), startup), startup);
    HBaseCommitControlStore bindingControl = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    if (!bindingControl.supportsAuxiliary() || !bindingControl.supportsLeaseBindings()) {
      throw new IllegalStateException("J41 binding descriptor capability is not available");
    }
    CommitOwnerService bindingOwners = new CommitOwnerService(bindingControl);
    CommitState bindingState = await(bindingControl.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (bindingState.formatVersion() == CommitState.AUXILIARY_FORMAT_VERSION) {
      await(ownerLease.transitionFence(bindingOwners,
          owner -> new LeaseBindingFormatUpgrade(bindingControl)
              .upgrade(owner, Clock.systemUTC().millis(), startup), startup), startup);
    } else if (bindingState.supportsLeaseBindings()) {
      await(ownerLease.transitionFence(bindingOwners,
          CompletableFuture::completedFuture, startup), startup);
    } else {
      throw new IllegalStateException("table-group control format cannot be activated for J41");
    }

    CommitState verified = await(bindingControl.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    CommitOwnerService.OwnerToken owner = ownerLease.token();
    if (!verified.supportsLeaseBindings()
        || verified.ownerInstance().filter(owner.instance()::equals).isEmpty()
        || verified.ownerEpoch() != owner.epoch()
        || verified.ownerLeaseExpired(Clock.systemUTC().millis()) || !ownerLease.isReady()) {
      throw new IllegalStateException("J41 control format upgrade lost its owner fence");
    }
  }

  private static CompletableFuture<Void> ensureAuxiliaryDescriptor(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, RequestScope scope) {
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity).thenCompose(connection -> {
      var admin = connection.getAdmin();
      return request.execute(() -> admin.getDescriptor(plan.system().table())).thenCompose(descriptor -> {
        if (plan.system().supportsAuxiliary(descriptor)) return CompletableFuture.completedFuture(null);
        var replacement = plan.system().withAuxiliaryCapability(descriptor);
        return request.execute(() -> admin.modifyTable(replacement))
            .thenCompose(ignored -> request.execute(() -> admin.getDescriptor(plan.system().table())))
            .thenAccept(verified -> {
              if (!plan.system().supportsAuxiliary(verified)) {
                throw new IllegalStateException("M4 system-table capability was not persisted");
              }
            });
      });
    }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  private static CompletableFuture<Void> ensureLeaseBindingDescriptor(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, RequestScope scope) {
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity).thenCompose(connection -> {
      var admin = connection.getAdmin();
      return request.execute(() -> admin.getDescriptor(plan.system().table())).thenCompose(descriptor -> {
        if (plan.system().supportsLeaseBindings(descriptor)) return CompletableFuture.completedFuture(null);
        var replacement = plan.system().withLeaseBindingCapability(descriptor);
        return request.execute(() -> admin.modifyTable(replacement))
            .thenCompose(ignored -> request.execute(() -> admin.getDescriptor(plan.system().table())))
            .thenAccept(verified -> {
              if (!plan.system().supportsLeaseBindings(verified)) {
                throw new IllegalStateException("J41 system-table capability was not persisted");
              }
            });
      });
    }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  private static void ensureM4LeaseExpiryFormat(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      M3OwnerLease ownerLease, RequestScope startup) throws Exception {
    if (!ownerLease.isReady()) {
      throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    }
    HBaseCommitControlStore currentControl = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    CommitOwnerService currentOwners = new CommitOwnerService(currentControl);
    await(ownerLease.transitionFence(currentOwners,
        owner -> ensureLeaseExpiryDescriptor(plan, connections, identity, startup)
            .thenApply(ignored -> owner), startup), startup);
    HBaseCommitControlStore expiryControl = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    if (!expiryControl.supportsAuxiliary() || !expiryControl.supportsLeaseBindings()
        || !expiryControl.supportsLeaseExpiryCheckpoints()) {
      throw new IllegalStateException("J43 expiry checkpoint descriptor capability is not available");
    }
    CommitOwnerService expiryOwners = new CommitOwnerService(expiryControl);
    CommitState expiryState = await(expiryControl.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (expiryState.formatVersion() == CommitState.LEASE_BINDING_FORMAT_VERSION) {
      await(ownerLease.transitionFence(expiryOwners,
          owner -> new LeaseExpiryFormatUpgrade(expiryControl)
              .upgrade(owner, Clock.systemUTC().millis(), startup), startup), startup);
    } else if (expiryState.supportsLeaseExpiryCheckpoints()) {
      await(ownerLease.transitionFence(expiryOwners,
          CompletableFuture::completedFuture, startup), startup);
    } else {
      throw new IllegalStateException("table-group control format cannot be activated for J43");
    }

    CommitState verified = await(expiryControl.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    CommitOwnerService.OwnerToken owner = ownerLease.token();
    if (!verified.supportsLeaseExpiryCheckpoints()
        || verified.ownerInstance().filter(owner.instance()::equals).isEmpty()
        || verified.ownerEpoch() != owner.epoch()
        || verified.ownerLeaseExpired(Clock.systemUTC().millis()) || !ownerLease.isReady()) {
      throw new IllegalStateException("J43 control format upgrade lost its owner fence");
    }
  }

  private static CompletableFuture<Void> ensureLeaseExpiryDescriptor(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, RequestScope scope) {
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity).thenCompose(connection -> {
      var admin = connection.getAdmin();
      return request.execute(() -> admin.getDescriptor(plan.system().table())).thenCompose(descriptor -> {
        if (plan.system().supportsLeaseExpiryCheckpoints(descriptor)) {
          return CompletableFuture.completedFuture(null);
        }
        var replacement = plan.system().withLeaseExpiryCheckpointCapability(descriptor);
        return request.execute(() -> admin.modifyTable(replacement))
            .thenCompose(ignored -> request.execute(() -> admin.getDescriptor(plan.system().table())))
            .thenAccept(verified -> {
              if (!plan.system().supportsLeaseExpiryCheckpoints(verified)) {
                throw new IllegalStateException("J43 system-table capability was not persisted");
              }
            });
      });
    }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  private static void verifyLeaseExpiryFormat(TableGroupStores stores, RequestScope scope) throws Exception {
    CommitState state = await(stores.control().read(scope), scope)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized")).state();
    if (!state.supportsLeaseExpiryCheckpoints()
        || !stores.control().supportsAuxiliary() || !stores.control().supportsLeaseBindings()
        || !stores.control().supportsLeaseExpiryCheckpoints()
        || !stores.records().supportsAuxiliary() || !stores.records().supportsLeaseBindings()
        || !stores.records().supportsLeaseExpiryCheckpoints()) {
      throw new IllegalStateException("J43 Lease expiry checkpoint format is not fenced and available");
    }
  }

  /** The owner fences old writers before finalizers require an index for each new KV revision. */
  private static void ensureM4EventIndexFormat(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      M3OwnerLease ownerLease, RequestScope startup) throws Exception {
    if (!ownerLease.isReady()) throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    HBaseCommitControlStore currentControl = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    CommitOwnerService currentOwners = new CommitOwnerService(currentControl);
    await(ownerLease.transitionFence(currentOwners,
        owner -> ensureEventIndexDescriptor(plan, connections, identity, startup)
            .thenApply(ignored -> owner), startup), startup);
    HBaseCommitControlStore control = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    if (!control.supportsEventRevisionIndex()) {
      throw new IllegalStateException("J44 event index descriptor capability is not available");
    }
    var owners = new CommitOwnerService(control);
    CommitState state = await(control.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    if (state.formatVersion() == CommitState.LEASE_EXPIRY_FORMAT_VERSION) {
      await(ownerLease.transitionFence(owners,
          owner -> new EventIndexFormatUpgrade(control)
              .upgrade(owner, Clock.systemUTC().millis(), startup), startup), startup);
    } else if (state.supportsEventRevisionIndex()) {
      await(ownerLease.transitionFence(owners, CompletableFuture::completedFuture, startup), startup);
    } else {
      throw new IllegalStateException("table-group control format cannot be activated for J44");
    }
    CommitState verified = await(control.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    CommitOwnerService.OwnerToken owner = ownerLease.token();
    if (!verified.supportsEventRevisionIndex()
        || verified.ownerInstance().filter(owner.instance()::equals).isEmpty()
        || verified.ownerEpoch() != owner.epoch()
        || verified.ownerLeaseExpired(Clock.systemUTC().millis()) || !ownerLease.isReady()) {
      throw new IllegalStateException("J44 event index format upgrade lost its owner fence");
    }
  }

  private static CompletableFuture<Void> ensureEventIndexDescriptor(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, RequestScope scope) {
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity).thenCompose(connection -> {
      var admin = connection.getAdmin();
      return request.execute(() -> admin.getDescriptor(plan.system().table())).thenCompose(descriptor -> {
        if (plan.system().supportsEventRevisionIndex(descriptor)) return CompletableFuture.completedFuture(null);
        var replacement = plan.system().withEventRevisionIndexCapability(descriptor);
        return request.execute(() -> admin.modifyTable(replacement))
            .thenCompose(ignored -> request.execute(() -> admin.getDescriptor(plan.system().table())))
            .thenAccept(verified -> {
              if (!plan.system().supportsEventRevisionIndex(verified)) {
                throw new IllegalStateException("J44 event index descriptor was not persisted");
              }
            });
      });
    }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  private static void verifyEventIndexFormat(TableGroupStores stores, RequestScope scope) throws Exception {
    CommitState state = await(stores.control().read(scope), scope)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized")).state();
    if (!state.supportsEventRevisionIndex() || !stores.control().supportsEventRevisionIndex()
        || !stores.records().supportsEventRevisionIndex()) {
      throw new IllegalStateException("J44 event index format is not fenced and available");
    }
  }

  /** J54 adds member records without changing the control-row format or existing data rows. */
  private static void ensureMemberDirectoryFormat(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      M3OwnerLease ownerLease, RequestScope startup) throws Exception {
    if (!ownerLease.isReady()) throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
    HBaseCommitControlStore control = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    CommitOwnerService owners = new CommitOwnerService(control);
    await(ownerLease.transitionFence(owners,
        owner -> ensureMemberDirectoryDescriptor(plan, connections, identity, startup)
            .thenApply(ignored -> owner), startup), startup);
    HBaseCommitControlStore verifiedControl = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), startup), startup);
    HBaseSystemRecordStore records = await(
        HBaseSystemRecordStore.open(connections, identity, plan.system(), startup), startup);
    CommitState verified = await(verifiedControl.read(startup), startup)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized"))
        .state();
    CommitOwnerService.OwnerToken owner = ownerLease.token();
    if (!records.supportsDeploymentBindings() || !records.supportsMemberDirectory()
        || verified.ownerInstance().filter(owner.instance()::equals).isEmpty()
        || verified.ownerEpoch() != owner.epoch()
        || verified.ownerLeaseExpired(Clock.systemUTC().millis()) || !ownerLease.isReady()) {
      throw new IllegalStateException("J54 member-directory upgrade lost its owner fence");
    }
  }

  private static CompletableFuture<Void> ensureMemberDirectoryDescriptor(M3TableGroupPlan plan,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, RequestScope scope) {
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity).thenCompose(connection -> {
      var admin = connection.getAdmin();
      return request.execute(() -> admin.getDescriptor(plan.system().table()))
          .thenCompose(descriptor -> ensureMemberDirectoryCapabilities(plan, request, admin, descriptor));
    }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  private static CompletableFuture<Void> ensureMemberDirectoryCapabilities(M3TableGroupPlan plan,
      HBaseRequestContext request, AsyncAdmin admin, TableDescriptor descriptor) {
    if (supportsMemberDirectoryCapabilities(plan, descriptor)) {
      return CompletableFuture.completedFuture(null);
    }
    TableDescriptor replacement = memberDirectoryReplacement(plan, descriptor);
    return request.execute(() -> admin.modifyTable(replacement))
        .thenCompose(ignored -> request.execute(() -> admin.getDescriptor(plan.system().table())))
        .thenAccept(verified -> verifyMemberDirectoryCapabilities(plan, verified));
  }

  private static boolean supportsMemberDirectoryCapabilities(
      M3TableGroupPlan plan, TableDescriptor descriptor) {
    return plan.system().supportsDeploymentBindings(descriptor)
        && plan.system().supportsMemberDirectory(descriptor);
  }

  private static TableDescriptor memberDirectoryReplacement(
      M3TableGroupPlan plan, TableDescriptor descriptor) {
    TableDescriptor replacement = plan.system().withDeploymentBindingCapability(descriptor);
    return plan.system().withMemberDirectoryCapability(replacement);
  }

  private static void verifyMemberDirectoryCapabilities(
      M3TableGroupPlan plan, TableDescriptor verified) {
    if (!supportsMemberDirectoryCapabilities(plan, verified)) {
      throw new IllegalStateException("J54 system-table capability was not persisted");
    }
  }

  private static void verifyMemberDirectoryFormat(TableGroupStores stores, RequestScope scope)
      throws Exception {
    requireMemberDirectoryComponents(stores);
  }

  /** Selects a fully staged protection registry before the runtime can consume event history. */
  private static EventHistoryPinManager openEventRegistry(TableGroupStores stores,
      M3RuntimeConfiguration activation, M3OwnerLease owner, RequestScope scope) throws Exception {
    CommitState state = await(stores.control().read(scope), scope)
        .orElseThrow(() -> new IllegalStateException("table-group control state is not initialized")).state();
    if (state.eventRegistryNamespace().isEmpty()) {
      if (!owner.isOwner()) throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
      var owners = new CommitOwnerService(stores.control());
      var upgrade = new EventHistoryRegistryUpgrade(stores.records(), stores.control(),
          activation.pinConfiguration(), Clock.systemUTC());
      await(owner.transitionFence(owners,
          token -> upgrade.upgrade(token, scope).thenApply(EventHistoryRegistryUpgrade.Selection::owner),
          scope), scope);
    }
    return await(EventHistoryPinManager.openSelected(stores.records(), stores.control(),
        activation.pinConfiguration(), Clock.systemUTC(), scope), scope);
  }

  private record BusinessComponents(PutOwnerProcessor putProcessor, TxnOwnerProcessor txnProcessor,
      TxnReadExecutor txnReads, RequestMetrics metrics, Optional<LeaseComponents> lease,
      CommitPublisher publisher) {}

  private record LeaseComponents(LeaseGrantOwnerProcessor grantProcessor,
      LeaseRenewalOwnerProcessor renewalProcessor,
      LeaseRevocationOwnerProcessor revocationProcessor,
      LeaseExpiryStepOwnerProcessor expiryStepProcessor,
      LeaseReadView readView, LeaseEnumerationReader enumeration, LeaseBindingReader bindings,
      LeaseTimeSource time, LeaseBindingMutationPlanner bindingPlanner) {}

  private record ServiceComponents(KvService kvService, LeaseService leaseService,
      WatchService watchService, AuthService authService, ClusterService clusterService,
      MaintenanceService maintenanceService) {}

  record CacheLimits(long maximumBytes, int maximumEntries, int maximumRecords,
      int maximumDecisions, long maximumCandidateBytes, BudgetManager.Reservation proofReservation,
      BudgetManager.ReadLimits proofReads, int maximumProofPages, long maximumProofBytes,
      int maximumEntriesExamined, long maximumProofNanos) {}

  private static BusinessComponents assembleBusiness(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
      HBaseConnectionFactory connections, BudgetManager budgets, ScanScheduler scans, Pending pending,
      TableGroupStores stores, InvocationService invocations, M3OwnerLease owner,
      Optional<CacheLimits> cacheLimits,
      BiFunction<Long, Integer, LeaseTimeSource> leaseTimeSourceFactory, RequestMetrics metrics)
      throws BackendFailure {
    var preparation = new PutCommitPreparation(new ResultPreparation(stores.resultRepository()),
        stores.results(), new ManifestPreparation(stores.manifestRepository(),
            new ManifestPreparation.Limits(1, 4L << 20, 1, 8L << 20)), invocations);
    var publisher = new CommitPublisher(stores.control(), stores.outcomes(),
        new CommitPlanVerifier(stores.manifests(), stores.materialization(), stores.results(),
            stores.auxiliaryMaterialization(), new AuxiliaryLeasePlanVerifier(
                LeaseStateMessages::decode, LeaseBindingMessages::decode)),
        stores.invocations(), pending.handoff, stores.finalizer());
    Optional<LeaseComponents> lease = activation.m4LeaseApiEnabled()
        ? Optional.of(assembleLease(
            plan, activation, budgets, connections, pending, stores, invocations, owner, publisher,
            metrics, leaseTimeSourceFactory))
        : Optional.empty();
    PutMutationExecutor executor = lease.isPresent()
        ? new PutMutationExecutor(plan.source().tableGroupId(), plan.system().profileFingerprint(),
            stores.control(), stores.views(), stores.manifests(), connections, plan.primary(), pending.worker,
            preparation, publisher, 5L << 20, 8L << 20,
            lease.orElseThrow().bindingPlanner(), metrics)
        : new PutMutationExecutor(plan.source().tableGroupId(), plan.system().profileFingerprint(),
            stores.control(), stores.views(), stores.manifests(), connections, plan.primary(), pending.worker,
            preparation, publisher, 5L << 20, 8L << 20, metrics);
    BudgetManager.Reservation mutationReservation = lease.isPresent()
        ? LEASE_REQUEST_MEMORY : REQUEST_MEMORY;
    var putProcessor = new PutOwnerProcessor(plan.source().tableGroupId(), owner::currentToken, budgets,
        mutationReservation, executor, stores.outcomes());
    int buckets = plan.primary().codec().saltProfile().bucketCount();
    var txnReservation = M3MemoryReservations.kvScan(mutationReservation, buckets);
    var txnLimits = new TxnExecutionLimits(5L << 20, 8L << 20, 32L << 20,
        M3MemoryReservations.KV_SCAN_PAGE_BYTES, 4096);
    var txnPreparation = new TxnCommitPreparation(new ResultPreparation(stores.resultRepository()),
        stores.results(), new ManifestPreparation(stores.manifestRepository(),
            new ManifestPreparation.Limits(128, 4L << 20, 128, 8L << 20)), invocations, 8L << 20);
    TxnMutationExecutor txnExecutor = lease.isPresent()
        ? new TxnMutationExecutor(plan.source().tableGroupId(), plan.system().profileFingerprint(),
            stores.control(), stores.views(), stores.manifests(), stores.records(), stores.manifestRepository(),
            connections, plan.primary(), pending.worker, scans, txnPreparation, publisher,
            txnLimits, lease.orElseThrow().bindingPlanner(), metrics)
        : new TxnMutationExecutor(plan.source().tableGroupId(), plan.system().profileFingerprint(),
            stores.control(), stores.views(), stores.manifests(), stores.records(), stores.manifestRepository(),
            connections, plan.primary(), pending.worker, scans, txnPreparation, publisher, txnLimits, metrics);
    var txnProcessor = new TxnOwnerProcessor(plan.source().tableGroupId(), owner::currentToken, budgets,
        txnReservation, txnExecutor, stores.outcomes(), activation.maxEtcdRequestBytes());
    if (cacheLimits.isPresent()) pending.createCache(plan, stores, budgets, cacheLimits.orElseThrow());
    var txnReads = new TxnReadExecutor(plan.source().tableGroupId(), stores.views(), stores.manifests(),
        connections, plan.primary(), pending.worker, scans, txnLimits, metrics, Optional.ofNullable(pending.cache));
    return new BusinessComponents(putProcessor, txnProcessor, txnReads, metrics, lease, publisher);
  }

  private static LeaseComponents assembleLease(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, BudgetManager budgets,
      HBaseConnectionFactory connections, Pending pending, TableGroupStores stores,
      InvocationService invocations, M3OwnerLease owner, CommitPublisher publisher,
      RequestMetrics metrics, BiFunction<Long, Integer, LeaseTimeSource> leaseTimeSourceFactory) {
    int maximumMutationRecords = LeaseBindingMutationPlanner.MAX_AUXILIARY_RECORDS_PER_MUTATION;
    var leaseReads = new LeaseReadView(stores.records(), stores.manifests(), LeaseStateMessages::decode,
        maximumMutationRecords, 64L << 20);
    var enumeration = new LeaseEnumerationReader(stores.records(), stores.manifests(),
        LeaseStateMessages::decode, plan.primary().codec().saltProfile().bucketCount(),
        64, 8L << 10, 100_000, 100_000, maximumMutationRecords, 64L << 20);
    var bindings = new LeaseBindingReader(stores.records(), stores.manifests(),
        LeaseBindingMessages::decode, LeaseGateway.BINDING_PAGE_ENTRIES,
        LeaseGateway.bindingPageBytes(activation.maxEtcdRequestBytes()), 100_000, 64L << 20,
        100_000, activation.leaseCostLimits().maximumKeyBytes(), maximumMutationRecords,
        64L << 20);
    LeaseTimeSource time = Objects.requireNonNull(
        leaseTimeSourceFactory.apply(activation.leaseClockUncertaintyMs(),
            activation.leaseClockMaxDriftPpm()), "Lease time source");
    var bindingReadView = new LeaseBindingReadView(stores.records(), stores.manifests(),
        LeaseBindingMessages::decode, maximumMutationRecords, 64L << 20);
    var leaseCosts = new LeaseCostAdmission(activation.leaseCostLimits());
    BudgetManager.Reservation revocationReservation =
        LeaseBudgetProfile.ownerMutationReservation(activation.maxEtcdRequestBytes());
    var bindingPlanner = new LeaseBindingMutationPlanner(leaseReads, bindingReadView, time,
        leaseCosts, plan.primary().codec().saltProfile().bucketCount());
    var allocator = new LeaseIdAllocator(
        () -> ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE), 16);
    LeaseCostAdmission.Limits leaseLimits = activation.leaseCostLimits();
    // Lease-only mutations may seal one tombstone and DELETE event per admitted binding.
    var mutationPreparation = new LeaseAuxiliaryMutationPreparation(
        new ResultPreparation(stores.resultRepository()), stores.results(),
        new ManifestPreparation(stores.manifestRepository(),
            new ManifestPreparation.Limits(leaseLimits.maximumBindings(), 0,
                leaseLimits.maximumBindings(), leaseLimits.maximumRevokeCostBytes())), invocations);
    var preparation = new LeaseGrantPreparation(mutationPreparation);
    var executor = new LeaseGrantExecutor(plan.source().tableGroupId(),
        plan.system().profileFingerprint(), stores.control(), stores.views(), leaseReads, allocator,
        time, activation.leaseMinTtlSeconds(), LeaseTimeRules.MAX_TTL_SECONDS, Clock.systemUTC(),
        preparation, publisher, plan.primary().codec().saltProfile().bucketCount());
    var renewalPreparation = new LeaseRenewalPreparation(mutationPreparation);
    var processor = new LeaseGrantOwnerProcessor(plan.source().tableGroupId(), owner::currentToken,
        budgets, LEASE_REQUEST_MEMORY, executor, stores.outcomes(), invocations, Clock.systemUTC());
    var revocationExecutor = new LeaseRevocationExecutor(plan.source().tableGroupId(),
        plan.system().profileFingerprint(), stores.clusterId(), activation.memberIdBits(),
        stores.control(), stores.views(), stores.records(), leaseReads, bindings, bindingPlanner, leaseCosts,
        mutationPreparation, publisher, connections, plan.primary(), pending.worker,
        Clock.systemUTC(), time, metrics);
    var renewalExecutor = new LeaseRenewalExecutor(plan.source().tableGroupId(),
        plan.system().profileFingerprint(), stores.clusterId(), activation.memberIdBits(),
        stores.control(), stores.views(), leaseReads, time, Clock.systemUTC(),
        renewalPreparation, revocationExecutor, publisher, metrics,
        plan.primary().codec().saltProfile().bucketCount());
    var renewalProcessor = new LeaseRenewalOwnerProcessor(plan.source().tableGroupId(), owner::currentToken,
        budgets, revocationReservation, renewalExecutor, stores.outcomes(), invocations, Clock.systemUTC());
    var revocationProcessor = new LeaseRevocationOwnerProcessor(plan.source().tableGroupId(),
        owner::currentToken, budgets, revocationReservation, revocationExecutor, stores.outcomes(),
        invocations, Clock.systemUTC());
    var expiryStepExecutor = new LeaseExpiryStepExecutor(plan.source().tableGroupId(),
        plan.system().profileFingerprint(), plan.system().saltProfile().bucketCount(),
        stores.control(), stores.views(), leaseReads, stores.records(), time, Clock.systemUTC(),
        mutationPreparation, publisher, revocationExecutor, metrics);
    var expiryStepProcessor = new LeaseExpiryStepOwnerProcessor(plan.source().tableGroupId(),
        owner::currentToken, budgets, revocationReservation, expiryStepExecutor, stores.outcomes(),
        invocations, Clock.systemUTC(), pending::recordExpiryStepPipeline);
    return new LeaseComponents(processor, renewalProcessor, revocationProcessor,
        expiryStepProcessor, leaseReads, enumeration, bindings,
        time, bindingPlanner);
  }

  /** Refuses a stricter restart configuration that could strand a previously accepted Lease. */
  private static void verifyExistingLeaseLimits(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, BudgetManager budgets, TableGroupStores stores,
      ByteKey authorization, LeaseComponents lease, RequestScope startup) throws Exception {
    var account = budgets.admit(plan.source().tableGroupId(), startup, LeaseBudgetProfile.startupLeaseScanMemory(),
        new BudgetManager.ReadLimits(100_000, 64L << 20, 100_000, 100_000, 100_000));
    try {
      var proof = new ManifestCatalog.ProofReadBudget(startup, account, 100_000, 64L << 20);
      var pin = await(stores.views().openAuxiliary(authorization, startup), startup);
      var existing = await(lease.enumeration().read(pin, startup, account, proof), startup);
      var admission = new LeaseCostAdmission(activation.leaseCostLimits());
      for (var state : existing) admission.requireExistingStateFits(state);
      await(lease.readView().finish(pin, startup), startup);
    } finally {
      account.close();
    }
  }

  private static ServiceComponents assembleService(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      AuthorizedBackendIdentity identity, ByteKey authorization, BudgetManager budgets, Pending pending,
      TableGroupStores stores, InvocationService invocations, M3OwnerLease owner,
      BusinessComponents business, OwnerForwardingRuntime ownerForwarding,
      AuthSessionService authSessions, HBaseConnectionFactory connections,
      java.util.Optional<CompactGateway.PhysicalCompletion> physicalHistory,
      MemberDirectoryService memberAdvertisement,
      Optional<MemberDirectoryLifecycle> memberDirectory) {
    java.util.function.Predicate<String> trustedPeer = peer -> ownerForwarding == null
        ? owner.currentToken().map(token -> token.instance().equals(peer)).orElse(false)
        : ownerForwarding.isTrustedPeerIdentity(peer);
    MutationForwardReceiver.AuthorizationResolver authorizationResolver = authSessions == null
        ? (peer, request, barrierGeneration, scope) -> {
          if (!trustedPeer.test(peer) || !request.tableGroupId().equals(plan.source().tableGroupId())
              || !authorization.equals(request.authorizationScopeDigest())
              || !ServiceAuthorizationContextReference.matches(identity, authorization,
                  request.authorizationContextReference())) {
            return CompletableFuture.failedFuture(
                new BackendFailure(BackendFailure.Category.PERMISSION));
          }
          return CompletableFuture.completedFuture(
              new MutationForwardReceiver.VerifiedAuthorization(identity, authorization,
                  ServiceAuthorizationContextReference.publicationProof(
                      identity, authorization, barrierGeneration)));
        }
        : new SessionAuthorizationResolver(plan.source().tableGroupId(), authSessions, trustedPeer,
            business.txnReads()::invalidateAuthorization);
    var receiver = new MutationForwardReceiver(stores.control(), invocations,
        authorizationResolver,
        (request, binding, verified, scope) -> switch (MutationOperationEnvelope.kind(request.operationBytes())) {
          case PUT -> business.putProcessor().process(request, binding, verified, scope);
          case TRANSACTION, DELETE_RANGE -> business.txnProcessor().process(request, binding, verified, scope);
          case LEASE_GRANT -> business.lease().isPresent()
              ? business.lease().orElseThrow().grantProcessor().process(request, binding, verified, scope)
              : CompletableFuture.completedFuture(
                  new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE));
          case LEASE_KEEP_ALIVE -> business.lease().isPresent()
              ? business.lease().orElseThrow().renewalProcessor().process(request, binding, verified, scope)
              : CompletableFuture.completedFuture(
                  new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE));
          case LEASE_REVOKE -> business.lease().isPresent()
              ? business.lease().orElseThrow().revocationProcessor().process(request, binding, verified, scope)
              : CompletableFuture.completedFuture(
                  new OwnerForwarding.Unknown(BackendFailure.Category.UNAVAILABLE));
          case LEASE_EXPIRY_STEP, COMPACT -> CompletableFuture.completedFuture(
              new OwnerForwarding.Unknown(BackendFailure.Category.PERMISSION));
        });
    var compactAuthorization = compactAuthorization(plan, identity, authorization, authSessions, connections);
    var compactions = new io.etcdhbase.core.commit.CompactionService(
        stores.control(), stores.records(), Clock.systemUTC());
    var compactLane = new CompactOwnerLane(plan.source().tableGroupId(), pending.queue, stores.control(),
        owner::currentToken, compactions, authorizationResolver, compactAuthorization);
    var lane = new MutationOwnerLane(plan.source().tableGroupId(), pending.queue, receiver, business.metrics());
    MutationRelay relay;
    if (ownerForwarding != null) {
      ownerForwarding.register(plan.source().tableGroupId(), (peer, request, scope) -> {
        try {
          return MutationOperationEnvelope.kind(request.operationBytes()) == MutationOperationEnvelope.Kind.COMPACT
              ? compactLane.receive(peer, request, scope)
              : lane.receive(peer, request, scope);
        } catch (IllegalArgumentException malformed) {
          return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.PERMISSION));
        }
      }, memberAdvertisement);
      relay = new MutationRelay(stores.control(), ownerForwarding, ownerForwarding);
    } else {
      relay = localOwnerRelay(plan.source().tableGroupId(), stores.control(), owner, lane);
    }
    var gateway = new PutGateway(plan.source().tableGroupId(), identity, authorization,
        stores.clusterId(), activation.memberIdBits(), activation.maxEtcdRequestBytes(),
        stores.control(), relay, stores.invocationResults(), budgets, REQUEST_MEMORY, pending.worker,
        business.metrics(), authSessions);
    var txnGateway = new TxnGateway(plan.source().tableGroupId(), identity, authorization,
        stores.clusterId(), activation.memberIdBits(), activation.maxEtcdRequestBytes(),
        stores.control(), relay, stores.invocationResults(), business.txnReads(), budgets,
        M3MemoryReservations.kvScan(REQUEST_MEMORY, plan.primary().codec().saltProfile().bucketCount()),
        pending.worker, business.metrics(), authSessions);
    LeaseService leaseService = new LeaseService();
    WatchService watchService = new WatchService();
    if (business.lease().isPresent()) {
      LeaseComponents lease = business.lease().orElseThrow();
      // This lane is never registered with ownerForwarding: the service reference is a label,
      // not a remotely usable credential. It shares the same queue and owner/fence checks.
      var localExpiryReceiver = new MutationForwardReceiver(stores.control(), invocations,
          new LocalLeaseExpiryAuthorizationResolver(plan.source().tableGroupId(), identity,
              authorization, peer -> owner.currentToken()
                  .map(token -> token.instance().equals(peer)).orElse(false)),
          lease.expiryStepProcessor(),
          pending::recordExpiryStepPipeline);
      var localExpiryLane = new MutationOwnerLane(plan.source().tableGroupId(), pending.queue,
          localExpiryReceiver, business.metrics(), pending::recordExpiryStepPipeline);
      MutationRelay localExpiryRelay = localOwnerRelay(
          plan.source().tableGroupId(), stores.control(), owner, localExpiryLane,
          pending::recordExpiryStepPipeline);
      var leaseGateway = new LeaseGateway(plan.source().tableGroupId(), identity, authorization,
          stores.clusterId(), activation.memberIdBits(), activation.maxEtcdRequestBytes(),
          stores.control(), relay, stores.invocationResults(), stores.views(), lease.readView(),
          lease.enumeration(), lease.bindings(), lease.time(), budgets, LEASE_REQUEST_MEMORY,
          pending.worker, pending.timers(), business.metrics(), authSessions,
          business.txnReads()::invalidateAuthorization);
      leaseService = new LeaseService(leaseGateway.grantHandler(),
          leaseGateway.timeToLiveHandler(), leaseGateway.leasesHandler(),
          leaseGateway.keepAliveHandler(), leaseGateway.revokeHandler());
      var expiryWorker = new LeaseExpiryWorker(plan.source().tableGroupId(), authorization,
          plan.system().saltProfile().bucketCount(), 30_000,
          stores.control(), stores.records(), owner, localExpiryRelay, identity, lease.time(), budgets,
          LeaseBudgetProfile.EXPIRY_WORKER_MEMORY, pending.worker, pending.timers(), Clock.systemUTC(),
          business.metrics(), Optional.of((token, scope) -> SelectedPublicationRecovery.resumeIfPending(
              stores.control(), stores.invocations(), stores.finalizer(), token, Clock.systemUTC(), scope)));
      pending.startExpiryWorker(expiryWorker);
      var backfillPreparation = new EventBackfillPreparation(new LeaseAuxiliaryMutationPreparation(
          new ResultPreparation(stores.resultRepository()), stores.results(),
          new ManifestPreparation(stores.manifestRepository(), new ManifestPreparation.Limits(0, 0, 0, 0)),
          invocations));
      var backfill = new EventBackfillCycle(plan.source().tableGroupId(), pending.queue, stores, pending.eventPins,
          invocations, backfillPreparation, business.publisher(), budgets, identity, authorization,
          Clock.systemUTC());
      var tailer = new EventTailerCycle(plan.source().tableGroupId(), pending.queue,
          owner::currentToken, stores, pending.eventPins, budgets, authorization,
          pending, business.metrics());
      var history = new EventHistoryCycle(plan.source().tableGroupId(), backfill, tailer,
          stores.control(), business.metrics());
      // Event/history collection authority. It raises the durable event floors and returns the
      // boundary that system-record retirement may use; it never deletes on its own.
      var eventRetention = new io.etcdhbase.core.commit.EventHistoryRetention(pending.eventPins,
          stores.views(),
          new io.etcdhbase.core.commit.EventIndexBackfillReader(stores.records(), stores.manifests()));
      if (stores.records().supportsCompaction()) {
        stores.records().requireGcFencing();
        var coordinator = new GcCoordinator(stores.control(), compactions, stores.pins(), Clock.systemUTC());
        var closure = new HBaseSystemRecordClosure(stores.records(),
            new io.etcdhbase.hbase.storage.ResultWindowRetention(
                Duration.ofMillis(activation.resultWindowRetentionMs()), lease.time()));
        var gcCycle = new GcCheckpointCycle(plan.source().tableGroupId(), owner::currentToken, stores.control(),
            coordinator, eventRetention, authorization, closure,
            new io.etcdhbase.core.commit.GcCheckpointStore(stores.records()), budgets, GcCheckpointCycle.MEMORY,
            plan.system().saltProfile().bucketCount(), SYSTEM_GC_PAGE_RECORDS, business.metrics());
        var preparationGcCycle = new PreparationGcCycle(plan.source().tableGroupId(), owner::currentToken,
            stores.control(), coordinator, eventRetention, authorization, closure,
            new OnlineGcCheckpointStore(stores.records()), budgets, GcCheckpointCycle.MEMORY,
            plan.system().saltProfile().bucketCount(), SYSTEM_GC_PAGE_RECORDS, business.metrics());
        var gcDispatcher = new GcCycleDispatcher(gcCycle::run, preparationGcCycle::run);
        var fencedGc = (java.util.function.Function<RequestScope,
            CompletableFuture<GcCheckpointWorker.Outcome>>) scope -> owner.currentToken()
                .map(token -> runGcAfterPublicationRecovery(stores, plan.source().tableGroupId(), token,
                    BackupWriterTicket.Kind.GC, "gc-checkpoint", scope, gcDispatcher::run))
                .orElseGet(() -> CompletableFuture.completedFuture(GcCheckpointWorker.Outcome.IDLE));
        pending.installGcWorker(new GcCheckpointWorker(pending.worker, pending.timers(),
            Duration.ofMillis(GC_TIMEOUT_MILLIS), fencedGc, business.metrics()));
      }
      // The expiry closure can publish J53 revoke events and checkpoint sequences. Start
      // backfill/tailing from that final selected state instead of racing those owner commits.
      pending.installEventHistoryWorker(new EventHistoryWorker(
          pending.timers(), owner::currentToken, (currentOwner, scope) ->
              expiryWorker.initialReadinessSucceeded()
                  ? history.run(currentOwner, scope)
                  : CompletableFuture.completedFuture(
                      new EventHistoryWorker.CycleResult(false, false)),
          business.metrics()));
      var selectedEvents = new SelectedSequenceReader(pending.eventPins, stores.control(),
          stores.decisions(), stores.manifestRepository(), stores.eventIndexes());
      var watchGateway = new WatchGateway(plan.source().tableGroupId(), pending,
          stores.control(), budgets, pending.worker, pending.timers(),
          stores.clusterId(), activation.memberIdBits(), limits.maxRpcBytes(), pending.eventPins,
          selectedEvents, authorization, business.metrics(), identity, authSessions,
          business.txnReads()::invalidateAuthorization);
      watchService = new WatchService(watchGateway.handler());
    }
    java.util.function.Function<RequestScope, java.util.concurrent.CompletionStage<Rpc.ResponseHeader>> authHeader =
        scope -> stores.control().read(scope).thenApply(found -> {
          var snapshot = found.orElseThrow(() -> new java.util.concurrent.CompletionException(
              new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
          return ResponseHeaderFactory.create(stores.clusterId(), activation.memberIdBits(),
              snapshot.state().publishedRevision(), 0);
        });
    AuthService authService = authSessions == null ? new AuthService()
        : new AuthService(new AuthenticateRpcHandler(authSessions, authHeader),
            new AuthStatusRpcHandler(authSessions::readAuthConfiguration, authHeader));
    var tableGroupTables = tableGroupTables(plan);
    var memberList = new MemberListGateway(plan.source().tableGroupId(), identity, authorization,
        stores.clusterId(), activation.memberIdBits(), stores.control(), memberDirectory,
        connections, tableGroupTables, authSessions);
    ClusterService clusterService = new ClusterService(memberList);
    MaintenanceAlarmReader alarmReader = maintenanceAlarmReader(stores);
    var sizeReader = new HBaseTableGroupSizeReader(connections, identity, tableGroupTables);
    var statusConfiguration = new M3MaintenanceStatusReader.Configuration(
        plan.source().tableGroupId(), stores.clusterId(), activation.memberIdBits(),
        ApplicationBuildVersion.current(), tableGroupTables.size(), business.metrics(),
        Clock.systemUTC(), owner::currentToken,
        (ownerInstance, scope) -> ownerForwarding == null
            ? CompletableFuture.completedFuture(OptionalLong.empty())
            : ownerForwarding.resolveStatusOwnerMemberId(
                plan.source().tableGroupId(), ownerInstance, scope));
    var statusReader = new M3MaintenanceStatusReader(stores.control(), alarmReader,
        sizeReader::read, statusConfiguration);
    MaintenanceService maintenanceService = createMaintenanceService(stores,
        plan.source().tableGroupId(), identity, authorization, authSessions,
        business.txnReads()::invalidateAuthorization, activation.memberIdBits(),
        alarmReader, statusReader);
    return new ServiceComponents(new KvService(gateway, txnGateway, txnGateway::deleteRange,
        txnGateway::range).withCompact(assembleCompactGateway(plan.source().tableGroupId(), activation,
            stores, pending, owner,
            compactAuthorization, compactions, physicalHistory, ownerForwarding == null ? Optional.empty()
                : Optional.of(new CompactForwarder(plan.source().tableGroupId(), plan.system().profileFingerprint(),
                    compactAuthorization, stores.control(), relay, budgets)))), leaseService, watchService,
        authService, clusterService, maintenanceService);
  }

  private static MemberDirectoryComponents memberDirectoryComponents(TableGroupStores stores) {
    var records = stores.records();
    if (!records.supportsMemberDirectory() || !records.supportsDeploymentBindings()) {
      return new MemberDirectoryComponents(Optional.empty(), Optional.empty());
    }
    HBaseDeploymentBindingStore bindings = new HBaseDeploymentBindingStore(records);
    return new MemberDirectoryComponents(Optional.of(new MemberDirectoryLifecycle(
        new HBaseMemberDirectoryStore(records), bindings, Clock.systemUTC())),
        Optional.of(bindings));
  }

  private static MemberDirectoryComponents requireMemberDirectoryComponents(TableGroupStores stores) {
    var components = memberDirectoryComponents(stores);
    if (components.directory().isEmpty() || components.bindings().isEmpty()) {
      throw new IllegalStateException("member advertisement requires J54 system-table capabilities");
    }
    return components;
  }

  private static java.util.List<org.apache.hadoop.hbase.TableName> tableGroupTables(
      M3TableGroupPlan plan) {
    var tables = new java.util.ArrayList<org.apache.hadoop.hbase.TableName>();
    tables.add(plan.system().table());
    tables.add(plan.primary().table());
    plan.current().ifPresent(current -> tables.add(current.table()));
    return java.util.List.copyOf(tables);
  }

  private static MaintenanceAlarmReader maintenanceAlarmReader(TableGroupStores stores) {
    if (!stores.records().supportsMaintenanceAlarms()) return null;
    return new MaintenanceAlarmService(new HBaseMaintenanceAlarmStore(stores.records()));
  }

  static MaintenanceService createMaintenanceService(TableGroupStores stores, String tableGroupId,
      AuthorizedBackendIdentity identity, ByteKey authorization, AuthSessionService authSessions,
      Consumer<ByteKey> invalidateReadAuthorization, long memberId) {
    return createMaintenanceService(stores, tableGroupId, identity, authorization, authSessions,
        invalidateReadAuthorization, memberId, maintenanceAlarmReader(stores), null);
  }

  static MaintenanceService createMaintenanceService(TableGroupStores stores, String tableGroupId,
      AuthorizedBackendIdentity identity, ByteKey authorization, AuthSessionService authSessions,
      Consumer<ByteKey> invalidateReadAuthorization, long memberId,
      MaintenanceAlarmReader alarmReader, MaintenanceService.StatusReader statusReader) {
    Objects.requireNonNull(stores, "stores");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(authorization, "authorization");
    Objects.requireNonNull(invalidateReadAuthorization, "invalidateReadAuthorization");

    var requestIdentities = new AuthenticatedRequestIdentityResolver(
        tableGroupId, identity, authorization, authSessions, invalidateReadAuthorization);
    return new MaintenanceService(alarmReader,
        (authToken, scope) -> requestIdentities.resolve(authToken, scope)
            .thenApply(resolved -> new MaintenanceService.MaintenanceRequestAccess() {
              @Override
              public CompletableFuture<Void> revalidate(RequestScope requestScope) {
                return requestIdentities.revalidate(resolved, requestScope);
              }

              @Override
              public void releaseAfterPhysicalDrain(RequestScope requestScope) {
                resolved.releaseAfterPhysicalDrain(requestScope);
              }
            }),
        scope -> stores.control().read(scope).thenApply(found -> {
          var snapshot = found.orElseThrow(() -> new CompletionException(
              new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
          return ResponseHeaderFactory.create(stores.clusterId(), memberId,
              snapshot.state().publishedRevision(), 0);
        }), statusReader);
  }

  private static Optional<CompactGateway.PhysicalCompletion> assembleHistoryGc(M3TableGroupPlan plan,
      M3RuntimeConfiguration activation, RuntimeConfiguration.ResourceBudgets limits,
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity, BudgetManager budgets,
      Pending pending, TableGroupStores stores, M3OwnerLease owner, RequestMetrics metrics,
      RequestScope startup) throws Exception {
    if (!stores.records().supportsCompaction()) return Optional.empty();
    var enumerator = await(io.etcdhbase.hbase.storage.HBaseHistoryKeyEnumerator.open(connections,
        identity, plan.system(), plan.primary(), plan.current(), startup), startup);
    var collector = await(io.etcdhbase.hbase.storage.HBaseHistoryCollector.open(connections,
        identity, plan.system(), plan.primary(), plan.current(), activation.pinConfiguration(),
        stores.control(), startup), startup);
    int buckets = plan.primary().codec().saltProfile().bucketCount();
    var checkpoints = new io.etcdhbase.core.commit.HistoryGcCheckpointStore(stores.records(),
        plan.source().tableGroupId(), plan.system().profileFingerprint(), stores.pins().registryIdentity(),
        buckets, plan.primary().codec()::bucket);
    var compactions = new io.etcdhbase.core.commit.CompactionService(stores.control(), stores.records(), Clock.systemUTC());
    var coordinator = new io.etcdhbase.core.commit.GcCoordinator(stores.control(), compactions, stores.pins(), Clock.systemUTC());
    var cycle = new HistoryGcCycle(plan.source().tableGroupId(), owner::currentToken, stores.control(),
        coordinator, checkpoints, enumerator, collector, budgets,
        new BudgetManager.Reservation(64L << 10, collector.maximumPageReadBytes(), 1L << 20, 0, 0), metrics, buckets);
    var registries = physicalRegistries(plan, stores, pending.eventPins);
    int systemBuckets = plan.system().saltProfile().bucketCount();
    var summary = registries.map(binding -> new PhysicalGcSummaryCycle(plan.source().tableGroupId(),
        owner::currentToken, stores.control(), stores.records(), checkpoints,
        new io.etcdhbase.core.commit.GcCheckpointStore(stores.records()), binding, buckets,
        systemBuckets, budgets, Clock.systemUTC(), metrics));
    var maintenance = new PhysicalGcMaintenanceCycle(cycle, summary);
    var fencedMaintenance = (java.util.function.Function<RequestScope,
        CompletableFuture<GcCheckpointWorker.Outcome>>) scope -> owner.currentToken()
            .map(token -> runGcAfterPublicationRecovery(stores, plan.source().tableGroupId(), token,
                BackupWriterTicket.Kind.PHYSICAL_GC, "physical-gc-maintenance", scope, maintenance::run))
            .orElseGet(() -> CompletableFuture.completedFuture(GcCheckpointWorker.Outcome.IDLE));
    var completion = new PhysicalCompactionWaiter(plan.source().tableGroupId(), budgets,
        pending.timers(), pending.worker, Duration.ofMillis(limits.requestDeadlineMs()),
        () -> physicalCompletionReader(stores, registries, buckets, systemBuckets));
    pending.installHistoryMaintenance(new GcCheckpointWorker(pending.worker, pending.timers(),
        Duration.ofMillis(GC_TIMEOUT_MILLIS), fencedMaintenance, metrics), completion);
    return Optional.of(completion);
  }

  private static CompletableFuture<GcCheckpointWorker.Outcome> runGcAfterPublicationRecovery(
      TableGroupStores stores, String tableGroup, CommitOwnerService.OwnerToken owner,
      BackupWriterTicket.Kind workerKind, String workerName, RequestScope scope,
      java.util.function.Function<RequestScope, CompletableFuture<GcCheckpointWorker.Outcome>> gc) {
    return BackupWriterTicketGuard.runForWorker(stores.control(), tableGroup, owner,
        workerKind, workerName, scope, admitted -> SelectedPublicationRecovery.resumeIfPending(
            stores.control(), stores.invocations(), stores.finalizer(), owner, Clock.systemUTC(),
            admitted, workerKind, workerName).thenCompose(ignored -> gc.apply(admitted)));
  }

  private static Optional<io.etcdhbase.core.commit.GcCheckpoint.RegistryBinding> physicalRegistries(
      M3TableGroupPlan plan, TableGroupStores stores, EventHistoryPinManager events) {
    if (events == null) return Optional.empty();
    return Optional.of(new io.etcdhbase.core.commit.GcCheckpoint.RegistryBinding(
        plan.system().profileFingerprint(), stores.pins().registryIdentity(),
        events.registryIdentity(), events.namespace().orElseThrow()));
  }

  private static java.util.function.BiFunction<io.etcdhbase.core.commit.CompactionOperation,
      RequestScope, CompletableFuture<PhysicalCompactionWaiter.Progress>> physicalCompletionReader(
      TableGroupStores stores, Optional<io.etcdhbase.core.commit.GcCheckpoint.RegistryBinding> registries,
      int historyBuckets, int systemBuckets) {
    if (registries.isEmpty()) {
      return (target, scope) -> CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    return new PhysicalGcCompletionReader(stores.control(), registries.orElseThrow(), historyBuckets, systemBuckets)::readNext;
  }

  private static CompactRequestAuthorization compactAuthorization(M3TableGroupPlan plan,
      AuthorizedBackendIdentity identity, ByteKey authorization, AuthSessionService sessions,
      HBaseConnectionFactory connections) {
    var tables = new java.util.ArrayList<org.apache.hadoop.hbase.TableName>();
    tables.add(plan.system().table());
    tables.add(plan.primary().table());
    plan.current().ifPresent(current -> tables.add(current.table()));
    return new CompactRequestAuthorization(plan.source().tableGroupId(), identity,
        authorization, sessions, connections, tables);
  }

  private static CompactGateway assembleCompactGateway(String tableGroupId, M3RuntimeConfiguration activation,
      TableGroupStores stores, Pending pending, M3OwnerLease owner,
      CompactRequestAuthorization compactAuthorization, io.etcdhbase.core.commit.CompactionService compactions,
      java.util.Optional<CompactGateway.PhysicalCompletion> physicalHistory, Optional<CompactForwarder> forwarding) {
    return new CompactGateway(compactAuthorization,
        stores.clusterId(), activation.memberIdBits(),
        compactions,
        (bytes, requestScope, work) -> owner.currentToken()
            .map(token -> BackupWriterTicketGuard.run(stores.control(),
                tableGroupId, token,
                io.etcdhbase.core.commit.BackupWriterTicket.Kind.COMPACTION, requestScope,
                admitted -> pending.queue.submit(bytes, admitted, work)))
            .orElseGet(() -> CompletableFuture.failedFuture(
                new BackendFailure(BackendFailure.Category.UNAVAILABLE))),
        owner::currentToken,
        requestScope -> stores.control().read(requestScope).thenApply(found ->
            found.orElseThrow(() -> new java.util.concurrent.CompletionException(
                new BackendFailure(BackendFailure.Category.UNAVAILABLE))).state()),
        physicalHistory, forwarding);
  }

  static MutationRelay localOwnerRelay(String tableGroupId, CommitControlStore control,
      M3OwnerLease owner, MutationOwnerLane lane) {
    return localOwnerRelay(tableGroupId, control, owner, lane, CommitDiagnostic.disabledSink());
  }

  static MutationRelay localOwnerRelay(String tableGroupId, CommitControlStore control,
      M3OwnerLease owner, MutationOwnerLane lane, Consumer<String> diagnostic) {
    CommitDiagnostic events = CommitDiagnostic.from(diagnostic);
    return new MutationRelay(control,
        (group, instanceId, epoch) -> {
          Optional<CommitOwnerService.OwnerToken> current = owner.currentToken()
              .filter(token -> group.equals(tableGroupId) && token.instance().equals(instanceId)
                  && token.epoch() == epoch);
          events.record(current.isPresent()
              ? "local-relay-route-owner-verified" : "local-relay-route-owner-missing");
          return current
              .<CompletableFuture<OwnerForwarding.Route>>map(token -> CompletableFuture.completedFuture(
                  new OwnerForwarding.Route(token.instance(), token.epoch(), token.instance(), token.instance())))
              .orElseGet(() -> CompletableFuture.failedFuture(
                  new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
        },
        (route, request, scope) -> {
          Optional<CommitOwnerService.OwnerToken> current = owner.currentToken()
              .filter(token -> route.ownerInstance().equals(token.instance())
                  && route.ownerEpoch() == token.epoch());
          events.record(current.isPresent()
              ? "local-relay-channel-owner-verified" : "local-relay-channel-owner-missing");
          return current
              .<CompletableFuture<OwnerForwarding.Reply>>map(token ->
                  lane.receive(token.instance(), request, scope))
              .orElseGet(() -> CompletableFuture.failedFuture(
                  new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
        }, events);
  }

  public KvService kvService() { return kvService; }
  public LeaseService leaseService() { return leaseService; }
  public WatchService watchService() { return watchService; }
  public AuthService authService() { return authService; }
  public ClusterService clusterService() { return clusterService; }
  public MaintenanceService maintenanceService() { return maintenanceService; }
  public CompletableFuture<SharedEventTailer> eventTailerReady() { return resources.eventTailerReady(); }
  public Optional<SharedEventTailer> eventTailer() { return resources.eventTailer(); }
  public long clusterId() { return clusterId; }
  public long memberId() { return memberId; }
  public RequestMetrics metrics() { return metrics; }
  public long cacheHitCount() { return resources.cache == null ? 0 : resources.cache.hitCount(); }
  static boolean runtimeReady(boolean ownerReady, Optional<LeaseTimeSource> leaseTime) {
    Objects.requireNonNull(leaseTime, "leaseTime");
    return ownerReady && leaseTime.map(source -> source.observe().healthy()).orElse(true);
  }
  static boolean eventHistoryReady(boolean eventPinsReady, EventHistoryWorker history,
      SharedEventTailer tailer) {
    return eventPinsReady && history != null && history.isReady()
        && tailer != null && !tailer.isClosed();
  }

  /** Recovery and owner readiness, independent of the Lease clock health projection. */
  public boolean isDataPathReady() { return resources.isReady(); }
  public boolean isReady() {
    LeaseExpiryWorker expiry = resources.expiryWorker;
    return runtimeReady(isDataPathReady(), leaseTime)
        && (expiry == null || expiry.isReady());
  }
  public CompletableFuture<Void> drained() { return resources.drained.copy(); }

  public boolean hasMemberAdvertisement() { return memberAdvertisement != null; }

  /** Prevents standby ownership claims after the drain window while an active owner can renew. */
  public void stopNewOwnerClaims() { resources.stopNewOwnerClaims(); }

  /** Stops renewing durable owner leases after the shared shutdown deadline expires. */
  public void stopOwnerRenewalsAfterShutdownDeadline() {
    resources.stopOwnerRenewalsAfterShutdownDeadline();
  }

  /** Publishes after runtime readiness has been projected by the shared lifecycle owner. */
  public CompletionStage<Void> publishMemberAdvertisement(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    if (memberAdvertisement == null) return CompletableFuture.completedFuture(null);
    return memberAdvertisement.registerAndPublish(memberAdvertisementIdentity, scope)
        .thenApply(ignored -> null);
  }

  /** Runs member withdrawal in an independent service scope before request admission closes. */
  public CompletionStage<Void> revokeMemberAdvertisement(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    if (memberAdvertisement == null) return CompletableFuture.completedFuture(null);
    return memberAdvertisement.revokeAndWithdraw(memberAdvertisementIdentity, scope)
        .thenApply(ignored -> null);
  }

  /** Renews the configured member binding under a process-owned scope, independent of RPCs. */
  public CompletionStage<Void> renewMemberAdvertisement(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    if (memberAdvertisement == null) return CompletableFuture.completedFuture(null);
    return memberAdvertisement.renewAndPublish(memberAdvertisementIdentity, scope)
        .thenApply(ignored -> null);
  }

  @Override public void close() { resources.close(); }

  private record MemberDirectoryComponents(Optional<MemberDirectoryLifecycle> directory,
      Optional<DeploymentBindingStore> bindings) { }

  private static CompletableFuture<Void> abort(RequestScope startup, Pending pending, Throwable failure) {
    try { startup.closeAsync(CLEANUP); }
    catch (RuntimeException | Error cleanup) { if (failure != cleanup) failure.addSuppressed(cleanup); }
    if (pending != null) {
      pending.resolveNoOwnerIfUnstarted();
      try { pending.close(); }
      catch (RuntimeException | Error cleanup) { if (failure != cleanup) failure.addSuppressed(cleanup); }
      return pending.drained;
    }
    return CompletableFuture.allOf(startup.cleanupCompletion().toCompletableFuture(),
        startup.physicalProducersCompletion().toCompletableFuture());
  }

  /** Bounded startup stage for safe operator diagnostics. */
  public enum StartupFailure {
    UNSPECIFIED,
    ACTIVATION,
    ACTIVATION_TIMEOUT,
    EVENT_HISTORY_READY_TIMEOUT,
    STALE_HISTORY;

    static StartupFailure forCause(Throwable failure) {
      boolean historyReadyTimeout = false;
      for (Throwable cause : FailureCauseChain.from(failure)) {
        if (cause instanceof SnapshotPinManager.RegistrationFloorExceeded) {
          return STALE_HISTORY;
        }
        if (cause instanceof BackendIdentityException identity) {
          return identity.reason() == BackendIdentityException.Reason.TIMEOUT
              ? ACTIVATION_TIMEOUT : ACTIVATION;
        }
        historyReadyTimeout |= cause instanceof TimeoutException;
      }
      return historyReadyTimeout ? EVENT_HISTORY_READY_TIMEOUT : UNSPECIFIED;
    }
  }

  /** Startup failed; callers retain the factory until this completion has settled successfully. */
  public static final class StartupException extends Exception {
    private static final long serialVersionUID = 1L;
    private final CompletableFuture<Void> cleanup;
    private final Pending pending;
    private final StartupFailure reason;

    StartupException(Throwable cause, CompletableFuture<Void> cleanup, Pending pending) {
      super("M3 table-group startup failed", cause);
      this.cleanup = cleanup;
      this.pending = pending;
      this.reason = StartupFailure.forCause(cause);
    }

    public StartupFailure reason() { return reason; }

    public CompletionStage<Void> cleanup() { return cleanup.minimalCompletionStage(); }

    public void stopOwnerRenewalsAfterShutdownDeadline() {
      if (pending != null) pending.stopOwnerRenewalsAfterShutdownDeadline();
    }
  }

  /** Carries the same ownership completion when a fatal startup error must be rethrown. */
  public static final class StartupCleanup extends Exception {
    private static final long serialVersionUID = 1L;
    private final CompletableFuture<Void> cleanup;
    private final Pending pending;

    private StartupCleanup(CompletableFuture<Void> cleanup, Pending pending) {
      super("M3 startup cleanup is still owned", null, false, false);
      this.cleanup = cleanup;
      this.pending = pending;
    }

    public CompletionStage<Void> cleanup() { return cleanup.minimalCompletionStage(); }

    public void stopOwnerRenewalsAfterShutdownDeadline() {
      if (pending != null) pending.stopOwnerRenewalsAfterShutdownDeadline();
    }
  }

  private static String configuredOwnerInstance(M3RuntimeConfiguration activation,
      Optional<DeploymentMemberConfiguration> configuredMember) {
    Optional<DeploymentMemberConfiguration> dynamicMember = configuredMember
        .filter(configuration -> configuration.ownerRoute().isPresent());
    if (dynamicMember.isPresent()) {
      DeploymentMemberConfiguration configuration = dynamicMember.orElseThrow();
      return OwnerIncarnation.newIdForRouteKey(
          configuration.ownerRoute().orElseThrow().ownerRouteKey(), configuration.memberId(),
          configuration.incarnation());
    }
    return activation.ownerInstanceId() == null ? CommitOwnerService.newInstanceId()
        : OwnerIncarnation.newId(activation.ownerInstanceId());
  }

  private static ByteKey authorizationDigest(AuthorizedBackendIdentity identity) {
    return AuthorizationScopeDigest.fromIdentity(identity);
  }

  private static <T> T await(CompletableFuture<T> future, RequestScope scope) throws Exception {
    long remaining = scope.remainingDeadlineNanos();
    if (remaining <= 0) throw new TimeoutException("M3 startup deadline expired");
    try {
      return future.get(remaining, TimeUnit.NANOSECONDS);
    } catch (ExecutionException failure) {
      Throwable cause = failure.getCause();
      if (cause instanceof Exception exception) throw exception;
      if (cause instanceof Error fatal) throw fatal;
      throw new IllegalStateException("M3 startup failed", cause);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw interrupted;
    }
  }

  /** Owns all lanes until their real producers, timers, workers, and reserved recovery capacity drain. */
  static final class Pending {
    private final RequestScope startup;
    private final RequestScope recoveryScope = RequestScope.withoutDeadline();
    private final CompletableFuture<Void> ownerResolved = new CompletableFuture<>();
    private final CompletableFuture<Void> drained = new CompletableFuture<>();
    private final AtomicBoolean closing = new AtomicBoolean();
    private volatile M3OwnerLease owner;
    private boolean shutdownDeadlineExpired;
    private volatile Throwable shutdownFailure;
    private boolean ownerStarted;
    private SerialMutationQueue queue;
    private BoundedPublicationHandoff handoff;
    private ThreadPoolExecutor worker;
    private RangeReadCache cache;
    private volatile EventHistoryPinManager eventPins;
    private volatile GcCheckpointWorker gcWorker;
    private volatile GcCheckpointWorker historyGcWorker;
    private volatile PhysicalCompactionWaiter physicalCompletion;
    private volatile BudgetManager.Account eventTailerMemory;
    private volatile SharedEventTailer eventTailer;
    private CompletableFuture<SharedEventTailer> eventTailerReady = new CompletableFuture<>();
    private ScheduledExecutorService runtimeTimers;
    private ScheduledThreadPoolExecutor ownedRuntimeTimers;
    private volatile LeaseExpiryWorker expiryWorker;
    private volatile EventHistoryWorker eventHistoryWorker;
    private volatile boolean leaseEnabled;
    private volatile String expiryStepPipeline = "not-started";
    private final Object expiryStepPipelineLock = new Object();
    private boolean ownerLost;

    Pending(RequestScope startup, ScheduledExecutorService leaseTimers) {
      this(startup, leaseTimers, false);
    }

    Pending(RequestScope startup, ScheduledExecutorService leaseTimers, boolean leaseEnabled) {
      this.startup = startup;
      this.runtimeTimers = leaseTimers;
      this.leaseEnabled = leaseEnabled;
    }

    private void createCache(M3TableGroupPlan plan, TableGroupStores stores, BudgetManager budgets,
        CacheLimits limits) throws BackendFailure {
      var prover = new UnchangedRangeProof(stores.decisions(), stores.manifests(),
          plan.primary().codec().saltProfile().bucketCount(), limits.maximumDecisions(),
          limits.maximumCandidateBytes(), plan.primary().codec()::bucket);
      var proof = new RangeReadCache.ProofOptions(prover, limits.proofReservation(), limits.proofReads(),
          limits.maximumProofPages(), limits.maximumProofBytes(), limits.maximumEntriesExamined(),
          limits.maximumProofNanos());
      cache = new RangeReadCache(stores.clusterId(), plan.system().profileFingerprint(), limits.maximumBytes(),
          limits.maximumEntries(), limits.maximumRecords(), budgets, plan.source().tableGroupId(),
          recoveryScope, Optional.of(proof));
    }

    private synchronized ScheduledExecutorService timers() {
      if (closing.get() || ownerLost) throw new IllegalStateException("runtime timer owner has stopped");
      if (runtimeTimers == null) {
        ownedRuntimeTimers = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().daemon().name("m3-runtime-timer-", 0).factory());
        ownedRuntimeTimers.setRemoveOnCancelPolicy(true);
        ownedRuntimeTimers.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        runtimeTimers = ownedRuntimeTimers;
      }
      return runtimeTimers;
    }

    private void initialize(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
        RuntimeConfiguration.ResourceBudgets limits, BudgetManager budgets) throws BackendFailure {
      leaseEnabled = activation.m4LeaseApiEnabled();
      if (activation.m4LeaseApiEnabled()) timers();
      var account = budgets.admit(plan.source().tableGroupId(), recoveryScope, RECOVERY_MEMORY);
      var slot = account.tryAcquire(new BudgetManager.Work(0, 1, 0, 1, 0))
          .orElseThrow(() -> new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      var released = new CompletableFuture<Void>();
      try {
        recoveryScope.registerScopedCleanup(() -> startup.physicalProducersCompletion().whenComplete((ignored, failure) -> {
          try { slot.close(); released.complete(null); }
          catch (RuntimeException | Error cleanup) { released.completeExceptionally(cleanup); }
        }), released);
      } catch (RuntimeException | Error failure) {
        try { slot.close(); } catch (RuntimeException | Error cleanup) { if (failure != cleanup) failure.addSuppressed(cleanup); }
        throw failure;
      }
      Duration deadline = Duration.ofMillis(Math.min(limits.requestDeadlineMs(), 300_000));
      long queueBytes = Math.addExact(8192L, Math.multiplyExact(8L, activation.maxEtcdRequestBytes()));
      queue = new SerialMutationQueue(limits.maxQueuedOwnerMutations(), queueBytes, 1,
          LeaseBudgetProfile.RESERVED_OWNER_QUEUE_BYTES, deadline);
      handoff = new BoundedPublicationHandoff(1, 1, deadline);
      int queuedWorkers = (int) Math.min(1024L, Math.max(8L, (long) limits.maxConcurrentRequests() * 2));
      worker = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(queuedWorkers),
          Thread.ofPlatform().daemon().name("m3-backend-", 0).factory());
    }

    void trackOwner(CompletableFuture<M3OwnerLease> future) {
      ownerStarted = true;
      future.whenComplete((value, failure) -> {
        boolean stopRenewals;
        synchronized (this) {
          owner = value;
          stopRenewals = shutdownDeadlineExpired;
        }
        try {
          if (value != null) {
            if (stopRenewals) value.stopForShutdownDeadline();
            else if (closing.get()) value.stopNewClaims();
          }
        } catch (RuntimeException | Error cleanup) {
          recordShutdownFailure(cleanup);
        } finally {
          ownerResolved.complete(null);
        }
      });
    }

    private synchronized void recordShutdownFailure(Throwable failure) {
      shutdownFailure = merge(shutdownFailure, failure);
    }

    private void stopNewOwnerClaims() {
      M3OwnerLease current = owner;
      if (current != null) current.stopNewClaims();
    }

    void stopOwnerRenewalsAfterShutdownDeadline() {
      M3OwnerLease current;
      synchronized (this) {
        shutdownDeadlineExpired = true;
        current = owner;
      }
      if (current != null) current.stopForShutdownDeadline();
    }

    private void resolveNoOwnerIfUnstarted() {
      if (!ownerStarted) ownerResolved.complete(null);
    }

    synchronized void startExpiryWorker(LeaseExpiryWorker worker) {
      Objects.requireNonNull(worker, "worker");
      if (closing.get() || ownerLost || expiryWorker != null) {
        throw new IllegalStateException("Lease expiry worker cannot be installed now");
      }
      expiryWorker = worker;
      worker.start();
    }

    synchronized void installHistoryMaintenance(GcCheckpointWorker worker, PhysicalCompactionWaiter completion) {
      Objects.requireNonNull(worker, "worker");
      Objects.requireNonNull(completion, "completion");
      if (closing.get() || ownerLost || historyGcWorker != null || physicalCompletion != null) {
        throw new IllegalStateException("history GC cannot be installed now");
      }
      historyGcWorker = worker;
      physicalCompletion = completion;
      worker.start();
    }

    private void stopHistoryMaintenance() {
      Throwable failure = null;
      try { if (historyGcWorker != null) historyGcWorker.stop(); }
      catch (RuntimeException | Error problem) { failure = problem; }
      try { if (physicalCompletion != null) physicalCompletion.close(); }
      catch (RuntimeException | Error problem) { failure = merge(failure, problem); }
      if (failure != null) throw new java.util.concurrent.CompletionException(failure);
    }

    private CompletableFuture<Void> historyMaintenanceDrained() {
      return CompletableFuture.allOf(
          historyGcWorker == null ? CompletableFuture.completedFuture(null) : historyGcWorker.drained(),
          physicalCompletion == null ? CompletableFuture.completedFuture(null) : physicalCompletion.drained());
    }

    synchronized void installGcWorker(GcCheckpointWorker worker) {
      Objects.requireNonNull(worker, "worker");
      if (closing.get() || ownerLost || gcWorker != null) {
        throw new IllegalStateException("GC worker cannot be installed now");
      }
      gcWorker = worker;
      worker.start();
    }

    synchronized void installEventHistoryWorker(EventHistoryWorker worker) {
      Objects.requireNonNull(worker, "worker");
      if (closing.get() || ownerLost || eventHistoryWorker != null) {
        throw new IllegalStateException("event history worker cannot be installed now");
      }
      eventHistoryWorker = worker;
      try {
        worker.start();
      } catch (RuntimeException | Error failure) {
        eventHistoryWorker = null;
        throw failure;
      }
    }

    synchronized BudgetManager.Account eventTailerMemory(BudgetManager budgets, String tableGroup)
        throws BackendFailure {
      if (closing.get() || ownerLost || !leaseEnabled) {
        throw new BackendFailure(BackendFailure.Category.UNAVAILABLE);
      }
      if (eventTailerMemory == null) {
        eventTailerMemory = budgets.admitReserved(tableGroup, recoveryScope,
            LeaseBudgetProfile.EVENT_TAILER_MEMORY, LeaseBudgetProfile.EVENT_TAILER_READ_LIMITS);
      }
      return eventTailerMemory;
    }

    synchronized SharedEventTailer installEventTailer(SharedEventTailer candidate) {
      Objects.requireNonNull(candidate, "candidate");
      if (closing.get() || ownerLost || !leaseEnabled) {
        candidate.close();
        throw new java.util.concurrent.CompletionException(
            new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      if (eventTailer != null) {
        candidate.close();
        return eventTailer;
      }
      eventTailer = candidate;
      eventTailerReady.complete(candidate);
      return candidate;
    }

    synchronized Optional<SharedEventTailer> eventTailer() {
      return Optional.ofNullable(eventTailer);
    }

    synchronized boolean detachClosedEventTailer(SharedEventTailer expected) {
      Objects.requireNonNull(expected, "expected");
      if (closing.get() || ownerLost || eventTailer != expected || !expected.isClosed()) return false;
      eventTailer = null;
      eventTailerReady = new CompletableFuture<>();
      return true;
    }

    synchronized CompletableFuture<SharedEventTailer> eventTailerReady() {
      return eventTailerReady.copy();
    }

    CompletableFuture<Void> initialReadiness() {
      if (!leaseEnabled) return CompletableFuture.completedFuture(null);
      LeaseExpiryWorker current = expiryWorker;
      if (current == null) {
        return CompletableFuture.failedFuture(
            new IllegalStateException("Lease expiry worker was not installed"));
      }
      EventHistoryWorker history = eventHistoryWorker;
      if (history == null) {
        return CompletableFuture.failedFuture(
            new IllegalStateException("event history worker was not installed"));
      }
      CompletableFuture<Void> historyReady = history.initialReadiness();
      historyReady.whenComplete((ignored, failure) -> {
        if (failure != null) eventTailerReady.completeExceptionally(failure);
      });
      CompletableFuture<Void> tailerReady = eventTailerReady.thenCompose(tailer -> {
        if (tailer.isClosed()) {
          return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
        }
        // Installation happens inside a history cycle, before its cleanup and failure state settle.
        return history.readinessAfterCurrentCycle();
      });
      return CompletableFuture.allOf(current.initialReadiness(), historyReady, tailerReady);
    }

    private synchronized String readinessStatus() {
      LeaseExpiryWorker expiry = expiryWorker;
      EventHistoryWorker history = eventHistoryWorker;
      return "expiry=" + (expiry == null ? "missing" : futureState(expiry.initialReadiness())
          + ",ready=" + expiry.isReady() + ",clockHealthy=" + expiry.isClockHealthy()
          + ",worker=" + expiry.readinessStatus())
          + ",history=" + (history == null ? "missing" : futureState(history.initialReadiness())
              + ",ready=" + history.isReady() + ",state=" + history.state()
              + ",lastFailure=" + history.lastFailure()
              + ",failureOrigin=" + history.lastFailureOrigin())
          + ",eventTailer=" + futureState(eventTailerReady)
          + ",ownerLost=" + ownerLost
          + ",expiryStepPipeline=" + expiryStepPipeline;
    }

    void recordExpiryStepPipeline(String stage) {
      Objects.requireNonNull(stage, "stage");
      String safeStage = stage.length() <= 128 ? stage : stage.substring(0, 128);
      synchronized (expiryStepPipelineLock) {
        if (safeStage.equals("relay-control-read")) {
          expiryStepPipeline = safeStage;
          return;
        }
        String next = expiryStepPipeline.equals("not-started")
            ? safeStage : expiryStepPipeline + ">" + safeStage;
        if (next.length() > 768) {
          int start = next.indexOf('>', next.length() - 512);
          expiryStepPipeline = start >= 0 ? next.substring(start + 1) : safeStage;
        } else {
          expiryStepPipeline = next;
        }
      }
    }

    private static String futureState(CompletableFuture<?> future) {
      if (future.isCompletedExceptionally()) return "failed";
      return future.isDone() ? "ready" : "pending";
    }

    synchronized void ownerLost() {
      ownerLost = true;
      Throwable failure = null;
      // One failed stop must not leave another writer or a physical waiter active after fencing.
      for (Runnable stop : java.util.List.<Runnable>of(
          () -> { if (expiryWorker != null) expiryWorker.stop(); },
          () -> { if (eventHistoryWorker != null) eventHistoryWorker.stop(); },
          this::stopHistoryMaintenance,
          () -> { if (gcWorker != null) gcWorker.stop(); },
          () -> {
            if (eventTailer != null) eventTailer.close();
            else eventTailerReady.completeExceptionally(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
          },
          () -> { if (queue != null) queue.close(); })) {
        try { stop.run(); }
        catch (RuntimeException | Error problem) { failure = merge(failure, problem); }
      }
      if (failure != null) throw new java.util.concurrent.CompletionException(failure);
    }

    private boolean isReady() {
      M3OwnerLease current = owner;
      if (closing.get() || current == null || !current.isReady()) return false;
      LeaseExpiryWorker expiry = expiryWorker;
      if (!leaseEnabled) return true;
      EventHistoryWorker history = eventHistoryWorker;
      return expiry != null && expiry.isDataPathReady()
          && eventHistoryReady(eventPins != null, history, eventTailer);
    }

    void close() {
      synchronized (this) {
        if (!closing.compareAndSet(false, true)) return;
        try { stopNewOwnerClaims(); }
        catch (RuntimeException | Error failure) { shutdownFailure = merge(shutdownFailure, failure); }
        try {
          if (expiryWorker != null) expiryWorker.stop();
        } catch (RuntimeException | Error failure) {
          shutdownFailure = merge(shutdownFailure, failure);
        }
        try {
          if (eventHistoryWorker != null) eventHistoryWorker.stop();
        } catch (RuntimeException | Error failure) {
          shutdownFailure = merge(shutdownFailure, failure);
        }
        try { stopHistoryMaintenance(); }
        catch (RuntimeException | Error failure) { shutdownFailure = merge(shutdownFailure, failure); }
        try {
          if (gcWorker != null) gcWorker.stop();
        } catch (RuntimeException | Error failure) {
          shutdownFailure = merge(shutdownFailure, failure);
        }
        if (eventTailer == null) {
          eventTailerReady.completeExceptionally(new BackendFailure(BackendFailure.Category.CANCELLED));
        }
        try {
          if (queue != null) queue.close();
        } catch (RuntimeException | Error failure) {
          shutdownFailure = merge(shutdownFailure, failure);
        }
      }
      try {
        Thread.ofVirtual().name("m3-runtime-drain").start(this::drain);
      } catch (RuntimeException | Error failure) {
        shutdownFailure = merge(shutdownFailure, failure);
        drain();
        throw failure;
      }
    }

    private void drain() {
      DrainProgress progress = new DrainProgress(shutdownFailure);
      // A selected mutation may still transfer its outbound publication while it finishes.
      try {
        if (queue != null) queue.drained().join();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try {
        if (handoff != null) handoff.close();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try {
        if (handoff != null) handoff.drained().join();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try {
        if (expiryWorker != null) expiryWorker.drained().join();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try {
        if (eventHistoryWorker != null) eventHistoryWorker.drained().join();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try { historyMaintenanceDrained().join(); }
      catch (RuntimeException | Error problem) { progress.record(problem); }
      try {
        if (gcWorker != null) gcWorker.drained().join();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try {
        SharedEventTailer tailer = eventTailer;
        if (tailer != null) tailer.close();
      } catch (RuntimeException | Error problem) { progress.record(problem); }
      try { ownerResolved.join(); }
      catch (RuntimeException | Error problem) { progress.record(problem); }
      M3OwnerLease currentOwner = owner;
      if (currentOwner != null) {
        try { currentOwner.stopNewClaims(); }
        catch (RuntimeException | Error problem) { progress.record(problem); }
        try { currentOwner.close(); }
        catch (RuntimeException | Error problem) { progress.record(problem); }
        try { currentOwner.drained().join(); }
        catch (RuntimeException | Error problem) { progress.record(problem); }
      }
      if (owner != null) progress.await("owner timer", () ->
          owner.awaitTermination(Duration.ofSeconds(30)));
      if (queue != null) progress.await("mutation queue", () ->
          queue.awaitTermination(Duration.ofSeconds(30)));
      if (handoff != null) progress.await("publication handoff", () ->
          handoff.awaitTermination(Duration.ofSeconds(30)));
      if (worker != null) {
        if (!progress.attempt(worker::shutdown)) progress.attempt(worker::shutdownNow);
        progress.await("backend worker", () -> worker.awaitTermination(30, TimeUnit.SECONDS));
      }
      progress.attempt(() -> recoveryScope.closeAsync(CLEANUP));
      try { recoveryScope.cleanupCompletion().toCompletableFuture().join(); }
      catch (RuntimeException | Error problem) { progress.record(problem); }
      try { recoveryScope.physicalProducersCompletion().toCompletableFuture().join(); }
      catch (RuntimeException | Error problem) { progress.record(problem); }
      if (ownedRuntimeTimers != null) {
        if (!progress.attempt(ownedRuntimeTimers::shutdown)) {
          progress.attempt(ownedRuntimeTimers::shutdownNow);
        }
        progress.await("runtime timer", () ->
            ownedRuntimeTimers.awaitTermination(30, TimeUnit.SECONDS));
      }
      progress.record(shutdownFailure);
      progress.restoreInterrupt();
      if (progress.failure() == null) drained.complete(null);
      else drained.completeExceptionally(progress.failure());
    }

    CompletableFuture<Void> drained() { return drained.copy(); }

    @FunctionalInterface
    private interface TerminationWait { boolean await() throws InterruptedException; }

    private static final class DrainProgress {
      private Throwable failure;
      private boolean interrupted;

      private DrainProgress(Throwable failure) { this.failure = failure; }

      private void record(Throwable problem) { failure = merge(failure, problem); }

      private boolean attempt(Runnable cleanup) {
        try { cleanup.run(); }
        catch (RuntimeException | Error problem) {
          record(problem);
          return false;
        }
        return true;
      }

      private void await(String resource, TerminationWait wait) {
        boolean failureRecorded = false;
        while (true) {
          try {
            if (wait.await()) return;
          } catch (InterruptedException problem) {
            // Do not complete the drain while physical work may still use parent-owned resources.
            interrupted = true;
            if (!failureRecorded) {
              record(new IllegalStateException(resource + " termination wait was interrupted", problem));
              failureRecorded = true;
            }
          } catch (RuntimeException | Error problem) {
            if (!failureRecorded) {
              record(new IllegalStateException(resource + " termination wait failed", problem));
              failureRecorded = true;
            }
            try { TimeUnit.MILLISECONDS.sleep(100); }
            catch (InterruptedException interruptedWait) {
              interrupted = true;
              if (!failureRecorded) {
                record(new IllegalStateException(
                    resource + " termination retry was interrupted", interruptedWait));
                failureRecorded = true;
              }
            }
          }
        }
      }

      private Throwable failure() { return failure; }

      private void restoreInterrupt() {
        if (interrupted) Thread.currentThread().interrupt();
      }
    }

    private static Throwable merge(Throwable first, Throwable next) {
      if (next == null) return first;
      if (first == null) return next;
      if (first != next) first.addSuppressed(next);
      return first;
    }
  }
}
