package io.etcdhbase.server;

import static io.etcdhbase.spi.identity.BackendIdentityProvider.DEVELOPMENT_NO_AUTH_PROVIDER_ID;

import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.TableGroupInitializationPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.DevelopmentHBaseConfiguration;
import io.etcdhbase.admin.config.HBaseQuorum;
import io.etcdhbase.admin.config.InitializationConfiguration.AuthenticationMode;
import io.etcdhbase.admin.config.InitializationConfiguration.HBaseProfile;
import io.etcdhbase.core.auth.CredentialEnvelopeProtector;
import io.etcdhbase.core.auth.TargetAuthorizationBarriers;
import io.etcdhbase.core.auth.TargetConfigurationBarriers;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuthorizationBarrierInstaller;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.lease.LeaseTimeSource;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.scan.ScanScheduler;
import io.etcdhbase.grpc.service.KvService;
import io.etcdhbase.grpc.service.ClusterService;
import io.etcdhbase.grpc.service.LeaseService;
import io.etcdhbase.grpc.service.MaintenanceService;
import io.etcdhbase.grpc.service.WatchService;
import io.etcdhbase.grpc.service.AuthService;
import io.etcdhbase.hbase.api.HBaseAccessVerifier;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.api.HBaseCredentialAuthenticator;
import io.etcdhbase.hbase.connection.HBaseConnectionRouter;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.storage.AuthControlBinding;
import io.etcdhbase.hbase.storage.HBaseAuthSessionStore;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.commit.OwnerForwardingRuntime;
import io.etcdhbase.server.auth.AesGcmCredentialEnvelopeProtector;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.server.auth.AuthDeploymentRecoveryWorker;
import io.etcdhbase.server.auth.AuthConfigurationFingerprint;
import io.etcdhbase.server.auth.VersionedHBaseAuthenticator;
import io.etcdhbase.server.auth.CredentialKeyProvider;
import io.etcdhbase.server.auth.CredentialReferenceResolver;
import io.etcdhbase.server.auth.FileCredentialKeyProvider;
import io.etcdhbase.server.identity.HBaseProviderConstruction;
import io.etcdhbase.server.auth.ProviderSessionIdentityManager;
import io.etcdhbase.server.config.M3AuthenticationConfiguration;
import io.etcdhbase.server.config.M3AuthenticationConfiguration.AuthControl;
import io.etcdhbase.server.config.M3AuthenticationConfiguration.BackgroundIdentity;
import io.etcdhbase.server.config.M3AuthenticationConfiguration.ClientProfile;
import io.etcdhbase.server.config.M3AuthenticationConfiguration.CredentialSource;
import io.etcdhbase.server.config.M3RuntimeConfiguration.MemberAdvertisement;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.server.membership.OwnerIdentityAssertion;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Clock;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.security.access.Permission.Action;
import org.apache.hadoop.security.UserGroupInformation;

/** Owns one activated runtime group and every provider, route, and auth resource it depends on. */
final class M3RuntimeGroups implements AutoCloseable {
  private static final Executor CLEANUP = task -> Thread.ofVirtual().name("m3-group-cleanup").start(task);
  private final Map<String, ManagedGroup> groups;
  private final ScanScheduler scans;
  private final OwnerForwardingRuntime ownerForwarding;
  private final ScheduledThreadPoolExecutor leaseTimers;
  private final Map<String, ScheduledFuture<?>> memberRenewals;
  private final AtomicBoolean closing = new AtomicBoolean();
  private final CompletableFuture<Void> drained = new CompletableFuture<>();

  interface StartupListener {
    StartupListener NONE = new StartupListener() {
      @Override public void servicesReady(String group, M3TableGroupRuntime runtime,
          RuntimeLifecycle.RuntimeHealthSource healthSource) {}
      @Override public void groupReady(String group, M3TableGroupRuntime runtime) {}
      @Override public CompletionStage<Void> startupFailed(Throwable failure,
          RuntimeShutdownDeadline deadline) {
        return CompletableFuture.completedFuture(null);
      }
    };

    void servicesReady(String group, M3TableGroupRuntime runtime,
        RuntimeLifecycle.RuntimeHealthSource healthSource);
    void groupReady(String group, M3TableGroupRuntime runtime);
    default boolean collectCacheEvidence() { return false; }
    CompletionStage<Void> startupFailed(Throwable failure, RuntimeShutdownDeadline deadline);
  }

  static final class StartupRollback {
    private final StartupListener listener;
    private final int shutdownTimeoutMs;
    private final List<Runnable> ownerDeadlineStops = new ArrayList<>();
    private final Set<Runnable> invokedOwnerDeadlineStops =
        java.util.Collections.newSetFromMap(new IdentityHashMap<>());
    private CompletableFuture<Void> requests;
    private RuntimeShutdownDeadline deadline;
    private Throwable primaryFailure;
    private boolean ownerDeadlineExpired;

    StartupRollback(StartupListener listener) {
      this(listener, RuntimeServer.DEFAULT_SHUTDOWN_TIMEOUT_MS);
    }

    StartupRollback(StartupListener listener, int shutdownTimeoutMs) {
      this.listener = Objects.requireNonNull(listener, "listener");
      if (shutdownTimeoutMs < 0) throw new IllegalArgumentException("negative shutdown timeout");
      this.shutdownTimeoutMs = shutdownTimeoutMs;
    }

    CompletionStage<Void> begin(Throwable failure) {
      RuntimeShutdownDeadline activeDeadline;
      CompletableFuture<Void> activeRequests;
      boolean initialize = false;
      synchronized (this) {
        if (requests == null) {
          primaryFailure = Objects.requireNonNull(failure, "failure");
          deadline = RuntimeShutdownDeadline.afterMillis(shutdownTimeoutMs);
          activeDeadline = deadline;
          scheduleOwnerDeadlineStop(activeDeadline, failure);
          requests = new CompletableFuture<>();
          initialize = true;
        } else {
          activeDeadline = deadline;
        }
        activeRequests = requests;
      }
      if (initialize) {
        try {
          CompletionStage<Void> requestDrain = Objects.requireNonNull(
              listener.startupFailed(failure, activeDeadline));
          requestDrain.whenComplete((ignored, cleanup) -> {
            if (cleanup == null) activeRequests.complete(null);
            else activeRequests.completeExceptionally(unwrapCompletion(cleanup));
          });
        } catch (RuntimeException | Error cleanup) {
          if (cleanup != failure) failure.addSuppressed(cleanup);
        }
      }
      if (activeDeadline.isExpired()) stopOwnerRenewalsAfterShutdownDeadline(failure);
      return activeRequests;
    }

    synchronized RuntimeShutdownDeadline deadline() {
      if (deadline == null) throw new IllegalStateException("startup rollback has not begun");
      return deadline;
    }

    void registerOwnerDeadlineStop(Runnable stop) {
      Objects.requireNonNull(stop, "stop");
      Throwable primary;
      boolean invoke;
      synchronized (this) {
        ownerDeadlineStops.add(stop);
        invoke = ownerDeadlineExpired || deadline != null && deadline.isExpired();
        primary = primaryFailure;
        if (invoke) {
          ownerDeadlineExpired = true;
          invokedOwnerDeadlineStops.add(stop);
        }
      }
      if (invoke) attemptOwnerDeadlineStop(stop, primary);
    }

    void stopOwnerRenewalsAfterShutdownDeadline(Throwable failure) {
      List<Runnable> stops = new ArrayList<>();
      Throwable primary;
      synchronized (this) {
        if (primaryFailure == null) primaryFailure = failure;
        primary = primaryFailure;
        ownerDeadlineExpired = true;
        for (Runnable stop : ownerDeadlineStops) {
          if (invokedOwnerDeadlineStops.add(stop)) stops.add(stop);
        }
      }
      stops.forEach(stop -> attemptOwnerDeadlineStop(stop, primary));
    }

    private static void attemptOwnerDeadlineStop(Runnable stop, Throwable primary) {
      try { stop.run(); }
      catch (RuntimeException | Error cleanup) {
        if (primary != null && cleanup != primary) primary.addSuppressed(cleanup);
      }
    }

    private void scheduleOwnerDeadlineStop(RuntimeShutdownDeadline activeDeadline, Throwable failure) {
      CompletableFuture.delayedExecutor(activeDeadline.remainingNanos(), TimeUnit.NANOSECONDS)
          .execute(() -> stopOwnerRenewalsAfterShutdownDeadline(failure));
    }
  }

  /** Runs the owner-lease deadline action independently of the thread waiting for drain. */
  static final class ShutdownOwnerDeadlineStop {
    private boolean drainCompleted;
    private Throwable stopFailure;

    void schedule(RuntimeShutdownDeadline deadline, Runnable stop) {
      CompletableFuture.delayedExecutor(deadline.remainingNanos(), TimeUnit.NANOSECONDS)
          .execute(() -> stopUnlessDrained(stop));
    }

    private synchronized void stopUnlessDrained(Runnable stop) {
      if (drainCompleted) return;
      try { stop.run(); }
      catch (RuntimeException | Error failure) {
        stopFailure = appendFailure(stopFailure, failure);
      }
    }

    synchronized void complete(CompletableFuture<Void> drained, Throwable cleanupFailure) {
      if (drainCompleted) return;
      drainCompleted = true;
      Throwable failure = appendFailure(cleanupFailure, stopFailure);
      if (failure == null) drained.complete(null);
      else drained.completeExceptionally(failure);
    }
  }

  private M3RuntimeGroups(Map<String, ManagedGroup> groups, ScanScheduler scans,
      OwnerForwardingRuntime ownerForwarding, ScheduledThreadPoolExecutor leaseTimers,
      Map<String, ScheduledFuture<?>> memberRenewals) {
    this.groups = Map.copyOf(groups);
    this.scans = scans;
    this.ownerForwarding = ownerForwarding;
    this.leaseTimers = leaseTimers;
    this.memberRenewals = Map.copyOf(memberRenewals);
  }

  static M3RuntimeGroups open(RuntimeConfiguration configuration, M3RuntimeConfiguration activation)
      throws IOException {
    return openInternal(configuration, activation, Optional.empty(), Map.of(), StartupListener.NONE,
        discoverProviderFactories(configuration, activation));
  }

  static M3RuntimeGroups openWithLeaseTimeSource(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, LongFunction<LeaseTimeSource> leaseTimeSourceFactory)
      throws IOException {
    return openInternal(configuration, activation,
        Optional.of(Objects.requireNonNull(leaseTimeSourceFactory, "leaseTimeSourceFactory")),
        Map.of(), StartupListener.NONE, discoverProviderFactories(configuration, activation));
  }

  static M3RuntimeGroups openForRuntimeServer(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      Map<String, RequestMetrics> metricsByGroup, StartupListener startupListener) throws IOException {
    return openForRuntimeServer(configuration, activation, leaseTimeSourceFactory, metricsByGroup,
        startupListener, discoverProviderFactories(configuration, activation));
  }

  static M3RuntimeGroups openForRuntimeServer(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      Map<String, RequestMetrics> metricsByGroup, StartupListener startupListener,
      BackendIdentityProviderFactories providerFactories) throws IOException {
    Objects.requireNonNull(metricsByGroup, "metricsByGroup");
    return openInternal(configuration, activation, leaseTimeSourceFactory, metricsByGroup,
        Objects.requireNonNull(startupListener, "startupListener"), providerFactories);
  }

  private static M3RuntimeGroups openInternal(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      Map<String, RequestMetrics> metricsByGroup, StartupListener startupListener,
      BackendIdentityProviderFactories providerFactories) throws IOException {
    requireProductionLeaseCapabilities(configuration, activation);
    requireMemberAdvertisementCapabilities(configuration, activation);
    Map<String, OwnerIdentityAssertion.Claims> ownerIdentityClaims =
        loadOwnerIdentityClaims(configuration, activation);
    OwnerForwardingRuntime.RequestLimits ownerRequestLimits = activation.ownerForwarding() == null ? null
        : OwnerForwardingRuntime.requestLimits(activation.memoryBytes(), activation.maxEtcdRequestBytes(),
            configuration.resources().maxConcurrentRequests());
    long ownerTransportMemory = ownerRequestLimits == null ? 0 : ownerRequestLimits.reservedMemoryBytes();
    var budgets = M3RuntimeBudgets.create(configuration, activation, ownerTransportMemory);
    var scans = new ScanScheduler(budgets, Duration.ofMillis(configuration.resources().requestDeadlineMs()));
    ScheduledThreadPoolExecutor leaseTimers = activation.m4LeaseApiEnabled()
        || !activation.memberAdvertisements().isEmpty()
        ? leaseTimers() : null;
    Map<String, ManagedGroup> opened = new LinkedHashMap<>();
    Map<String, ScheduledFuture<?>> memberRenewals = new LinkedHashMap<>();
    OwnerForwardingRuntime ownerForwarding = null;
    var startupRollback = new StartupRollback(startupListener, activation.shutdownTimeoutMs());
    try {
      if (activation.ownerForwarding() != null) {
        ownerForwarding = new OwnerForwardingRuntime(ownerPeerId(activation, ownerIdentityClaims),
            activation.ownerForwarding(), ownerRequestLimits,
            configuration.resources().requestDeadlineMs(), activation.shutdownTimeoutMs());
      }
      for (String group : configuration.listeners().stream()
          .map(RuntimeConfiguration.Listener::tableGroupId).distinct().toList()) {
        var source = TableGroupPlanFactory.create(configuration.initialization(), group, null);
        var plan = M3TableGroupPlan.from(source);
        RequestMetrics metrics = metricsByGroup.get(group);
        if (metrics == null) metrics = new RequestMetrics();
        MemberAdvertisement advertisement = activation.memberAdvertisements().stream()
            .filter(candidate -> candidate.tableGroupId().equals(group)).findFirst().orElse(null);
        OwnerIdentityAssertion.Claims ownerIdentity = ownerIdentityClaims.get(group);
        ManagedGroup managed = openGroup(plan, configuration, activation, budgets, scans,
            leaseTimeSourceFactory, ownerForwarding, leaseTimers,
            metrics, startupListener, startupRollback, advertisement, ownerIdentity, providerFactories);
        try {
          opened.put(group, managed);
        } catch (RuntimeException | Error failure) {
          var requestsDrained = startupRollback.begin(failure);
          managed.resources().stopRecovery();
          try { managed.runtime().stopNewOwnerClaims(); }
          catch (RuntimeException | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
          }
          try { managed.runtime().close(); }
          catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
          awaitCleanup(closeAfter(managed.runtime().drained(), managed.resources(), requestsDrained),
              startupRollback.deadline(), failure);
          if (startupRollback.deadline().isExpired()) {
            startupRollback.stopOwnerRenewalsAfterShutdownDeadline(failure);
          }
          throw failure;
        }
        if (ownerForwarding == null) {
          startupListener.groupReady(group, managed.runtime());
          publishMemberAdvertisement(managed, activation.startupTimeoutMs());
          scheduleMemberRenewal(group, managed, advertisement, configuration, leaseTimers,
              memberRenewals);
        }
      }
      var authRecovery = CompletableFuture.allOf(opened.values().stream()
          .map(value -> value.resources().initialRecoveryReadiness())
          .toArray(CompletableFuture[]::new));
      authRecovery.get(activation.startupTimeoutMs(), TimeUnit.MILLISECONDS);
      if (opened.values().stream().anyMatch(value -> !value.resources().recoveryReady())) {
        throw new IllegalStateException("authentication recovery lost readiness during startup");
      }
      if (ownerForwarding != null) ownerForwarding.start();
      if (ownerForwarding != null) {
        for (var entry : opened.entrySet()) {
          String group = entry.getKey();
          ManagedGroup managed = entry.getValue();
          startupListener.groupReady(group, managed.runtime());
          publishMemberAdvertisement(managed, activation.startupTimeoutMs());
          MemberAdvertisement advertisement = activation.memberAdvertisements().stream()
              .filter(candidate -> candidate.tableGroupId().equals(group)).findFirst().orElse(null);
          scheduleMemberRenewal(group, managed, advertisement, configuration, leaseTimers,
              memberRenewals);
        }
      }
      return new M3RuntimeGroups(opened, scans, ownerForwarding, leaseTimers, memberRenewals);
    } catch (Exception | Error failure) {
      var requestsDrained = startupRollback.begin(failure);
      RuntimeShutdownDeadline rollbackDeadline = startupRollback.deadline();
      var rollback = new M3RuntimeGroups(opened, scans, ownerForwarding, leaseTimers, memberRenewals);
      try { rollback.stopBackgroundTaskClaiming(); }
      catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
      try { rollback.withdrawMemberAdvertisements(rollbackDeadline); }
      catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
      try { rollback.closeAfterRequests(requestsDrained, rollbackDeadline); }
      catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
      awaitCleanup(rollback.drained, rollbackDeadline, failure);
      if (rollbackDeadline.isExpired()) {
        startupRollback.stopOwnerRenewalsAfterShutdownDeadline(failure);
      }
      if (failure instanceof Error fatal) throw fatal;
      if (failure instanceof RuntimeException invalid) throw invalid;
      if (failure instanceof IOException io) throw io;
      throw new IOException("M3 table-group activation failed", failure);
    }
  }

  /** Discovers and checks all selected factories before RuntimeServer binds any listener. */
  static BackendIdentityProviderFactories discoverProviderFactories(
      RuntimeConfiguration configuration, M3RuntimeConfiguration activation) {
    BackendIdentityProviderFactories factories = BackendIdentityProviderFactories.discover();
    requireProviderFactories(configuration, activation, factories);
    return factories;
  }

  static void requireProviderFactories(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, BackendIdentityProviderFactories factories) {
    Map<String, Set<Capability>> requirements = new LinkedHashMap<>();
    for (String group : configuration.listeners().stream()
        .map(RuntimeConfiguration.Listener::tableGroupId).distinct().toList()) {
      TableGroupInitializationPlan source = TableGroupPlanFactory.create(
          configuration.initialization(), group, null);
      if (source.hbaseProfile().authenticationMode() == AuthenticationMode.DEV_NO_AUTH) {
        mergeCapabilities(requirements, source.identityProviderId(), Set.of(
            Capability.AUTHENTICATE, Capability.BORROW, Capability.RETIRE,
            Capability.CLOSE, Capability.DRAIN, Capability.CONNECTION_FACTORY));
        continue;
      }
      M3AuthenticationConfiguration auth = configuration.authentication();
      if (auth == null) {
        throw new IllegalArgumentException("secure identity activation is not configured");
      }
      M3AuthenticationConfiguration.validateAgainst(auth, configuration);
      var endpoint = auth.endpointBindings().stream()
          .filter(binding -> binding.tableGroupId().equals(group)).findFirst()
          .orElseThrow(() -> new IllegalArgumentException("secure endpoint identity binding is missing"));
      var background = auth.backgroundIdentities().stream()
          .filter(binding -> binding.tableGroupId().equals(group)).findFirst()
          .orElseThrow(() -> new IllegalArgumentException("secure background identity is missing"));
      mergeCapabilities(requirements, endpoint.providerId(), roleCapabilities(false, true));
      mergeCapabilities(requirements, background.providerId(), roleCapabilities(
          background.identity().source() != CredentialSource.CREDENTIAL_REFERENCE,
          activation.memberAdvertisements().stream()
              .anyMatch(advertisement -> advertisement.tableGroupId().equals(group))));
      mergeCapabilities(requirements, auth.authControl().providerId(), roleCapabilities(
          auth.authControl().identity().source() != CredentialSource.CREDENTIAL_REFERENCE, false));
    }
    requirements.forEach(factories::require);
  }

  private static void mergeCapabilities(Map<String, Set<Capability>> requirements,
      String providerId, Set<Capability> capabilities) {
    Set<Capability> previous = requirements.get(providerId);
    if (previous == null) {
      requirements.put(providerId, capabilities);
      return;
    }
    java.util.EnumSet<Capability> merged = java.util.EnumSet.copyOf(previous);
    merged.addAll(capabilities);
    requirements.put(providerId, Set.copyOf(merged));
  }

  private static Set<Capability> identityProviderCapabilities() {
    return Set.of(Capability.AUTHENTICATE, Capability.BORROW, Capability.RETIRE,
        Capability.CLOSE, Capability.DRAIN, Capability.CONNECTION_FACTORY);
  }

  static Set<Capability> roleCapabilities(boolean trusted, boolean currentAccess) {
    var required = java.util.EnumSet.copyOf(identityProviderCapabilities());
    if (trusted) required.add(Capability.TRUSTED_AUTHENTICATION);
    if (currentAccess) required.add(Capability.CURRENT_ACCESS_VERIFICATION);
    return Set.copyOf(required);
  }

  private static void requireMemberAdvertisementCapabilities(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation) {
    if (activation.memberAdvertisements().isEmpty()) return;
    M3AuthenticationConfiguration auth = configuration.authentication();
    if (auth == null) {
      throw new IllegalArgumentException("member advertisements require trusted M5 authentication");
    }
    M3AuthenticationConfiguration.validateAgainst(auth, configuration);
    Set<String> activeGroups = configuration.listeners().stream()
        .map(RuntimeConfiguration.Listener::tableGroupId)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
    for (MemberAdvertisement advertisement : activation.memberAdvertisements()) {
      String group = advertisement.tableGroupId();
      if (!activeGroups.contains(group)) {
        throw new IllegalArgumentException("member advertisement references an inactive table group");
      }
      var background = auth.backgroundIdentities().stream()
          .filter(candidate -> candidate.tableGroupId().equals(group)).findFirst()
          .orElseThrow(() -> new IllegalArgumentException(
              "member advertisement requires a configured background identity"));
      if (!background.allowedTableGroupIds().equals(List.of(group))) {
        throw new IllegalArgumentException(
            "member advertisement background identity must be isolated to its table group");
      }
      ClientProfile client = clientProfile(auth, background.clientProfileId());
      if (client.backendIdentityDomain() == null) {
        throw new IllegalArgumentException(
            "member advertisement requires a configured backend identity domain");
      }
    }
  }

  private static Map<String, OwnerIdentityAssertion.Claims> loadOwnerIdentityClaims(
      RuntimeConfiguration configuration, M3RuntimeConfiguration activation) {
    if (activation.ownerForwarding() == null || activation.ownerForwarding().identity() == null) {
      return Map.of();
    }
    var settings = activation.ownerForwarding().identity();
    String podUid = System.getenv(settings.podUidEnvironmentVariable());
    String podAddress = System.getenv(settings.podAddressEnvironmentVariable());
    if (podUid == null || podUid.isBlank() || podAddress == null || podAddress.isBlank()) {
      throw new IllegalStateException("signed owner identity requires Pod UID and Pod IP environment values");
    }
    var claimsByGroup = new HashMap<String, OwnerIdentityAssertion.Claims>();
    OwnerIdentityAssertion.Claims localIdentity = null;
    for (MemberAdvertisement advertisement : activation.memberAdvertisements()) {
      if (!advertisement.identityFromAssertion()) {
        throw new IllegalArgumentException("signed owner identity cannot use a static member advertisement");
      }
      Path assertionFile = Path.of(settings.assertionDirectory())
          .resolve(advertisement.tableGroupId() + ".assertion");
      OwnerIdentityAssertion.Claims claims = OwnerIdentityAssertion.load(assertionFile,
          Path.of(settings.issuerPublicKeyFile()), podUid, podAddress,
          Path.of(activation.ownerForwarding().certificateFile()));
      if (!claims.tableGroupId().equals(advertisement.tableGroupId())) {
        throw new SecurityException("signed owner identity belongs to another table group");
      }
      if (claims.endpoint().getPort() != activation.ownerForwarding().port()) {
        throw new SecurityException("signed owner endpoint port differs from the local mTLS listener");
      }
      if (localIdentity != null && (!localIdentity.instanceId().equals(claims.instanceId())
          || !localIdentity.ownerRoute().equals(claims.ownerRoute()))) {
        throw new SecurityException("signed owner assertions disagree on Pod identity");
      }
      localIdentity = claims;
      if (claimsByGroup.putIfAbsent(advertisement.tableGroupId(), claims) != null) {
        throw new IllegalArgumentException("signed owner identity table groups must be unique");
      }
    }
    Set<String> activeGroups = configuration.listeners().stream()
        .map(RuntimeConfiguration.Listener::tableGroupId)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
    if (!claimsByGroup.keySet().equals(activeGroups)) {
      throw new IllegalArgumentException("signed owner identity must cover every active table group");
    }
    return Map.copyOf(claimsByGroup);
  }

  private static String ownerPeerId(M3RuntimeConfiguration activation,
      Map<String, OwnerIdentityAssertion.Claims> claimsByGroup) {
    if (claimsByGroup.isEmpty()) return activation.ownerInstanceId();
    return claimsByGroup.values().iterator().next().instanceId();
  }

  /** Check static prerequisites before opening any production Lease resources. */
  static void requireProductionLeaseCapabilities(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation) {
    if (!activation.m4LeaseApiEnabled()
        || activation.activationProfile() != M3RuntimeConfiguration.ActivationProfile.PRODUCTION) return;
    var auth = configuration.authentication();
    if (auth == null) throw new M3RuntimeConfiguration.LeaseActivationUnavailable();
    M3AuthenticationConfiguration.validateAgainst(auth, configuration);
    for (var listener : configuration.listeners()) {
      var endpoint = auth.endpointBindings().stream()
          .filter(candidate -> candidate.tableGroupId().equals(listener.tableGroupId()))
          .findFirst().orElseThrow(M3RuntimeConfiguration.LeaseActivationUnavailable::new);
      var client = clientProfile(auth, endpoint.clientProfileId());
      if (client.backendIdentityDomain() == null || client.credentialVersions().isEmpty()) {
        throw new M3RuntimeConfiguration.LeaseActivationUnavailable();
      }
      var background = auth.backgroundIdentities().stream()
          .filter(candidate -> candidate.tableGroupId().equals(listener.tableGroupId()))
          .findFirst().orElseThrow(M3RuntimeConfiguration.LeaseActivationUnavailable::new);
      if (!background.allowedTableGroupIds().equals(List.of(listener.tableGroupId()))) {
        throw new M3RuntimeConfiguration.LeaseActivationUnavailable();
      }
    }
  }

  private static ManagedGroup openGroup(M3TableGroupPlan plan, RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, BudgetManager budgets, ScanScheduler scans,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding, ScheduledThreadPoolExecutor leaseTimers,
      RequestMetrics metrics, StartupListener startupListener, StartupRollback startupRollback,
      MemberAdvertisement advertisement, OwnerIdentityAssertion.Claims ownerIdentity,
      BackendIdentityProviderFactories providerFactories) throws Exception {
    var resources = new GroupResources();
    boolean providerCloseDeferred = false;
    try {
      M3TableGroupRuntime runtime;
      try (var startup = RequestScope.withTimeout(Duration.ofMillis(activation.startupTimeoutMs()))) {
        IdentityActivation identity = activateIdentity(plan, configuration, activation, startup,
            resources, providerFactories);
        Optional<LongFunction<DeploymentMemberConfiguration>> memberConfiguration =
            advertisement == null ? Optional.empty() : Optional.of(clusterId ->
                deploymentMemberConfiguration(plan, configuration, advertisement, clusterId,
                    ownerIdentity));
        runtime = startRuntime(plan, configuration, activation, budgets, scans,
            identity.connections(), identity.identity(), identity.backendProvider(),
            memberConfiguration, startup, leaseTimeSourceFactory,
            ownerForwarding, leaseTimers, identity.sessionFactory(), identity.authControlFingerprint(),
            metrics, ready -> notifyServicesReady(plan, activation, resources, startupListener, ready),
            startupListener.collectCacheEvidence());
        startupRollback.registerOwnerDeadlineStop(runtime::stopOwnerRenewalsAfterShutdownDeadline);
      } catch (M3TableGroupRuntime.StartupException failure) {
        var requestsDrained = startupRollback.begin(failure);
        startupRollback.registerOwnerDeadlineStop(failure::stopOwnerRenewalsAfterShutdownDeadline);
        providerCloseDeferred = true;
        resources.stopRecovery();
        RuntimeShutdownDeadline deadline = startupRollback.deadline();
        awaitCleanup(closeAfter(failure.cleanup(), resources, requestsDrained), deadline, failure);
        if (deadline.isExpired()) startupRollback.stopOwnerRenewalsAfterShutdownDeadline(failure);
        throw failure;
      } catch (Error fatal) {
        var requestsDrained = startupRollback.begin(fatal);
        resources.stopRecovery();
        providerCloseDeferred = awaitFatalStartupCleanup(fatal, resources,
            requestsDrained, startupRollback);
        throw fatal;
      }
      try {
        resources.awaitRecoveryReady(activation.startupTimeoutMs());
        if (resources.sessionIdentities != null) {
          runtime.metrics().bindIdentityConnections(resources.sessionIdentities::connectionStats);
        }
        return new ManagedGroup(runtime, resources);
      } catch (RuntimeException | Error failure) {
        providerCloseDeferred = true;
        resources.stopRecovery();
        closeRuntimeAfterDrain(runtime, resources, startupRollback.begin(failure),
            startupRollback.deadline(), startupRollback, failure);
        throw failure;
      }
    } catch (Exception | Error failure) {
      if (!providerCloseDeferred) {
        CompletionStage<Void> requestsDrained = startupRollback.begin(failure);
        RuntimeShutdownDeadline deadline = startupRollback.deadline();
        try { resources.stopRecovery(); }
        catch (RuntimeException | Error cleanup) {
          if (cleanup != failure) failure.addSuppressed(cleanup);
        }
        CompletionStage<Void> rejectedProviderDrain =
            failure instanceof BackendIdentityProviderFactories.RejectedProviderException rejected
                ? rejected.cleanup() : CompletableFuture.completedFuture(null);
        awaitCleanup(closeAfterRejectedProvider(rejectedProviderDrain, resources, requestsDrained),
            deadline, failure);
        if (deadline.isExpired()) startupRollback.stopOwnerRenewalsAfterShutdownDeadline(failure);
      }
      if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
      throw failure;
    }
  }

  private static void notifyServicesReady(M3TableGroupPlan plan, M3RuntimeConfiguration activation,
      GroupResources resources, StartupListener listener, M3TableGroupRuntime runtime) {
    resources.startRecovery(activation.startupTimeoutMs());
    awaitAuthRecovery(resources, activation.startupTimeoutMs());
    listener.servicesReady(plan.source().tableGroupId(), runtime,
        () -> runtimeHealth(resources, runtime));
  }

  private static RuntimeLifecycle.RuntimeHealth runtimeHealth(
      GroupResources resources, M3TableGroupRuntime runtime) {
    boolean authenticationReady = resources.recoveryReady();
    return new RuntimeLifecycle.RuntimeHealth(authenticationReady,
        authenticationReady && runtime.isDataPathReady());
  }

  private static void awaitAuthRecovery(GroupResources resources, int timeoutMs) {
    try {
      resources.initialRecoveryReadiness().get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new java.util.concurrent.CompletionException(interrupted);
    } catch (ExecutionException | java.util.concurrent.TimeoutException failure) {
      throw new java.util.concurrent.CompletionException(failure);
    }
    resources.awaitRecoveryReady(timeoutMs);
  }

  private static void awaitRecoveryCycle(AuthDeploymentRecoveryWorker recovery, long remainingNanos) {
    try {
      recovery.nextCycleCompletion().get(remainingNanos, TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new java.util.concurrent.CompletionException(interrupted);
    } catch (ExecutionException | java.util.concurrent.TimeoutException failure) {
      throw new java.util.concurrent.CompletionException(failure);
    }
  }

  private static IdentityActivation activateIdentity(M3TableGroupPlan plan,
      RuntimeConfiguration configuration, M3RuntimeConfiguration activation,
      RequestScope startup, GroupResources resources,
      BackendIdentityProviderFactories providerFactories) throws Exception {
    TableGroupInitializationPlan source = plan.source();
    if (source.hbaseProfile().authenticationMode() == AuthenticationMode.DEV_NO_AUTH) {
      if (!source.identityProviderId().equals(DEVELOPMENT_NO_AUTH_PROVIDER_ID)) {
        throw new IllegalArgumentException("development identity provider binding is invalid");
      }
      BackendIdentityProvider provider = createDevelopmentProvider(source, activation, providerFactories);
      resources.backendProvider = provider;
      return new IdentityActivation(hbaseConnections(provider),
          authenticate(provider, source, activation), provider, null,
          Optional.empty());
    }

    M3AuthenticationConfiguration auth = configuration.authentication();
    if (auth == null) throw new IllegalArgumentException("secure identity activation is not configured");
    SecureBusinessIdentity business = activateSecureBusinessIdentity(
        plan, configuration, activation, auth, resources, providerFactories);
    var endpoint = auth.endpointBindings().stream()
        .filter(binding -> binding.tableGroupId().equals(source.tableGroupId())).findFirst().orElseThrow();
    String identityDomain = clientProfile(auth, endpoint.clientProfileId()).backendIdentityDomain();
    if (identityDomain == null) {
      throw new IllegalArgumentException("secure endpoint backend identity domain is required");
    }
    OpenedAuthControl control = openAuthControl(configuration, activation, auth, startup,
        resources, providerFactories);
    CredentialEnvelopeProtector protector = createCredentialProtector(auth, resources);
    M3TableGroupRuntime.AuthSessionFactory sessionFactory = (clusterId, commitControl) -> {
      ByteKey dataset = datasetDigest(source.fingerprint(), auth.trustDomain(), clusterId);
      return createAuthSessions(control.store(), protector, business.identities(), auth, business.scope(),
          business.endpointProviderId(), identityDomain, dataset, commitControl, resources);
    };
    return new IdentityActivation(business.router(), business.serviceIdentity(),
        resources.backendProvider, sessionFactory,
        Optional.of(control.fingerprint()));
  }

  static AuthSessionService createAuthSessions(HBaseAuthSessionStore store,
      CredentialEnvelopeProtector protector, io.etcdhbase.server.auth.SessionIdentityManager identities,
      M3AuthenticationConfiguration auth, AuthenticationScope scope, String providerId,
      String identityDomain, ByteKey dataset, CommitControlStore commitControl, GroupResources resources) {
    ByteKey fingerprint = AuthConfigurationFingerprint.compute(auth, scope, dataset);
    var installer = new AuthorizationBarrierInstaller(commitControl);
    var group = scope.tableGroupId();
    var revocationBarriers = new TargetAuthorizationBarriers(store, auth.trustDomain(), Map.of(group,
        new TargetAuthorizationBarriers.Group(providerId, scope, dataset, installer)));
    var configurationBarriers = new TargetConfigurationBarriers(Map.of(group,
        new TargetConfigurationBarriers.Group(dataset, installer)));
    var sessions = new AuthSessionService(store, protector, identities, auth.trustDomain(), providerId,
        scope, dataset, Duration.ofMillis(auth.sessionTtlMillis()), auth.sessionSlots(), Clock.systemUTC(),
        new SecureRandom(), store, revocationBarriers, identityDomain, fingerprint, Set.of(group),
        configurationBarriers);
    resources.configureAuthSessionService(sessions);
    resources.configureRecovery(sessions::resumePendingDeploymentRevocation);
    return sessions;
  }

  private static SecureBusinessIdentity activateSecureBusinessIdentity(M3TableGroupPlan plan,
      RuntimeConfiguration configuration, M3RuntimeConfiguration activation,
      M3AuthenticationConfiguration auth, GroupResources resources,
      BackendIdentityProviderFactories providerFactories) throws Exception {
    TableGroupInitializationPlan source = plan.source();
    String group = source.tableGroupId();
    var scope = new AuthenticationScope(group, source.hbaseProfile().id());
    var endpoint = auth.endpointBindings().stream()
        .filter(binding -> binding.tableGroupId().equals(group)).findFirst()
        .orElseThrow(() -> new IllegalArgumentException("secure endpoint identity binding is missing"));
    BackgroundIdentity background = auth.backgroundIdentities().stream()
        .filter(binding -> binding.tableGroupId().equals(group)).findFirst()
        .orElseThrow(() -> new IllegalArgumentException("secure background identity is missing"));
    if (!background.allowedTableGroupIds().equals(List.of(group))) {
      throw new IllegalArgumentException("background identity must be isolated to one table group");
    }

    List<HBaseAccessVerifiers.TableAccess> dataAccess = dataTableAccess(plan);
    ClientProfile backgroundClient = clientProfile(auth, background.clientProfileId());
    BackendIdentityProvider backend = createSecureProvider(configuration, backgroundClient,
        background.providerId(), scope, dataAccess, activation, providerFactories, false,
        auth.secretDirectory(), roleCapabilities(
            background.identity().source() != CredentialSource.CREDENTIAL_REFERENCE,
            activation.memberAdvertisements().stream()
                .anyMatch(advertisement -> advertisement.tableGroupId().equals(group))));
    resources.backendProvider = backend;
    AuthorizedBackendIdentity serviceIdentity = activateConfiguredIdentity(backend,
        background.identity(), auth.secretDirectory(), scope, activation);

    HBaseConnectionRouter router = new HBaseConnectionRouter(hbaseConnections(backend));
    resources.router = router;
    ClientProfile endpointClient = clientProfile(auth, endpoint.clientProfileId());
    var endpointProviders = secureProviderFactory(configuration, endpointClient, endpoint.providerId(),
        scope, dataAccess, activation, providerFactories, true, auth.secretDirectory(),
        roleCapabilities(false, true));
    ProviderSessionIdentityManager identities = new ProviderSessionIdentityManager(
        endpointProviders, router, scope, endpoint.providerId(), auth.maximumIdentityContainers(),
        Math.min(16, auth.maximumIdentityContainers()));
    resources.sessionIdentities = identities;
    return new SecureBusinessIdentity(router, serviceIdentity, identities, scope,
        endpoint.providerId());
  }

  static HBaseAuthSessionStore openAuthControlStore(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, M3AuthenticationConfiguration auth, RequestScope startup,
      GroupResources resources) throws Exception {
    return openAuthControl(configuration, activation, auth, startup, resources,
        discoverProviderFactories(configuration, activation)).store();
  }

  private static OpenedAuthControl openAuthControl(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, M3AuthenticationConfiguration auth, RequestScope startup,
      GroupResources resources, BackendIdentityProviderFactories providerFactories) throws Exception {
    AuthControl configuredControl = auth.authControl();
    HBaseProfile controlProfile = hbaseProfile(configuration, configuredControl.hbaseProfileId());
    ClientProfile controlClient = clientProfile(auth, configuredControl.clientProfileId());
    var controlScope = new AuthenticationScope("auth-control", configuredControl.hbaseProfileId());
    var saltConfiguration = configuration.saltProfiles().stream()
        .filter(profile -> profile.id().equals(configuredControl.saltProfileId())).findFirst()
        .orElseThrow(() -> new IllegalArgumentException("auth-control salt profile is missing"));
    var salt = new SaltProfile(saltConfiguration.strategyId(), saltConfiguration.encodingVersion(),
        saltConfiguration.bucketCount(), saltConfiguration.saltWidthBytes());
    var binding = new AuthControlBinding(
        TableName.valueOf(controlProfile.namespace(), configuredControl.tableName()),
        auth.trustDomain(), new HashSaltStrategy(salt));
    var controlAccess = List.of(new HBaseAccessVerifiers.TableAccess(binding.table(),
        Set.of(Action.READ, Action.WRITE, Action.ADMIN)));
    BackendIdentityProvider controlProvider = createSecureProvider(configuration,
        controlClient, configuredControl.providerId(), controlScope, controlAccess, activation,
        providerFactories, false, auth.secretDirectory(), roleCapabilities(
            configuredControl.identity().source() != CredentialSource.CREDENTIAL_REFERENCE, false));
    resources.authControlProvider = controlProvider;
    AuthorizedBackendIdentity controlIdentity = activateConfiguredIdentity(controlProvider,
        configuredControl.identity(), auth.secretDirectory(), controlScope, activation);
    HBaseAuthSessionStore store = HBaseAuthSessionStore.open(hbaseConnections(controlProvider), controlIdentity,
        binding, startup).get(activation.startupTimeoutMs(), TimeUnit.MILLISECONDS);
    return new OpenedAuthControl(store, BootstrapAuthControlContext.authControlBindingFingerprint(
        binding, controlIdentity.providerId(), controlIdentity.scope()));
  }

  private static CredentialEnvelopeProtector createCredentialProtector(
      M3AuthenticationConfiguration auth, GroupResources resources) {
    Map<String, Path> keyFiles = new LinkedHashMap<>();
    for (var key : auth.credentialKeyRing().keys()) {
      keyFiles.put(key.keyId(), CredentialReferenceResolver.resolvePrivateSecretFile(
          key.secretReference(), auth.secretDirectory()));
    }
    CredentialKeyProvider keys = new FileCredentialKeyProvider(
        auth.credentialKeyRing().activeKeyId(), keyFiles);
    resources.configureCredentialKeyProvider(keys);
    for (var key : auth.credentialKeyRing().keys()) {
      byte[] material = keys.keyBytes(key.keyId());
      try {
        if (material.length != FileCredentialKeyProvider.KEY_BYTES) {
          throw new IllegalArgumentException("credential encryption key has an invalid size");
        }
      } finally {
        java.util.Arrays.fill(material, (byte) 0);
      }
    }
    return new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
  }

  private static BackendIdentityProvider createDevelopmentProvider(
      TableGroupInitializationPlan source, M3RuntimeConfiguration activation,
      BackendIdentityProviderFactories providerFactories) {
    var scope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
    var timeout = Duration.ofMillis(Math.min(activation.startupTimeoutMs(), 300_000));
    var construction = new HBaseProviderConstruction(
        DevelopmentHBaseConfiguration.create(source.hbaseProfile()),
        HBaseAuthenticators.simpleDevelopment(),
        (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
        1, 1, timeout);
    return createIdentityProvider(providerFactories, source.identityProviderId(), scope, construction,
        Map.of("hbase.profile", source.hbaseProfile().id(), "authentication.mode", "DEV_NO_AUTH"),
        identityProviderCapabilities());
  }

  private static AuthorizedBackendIdentity authenticate(BackendIdentityProvider provider,
      TableGroupInitializationPlan source, M3RuntimeConfiguration activation) throws Exception {
    var scope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
    String principal = UserGroupInformation.getCurrentUser().getShortUserName();
    try (var credentials = new BackendCredentials(principal, new char[0])) {
      return provider.authenticate(credentials, scope).toCompletableFuture()
          .get(activation.startupTimeoutMs(), TimeUnit.MILLISECONDS);
    }
  }

  private static M3TableGroupRuntime startRuntime(M3TableGroupPlan plan,
      RuntimeConfiguration configuration, M3RuntimeConfiguration activation,
      BudgetManager budgets, ScanScheduler scans, HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity, BackendIdentityProvider memberAuthorizer,
      Optional<LongFunction<DeploymentMemberConfiguration>> memberConfiguration,
      RequestScope startup,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      OwnerForwardingRuntime ownerForwarding, ScheduledThreadPoolExecutor leaseTimers,
      M3TableGroupRuntime.AuthSessionFactory authSessionFactory,
      Optional<String> authControlFingerprint, RequestMetrics metrics,
      Consumer<M3TableGroupRuntime> servicesReady, boolean cacheEvidence) throws Exception {
    if (authSessionFactory != null) {
      if (leaseTimeSourceFactory.isPresent()) {
        throw new IllegalArgumentException("authenticated M4 test clock activation is not configured");
      }
    }
    return M3TableGroupRuntime.openDuringRuntimeStartup(plan, activation, configuration.resources(),
        connections, identity, memberAuthorizer, memberConfiguration, budgets, scans, startup,
        leaseTimeSourceFactory,
        ownerForwarding, leaseTimers, authSessionFactory, metrics, servicesReady,
        authControlFingerprint, cacheEvidence);
  }

  private static DeploymentMemberConfiguration deploymentMemberConfiguration(
      M3TableGroupPlan plan, RuntimeConfiguration configuration,
      MemberAdvertisement advertisement, long clusterId,
      OwnerIdentityAssertion.Claims ownerIdentity) {
    M3AuthenticationConfiguration auth = Objects.requireNonNull(configuration.authentication(),
        "member advertisement authentication");
    BackgroundIdentity background = auth.backgroundIdentities().stream()
        .filter(candidate -> candidate.tableGroupId().equals(advertisement.tableGroupId()))
        .findFirst().orElseThrow();
    ClientProfile client = clientProfile(auth, background.clientProfileId());
    String identityDomain = Objects.requireNonNull(client.backendIdentityDomain(),
        "member advertisement backend identity domain");
    long memberId;
    long incarnation;
    String instanceId;
    Optional<io.etcdhbase.core.membership.DeploymentBinding.OwnerRoute> ownerRoute = Optional.empty();
    if (advertisement.identityFromAssertion()) {
      if (ownerIdentity == null || !ownerIdentity.tableGroupId().equals(advertisement.tableGroupId())
          || !ownerIdentity.trustDomain().equals(auth.trustDomain())) {
        throw new SecurityException("signed owner identity does not match the trusted table group");
      }
      memberId = ownerIdentity.memberId();
      incarnation = ownerIdentity.incarnation();
      instanceId = ownerIdentity.instanceId();
      ownerRoute = Optional.of(ownerIdentity.ownerRoute());
    } else {
      memberId = advertisement.memberIdBits();
      incarnation = advertisement.incarnation();
      instanceId = advertisement.instanceId();
    }
    return new DeploymentMemberConfiguration(auth.trustDomain(), advertisement.tableGroupId(),
        memberId, incarnation, background.providerId(),
        identityDomain, plan.source().hbaseProfile().id(),
        datasetDigest(plan.source().fingerprint(), auth.trustDomain(), clusterId),
        deploymentInstanceDigest(instanceId), Set.copyOf(advertisement.permissions()),
        advertisement.clientUrls().stream().map(java.net.URI::create).toList(),
        ownerRoute, advertisement.bindingTtlMillis(),
        ownerIdentity == null ? Long.MAX_VALUE : ownerIdentity.expiresAtEpochMillis());
  }

  private static ByteKey deploymentInstanceDigest(String instanceId) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update("etcd-hbase/m5/deployment-instance/v1".getBytes(StandardCharsets.US_ASCII));
      updateDigestField(digest, instanceId.getBytes(StandardCharsets.UTF_8));
      return ByteKey.copyOf(digest.digest());
    } catch (NoSuchAlgorithmException impossible) {
      throw new AssertionError("the JDK must provide SHA-256", impossible);
    }
  }

  private static BackendIdentityProvider createSecureProvider(
      RuntimeConfiguration runtime, ClientProfile client, String providerId,
      AuthenticationScope scope, List<HBaseAccessVerifiers.TableAccess> access,
      M3RuntimeConfiguration activation, BackendIdentityProviderFactories providerFactories,
      boolean userCredentials, String secretDirectory, Set<Capability> required) {
    return secureProviderFactory(runtime, client, providerId, scope, access, activation,
        providerFactories, userCredentials, secretDirectory, required).get();
  }

  private static Supplier<BackendIdentityProvider> secureProviderFactory(
      RuntimeConfiguration runtime, ClientProfile client, String providerId,
      AuthenticationScope scope, List<HBaseAccessVerifiers.TableAccess> access,
      M3RuntimeConfiguration activation, BackendIdentityProviderFactories providerFactories,
      boolean userCredentials, String secretDirectory, Set<Capability> required) {
    HBaseProfile profile = hbaseProfile(runtime, client.hbaseProfileId());
    if (profile.authenticationMode() != AuthenticationMode.CREDENTIAL_REFERENCE) {
      throw new IllegalArgumentException("secure client profile does not select a credentialed backend");
    }
    Configuration configuration = secureHBaseConfiguration(profile, client);
    // Providers isolate user sessions. They can share discovery metadata for the same profile.
    HBaseCredentialAuthenticator backendAuthenticator = authenticator(client, configuration);
    HBaseCredentialAuthenticator authenticator =
        userCredentials && !client.credentialVersions().isEmpty()
            ? new VersionedHBaseAuthenticator(backendAuthenticator,
                client.credentialVersions(), secretDirectory, System.getenv())
            : backendAuthenticator;
    HBaseAccessVerifier permissions = HBaseAccessVerifiers.tablePermissions(access);
    HBaseAccessVerifier verifiedAccess = (connection, requestedScope) ->
        permissions.verify(connection, requestedScope).thenCompose(ignored -> {
          if (client.clusterId() == null) return CompletableFuture.completedFuture(null);
          return connection.getAdmin().getClusterMetrics(
              EnumSet.of(ClusterMetrics.Option.CLUSTER_ID)).thenCompose(metrics -> {
                if (!client.clusterId().equals(metrics.getClusterId())) {
                  return CompletableFuture.<Void>failedFuture(new BackendIdentityException(
                      BackendIdentityException.Reason.INSUFFICIENT_PERMISSION));
                }
                return CompletableFuture.completedFuture(null);
              });
        });
    var timeout = Duration.ofMillis(Math.min(activation.startupTimeoutMs(), 300_000));
    var construction = new HBaseProviderConstruction(
        configuration, authenticator, verifiedAccess, 1, 1,
        userCredentials ? Math.min(runtime.resources().maxConcurrentRequests(), 32) : 1, timeout);
    var settings = secureProviderConfiguration(client);
    return () -> createIdentityProvider(providerFactories, providerId, scope, construction,
        settings, required);
  }

  private static Map<String, String> secureProviderConfiguration(ClientProfile client) {
    Map<String, String> settings = new LinkedHashMap<>();
    settings.put("hbase.profile", client.hbaseProfileId());
    settings.put("authenticator.id", client.authenticatorId());
    settings.put("hbase.site.file", client.hbaseSiteFile());
    if (client.clusterId() != null) settings.put("hbase.cluster.id", client.clusterId());
    return Map.copyOf(settings);
  }

  private static BackendIdentityProvider createIdentityProvider(
      BackendIdentityProviderFactories providerFactories, String providerId,
      AuthenticationScope scope, HBaseProviderConstruction construction,
      Map<String, String> settings, Set<Capability> required) {
    BackendIdentityProvider provider = providerFactories.create(providerId, scope, settings,
        Map.of(HBaseProviderConstruction.class, construction), required);
    if (provider instanceof HBaseConnectionFactory) return provider;
    try {
      provider.close();
    } catch (RuntimeException | Error cleanup) {
      IllegalStateException failure = new IllegalStateException(
          "backend identity provider lacks HBase connection support: " + providerId);
      failure.addSuppressed(cleanup);
      throw failure;
    }
    throw new IllegalStateException(
        "backend identity provider lacks HBase connection support: " + providerId);
  }

  private static HBaseConnectionFactory hbaseConnections(BackendIdentityProvider provider) {
    if (provider instanceof HBaseConnectionFactory connections) return connections;
    throw new IllegalStateException("backend identity provider lacks HBase connection support: "
        + provider.providerId());
  }

  private static Configuration secureHBaseConfiguration(HBaseProfile profile,
      ClientProfile client) {
    Path siteFile = Path.of(client.hbaseSiteFile());
    if (!Files.isRegularFile(siteFile) || !Files.isReadable(siteFile)) {
      throw new IllegalArgumentException("configured secure HBase client configuration is unavailable");
    }
    Configuration configuration = HBaseConfiguration.create();
    configuration.addResource(new org.apache.hadoop.fs.Path(siteFile.toUri()));
    String quorum = HBaseQuorum.connectionString(profile);
    configuration.set("hbase.zookeeper.quorum", quorum);
    configuration.set("hbase.client.zookeeper.quorum", quorum);
    configuration.setInt("hbase.zookeeper.property.clientPort", profile.clientPort());
    configuration.setInt("hbase.client.zookeeper.property.clientPort", profile.clientPort());
    configuration.set("hbase.client.registry.impl",
        "org.apache.hadoop.hbase.client.ZKConnectionRegistry");
    configuration.setBoolean(HBaseCredentialAuthenticator.SIMPLE_FALLBACK, false);
    return configuration;
  }

  private static HBaseCredentialAuthenticator authenticator(ClientProfile client,
      Configuration configuration) {
    return switch (client.authenticatorId()) {
      case "kerberos-password" -> HBaseAuthenticators.kerberosPassword();
      case "delegation-token" -> HBaseAuthenticators.delegationToken(client.clusterId(), configuration);
      case "digest-password" -> HBaseAuthenticators.digestPassword(client.clusterId(), configuration);
      default -> throw new IllegalArgumentException("configured HBase authenticator is unavailable");
    };
  }

  private static AuthorizedBackendIdentity activateConfiguredIdentity(
      BackendIdentityProvider provider,
      M3AuthenticationConfiguration.IdentityCredential identity,
      String secretDirectory, AuthenticationScope scope,
      M3RuntimeConfiguration activation) throws Exception {
    return switch (identity.source()) {
      case CREDENTIAL_REFERENCE -> {
        try (var credentials = CredentialReferenceResolver.resolveIdentity(identity,
            secretDirectory, System.getenv())) {
          yield provider.authenticate(credentials, scope).toCompletableFuture()
              .get(activation.startupTimeoutMs(), TimeUnit.MILLISECONDS);
        }
      }
      case KERBEROS_KEYTAB -> {
        Path keytab = CredentialReferenceResolver.resolvePrivateSecretFile(
            identity.credentialReference(), secretDirectory);
        yield provider.authenticateTrusted(() -> KerberosUserContext.fromKeytab(
            identity.principal(), keytab), scope).toCompletableFuture()
            .get(activation.startupTimeoutMs(), TimeUnit.MILLISECONDS);
      }
      case KERBEROS_TICKET_CACHE -> {
        Path ticketCache = CredentialReferenceResolver.resolvePrivateSecretFile(
            identity.credentialReference(), secretDirectory);
        yield provider.authenticateTrusted(() -> KerberosUserContext.fromTicketCache(
            identity.principal(), ticketCache), scope).toCompletableFuture()
            .get(activation.startupTimeoutMs(), TimeUnit.MILLISECONDS);
      }
    };
  }

  private static List<HBaseAccessVerifiers.TableAccess> dataTableAccess(M3TableGroupPlan plan) {
    var tables = new java.util.LinkedHashSet<TableName>();
    tables.add(plan.system().table());
    tables.add(plan.primary().table());
    plan.current().ifPresent(current -> tables.add(current.table()));
    return tables.stream().map(table -> new HBaseAccessVerifiers.TableAccess(table,
        Set.of(Action.READ, Action.WRITE))).toList();
  }

  private static HBaseProfile hbaseProfile(RuntimeConfiguration configuration, String profileId) {
    return configuration.hbaseProfiles().stream()
        .filter(profile -> profile.id().equals(profileId)).findFirst()
        .orElseThrow(() -> new IllegalArgumentException("configured HBase profile is missing"));
  }

  private static ClientProfile clientProfile(M3AuthenticationConfiguration authentication,
      String profileId) {
    return authentication.clientProfiles().stream()
        .filter(profile -> profile.id().equals(profileId)).findFirst()
        .orElseThrow(() -> new IllegalArgumentException("configured secure client profile is missing"));
  }

  static ByteKey datasetDigest(String planFingerprint, String trustDomain,
      long clusterId) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update("etcd-hbase/m5/auth-dataset/v1".getBytes(StandardCharsets.US_ASCII));
      updateDigestField(digest, trustDomain.getBytes(StandardCharsets.UTF_8));
      updateDigestField(digest, planFingerprint.getBytes(StandardCharsets.US_ASCII));
      digest.update(ByteBuffer.allocate(Long.BYTES).putLong(clusterId).array());
      return ByteKey.copyOf(digest.digest());
    } catch (NoSuchAlgorithmException impossible) {
      throw new AssertionError("the JDK must provide SHA-256", impossible);
    }
  }

  private static void updateDigestField(MessageDigest digest, byte[] value) {
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
    digest.update(value);
  }

  private static ScheduledThreadPoolExecutor leaseTimers() {
    var timers = new ScheduledThreadPoolExecutor(1,
        Thread.ofPlatform().daemon().name("m3-runtime-timer-", 0).factory());
    timers.setRemoveOnCancelPolicy(true);
    timers.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    return timers;
  }

  private static boolean awaitFatalStartupCleanup(Error fatal, GroupResources resources,
      CompletionStage<Void> requestsDrained, StartupRollback startupRollback) {
    for (Throwable suppressed : fatal.getSuppressed()) {
      if (suppressed instanceof M3TableGroupRuntime.StartupCleanup cleanup) {
        startupRollback.registerOwnerDeadlineStop(cleanup::stopOwnerRenewalsAfterShutdownDeadline);
        RuntimeShutdownDeadline deadline = startupRollback.deadline();
        awaitCleanup(closeAfter(cleanup.cleanup(), resources, requestsDrained), deadline, fatal);
        if (deadline.isExpired()) startupRollback.stopOwnerRenewalsAfterShutdownDeadline(fatal);
        return true;
      }
    }
    return false;
  }

  private static void closeRuntimeAfterDrain(M3TableGroupRuntime runtime,
      GroupResources resources, CompletionStage<Void> requestsDrained, RuntimeShutdownDeadline deadline,
      StartupRollback startupRollback, Throwable failure) {
    resources.stopRecovery();
    try { runtime.stopNewOwnerClaims(); }
    catch (RuntimeException | Error cleanup) {
      if (cleanup != failure) failure.addSuppressed(cleanup);
    }
    try { runtime.close(); }
    catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
    awaitCleanup(closeAfter(runtime.drained(), resources, requestsDrained), deadline, failure);
    if (deadline.isExpired()) startupRollback.stopOwnerRenewalsAfterShutdownDeadline(failure);
  }

  KvService service(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime().kvService();
  }

  LeaseService leaseService(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime().leaseService();
  }

  WatchService watchService(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime().watchService();
  }

  AuthService authService(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime().authService();
  }

  ClusterService clusterService(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime().clusterService();
  }

  MaintenanceService maintenanceService(String group) {
    return runtime(group).maintenanceService();
  }

  RequestMetrics metrics(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime().metrics();
  }

  M3TableGroupRuntime runtime(String group) {
    ManagedGroup managed = groups.get(group);
    if (managed == null || closing.get()) throw new IllegalArgumentException("table group is not active");
    return managed.runtime();
  }

  boolean isReady() {
    return !closing.get() && !groups.isEmpty() && groups.values().stream()
        .allMatch(value -> value.runtime().isReady() && value.resources().recoveryReady());
  }

  CompletableFuture<Void> drained() { return drained.copy(); }

  /** Stops background recovery and prevents standby owner claims after the propagation window. */
  void stopBackgroundTaskClaiming() {
    Throwable failure = null;
    for (ManagedGroup group : groups.values()) {
      try { group.resources().stopRecovery(); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
      try { group.runtime().stopNewOwnerClaims(); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    }
    throwCleanupFailure("background task shutdown failed", failure);
  }

  /** Stops durable owner lease renewals once the process-wide shutdown budget expires. */
  void stopOwnerRenewalsAfterShutdownDeadline() {
    Throwable failure = null;
    for (ManagedGroup group : groups.values()) {
      try { group.runtime().stopOwnerRenewalsAfterShutdownDeadline(); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    }
    throwCleanupFailure("owner lease shutdown after deadline failed", failure);
  }

  /** Revokes configured member ads while their storage and identity providers remain available. */
  void withdrawMemberAdvertisements(int timeoutMs) {
    if (timeoutMs < 1) throw new IllegalArgumentException("member withdrawal timeout must be positive");
    withdrawMemberAdvertisements(RuntimeShutdownDeadline.afterMillis(timeoutMs));
  }

  /** Revokes member ads under the process-wide shutdown deadline. */
  void withdrawMemberAdvertisements(RuntimeShutdownDeadline deadline) {
    Objects.requireNonNull(deadline, "deadline");
    memberRenewals.values().forEach(renewal -> renewal.cancel(false));
    List<CompletableFuture<Void>> renewalStops = groups.values().stream()
        .filter(group -> group.runtime().hasMemberAdvertisement())
        .map(group -> group.resources().stopMemberRenewals()).toList();
    List<RequestScope> scopes = new ArrayList<>();
    List<CompletableFuture<Void>> operations = new ArrayList<>();
    Throwable failure = startMemberRevocationsAfterRenewalsStop(renewalStops, deadline,
        () -> startMemberAdvertisementRevocations(deadline, scopes, operations));
    if (operations.isEmpty() && failure == null) return;

    CompletableFuture<Void> settled = CompletableFuture.allOf(operations.stream()
        .map(operation -> operation.handle((ignored, problem) -> null))
        .toArray(CompletableFuture[]::new));
    try {
      settled.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      failure = appendFailure(failure, new IllegalStateException(
          "member advertisement withdrawal was interrupted", interrupted));
    } catch (java.util.concurrent.TimeoutException timeout) {
      failure = appendFailure(failure, new IllegalStateException(
          "member advertisement withdrawal exceeded its shutdown budget", timeout));
    } catch (ExecutionException unexpected) {
      failure = appendFailure(failure, new IllegalStateException(
          "member advertisement withdrawal could not settle", unexpected));
    }
    for (CompletableFuture<Void> operation : operations) {
      if (!operation.isCompletedExceptionally()) continue;
      try { operation.join(); }
      catch (RuntimeException | Error failed) {
        Throwable cause = failed instanceof java.util.concurrent.CompletionException
            && failed.getCause() != null ? failed.getCause() : failed;
        failure = appendFailure(failure, cause);
      }
    }

    List<CompletableFuture<Void>> lifecycleDrains = new ArrayList<>(renewalStops);
    for (ManagedGroup group : groups.values()) {
      if (group.runtime().hasMemberAdvertisement()) {
        lifecycleDrains.add(group.resources().memberLifecycleDrained());
      }
    }
    try {
      CompletableFuture.allOf(lifecycleDrains.toArray(CompletableFuture[]::new))
          .get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      failure = appendFailure(failure, new IllegalStateException(
          "member advertisement cleanup was interrupted", interrupted));
    } catch (java.util.concurrent.TimeoutException timeout) {
      failure = appendFailure(failure, new IllegalStateException(
          "member advertisement cleanup exceeded its shutdown budget", timeout));
    } catch (ExecutionException unexpected) {
      failure = appendFailure(failure, new IllegalStateException(
          "member advertisement cleanup could not drain", unexpected));
    }
    if (failure != null) {
      scopes.forEach(scope -> scope.cancelAsync(CLEANUP));
      groups.values().forEach(group -> group.resources().cancelMemberLifecycleWork());
    }
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof RuntimeException problem) throw problem;
    if (failure != null) throw new IllegalStateException("member advertisement withdrawal failed", failure);
  }

  private Throwable startMemberAdvertisementRevocations(RuntimeShutdownDeadline deadline,
      List<RequestScope> scopes, List<CompletableFuture<Void>> operations) {
    Throwable failure = null;
    for (ManagedGroup group : groups.values()) {
      if (!group.runtime().hasMemberAdvertisement()) continue;
      if (deadline.isExpired()) {
        failure = appendFailure(failure, new IllegalStateException(
            "member advertisement withdrawal reached the shared shutdown deadline before "
                + "every durable revocation could start"));
        break;
      }
      RequestScope scope = deadline.newRequestScope();
      scopes.add(scope);
      CompletableFuture<Void> operation;
      try {
        operation = group.runtime().revokeMemberAdvertisement(scope).toCompletableFuture();
      } catch (RuntimeException | Error startFailure) {
        operation = CompletableFuture.failedFuture(startFailure);
      }
      operation.whenComplete((ignored, problem) -> scope.closeAsync(CLEANUP));
      operations.add(operation);
      try {
        group.resources().trackMemberLifecycle(operation, scope);
      } catch (RuntimeException | Error trackingFailure) {
        scope.cancelAsync(CLEANUP);
        failure = appendFailure(failure, trackingFailure);
      }
    }
    return failure;
  }

  /** Starts durable member revocations only after in-flight renewal cleanup has drained. */
  static Throwable startMemberRevocationsAfterRenewalsStop(
      List<CompletableFuture<Void>> renewalStops, RuntimeShutdownDeadline deadline,
      Supplier<Throwable> startRevocations) {
    Objects.requireNonNull(renewalStops, "renewalStops");
    Objects.requireNonNull(deadline, "deadline");
    Objects.requireNonNull(startRevocations, "startRevocations");
    try {
      CompletableFuture.allOf(renewalStops.toArray(CompletableFuture[]::new))
          .get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return new IllegalStateException(
          "member advertisement renewal drain was interrupted before withdrawal", interrupted);
    } catch (java.util.concurrent.TimeoutException timeout) {
      return new IllegalStateException(
          "member advertisement renewal drain exceeded its shared shutdown deadline", timeout);
    } catch (ExecutionException unexpected) {
      return new IllegalStateException(
          "member advertisement renewal drain could not settle before withdrawal", unexpected);
    }
    return startRevocations.get();
  }

  @Override public void close() {
    closeAfterRequests(CompletableFuture.completedFuture(null),
        RuntimeShutdownDeadline.afterMillis(RuntimeServer.DEFAULT_SHUTDOWN_TIMEOUT_MS));
  }

  void closeAfterRequests(CompletionStage<Void> requestsDrained) {
    closeAfterRequests(requestsDrained,
        RuntimeShutdownDeadline.afterMillis(RuntimeServer.DEFAULT_SHUTDOWN_TIMEOUT_MS));
  }

  void closeAfterRequests(CompletionStage<Void> requestsDrained, RuntimeShutdownDeadline deadline) {
    Objects.requireNonNull(requestsDrained, "requestsDrained");
    Objects.requireNonNull(deadline, "deadline");
    if (!closing.compareAndSet(false, true)) return;
    var ownerDeadlineStop = new ShutdownOwnerDeadlineStop();
    ownerDeadlineStop.schedule(deadline, this::stopOwnerRenewalsAfterShutdownDeadline);
    memberRenewals.values().forEach(renewal -> renewal.cancel(false));
    List<CompletableFuture<Void>> cleanup = new ArrayList<>();
    for (ManagedGroup group : groups.values()) {
      attemptCleanup(cleanup, group.resources()::stopMemberRenewals);
      attemptCleanup(cleanup, group.resources()::stopRecovery);
      attemptCleanup(cleanup, group.runtime()::stopNewOwnerClaims);
      attemptCleanup(cleanup, group.runtime()::close);
    }
    attemptCleanup(cleanup, scans::close);
    var scansDrained = scans.termination().toCompletableFuture();
    cleanup.add(scansDrained);
    var runtimesDrained = CompletableFuture.allOf(groups.values().stream()
        .map(group -> group.runtime().drained())
        .toArray(CompletableFuture[]::new));
    if (ownerForwarding != null) {
      cleanup.add(closeWhenDrained(runtimesDrained, scansDrained, requestsDrained,
          () -> ownerForwarding.close(deadline)));
    }
    if (leaseTimers != null) {
      cleanup.add(closeWhenDrained(runtimesDrained, scansDrained, requestsDrained,
          () -> closeLeaseTimers(leaseTimers, deadline)));
    }
    for (ManagedGroup group : groups.values()) {
      var workDrained = CompletableFuture.allOf(requestsDrained.toCompletableFuture(),
          group.resources().recoveryDrained(), group.resources().stopMemberRenewals(),
          group.resources().memberLifecycleDrained());
      cleanup.add(closeResourcesAfter(List.of(group.runtime().drained(), scansDrained, workDrained),
          group.resources()));
    }
    closeAfterSettled(cleanup, () -> {}).whenComplete((ignored, failure) ->
        ownerDeadlineStop.complete(drained,
            failure == null ? null : unwrapCompletion(failure)));
  }

  static CompletableFuture<Void> closeWhenDrained(CompletionStage<Void> runtime,
      CompletionStage<Void> scans, CompletionStage<Void> requests, Runnable close) {
    return closeAfterSettled(List.of(runtime, scans, requests), close);
  }

  private static CompletableFuture<Void> closeAfterSettled(
      List<? extends CompletionStage<?>> completions, Runnable close) {
    List<CompletableFuture<?>> futures = new ArrayList<>(completions.size());
    for (CompletionStage<?> completion : completions) {
      futures.add(completion.toCompletableFuture());
    }
    CompletableFuture<Void> settled = CompletableFuture.allOf(futures.stream()
        .map(future -> future.handle((ignored, failure) -> null))
        .toArray(CompletableFuture[]::new));
    return settled.thenRunAsync(() -> {
      Throwable failure = null;
      for (CompletableFuture<?> future : futures) {
        failure = appendFailure(failure, completionFailure(future));
      }
      try { close.run(); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
      throwCleanupFailure("runtime cleanup failed", failure);
    }, CLEANUP);
  }

  private static Throwable completionFailure(CompletableFuture<?> future) {
    try {
      future.join();
      return null;
    } catch (RuntimeException | Error failure) {
      return unwrapCompletion(failure);
    }
  }

  private static void closeLeaseTimers(ScheduledThreadPoolExecutor timers,
      RuntimeShutdownDeadline deadline) {
    timers.shutdown();
    try {
      if (!timers.awaitTermination(deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
        throw new IllegalStateException(
            "M3 runtime timers did not terminate before the shared shutdown deadline");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("M3 runtime timer shutdown interrupted", interrupted);
    }
  }

  static CompletableFuture<Void> closeAfter(CompletionStage<Void> completion,
      GroupResources resources, CompletionStage<Void> requestsDrained) {
    return closeResourcesAfter(List.of(completion, resources.recoveryDrained(), requestsDrained,
        resources.stopMemberRenewals(), resources.memberLifecycleDrained()), resources);
  }

  static CompletableFuture<Void> closeAfterRejectedProvider(CompletionStage<Void> rejected,
      GroupResources resources, CompletionStage<Void> requestsDrained) {
    var resourcesClosed = closeAfter(CompletableFuture.completedFuture(null), resources, requestsDrained);
    return closeAfterSettled(List.of(rejected, resourcesClosed), () -> {});
  }

  private static CompletableFuture<Void> closeResourcesAfter(
      List<? extends CompletionStage<?>> prerequisites, GroupResources resources) {
    var closed = closeAfterSettled(prerequisites, resources::close);
    return closed.handle((ignored, failure) -> failure).thenCompose(failure -> {
      CompletionStage<Void> initial = failure == null ? CompletableFuture.completedFuture(null)
          : CompletableFuture.failedFuture(unwrapCompletion(failure));
      return closeAfterSettled(List.of(initial, resources.providerDrained()), () -> {});
    });
  }

  private static void renewMemberAdvertisement(ManagedGroup group, int timeoutMs) {
    if (!group.renewalInFlight().compareAndSet(false, true)) return;
    if (!group.resources().beginMemberRenewal()) {
      group.renewalInFlight().set(false);
      return;
    }
    RequestScope scope = RequestScope.withTimeout(Duration.ofMillis(timeoutMs));
    CompletableFuture<Void> operation;
    try {
      operation = group.runtime().renewMemberAdvertisement(scope).toCompletableFuture();
    } catch (RuntimeException | Error failure) {
      operation = CompletableFuture.failedFuture(failure);
    }
    operation.whenComplete((ignored, failure) -> scope.closeAsync(CLEANUP));
    try {
      group.resources().trackMemberRenewal(operation, scope)
          .whenComplete((ignored, failure) -> group.renewalInFlight().set(false));
    } catch (RuntimeException | Error failure) {
      scope.cancelAsync(CLEANUP);
      group.resources().finishUntrackedMemberRenewal();
      group.renewalInFlight().set(false);
    }
  }

  private static void publishMemberAdvertisement(ManagedGroup group, int timeoutMs)
      throws Exception {
    if (!group.runtime().hasMemberAdvertisement()) return;
    RequestScope scope = RequestScope.withTimeout(Duration.ofMillis(timeoutMs));
    CompletableFuture<Void> operation;
    try {
      operation = group.runtime().publishMemberAdvertisement(scope).toCompletableFuture();
    } catch (RuntimeException | Error failure) {
      operation = CompletableFuture.failedFuture(failure);
    }
    operation.whenComplete((ignored, failure) -> scope.closeAsync(CLEANUP));
    CompletableFuture<Void> drainedWork = group.resources().trackMemberLifecycle(operation, scope);
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    Throwable failure = null;
    try {
      operation.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      scope.cancelAsync(CLEANUP);
      Thread.currentThread().interrupt();
      failure = interrupted;
    } catch (java.util.concurrent.TimeoutException timeout) {
      scope.cancelAsync(CLEANUP);
      failure = timeout;
    } catch (ExecutionException failed) {
      failure = failed.getCause() == null ? failed : failed.getCause();
    }
    try {
      drainedWork.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      scope.cancelAsync(CLEANUP);
      Thread.currentThread().interrupt();
      failure = appendFailure(failure, interrupted);
    } catch (java.util.concurrent.TimeoutException timeout) {
      scope.cancelAsync(CLEANUP);
      failure = appendFailure(failure, timeout);
    } catch (ExecutionException failed) {
      failure = appendFailure(failure, failed.getCause() == null ? failed : failed.getCause());
    }
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof Exception problem) throw problem;
    if (failure != null) throw new IllegalStateException("member advertisement publication failed", failure);
  }

  private static void scheduleMemberRenewal(String group, ManagedGroup managed,
      MemberAdvertisement advertisement, RuntimeConfiguration configuration,
      ScheduledThreadPoolExecutor timers, Map<String, ScheduledFuture<?>> renewals) {
    if (advertisement == null) return;
    long renewalMillis = Math.max(1, advertisement.bindingTtlMillis() / 3);
    ScheduledFuture<?> renewal = Objects.requireNonNull(timers,
        "member advertisement timer").scheduleWithFixedDelay(
            () -> renewMemberAdvertisement(managed, (int) Math.max(1,
                Math.min(configuration.resources().requestDeadlineMs(), renewalMillis))),
            renewalMillis, renewalMillis, TimeUnit.MILLISECONDS);
    renewals.put(group, renewal);
  }

  private static Throwable appendFailure(Throwable failure, Throwable additional) {
    if (additional == null) return failure;
    if (failure == null) return additional;
    if (failure != additional) failure.addSuppressed(additional);
    return failure;
  }

  private static Throwable unwrapCompletion(Throwable failure) {
    Throwable current = failure;
    while (current instanceof CompletionException && current.getCause() != null) {
      current = current.getCause();
    }
    return current;
  }

  private static void throwCleanupFailure(String message, Throwable failure) {
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof RuntimeException problem) throw problem;
    if (failure != null) throw new CompletionException(message, failure);
  }

  private static void attemptCleanup(List<CompletableFuture<Void>> failures, Runnable cleanup) {
    try { cleanup.run(); }
    catch (RuntimeException | Error failure) { failures.add(CompletableFuture.failedFuture(failure)); }
  }

  private static void awaitCleanup(CompletableFuture<Void> cleanup, int timeoutMs, Throwable primary) {
    try {
      cleanup.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (Exception failure) {
      if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
      if (failure != primary) primary.addSuppressed(failure);
    }
  }

  static void awaitCleanup(CompletableFuture<Void> cleanup,
      RuntimeShutdownDeadline deadline, Throwable primary) {
    try {
      cleanup.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
    } catch (Exception failure) {
      if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
      if (failure != primary) primary.addSuppressed(failure);
    }
  }

  private record ManagedGroup(M3TableGroupRuntime runtime, GroupResources resources,
      AtomicBoolean renewalInFlight) {
    private ManagedGroup(M3TableGroupRuntime runtime, GroupResources resources) {
      this(runtime, resources, new AtomicBoolean());
    }
  }

  private record IdentityActivation(HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity,
      BackendIdentityProvider backendProvider,
      M3TableGroupRuntime.AuthSessionFactory sessionFactory,
      Optional<String> authControlFingerprint) {}

  private record OpenedAuthControl(HBaseAuthSessionStore store, String fingerprint) {}

  private record SecureBusinessIdentity(HBaseConnectionRouter router,
      AuthorizedBackendIdentity serviceIdentity, ProviderSessionIdentityManager identities,
      AuthenticationScope scope, String endpointProviderId) {}

  static final class GroupResources implements AutoCloseable {
    private static final int MAX_RETAINED_MEMBER_LIFECYCLE_FAILURES = 16;
    private BackendIdentityProvider backendProvider;
    private BackendIdentityProvider authControlProvider;
    private ProviderSessionIdentityManager sessionIdentities;
    private HBaseConnectionRouter router;
    private CredentialKeyProvider credentialKeys;
    private AuthSessionService authSessionService;
    private Function<RequestScope, CompletionStage<Void>> recoveryCycle;
    private AuthDeploymentRecoveryWorker recovery;
    private final List<CompletableFuture<Void>> memberLifecycleWork = new ArrayList<>();
    private final Map<CompletableFuture<Void>, RequestScope> memberLifecycleScopes =
        new IdentityHashMap<>();
    private Throwable memberLifecycleFailure;
    private int retainedMemberLifecycleFailures;
    private long omittedMemberLifecycleFailures;
    private boolean memberRenewalsStopping;
    private int activeMemberRenewals;
    private CompletableFuture<Void> memberRenewalsDrained;
    private boolean closed;
    private final List<CompletionStage<?>> providerDrains = new ArrayList<>();

    void configureAuthSessionService(AuthSessionService service) {
      if (authSessionService != null || closed) {
        throw new IllegalStateException("authentication session service already configured or closed");
      }
      authSessionService = Objects.requireNonNull(service, "service");
    }

    void configureCredentialKeyProvider(CredentialKeyProvider provider) {
      if (credentialKeys != null || closed) {
        throw new IllegalStateException("credential key provider already configured or closed");
      }
      credentialKeys = Objects.requireNonNull(provider, "provider");
    }

    void configureRecovery(Function<RequestScope, CompletionStage<Void>> cycle) {
      if (recoveryCycle != null || recovery != null) throw new IllegalStateException("auth recovery already configured");
      recoveryCycle = Objects.requireNonNull(cycle, "cycle");
    }

    void startRecovery(int timeoutMs) {
      if (recoveryCycle == null) return;
      if (recovery != null) throw new IllegalStateException("auth recovery already started");
      recovery = new AuthDeploymentRecoveryWorker(recoveryCycle,
          Duration.ofMillis(timeoutMs), Duration.ofSeconds(1));
      recovery.start();
    }

    void stopRecovery() { if (recovery != null) recovery.stop(); }

    boolean recoveryReady() {
      return recoveryCycle == null || recovery != null && recovery.isReady()
          && (authSessionService == null || authSessionService.runtimeLeaseUsable());
    }

    CompletableFuture<Void> recoveryDrained() {
      return recovery == null ? CompletableFuture.completedFuture(null) : recovery.drained();
    }

    synchronized boolean beginMemberRenewal() {
      if (closed || memberRenewalsStopping) return false;
      activeMemberRenewals = Math.addExact(activeMemberRenewals, 1);
      return true;
    }

    synchronized CompletableFuture<Void> trackMemberRenewal(CompletionStage<?> operation,
        RequestScope scope) {
      CompletableFuture<Void> drainedWork = trackMemberLifecycleLocked(operation, scope);
      drainedWork.whenComplete((ignored, failure) -> finishMemberRenewal());
      return drainedWork;
    }

    synchronized void finishUntrackedMemberRenewal() { finishMemberRenewal(); }

    private synchronized void finishMemberRenewal() {
      if (activeMemberRenewals <= 0) return;
      activeMemberRenewals--;
      if (memberRenewalsStopping && activeMemberRenewals == 0 && memberRenewalsDrained != null) {
        memberRenewalsDrained.complete(null);
      }
    }

    synchronized CompletableFuture<Void> stopMemberRenewals() {
      memberRenewalsStopping = true;
      if (activeMemberRenewals == 0) return CompletableFuture.completedFuture(null);
      if (memberRenewalsDrained == null) memberRenewalsDrained = new CompletableFuture<>();
      return memberRenewalsDrained;
    }

    synchronized void cancelMemberLifecycleWork() {
      for (RequestScope scope : memberLifecycleScopes.values()) scope.cancelAsync(CLEANUP);
    }

    synchronized CompletableFuture<Void> trackMemberLifecycle(CompletionStage<?> operation,
        RequestScope scope) {
      Objects.requireNonNull(operation, "operation");
      Objects.requireNonNull(scope, "scope");
      if (closed) throw new IllegalStateException("group resources are already closed");
      return trackMemberLifecycleLocked(operation, scope);
    }

    private CompletableFuture<Void> trackMemberLifecycleLocked(CompletionStage<?> operation,
        RequestScope scope) {
      Objects.requireNonNull(operation, "operation");
      Objects.requireNonNull(scope, "scope");
      if (closed) throw new IllegalStateException("group resources are already closed");
      List<CompletableFuture<?>> outcomes = List.of(operation.toCompletableFuture(),
          scope.cleanupOutcomeCompletion().toCompletableFuture(),
          scope.physicalProducersCompletion().toCompletableFuture());
      CompletableFuture<Void> settled = CompletableFuture.allOf(outcomes.stream()
          .map(outcome -> outcome.handle((ignored, failure) -> null))
          .toArray(CompletableFuture[]::new));
      CompletableFuture<Void> observedDrain = settled.thenRun(() -> {
        Throwable failure = null;
        for (CompletableFuture<?> outcome : outcomes) {
          failure = appendFailure(failure, completionFailure(outcome));
        }
        throwCleanupFailure("member advertisement lifecycle cleanup failed", failure);
      });
      CompletableFuture<Void> drainedWork = new CompletableFuture<>();
      memberLifecycleWork.add(drainedWork);
      memberLifecycleScopes.put(drainedWork, scope);
      observedDrain.whenComplete((ignored, failure) -> {
        synchronized (GroupResources.this) {
          if (failure != null) {
            recordMemberLifecycleFailure(unwrapCompletion(failure));
          }
          memberLifecycleWork.remove(drainedWork);
          memberLifecycleScopes.remove(drainedWork);
        }
        if (failure == null) drainedWork.complete(null);
        else drainedWork.completeExceptionally(unwrapCompletion(failure));
      });
      return drainedWork;
    }

    synchronized CompletableFuture<Void> memberLifecycleDrained() {
      List<CompletableFuture<Void>> activeWork = List.copyOf(memberLifecycleWork);
      CompletableFuture<Void> settled = CompletableFuture.allOf(activeWork.stream()
          .map(work -> work.handle((ignored, failure) -> null))
          .toArray(CompletableFuture[]::new));
      return settled.thenRun(() -> {
        Throwable failure = null;
        for (CompletableFuture<Void> work : activeWork) {
          failure = appendFailure(failure, completionFailure(work));
        }
        long omittedFailures;
        synchronized (GroupResources.this) {
          failure = appendFailure(failure, memberLifecycleFailure);
          omittedFailures = omittedMemberLifecycleFailures;
        }
        if (omittedFailures > 0) {
          failure = new IllegalStateException("additional member lifecycle failures omitted: "
              + omittedFailures, failure);
        }
        throwCleanupFailure("member advertisement lifecycle drain failed", failure);
      });
    }

    private void recordMemberLifecycleFailure(Throwable failure) {
      if (memberLifecycleFailure == null) {
        memberLifecycleFailure = failure;
        retainedMemberLifecycleFailures = 1;
      } else if (memberLifecycleFailure != failure) {
        if (retainedMemberLifecycleFailures < MAX_RETAINED_MEMBER_LIFECYCLE_FAILURES) {
          memberLifecycleFailure.addSuppressed(failure);
          retainedMemberLifecycleFailures++;
        } else if (omittedMemberLifecycleFailures < Long.MAX_VALUE) {
          omittedMemberLifecycleFailures++;
        }
      }
    }

    CompletableFuture<Void> initialRecoveryReadiness() {
      return recovery == null ? CompletableFuture.completedFuture(null) : recovery.initialReadiness();
    }

    void awaitRecoveryReady(int timeoutMs) {
      if (timeoutMs < 1) throw new IllegalArgumentException("recovery readiness timeout must be positive");
      long deadline = Math.addExact(System.nanoTime(), TimeUnit.MILLISECONDS.toNanos(timeoutMs));
      while (!recoveryReady()) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          throw new CompletionException(new java.util.concurrent.TimeoutException(
              "authentication recovery did not regain readiness during startup"));
        }
        if (recovery == null) return;
        awaitRecoveryCycle(recovery, remaining);
      }
    }

    @Override
    public synchronized void close() {
      if (closed) return;
      if (recovery != null && !recovery.drained().isDone()) {
        throw new IllegalStateException("auth recovery must drain before resources close");
      }
      if (memberLifecycleWork.stream().anyMatch(work -> !work.isDone())) {
        throw new IllegalStateException("member advertisement work must drain before resources close");
      }
      if (activeMemberRenewals != 0) {
        throw new IllegalStateException("member renewals must stop before resources close");
      }
      Throwable first = null;
      if (recovery != null) {
        try { recovery.drained().join(); }
        catch (RuntimeException | Error drainFailure) { first = unwrapCompletion(drainFailure); }
      }
      boolean componentsClosed = true;
      CloseOutcome outcome = closeComponent(first,
          authSessionService == null ? null : authSessionService::close);
      first = outcome.failure();
      componentsClosed &= outcome.succeeded();
      if (outcome.succeeded()) authSessionService = null;
      outcome = closeComponent(first, sessionIdentities == null ? null : sessionIdentities::close);
      first = outcome.failure();
      componentsClosed &= outcome.succeeded();
      if (outcome.succeeded()) sessionIdentities = null;
      outcome = closeComponent(first, router == null ? null : router::close);
      first = outcome.failure();
      componentsClosed &= outcome.succeeded();
      if (outcome.succeeded()) router = null;
      outcome = closeProvider(first, authControlProvider);
      first = outcome.failure();
      componentsClosed &= outcome.succeeded();
      if (outcome.succeeded()) authControlProvider = null;
      outcome = closeComponent(first, credentialKeys == null ? null : credentialKeys::close);
      first = outcome.failure();
      componentsClosed &= outcome.succeeded();
      if (outcome.succeeded()) credentialKeys = null;
      outcome = closeProvider(first, backendProvider);
      first = outcome.failure();
      componentsClosed &= outcome.succeeded();
      if (outcome.succeeded()) backendProvider = null;
      if (componentsClosed) closed = true;
      if (first instanceof Error fatal) throw fatal;
      if (first instanceof RuntimeException failure) throw failure;
      if (first != null) throw new IllegalStateException("M5 runtime identity cleanup failed", first);
    }

    private static CloseOutcome closeComponent(Throwable first, Runnable close) {
      if (close == null) return new CloseOutcome(first, true);
      try {
        close.run();
        return new CloseOutcome(first, true);
      } catch (RuntimeException | Error failure) {
        return new CloseOutcome(appendFailure(first, failure), false);
      }
    }

    private CloseOutcome closeProvider(Throwable first, BackendIdentityProvider provider) {
      if (provider == null) return new CloseOutcome(first, true);
      CloseOutcome outcome = closeComponent(first, provider::close);
      try {
        providerDrains.add(Objects.requireNonNull(provider.drained(), "provider drain stage"));
      } catch (RuntimeException | Error failure) {
        providerDrains.add(CompletableFuture.failedFuture(failure));
      }
      return outcome;
    }

    synchronized CompletableFuture<Void> providerDrained() {
      return closeAfterSettled(List.copyOf(providerDrains), () -> {});
    }

    private record CloseOutcome(Throwable failure, boolean succeeded) { }
  }
}
