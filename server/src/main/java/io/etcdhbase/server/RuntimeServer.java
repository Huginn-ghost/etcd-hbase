package io.etcdhbase.server;

import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.admin.config.InitializationConfiguration.AuthenticationMode;
import io.etcdhbase.core.lease.LeaseTimeSource;
import io.etcdhbase.grpc.service.AuthService;
import io.etcdhbase.grpc.service.ClusterService;
import io.etcdhbase.grpc.service.KvService;
import io.etcdhbase.grpc.service.LeaseService;
import io.etcdhbase.grpc.service.MaintenanceService;
import io.etcdhbase.grpc.service.WatchService;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.M3RuntimeConfigurationLoader;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
import io.etcdhbase.server.config.RuntimeConfigurationValidator;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.membership.DeploymentBindingLifecycleException;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongFunction;

/** Owns all configured listeners and rolls back earlier binds when startup partially fails. */
public final class RuntimeServer implements AutoCloseable {
  private static final long MAX_DRAIN_PROPAGATION_MS = 1_000;
  static final int DEFAULT_SHUTDOWN_TIMEOUT_MS = 20_000;
  static final String SHUTDOWN_COMPLETE_MARKER = "runtime-server-shutdown=completed";

  @FunctionalInterface
  interface StartupObserver {
    void authenticationReady(String tableGroup, RuntimeLifecycle.Snapshot snapshot);
  }

  private static final StartupObserver NO_STARTUP_OBSERVER = (group, snapshot) -> {};

  private final List<Bootstrap> listeners;
  private final M3RuntimeGroups groups;
  private final int shutdownTimeoutMs;
  private final RuntimeLifecycle lifecycle;
  private final AtomicBoolean closed = new AtomicBoolean();
  private RuntimeHealthServer healthServer;

  private RuntimeServer(List<Bootstrap> listeners) {
    this(listeners, null, DEFAULT_SHUTDOWN_TIMEOUT_MS, null);
  }

  private RuntimeServer(List<Bootstrap> listeners, M3RuntimeGroups groups, int shutdownTimeoutMs,
      RuntimeLifecycle lifecycle) {
    this.listeners = List.copyOf(listeners);
    this.groups = groups;
    this.shutdownTimeoutMs = shutdownTimeoutMs;
    this.lifecycle = lifecycle;
  }

  /** Activates the configured local-development groups only after recovery and resource checks. */
  public static RuntimeServer startM3(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation) throws IOException {
    return startM3Internal(configuration, activation, Optional.empty(), NO_STARTUP_OBSERVER);
  }

  static RuntimeServer startM3WithLeaseTimeSource(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, LongFunction<LeaseTimeSource> leaseTimeSourceFactory)
      throws IOException {
    return startM3Internal(configuration, activation,
        Optional.of(Objects.requireNonNull(leaseTimeSourceFactory, "leaseTimeSourceFactory")),
        NO_STARTUP_OBSERVER);
  }

  /** Package-private startup boundary used by process tests to hold authenticated recovery. */
  static RuntimeServer startM3WithStartupObserver(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, StartupObserver startupObserver) throws IOException {
    return startM3Internal(configuration, activation, Optional.empty(),
        Objects.requireNonNull(startupObserver, "startupObserver"));
  }

  static RuntimeServer startM3ForCacheEvidence(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation, Consumer<M3TableGroupRuntime> cacheObserver) throws IOException {
    return startM3Internal(configuration, activation, Optional.empty(), NO_STARTUP_OBSERVER,
        Objects.requireNonNull(cacheObserver, "cacheObserver"));
  }

  private static RuntimeServer startM3Internal(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      StartupObserver startupObserver) throws IOException {
    return startM3Internal(configuration, activation, leaseTimeSourceFactory, startupObserver, null);
  }

  private static RuntimeServer startM3Internal(RuntimeConfiguration configuration,
      M3RuntimeConfiguration activation,
      Optional<LongFunction<LeaseTimeSource>> leaseTimeSourceFactory,
      StartupObserver startupObserver, Consumer<M3TableGroupRuntime> cacheObserver) throws IOException {
    RuntimeConfigurationValidator.validate(configuration, 1);
    requireRuntimeActivation(configuration, true);
    BackendIdentityProviderFactories providerFactories =
        M3RuntimeGroups.discoverProviderFactories(configuration, activation);
    Set<String> tableGroups = configuration.listeners().stream()
        .map(RuntimeConfiguration.Listener::tableGroupId)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
    RuntimeLifecycle lifecycle = new RuntimeLifecycle(tableGroups);
    Map<String, RequestMetrics> metricsByGroup = new LinkedHashMap<>();
    List<Bootstrap> opened = new ArrayList<>();
    M3RuntimeGroups groups = null;
    var startupRollbackDeadline = new AtomicReference<RuntimeShutdownDeadline>();
    try {
      bindStartupListeners(configuration, lifecycle, metricsByGroup, opened);
      M3RuntimeGroups.StartupListener startupListener =
          startupListener(opened, lifecycle, startupObserver,
              deadline -> startupRollbackDeadline.compareAndSet(null, deadline), cacheObserver);

      groups = M3RuntimeGroups.openForRuntimeServer(configuration, activation, leaseTimeSourceFactory,
          metricsByGroup, startupListener, providerFactories);
      if (!groups.isReady() || !lifecycle.snapshot().allDataReady()) {
        throw new IllegalStateException("M3 table group lost readiness during startup");
      }
      var runtime = new RuntimeServer(opened, groups, activation.shutdownTimeoutMs(), lifecycle);
      var health = configuration.health();
      if (health != null) {
        runtime.healthServer = RuntimeHealthServer.start(
            health.bindHost(), health.port(), runtime::live, runtime::dataReady);
      }
      return runtime;
    } catch (IOException | RuntimeException | Error failure) {
      RuntimeShutdownDeadline deadline = startupRollbackDeadline.get();
      if (deadline == null) deadline = RuntimeShutdownDeadline.afterMillis(activation.shutdownTimeoutMs());
      cleanupFailedStartup(lifecycle, opened, groups, deadline, failure);
      throw failure;
    }
  }

  private static void bindStartupListeners(RuntimeConfiguration configuration, RuntimeLifecycle lifecycle,
      Map<String, RequestMetrics> metricsByGroup, List<Bootstrap> opened) throws IOException {
    for (var listener : configuration.listeners()) {
      RequestMetrics metrics = metricsByGroup.computeIfAbsent(
          listener.tableGroupId(), ignored -> new RequestMetrics());
      opened.add(Bootstrap.startConfigured(listener, configuration.resources(),
          new KvService(), new LeaseService(), new WatchService(), new AuthService(),
          new ClusterService(), new MaintenanceService(), metrics, lifecycle));
    }
  }

  static M3RuntimeGroups.StartupListener startupListener(List<Bootstrap> opened,
      RuntimeLifecycle lifecycle, StartupObserver observer) {
    return startupListener(opened, lifecycle, observer, ignored -> {}, null);
  }

  private static M3RuntimeGroups.StartupListener startupListener(List<Bootstrap> opened,
      RuntimeLifecycle lifecycle, StartupObserver observer,
      Consumer<RuntimeShutdownDeadline> rollbackDeadlineObserver,
      Consumer<M3TableGroupRuntime> cacheObserver) {
    return new M3RuntimeGroups.StartupListener() {
      @Override
      public void servicesReady(String group, M3TableGroupRuntime runtime,
          RuntimeLifecycle.RuntimeHealthSource healthSource) {
        installGroupServices(opened, group, runtime);
        lifecycle.authenticationReady(group);
        lifecycle.beginRecovery();
        observer.authenticationReady(group, lifecycle.snapshot());
        lifecycle.monitorGroupHealth(group, healthSource);
        lifecycle.refreshGroupHealth(group);
      }

      @Override
      public void groupReady(String group, M3TableGroupRuntime runtime) {
        lifecycle.refreshGroupHealth(group);
        if (cacheObserver != null) cacheObserver.accept(runtime);
      }

      @Override
      public boolean collectCacheEvidence() { return cacheObserver != null; }

      @Override
      public java.util.concurrent.CompletionStage<Void> startupFailed(
          Throwable failure, RuntimeShutdownDeadline deadline) {
        rollbackDeadlineObserver.accept(deadline);
        boolean admissionStopped = false;
        try {
          stopStartupAdmission(lifecycle, opened);
          admissionStopped = true;
        }
        catch (RuntimeException | Error cleanup) {
          if (cleanup != failure) failure.addSuppressed(cleanup);
        }
        try { cancelInFlightRequests(opened); }
        catch (RuntimeException | Error cleanup) {
          if (cleanup != failure) failure.addSuppressed(cleanup);
        }
        try { closeAll(opened, deadline); }
        catch (RuntimeException | Error cleanup) {
          if (cleanup != failure) failure.addSuppressed(cleanup);
        }
        return admissionStopped ? requestsDrained(opened) : new java.util.concurrent.CompletableFuture<>();
      }
    };
  }

  private static void installGroupServices(List<Bootstrap> opened, String group,
      M3TableGroupRuntime runtime) {
    List<Bootstrap> listeners = opened.stream()
        .filter(listener -> listener.boundListener().tableGroupId().equals(group)).toList();
    if (listeners.isEmpty()) throw new IllegalStateException("table group has no bound listener: " + group);
    for (Bootstrap listener : listeners) {
      listener.replaceRuntimeServices(runtime.kvService(), runtime.leaseService(),
          runtime.watchService(), runtime.authService(), runtime.clusterService(),
          runtime.maintenanceService());
    }
  }

  private static void cleanupFailedStartup(RuntimeLifecycle lifecycle, List<Bootstrap> opened,
      M3RuntimeGroups groups, RuntimeShutdownDeadline deadline, Throwable failure) {
    boolean admissionStopped = false;
    try {
      stopStartupAdmission(lifecycle, opened);
      admissionStopped = true;
    }
    catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
    if (groups != null) {
      try { groups.stopBackgroundTaskClaiming(); }
      catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
      try { groups.withdrawMemberAdvertisements(deadline); }
      catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
    }
    try { cancelInFlightRequests(opened); }
    catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
    try { closeAll(opened, deadline); }
    catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
    if (groups == null) return;
    var requestDrain = admissionStopped ? requestsDrained(opened)
        : new java.util.concurrent.CompletableFuture<Void>();
    try { groups.closeAfterRequests(requestDrain, deadline); }
    catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
    try { groups.drained().get(deadline.remainingNanos(), TimeUnit.NANOSECONDS); }
    catch (Exception cleanup) {
      if (cleanup instanceof InterruptedException) Thread.currentThread().interrupt();
      if (cleanup != failure) failure.addSuppressed(cleanup);
      if (cleanup instanceof java.util.concurrent.TimeoutException) {
        try { groups.stopOwnerRenewalsAfterShutdownDeadline(); }
        catch (RuntimeException | Error stopFailure) {
          if (stopFailure != failure) failure.addSuppressed(stopFailure);
        }
      }
    }
  }

  public static RuntimeServer start(RuntimeConfiguration configuration) throws IOException {
    RuntimeConfigurationValidator.validate(configuration, 1);
    requireRuntimeActivation(configuration, false);
    List<Bootstrap> opened = new ArrayList<>();
    try {
      for (var listener : configuration.listeners()) {
        opened.add(Bootstrap.startConfigured(listener, configuration.resources()));
      }
      return new RuntimeServer(opened);
    } catch (IOException | RuntimeException | Error failure) {
      RuntimeShutdownDeadline shutdownDeadline =
          RuntimeShutdownDeadline.afterMillis(DEFAULT_SHUTDOWN_TIMEOUT_MS);
      try {
        closeAll(opened, shutdownDeadline);
      } catch (RuntimeException | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private static void requireRuntimeActivation(RuntimeConfiguration configuration,
      boolean m3Activated) {
    for (var listener : configuration.listeners()) {
      var group =
          configuration.tableGroups().stream()
              .filter(value -> value.id().equals(listener.tableGroupId()))
              .findFirst()
              .orElseThrow();
      var backend =
          configuration.hbaseProfiles().stream()
              .filter(value -> value.id().equals(group.hbaseProfileId()))
              .findFirst()
              .orElseThrow();
      if (backend.authenticationMode() != AuthenticationMode.DEV_NO_AUTH
          && (!m3Activated || configuration.authentication() == null)) {
        throw new IllegalArgumentException(
            "target identity and TLS activation are not configured");
      }
    }
    if (!m3Activated && configuration.authentication() != null) {
      throw new IllegalArgumentException("M5 authentication requires M3 runtime activation");
    }
  }

  public List<Bootstrap.BoundListener> boundListeners() {
    return listeners.stream().map(Bootstrap::boundListener).toList();
  }

  /** Listeners for the same table group share one bounded metric set. */
  public List<RequestMetrics> metrics() {
    return listeners.stream().map(Bootstrap::metrics).toList();
  }

  /** Liveness is independent of table-group readiness and remains true while draining. */
  public boolean live() {
    return lifecycle == null ? !closed.get() : lifecycle.live();
  }

  /** Current data readiness is projected from the same lifecycle owner used by RPC admission. */
  public boolean dataReady() {
    return lifecycle != null && lifecycle.snapshot().allDataReady()
        && groups != null && groups.isReady();
  }

  M3TableGroupRuntime tableGroupRuntime(String tableGroupId) {
    if (groups == null) throw new IllegalStateException("M3 runtime is not active");
    return groups.runtime(tableGroupId);
  }

  public void awaitTermination() throws InterruptedException {
    listeners.getFirst().awaitTermination();
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) return;
    RuntimeHealthServer currentHealthServer = healthServer;
    healthServer = null;
    if (currentHealthServer != null) currentHealthServer.close();
    RuntimeShutdownDeadline shutdownDeadline =
        RuntimeShutdownDeadline.afterMillis(shutdownTimeoutMs);
    Throwable failure = null;
    if (lifecycle != null) {
      try {
        lifecycle.beginDraining();
      } catch (RuntimeException | Error cleanup) {
        failure = appendFailure(failure, cleanup);
      }
      if (groups != null) {
        try {
          groups.withdrawMemberAdvertisements(shutdownDeadline);
        } catch (RuntimeException | Error cleanup) {
          failure = appendFailure(failure, cleanup);
        }
      }
      try {
        long propagationWait = shutdownDeadline.limitWaitNanos(
            TimeUnit.MILLISECONDS.toNanos(drainPropagationWindowMs()));
        if (propagationWait > 0) TimeUnit.NANOSECONDS.sleep(propagationWait);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        failure = appendFailure(failure,
            new IllegalStateException("runtime drain propagation wait was interrupted", interrupted));
      }
      lifecycle.stopAcceptingRequests();
      for (Bootstrap listener : listeners) {
        try { listener.stopAcceptingRequests(); }
        catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
      }
      if (groups != null) {
        try { groups.stopBackgroundTaskClaiming(); }
        catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
      }
      for (Bootstrap listener : listeners) {
        try { listener.cancelInFlightRequests(); }
        catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
      }
    }
    if (groups != null) {
      try { groups.closeAfterRequests(requestsDrained(listeners), shutdownDeadline); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    }
    try { closeAll(listeners, shutdownDeadline); }
    catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    if (groups != null) {
      try {
        groups.drained().get(shutdownDeadline.remainingNanos(), TimeUnit.NANOSECONDS);
      } catch (java.util.concurrent.TimeoutException timeout) {
        failure = appendFailure(failure, new IllegalStateException(
            "table-group resources did not drain before the shared shutdown deadline; "
                + "asynchronous cleanup still owns undrained resources",
            timeout));
        try { groups.stopOwnerRenewalsAfterShutdownDeadline(); }
        catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
      } catch (Exception | Error cleanup) {
        if (cleanup instanceof InterruptedException) Thread.currentThread().interrupt();
        failure = appendFailure(failure, cleanup);
      }
    }
    if (lifecycle != null && failure == null) lifecycle.stopped();
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof RuntimeException problem) throw problem;
    if (failure != null) throw new IllegalStateException("runtime cleanup did not complete", failure);
  }

  private long drainPropagationWindowMs() {
    return Math.max(1, Math.min(MAX_DRAIN_PROPAGATION_MS, shutdownTimeoutMs / 4L));
  }

  private static Throwable appendFailure(Throwable failure, Throwable additional) {
    if (failure == null) return additional;
    if (failure != additional) failure.addSuppressed(additional);
    return failure;
  }

  private static void stopStartupAdmission(
      RuntimeLifecycle lifecycle, List<Bootstrap> listeners) {
    Throwable failure = null;
    try { lifecycle.beginDrainingAndStopAcceptingRequests(); }
    catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    for (Bootstrap listener : listeners) {
      try { listener.stopAcceptingRequests(); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    }
    throwCleanupFailure("startup request admission shutdown failed", failure);
  }

  private static void cancelInFlightRequests(List<Bootstrap> listeners) {
    Throwable failure = null;
    for (Bootstrap listener : listeners) {
      try { listener.cancelInFlightRequests(); }
      catch (RuntimeException | Error cleanup) { failure = appendFailure(failure, cleanup); }
    }
    throwCleanupFailure("startup request cancellation failed", failure);
  }

  private static void throwCleanupFailure(String description, Throwable failure) {
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof RuntimeException problem) throw problem;
    if (failure != null) throw new IllegalStateException(description, failure);
  }

  private static void closeAll(List<Bootstrap> opened) {
    Throwable first = null;
    for (var listener : opened.reversed()) {
      try {
        listener.close();
      } catch (RuntimeException | Error failure) {
        if (first == null) first = failure;
        else first.addSuppressed(failure);
      }
    }
    if (first instanceof Error fatal) throw fatal;
    if (first instanceof RuntimeException failure) throw failure;
  }

  private static void closeAll(List<Bootstrap> opened, RuntimeShutdownDeadline deadline) {
    Throwable first = null;
    for (var listener : opened.reversed()) {
      try {
        listener.close(deadline);
      } catch (RuntimeException | Error failure) {
        first = appendFailure(first, failure);
      }
    }
    if (first instanceof Error fatal) throw fatal;
    if (first instanceof RuntimeException failure) throw failure;
  }

  private static java.util.concurrent.CompletableFuture<Void> requestsDrained(List<Bootstrap> listeners) {
    return java.util.concurrent.CompletableFuture.allOf(listeners.stream()
        .map(Bootstrap::requestsDrained).map(java.util.concurrent.CompletionStage::toCompletableFuture)
        .toArray(java.util.concurrent.CompletableFuture[]::new));
  }

  static int run(String[] arguments) {
    return run(arguments, M3RuntimeConfiguration.ActivationProfile.PRODUCTION);
  }

  static int run(String[] arguments, M3RuntimeConfiguration.ActivationProfile activationProfile) {
    if ((arguments.length != 2 && arguments.length != 4) || !arguments[0].equals("--config")
        || arguments.length == 4 && !arguments[2].equals("--m3-config")) {
      System.err.println("usage: runtime-server --config <json-file> [--m3-config <json-file>]");
      return 2;
    }
    try (var input = Files.newInputStream(Path.of(arguments[1]))) {
      var configuration = new RuntimeConfigurationLoader().load(input);
      RuntimeServer activated;
      if (arguments.length == 4) {
        try (var activationInput = Files.newInputStream(Path.of(arguments[3]))) {
          var loader = new M3RuntimeConfigurationLoader(
              Objects.requireNonNull(activationProfile, "activationProfile"));
          activated = startM3(configuration, loader.load(activationInput));
        }
      } else {
        activated = start(configuration);
      }
      try (RuntimeServer server = activated) {
        Thread hook = new Thread(() -> {
          server.close();
          System.out.println(SHUTDOWN_COMPLETE_MARKER);
          System.out.flush();
        }, "runtime-server-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        try {
          System.out.println(
              "listeners=" + server.boundListeners().size()
                  + " data_readiness=" + (server.dataReady() ? "READY" : "UNIMPLEMENTED"));
          server.awaitTermination();
          return 0;
        } finally {
          try {
            Runtime.getRuntime().removeShutdownHook(hook);
          } catch (IllegalStateException shuttingDown) {
            /* The shutdown hook owns cleanup. */
          }
        }
      }
    } catch (M3RuntimeConfiguration.CacheActivationUnavailable unavailable) {
      System.err.println("read cache requires verified identity lifecycle and coverage proofs");
      return 2;
    } catch (IllegalArgumentException failure) {
      System.err.println("runtime configuration or activation is invalid");
      return 2;
    } catch (IOException | InterruptedException | RuntimeException failure) {
      if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
      System.err.println(failureDiagnostic(failure));
      return 1;
    }
  }

  static String failureDiagnostic(Throwable failure) {
    var causes = FailureCauseChain.from(failure);
    var classes = new ArrayList<String>();
    for (Throwable cause : causes) {
      String name = cause.getClass().getName();
      if (name.matches("(?:java|javax|jdk|sun|com|org|io)\\.[A-Za-z0-9_$.]+")
          && (name.endsWith("Exception") || name.endsWith("Error"))) {
        classes.add(name);
      }
    }
    String classNames = classes.isEmpty() ? "unknown" : String.join(",", classes);
    Class<?> deepestClass = causes.getLast().getClass();
    String causeName = classes.contains(deepestClass.getName())
        ? deepestClass.getSimpleName() : "unknown";
    String backendCategory = causes.stream()
        .filter(BackendFailure.class::isInstance)
        .map(BackendFailure.class::cast)
        .map(BackendFailure::category)
        .findFirst()
        .map(category -> " backend_category=" + category.name())
        .orElse("");
    String identityReason = causes.stream()
        .filter(BackendIdentityException.class::isInstance)
        .map(BackendIdentityException.class::cast)
        .map(BackendIdentityException::reason)
        .findFirst()
        .map(reason -> " identity_reason=" + reason.name())
        .orElse("");
    String bindingReason = causes.stream()
        .filter(DeploymentBindingLifecycleException.class::isInstance)
        .map(DeploymentBindingLifecycleException.class::cast)
        .map(DeploymentBindingLifecycleException::reason)
        .findFirst()
        .map(reason -> " binding_reason=" + reason.name())
        .orElse("");
    var startup = causes.stream()
        .filter(M3TableGroupRuntime.StartupException.class::isInstance)
        .map(M3TableGroupRuntime.StartupException.class::cast)
        .findFirst();
    String startupFailure = startup.map(cause -> " startup_failure=" + cause.reason().name())
        .orElse("");
    String category = startup.isPresent() ? "startup" : failureCategory(failure, causes);
    return "runtime server failed classes=[" + classNames + "] cause=" + causeName
        + backendCategory + identityReason + startupFailure + bindingReason + ticketDiagnostic(causes)
        + (backendCategory.isEmpty() ? "" : startupGuardPath(causes)) + " category=" + category;
  }

  private static String ticketDiagnostic(List<Throwable> causes) {
    for (Throwable cause : causes) {
      if (cause instanceof BackupWriterTicket.AdmissionException admission) {
        return " ticket_admission=" + admission.reason().name();
      }
      if (cause instanceof BackupWriterTicket.InvalidRecordException invalid) {
        return " ticket_record=" + invalid.reason().name();
      }
    }
    return "";
  }

  private static String startupGuardPath(List<Throwable> causes) {
    for (Throwable cause : causes.reversed()) {
      var frames = new ArrayList<String>();
      for (StackTraceElement frame : cause.getStackTrace()) {
        String className = frame.getClassName();
        String method = frame.getMethodName();
        if (className.length() > 160 || method.length() > 80
            || !className.matches("io\\.etcdhbase\\.[A-Za-z0-9_$.]+")
            || !method.matches("[A-Za-z0-9_$]+|<init>|<clinit>")) {
          continue;
        }
        frames.add(className + "." + method);
        if (frames.size() == 6) break;
      }
      if (!frames.isEmpty()) {
        return " guard_site=" + frames.getFirst() + " guard_path=" + String.join("<", frames);
      }
    }
    return "";
  }

  private static String failureCategory(Throwable failure, List<Throwable> causes) {
    if (causes.stream().anyMatch(
        cause -> cause instanceof CompletionException || cause instanceof ExecutionException)) {
      return "completion";
    }
    if (failure instanceof IOException) return "io";
    return "runtime";
  }

  public static void main(String[] arguments) {
    int result = run(arguments);
    if (result != 0) System.exit(result);
  }
}
