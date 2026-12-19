import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.storage.AuthControlBinding;
import io.etcdhbase.hbase.storage.HBaseAuthControlInitializer;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.security.UserGroupInformation;

/** Initializes real disposable HBase tables using the published runtime classes. */
public final class InitializeFixture {
  private static final Set<String> AUTHENTICATION_FAILURE_TYPES = Set.of(
      "javax.security.auth.login.LoginException",
      "org.ietf.jgss.GSSException",
      "org.apache.hadoop.security.authentication.client.AuthenticationException");
  private static final Set<String> PERMISSION_FAILURE_TYPES = Set.of(
      "java.nio.file.AccessDeniedException",
      "org.apache.hadoop.security.AccessControlException",
      "org.apache.hadoop.hbase.security.AccessDeniedException");
  private static final Set<String> TIMEOUT_FAILURE_TYPES = Set.of(
      "java.net.SocketTimeoutException",
      "org.apache.hadoop.hbase.client.RetriesExhaustedException");
  private enum TimeoutStage {
    TABLE_IDENTITY_ACTIVATION("tableIdentityActivation"),
    TABLE_GROUP_INITIALIZATION("tableGroupInitialization"),
    TABLE_GROUP_TABLE_CREATION("tableGroupTableCreation"),
    TABLE_GROUP_METADATA_INITIALIZATION("tableGroupMetadataInitialization"),
    TABLE_GROUP_CREATE_TABLE("tableGroupCreateTable"),
    TABLE_GROUP_GET_DESCRIPTOR("tableGroupGetDescriptor"),
    TABLE_GROUP_GET_REGIONS("tableGroupGetRegions"),
    TABLE_GROUP_CHECK_EMPTY("tableGroupCheckEmpty"),
    TABLE_CAPABILITY_UPDATE("tableCapabilityUpdate"),
    AUTH_CONTROL_IDENTITY_ACTIVATION("authControlIdentityActivation"),
    AUTH_CONTROL_INITIALIZATION("authControlInitialization"),
    RUNTIME_CONNECTION("runtimeConnection"),
    ACL_GRANT("aclGrant"),
    ACL_VISIBILITY("aclVisibility");

    private final String marker;

    TimeoutStage(String marker) {
      this.marker = marker;
    }
  }

  private enum HBaseFailureState {
    MASTER_NOT_REPORTED("master-not-reported"),
    NO_LIVE_REGION_SERVERS_WITH_DEAD_ENTRY("no-live-regionservers-dead-entry"),
    NO_LIVE_REGION_SERVERS_WITHOUT_DEAD_ENTRY("no-live-regionservers-no-dead-entry"),
    ONE_LIVE_REGION_SERVER_NO_REGIONS("one-live-regionserver-no-hosted-regions"),
    ONE_LIVE_REGION_SERVER_WITH_REGIONS("one-live-regionserver-with-hosted-regions"),
    MULTIPLE_LIVE_REGION_SERVERS("multiple-live-regionservers"),
    UNKNOWN("unknown");

    private final String marker;

    HBaseFailureState(String marker) {
      this.marker = marker;
    }
  }

  @FunctionalInterface
  private interface FixtureOperation<T> {
    T run() throws Exception;
  }

  private static final class FixtureWaitTimeout extends TimeoutException {
    private final TimeoutStage stage;
    private HBaseFailureState hbaseFailureState;

    FixtureWaitTimeout(TimeoutStage stage, Exception cause) {
      this.stage = stage;
      initCause(cause);
    }
  }

  private static final Pattern LINKAGE_FIELD_MESSAGE = Pattern.compile(
      "^Class ([A-Za-z_$][A-Za-z0-9_$.]+) does not have member field '(.+)'$");

  private InitializeFixture() {}

  public static void main(String[] arguments) throws Exception {
    if (arguments.length != 12) {
      throw new IllegalArgumentException("expected secure initialization and failure marker inputs");
    }
    Path failureMarker = Path.of(arguments[11]);
    try {
      initialize(arguments);
    } catch (Throwable failure) {
      try {
        String failureClass = safeFailureClass(failure);
        String failureDetail = safeFailureDetail(failure);
        String hbaseFailureState = safeFailureHBaseState(failure);
        String markerValue = failureDetail == null
            ? failureClass : failureClass + "\n" + failureDetail;
        if (hbaseFailureState != null) markerValue += "\n" + hbaseFailureState;
        Files.writeString(failureMarker, markerValue);
      } catch (IOException ignored) {
        // The caller reports command-exit when the allowlisted marker cannot be written.
      }
      System.exit(2);
    }
  }

  private static void initialize(String[] arguments) throws Exception {
    Path initializationPath = Path.of(arguments[0]);
    Path hbaseSitePath = Path.of(arguments[1]);
    String adminPrincipal = arguments[2];
    Path adminKeytab = Path.of(arguments[3]);
    String authControlTable = arguments[4];
    Path resultPath = Path.of(arguments[5]);
    String clientPrincipal = arguments[6];
    String servicePrincipal = arguments[7];
    String authControlPrincipal = arguments[8];
    String backgroundPrincipal = arguments[9];
    String trustDomain = arguments[10];
    var initializationLoader = new InitializationConfigurationLoader();
    io.etcdhbase.admin.config.InitializationConfiguration initialization;
    try (var input = Files.newInputStream(initializationPath)) {
      initialization = initializationLoader.load(input);
    }
    var plan = M3TableGroupPlan.from(TableGroupPlanFactory.create(initialization, "local", null));
    Configuration hbase = HBaseConfiguration.create();
    hbase.addResource(new org.apache.hadoop.fs.Path(hbaseSitePath.toUri()));
    UserGroupInformation.setConfiguration(hbase);
    var pinConfiguration = new SnapshotPinConfiguration(2, 16, Duration.ofMillis(60_000));
    long tableGroupClusterId = initializeTables(plan, hbase, adminPrincipal, adminKeytab,
        pinConfiguration);
    enableCompactionCapability(plan, hbase, adminPrincipal, adminKeytab);
    initializeAuthControl(plan, hbase, adminPrincipal, adminKeytab, authControlTable, trustDomain);
    grantRuntimePermissions(plan, hbase, adminPrincipal, adminKeytab, authControlTable,
        clientPrincipal, servicePrincipal, authControlPrincipal, backgroundPrincipal);
    Files.writeString(resultPath, Long.toUnsignedString(tableGroupClusterId) + "\n");
    System.out.println("J59.3 real HBase table fixture initialized");
  }

  private static String safeFailureClass(Throwable failure) {
    Throwable root = rootCause(failure);

    String type = root.getClass().getName();
    if (AUTHENTICATION_FAILURE_TYPES.contains(type)) return "java-authentication";
    if (PERMISSION_FAILURE_TYPES.contains(type) || root instanceof SecurityException) {
      return "java-permission";
    }
    if (isTimeoutFailure(root)) {
      return "java-timeout";
    }
    if (root instanceof IOException) return "java-io";
    if (root instanceof IllegalArgumentException || root instanceof IllegalStateException) {
      return "java-state";
    }
    if (root instanceof ClassNotFoundException || root instanceof NoClassDefFoundError) {
      return "java-class-not-found";
    }
    if (root instanceof NoSuchMethodError) return "java-no-such-method";
    if (root instanceof NoSuchFieldError) return "java-no-such-field";
    if (root instanceof IncompatibleClassChangeError) return "java-incompatible-class-change";
    if (root instanceof VerifyError) return "java-verify";
    if (root instanceof UnsupportedClassVersionError) return "java-unsupported-version";
    if (root instanceof ExceptionInInitializerError) return "java-class-initialization";
    if (root instanceof ClassFormatError) return "java-class-format";
    if (root instanceof BootstrapMethodError) return "java-bootstrap";
    if (root instanceof UnsatisfiedLinkError) return "java-native-link";
    if (root instanceof LinkageError) return "java-linkage";
    return "java-other";
  }

  private static String safeFailureDetail(Throwable failure) {
    Throwable root = rootCause(failure);
    if (isTimeoutFailure(root)) {
      FixtureWaitTimeout waitTimeout = findWaitTimeout(failure);
      if (waitTimeout == null) return null;
      TimeoutStage stage = specificTimeoutStage(failure, waitTimeout.stage);
      return "j59-3-fixture:InitializeFixture#await.timeout." + stage.marker;
    }

    if (!(root instanceof NoSuchFieldError)) return null;
    String message = root.getMessage();
    if (message == null) return null;
    String field = safeFieldSymbol(message);
    if (field == null) return null;

    StackTraceElement[] stack = root.getStackTrace();
    for (StackTraceElement callSite : stack) {
      String owner = callSite.getClassName();
      String namespace = safeNamespace(owner);
      if (namespace == null || namespace.equals("jvm")) continue;
      String ownerName = owner.substring(owner.lastIndexOf('.') + 1);
      if (!isIdentifier(ownerName)) continue;
      String method = safeMethodName(callSite.getMethodName());
      if (method == null) continue;
      String detail = namespace + ":" + ownerName + "#" + method;
      return detail + "." + field;
    }
    return null;
  }

  private static String safeFailureHBaseState(Throwable failure) {
    FixtureWaitTimeout timeout = findWaitTimeout(failure);
    if (timeout == null || timeout.hbaseFailureState == null) return null;
    if (specificTimeoutStage(failure, timeout.stage) != TimeoutStage.TABLE_GROUP_CREATE_TABLE) {
      return null;
    }
    return timeout.hbaseFailureState.marker;
  }

  private static boolean isTimeoutFailure(Throwable failure) {
    return failure instanceof TimeoutException
        || TIMEOUT_FAILURE_TYPES.contains(failure.getClass().getName());
  }

  private static FixtureWaitTimeout findWaitTimeout(Throwable failure) {
    Throwable current = failure;
    for (int depth = 0; current != null && depth < 8; depth++) {
      if (current instanceof FixtureWaitTimeout waitTimeout) return waitTimeout;
      current = current.getCause();
    }
    return null;
  }

  private static TimeoutStage specificTimeoutStage(Throwable failure, TimeoutStage fallback) {
    if (fallback != TimeoutStage.TABLE_GROUP_INITIALIZATION) return fallback;
    Throwable current = failure;
    for (int depth = 0; current != null && depth < 8; depth++) {
      if (current instanceof M3TableGroupInitializer.TableCreationException) {
        TimeoutStage operationStage = tableGroupAdminTimeoutStage(failure);
        return operationStage == null ? TimeoutStage.TABLE_GROUP_TABLE_CREATION : operationStage;
      }
      if (current instanceof M3TableGroupInitializer.MetadataInitializationException) {
        return TimeoutStage.TABLE_GROUP_METADATA_INITIALIZATION;
      }
      current = current.getCause();
    }
    return fallback;
  }

  private static TimeoutStage tableGroupAdminTimeoutStage(Throwable failure) {
    for (StackTraceElement callSite : rootCause(failure).getStackTrace()) {
      if (!callSite.getClassName().equals("io.etcdhbase.admin.AsyncTableGroupAdmin")) continue;
      return switch (callSite.getMethodName()) {
        case "createTable" -> TimeoutStage.TABLE_GROUP_CREATE_TABLE;
        case "getDescriptor" -> TimeoutStage.TABLE_GROUP_GET_DESCRIPTOR;
        case "getRegions" -> TimeoutStage.TABLE_GROUP_GET_REGIONS;
        case "isEmpty" -> TimeoutStage.TABLE_GROUP_CHECK_EMPTY;
        default -> null;
      };
    }
    return null;
  }

  private static <T> T withTimeoutStage(TimeoutStage stage, FixtureOperation<T> operation)
      throws Exception {
    try {
      return operation.run();
    } catch (Exception failure) {
      if (!isTimeoutFailure(rootCause(failure))) throw failure;
      throw new FixtureWaitTimeout(stage, failure);
    }
  }

  private static String safeFieldSymbol(String message) {
    Matcher matcher = LINKAGE_FIELD_MESSAGE.matcher(message);
    if (!matcher.matches()) return isIdentifier(message) ? message : null;
    String owner = matcher.group(1);
    String fieldDeclaration = matcher.group(2);
    String field = fieldDeclaration.substring(fieldDeclaration.lastIndexOf(' ') + 1);
    if (field.startsWith(owner + ".")) field = field.substring(owner.length() + 1);
    return isIdentifier(field) ? field : null;
  }

  private static String safeMethodName(String method) {
    if ("<init>".equals(method)) return "constructor";
    if ("<clinit>".equals(method)) return "initializer";
    return isIdentifier(method) ? method : null;
  }

  private static Throwable rootCause(Throwable failure) {
    Throwable root = failure;
    for (int depth = 0; depth < 8; depth++) {
      Throwable cause = root.getCause();
      if (cause == null || cause == root) break;
      root = cause;
    }
    return root;
  }

  private static String safeNamespace(String owner) {
    if (owner.equals("InitializeFixture") || owner.equals("SecureMiniCluster")) {
      return "j59-3-fixture";
    }
    if (owner.startsWith("org.apache.hadoop.hbase.")) return "hbase";
    if (owner.startsWith("org.apache.hadoop.")) return "hadoop";
    if (owner.startsWith("org.apache.zookeeper.")) return "zookeeper";
    if (owner.startsWith("com.google.protobuf.")) return "protobuf";
    if (owner.startsWith("com.google.")) return "google";
    if (owner.startsWith("com.fasterxml.jackson.")) return "jackson";
    if (owner.startsWith("io.etcdhbase.")) return "etcd-hbase";
    if (owner.startsWith("java.") || owner.startsWith("javax.")
        || owner.startsWith("jdk.") || owner.startsWith("sun.")
        || owner.startsWith("com.sun.")) return "jvm";
    if (owner.startsWith("org.apache.")) return "apache";
    return owner.contains(".") ? "dependency" : null;
  }

  private static boolean isIdentifier(String value) {
    if (value.isEmpty() || value.length() > 64
        || !Character.isJavaIdentifierStart(value.charAt(0))) return false;
    for (int index = 1; index < value.length(); index++) {
      if (!Character.isJavaIdentifierPart(value.charAt(index))) return false;
    }
    return true;
  }

  private static long initializeTables(M3TableGroupPlan plan, Configuration hbase,
      String adminPrincipal, Path adminKeytab, SnapshotPinConfiguration pins) throws Exception {
    var scope = new AuthenticationScope(plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(
        plan.source().identityProviderId(), scope, hbase, HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
        2, 1, Duration.ofSeconds(30))) {
      var identity = withTimeoutStage(TimeoutStage.TABLE_IDENTITY_ACTIVATION,
          () -> provider.activateTrusted(() -> KerberosUserContext.fromKeytab(
              adminPrincipal, adminKeytab)).toCompletableFuture().get(60, TimeUnit.SECONDS));
      try {
        var initialized = withTimeoutStage(TimeoutStage.TABLE_GROUP_INITIALIZATION,
            () -> M3TableGroupInitializer.initializeFresh(plan,
                "sha256:" + plan.source().fingerprint(), identity, provider, pins));
        return initialized.clusterId();
      } catch (FixtureWaitTimeout timeout) {
        if (specificTimeoutStage(timeout, timeout.stage) == TimeoutStage.TABLE_GROUP_CREATE_TABLE) {
          timeout.hbaseFailureState = hbaseFailureState(provider, identity);
        }
        throw timeout;
      }
    }
  }

  private static void enableCompactionCapability(M3TableGroupPlan plan, Configuration hbase,
      String adminPrincipal, Path adminKeytab) throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
        var connection = withTimeoutStage(TimeoutStage.RUNTIME_CONNECTION,
            () -> ConnectionFactory.createAsyncConnection(hbase, operator.user())
                .get(60, TimeUnit.SECONDS))) {
      var admin = connection.getAdmin();
      var binding = plan.system();
      withTimeoutStage(TimeoutStage.TABLE_CAPABILITY_UPDATE, () -> {
        var current = admin.getDescriptor(binding.table()).get(60, TimeUnit.SECONDS);
        var replacement = binding.withGcFencingCapability(
            binding.withCompactionCapability(current));
        admin.modifyTable(replacement).get(60, TimeUnit.SECONDS);
        var verified = admin.getDescriptor(binding.table()).get(60, TimeUnit.SECONDS);
        if (!binding.supportsCompaction(verified) || !binding.supportsGcFencing(verified)) {
          throw new IllegalStateException("Compact capability was not persisted");
        }
        return null;
      });
    }
  }

  private static HBaseFailureState hbaseFailureState(
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity) {
    try {
      AsyncConnection connection = provider.connectionFor(identity).toCompletableFuture()
          .get(1, TimeUnit.SECONDS);
      var metrics = connection.getAdmin().getClusterMetrics(EnumSet.of(
          ClusterMetrics.Option.MASTER, ClusterMetrics.Option.LIVE_SERVERS,
          ClusterMetrics.Option.DEAD_SERVERS))
          .get(2, TimeUnit.SECONDS);
      if (metrics.getMasterName() == null) return HBaseFailureState.MASTER_NOT_REPORTED;

      var servers = metrics.getLiveServerMetrics();
      if (servers.isEmpty()) {
        return metrics.getDeadServerNames().isEmpty()
            ? HBaseFailureState.NO_LIVE_REGION_SERVERS_WITHOUT_DEAD_ENTRY
            : HBaseFailureState.NO_LIVE_REGION_SERVERS_WITH_DEAD_ENTRY;
      }
      if (servers.size() > 1) return HBaseFailureState.MULTIPLE_LIVE_REGION_SERVERS;
      boolean hasHostedRegions = servers.values().stream()
          .anyMatch(server -> !server.getRegionMetrics().isEmpty());
      return hasHostedRegions
          ? HBaseFailureState.ONE_LIVE_REGION_SERVER_WITH_REGIONS
          : HBaseFailureState.ONE_LIVE_REGION_SERVER_NO_REGIONS;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return HBaseFailureState.UNKNOWN;
    } catch (LinkageError probeFailure) {
      return HBaseFailureState.UNKNOWN;
    } catch (Exception probeFailure) {
      return HBaseFailureState.UNKNOWN;
    }
  }

  private static void initializeAuthControl(M3TableGroupPlan plan, Configuration hbase,
      String adminPrincipal, Path adminKeytab, String authControlTable, String trustDomain)
      throws Exception {
    var scope = new AuthenticationScope("auth-control", plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(
        "j59-e2e-control-bootstrap", scope, hbase, HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
        2, 1, Duration.ofSeconds(30));
        var request = RequestScope.withTimeout(Duration.ofSeconds(60))) {
      var identity = withTimeoutStage(TimeoutStage.AUTH_CONTROL_IDENTITY_ACTIVATION,
          () -> provider.activateTrusted(() -> KerberosUserContext.fromKeytab(
              adminPrincipal, adminKeytab)).toCompletableFuture().get(60, TimeUnit.SECONDS));
      var salt = plan.source().saltProfile();
      var strategy = new HashSaltStrategy(new SaltProfile(salt.strategyId(), salt.encodingVersion(),
          salt.bucketCount(), salt.saltWidthBytes()));
      withTimeoutStage(TimeoutStage.AUTH_CONTROL_INITIALIZATION,
          () -> HBaseAuthControlInitializer.initializeFresh(provider, identity,
              new AuthControlBinding(TableName.valueOf(plan.source().namespace(), authControlTable),
                  trustDomain, strategy), request).get(60, TimeUnit.SECONDS));
    }
  }

  private static void grantRuntimePermissions(M3TableGroupPlan plan, Configuration hbase,
      String adminPrincipal, Path adminKeytab, String authControlTable, String clientPrincipal,
      String servicePrincipal, String authControlPrincipal, String backgroundPrincipal)
      throws Exception {
    try (var operator = KerberosUserContext.fromKeytab(adminPrincipal, adminKeytab);
        var connection = withTimeoutStage(TimeoutStage.RUNTIME_CONNECTION,
            () -> ConnectionFactory.createAsyncConnection(hbase, operator.user())
                .get(60, TimeUnit.SECONDS))) {
      var admin = connection.getAdmin();
      for (var schema : plan.source().tables()) {
        var table = TableName.valueOf(plan.source().namespace(), schema.tableName());
        grant(admin, table, shortPrincipal(clientPrincipal), Permission.Action.READ, Permission.Action.WRITE,
            Permission.Action.EXEC, Permission.Action.ADMIN);
        grant(admin, table, shortPrincipal(servicePrincipal),
            Permission.Action.READ, Permission.Action.WRITE,
            Permission.Action.CREATE, Permission.Action.ADMIN);
        grant(admin, table, shortPrincipal(backgroundPrincipal),
            Permission.Action.READ, Permission.Action.WRITE,
            Permission.Action.CREATE, Permission.Action.ADMIN);
      }
      var control = TableName.valueOf(plan.source().namespace(), authControlTable);
      grant(admin, control, shortPrincipal(authControlPrincipal),
          Permission.Action.READ, Permission.Action.WRITE,
          Permission.Action.EXEC, Permission.Action.CREATE, Permission.Action.ADMIN);
    }
  }

  private static String shortPrincipal(String principal) {
    int realmSeparator = principal.indexOf('@');
    if (realmSeparator < 1 || principal.indexOf('/', 0) >= 0) {
      throw new IllegalArgumentException("temporary fixture principal is invalid");
    }
    return principal.substring(0, realmSeparator);
  }

  private static void grant(org.apache.hadoop.hbase.client.AsyncAdmin admin, TableName table,
      String principal, Permission.Action... actions) throws Exception {
    var permission = Permission.newBuilder(table).withActions(actions).build();
    withTimeoutStage(TimeoutStage.ACL_GRANT,
        () -> admin.grant(new UserPermission(principal, permission), false)
            .get(60, TimeUnit.SECONDS));
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < deadline) {
      var visible = withTimeoutStage(TimeoutStage.ACL_VISIBILITY,
          () -> admin.hasUserPermissions(principal, List.of(permission))
              .get(30, TimeUnit.SECONDS));
      if (visible.equals(List.of(true))) return;
      Thread.sleep(50);
    }
    throw new IllegalStateException("temporary HBase ACL was not visible");
  }
}
