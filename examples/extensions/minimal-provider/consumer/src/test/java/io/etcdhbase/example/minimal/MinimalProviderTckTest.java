package io.etcdhbase.example.minimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.hbase.api.HBaseAccessVerifier;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers.TableAccess;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.server.identity.HBaseBackendIdentityProviderFactory;
import io.etcdhbase.server.identity.HBaseProviderConstruction;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.ProviderContext;
import io.etcdhbase.testkit.identity.IdentityProviderTck;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.Permission.Action;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Loads the separately packaged provider and runs the shared TCK against secure HBase. */
@Timeout(360)
class MinimalProviderTckTest {
  private static final String SERVICE =
      "META-INF/services/io.etcdhbase.spi.identity.BackendIdentityProviderFactory";
  private static final String EXPECTED_ID = "minimal-example";
  private static final AuthenticationScope SCOPE =
      new AuthenticationScope("j58-minimal-group", "j58-minimal-profile");
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  @FunctionalInterface
  private interface CheckedAction {
    void run() throws Exception;
  }

  private static void withCleanup(CheckedAction action, CheckedAction cleanup) throws Exception {
    try (AutoCloseable ignored = cleanup::run) {
      action.run();
    }
  }

  @Test
  void cleanupFailurePreservesPrimaryFailure() {
    Exception primary = new Exception("primary");
    Exception cleanup = new Exception("cleanup");
    Exception actual = assertThrows(Exception.class, () -> withCleanup(
        () -> { throw primary; }, () -> { throw cleanup; }));
    assertSame(primary, actual);
    assertSame(cleanup, actual.getSuppressed()[0]);
    assertSame(cleanup, assertThrows(Exception.class,
        () -> withCleanup(() -> {}, () -> { throw cleanup; })));
  }

  @Test
  void packagedProviderLoadsInForkedJvmAndPassesTckWithSecureHBase() throws Exception {
    assertSurefireFork();
    Path providerJar = providerJar();
    assertNoRootOutputOnTestClasspath();
    try (FilteringProviderClassLoader loader = new FilteringProviderClassLoader(providerJar)) {
      BackendIdentityProviderFactory factory = discoverProvider(loader, providerJar);
      verifyAgainstSecureHBase(factory);
    }
    System.out.println("J58_PROVIDER_JAR_SHA256=" + sha256(providerJar));
    System.out.println("J58_EXAMPLE_TCK_AND_SECURE_HBASE_PASSED");
  }

  private static String sha256(Path providerJar) throws IOException {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(providerJar));
      return java.util.HexFormat.of().formatHex(digest);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("JDK does not provide SHA-256", impossible);
    }
  }

  private static void assertSurefireFork() {
    String forkNumber = System.getProperty("j58.fork.number");
    assertTrue(forkNumber != null && forkNumber.matches("[1-9][0-9]*"),
        "the consumer test must run in a forked Surefire JVM");
  }

  private static Path providerJar() throws IOException {
    String configuredJar = System.getProperty("j58.extension.jar");
    assertTrue(configuredJar != null && !configuredJar.isBlank(),
        "j58.extension.jar must point at the independently packaged extension");
    Path providerJar = Path.of(configuredJar).toRealPath();
    assertTrue(Files.isRegularFile(providerJar) && Files.size(providerJar) > 0,
        "the packaged extension jar must exist and contain bytes");
    return providerJar;
  }

  private static void assertNoRootOutputOnTestClasspath() {
    String checkout = System.getProperty("j58.checkout.root");
    assertTrue(checkout != null && !checkout.isBlank(),
        "checkout root must be supplied by verifier");
    String classpath = System.getProperty("surefire.test.class.path", "") + System.getProperty(
        "java.class.path", "");
    String separator = System.getProperty("path.separator");
    Path checkoutPath = Path.of(checkout).toAbsolutePath().normalize();
    Path rootTargetClasses = checkoutPath.resolve("target/classes");
    String reactorOutput = "(?:protocol|spi|core|hbase|grpc|server|admin|testkit)"
        + "/target/(?:classes|test-classes)";
    for (String entry : classpath.split(java.util.regex.Pattern.quote(separator))) {
      Path entryPath = Path.of(entry).toAbsolutePath().normalize();
      String relative = checkoutPath.relativize(entryPath).toString().replace('\\', '/');
      assertTrue(!entryPath.equals(rootTargetClasses) && !relative.matches(reactorOutput),
          "root reactor classes leaked onto the consumer classpath");
    }
    String providerJar = System.getProperty("j58.extension.jar");
    assertTrue(providerJar != null && !classpath.contains(providerJar),
        "extension jar must be loaded through ServiceLoader, not the test classpath");
  }

  private static BackendIdentityProviderFactory discoverProvider(
      ClassLoader loader, Path providerJar) throws Exception {
    List<BackendIdentityProviderFactory> factories = new ArrayList<>();
    ServiceLoader.load(BackendIdentityProviderFactory.class, loader).forEach(factories::add);
    assertEquals(1, factories.size(), "only the example provider must be discovered");
    BackendIdentityProviderFactory factory = factories.getFirst();
    assertEquals(EXPECTED_ID, factory.providerId());
    Path loadedJar = Path.of(factory.getClass().getProtectionDomain().getCodeSource()
        .getLocation().toURI()).toRealPath();
    assertEquals(providerJar, loadedJar,
        "the service implementation must be loaded from the packaged extension jar");
    return factory;
  }

  private static void verifyAgainstSecureHBase(BackendIdentityProviderFactory factory)
      throws Exception {
    try (TemporaryHBaseClusterProcess cluster = TemporaryHBaseClusterProcess.startSecure()) {
      Configuration configuration = cluster.clientConfiguration();
      String realm = configuration.get("etcdhbase.test.security.realm");
      Path keytab = Path.of(configuration.get("etcdhbase.test.security.admin.keytab"));
      verifyWithAdminConnection(factory, configuration, realm, keytab);
    }
  }

  private static void verifyWithAdminConnection(BackendIdentityProviderFactory factory,
      Configuration configuration, String realm, Path keytab) throws Exception {
    try (var adminUser = KerberosUserContext.fromKeytab("admin@" + realm, keytab);
         AsyncConnection adminConnection = ConnectionFactory.createAsyncConnection(
             configuration, adminUser.user()).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
      TableName table = TableName.valueOf("default", "j58_minimal_"
          + UUID.randomUUID().toString().replace("-", ""));
      withCleanup(() -> {
        createPermissionFixture(adminConnection, table);
        HBaseFixture fixture = new HBaseFixture(factory, configuration, table, realm);
        IdentityProviderTck.verify(fixture, TIMEOUT);
        assertTrue(fixture.providerOwnedCredentialsCleared(),
            "provider-owned credentials must be cleared after TCK cleanup");
        assertTrue(fixture.pendingConnectionClosed(),
            "late connection must close before provider drain completes");
      }, () -> deleteTableIfPresent(adminConnection, table));
    }
  }

  private static void createPermissionFixture(AsyncConnection connection, TableName table)
      throws Exception {
    connection.getAdmin().createTable(TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.of("data")).build())
        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    Permission permission = Permission.newBuilder(table).withActions(Action.READ).build();
    grantAndAwait(connection, "alice", permission);
    grantAndAwait(connection, "reader", permission);
  }

  private static void grantAndAwait(AsyncConnection connection, String username,
      Permission permission) throws Exception {
    connection.getAdmin().grant(new UserPermission(username, permission), false)
        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      List<Boolean> allowed = connection.getAdmin().hasUserPermissions(username, List.of(permission))
          .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
      if (allowed.equals(List.of(true))) {
        return;
      }
      Thread.sleep(50);
    }
    throw new IllegalStateException("temporary HBase permission cache did not become ready");
  }

  private static void deleteTableIfPresent(AsyncConnection connection, TableName table)
      throws Exception {
    boolean exists = connection.getAdmin().tableExists(table)
        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    if (!exists) {
      return;
    }
    connection.getAdmin().disableTable(table).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    connection.getAdmin().deleteTable(table).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
  }

  private static final class FilteringProviderClassLoader extends URLClassLoader {
    private FilteringProviderClassLoader(Path providerJar) throws IOException {
      super(new URL[] {providerJar.toUri().toURL()}, MinimalProviderTckTest.class.getClassLoader());
    }

    @Override
    public Enumeration<URL> getResources(String name) throws IOException {
      if (SERVICE.equals(name)) {
        return findResources(name);
      }
      return super.getResources(name);
    }
  }

  private static final class HBaseFixture implements IdentityProviderTck.Fixture {
    private final BackendIdentityProviderFactory extensionFactory;
    private final Configuration configuration;
    private final TableName table;
    private final String realm;
    private final HBaseAccessVerifier accessVerifier;
    private final CountDownLatch pendingStarted = new CountDownLatch(1);
    private final CompletableFuture<Void> pendingVerifier = new CompletableFuture<>();
    private final AtomicBoolean pendingExpected = new AtomicBoolean();
    private final AtomicReference<AsyncConnection> pendingConnection = new AtomicReference<>();
    private final CopyOnWriteArrayList<BackendCredentials> providerCredentials =
        new CopyOnWriteArrayList<>();

    private HBaseFixture(BackendIdentityProviderFactory extensionFactory,
        Configuration configuration, TableName table, String realm) {
      this.extensionFactory = extensionFactory;
      this.configuration = configuration;
      this.table = table;
      this.realm = realm;
      accessVerifier = HBaseAccessVerifiers.tablePermissions(
          List.of(new TableAccess(table, Set.of(Action.READ))));
    }

    @Override public String providerId() { return EXPECTED_ID; }
    @Override public AuthenticationScope scope() { return SCOPE; }
    @Override public AuthenticationScope otherScope() {
      return new AuthenticationScope("j58-minimal-other", "j58-minimal-profile");
    }
    @Override public IdentityProviderTck.Account primaryAccount() { return account("alice"); }
    @Override public IdentityProviderTck.Account secondAccount() { return account("reader"); }
    @Override public IdentityProviderTck.Account thirdAccount() { return account("alice"); }
    @Override public IdentityProviderTck.Account rejectedAccount() {
      return account("alice", "invalid-temporary-password");
    }
    @Override public IdentityProviderTck.Account deniedAccount() { return account("denied"); }
    @Override public IdentityProviderTck.Account pendingAccount() {
      pendingExpected.set(true);
      return account("alice");
    }

    @Override
    public BackendIdentityProvider createProvider(AuthenticationScope requestedScope) {
      HBaseProviderConstruction construction = construction();
      Map<Class<?>, Object> services = Map.of(
          BackendIdentityProviderFactory.class, new HBaseBackendIdentityProviderFactory(),
          HBaseProviderConstruction.class, construction);
      return extensionFactory.create(new ProviderContext(EXPECTED_ID, requestedScope, Map.of(),
          services));
    }

    private HBaseProviderConstruction construction() {
      var delegate = HBaseAuthenticators.kerberosPassword();
      var authenticator = (io.etcdhbase.hbase.api.HBaseCredentialAuthenticator)
          (credentials, scope) -> {
            providerCredentials.add(credentials);
            return delegate.authenticate(credentials, scope);
          };
      return new HBaseProviderConstruction(configuration, authenticator,
          this::verifyWithGate, 2, 2, TIMEOUT);
    }

    private CompletionStage<Void> verifyWithGate(AsyncConnection connection,
        AuthenticationScope scope) {
      if (pendingExpected.compareAndSet(true, false)) {
        pendingConnection.set(connection);
        pendingStarted.countDown();
        return pendingVerifier;
      }
      return accessVerifier.verify(connection, scope);
    }

    @Override
    public void awaitPendingResource() throws Exception {
      boolean opened = pendingStarted.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
      assertTrue(opened, "pending authentication did not open its real HBase connection");
    }

    @Override public void releasePendingResource() { pendingVerifier.complete(null); }
    @Override public boolean pendingResourceClosed() { return pendingConnectionClosed(); }
    private boolean pendingConnectionClosed() {
      AsyncConnection connection = pendingConnection.get();
      return connection != null && connection.isClosed();
    }
    @Override public boolean providerOwnedCredentialsCleared() {
      return providerCredentials.stream().allMatch(BackendCredentials::isClosed);
    }

    private IdentityProviderTck.Account account(String shortName) {
      return account(shortName, io.etcdhbase.hbase.probe.auth.PasswordDigestSaslServerFixture
          .FIXTURE_PASSWORD);
    }

    private IdentityProviderTck.Account account(String shortName, String passwordValue) {
      String principal = shortName + "@" + realm;
      char[] password = passwordValue.toCharArray();
      try {
        return new IdentityProviderTck.Account(principal, principal, password);
      } finally {
        Arrays.fill(password, '\0');
      }
    }
  }
}
