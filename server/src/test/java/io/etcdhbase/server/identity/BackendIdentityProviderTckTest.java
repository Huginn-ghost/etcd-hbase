package io.etcdhbase.server.identity;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.api.HBaseCredentialAuthenticator;
import io.etcdhbase.hbase.api.HBaseUserContext;
import io.etcdhbase.hbase.connection.HBaseConnectionRouter;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers.TableAccess;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.server.auth.ProviderSessionIdentityManager;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.ProviderContext;
import io.etcdhbase.testkit.identity.IdentityProviderTck;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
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
import org.apache.hadoop.hbase.security.User;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Runs the shared provider TCK through the real default ServiceLoader registration. */
@Timeout(300)
class BackendIdentityProviderTckTest {
  private static final String PROVIDER_ID = "hbase";
  private static final AuthenticationScope SCOPE =
      new AuthenticationScope("j58-tck-group", "j58-tck-profile");
  private static final Duration PROVIDER_TIMEOUT = Duration.ofSeconds(30);

  @Test
  void defaultProviderPassesTheSharedTckAndRuntimeIdentityLifecycle() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      Configuration configuration = cluster.clientConfiguration();
      String realm = configuration.get("etcdhbase.test.security.realm");
      Path adminKeytab = Path.of(configuration.get("etcdhbase.test.security.admin.keytab"));
      try (var adminUser = KerberosUserContext.fromKeytab("admin@" + realm, adminKeytab);
           AsyncConnection adminConnection = ConnectionFactory.createAsyncConnection(
               configuration, adminUser.user())
               .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
        TableName table = TableName.valueOf("default", "j58_tck_"
            + UUID.randomUUID().toString().replace("-", ""));
        runWithCleanup(() -> {
          createPermissionFixture(adminConnection, table);
          BackendIdentityProviderFactory factory = discoverDefaultFactory();
          var verifier = HBaseAccessVerifiers.tablePermissions(
              List.of(new TableAccess(table, Set.of(Action.READ))));
          var fixture = new HBaseFixture(factory, configuration, verifier, realm);

          IdentityProviderTck.verify(fixture, PROVIDER_TIMEOUT);
          fixture.verifyProviderCredentialsWereCleared();
          assertTrue(fixture.pendingConnectionClosed(),
              "the connection held by cancelled authentication must close before provider drain");
          verifySessionRuntimeLifecycle(fixture);
        }, () -> deleteTableIfPresent(adminConnection, table));
      }
    }
  }

  private static void createPermissionFixture(AsyncConnection adminConnection, TableName table)
      throws Exception {
    adminConnection.getAdmin().createTable(TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.of("data")).build())
        .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    var permission = Permission.newBuilder(table).withActions(Action.READ).build();
    grantAndAwait(adminConnection, "alice", permission);
    grantAndAwait(adminConnection, "reader", permission);
  }

  private static void deleteTableIfPresent(AsyncConnection adminConnection, TableName table)
      throws Exception {
    if (!adminConnection.getAdmin().tableExists(table)
        .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) return;
    adminConnection.getAdmin().disableTable(table)
        .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    adminConnection.getAdmin().deleteTable(table)
        .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
  }

  private static void grantAndAwait(AsyncConnection adminConnection, String user,
      Permission permission) throws Exception {
    adminConnection.getAdmin().grant(new UserPermission(user, permission), false)
        .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    long deadline = System.nanoTime() + PROVIDER_TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      if (adminConnection.getAdmin().hasUserPermissions(user, List.of(permission))
          .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS).equals(List.of(true))) return;
      Thread.sleep(50);
    }
    throw new IllegalStateException("temporary HBase permission cache did not become ready");
  }

  private static BackendIdentityProviderFactory discoverDefaultFactory() {
    for (BackendIdentityProviderFactory factory : ServiceLoader.load(
        BackendIdentityProviderFactory.class, ClassLoader.getSystemClassLoader())) {
      if (PROVIDER_ID.equals(factory.providerId())) return factory;
    }
    throw new AssertionError("default HBase identity factory was not found by ServiceLoader");
  }

  private static void verifySessionRuntimeLifecycle(HBaseFixture fixture) throws Exception {
    var construction = fixture.construction(true);
    BackendIdentityProvider base = fixture.createProvider(SCOPE, construction);
    var router = new HBaseConnectionRouter((HBaseConnectionFactory) base);
    var manager = new ProviderSessionIdentityManager(
        () -> fixture.createProvider(SCOPE, construction), router, SCOPE, PROVIDER_ID, 2);
    runWithCleanup(() -> {
      try (var account = fixture.primaryAccount();
           BackendCredentials credentials = account.credentials()) {
        var identity = manager.authenticate(credentials, SCOPE)
            .toCompletableFuture().get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        manager.discardUnpublished(identity)
            .toCompletableFuture().get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
      }
    }, manager::close, router::close, base::close,
        () -> base.drained().toCompletableFuture()
            .get(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS));
  }

  @FunctionalInterface
  private interface CleanupAction {
    void run() throws Exception;
  }

  private static void runWithCleanup(CleanupAction body, CleanupAction... cleanup)
      throws Exception {
    Throwable primary = null;
    try {
      body.run();
    } catch (Exception | Error failure) {
      primary = failure;
      throw failure;
    } finally {
      Throwable combined = null;
      for (var action : cleanup) {
        try {
          action.run();
        } catch (Throwable failure) {
          if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
          if (failure == primary) continue;
          if (combined == null) combined = failure;
          else if (combined != failure) combined.addSuppressed(failure);
        }
      }
      if (combined != null) {
        if (primary != null) primary.addSuppressed(combined);
        else if (combined instanceof Exception exception) throw exception;
        else if (combined instanceof Error error) throw error;
        else throw new AssertionError("fixture cleanup failed", combined);
      }
    }
  }

  @Test
  void fixtureCleanupPreservesBodyAndAllCleanupFailures() {
    var body = new AssertionError("body");
    var first = new IllegalStateException("first cleanup");
    var second = new IllegalArgumentException("second cleanup");
    var completed = new AtomicBoolean();
    var result = assertThrows(AssertionError.class, () -> runWithCleanup(
        () -> { throw body; }, () -> { throw first; }, () -> { throw second; },
        () -> completed.set(true)));
    assertSame(body, result);
    assertEquals(1, result.getSuppressed().length);
    assertSame(first, result.getSuppressed()[0]);
    assertSame(second, first.getSuppressed()[0]);
    assertTrue(completed.get());
  }

  private static final class HBaseFixture implements IdentityProviderTck.Fixture {
    private final BackendIdentityProviderFactory factory;
    private final HBaseProviderConstruction baseConstruction;
    private final Configuration configuration;
    private final io.etcdhbase.hbase.api.HBaseAccessVerifier accessVerifier;
    private final String realm;
    private final CountDownLatch pendingStarted = new CountDownLatch(1);
    private final CompletableFuture<Void> pendingVerifier = new CompletableFuture<>();
    private final AtomicBoolean pendingExpected = new AtomicBoolean();
    private final AtomicReference<AsyncConnection> pendingConnection = new AtomicReference<>();
    private final CopyOnWriteArrayList<BackendCredentials> providerCredentials =
        new CopyOnWriteArrayList<>();

    private HBaseFixture(BackendIdentityProviderFactory factory, Configuration configuration,
        io.etcdhbase.hbase.api.HBaseAccessVerifier verifier, String realm) {
      this.factory = factory;
      this.realm = realm;
      this.configuration = configuration;
      accessVerifier = verifier;
      baseConstruction = construction(false);
    }

    @Override public String providerId() { return PROVIDER_ID; }
    @Override public AuthenticationScope scope() { return SCOPE; }
    @Override public AuthenticationScope otherScope() {
      return new AuthenticationScope("j58-other-group", "j58-tck-profile");
    }

    @Override public IdentityProviderTck.Account primaryAccount() {
      return account("alice");
    }

    @Override public IdentityProviderTck.Account secondAccount() {
      return account("reader");
    }

    @Override public IdentityProviderTck.Account thirdAccount() {
      return account("alice");
    }

    @Override
    public IdentityProviderTck.Account rejectedAccount() {
      return account("alice", "wrong-fixture-password");
    }

    @Override
    public IdentityProviderTck.Account deniedAccount() {
      return account("denied");
    }

    @Override
    public IdentityProviderTck.Account pendingAccount() {
      pendingExpected.set(true);
      return account("alice");
    }

    @Override
    public BackendIdentityProvider createProvider(AuthenticationScope requestedScope) {
      return createProvider(requestedScope, baseConstruction);
    }

    private BackendIdentityProvider createProvider(AuthenticationScope requestedScope,
        HBaseProviderConstruction construction) {
      var context = new ProviderContext(PROVIDER_ID, requestedScope, Map.of(),
          Map.of(HBaseProviderConstruction.class, construction));
      BackendIdentityProvider provider = factory.create(context);
      assertNotNull(provider);
      return provider;
    }

    private HBaseProviderConstruction construction(boolean attestGeneration) {
      HBaseCredentialAuthenticator delegate = HBaseAuthenticators.kerberosPassword();
      HBaseCredentialAuthenticator authenticator = (credentials, scope) -> {
        providerCredentials.add(credentials);
        HBaseUserContext context = delegate.authenticate(credentials, scope);
        return attestGeneration ? withGeneration(context) : context;
      };
      return new HBaseProviderConstruction(configuration, authenticator,
          this::verifyBackendWithGate, 2, 2, PROVIDER_TIMEOUT);
    }

    private CompletionStage<Void> verifyBackendWithGate(AsyncConnection connection,
        AuthenticationScope requestedScope) {
      if (pendingExpected.compareAndSet(true, false)) {
        pendingConnection.set(connection);
        pendingStarted.countDown();
        return pendingVerifier;
      }
      return accessVerifier.verify(connection, requestedScope);
    }

    private static HBaseUserContext withGeneration(HBaseUserContext delegate) {
      return new HBaseUserContext() {
        @Override public User user() { return delegate.user(); }
        @Override public OptionalLong credentialGeneration() { return OptionalLong.of(1); }
        @Override public void close() throws java.io.IOException { delegate.close(); }
      };
    }

    @Override
    public void awaitPendingResource() throws Exception {
      if (!pendingStarted.await(PROVIDER_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
        throw new AssertionError("default provider did not reach its pending backend check");
      }
    }

    @Override
    public void releasePendingResource() {
      pendingVerifier.complete(null);
    }

    @Override
    public boolean pendingResourceClosed() {
      return pendingConnectionClosed();
    }

    private boolean pendingConnectionClosed() {
      AsyncConnection connection = pendingConnection.get();
      return connection != null && connection.isClosed();
    }

    @Override
    public boolean providerOwnedCredentialsCleared() {
      return providerCredentials.stream().allMatch(BackendCredentials::isClosed);
    }

    private void verifyProviderCredentialsWereCleared() {
      assertTrue(providerOwnedCredentialsCleared(),
          "the default provider must clear its private credential copies");
    }

    private IdentityProviderTck.Account account(String principal) {
      char[] password = io.etcdhbase.hbase.probe.auth.PasswordDigestSaslServerFixture
          .FIXTURE_PASSWORD.toCharArray();
      String qualifiedPrincipal = principal(principal);
      try {
        // KerberosUserContext authenticates and preserves the realm-qualified principal.
        return new IdentityProviderTck.Account(
            qualifiedPrincipal, qualifiedPrincipal, password);
      } finally {
        Arrays.fill(password, '\0');
      }
    }

    private IdentityProviderTck.Account account(String shortName, String passwordValue) {
      char[] password = passwordValue.toCharArray();
      String qualifiedPrincipal = principal(shortName);
      try {
        return new IdentityProviderTck.Account(
            qualifiedPrincipal, qualifiedPrincipal, password);
      } finally {
        Arrays.fill(password, '\0');
      }
    }

    private String principal(String shortName) {
      return shortName + "@" + realm;
    }
  }
}
