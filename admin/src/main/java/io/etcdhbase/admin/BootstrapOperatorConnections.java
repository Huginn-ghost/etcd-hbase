package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.OPERATION_TIMEOUT;
import static io.etcdhbase.admin.HBaseOperationAwaiter.await;

import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.ClientProfile;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.Identity;
import io.etcdhbase.admin.config.HBaseQuorum;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HBaseProfile;
import io.etcdhbase.hbase.api.HBaseCredentialAuthenticator;
import io.etcdhbase.hbase.api.HBaseUserContext;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.HBaseCredentialReferenceResolver;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;

/** Creates trusted operator identities and owns their backend connection lifetimes. */
final class BootstrapOperatorConnections {
  private BootstrapOperatorConnections() {}

  static HBaseBackendIdentityProvider provider(InitializationConfiguration initialization,
      BootstrapOperatorConfiguration operator, Identity identity, AuthenticationScope scope,
      List<HBaseAccessVerifiers.TableAccess> access) {
    var client = operator.client(identity);
    var configuration = configuration(initialization, client);
    var permissions = HBaseAccessVerifiers.tablePermissions(access);
    return new HBaseBackendIdentityProvider(identity.providerId(), scope, configuration,
        authenticator(client, configuration), (connection, requestedScope) ->
            permissions.verify(connection, requestedScope).thenCompose(ignored ->
                verifyCluster(connection, client.clusterId())), 1, 1, OPERATION_TIMEOUT);
  }

  static AuthorizedBackendIdentity activate(HBaseBackendIdentityProvider provider,
      InitializationConfiguration initialization, BootstrapOperatorConfiguration operator,
      Identity identity, AuthenticationScope scope)
      throws Exception {
    try {
      return await(provider.activateTrusted(() -> user(operator, identity, scope,
          configuration(initialization, operator.client(identity)))).toCompletableFuture(), OPERATION_TIMEOUT);
    } catch (InterruptedException interrupted) {
      throw interrupted;
    } catch (Exception failure) {
      throw new IdentityActivationException(identity.providerId(), failure);
    }
  }

  static OwnedSync openSync(InitializationConfiguration initialization,
      BootstrapOperatorConfiguration operator, Identity identity, AuthenticationScope scope) throws Exception {
    var client = operator.client(identity);
    var configuration = configuration(initialization, client);
    var user = user(operator, identity, scope, configuration);
    try {
      Connection connection = ConnectionFactory.createConnection(configuration, user.user());
      try {
        verifySyncCluster(connection, client.clusterId());
        return new OwnedSync(connection, user);
      } catch (Exception failure) {
        try { connection.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
        throw failure;
      }
    } catch (Exception failure) {
      try { user.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
      throw failure;
    }
  }

  private static void verifySyncCluster(Connection connection, String clusterId) throws Exception {
    if (clusterId == null) return;
    try (var admin = connection.getAdmin()) {
      if (!clusterId.equals(admin.getClusterMetrics(
          EnumSet.of(ClusterMetrics.Option.CLUSTER_ID)).getClusterId())) {
        throw new IllegalStateException("configured backend cluster does not match");
      }
    }
  }

  record OwnedSync(Connection connection, HBaseUserContext user) implements AutoCloseable {
    @Override public void close() throws Exception {
      try (user; connection) { /* close connection before its credential context */ }
    }
  }

  static CompletionStage<AsyncConnection> openOwnedAsync(InitializationConfiguration initialization,
      BootstrapOperatorConfiguration operator, Identity identity, AuthenticationScope scope) throws Exception {
    var client = operator.client(identity);
    var configuration = configuration(initialization, client);
    var user = user(operator, identity, scope, configuration);
    CompletableFuture<AsyncConnection> opening;
    try {
      opening = ConnectionFactory.createAsyncConnection(configuration, user.user());
    } catch (Exception failure) {
      try { user.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
      throw failure;
    }
    return opening.handle((connection, failure) -> {
      if (failure != null) {
        try { user.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
        throw new java.util.concurrent.CompletionException(failure);
      }
      try {
        return ownedConnection(connection, user);
      } catch (RuntimeException failureToWrap) {
        try (user; connection) { /* close acquired resources on wrapper failure */ }
        catch (Exception cleanup) { failureToWrap.addSuppressed(cleanup); }
        throw failureToWrap;
      }
    }).thenCompose(connection -> verifyOwnedConnection(connection, client.clusterId(), OPERATION_TIMEOUT));
  }

  static CompletionStage<AsyncConnection> verifyOwnedConnection(
      AsyncConnection connection, String clusterId, Duration timeout) {
    try {
      return verifyCluster(connection, clusterId, timeout).handle((ignored, failure) -> {
        if (failure != null) {
          closeAfterFailure(connection, failure);
          throw new java.util.concurrent.CompletionException(failure);
        }
        return connection;
      });
    } catch (RuntimeException failure) {
      closeAfterFailure(connection, failure);
      throw failure;
    }
  }

  private static void closeAfterFailure(AsyncConnection connection, Throwable failure) {
    try { connection.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
  }

  static AsyncConnection ownedConnection(AsyncConnection connection, HBaseUserContext user) {
    var closed = new AtomicBoolean();
    return (AsyncConnection) Proxy.newProxyInstance(AsyncConnection.class.getClassLoader(),
        new Class<?>[] {AsyncConnection.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("close") && method.getParameterCount() == 0) {
            if (closed.compareAndSet(false, true)) {
              try (user; connection) { /* close connection before its credential context */ }
            }
            return null;
          }
          try { return method.invoke(connection, arguments); }
          catch (InvocationTargetException failure) { throw failure.getCause(); }
        });
  }

  private static CompletionStage<Void> verifyCluster(AsyncConnection connection, String clusterId) {
    return verifyCluster(connection, clusterId, OPERATION_TIMEOUT);
  }

  private static CompletionStage<Void> verifyCluster(
      AsyncConnection connection, String clusterId, Duration timeout) {
    if (clusterId == null) return CompletableFuture.completedFuture(null);
    return connection.getAdmin().getClusterMetrics(EnumSet.of(ClusterMetrics.Option.CLUSTER_ID))
        .thenApply(metrics -> metrics).orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS)
        .thenCompose(metrics -> clusterId.equals(metrics.getClusterId())
            ? CompletableFuture.completedFuture(null)
            : CompletableFuture.failedFuture(new IllegalStateException("configured backend cluster does not match")));
  }

  private static HBaseUserContext user(BootstrapOperatorConfiguration operator, Identity identity,
      AuthenticationScope scope, Configuration configuration) throws Exception {
    var client = operator.client(identity);
    return switch (identity.source()) {
      case CREDENTIAL_REFERENCE -> {
        try (var credentials = HBaseCredentialReferenceResolver.resolveIdentity(
            identity.credentialReference(), operator.secretDirectory(), System.getenv())) {
          yield authenticator(client, configuration).authenticate(credentials, scope);
        }
      }
      case KERBEROS_KEYTAB -> KerberosUserContext.fromKeytab(identity.principal(),
          HBaseCredentialReferenceResolver.resolvePrivateSecretFile(identity.credentialReference(), operator.secretDirectory()));
      case KERBEROS_TICKET_CACHE -> KerberosUserContext.fromTicketCache(identity.principal(),
          HBaseCredentialReferenceResolver.resolvePrivateSecretFile(identity.credentialReference(), operator.secretDirectory()));
    };
  }

  private static HBaseCredentialAuthenticator authenticator(ClientProfile client, Configuration configuration) {
    return switch (client.authenticatorId()) {
      case "kerberos-password" -> HBaseAuthenticators.kerberosPassword();
      case "delegation-token" -> HBaseAuthenticators.delegationToken(client.clusterId(), configuration);
      case "digest-password" -> HBaseAuthenticators.digestPassword(client.clusterId(), configuration);
      default -> throw new IllegalArgumentException("configured HBase authenticator is unavailable");
    };
  }

  private static Configuration configuration(InitializationConfiguration initialization, ClientProfile client) {
    var profile = profile(initialization, client.hbaseProfileId());
    Path site = Path.of(client.hbaseSiteFile());
    if (!Files.isRegularFile(site) || !Files.isReadable(site)) {
      throw new IllegalArgumentException("configured secure HBase client configuration is unavailable");
    }
    var configuration = HBaseConfiguration.create();
    configuration.addResource(new org.apache.hadoop.fs.Path(site.toUri()));
    String quorum = HBaseQuorum.connectionString(profile);
    configuration.set("hbase.zookeeper.quorum", quorum);
    configuration.set("hbase.client.zookeeper.quorum", quorum);
    configuration.setInt("hbase.zookeeper.property.clientPort", profile.clientPort());
    configuration.setInt("hbase.client.zookeeper.property.clientPort", profile.clientPort());
    configuration.set("hbase.client.registry.impl", "org.apache.hadoop.hbase.client.ZKConnectionRegistry");
    configuration.setBoolean(HBaseCredentialAuthenticator.SIMPLE_FALLBACK, false);
    authenticator(client, configuration).validateConfiguration(configuration);
    return configuration;
  }

  static final class IdentityActivationException extends Exception {
    private final String providerId;
    IdentityActivationException(String providerId, Throwable cause) {
      super("bootstrap identity activation failed", cause);
      this.providerId = providerId;
    }
    String providerId() { return providerId; }
  }

  static HBaseProfile profile(InitializationConfiguration initialization, String id) {
    return initialization.hbaseProfiles().stream().filter(profile -> profile.id().equals(id))
        .findFirst().orElseThrow(() -> new IllegalArgumentException("configured HBase profile is missing"));
  }
}
