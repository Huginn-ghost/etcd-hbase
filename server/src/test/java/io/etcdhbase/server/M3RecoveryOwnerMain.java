package io.etcdhbase.server;

import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.RecoveryManager;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import io.etcdhbase.server.commit.TableGroupStores;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;

/** Independent candidate-package process that recovers one selected publication. */
public final class M3RecoveryOwnerMain {
  private static final SnapshotPinConfiguration PINS =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));

  private M3RecoveryOwnerMain() { }

  public static void main(String[] arguments) throws Exception {
    if (arguments.length != 8) throw new IllegalArgumentException("invalid recovery fixture arguments");
    Configuration configuration = HBaseConfiguration.create();
    configuration.addResource(new org.apache.hadoop.fs.Path(Path.of(arguments[0]).toUri()));
    String tableGroup = arguments[1];
    var authentication = new AuthenticationScope(tableGroup, "public");
    var salt = new HashSaltStrategy();
    var system = new SystemTableBinding(TableName.valueOf(arguments[2]), new byte[] {'s'},
        tableGroup, arguments[3], salt);
    var layout = StorageTableBinding.Layout.valueOf(arguments[4]);
    var primary = new StorageTableBinding(TableName.valueOf(arguments[5]), new byte[] {'d'},
        layout, salt);
    var current = arguments[6].equals("-") ? Optional.<StorageTableBinding>empty()
        : Optional.of(new StorageTableBinding(TableName.valueOf(arguments[6]), new byte[] {'d'},
            StorageTableBinding.Layout.CURRENT, salt));
    InvocationId invocation = new InvocationId(UUID.fromString(arguments[7]));

    try (var provider = new HBaseBackendIdentityProvider("m3-recovery-child", authentication,
            configuration, HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
            1, 1, Duration.ofSeconds(30));
        var credentials = new BackendCredentials("m3-recovery-child", new char[0])) {
      var identity = provider.authenticate(credentials, authentication).toCompletableFuture().join();
      RequestScope scope = RequestScope.withTimeout(Duration.ofMinutes(2));
      try {
        var stores = TableGroupStores.open(provider, identity, system, primary, current, PINS, scope).join();
        var before = stores.control().read(scope).join().orElseThrow().state();
        var publication = before.publication().orElseThrow(() ->
            new IllegalStateException("selected publication is missing before recovery"));
        if (!publication.invocationId().equals(invocation)) {
          throw new IllegalStateException("selected publication references another invocation");
        }
        if (stores.manifests().readRoot(publication.manifestRoot(), scope).join().isEmpty()) {
          throw new IllegalStateException("selected decision or manifest root is not durable");
        }

        long now = System.currentTimeMillis();
        var recovery = new RecoveryManager(system.profileFingerprint(), stores.control(),
            new CommitOwnerService(stores.control()), stores.invocations(), stores.outcomes(),
            stores.finalizer());
        var result = recovery.recover("m3-j56-package-recovery", now, now + 60_000, scope).join();
        if (result.state() != RecoveryManager.State.FINALIZED
            || result.owner().orElseThrow().epoch() <= before.ownerEpoch()) {
          throw new IllegalStateException("new owner did not finalize the selected publication");
        }
        System.out.println("m3-package-recovery: finalized invocation=" + invocation
            + " owner-epoch=" + result.owner().orElseThrow().epoch());
        System.out.flush();
      } finally {
        scope.closeAsync(Runnable::run);
        CompletableFuture.allOf(scope.cleanupCompletion().toCompletableFuture(),
            scope.physicalProducersCompletion().toCompletableFuture()).join();
      }
    }
  }
}
