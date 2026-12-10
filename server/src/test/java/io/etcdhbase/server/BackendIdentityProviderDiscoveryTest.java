package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.server.identity.HBaseProviderConstruction;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

class BackendIdentityProviderDiscoveryTest {
  @Test
  void serviceLoaderCreatesTheDefaultDevelopmentProviderFromClasspathDescriptor() {
    var factories = BackendIdentityProviderFactories.discover();
    var required = Set.of(Capability.AUTHENTICATE, Capability.BORROW, Capability.RETIRE,
        Capability.CLOSE, Capability.DRAIN, Capability.CONNECTION_FACTORY);
    var construction = new HBaseProviderConstruction(new Configuration(false),
        io.etcdhbase.hbase.identity.HBaseAuthenticators.simpleDevelopment(),
        (connection, scope) -> CompletableFuture.completedFuture(null), 1, 1,
        Duration.ofSeconds(2));
    BackendIdentityProvider provider = factories.create("dev-no-auth",
        new AuthenticationScope("group", "profile"), Map.of(),
        Map.of(HBaseProviderConstruction.class, construction), required);

    assertEquals("dev-no-auth", provider.providerId());
    assertTrue(provider.getClass().getName().contains("HBaseBackendIdentityProvider"));
    provider.close();
    provider.drained().toCompletableFuture().join();
  }
}
