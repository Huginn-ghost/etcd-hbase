package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.ProviderContext;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class BackendIdentityProviderCapabilitiesTest {
  @Test
  void rejectsAFactoryMissingTheSelectedRuntimeModeCapabilities() {
    var factories = BackendIdentityProviderFactories.fromFactories(
        List.of(new TestFactory("partial", Set.of(Capability.AUTHENTICATE))));

    var failure = assertThrows(IllegalStateException.class,
        () -> factories.require("partial", Set.of(Capability.BORROW, Capability.RETIRE)));

    assertEquals("backend identity provider factory lacks required capabilities: partial [BORROW, RETIRE]",
        failure.getMessage());
  }

  @Test
  void rejectsUnknownConfiguredProviderId() {
    var factories = BackendIdentityProviderFactories.fromFactories(List.of());

    var failure = assertThrows(IllegalStateException.class,
        () -> factories.require("missing", Set.of(Capability.AUTHENTICATE)));

    assertEquals("backend identity provider factory is not available: missing", failure.getMessage());
  }

  static class TestFactory implements BackendIdentityProviderFactory {
    private final String id;
    private final Set<Capability> capabilities;

    TestFactory(String id, Set<Capability> capabilities) {
      this.id = id;
      this.capabilities = capabilities;
    }

    @Override public String providerId() { return id; }
    @Override public Set<Capability> capabilities() { return capabilities; }
    @Override public BackendIdentityProvider create(ProviderContext context) {
      throw new UnsupportedOperationException();
    }
  }
}
