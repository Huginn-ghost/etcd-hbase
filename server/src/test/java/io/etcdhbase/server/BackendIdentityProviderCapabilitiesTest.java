package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.ProviderContext;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class BackendIdentityProviderCapabilitiesTest {
  @Test
  void roleRequirementsIncludeCurrentAccessAndTrustedAuthentication() {
    assertTrue(M3RuntimeGroups.roleCapabilities(false, true)
        .contains(Capability.CURRENT_ACCESS_VERIFICATION));
    assertTrue(M3RuntimeGroups.roleCapabilities(true, false)
        .contains(Capability.TRUSTED_AUTHENTICATION));
    var factories = BackendIdentityProviderFactories.fromFactories(List.of(
        new TestFactory("partial", Set.of(Capability.AUTHENTICATE))));
    assertThrows(IllegalStateException.class,
        () -> factories.require("partial", M3RuntimeGroups.roleCapabilities(false, true)));
  }

  @Test
  void rejectsDeclaredRoleCapabilityWhenProviderUsesSpiDefault() {
    for (Capability capability : List.of(Capability.CURRENT_ACCESS_VERIFICATION,
        Capability.TRUSTED_AUTHENTICATION)) {
      var factory = new TestFactory("partial", Set.of(capability)) {
        @Override public BackendIdentityProvider create(ProviderContext context) {
          return new BackendIdentityProvider() {
            @Override public String providerId() { return "partial"; }
            @Override public java.util.concurrent.CompletionStage<io.etcdhbase.spi.identity.AuthorizedBackendIdentity>
                authenticate(io.etcdhbase.spi.identity.BackendCredentials credentials,
                    io.etcdhbase.spi.identity.AuthenticationScope scope) {
              throw new UnsupportedOperationException();
            }
            @Override public void close() { }
          };
        }
      };
      var factories = BackendIdentityProviderFactories.fromFactories(List.of(factory));
      var failure = assertThrows(IllegalStateException.class, () -> factories.create("partial",
          new io.etcdhbase.spi.identity.AuthenticationScope("group", "profile"),
          Map.of(), Map.of(), Set.of(capability)));
      assertTrue(failure.getMessage().contains(capability.name()));
    }
  }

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
