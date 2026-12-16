package io.etcdhbase.spi.identity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;

class BackendIdentityProviderFactoryTest {
  @Test
  void contextCopiesConfigurationAndResolvesTypedStartupServices() {
    var service = new Object();
    var mutable = new java.util.HashMap<String, String>();
    mutable.put("region", "east");
    var context = new BackendIdentityProviderFactory.ProviderContext("provider",
        new AuthenticationScope("group", "profile"), mutable, Map.of(Object.class, service));
    mutable.put("region", "west");

    assertEquals("east", context.configuration().get("region"));
    assertEquals(service, context.requireService(Object.class));
  }

  @Test
  void missingStartupServiceFailsAtFactoryBoundary() {
    var context = new BackendIdentityProviderFactory.ProviderContext("provider",
        new AuthenticationScope("group", "profile"), Map.of(), Map.of());

    var failure = assertThrows(IllegalArgumentException.class,
        () -> context.requireService(String.class));

    assertEquals("required provider startup service is unavailable", failure.getMessage());
  }
}
