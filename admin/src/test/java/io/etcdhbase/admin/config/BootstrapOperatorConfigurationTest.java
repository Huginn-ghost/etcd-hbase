package io.etcdhbase.admin.config;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.AuthControl;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.ClientProfile;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.CredentialSource;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.Identity;
import java.util.List;
import org.junit.jupiter.api.Test;

class BootstrapOperatorConfigurationTest {
  private static final List<ClientProfile> CLIENTS = List.of(
      new ClientProfile("registry", "registry", "/etc/hbase-site.xml", "kerberos-password", null),
      new ClientProfile("target", "target", "/etc/hbase-site.xml", "kerberos-password", null),
      new ClientProfile("auth", "auth", "/etc/hbase-site.xml", "kerberos-password", null));

  @Test
  void requiresSeparateReaderAndMatchingRegistryRoleReferences() {
    assertThrows(IllegalArgumentException.class, () -> configuration(
        new BootstrapRegistryConfiguration("registry", "registry_table", "env://WRITER",
            "env://DDL"), identity("reader", "registry", "env://READER")));
    assertThrows(IllegalArgumentException.class, () -> registry("env://WRITER"));
    assertThrows(IllegalArgumentException.class, () -> configuration(
        new BootstrapRegistryConfiguration("registry", "registry_table", "env://WRITER",
            "env://DDL", "env://OTHER"), identity("reader", "registry", "env://READER")));
    assertThrows(IllegalArgumentException.class, () -> configuration(
        registry("env://READER"), identity("reader", "registry", "env://WRITER")));
  }

  @Test
  void requiresReferenceOnlyIdentityAndRedactsDiagnostics() {
    assertThrows(IllegalArgumentException.class, () -> identity("reader", "registry", "plain-secret"));
    assertThrows(IllegalArgumentException.class, () -> new Identity("reader", "registry",
        CredentialSource.KERBEROS_KEYTAB, "env://READER", "user@REALM"));
    BootstrapOperatorConfiguration configuration = configuration(
        registry("env://READER"), identity("reader", "registry", "env://READER"));
    assertFalse(configuration.toString().contains("env://"));
    assertFalse(configuration.registryReader().toString().contains("env://"));
    assertFalse(configuration.registry().toString().contains("env://"));
  }

  private static BootstrapRegistryConfiguration registry(String reader) {
    return new BootstrapRegistryConfiguration("registry", "registry_table", "env://WRITER",
        "env://DDL", reader);
  }

  private static Identity identity(String provider, String client, String reference) {
    return new Identity(provider, client, CredentialSource.CREDENTIAL_REFERENCE, reference, null);
  }

  private static BootstrapOperatorConfiguration configuration(BootstrapRegistryConfiguration registry,
      Identity reader) {
    return new BootstrapOperatorConfiguration(1, null, registry, CLIENTS, reader,
        identity("writer", "registry", "env://WRITER"),
        identity("ddl", "target", "env://DDL"),
        identity("manager", "target", "env://MANAGEMENT"),
        identity("auth-admin", "auth", "env://AUTH_ADMIN"),
        identity("auth-service", "auth", "env://AUTH_SERVICE"),
        new AuthControl("auth", "salt", "auth_control", "example"));
  }
}
