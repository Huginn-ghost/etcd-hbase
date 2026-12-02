package io.etcdhbase.server.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OptionalHBaseClusterIdTest {
  @Test
  void runtimeAcceptsOmittedClusterIdForBothTokenAdaptersAndRejectsBlank() throws Exception {
    var mapper = new ObjectMapper();
    var root = (ObjectNode) mapper.readTree(RuntimeConfigurationLoaderTest.example());
    ((ObjectNode) root.path("hbase_profiles").get(0))
        .put("authentication_mode", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "secret://background");
    ((ObjectNode) root.path("listeners").get(0)).putObject("tls")
        .put("certificate_file", "/secrets/server.crt")
        .put("private_key_file", "/secrets/server.key");
    var auth = root.putObject("authentication").put("trust_domain", "test")
        .put("session_ttl_millis", 60_000).put("session_slots", 4)
        .put("maximum_identity_containers", 4).put("secret_directory", "/secrets");
    var control = auth.putObject("auth_control").put("hbase_profile_id", "local-hbase")
        .put("salt_profile_id", "crc32-sixteen-buckets").put("table_name", "auth_control")
        .put("provider_id", "control").put("client_profile_id", "client");
    control.putObject("identity").put("source", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "secret://control");
    var client = auth.putArray("client_profiles").addObject().put("id", "client")
        .put("hbase_profile_id", "local-hbase").put("hbase_site_file", "/hbase-site.xml");
    auth.putArray("endpoint_bindings").addObject().put("table_group_id", "local")
        .put("provider_id", "dev-no-auth").put("client_profile_id", "client");
    var background = auth.putArray("background_identities").addObject()
        .put("table_group_id", "local").put("provider_id", "dev-no-auth")
        .put("client_profile_id", "client");
    background.putObject("identity").put("source", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "secret://background");
    background.putArray("allowed_table_group_ids").add("local");
    auth.putObject("credential_key_ring").put("active_key_id", "key")
        .putArray("keys").addObject().put("key_id", "key")
        .put("secret_reference", "secret://key");

    for (String authenticator : new String[] {"digest-password", "delegation-token"}) {
      client.put("authenticator_id", authenticator);
      client.remove("cluster_id");
      var loader = new RuntimeConfigurationLoader();
      var loaded = loader.load(new ByteArrayInputStream(mapper.writeValueAsBytes(root)), Map.of());
      assertNull(loaded.authentication().clientProfiles().getFirst().clusterId());
      client.put("cluster_id", "expected-cluster");
      loaded = loader.load(new ByteArrayInputStream(mapper.writeValueAsBytes(root)), Map.of());
      assertEquals("expected-cluster", loaded.authentication().clientProfiles().getFirst().clusterId());
      client.put("cluster_id", " ");
      assertThrows(IllegalArgumentException.class,
          () -> loader.load(new ByteArrayInputStream(mapper.writeValueAsBytes(root)), Map.of()));
    }
  }
}
