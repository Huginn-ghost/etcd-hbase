package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.commit.M3TableGroupRuntimeStartupFixture;
import io.etcdhbase.server.membership.DeploymentBindingLifecycleException;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RuntimeServerTest {
  @Test
  void safeFailureClassesRetainsOnlyBoundedThrowableClassNames() {
    IOException root = new IOException("private host and path");
    IllegalStateException failure = new IllegalStateException("private message", root);
    assertEquals(
        "java.lang.IllegalStateException,java.io.IOException",
        RuntimeServer.safeFailureClasses(failure));
    assertEquals("unknown", RuntimeServer.safeFailureClasses(new Throwable("private message")));
  }

  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  void startsMultipleLoopbackAliasesAndClosesIdempotently() throws Exception {
    var tree = example();
    var listeners = (ArrayNode) tree.path("listeners");
    listeners.add(
        ((ObjectNode) listeners.get(0))
            .deepCopy()
            .put("id", "second")
            .put("bind_host", "LOCALHOST."));
    var server = RuntimeServer.start(load(tree));
    assertTrue(server.live());
    assertFalse(server.dataReady());
    var bound = server.boundListeners();
    assertEquals(2, bound.size());
    server.close();
    server.close();
    assertFalse(server.live());
    assertFalse(server.dataReady());
    for (var listener : bound) {
      try (var rebound = new ServerSocket()) {
        rebound.bind(new InetSocketAddress(listener.bindHost(), listener.port()));
      }
    }
  }

  @Test
  void rollsBackAnEarlierListenerIfALaterBindFails() throws Exception {
    try (var held =
        new ServerSocket(0, 1, java.net.InetAddress.getByAddress(new byte[] {127, 0, 0, 1}))) {
      int firstPort;
      try (var reservation =
          new ServerSocket(0, 1, java.net.InetAddress.getByAddress(new byte[] {127, 0, 0, 1}))) {
        firstPort = reservation.getLocalPort();
      }
      var tree = example();
      var listeners = (ArrayNode) tree.path("listeners");
      ((ObjectNode) listeners.get(0)).put("port", firstPort);
      listeners.add(
          ((ObjectNode) listeners.get(0))
              .deepCopy()
              .put("id", "busy")
              .put("port", held.getLocalPort()));
      assertThrows(IOException.class, () -> RuntimeServer.start(load(tree)));
      try (var rebound = new ServerSocket()) {
        rebound.bind(new InetSocketAddress("127.0.0.1", firstPort));
      }
    }
  }

  @Test
  void validatesCredentialReferencesWithoutResolvingOrActivatingThem() throws Exception {
    var tree = example();
    var profile = (ObjectNode) tree.path("hbase_profiles").path(0);
    profile.put("authentication_mode", "CREDENTIAL_REFERENCE");
    profile.put("credential_reference", "env://UNRESOLVED_TEST_REFERENCE");
    ((ObjectNode) tree.path("table_groups").path(0)).put("identity_provider_id", "custom-provider");
    var configuration = load(tree);
    assertEquals(
        "env://UNRESOLVED_TEST_REFERENCE",
        configuration.hbaseProfiles().getFirst().credentialReference());
    assertThrows(IllegalArgumentException.class, () -> RuntimeServer.start(configuration));
    var activation = new M3RuntimeConfiguration("1", 6000, 1000, 30000, 30000,
        512L << 20, 1_048_576, 2, 16, 60000);
    assertThrows(IllegalArgumentException.class, () -> RuntimeServer.startM3(configuration, activation));
    profile.put("credential_reference", "cleartext-password");
    assertThrows(IllegalArgumentException.class, () -> load(tree));
  }

  @Test
  void rejectsCacheActivationBeforeStartingTheBackend(@TempDir Path directory) throws Exception {
    var activation = (ObjectNode) mapper.readTree(Files.readAllBytes(Path.of("../config/examples/m3/activation.json")));
    activation.put("read_cache_enabled", true);
    Path activationFile = directory.resolve("activation.json");
    Files.write(activationFile, mapper.writeValueAsBytes(activation));
    assertEquals(2, RuntimeServer.run(new String[] {"--config", "../config/examples/m3/server.json",
        "--m3-config", activationFile.toString()}));
  }

  @Test
  void productionRuntimeCliRejectsLeaseActivationBeforeStartingTheBackend() {
    assertEquals(2, RuntimeServer.run(new String[] {"--config", "../config/examples/m3/server.json",
        "--m3-config", "../config/examples/m4/activation.json"}));
  }

  @Test
  void rejectsMissingProviderBeforeBindingAnyListener() throws Exception {
    var tree = missingProviderExample();
    int port;
    try (var reservation = new ServerSocket(0)) {
      port = reservation.getLocalPort();
    }
    ((ObjectNode) tree.path("listeners").get(0)).put("port", port);

    var failure = assertThrows(IllegalStateException.class, () -> RuntimeServer.startM3(
        load(tree), new M3RuntimeConfiguration("1", 6000, 1000, 30000, 30000,
            512L << 20, 1_048_576, 2, 16, 60000)));

    assertTrue(failure.getMessage().contains(
        "backend identity provider factory is not available: not-installed"));
    try (var rebound = new ServerSocket()) {
      rebound.bind(new InetSocketAddress("127.0.0.1", port));
    }
  }

  private ObjectNode missingProviderExample() throws Exception {
    var tree = example();
    ((ObjectNode) tree.path("hbase_profiles").get(0))
        .put("authentication_mode", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "env://BACKGROUND_CREDENTIAL");
    ((ObjectNode) tree.path("table_groups").get(0)).put("identity_provider_id", "not-installed");
    ((ObjectNode) tree.path("listeners").get(0)).putObject("tls")
        .put("certificate_file", "/secrets/server.crt")
        .put("private_key_file", "/secrets/server.key");

    var authentication = tree.putObject("authentication").put("trust_domain", "test")
        .put("session_ttl_millis", 60_000).put("session_slots", 4)
        .put("maximum_identity_containers", 4).put("secret_directory", "/secrets");
    authentication.putObject("auth_control").put("hbase_profile_id", "local-hbase")
        .put("salt_profile_id", "crc32-sixteen-buckets").put("table_name", "auth_control")
        .put("provider_id", "hbase").put("client_profile_id", "client")
        .putObject("identity").put("source", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "env://CONTROL_CREDENTIAL");
    authentication.putArray("client_profiles").addObject().put("id", "client")
        .put("hbase_profile_id", "local-hbase").put("authenticator_id", "digest-password")
        .put("hbase_site_file", "/secrets/hbase-site.xml");
    authentication.putArray("endpoint_bindings").addObject().put("table_group_id", "local")
        .put("provider_id", "not-installed").put("client_profile_id", "client");
    var background = authentication.putArray("background_identities").addObject()
        .put("table_group_id", "local").put("provider_id", "not-installed")
        .put("client_profile_id", "client");
    background.putObject("identity").put("source", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "env://BACKGROUND_CREDENTIAL");
    background.putArray("allowed_table_group_ids").add("local");
    authentication.putObject("credential_key_ring").put("active_key_id", "key")
        .putArray("keys").addObject().put("key_id", "key")
        .put("secret_reference", "secret://credential-key");
    return tree;
  }

  @Test
  void reportsBoundedRuntimeFailureDiagnosticsWithoutMessages(@TempDir Path directory) throws Exception {
    Path missing = directory.resolve("missing.json");
    var errors = new ByteArrayOutputStream();
    var previous = System.err;
    int result;
    try {
      System.setErr(new PrintStream(errors, true, java.nio.charset.StandardCharsets.UTF_8));
      result = RuntimeServer.run(new String[] {"--config", missing.toString()});
    } finally {
      System.setErr(previous);
    }
    assertEquals(1, result);
    String diagnostic = errors.toString(java.nio.charset.StandardCharsets.UTF_8);
    assertTrue(diagnostic.contains("runtime server failed category=io exception=NoSuchFileException"
            + " cause=NoSuchFileException"),
        diagnostic);
    assertFalse(diagnostic.contains(missing.toString()), diagnostic);
  }

  @Test
  void reportsDeepestWrappedIoFailureWithoutMessages() {
    String outerMessage = "outer credential=secret-outer";
    String middleMessage = "middle credential=secret-middle";
    String innerMessage = "inner credential=secret-inner";
    var failure = new IOException(
        outerMessage,
        new ExecutionException(middleMessage, new NoSuchFileException(innerMessage)));

    String diagnostic = RuntimeServer.failureDiagnostic(failure);

    assertEquals(
        "category=io exception=IOException cause=NoSuchFileException",
        diagnostic);
    assertFalse(diagnostic.contains(outerMessage), diagnostic);
    assertFalse(diagnostic.contains(middleMessage), diagnostic);
    assertFalse(diagnostic.contains(innerMessage), diagnostic);
  }

  @Test
  void reportsOnlyTheStableBackendIdentityReason() {
    String diagnostic = RuntimeServer.failureDiagnostic(
        new IOException(new BackendIdentityException(
            BackendIdentityException.Reason.INSUFFICIENT_PERMISSION)));
    assertEquals("category=io exception=IOException cause=BackendIdentityException"
        + " identity_reason=INSUFFICIENT_PERMISSION", diagnostic);
  }

  @Test
  void reportsOnlyTheStableRuntimeStartupFailure() {
    String diagnostic = RuntimeServer.failureDiagnostic(
        new IOException(new IllegalArgumentException("sensitive")));
    assertEquals("category=io exception=IOException cause=IllegalArgumentException", diagnostic);
  }

  @Test
  void reportsIdentityActivationFailureAsBothStageAndSafeReason() {
    var startup = M3TableGroupRuntimeStartupFixture.startup(
        new BackendIdentityException(BackendIdentityException.Reason.INSUFFICIENT_PERMISSION));
    String diagnostic = RuntimeServer.failureDiagnostic(new IOException("sensitive", startup));

    assertEquals("category=io exception=IOException cause=BackendIdentityException"
        + " identity_reason=INSUFFICIENT_PERMISSION startup_failure=ACTIVATION", diagnostic);
    assertEquals("ACTIVATION", diagnosticToken(diagnostic, "startup_failure"));
    assertEquals("INSUFFICIENT_PERMISSION", diagnosticToken(diagnostic, "identity_reason"));
    assertFalse(diagnostic.contains("sensitive"), diagnostic);
  }

  @Test
  void reportsNestedIdentityTimeoutAsTheActivationTimeoutStage() {
    var startup = M3TableGroupRuntimeStartupFixture.startup(
        new IOException(
            "inner-sensitive",
            new ExecutionException(
                "middle-sensitive",
                new BackendIdentityException(BackendIdentityException.Reason.TIMEOUT))));
    String diagnostic = RuntimeServer.failureDiagnostic(new IOException("outer-sensitive", startup));

    assertEquals("category=io exception=IOException cause=BackendIdentityException"
        + " identity_reason=TIMEOUT startup_failure=ACTIVATION_TIMEOUT", diagnostic);
    assertEquals("ACTIVATION_TIMEOUT", diagnosticToken(diagnostic, "startup_failure"));
    assertEquals("TIMEOUT", diagnosticToken(diagnostic, "identity_reason"));
    assertFalse(diagnostic.contains("sensitive"), diagnostic);
  }

  @Test
  void reportsBoundedNestedCauseWithoutAnySensitiveMessages() {
    String sensitive = "sensitive=/private/backend/identity";
    var failure = new IOException(
        "outer " + sensitive,
        new ExecutionException("middle " + sensitive, new RuntimeException(sensitive)));

    String diagnostic = RuntimeServer.failureDiagnostic(failure);

    assertTrue(diagnostic.contains("cause=RuntimeException"), diagnostic);
    assertFalse(diagnostic.contains(sensitive), diagnostic);
  }

  private static String diagnosticToken(String diagnostic, String key) {
    String prefix = key + "=";
    for (String token : diagnostic.split(" ")) {
      if (token.startsWith(prefix)) return token.substring(prefix.length());
    }
    throw new AssertionError("missing diagnostic token " + key + " in: " + diagnostic);
  }

  @Test
  void reportsOnlyTheStableDeploymentBindingReason() {
    var binding = new DeploymentBindingLifecycleException(
        DeploymentBindingLifecycleException.Reason.IDENTITY_MISMATCH,
        new IllegalStateException("credential-secret"));
    String diagnostic = RuntimeServer.failureDiagnostic(
        new IOException(
            "config-path",
            new ExecutionException(
                "backend-host",
                new IllegalArgumentException("outer-config", binding))));
    assertTrue(diagnostic.contains("binding_reason=IDENTITY_MISMATCH"), diagnostic);
    assertFalse(diagnostic.contains("credential-secret"), diagnostic);
    assertFalse(diagnostic.contains("config-path"), diagnostic);
    assertFalse(diagnostic.contains("backend-host"), diagnostic);
  }

  @Test
  void deploymentBindingReasonStopsAtCyclesAndDepthLimit() {
    String cyclic = RuntimeServer.failureDiagnostic(causeCycle());
    assertFalse(cyclic.contains("binding_reason="), cyclic);
    assertFalse(cyclic.contains("sensitive"), cyclic);

    Throwable beyondBound = new DeploymentBindingLifecycleException(
        DeploymentBindingLifecycleException.Reason.IDENTITY_MISMATCH,
        new IllegalStateException("credential-secret"));
    for (int depth = 0; depth < 8; depth++) {
      beyondBound = new IOException("wrapper-" + depth, beyondBound);
    }
    String diagnostic = RuntimeServer.failureDiagnostic(beyondBound);
    assertFalse(diagnostic.contains("binding_reason="), diagnostic);
    assertFalse(diagnostic.contains("credential-secret"), diagnostic);
  }

  private static RuntimeException causeCycle() {
    var first = new RuntimeException("first-sensitive");
    var second = new RuntimeException("second-sensitive", first);
    first.initCause(second);
    return second;
  }

  private ObjectNode example() throws Exception {
    return (ObjectNode)
        mapper.readTree(Files.readAllBytes(Path.of("../config/examples/j06/server.json")));
  }

  private RuntimeConfiguration load(ObjectNode tree) throws Exception {
    return new RuntimeConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)), Map.of());
  }
}
