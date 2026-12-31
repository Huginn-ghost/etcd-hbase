package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.core.commit.BackupWriterTicket.AdmissionException;
import io.etcdhbase.core.commit.BackupWriterTicket.InvalidRecordException;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.commit.M3TableGroupRuntimeStartupFixture;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RuntimeServerTest {
  @Test
  void failureDiagnosticIdentifiesDeepestProjectGuardWithoutIncludingSourceMetadata() {
    var cause = new IllegalStateException("private detail");
    cause.setStackTrace(new StackTraceElement[] {
        new StackTraceElement("org.example.External", "reject", "internal.java", 10),
        new StackTraceElement("io.etcdhbase.Guard", "bad name", "internal.java", 11),
        new StackTraceElement("io.etcdhbase.Guard", "reject", "internal.java", 12),
        new StackTraceElement("io.etcdhbase.Startup", "check", "internal.java", 13)
    });

    String diagnostic = RuntimeServer.failureDiagnostic(new BackendFailure(BackendFailure.Category.UNKNOWN, cause));

    assertTrue(diagnostic.contains("guard_site=io.etcdhbase.Guard.reject"), diagnostic);
    assertTrue(diagnostic.contains("guard_path=io.etcdhbase.Guard.reject<io.etcdhbase.Startup.check"),
        diagnostic);
    assertFalse(diagnostic.contains("private"), diagnostic);
    assertFalse(diagnostic.contains("internal.java"), diagnostic);
    assertFalse(diagnostic.contains("bad name"), diagnostic);
  }

  @Test
  void failureDiagnosticIncludesBackendCategoryWithoutCauseMessage() {
    var failure = new IOException("private wrapper", new BackendFailure(
        BackendFailure.Category.RESOURCE_LIMIT, new IllegalStateException("private detail")));
    String diagnostic = RuntimeServer.failureDiagnostic(failure);
    assertTrue(diagnostic.contains("backend_category=RESOURCE_LIMIT"), diagnostic);
    assertFalse(diagnostic.contains("private"), diagnostic);
  }

  @Test
  void ticketDiagnosticsDistinguishAdmissionFromInvalidStorageWithoutMessages() {
    var full = new BackendFailure(BackendFailure.Category.UNAVAILABLE,
        new AdmissionException(AdmissionException.Reason.LIMIT));
    var invalid = new IOException("private", new IllegalArgumentException("private",
        new InvalidRecordException(InvalidRecordException.Reason.LIMIT)));
    String admission = RuntimeServer.failureDiagnostic(full);
    String record = RuntimeServer.failureDiagnostic(invalid);
    assertTrue(admission.contains(" ticket_admission=LIMIT "), admission);
    assertFalse(admission.contains("ticket_record="));
    assertTrue(record.contains(" ticket_record=LIMIT "), record);
    assertFalse(record.contains("ticket_admission="));
    assertFalse(record.contains("private"));
  }

  @Test
  void failureDiagnosticRetainsOnlyBoundedThrowableClassNames() {
    IOException root = new IOException("private host and path");
    IllegalStateException failure = new IllegalStateException("private message", root);
    assertEquals(
        "runtime server failed classes=[java.lang.IllegalStateException,java.io.IOException]"
            + " cause=IOException category=runtime",
        RuntimeServer.failureDiagnostic(failure));
    assertEquals("runtime server failed classes=[unknown] cause=unknown category=runtime",
        RuntimeServer.failureDiagnostic(new Throwable("private message")));
    root.initCause(new IOException("private cyclic message", root));
    assertEquals("runtime server failed classes=[java.io.IOException,java.io.IOException]"
        + " cause=IOException category=io",
        RuntimeServer.failureDiagnostic(root));
  }

  @Test
  void classifiesWrappedCompletionFailures() {
    IOException inner = new IOException("private host and path");
    assertEquals("runtime server failed classes=[java.util.concurrent.CompletionException,"
        + "java.io.IOException] cause=IOException category=completion",
        RuntimeServer.failureDiagnostic(new CompletionException(inner)));
    assertEquals("runtime server failed classes=[java.io.IOException,"
        + "java.util.concurrent.ExecutionException,java.io.IOException]"
        + " cause=IOException category=completion",
        RuntimeServer.failureDiagnostic(
            new IOException("private wrapper", new ExecutionException(inner))));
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
    assertTrue(diagnostic.contains(
        "runtime server failed classes=[java.nio.file.NoSuchFileException]"
            + " cause=NoSuchFileException category=io"), diagnostic);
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
        "runtime server failed classes=[java.io.IOException,"
            + "java.util.concurrent.ExecutionException,java.nio.file.NoSuchFileException]"
            + " cause=NoSuchFileException category=completion",
        diagnostic);
    assertFalse(diagnostic.contains(outerMessage), diagnostic);
    assertFalse(diagnostic.contains(middleMessage), diagnostic);
    assertFalse(diagnostic.contains(innerMessage), diagnostic);
  }

  @Test
  void omitsTheDeepestClassWhenItIsOutsideTheAllowedNames() {
    assertEquals("runtime server failed classes=[java.io.IOException] cause=unknown category=io",
        RuntimeServer.failureDiagnostic(
            new IOException("private wrapper", new Throwable("private cause"))));
  }

  @Test
  void reportsOnlyTheStableBackendIdentityReasonFromTheBoundedChain() {
    var identityFailure = new BackendIdentityException(
        BackendIdentityException.Reason.INSUFFICIENT_PERMISSION);
    identityFailure.initCause(new IOException("private backend address"));
    var failure = new IOException("private wrapper", new ExecutionException(identityFailure));
    assertEquals("runtime server failed classes=[java.io.IOException,"
        + "java.util.concurrent.ExecutionException,io.etcdhbase.spi.identity.BackendIdentityException,"
        + "java.io.IOException] cause=IOException identity_reason=INSUFFICIENT_PERMISSION"
        + " category=completion", RuntimeServer.failureDiagnostic(failure));

    Throwable outsideBudget = identityFailure;
    for (int index = 0; index < 8; index++) {
      outsideBudget = new IOException("private wrapper", outsideBudget);
    }
    assertFalse(RuntimeServer.failureDiagnostic(outsideBudget).contains("identity_reason="));
  }

  @Test
  void reportsIdentityActivationFailureAsBothStageAndSafeReason() {
    var startup = M3TableGroupRuntimeStartupFixture.startup(
        new BackendIdentityException(BackendIdentityException.Reason.INSUFFICIENT_PERMISSION));
    String diagnostic = RuntimeServer.failureDiagnostic(
        new IOException("private wrapper", new ExecutionException("private completion", startup)));
    List<String> tokens = List.of(diagnostic.split(" "));

    assertEquals("runtime server failed classes=[java.io.IOException,"
        + "java.util.concurrent.ExecutionException,"
        + "io.etcdhbase.server.commit.M3TableGroupRuntime$StartupException,"
        + "io.etcdhbase.spi.identity.BackendIdentityException]"
        + " cause=BackendIdentityException identity_reason=INSUFFICIENT_PERMISSION"
        + " startup_failure=ACTIVATION category=startup", diagnostic);
    assertTrue(tokens.contains("startup_failure=ACTIVATION"), diagnostic);
    assertFalse(tokens.contains("startup_failure=ACTIVATION_TIMEOUT"), diagnostic);
    assertFalse(diagnostic.contains("private"), diagnostic);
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
    List<String> tokens = List.of(diagnostic.split(" "));

    assertEquals("runtime server failed classes=[java.io.IOException,"
        + "io.etcdhbase.server.commit.M3TableGroupRuntime$StartupException,"
        + "java.io.IOException,java.util.concurrent.ExecutionException,"
        + "io.etcdhbase.spi.identity.BackendIdentityException]"
        + " cause=BackendIdentityException identity_reason=TIMEOUT"
        + " startup_failure=ACTIVATION_TIMEOUT category=startup", diagnostic);
    assertTrue(tokens.contains("startup_failure=ACTIVATION_TIMEOUT"), diagnostic);
    assertFalse(tokens.contains("startup_failure=ACTIVATION"), diagnostic);
    assertFalse(diagnostic.contains("sensitive"), diagnostic);
  }

  @Test
  void reportsStageOnlyForStartupWrappersWithoutExposingMessages() {
    var cause = new IllegalArgumentException("private backend address");
    String ordinary = RuntimeServer.failureDiagnostic(new IOException("private wrapper", cause));
    assertEquals("runtime server failed classes=[java.io.IOException,java.lang.IllegalArgumentException]"
        + " cause=IllegalArgumentException category=io", ordinary);
    String startup = RuntimeServer.failureDiagnostic(
        new IOException("private wrapper", M3TableGroupRuntimeStartupFixture.startup(cause)));
    assertEquals("runtime server failed classes=[java.io.IOException,"
        + "io.etcdhbase.server.commit.M3TableGroupRuntime$StartupException,java.lang.IllegalArgumentException]"
        + " cause=IllegalArgumentException startup_failure=UNSPECIFIED category=startup", startup);
  }

  @Test
  void reportsTheFirstNestedBindingReasonWithoutMessages() {
    var inner = new DeploymentBindingLifecycleException(
        DeploymentBindingLifecycleException.Reason.UNAVAILABLE,
        new IllegalStateException("sensitive backend address"));
    var binding = new DeploymentBindingLifecycleException(
        DeploymentBindingLifecycleException.Reason.IDENTITY_MISMATCH, inner);
    String diagnostic = RuntimeServer.failureDiagnostic(
        new IOException("sensitive config path", new ExecutionException("sensitive host", binding)));

    assertEquals("runtime server failed classes=[java.io.IOException,"
        + "java.util.concurrent.ExecutionException,"
        + "io.etcdhbase.server.membership.DeploymentBindingLifecycleException,"
        + "io.etcdhbase.server.membership.DeploymentBindingLifecycleException,"
        + "java.lang.IllegalStateException] cause=IllegalStateException"
        + " binding_reason=IDENTITY_MISMATCH category=completion", diagnostic);
    assertFalse(diagnostic.contains("sensitive"), diagnostic);
  }

  @Test
  void reportsBindingReasonAlongsideIdentityAndStartupReasons() {
    var binding = new DeploymentBindingLifecycleException(
        DeploymentBindingLifecycleException.Reason.REVOKED,
        new BackendIdentityException(BackendIdentityException.Reason.TIMEOUT));
    var startup = M3TableGroupRuntimeStartupFixture.startup(binding);
    String diagnostic = RuntimeServer.failureDiagnostic(
        new ExecutionException("sensitive wrapper", startup));

    assertEquals("runtime server failed classes=[java.util.concurrent.ExecutionException,"
        + "io.etcdhbase.server.commit.M3TableGroupRuntime$StartupException,"
        + "io.etcdhbase.server.membership.DeploymentBindingLifecycleException,"
        + "io.etcdhbase.spi.identity.BackendIdentityException]"
        + " cause=BackendIdentityException identity_reason=TIMEOUT"
        + " startup_failure=ACTIVATION_TIMEOUT binding_reason=REVOKED category=startup", diagnostic);
    assertFalse(diagnostic.contains("sensitive"), diagnostic);
  }

  @Test
  void reportsNoBindingReasonForCyclesOrCausesOutsideTheBound() {
    var first = new IOException("sensitive first");
    var second = new ExecutionException("sensitive second", first);
    first.initCause(second);
    String cyclic = RuntimeServer.failureDiagnostic(first);
    assertFalse(cyclic.contains("binding_reason="), cyclic);
    assertFalse(cyclic.contains("sensitive"), cyclic);

    Throwable failure = new DeploymentBindingLifecycleException(
        DeploymentBindingLifecycleException.Reason.IDENTITY_MISMATCH);
    for (int depth = 0; depth < 7; depth++) {
      failure = new IOException("sensitive wrapper", failure);
    }
    String atBound = RuntimeServer.failureDiagnostic(failure);
    assertTrue(List.of(atBound.split(" ")).contains("binding_reason=IDENTITY_MISMATCH"), atBound);
    String beyondBound = RuntimeServer.failureDiagnostic(new IOException("sensitive wrapper", failure));
    assertFalse(beyondBound.contains("binding_reason="), beyondBound);
    assertFalse(beyondBound.contains("sensitive"), beyondBound);
  }

  @Test
  void classifiesRegistrationFloorFailureWithoutExposingItsMessage() {
    var startup = M3TableGroupRuntimeStartupFixture.startup(
        new IOException(
            "private-detail",
            new ExecutionException(
                "private-cause",
                new SnapshotPinManager.RegistrationFloorExceeded())));

    assertEquals(M3TableGroupRuntime.StartupFailure.STALE_HISTORY, startup.reason());
    String diagnostic = RuntimeServer.failureDiagnostic(new IOException("outer-private", startup));
    assertTrue(diagnostic.contains("startup_failure=STALE_HISTORY"), diagnostic);
    assertFalse(diagnostic.contains("private"), diagnostic);
  }

  @Test
  void classifiesStartupReadinessTimeoutSeparately() {
    var startup = M3TableGroupRuntimeStartupFixture.startup(
        new TimeoutException("private-timeout"));

    assertEquals(M3TableGroupRuntime.StartupFailure.EVENT_HISTORY_READY_TIMEOUT, startup.reason());
    String diagnostic = RuntimeServer.failureDiagnostic(new IOException("outer-private", startup));
    assertTrue(diagnostic.contains("startup_failure=EVENT_HISTORY_READY_TIMEOUT"), diagnostic);
    assertFalse(diagnostic.contains("private"), diagnostic);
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
