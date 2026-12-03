package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.M3InitializeTablesCommand.BootstrapAction;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.AuthControl;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.ClientProfile;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.CredentialSource;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.Identity;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BootstrapCommandParsingTest {
  private static final ObjectMapper JSON = new ObjectMapper()
      .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .setSerializationInclusion(JsonInclude.Include.NON_NULL);
  @TempDir Path directory;

  @Test
  void actionsUseBootstrapPlanConfirmationAndRejectIncompleteInputs() throws Exception {
    Fixture fixture = fixture();
    var calls = new AtomicInteger();
    M3InitializeTablesCommand.BootstrapOperation operation =
        (action, plan, pins, input, initialization, operator, output) -> {
          calls.incrementAndGet();
          output.println("executed=" + action);
        };
    Result plan = run(args("plan", fixture, null, false), operation);
    assertEquals(0, plan.code(), plan.error());
    assertTrue(plan.output().contains("backend_contacted: false"));
    String digest = plan.output().lines().filter(line -> line.startsWith("bootstrap_plan_digest: "))
        .findFirst().orElseThrow().substring("bootstrap_plan_digest: ".length());
    assertEquals(2, run(args("apply", fixture, digest, false), operation).code());
    assertEquals(2, run(args("resume", fixture, "sha256:" + "0".repeat(64), true), operation).code());
    assertEquals(0, calls.get());
    for (String action : List.of("apply", "status", "resume")) {
      Result accepted = run(args(action, fixture, digest, true), operation);
      assertEquals(0, accepted.code(), accepted.error());
      assertTrue(accepted.output().contains("executed=" + BootstrapAction.valueOf(action.toUpperCase())));
    }
    assertEquals(3, calls.get());
  }

  private Fixture fixture() throws Exception {
    ObjectNode tree = InitializationFixtures.example("native-cell-versions.json", "target_namespace");
    ObjectNode target = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    target.put("id", "target");
    target.put("authentication_mode", "CREDENTIAL_REFERENCE");
    target.put("credential_reference", "env://RUNTIME");
    ObjectNode registryProfile = target.deepCopy();
    registryProfile.put("id", "registry");
    registryProfile.put("namespace", "registry_namespace");
    registryProfile.put("credential_reference", "env://REGISTRY_RUNTIME");
    tree.withArray("hbase_profiles").add(registryProfile);
    ObjectNode authProfile = target.deepCopy();
    authProfile.put("id", "auth");
    authProfile.put("namespace", "auth_namespace");
    authProfile.put("credential_reference", "env://AUTH_RUNTIME");
    tree.withArray("hbase_profiles").add(authProfile);
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("hbase_profile_id", "target");
    group.put("identity_provider_id", "management");
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    Path configuration = directory.resolve("init.json");
    Files.write(configuration, JSON.writeValueAsBytes(tree));
    Path bootstrap = directory.resolve("bootstrap.json");
    Files.writeString(bootstrap, "{\"schema_version\":1,\"request_id\":\"test\",\"generation\":1}");
    var clients = List.of(new ClientProfile("registry", "registry", "/etc/hbase-site.xml", "kerberos-password", null),
        new ClientProfile("target", "target", "/etc/hbase-site.xml", "kerberos-password", null),
        new ClientProfile("auth", "auth", "/etc/hbase-site.xml", "kerberos-password", null));
    var operator = new BootstrapOperatorConfiguration(1, null,
        new BootstrapRegistryConfiguration("registry", "bootstrap_registry", "env://WRITER",
            "env://DDL", "env://READER"), clients,
        identity("reader", "registry", "env://READER"), identity("writer", "registry", "env://WRITER"),
        identity("ddl", "target", "env://DDL"), identity("management", "target", "env://MANAGEMENT"),
        identity("auth-admin", "auth", "env://AUTH_ADMIN"), identity("auth-service", "auth", "env://AUTH_SERVICE"),
        new AuthControl("auth", "crc32-sixteen-buckets", "auth_control", "example"));
    Path operatorPath = directory.resolve("operator.json");
    Files.write(operatorPath, JSON.writeValueAsBytes(operator));
    return new Fixture(configuration, bootstrap, operatorPath);
  }

  private static Identity identity(String provider, String client, String reference) {
    return new Identity(provider, client, CredentialSource.CREDENTIAL_REFERENCE, reference, null);
  }

  private static String[] args(String action, Fixture fixture, String digest, boolean includeOperator) {
    var args = new ArrayList<>(List.of("init", action, "--config", fixture.config().toString(),
        "--bootstrap-input", fixture.bootstrap().toString(), "--pin-registry", "2:16:60000"));
    if (action.equals("plan") || action.equals("status")) args.addAll(List.of("--table-group", "local"));
    else args.addAll(List.of("--confirm-table-group", "local", "--confirm-plan", digest));
    if (includeOperator) args.addAll(List.of("--bootstrap-operator-config", fixture.operator().toString()));
    return args.toArray(String[]::new);
  }

  private static Result run(String[] args, M3InitializeTablesCommand.BootstrapOperation operation) {
    var output = new ByteArrayOutputStream();
    var error = new ByteArrayOutputStream();
    int code = M3InitializeTablesCommand.run(args, new PrintStream(output), new PrintStream(error),
        (plan, pins) -> { throw new AssertionError("unexpected development apply"); }, operation);
    return new Result(code, output.toString(), error.toString());
  }

  private record Fixture(Path config, Path bootstrap, Path operator) {}
  private record Result(int code, String output, String error) {}
}
