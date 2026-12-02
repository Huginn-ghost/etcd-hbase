package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BootstrapPlanInputTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @TempDir Path directory;

  @Test
  void requestIdentifierDoesNotChangeTheCanonicalPlanDigestOrCandidateId() throws Exception {
    String configuration = m3Configuration();
    var first = plan(configuration, writeBootstrapInput("request-one", 7));
    var retry = plan(configuration, writeBootstrapInput("request-two", 7));

    assertEquals(first.digest(), retry.digest());
    assertEquals(first.operationIdCandidate(), retry.operationIdCandidate());
    assertEquals(first.confirmationFingerprint(), retry.confirmationFingerprint());
    assertEquals(
        "bootstrap-candidate-v1-" + first.digest().substring("sha256:".length()),
        first.operationIdCandidate());
    assertEquals(first.summary(), retry.summary());
    assertTrue(first.summary().contains("\"generation\":7"));
    assertFalse(first.summary().contains("request-one"));
    assertFalse(first.summary().contains("request-two"));
    var summary = JSON.readTree(first.summary());
    assertEquals("etcd-hbase/bootstrap-plan", summary.path("format").asText());
    assertEquals(1, summary.path("format_version").asInt());
    assertEquals(1, summary.path("input_schema_version").asInt());
    List<String> capabilities = new ArrayList<>();
    summary.path("required_capabilities").forEach(value -> capabilities.add(value.asText()));
    assertTrue(capabilities.contains("RESULT"));
    assertTrue(capabilities.contains("DECISION"));
    List<String> physicalTableCategories = new ArrayList<>();
    summary
        .path("physical_tables")
        .get(1)
        .path("record_categories")
        .forEach(value -> physicalTableCategories.add(value.asText()));
    assertTrue(physicalTableCategories.contains("CURRENT"));
    assertTrue(physicalTableCategories.contains("HISTORY"));
    assertEquals("SYNC_WAL", summary.path("durability").asText());
    assertEquals(1, summary.path("region_replication").asInt());
  }

  @Test
  void digestChangesWhenOutcomeRelevantInputsChange() throws Exception {
    String configuration = m3Configuration();
    var baseline = plan(configuration, writeBootstrapInput("request", 7));
    var changedGeneration = plan(configuration, writeBootstrapInput("request", 8));
    assertNotEquals(baseline.digest(), changedGeneration.digest());

    ObjectNode changedFamily =
        ((ObjectNode) JSON.readTree(Files.readString(Path.of(configuration)))).deepCopy();
    ObjectNode family =
        (ObjectNode)
            changedFamily.at(
                "/table_groups/0/history_candidates/1/tables/0/column_families/0");
    family.put("max_versions", family.get("max_versions").intValue() + 1);
    String changedConfiguration = writeConfiguration(changedFamily, "changed-family.json");
    var changedRetention = plan(changedConfiguration, writeBootstrapInput("request", 7));
    assertNotEquals(baseline.digest(), changedRetention.digest());

    ObjectNode changedPhysicalTable =
        ((ObjectNode) JSON.readTree(Files.readString(Path.of(configuration)))).deepCopy();
    ((ObjectNode)
            changedPhysicalTable.at("/table_groups/0/history_candidates/1/tables/0"))
        .put("table_name", "renamed_kv");
    var changedTableName =
        plan(writeConfiguration(changedPhysicalTable, "changed-table-name.json"),
            writeBootstrapInput("request", 7));
    assertNotEquals(baseline.digest(), changedTableName.digest());

    ObjectNode changedLayout =
        ((ObjectNode) JSON.readTree(Files.readString(Path.of(configuration)))).deepCopy();
    ((ObjectNode) changedLayout.withArray("table_groups").get(0))
        .put("history_layout", "SEPARATE_HISTORY_TABLE");
    var changedHistoryLayout =
        plan(writeConfiguration(changedLayout, "changed-layout.json"),
            writeBootstrapInput("request", 7));
    assertNotEquals(baseline.digest(), changedHistoryLayout.digest());

    ObjectNode changedProfile =
        ((ObjectNode) JSON.readTree(Files.readString(Path.of(configuration)))).deepCopy();
    ((ObjectNode) changedProfile.withArray("hbase_profiles").get(0))
        .put("quorum", "127.0.0.2");
    var changedBackendBinding =
        plan(writeConfiguration(changedProfile, "changed-profile.json"),
            writeBootstrapInput("request", 7));
    assertNotEquals(baseline.digest(), changedBackendBinding.digest());

    ObjectNode changedSalt =
        ((ObjectNode) JSON.readTree(Files.readString(Path.of(configuration)))).deepCopy();
    String saltProfileId = changedSalt.withArray("salt_profiles").get(0).path("id").asText();
    String changedSaltProfileId = saltProfileId + "_v2";
    ((ObjectNode) changedSalt.withArray("salt_profiles").get(0)).put("id", changedSaltProfileId);
    ((ObjectNode) changedSalt.withArray("table_groups").get(0))
        .put("salt_profile_id", changedSaltProfileId);
    var changedSaltBinding =
        plan(writeConfiguration(changedSalt, "changed-salt.json"),
            writeBootstrapInput("request", 7));
    assertNotEquals(baseline.digest(), changedSaltBinding.digest());

    var changedPins =
        plan(configuration, writeBootstrapInput("request", 7), "3:16:60000");
    assertNotEquals(baseline.digest(), changedPins.digest());
  }

  @Test
  void bootstrapIdentityBindsTheActualM3PlanFingerprint() throws Exception {
    ObjectNode original = (ObjectNode) JSON.readTree(Files.readString(Path.of(m3Configuration())));

    ObjectNode reorderedPermissions = original.deepCopy();
    ((ObjectNode) reorderedPermissions.at("/table_groups/0/system_table/identity_permissions/0"))
        .withArray("permissions")
        .removeAll()
        .add("WRITE")
        .add("READ");
    assertDifferentExecutionIdentity(original, reorderedPermissions, "permissions");

    ObjectNode reorderedCategories = original.deepCopy();
    var categories =
        ((ObjectNode) reorderedCategories.at("/table_groups/0/system_table"))
            .withArray("record_categories");
    var first = categories.get(0);
    categories.set(0, categories.get(1));
    categories.set(1, first);
    assertDifferentExecutionIdentity(original, reorderedCategories, "categories");

    ObjectNode changedHexCase = original.deepCopy();
    ((ObjectNode) changedHexCase.withArray("salt_profiles").get(0))
        .withArray("split_keys_hex")
        .set(9, "000A");
    assertDifferentExecutionIdentity(original, changedHexCase, "hex-case");
  }

  private void assertDifferentExecutionIdentity(
      ObjectNode original, ObjectNode changed, String scenario) throws Exception {
    var originalSource =
        TableGroupPlanFactory.create(InitializationFixtures.load(original), "local", null);
    var changedSource =
        TableGroupPlanFactory.create(InitializationFixtures.load(changed), "local", null);
    assertNotEquals(originalSource.fingerprint(), changedSource.fingerprint(), scenario);
    var originalTable =
        PlannedHBaseTable.from(originalSource, originalSource.tables().getFirst(), "cluster");
    var changedTable =
        PlannedHBaseTable.from(changedSource, changedSource.tables().getFirst(), "cluster");
    assertEquals(
        originalSource.fingerprint(),
        originalTable.descriptor().getValue("etcdhbase.m0.plan-fingerprint"));
    assertEquals(
        changedSource.fingerprint(),
        changedTable.descriptor().getValue("etcdhbase.m0.plan-fingerprint"));
    assertFalse(originalTable.matches(changedTable.descriptor()), scenario);

    String input = writeBootstrapInput("request", 7);
    var baseline = plan(writeConfiguration(original, scenario + "-original.json"), input);
    var changedPlan = plan(writeConfiguration(changed, scenario + "-changed.json"), input);
    assertNotEquals(
        baseline.confirmationFingerprint(), changedPlan.confirmationFingerprint(), scenario);
    assertNotEquals(baseline.digest(), changedPlan.digest(), scenario);
    assertNotEquals(baseline.operationIdCandidate(), changedPlan.operationIdCandidate(), scenario);
    assertEquals(
        "sha256:" + originalSource.fingerprint(),
        JSON.readTree(baseline.summary()).path("m3_plan_fingerprint").asText());
    assertEquals(
        "sha256:" + changedSource.fingerprint(),
        JSON.readTree(changedPlan.summary()).path("m3_plan_fingerprint").asText());
  }

  @Test
  void strictInputRejectsInvalidAndUnknownFieldsWithoutEchoingValues() throws Exception {
    var loader = new io.etcdhbase.admin.config.BootstrapPlanInputLoader();
    List<String> invalid =
        List.of(
            "{\"schema_version\":2,\"request_id\":\"private-marker\",\"generation\":1}",
            "{\"schema_version\":1,\"request_id\":\"private marker\",\"generation\":1}",
            "{\"schema_version\":1,\"request_id\":\"private-marker\",\"generation\":0}",
            "{\"schema_version\":1,\"request_id\":\"private-marker\",\"generation\":1,"
                + "\"private_marker\":true}",
            "{\"schema_version\":1,\"request_id\":\"first\",\"request_id\":"
                + "\"private-marker\",\"generation\":1}",
            "{\"schema_version\":1,\"request_id\":\"private-marker\",\"generation\":\"1\"}");
    for (String candidate : invalid) {
      var failure =
          org.junit.jupiter.api.Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  loader.load(
                      new ByteArrayInputStream(candidate.getBytes(StandardCharsets.UTF_8))));
      assertFalse(failure.getMessage().contains("private-marker"));
      assertFalse(failure.getMessage().contains("private marker"));
    }
  }

  @Test
  void m3ConfirmationStillCoversThePlanAndPinRegistryAndBootstrapIsPlanOnly() throws Exception {
    String configuration = m3Configuration();
    var planned = run(planArguments(configuration, null, "2:16:60000"), forbiddenApply());
    assertEquals(0, planned.status(), planned.error());
    String confirmation =
        planned.output().lines()
            .filter(line -> line.startsWith("confirmation_fingerprint: "))
            .findFirst()
            .orElseThrow()
            .substring("confirmation_fingerprint: ".length());

    var calls = new AtomicInteger();
    M3InitializeTablesCommand.ApplyOperation apply =
        (plan, pins) -> {
          calls.incrementAndGet();
          assertEquals(2, pins.shardCount());
          return new M3TableGroupInitializer.InitializationResult(
              List.of(), plan.source().fingerprint(), 1);
        };
    String[] accepted = {
      "init", "apply", "--config", configuration,
      "--confirm-table-group", "local", "--confirm-plan", confirmation,
      "--pin-registry", "2:16:60000"
    };
    var applied = run(accepted, apply);
    assertEquals(0, applied.status(), applied.error());
    assertEquals(1, calls.get());

    var changedPins =
        run(
            new String[] {
              "init", "apply", "--config", configuration,
              "--confirm-table-group", "local", "--confirm-plan", confirmation,
              "--pin-registry", "3:16:60000"
            },
            apply);
    assertEquals(2, changedPins.status());
    assertEquals(1, calls.get());

    String input = writeBootstrapInput("request", 7);
    var bootstrapApply =
        run(
            new String[] {
              "init", "apply", "--config", configuration,
              "--confirm-table-group", "local", "--confirm-plan", confirmation,
              "--pin-registry", "2:16:60000", "--bootstrap-input", input
            },
            apply);
    assertEquals(2, bootstrapApply.status());
    assertEquals(1, calls.get());
    assertFalse(bootstrapApply.error().contains(input));
  }

  @Test
  void planOutputRedactsRequestIdAndBackendCredentialMaterial() throws Exception {
    ObjectNode tree =
        ((ObjectNode) JSON.readTree(Files.readString(Path.of(m3Configuration())))).deepCopy();
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("authentication_mode", "CREDENTIAL_REFERENCE");
    profile.put("credential_reference", "secret://private-credential-marker");
    profile.put("quorum", "private-host-marker.invalid");
    ((ObjectNode) tree.withArray("table_groups").get(0))
        .put("identity_provider_id", "custom-sasl");
    String configuration = writeConfiguration(tree, "secure-config.json");
    String input = writeBootstrapInput("private-request-marker", 7);

    var result = run(planArguments(configuration, input, "2:16:60000"), forbiddenApply());

    assertEquals(0, result.status(), result.error());
    assertTrue(result.output().contains("bootstrap_plan_digest: sha256:"));
    assertTrue(
        result.output()
            .contains("bootstrap_operation_id_candidate: bootstrap-candidate-v1-"));
    assertFalse(result.output().contains("bootstrap_operation_id: "));
    assertFalse(result.output().contains("private-request-marker"));
    assertFalse(result.output().contains("private-credential-marker"));
    assertFalse(result.output().contains("private-host-marker"));
  }

  private String m3Configuration() throws Exception {
    ObjectNode tree = InitializationFixtures.example("native-cell-versions.json", "bootstrap_test");
    ((ObjectNode) tree.at("/table_groups/0/system_table"))
        .withArray("record_categories")
        .add("RESULT");
    return writeConfiguration(tree, "m3-config.json");
  }

  private String writeConfiguration(ObjectNode tree, String name) throws Exception {
    Path path = directory.resolve(name);
    Files.write(path, JSON.writeValueAsBytes(tree));
    return path.toString();
  }

  private String writeBootstrapInput(String requestId, long generation) throws Exception {
    ObjectNode input = JSON.createObjectNode();
    input.put("schema_version", 1);
    input.put("request_id", requestId);
    input.put("generation", generation);
    Path path = directory.resolve(requestId + "-bootstrap.json");
    Files.write(path, JSON.writeValueAsBytes(input));
    return path.toString();
  }

  private static Plan plan(String configuration, String input) {
    return plan(configuration, input, "2:16:60000");
  }

  private static Plan plan(String configuration, String input, String pinRegistry) {
    var result = run(planArguments(configuration, input, pinRegistry), forbiddenApply());
    assertEquals(0, result.status(), result.error());
    return new Plan(
        result.output().lines()
            .filter(line -> line.startsWith("bootstrap_plan_digest: "))
            .findFirst()
            .orElseThrow()
            .substring("bootstrap_plan_digest: ".length()),
        result.output().lines()
            .filter(line -> line.startsWith("bootstrap_operation_id_candidate: "))
            .findFirst()
            .orElseThrow()
            .substring("bootstrap_operation_id_candidate: ".length()),
        result.output().lines()
            .filter(line -> line.startsWith("bootstrap_plan_summary_json: "))
            .findFirst()
            .orElseThrow()
            .substring("bootstrap_plan_summary_json: ".length()),
        result.output().lines()
            .filter(line -> line.startsWith("confirmation_fingerprint: "))
            .findFirst()
            .orElseThrow()
            .substring("confirmation_fingerprint: ".length()));
  }

  private static String[] planArguments(String configuration, String input, String pinRegistry) {
    var arguments = new ArrayList<>(
        List.of("init", "plan", "--config", configuration, "--table-group", "local",
            "--pin-registry", pinRegistry));
    if (input != null) {
      arguments.add("--bootstrap-input");
      arguments.add(input);
    }
    return arguments.toArray(String[]::new);
  }

  private static M3InitializeTablesCommand.ApplyOperation forbiddenApply() {
    return (plan, pins) -> {
      throw new AssertionError("plan must not contact the backend");
    };
  }

  private static Result run(
      String[] arguments, M3InitializeTablesCommand.ApplyOperation operation) {
    var output = new ByteArrayOutputStream();
    var error = new ByteArrayOutputStream();
    int status =
        M3InitializeTablesCommand.run(
            arguments,
            new PrintStream(output, true, StandardCharsets.UTF_8),
            new PrintStream(error, true, StandardCharsets.UTF_8),
            operation);
    return new Result(
        status,
        output.toString(StandardCharsets.UTF_8),
        error.toString(StandardCharsets.UTF_8));
  }

  private record Plan(
      String digest, String operationIdCandidate, String summary, String confirmationFingerprint) {}

  private record Result(int status, String output, String error) {}
}
