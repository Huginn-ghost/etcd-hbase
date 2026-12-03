package io.etcdhbase.admin.bootstrap.registry;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.BootstrapPlan;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class BootstrapRegistryBindingTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final ObjectMapper CANONICAL_JSON =
      JsonMapper.builder()
          .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
          .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
          .build();

  @Test
  void targetKeyIsStableDomainSeparatedAndUnambiguous() {
    var target = new BootstrapTargetBinding("profile", "ns", "group", 7);
    var sameTarget = new BootstrapTargetBinding("profile", "ns", "group", 7);

    BootstrapRegistryKey key = BootstrapRegistryKey.forTarget(target);
    assertEquals(key, BootstrapRegistryKey.forTarget(sameTarget));
    assertEquals(32, key.rowKeyBytes().length);
    assertFalse(key.toString().contains(key.sha256Hex()));
    assertTrue(key.toString().contains("<redacted>"));

    byte[] mutableCopy = key.rowKeyBytes();
    mutableCopy[0] ^= 0x7f;
    assertEquals(key, BootstrapRegistryKey.forTarget(target));

    assertNotEquals(
        BootstrapRegistryKey.forTarget(new BootstrapTargetBinding("ab", "c", "group", 7)),
        BootstrapRegistryKey.forTarget(new BootstrapTargetBinding("a", "bc", "group", 7)));
    assertNotEquals(
        key, BootstrapRegistryKey.forTarget(new BootstrapTargetBinding("other", "ns", "group", 7)));
    assertNotEquals(
        key,
        BootstrapRegistryKey.forTarget(new BootstrapTargetBinding("profile", "other", "group", 7)));
    assertNotEquals(
        key,
        BootstrapRegistryKey.forTarget(new BootstrapTargetBinding("profile", "ns", "other", 7)));
    assertNotEquals(
        key,
        BootstrapRegistryKey.forTarget(new BootstrapTargetBinding("profile", "ns", "group", 8)));
  }

  @Test
  void bindingAndAdminReferencesEnforceTheirFieldBounds() {
    String maximumIdentifier = "a".repeat(64);
    assertEquals(
        maximumIdentifier,
        new BootstrapTargetBinding(maximumIdentifier, "ns", "group", 1).targetProfileId());
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapTargetBinding("a".repeat(65), "ns", "group", 1));
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapTargetBinding("profile", "n".repeat(65), "group", 1));
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapTargetBinding("profile", "ns", "g".repeat(65), 1));
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapTargetBinding("profile", "ns", "group", 0));
    String maximumRegistryProfile = "r" + "p".repeat(63);
    String maximumRegistryTable = "t" + "b".repeat(63);
    BootstrapRegistryConfiguration maximumConfiguration =
        new BootstrapRegistryConfiguration(
            maximumRegistryProfile,
            maximumRegistryTable,
            "secret://admin/registry-writer",
            "env://TARGET_DDL_ADMIN");
    assertEquals(maximumRegistryProfile, maximumConfiguration.registryProfileId());
    assertEquals(maximumRegistryTable, maximumConfiguration.registryTableName());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryConfiguration(
                "r" + "p".repeat(64),
                "bootstrap_registry",
                "secret://admin/registry-writer",
                "env://TARGET_DDL_ADMIN"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryConfiguration(
                "registry-admin",
                "t" + "b".repeat(64),
                "secret://admin/registry-writer",
                "env://TARGET_DDL_ADMIN"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryConfiguration(
                "registry-admin",
                "bootstrap_registry",
                "secret://" + "a".repeat(248),
                "env://TARGET_DDL_ADMIN"));
  }

  @Test
  void strictConfigurationAcceptsOnlyAdminReferencesAndRedactsThem() {
    BootstrapRegistryConfigurationLoader loader = new BootstrapRegistryConfigurationLoader();
    String valid =
        "{\"registry_profile_id\":\"registry-admin\","
            + "\"registry_table_name\":\"bootstrap_registry\","
            + "\"registry_writer_credential_reference\":\"secret://admin/registry-writer-marker\","
            + "\"target_table_ddl_credential_reference\":\"env://TARGET_DDL_ADMIN\"}";
    BootstrapRegistryConfiguration configuration = loadConfiguration(loader, valid);

    assertFalse(configuration.toString().contains("registry-writer-marker"));
    assertFalse(configuration.toString().contains("TARGET_DDL_ADMIN"));
    assertTrue(configuration.toString().contains("<redacted>"));

    List<String> invalid =
        List.of(
            valid.substring(0, valid.length() - 1) + ",\"password\":\"private-marker\"}",
            valid.substring(0, valid.length() - 1)
                + ",\"runtime_data_identity_reference\":\"env://RUNTIME_DATA\"}",
            valid.replace("secret://admin/registry-writer-marker", "plaintext-private-marker"),
            valid.replace("env://TARGET_DDL_ADMIN", "secret://admin/registry-writer-marker"),
            "{\"registry_profile_id\":\"first\",\"registry_profile_id\":\"second\","
                + "\"registry_table_name\":\"bootstrap_registry\","
                + "\"registry_writer_credential_reference\":\"secret://admin/writer\","
                + "\"target_table_ddl_credential_reference\":\"env://TARGET_DDL_ADMIN\"}");
    for (String candidate : invalid) {
      IllegalArgumentException failure =
          assertThrows(IllegalArgumentException.class, () -> loadConfiguration(loader, candidate));
      assertFalse(failure.getMessage().contains("private-marker"));
      assertFalse(failure.getMessage().contains("registry-writer-marker"));
    }
  }

  @Test
  void registryProfileAndWriterCannotAliasTheTargetAdministrationRoles() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    BootstrapRegistryConfiguration configuration = configuration();

    var sameProfile =
        new BootstrapRegistryConfiguration(
            context.target().targetProfileId(),
            "bootstrap_registry",
            "secret://admin/registry-writer",
            "env://TARGET_DDL_ADMIN");
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BootstrapRegistryRecord.newRegistration(
                sameProfile, context.target(), context.plan()));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryConfiguration(
                "registry-admin",
                "bootstrap_registry",
                "secret://admin/shared",
                "secret://admin/shared"));
    assertThrows(
        IllegalArgumentException.class,
        () -> configuration.requireSeparateFromRuntimeDataIdentity("secret://admin/registry-writer"));
    assertThrows(
        IllegalArgumentException.class,
        () -> configuration.requireSeparateFromRuntimeDataIdentity("env://TARGET_DDL_ADMIN"));
    assertDoesNotThrow(
        () -> configuration.requireSeparateFromRuntimeDataIdentity("secret://runtime/data"));
  }

  @Test
  void recordBindsTheCompleteJ55PlanAndFixedRegistryDescriptorContract() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    BootstrapRegistryRecord record =
        BootstrapRegistryRecord.newRegistration(configuration(), context.target(), context.plan());
    BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryRecord(
                record.recordVersion(),
                record.targetBinding(),
                record.plan(),
                "invalid operation id",
                record.phase(),
                record.registryTableContract()));
    byte[] encoded = codec.encode(record);
    String json = new String(encoded, StandardCharsets.UTF_8);

    assertEquals(BootstrapRegistryRecord.INITIAL_RECORD_VERSION, record.recordVersion());
    assertFalse(json.contains("auth_control_binding_fingerprint"));
    var v1Fields = new java.util.HashSet<String>();
    JSON.readTree(encoded).fieldNames().forEachRemaining(v1Fields::add);
    assertEquals(
        Set.of(
            "format",
            "record_version",
            "target_binding",
            "bootstrap_plan_summary_json",
            "bootstrap_plan_digest",
            "operation_id",
            "phase",
            "registry_table_contract"),
        v1Fields);
    assertEquals(record, codec.decode(encoded));
    assertArrayEquals(encoded, codec.encode(codec.decode(encoded)));
    assertRecordPhaseTransitions(record, codec);
    assertEquals(context.plan().operationIdCandidate(), record.operationId());
    String persistedId = changeLastHexCharacter(record.operationId());
    BootstrapRegistryRecord persistedRecord =
        new BootstrapRegistryRecord(
            record.recordVersion(),
            record.targetBinding(),
            record.plan(),
            persistedId,
            record.phase(),
            record.registryTableContract());
    BootstrapRegistryRecord decodedPersistedRecord =
        codec.decode(codec.encode(persistedRecord));
    assertEquals(persistedRecord, decodedPersistedRecord);
    assertEquals(persistedId, decodedPersistedRecord.operationId());
    assertTrue(json.contains("\"phase\":\"NEW\""));
    assertTrue(json.contains("\"family\":\"b\""));
    assertTrue(json.contains("\"qualifier\":\"r\""));
    assertTrue(json.contains("\"max_versions\":1"));
    assertTrue(json.contains("\"ttl_seconds\":-1"));
    assertTrue(json.contains("\"durability\":\"SYNC_WAL\""));
    assertEquals(
        BootstrapRegistryKey.forTarget(context.target()),
        record.key());
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapRegistryTableContract("b", "r", 2, -1, "SYNC_WAL"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapRegistryTableContract("b", "r", 1, 3600, "SYNC_WAL"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new BootstrapRegistryTableContract("b", "r", 1, -1, "ASYNC_WAL"));

    var mismatchedTarget =
        new BootstrapTargetBinding(
            context.target().targetProfileId(),
            context.target().namespace(),
            context.target().tableGroupId(),
            context.target().generation() + 1);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BootstrapRegistryRecord.newRegistration(
                configuration(), mismatchedTarget, context.plan()));
  }

  private static void assertRecordPhaseTransitions(
      BootstrapRegistryRecord record, BootstrapRegistryRecordCodec codec) {
    BootstrapRegistryRecord tablesCreated = record.markTablesCreated();
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, tablesCreated.phase());
    assertEquals(record.operationId(), tablesCreated.operationId());
    assertEquals(tablesCreated, codec.decode(codec.encode(tablesCreated)));

    String authControlFingerprint = "sha256:" + "ab".repeat(32);
    BootstrapRegistryRecord metadataReady =
        tablesCreated.markMetadataReady(authControlFingerprint);
    byte[] metadataReadyBytes = codec.encode(metadataReady);
    String metadataReadyJson = new String(metadataReadyBytes, StandardCharsets.UTF_8);
    assertEquals(BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION, metadataReady.recordVersion());
    assertEquals(BootstrapRegistryPhase.METADATA_READY, metadataReady.phase());
    assertEquals(authControlFingerprint, metadataReady.authControlBindingFingerprint());
    assertTrue(metadataReadyJson.contains("\"auth_control_binding_fingerprint\""));
    assertEquals(metadataReady, codec.decode(metadataReadyBytes));
    assertArrayEquals(metadataReadyBytes, codec.encode(codec.decode(metadataReadyBytes)));
    assertEquals(metadataReady, metadataReady.markMetadataReady(authControlFingerprint));
    assertThrows(
        IllegalStateException.class,
        () -> metadataReady.markMetadataReady("sha256:" + "cd".repeat(32)));

    BootstrapRegistryRecord active = metadataReady.markActive();
    byte[] activeBytes = codec.encode(active);
    assertEquals(BootstrapRegistryRecord.ACTIVE_RECORD_VERSION, active.recordVersion());
    assertEquals(BootstrapRegistryPhase.ACTIVE, active.phase());
    assertEquals(authControlFingerprint, active.authControlBindingFingerprint());
    assertEquals(active, codec.decode(activeBytes));
    assertArrayEquals(activeBytes, codec.encode(codec.decode(activeBytes)));
    assertEquals(active, active.markActive());
    assertEquals(active, active.markMetadataReady(authControlFingerprint));
    assertThrows(IllegalStateException.class, tablesCreated::markActive);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryRecord(
                record.recordVersion(),
                record.targetBinding(),
                record.plan(),
                record.operationId(),
                BootstrapRegistryPhase.METADATA_READY,
                record.registryTableContract()));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BootstrapRegistryRecord(
                BootstrapRegistryRecord.ACTIVE_RECORD_VERSION,
                record.targetBinding(),
                record.plan(),
                record.operationId(),
                BootstrapRegistryPhase.ACTIVE,
                record.registryTableContract(),
                "sha256:invalid"));
  }

  @Test
  void activeMarkerReadbackResolvesUnknownAcknowledgementAndRejectsAnotherOperation()
      throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    BootstrapRegistryRecord active = BootstrapRegistryRecord
        .newRegistration(configuration(), context.target(), context.plan())
        .markTablesCreated()
        .markMetadataReady("sha256:" + "ab".repeat(32))
        .markActive();
    InMemorySystemRecordStore records = new InMemorySystemRecordStore();
    records.failNextCreateAfterCommit = true;

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      assertEquals(active, BootstrapActivationStore.publish(records, active, scope).join());
      assertEquals(active, BootstrapActivationStore.read(records, context.target(), scope)
          .join().orElseThrow());

      BootstrapRegistryRecord conflicting = new BootstrapRegistryRecord(
          BootstrapRegistryRecord.ACTIVE_RECORD_VERSION,
          active.targetBinding(),
          active.plan(),
          active.operationId() + ":other",
          BootstrapRegistryPhase.ACTIVE,
          active.registryTableContract(),
          active.authControlBindingFingerprint());
      CompletionException conflict = assertThrows(CompletionException.class,
          () -> BootstrapActivationStore.publish(records, conflicting, scope).join());
      assertTrue(conflict.getCause().getMessage().contains("conflicts"));
      assertEquals(active, BootstrapActivationStore.read(records, context.target(), scope)
          .join().orElseThrow());
    }

    assertNotEquals(
        BootstrapActivationStore.identity(context.target()),
        BootstrapActivationStore.identity(new BootstrapTargetBinding(
            context.target().targetProfileId(), context.target().namespace(),
            context.target().tableGroupId(), context.target().generation() + 1)));
  }

  @Test
  void codecRejectsUnsupportedVersionsDuplicateFieldsAndNonCanonicalJson() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    BootstrapRegistryRecord record =
        BootstrapRegistryRecord.newRegistration(configuration(), context.target(), context.plan());
    BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();
    String encoded = new String(codec.encode(record), StandardCharsets.UTF_8);

    assertThrows(
        IllegalArgumentException.class,
        () -> codec.decode(encoded.replace("\"record_version\":1", "\"record_version\":2")
            .getBytes(StandardCharsets.UTF_8)));
    assertThrows(
        IllegalArgumentException.class,
        () -> codec.decode((encoded.substring(0, encoded.length() - 1) + ",\"phase\":\"NEW\"}")
            .getBytes(StandardCharsets.UTF_8)));
    assertThrows(
        IllegalArgumentException.class,
        () -> codec.decode((" " + encoded).getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  void planReferenceRequiresTheJ55aSummaryVersionAndDigestContract() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    ObjectNode summary =
        (ObjectNode) JSON.readTree(context.plan().canonicalSummary());
    summary.put("format_version", BootstrapPlan.FORMAT_VERSION + 1);

    assertThrows(
        IllegalArgumentException.class,
        () -> planReference(CANONICAL_JSON.writeValueAsString(summary)));

    ObjectNode unsupportedInputSchema =
        (ObjectNode) JSON.readTree(context.plan().canonicalSummary());
    unsupportedInputSchema.put(
        "input_schema_version", BootstrapPlanInput.CURRENT_SCHEMA_VERSION + 1);
    assertThrows(
        IllegalArgumentException.class,
        () -> planReference(CANONICAL_JSON.writeValueAsString(unsupportedInputSchema)));

    String canonicalSummary = context.plan().canonicalSummary();
    String digest = context.plan().digest();
    BootstrapPlanReference restored =
        BootstrapPlanReference.fromStored(canonicalSummary, digest);
    assertEquals(context.plan().operationIdCandidate(), restored.operationIdCandidate());
    assertThrows(
        IllegalArgumentException.class,
        () -> BootstrapPlanReference.fromStored(canonicalSummary, changeLastHexCharacter(digest)));
  }

  @Test
  void planReferenceAcceptsM3FingerprintAndValidatesPersistedRecords() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    ObjectNode summary = (ObjectNode) JSON.readTree(context.plan().canonicalSummary());
    assertEquals(context.m3Fingerprint(), summary.get("m3_plan_fingerprint").textValue());
    String canonicalSummary = canonicalJson(summary);
    BootstrapPlanReference reference = planReference(canonicalSummary);
    BootstrapRegistryRecord record =
        BootstrapRegistryRecord.newRegistration(configuration(), context.target(), reference);
    BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();
    byte[] encoded = codec.encode(record);
    assertEquals(record, codec.decode(encoded));
    assertEquals(canonicalSummary, codec.decode(encoded).plan().canonicalSummaryJson());

    ObjectNode wire = (ObjectNode) JSON.readTree(encoded);
    ObjectNode tampered = summary.deepCopy();
    tampered.put("m3_plan_fingerprint", changeLastHexCharacter(context.m3Fingerprint()));
    wire.put("bootstrap_plan_summary_json", canonicalJson(tampered));
    assertThrows(
        IllegalArgumentException.class,
        () -> codec.decode(canonicalJson(wire).getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  void planReferenceRejectsMalformedM3FingerprintsAndUnknownRootFields() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    ObjectNode summary = (ObjectNode) JSON.readTree(context.plan().canonicalSummary());
    for (String invalid :
        List.of(
            "",
            "sha256:" + "a".repeat(63),
            "sha256:" + "A".repeat(64),
            "sha512:" + "a".repeat(64),
            "sha256:" + "g".repeat(64))) {
      summary.put("m3_plan_fingerprint", invalid);
      assertThrows(
          IllegalArgumentException.class, () -> planReference(canonicalJson(summary)));
    }
    summary.putNull("m3_plan_fingerprint");
    assertThrows(
        IllegalArgumentException.class, () -> planReference(canonicalJson(summary)));
    summary.put("m3_plan_fingerprint", 123);
    assertThrows(
        IllegalArgumentException.class, () -> planReference(canonicalJson(summary)));
    BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();
    BootstrapRegistryRecord record =
        BootstrapRegistryRecord.newRegistration(configuration(), context.target(), context.plan());
    ObjectNode wire = (ObjectNode) JSON.readTree(codec.encode(record));
    String malformedSummary = canonicalJson(summary);
    wire.put("bootstrap_plan_summary_json", malformedSummary);
    wire.put("bootstrap_plan_digest", sha256Digest(malformedSummary));
    assertThrows(
        IllegalArgumentException.class,
        () -> codec.decode(canonicalJson(wire).getBytes(StandardCharsets.UTF_8)));

    summary.remove("m3_plan_fingerprint");
    assertThrows(
        IllegalArgumentException.class, () -> planReference(canonicalJson(summary)));
    summary.put("m3_plan_fingerprint", context.m3Fingerprint());
    summary.put("future_root_field", "unsupported");
    assertThrows(
        IllegalArgumentException.class, () -> planReference(canonicalJson(summary)));
  }

  @Test
  void planReferenceRejectsUnknownFieldsEvenWhenTheSummaryDigestMatches() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    ObjectNode summary =
        (ObjectNode) JSON.readTree(context.plan().canonicalSummary());
    ((ObjectNode) summary.get("hbase_profile"))
        .put("future_credential_reference", "secret://test/private-marker");

    assertThrows(
        IllegalArgumentException.class,
        () -> planReference(CANONICAL_JSON.writeValueAsString(summary)));
  }

  @Test
  void codecEnforcesTheExact64KiBBoundary() throws Exception {
    PlanContext context = context(7, "bootstrap-request", 2);
    BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();
    BootstrapRegistryConfiguration configuration = configuration();
    BootstrapPlanReference paddedPlan = withNamespaceTablePadding(context.plan(), 0);
    BootstrapRegistryRecord baseRecord =
        BootstrapRegistryRecord.newRegistration(configuration, context.target(), paddedPlan);
    int paddingBytes =
        BootstrapRegistryRecordCodec.MAX_RECORD_BYTES - codec.encode(baseRecord).length;

    byte[] atLimit =
        codec.encode(
            BootstrapRegistryRecord.newRegistration(
                configuration,
                context.target(),
                withNamespaceTablePadding(context.plan(), paddingBytes)));
    assertEquals(BootstrapRegistryRecordCodec.MAX_RECORD_BYTES, atLimit.length);
    assertEquals(
        atLimit.length,
        codec.encode(codec.decode(atLimit)).length);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            codec.encode(
                BootstrapRegistryRecord.newRegistration(
                    configuration,
                    context.target(),
                    withNamespaceTablePadding(context.plan(), paddingBytes + 1))));
    assertThrows(
        IllegalArgumentException.class,
        () -> codec.decode(new byte[BootstrapRegistryRecordCodec.MAX_RECORD_BYTES + 1]));
  }

  @Test
  void samePlanIsReusableButAChangedDigestConflictsWithoutPersistence() throws Exception {
    PlanContext first = context(7, "request-one", 2);
    PlanContext retry = context(7, "request-two", 2);
    PlanContext changedPlan = context(7, "request-three", 3);
    BootstrapRegistryConfiguration configuration = configuration();
    BootstrapRegistryRecord stored =
        BootstrapRegistryRecord.newRegistration(configuration, first.target(), first.plan());
    BootstrapRegistryRecord samePlan =
        BootstrapRegistryRecord.newRegistration(configuration, retry.target(), retry.plan());
    BootstrapRegistryRecord differentPlan =
        BootstrapRegistryRecord.newRegistration(
            configuration, changedPlan.target(), changedPlan.plan());

    assertEquals(
        BootstrapRegistryDecision.NEW,
        BootstrapRegistryDecision.classify(Optional.empty(), stored));
    assertEquals(
        BootstrapRegistryDecision.REUSE_EXISTING,
        BootstrapRegistryDecision.classify(Optional.of(stored), samePlan));
    BootstrapRegistryRecord tablesCreated = stored.markTablesCreated();
    assertEquals(
        BootstrapRegistryDecision.REUSE_EXISTING,
        BootstrapRegistryDecision.classify(Optional.of(tablesCreated), samePlan));
    assertEquals(stored.operationId(), tablesCreated.operationId());
    String persistedId = changeLastHexCharacter(stored.operationId());
    BootstrapRegistryRecord storedWithPersistedId =
        new BootstrapRegistryRecord(
            stored.recordVersion(),
            stored.targetBinding(),
            stored.plan(),
            persistedId,
            stored.phase(),
            stored.registryTableContract());
    assertEquals(
        BootstrapRegistryDecision.REUSE_EXISTING,
        BootstrapRegistryDecision.classify(Optional.of(storedWithPersistedId), samePlan));
    assertEquals(persistedId, storedWithPersistedId.operationId());
    BootstrapRegistryRecord metadataReady =
        stored.markTablesCreated().markMetadataReady("sha256:" + "ef".repeat(32));
    assertEquals(
        BootstrapRegistryDecision.REUSE_EXISTING,
        BootstrapRegistryDecision.classify(Optional.of(metadataReady), samePlan));
    assertEquals(
        BootstrapRegistryDecision.CONFLICT,
        BootstrapRegistryDecision.classify(Optional.of(stored), differentPlan));
    assertEquals(stored.plan().digest(), samePlan.plan().digest());
    assertNotEquals(stored.plan().digest(), differentPlan.plan().digest());
  }

  @Test
  void encodedPlanSummaryAndDiagnosticStringsDoNotExposeCredentialMaterial() throws Exception {
    ObjectNode config = initializationConfiguration();
    ObjectNode profile = (ObjectNode) config.withArray("hbase_profiles").get(0);
    profile.put("authentication_mode", "CREDENTIAL_REFERENCE");
    profile.put("credential_reference", "secret://private-credential-marker");
    profile.put("quorum", "private-host-marker.invalid");
    PlanContext context = context(config, 7, "request", 2);
    BootstrapRegistryConfiguration registryConfiguration =
        new BootstrapRegistryConfiguration(
            "registry-admin",
            "bootstrap_registry",
            "secret://private-registry-writer-marker",
            "env://TARGET_DDL_ADMIN");
    BootstrapRegistryRecord record =
        BootstrapRegistryRecord.newRegistration(
            registryConfiguration, context.target(), context.plan());
    String encoded =
        new String(new BootstrapRegistryRecordCodec().encode(record), StandardCharsets.UTF_8);

    assertFalse(encoded.contains("private-credential-marker"));
    assertFalse(encoded.contains("private-host-marker"));
    assertFalse(encoded.contains("private-registry-writer-marker"));
    assertFalse(context.plan().canonicalSummary().contains("private-credential-marker"));
    assertFalse(context.plan().canonicalSummary().contains("private-host-marker"));
    assertFalse(registryConfiguration.toString().contains("private-registry-writer-marker"));
    assertFalse(record.toString().contains("private-credential-marker"));
    assertFalse(record.plan().toString().contains(record.plan().digest()));
    assertFalse(record.plan().toString().contains(record.plan().operationIdCandidate()));
    assertFalse(record.toString().contains(record.operationId()));
  }

  private static BootstrapRegistryConfiguration configuration() {
    return new BootstrapRegistryConfiguration(
        "registry-admin",
        "bootstrap_registry",
        "secret://admin/registry-writer",
        "env://TARGET_DDL_ADMIN");
  }

  private static BootstrapRegistryConfiguration loadConfiguration(
      BootstrapRegistryConfigurationLoader loader, String json) {
    return loader.load(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
  }

  private static PlanContext context(long generation, String requestId, int pinShards)
      throws Exception {
    return context(initializationConfiguration(), generation, requestId, pinShards);
  }

  private static PlanContext context(
      ObjectNode configurationTree, long generation, String requestId, int pinShards)
      throws Exception {
    InitializationConfiguration configuration =
        new InitializationConfigurationLoader()
            .load(new ByteArrayInputStream(JSON.writeValueAsBytes(configurationTree)));
    var source = TableGroupPlanFactory.create(configuration, "local", null);
    BootstrapPlan plan =
        BootstrapPlan.create(
            M3TableGroupPlan.from(source),
            new SnapshotPinConfiguration(pinShards, 16, Duration.ofMillis(60_000)),
            new BootstrapPlanInput(1, requestId, generation));
    var target =
        new BootstrapTargetBinding(
            source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), generation);
    return new PlanContext(plan, target, "sha256:" + source.fingerprint());
  }

  private static ObjectNode initializationConfiguration() throws Exception {
    Path path = Path.of("..", "config", "examples", "j05", "native-cell-versions.json");
    ObjectNode configuration = (ObjectNode) JSON.readTree(Files.readAllBytes(path));
    ((ObjectNode) configuration.withArray("table_groups").get(0).get("system_table"))
        .withArray("record_categories")
        .add("RESULT");
    return configuration;
  }

  private static BootstrapPlanReference withNamespaceTablePadding(BootstrapPlan plan, int bytes)
      throws Exception {
    ObjectNode summary = (ObjectNode) JSON.readTree(plan.canonicalSummary());
    ((ArrayNode) summary.get("configured_namespace_tables")).add("x".repeat(bytes));
    return planReference(CANONICAL_JSON.writeValueAsString(summary));
  }

  private static String canonicalJson(ObjectNode value) throws Exception {
    return CANONICAL_JSON.writeValueAsString(JSON.convertValue(value, Object.class));
  }

  private static BootstrapPlanReference planReference(String summary) throws Exception {
    return BootstrapPlanReference.fromStored(summary, sha256Digest(summary));
  }

  private static String sha256Digest(String summary) throws Exception {
    return "sha256:"
        + HexFormat.of()
            .formatHex(
                MessageDigest.getInstance("SHA-256")
                    .digest(summary.getBytes(StandardCharsets.UTF_8)));
  }

  private static String changeLastHexCharacter(String value) {
    int lastIndex = value.length() - 1;
    char replacement = value.charAt(lastIndex) == '0' ? '1' : '0';
    return value.substring(0, lastIndex) + replacement;
  }

  private record PlanContext(
      BootstrapPlan plan, BootstrapTargetBinding target, String m3Fingerprint) {}

  private record RecordIdentity(SystemRecordType type, ByteKey identity) {}

  private static final class InMemorySystemRecordStore implements SystemRecordStore {
    private final Map<RecordIdentity, ByteKey> values = new HashMap<>();
    private boolean failNextCreateAfterCommit;

    @Override
    public CompletableFuture<Optional<ByteKey>> read(
        SystemRecordType type, ByteKey identity, RequestScope scope) {
      return CompletableFuture.completedFuture(
          Optional.ofNullable(values.get(new RecordIdentity(type, identity))));
    }

    @Override
    public int bucket(SystemRecordType type, ByteKey identity) {
      return 0;
    }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
      RecordIdentity key = new RecordIdentity(type, identity);
      ByteKey existing = values.putIfAbsent(key, value);
      if (existing == null) {
        if (failNextCreateAfterCommit) {
          failNextCreateAfterCommit = false;
          return CompletableFuture.failedFuture(new IllegalStateException("acknowledgement lost"));
        }
        return CompletableFuture.completedFuture(CreateResult.CREATED);
      }
      return CompletableFuture.completedFuture(
          existing.equals(value) ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(
        SystemRecordType type,
        ByteKey identity,
        Optional<ByteKey> expected,
        ByteKey replacement,
        RequestScope scope) {
      RecordIdentity key = new RecordIdentity(type, identity);
      ByteKey existing = values.get(key);
      if (!expected.equals(Optional.ofNullable(existing))) {
        return CompletableFuture.completedFuture(false);
      }
      values.put(key, replacement);
      return CompletableFuture.completedFuture(true);
    }
  }
}
