package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.KeepDeletedCells;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

class BootstrapTableGroupCompatibilityEvaluatorTest {
  private static final String CLUSTER_ID = "compatibility-test-cluster";
  private static final BootstrapRegistryConfiguration REGISTRY_CONFIGURATION =
      new BootstrapRegistryConfiguration(
          "registry-admin",
          "bootstrap_operations",
          "secret://test/registry-reader",
          "env://TARGET_TABLE_DDL");
  private static final Duration PIN_LEASE = Duration.ofSeconds(60);
  private static final List<FormatMarker> CAPABILITY_FORMATS =
      List.of(
          new FormatMarker("etcdhbase.m4.auxiliary-format", List.of("1", "2", "3")),
          new FormatMarker("etcdhbase.m4.event-index-format", List.of("1")),
          new FormatMarker("etcdhbase.m5.compaction-format", List.of("1")),
          new FormatMarker("etcdhbase.m5.maintenance-alarm-format", List.of("1")),
          new FormatMarker("etcdhbase.m5.deployment-binding-format", List.of("1")),
          new FormatMarker("etcdhbase.m5.member-directory-format", List.of("1")));
  private static final List<SupportedCapability> SUPPORTED_CAPABILITIES =
      List.of(
          new SupportedCapability(
              "auxiliary records",
              "etcdhbase.m4.auxiliary-format",
              CommitState.AUXILIARY_FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              SystemTableBinding::withAuxiliaryCapability),
          new SupportedCapability(
              "lease bindings",
              "etcdhbase.m4.auxiliary-format",
              CommitState.LEASE_BINDING_FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              (binding, descriptor) ->
                  binding.withLeaseBindingCapability(
                      binding.withAuxiliaryCapability(descriptor))),
          new SupportedCapability(
              "lease expiry checkpoints",
              "etcdhbase.m4.auxiliary-format",
              CommitState.LEASE_EXPIRY_FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              (binding, descriptor) ->
                  binding.withLeaseExpiryCheckpointCapability(
                      binding.withLeaseBindingCapability(
                          binding.withAuxiliaryCapability(descriptor)))),
          new SupportedCapability(
              "event revision index",
              "etcdhbase.m4.event-index-format",
              CommitState.EVENT_INDEX_FORMAT_VERSION,
              CommitState.LEASE_EXPIRY_FORMAT_VERSION,
              (binding, descriptor) ->
                  binding.withEventRevisionIndexCapability(
                      binding.withLeaseExpiryCheckpointCapability(
                          binding.withLeaseBindingCapability(
                              binding.withAuxiliaryCapability(descriptor))))),
          new SupportedCapability(
              "compaction",
              "etcdhbase.m5.compaction-format",
              CommitState.FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              SystemTableBinding::withCompactionCapability),
          new SupportedCapability(
              "maintenance alarms",
              "etcdhbase.m5.maintenance-alarm-format",
              CommitState.FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              SystemTableBinding::withMaintenanceAlarmCapability),
          new SupportedCapability(
              "deployment bindings",
              "etcdhbase.m5.deployment-binding-format",
              CommitState.FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              (binding, descriptor) -> withDeploymentBindingCapability(descriptor)),
          new SupportedCapability(
              "member directory",
              "etcdhbase.m5.member-directory-format",
              CommitState.FORMAT_VERSION,
              CommitState.FORMAT_VERSION,
              SystemTableBinding::withMemberDirectoryCapability));

  @Test
  void completeBootstrapEvidenceIsCompatibleForBothHistoryLayouts() throws Exception {
    for (String fixture : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixture, 17, true);

      var evaluation = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
          BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
          BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

      assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          evaluation.readCompatibility(), fixture);
      assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          evaluation.writeCompatibility(), fixture);
      assertTrue(evaluation.reasons().isEmpty(), fixture);
    }
  }

  @Test
  void runtimeAdmissionRequiresTheExactActiveMarkerForBothHistoryLayouts() throws Exception {
    String authControlFingerprint = "sha256:" + "ab".repeat(32);
    for (String fixture : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixture, 17, true);
      BootstrapRegistryRecord active = value.operation()
          .markMetadataReady(authControlFingerprint)
          .markActive();
      SnapshotPinConfiguration pins = new SnapshotPinConfiguration(2, 16, PIN_LEASE);

      assertThrows(IllegalStateException.class, () ->
          BootstrapRuntimeAdmission.requireRuntimeAdmission(
              value.tableGroupPlan(),
              pins,
              Optional.of(CLUSTER_ID),
              value.descriptors(),
              Optional.empty(),
              Optional.of(value.controlState()),
              Optional.of(authControlFingerprint),
              17L),
          fixture + " must reject a missing ACTIVE marker");

      BootstrapRegistryRecord mismatched = new BootstrapRegistryRecord(
          active.recordVersion(),
          active.targetBinding(),
          active.plan(),
          active.operationId() + ":other",
          active.phase(),
          active.registryTableContract(),
          active.authControlBindingFingerprint());
      assertThrows(IllegalStateException.class, () ->
          BootstrapRuntimeAdmission.requireRuntimeAdmission(
              value.tableGroupPlan(),
              pins,
              Optional.of(CLUSTER_ID),
              value.descriptors(),
              Optional.of(mismatched),
              Optional.of(value.controlState()),
              Optional.of(authControlFingerprint),
              17L),
          fixture + " must reject an ACTIVE marker for another operation");

      BootstrapRuntimeAdmission.requireRuntimeAdmission(
          value.tableGroupPlan(),
          pins,
          Optional.of(CLUSTER_ID),
          value.descriptors(),
          Optional.of(active),
          Optional.of(value.controlState()),
          Optional.of(authControlFingerprint),
          17L);
      for (Optional<String> wrong : List.of(Optional.<String>empty(),
          Optional.of("sha256:" + "cd".repeat(32)))) {
        assertThrows(IllegalStateException.class, () ->
            BootstrapRuntimeAdmission.requireRuntimeAdmission(value.tableGroupPlan(), pins,
                Optional.of(CLUSTER_ID), value.descriptors(), Optional.of(active),
                Optional.of(value.controlState()), wrong, 17L), fixture);
      }
    }
  }

  @Test
  void legacyDescriptorsRemainReadableButNeverBecomeWriteCompatible() throws Exception {
    for (String fixture : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixture, 17, false);

      var evaluation = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
          BootstrapTableGroupCompatibilityEvaluator.Evidence.notRead(),
          BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

      assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          evaluation.readCompatibility(), fixture);
      assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
          evaluation.writeCompatibility(), fixture);
      assertTrue(evaluation.reasons().contains(
          BootstrapFormatDescriptorEvaluator.Reason.LEGACY_FORMAT_READ_ONLY), fixture);
    }
  }

  @Test
  void rejectsGenerationAndPlanMismatchesAgainstPersistedEvidence() throws Exception {
    Fixture value = fixture("native-cell-versions.json", 17, true);
    BootstrapPlan nextGeneration = bootstrapPlan(value.tableGroupPlan(), 18, 2);
    BootstrapTargetBinding nextTarget = target(value.tableGroupPlan(), 18);

    var generationMismatch = evaluate(value, nextGeneration, nextTarget, value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

    assertBothIncompatible(generationMismatch);
    assertTrue(generationMismatch.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_GENERATION_MISMATCH));
    assertTrue(generationMismatch.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISMATCH));

    BootstrapPlan otherPlan = bootstrapPlan(value.tableGroupPlan(), 17, 3);
    var planMismatch = evaluate(value, otherPlan, value.target(), value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

    assertBothIncompatible(planMismatch);
    assertTrue(planMismatch.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_PLAN_MISMATCH));
    assertTrue(planMismatch.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISMATCH));
  }

  @Test
  void missingOrUnknownCapabilityCannotPassAdmission() throws Exception {
    Fixture value = fixture("history-table.json", 17, true);
    TableName systemTable = value.tableGroupPlan().system().table();
    String categories = value.descriptors().get(systemTable).getValue("etcdhbase.m0.record-categories");
    Map<TableName, TableDescriptor> missing = withCategories(value, removeCategory(categories, "RESULT"));

    var missingEvaluation = evaluate(value, value.bootstrapPlan(), value.target(), missing,
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

    assertBothIncompatible(missingEvaluation);
    assertTrue(missingEvaluation.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISSING));

    Map<TableName, TableDescriptor> unknown = withCategories(value, categories + ",FUTURE_CAPABILITY");
    var unknownEvaluation = evaluate(value, value.bootstrapPlan(), value.target(), unknown,
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        unknownEvaluation.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        unknownEvaluation.writeCompatibility());
    assertTrue(unknownEvaluation.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN));
  }

  @Test
  void newBootstrapDescriptorsRequireAWellFormedCapabilityManifest() throws Exception {
    Fixture value = fixture("history-table.json", 17, true);
    TableName systemTable = value.tableGroupPlan().system().table();
    TableDescriptor descriptor = value.descriptors().get(systemTable);

    TableDescriptor missingManifest =
        TableDescriptorBuilder.newBuilder(descriptor)
            .removeValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE)
            .build();
    var missing =
        evaluate(
            value,
            value.bootstrapPlan(),
            value.target(),
            withTableDescriptor(value, systemTable, missingManifest),
            BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
            BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        missing.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        missing.writeCompatibility());
    assertTrue(missing.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE));

    TableDescriptor malformedManifest =
        TableDescriptorBuilder.newBuilder(descriptor)
            .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE, "not-json")
            .build();
    var malformed =
        evaluate(
            value,
            value.bootstrapPlan(),
            value.target(),
            withTableDescriptor(value, systemTable, malformedManifest),
            BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
            BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        malformed.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        malformed.writeCompatibility());
    assertTrue(malformed.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE));
  }

  @Test
  void manifestReaderAndWriterRequirementsAreCheckedSeparately() throws Exception {
    Fixture value = fixture("history-table.json", 17, true);
    TableName systemTable = value.tableGroupPlan().system().table();
    TableDescriptor descriptor = value.descriptors().get(systemTable);
    SchemaCapabilityManifest original =
        SchemaCapabilityManifest.parse(
            descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));
    String resultId = "system.record.RESULT";

    SchemaCapabilityManifest newerReaderRequired =
        replaceCapability(
            original,
            resultId,
            new SchemaCapability(resultId, 2, OptionalInt.of(1)));
    var readerIncompatible =
        evaluateWithManifest(value, descriptor, newerReaderRequired);
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        readerIncompatible.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
        readerIncompatible.writeCompatibility());

    SchemaCapabilityManifest readOnly =
        replaceCapability(
            original,
            resultId,
            new SchemaCapability(resultId, 1, OptionalInt.empty()));
    var writerIncompatible = evaluateWithManifest(value, descriptor, readOnly);
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
        writerIncompatible.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        writerIncompatible.writeCompatibility());
  }

  @Test
  void manifestDeclarationsMustMatchDescriptorCategories() throws Exception {
    Fixture value = fixture("history-table.json", 17, true);
    TableName systemTable = value.tableGroupPlan().system().table();
    TableDescriptor descriptor = value.descriptors().get(systemTable);
    SchemaCapabilityManifest original =
        SchemaCapabilityManifest.parse(
            descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));
    String resultId = "system.record.RESULT";

    SchemaCapabilityManifest missingEntry =
        SchemaCapabilityManifest.of(
            original.capabilities().stream()
                .filter(capability -> !capability.id().equals(resultId))
                .toList());
    var undeclaredCategory = evaluateWithManifest(value, descriptor, missingEntry);
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        undeclaredCategory.readCompatibility());
    assertTrue(undeclaredCategory.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN));

    SchemaCapabilityManifest orphanEntry =
        SchemaCapabilityManifest.of(
            java.util.stream.Stream.concat(
                    original.capabilities().stream(),
                    java.util.stream.Stream.of(
                        new SchemaCapability("system.record.ORPHAN", 1, OptionalInt.of(1))))
                .toList());
    var orphan = evaluateWithManifest(value, descriptor, orphanEntry);
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        orphan.readCompatibility());
    assertTrue(orphan.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH));
  }

  @Test
  void unknownCapabilityFormatMarkersFailClosedForBothHistoryLayouts() throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      for (FormatMarker marker : CAPABILITY_FORMATS) {
        Map<TableName, TableDescriptor> descriptors =
            withSystemValue(value, marker.key(), "future-format");

        var evaluation =
            evaluate(
                value,
                value.bootstrapPlan(),
                value.target(),
                descriptors,
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

        assertEquals(
            BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
            evaluation.readCompatibility(),
            fixtureName + " " + marker.key());
        assertEquals(
            BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
            evaluation.writeCompatibility(),
            fixtureName + " " + marker.key());
        assertTrue(
            evaluation.reasons().contains(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN),
            fixtureName + " " + marker.key());
      }
    }
  }

  @Test
  void unknownCapabilityFormatsRemainUnknownWithKnownExtendedCategoriesForBothLayouts()
      throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      SystemTableBinding binding = value.tableGroupPlan().system();
      TableName systemTable = binding.table();
      for (SupportedCapability capability : SUPPORTED_CAPABILITIES) {
        TableDescriptor supportedDescriptor =
            withCapabilityManifest(
                capability.descriptorUpgrade().apply(binding, value.descriptors().get(systemTable)));
        TableDescriptor unknownFormat =
            TableDescriptorBuilder.newBuilder(supportedDescriptor)
                .setValue(capability.marker(), "future-format")
                .build();
        Map<TableName, TableDescriptor> descriptors =
            withTableDescriptor(value, systemTable, unknownFormat);

        var evaluation =
            evaluate(
                value,
                value.bootstrapPlan(),
                value.target(),
                descriptors,
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(
                    controlStateForFormat(value, capability.unknownMarkerControlFormatVersion())));

        assertEquals(
            BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
            evaluation.readCompatibility(),
            fixtureName + " " + capability.name());
        assertEquals(
            BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
            evaluation.writeCompatibility(),
            fixtureName + " " + capability.name());
        assertTrue(
            evaluation.reasons().contains(
                BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN),
            fixtureName + " " + capability.name());
      }
    }
  }

  @Test
  void knownCapabilityFormatMarkersRequireMatchingDescriptorCapabilities() throws Exception {
    Fixture value = fixture("history-table.json", 17, true);
    for (FormatMarker marker : CAPABILITY_FORMATS) {
      for (String supportedValue : marker.supportedValues()) {
        Map<TableName, TableDescriptor> descriptors =
            withSystemValue(value, marker.key(), supportedValue);

        var evaluation =
            evaluate(
                value,
                value.bootstrapPlan(),
                value.target(),
                descriptors,
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

        assertBothIncompatible(evaluation);
        assertTrue(
            evaluation.reasons().contains(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH),
            marker.key() + "=" + supportedValue);
      }
    }
  }

  @Test
  void supportedSystemCapabilityDeclarationsRemainCompatibleForBothHistoryLayouts()
      throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      SystemTableBinding binding = value.tableGroupPlan().system();
      TableName systemTable = binding.table();
      for (SupportedCapability capability : SUPPORTED_CAPABILITIES) {
        TableDescriptor descriptor =
            withCapabilityManifest(
                capability.descriptorUpgrade().apply(binding, value.descriptors().get(systemTable)));
        Map<TableName, TableDescriptor> descriptors =
            withTableDescriptor(value, systemTable, descriptor);
        ControlSnapshot controlState =
            controlStateForFormat(value, capability.controlFormatVersion());

        var evaluation =
            evaluate(
                value,
                value.bootstrapPlan(),
                value.target(),
                descriptors,
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(controlState));

        assertEquals(
            BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
            evaluation.readCompatibility(),
            fixtureName + " " + capability.name());
        assertEquals(
            BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
            evaluation.writeCompatibility(),
            fixtureName + " " + capability.name());
        assertTrue(evaluation.reasons().isEmpty(), fixtureName + " " + capability.name());
      }
    }
  }

  @Test
  void supportedGcFenceFamilyIsCompatibleWithCompleteBootstrapEvidence() throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      SystemTableBinding binding = value.tableGroupPlan().system();
      TableDescriptor descriptor = gcFenceDescriptor(value);
      assertTrue(binding.supportsGcFencing(descriptor), fixtureName);

      var evaluation = evaluateSystemDescriptor(value, descriptor);

      assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          evaluation.readCompatibility(), fixtureName);
      assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          evaluation.writeCompatibility(), fixtureName);
      assertTrue(evaluation.reasons().isEmpty(), fixtureName);
    }
  }

  @Test
  void invalidGcFenceFamiliesAndMarkersAreNotAdmitted() throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      TableDescriptor descriptor = gcFenceDescriptor(value);
      byte[] gcFamily = Bytes.toBytes("gc");
      List<TableDescriptor> invalid = List.of(
          TableDescriptorBuilder.newBuilder(descriptor)
              .setValue("etcdhbase.m5.gc-fence-format", "2").build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .removeValue("etcdhbase.m5.gc-fence-format").build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("extra")).build())
              .build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .modifyColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(gcFamily)
                  .setTimeToLive(60).build()).build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .modifyColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(gcFamily)
                  .setMaxVersions(2).build()).build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .modifyColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(gcFamily)
                  .setMinVersions(1).build()).build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .modifyColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(gcFamily)
                  .setKeepDeletedCells(KeepDeletedCells.TRUE).build()).build(),
          TableDescriptorBuilder.newBuilder(descriptor)
              .modifyColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(
                  descriptor.getColumnFamily(value.tableGroupPlan().system().family()))
                  .setTimeToLive(60).build()).build());
      for (TableDescriptor invalidDescriptor : invalid) {
        assertBothIncompatible(evaluateSystemDescriptor(value, invalidDescriptor));
      }

      TableName dataTable = value.tableGroupPlan().primary().table();
      var misplacedMarker = evaluate(
          value, value.bootstrapPlan(), value.target(),
          withTableValue(value, dataTable, "etcdhbase.m5.gc-fence-format", "1"),
          BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
          BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));
      assertBothIncompatible(misplacedMarker);
    }
  }

  private static TableDescriptor gcFenceDescriptor(Fixture fixture) {
    SystemTableBinding binding = fixture.tableGroupPlan().system();
    return binding.withGcFencingCapability(
        binding.withCompactionCapability(fixture.descriptors().get(binding.table())));
  }

  private static BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluateSystemDescriptor(
      Fixture fixture, TableDescriptor descriptor) {
    return evaluate(
        fixture, fixture.bootstrapPlan(), fixture.target(),
        withTableDescriptor(fixture, fixture.tableGroupPlan().system().table(), descriptor),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(fixture.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(fixture.controlState()));
  }

  @Test
  void capabilityFormatMarkersAreRejectedOnNonSystemDescriptors() throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      TableName dataTable = value.tableGroupPlan().primary().table();
      for (FormatMarker marker : CAPABILITY_FORMATS) {
        for (String supportedValue : marker.supportedValues()) {
          Map<TableName, TableDescriptor> descriptors =
              withTableValue(value, dataTable, marker.key(), supportedValue);

          var evaluation =
              evaluate(
                  value,
                  value.bootstrapPlan(),
                  value.target(),
                  descriptors,
                  BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                  BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

          assertBothIncompatible(evaluation);
          assertTrue(
              evaluation.reasons().contains(
                  BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH),
              fixtureName + " " + marker.key() + "=" + supportedValue);
        }
      }
    }
  }

  @Test
  void missingCapabilityFormatMarkerConflictsWithDeclaredCapability() throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      SystemTableBinding binding = value.tableGroupPlan().system();
      TableName systemTable = binding.table();
      for (SupportedCapability capability : SUPPORTED_CAPABILITIES) {
        TableDescriptor supportedDescriptor =
            withCapabilityManifest(
                capability.descriptorUpgrade().apply(binding, value.descriptors().get(systemTable)));
        TableDescriptor missingMarker =
            TableDescriptorBuilder.newBuilder(supportedDescriptor)
                .removeValue(capability.marker())
                .build();
        Map<TableName, TableDescriptor> descriptors =
            withTableDescriptor(value, systemTable, missingMarker);

        var evaluation =
            evaluate(
                value,
                value.bootstrapPlan(),
                value.target(),
                descriptors,
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(
                    controlStateForFormat(value, capability.controlFormatVersion())));

        assertBothIncompatible(evaluation);
        assertTrue(
            evaluation.reasons().contains(
                BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH),
            fixtureName + " " + capability.name());
      }
    }
  }

  @Test
  void partialKnownCapabilityCategoriesRemainIncompatibleForBothHistoryLayouts()
      throws Exception {
    for (String fixtureName : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture value = fixture(fixtureName, 17, true);
      String categories =
          value.descriptors()
              .get(value.tableGroupPlan().system().table())
              .getValue("etcdhbase.m0.record-categories");
      for (String partialCategory :
          List.of(
              "AUXILIARY",
              "EVENT_REVISION_INDEX",
              "COMPACTION",
              "MAINTENANCE_ALARM",
              "DEPLOYMENT_BINDING")) {
        Map<TableName, TableDescriptor> descriptors =
            withSystemValue(
                value,
                "etcdhbase.m0.record-categories",
                categories + "," + partialCategory);

        var evaluation =
            evaluate(
                value,
                value.bootstrapPlan(),
                value.target(),
                descriptors,
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
                BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

        assertBothIncompatible(evaluation);
        assertTrue(
            evaluation.reasons().contains(
                BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH),
            fixtureName + " " + partialCategory);
      }
    }
  }

  @Test
  void missingControlAndUnreadableEvidenceFailClosed() throws Exception {
    Fixture value = fixture("native-cell-versions.json", 17, true);

    var missingControl = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.absent());

    assertBothIncompatible(missingControl);
    assertTrue(missingControl.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CONTROL_STATE_MISSING));

    var unreadableRegistry = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        unreadableRegistry.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        unreadableRegistry.writeCompatibility());
    assertTrue(unreadableRegistry.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_RECORD_UNVERIFIABLE));

    var unreadableControl = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable());

    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        unreadableControl.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        unreadableControl.writeCompatibility());
    assertTrue(unreadableControl.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.CONTROL_STATE_UNVERIFIABLE));
  }

  @Test
  void missingRegistryAndPartialBootstrapMarkersAreNotTreatedAsLegacy() throws Exception {
    Fixture value = fixture("history-table.json", 17, true);
    var missingRegistry = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.absent(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.notRead());

    assertBothIncompatible(missingRegistry);
    assertTrue(missingRegistry.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISSING));

    var skippedRegistry = evaluate(value, value.bootstrapPlan(), value.target(), value.descriptors(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.notRead(),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        skippedRegistry.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        skippedRegistry.writeCompatibility());
    assertTrue(skippedRegistry.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_RECORD_UNVERIFIABLE));

    TableName marked = value.tableGroupPlan().primary().table();
    Map<TableName, TableDescriptor> partial = new LinkedHashMap<>(value.descriptors());
    partial.put(marked, TableDescriptorBuilder.newBuilder(partial.get(marked))
        .removeValue(BootstrapDescriptorAttributes.OPERATION_ID)
        .build());
    var partialMarkers = evaluate(value, value.bootstrapPlan(), value.target(), partial,
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(value.controlState()));

    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        partialMarkers.readCompatibility());
    assertTrue(partialMarkers.reasons().contains(
        BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE));
  }

  private static BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluate(
      Fixture fixture,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target,
      Map<TableName, TableDescriptor> descriptors,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control) {
    return BootstrapTableGroupCompatibilityEvaluator.evaluate(
        fixture.tableGroupPlan(), bootstrapPlan, target, Optional.of(CLUSTER_ID), descriptors,
        registry, control);
  }

  private static Fixture fixture(String file, long generation, boolean bootstrapFormat)
      throws Exception {
    M3TableGroupPlan tableGroupPlan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan(file, true));
    BootstrapPlan bootstrapPlan = bootstrapPlan(tableGroupPlan, generation, 2);
    BootstrapTargetBinding target = target(tableGroupPlan, generation);
    BootstrapRegistryRecord operation = BootstrapRegistryRecord
        .newRegistration(REGISTRY_CONFIGURATION, target, bootstrapPlan)
        .markTablesCreated();
    Map<TableName, TableDescriptor> descriptors = descriptors(tableGroupPlan, operation,
        bootstrapFormat);
    CommitState state = CommitState.initial(tableGroupPlan.system().profileFingerprint(), 1);
    ControlSnapshot controlState = new ControlSnapshot(state, CommitControlMessages.encode(state));
    return new Fixture(tableGroupPlan, bootstrapPlan, target, operation, descriptors, controlState);
  }

  private static BootstrapPlan bootstrapPlan(M3TableGroupPlan plan, long generation, int pinShards) {
    return BootstrapPlan.create(plan,
        new SnapshotPinConfiguration(pinShards, 16, PIN_LEASE),
        new BootstrapPlanInput(BootstrapPlanInput.CURRENT_SCHEMA_VERSION,
            "compatibility-test", generation));
  }

  private static BootstrapTargetBinding target(M3TableGroupPlan plan, long generation) {
    return new BootstrapTargetBinding(plan.source().hbaseProfile().id(), plan.source().namespace(),
        plan.source().tableGroupId(), generation);
  }

  private static Map<TableName, TableDescriptor> descriptors(
      M3TableGroupPlan plan, BootstrapRegistryRecord operation, boolean bootstrapFormat) {
    Map<TableName, TableDescriptor> descriptors = new LinkedHashMap<>();
    plan.source().tables().forEach(candidate -> {
      TableDescriptor base = bootstrapFormat
          ? PlannedHBaseTable.fromBootstrap(plan.source(), candidate, CLUSTER_ID, operation).descriptor()
          : PlannedHBaseTable.from(plan.source(), candidate, CLUSTER_ID).descriptor();
      var builder = TableDescriptorBuilder.newBuilder(base);
      StorageTableBinding binding = storageBinding(plan, base.getTableName());
      if (binding != null) {
        binding.descriptor().getValues().forEach((key, value) -> builder.setValue(key, value));
      }
      TableDescriptor descriptor = builder.build();
      if (bootstrapFormat && base.getTableName().equals(plan.system().table())) {
        descriptor = withCapabilityManifest(descriptor);
      }
      descriptors.put(base.getTableName(), descriptor);
    });
    return Map.copyOf(descriptors);
  }

  private static TableDescriptor withCapabilityManifest(TableDescriptor descriptor) {
    String encodedCategories = descriptor.getValue("etcdhbase.m0.record-categories");
    List<SchemaCapability> capabilities =
        Arrays.stream(encodedCategories.split(",", -1))
            .map(
                category ->
                    new SchemaCapability(
                        "system.record." + category, 1, OptionalInt.of(1)))
            .toList();
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setValue(
            SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE,
            SchemaCapabilityManifest.of(capabilities).encode())
        .build();
  }

  private static TableDescriptor withDeploymentBindingCapability(TableDescriptor descriptor) {
    var categories =
        new LinkedHashSet<>(
            Arrays.asList(descriptor.getValue("etcdhbase.m0.record-categories").split(",", -1)));
    categories.add("DEPLOYMENT_BINDING");
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setValue("etcdhbase.m0.record-categories", String.join(",", categories))
        .setValue("etcdhbase.m5.deployment-binding-format", "1")
        .build();
  }

  private static SchemaCapabilityManifest replaceCapability(
      SchemaCapabilityManifest original, String id, SchemaCapability replacement) {
    return SchemaCapabilityManifest.of(
        original.capabilities().stream()
            .map(capability -> capability.id().equals(id) ? replacement : capability)
            .toList());
  }

  private static BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluateWithManifest(
      Fixture fixture, TableDescriptor descriptor, SchemaCapabilityManifest manifest) {
    TableName systemTable = fixture.tableGroupPlan().system().table();
    TableDescriptor updated =
        TableDescriptorBuilder.newBuilder(descriptor)
            .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE, manifest.encode())
            .build();
    return evaluate(
        fixture,
        fixture.bootstrapPlan(),
        fixture.target(),
        withTableDescriptor(fixture, systemTable, updated),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(fixture.operation()),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(fixture.controlState()));
  }

  private static StorageTableBinding storageBinding(M3TableGroupPlan plan, TableName table) {
    if (plan.primary().table().equals(table)) {
      return plan.primary();
    }
    return plan.current().filter(binding -> binding.table().equals(table)).orElse(null);
  }

  private static Map<TableName, TableDescriptor> withCategories(Fixture fixture, String value) {
    TableName table = fixture.tableGroupPlan().system().table();
    Map<TableName, TableDescriptor> changed = new LinkedHashMap<>(fixture.descriptors());
    changed.put(table, TableDescriptorBuilder.newBuilder(changed.get(table))
        .setValue("etcdhbase.m0.record-categories", value)
        .build());
    return Map.copyOf(changed);
  }

  private static Map<TableName, TableDescriptor> withSystemValue(
      Fixture fixture, String key, String value) {
    return withTableValue(fixture, fixture.tableGroupPlan().system().table(), key, value);
  }

  private static Map<TableName, TableDescriptor> withTableValue(
      Fixture fixture, TableName table, String key, String value) {
    TableDescriptor descriptor =
        TableDescriptorBuilder.newBuilder(fixture.descriptors().get(table))
            .setValue(key, value)
            .build();
    return withTableDescriptor(fixture, table, descriptor);
  }

  private static Map<TableName, TableDescriptor> withTableDescriptor(
      Fixture fixture, TableName table, TableDescriptor descriptor) {
    Map<TableName, TableDescriptor> changed = new LinkedHashMap<>(fixture.descriptors());
    changed.put(table, descriptor);
    return Map.copyOf(changed);
  }

  private static ControlSnapshot controlStateForFormat(Fixture fixture, int formatVersion) {
    CommitState current = fixture.controlState().state();
    CommitState formatted =
        CommitState.restore(
            formatVersion,
            current.profileFingerprint(),
            current.ownerInstance(),
            current.ownerEpoch(),
            current.ownerLeaseDeadlineEpochMillis(),
            current.stateVersion(),
            current.publishedSequence(),
            current.publishedRevision(),
            current.finalizedSequence(),
            current.finalizedRevision(),
            current.publication(),
            current.compactRevision());
    return new ControlSnapshot(formatted, CommitControlMessages.encode(formatted));
  }

  private static String removeCategory(String encoded, String removed) {
    return Arrays.stream(encoded.split(",", -1))
        .filter(value -> !removed.equals(value))
        .collect(Collectors.joining(","));
  }

  private static void assertBothIncompatible(
      BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluation) {
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.readCompatibility());
    assertEquals(BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.writeCompatibility());
  }

  private record Fixture(
      M3TableGroupPlan tableGroupPlan,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target,
      BootstrapRegistryRecord operation,
      Map<TableName, TableDescriptor> descriptors,
      ControlSnapshot controlState) {}

  private record FormatMarker(String key, List<String> supportedValues) {}

  private record SupportedCapability(
      String name,
      String marker,
      int controlFormatVersion,
      int unknownMarkerControlFormatVersion,
      BiFunction<SystemTableBinding, TableDescriptor, TableDescriptor> descriptorUpgrade) {}
}
