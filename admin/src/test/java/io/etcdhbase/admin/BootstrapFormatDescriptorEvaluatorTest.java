package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

class BootstrapFormatDescriptorEvaluatorTest {
  private static final String CLUSTER_ID = "fixture-cluster";

  @Test
  void acceptsExistingM3DescriptorsForBothHistoryLayoutsAsReadableOldFormat() throws Exception {
    for (String file : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture fixture = fixture(file);
      var evaluation = compare(fixture, fixture.descriptors());

      assertEquals(
          BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          evaluation.readCompatibility());
      assertTrue(evaluation.allowsRead());
      assertFalse(
          evaluation.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.STORAGE_FORMAT_UNKNOWN));
      assertFalse(
          evaluation.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.HISTORY_LAYOUT_MISMATCH));
    }
  }

  @Test
  void plannedGenerationDoesNotProveTheDescriptorGenerationForWriteAdmission() throws Exception {
    for (String file : List.of("history-table.json", "native-cell-versions.json")) {
      Fixture fixture = fixture(file);
      BootstrapPlan differentGeneration = bootstrapPlanFor(fixture.tableGroupPlan(), 18);

      var plannedGeneration = compare(fixture.bootstrapPlan(), fixture.descriptors());
      var otherGeneration = compare(differentGeneration, fixture.descriptors());

      // M3 descriptors have no bootstrap-generation evidence; changing the plan cannot add it.
      assertEquals(
          BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
          plannedGeneration.readCompatibility());
      assertEquals(
          BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
          plannedGeneration.writeCompatibility());
      assertFalse(plannedGeneration.allowsWrite());
      assertTrue(
          plannedGeneration.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_GENERATION_UNVERIFIABLE));
      assertEquals(plannedGeneration, otherGeneration);
    }
  }

  @Test
  void rejectsAnUnknownRowKeyFormatForReadsAndWrites() throws Exception {
    Fixture fixture = fixture("history-table.json");
    Map<TableName, TableDescriptor> descriptors =
        withValue(fixture, fixture.dataTable(), "etcdhbase.storage.rowkey", "future-rowkey-v2");

    var evaluation = compare(fixture, descriptors);

    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.readCompatibility());
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.writeCompatibility());
    assertTrue(
        evaluation.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.STORAGE_FORMAT_UNKNOWN));
  }

  @Test
  void reportsAStorageFormatAsUnverifiableWhenItsDescriptorValueIsMissing() throws Exception {
    Fixture fixture = fixture("native-cell-versions.json");
    Map<TableName, TableDescriptor> descriptors =
        withDescriptor(
            fixture,
            fixture.dataTable(),
            descriptor ->
                TableDescriptorBuilder.newBuilder(descriptor)
                    .removeValue("etcdhbase.storage.rowkey")
                    .build());

    var evaluation = compare(fixture, descriptors);

    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        evaluation.readCompatibility());
    assertTrue(
        evaluation.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.STORAGE_FORMAT_UNVERIFIABLE));
  }

  @Test
  void rejectsHistoryLayoutAndSaltMismatches() throws Exception {
    Fixture fixture = fixture("native-cell-versions.json");
    var layoutMismatch =
        compare(
            fixture,
            withValue(
                fixture,
                fixture.dataTable(),
                "etcdhbase.storage.layout",
                StorageTableBinding.Layout.HISTORY.name()));
    assertBothIncompatible(layoutMismatch);
    assertTrue(
        layoutMismatch.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.STORAGE_LAYOUT_MISMATCH));

    var saltMismatch =
        compare(
            fixture,
            withValue(fixture, fixture.dataTable(), "etcdhbase.storage.salt.buckets", "32"));
    assertBothIncompatible(saltMismatch);
    assertTrue(
        saltMismatch.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.SALT_PROFILE_MISMATCH));
  }

  @Test
  void rejectsRetentionMismatchForReadsAndWrites() throws Exception {
    Fixture fixture = fixture("history-table.json");
    Map<TableName, TableDescriptor> descriptors =
        withDescriptor(
            fixture,
            fixture.dataTable(),
            descriptor -> {
              var family =
                  ColumnFamilyDescriptorBuilder.newBuilder(descriptor.getColumnFamilies()[0])
                      .setTimeToLive(60)
                      .build();
              return TableDescriptorBuilder.newBuilder(descriptor)
                  .modifyColumnFamily(family)
                  .build();
            });

    var evaluation = compare(fixture, descriptors);

    assertBothIncompatible(evaluation);
    assertTrue(
        evaluation.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.RETENTION_MISMATCH));
  }

  @Test
  void onlyRejectsWritesWhenDurabilityDiffers() throws Exception {
    Fixture fixture = fixture("history-table.json");
    Map<TableName, TableDescriptor> descriptors =
        withDescriptor(
            fixture,
            fixture.dataTable(),
            descriptor ->
                TableDescriptorBuilder.newBuilder(descriptor)
                    .setDurability(Durability.ASYNC_WAL)
                    .build());

    var evaluation = compare(fixture, descriptors);

    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
        evaluation.readCompatibility());
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.writeCompatibility());
    assertTrue(
        evaluation.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.DURABILITY_MISMATCH));
  }

  @Test
  void returnsTheSameOrderedRejectionReasonsForEquivalentDescriptorMaps() throws Exception {
    Fixture fixture = fixture("native-cell-versions.json");
    Map<TableName, TableDescriptor> changed =
        withDescriptor(
            fixture,
            fixture.dataTable(),
            descriptor -> {
              var family =
                  ColumnFamilyDescriptorBuilder.newBuilder(descriptor.getColumnFamilies()[0])
                      .setTimeToLive(60)
                      .build();
              return TableDescriptorBuilder.newBuilder(descriptor)
                  .modifyColumnFamily(family)
                  .setValue("etcdhbase.storage.rowkey", "future-rowkey-v2")
                  .setValue("etcdhbase.storage.salt.buckets", "32")
                  .build();
            });
    Map<TableName, TableDescriptor> reverseInsertionOrder = new LinkedHashMap<>();
    List<TableName> names = new ArrayList<>(changed.keySet());
    names.reversed().forEach(name -> reverseInsertionOrder.put(name, changed.get(name)));

    var first = compare(fixture, changed);
    var second = compare(fixture, reverseInsertionOrder);

    assertEquals(first.reasons(), second.reasons());
    assertEquals(first.reasons().size(), new HashSet<>(first.reasons()).size());
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        first.readCompatibility());
  }

  private static void assertBothIncompatible(
      BootstrapFormatDescriptorEvaluator.Evaluation evaluation) {
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.readCompatibility());
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.writeCompatibility());
  }

  private static BootstrapFormatDescriptorEvaluator.Evaluation compare(
      Fixture fixture, Map<TableName, TableDescriptor> descriptors) {
    return compare(fixture.bootstrapPlan(), descriptors);
  }

  private static BootstrapFormatDescriptorEvaluator.Evaluation compare(
      BootstrapPlan bootstrapPlan, Map<TableName, TableDescriptor> descriptors) {
    return BootstrapFormatDescriptorEvaluator.compare(
        bootstrapPlan, Optional.of(CLUSTER_ID), descriptors);
  }

  private static Map<TableName, TableDescriptor> withValue(
      Fixture fixture, TableName table, String key, String value) {
    return withDescriptor(
        fixture,
        table,
        descriptor -> TableDescriptorBuilder.newBuilder(descriptor).setValue(key, value).build());
  }

  private static Map<TableName, TableDescriptor> withDescriptor(
      Fixture fixture, TableName table, UnaryOperator<TableDescriptor> update) {
    Map<TableName, TableDescriptor> descriptors = new HashMap<>(fixture.descriptors());
    descriptors.put(table, update.apply(descriptors.get(table)));
    return Map.copyOf(descriptors);
  }

  private static Fixture fixture(String file) throws Exception {
    M3TableGroupPlan plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan(file, true));
    BootstrapPlan bootstrapPlan = bootstrapPlanFor(plan, 17);
    return new Fixture(bootstrapPlan, plan, descriptors(plan));
  }

  private static BootstrapPlan bootstrapPlanFor(M3TableGroupPlan plan, long generation) {
    return BootstrapPlan.create(
        plan,
        new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60)),
        new BootstrapPlanInput(
            BootstrapPlanInput.CURRENT_SCHEMA_VERSION, "descriptor-test", generation));
  }

  private static Map<TableName, TableDescriptor> descriptors(M3TableGroupPlan plan) {
    Map<TableName, TableDescriptor> descriptors = new LinkedHashMap<>();
    plan.source()
        .tables()
        .forEach(
            candidate -> {
              TableDescriptor base =
                  PlannedHBaseTable.from(plan.source(), candidate, CLUSTER_ID).descriptor();
              var builder = TableDescriptorBuilder.newBuilder(base);
              StorageTableBinding binding = storageBinding(plan, base.getTableName());
              if (binding != null) {
                binding
                    .descriptor()
                    .getValues()
                    .forEach((key, value) -> builder.setValue(key, value));
              }
              descriptors.put(base.getTableName(), builder.build());
            });
    return Map.copyOf(descriptors);
  }

  private static StorageTableBinding storageBinding(M3TableGroupPlan plan, TableName table) {
    if (plan.primary().table().equals(table)) {
      return plan.primary();
    }
    return plan.current().filter(binding -> binding.table().equals(table)).orElse(null);
  }

  private record Fixture(
      BootstrapPlan bootstrapPlan,
      M3TableGroupPlan tableGroupPlan,
      Map<TableName, TableDescriptor> descriptors) {
    private TableName dataTable() {
      return tableGroupPlan.primary().table();
    }
  }
}
