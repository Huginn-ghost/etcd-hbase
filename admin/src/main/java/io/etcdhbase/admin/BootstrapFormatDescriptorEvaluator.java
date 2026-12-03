package io.etcdhbase.admin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.etcdhbase.admin.bootstrap.registry.BootstrapPlanReference;
import io.etcdhbase.hbase.codec.RowKeyCodec;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeepDeletedCells;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;

/** Compares an offline bootstrap plan with supplied M3 descriptors without performing I/O. */
final class BootstrapFormatDescriptorEvaluator {
  private static final ObjectMapper PLAN_MAPPER = new ObjectMapper();

  private static final String TABLE_GROUP_ID = "etcdhbase.m0.table-group-id";
  private static final String BACKEND_CLUSTER_ID = "etcdhbase.m0.backend-cluster-id";
  private static final String SCHEMA_VERSION = "etcdhbase.m0.schema-version";
  private static final String TABLE_SCHEMA_VERSION = "etcdhbase.m0.table-schema-version";
  private static final String PROFILE_VERSION = "etcdhbase.m0.profile-version";
  private static final String HISTORY_LAYOUT = "etcdhbase.m0.history-layout";
  private static final String SALT_PROFILE_ID = "etcdhbase.m0.salt-profile-id";
  private static final String SALT_STRATEGY_ID = "etcdhbase.m0.salt-strategy-id";
  private static final String SALT_ENCODING_VERSION = "etcdhbase.m0.salt-encoding-version";
  private static final String SALT_BUCKET_COUNT = "etcdhbase.m0.salt-bucket-count";
  private static final String SALT_WIDTH_BYTES = "etcdhbase.m0.salt-width-bytes";
  private static final String STORAGE_ROWKEY = "etcdhbase.storage.rowkey";
  private static final String STORAGE_LAYOUT = "etcdhbase.storage.layout";
  private static final String STORAGE_FAMILY = "etcdhbase.storage.family";
  private static final String STORAGE_SALT_STRATEGY = "etcdhbase.storage.salt.strategy";
  private static final String STORAGE_SALT_VERSION = "etcdhbase.storage.salt.version";
  private static final String STORAGE_SALT_BUCKETS = "etcdhbase.storage.salt.buckets";
  private static final String STORAGE_SALT_WIDTH = "etcdhbase.storage.salt.width";

  private BootstrapFormatDescriptorEvaluator() {}

  /**
   * Evaluates only supplied values. M3 descriptors do not prove a bootstrap generation or the
   * capabilities recorded outside the descriptor, so a physical match alone never enables writes.
   */
  static Evaluation compare(
      BootstrapPlan bootstrapPlan,
      Optional<String> expectedBackendClusterId,
      Map<TableName, TableDescriptor> descriptors) {
    return compare(bootstrapPlan, expectedBackendClusterId, descriptors, Optional.empty(), true);
  }

  /**
   * Compares only the physical M3 schema. J55.1d2 must add registry, generation, and control
   * evidence before it can report write compatibility.
   */
  static Evaluation comparePhysical(
      BootstrapPlan bootstrapPlan,
      Optional<String> expectedBackendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      SystemTableBinding systemBinding) {
    return compare(
        bootstrapPlan, expectedBackendClusterId, descriptors,
        Optional.of(systemBinding), false);
  }

  private static Evaluation compare(
      BootstrapPlan bootstrapPlan,
      Optional<String> expectedBackendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      Optional<SystemTableBinding> systemBinding,
      boolean requireBootstrapEvidence) {
    Objects.requireNonNull(bootstrapPlan, "bootstrapPlan");
    Objects.requireNonNull(expectedBackendClusterId, "expectedBackendClusterId");
    Objects.requireNonNull(descriptors, "descriptors");

    Assessment assessment = new Assessment();
    PlanSnapshot expected = snapshot(bootstrapPlan);
    if (expected == null) {
      assessment.unknown(Reason.BOOTSTRAP_PLAN_UNVERIFIABLE);
    } else {
      compareDescriptors(expected, expectedBackendClusterId, descriptors, systemBinding, assessment);
    }

    if (requireBootstrapEvidence) {
      assessment.unknownWrite(Reason.BOOTSTRAP_GENERATION_UNVERIFIABLE);
      assessment.unknownWrite(Reason.CAPABILITIES_UNVERIFIABLE);
    }
    return assessment.result();
  }

  private static void compareDescriptors(
      PlanSnapshot expected,
      Optional<String> expectedBackendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      Optional<SystemTableBinding> systemBinding,
      Assessment assessment) {
    Map<TableName, ExpectedTable> expectedTables = new LinkedHashMap<>();
    for (ExpectedTable table : expected.tables()) {
      if (expectedTables.putIfAbsent(table.name(), table) != null) {
        assessment.reject(Reason.BOOTSTRAP_PLAN_UNVERIFIABLE);
      }
    }
    if (!expectedTables.keySet().equals(descriptors.keySet())) {
      assessment.reject(Reason.TABLE_SET_MISMATCH);
    }

    String expectedCluster =
        expectedBackendClusterId.filter(value -> !value.isBlank()).orElse(null);
    String observedCluster = null;
    for (Map.Entry<TableName, ExpectedTable> entry : expectedTables.entrySet()) {
      TableDescriptor actual = descriptors.get(entry.getKey());
      if (actual == null) {
        assessment.unknown(Reason.TABLE_DESCRIPTOR_UNVERIFIABLE);
        continue;
      }
      if (!entry.getKey().equals(actual.getTableName())) {
        assessment.reject(Reason.TABLE_SET_MISMATCH);
      }

      ExpectedTable table = entry.getValue();
      compareIdentity(expected, table, actual, assessment);
      if (table.storageLayout() != null) {
        compareStorage(expected, table, actual, assessment);
      }
      compareFamilies(table, actual, systemBinding, assessment);
      compareDurability(expected.durability(), actual, assessment);

      String actualCluster = actual.getValue(BACKEND_CLUSTER_ID);
      if (actualCluster == null || actualCluster.isBlank()) {
        assessment.unknown(Reason.CLUSTER_ID_UNVERIFIABLE);
      } else {
        if (observedCluster != null && !observedCluster.equals(actualCluster)) {
          assessment.reject(Reason.CLUSTER_ID_MISMATCH);
        }
        observedCluster = actualCluster;
        if (expectedCluster == null) {
          assessment.unknown(Reason.CLUSTER_ID_UNVERIFIABLE);
        } else if (!expectedCluster.equals(actualCluster)) {
          assessment.reject(Reason.CLUSTER_ID_MISMATCH);
        }
      }
    }
  }

  private static void compareIdentity(
      PlanSnapshot expected,
      ExpectedTable table,
      TableDescriptor actual,
      Assessment assessment) {
    compareValue(
        actual.getValue(TABLE_GROUP_ID),
        expected.tableGroupId(),
        Reason.TABLE_GROUP_UNVERIFIABLE,
        Reason.TABLE_GROUP_MISMATCH,
        assessment);
    compareValue(
        actual.getValue(SCHEMA_VERSION),
        Integer.toString(expected.schemaVersion()),
        Reason.SCHEMA_UNVERIFIABLE,
        Reason.SCHEMA_MISMATCH,
        assessment);
    compareValue(
        actual.getValue(TABLE_SCHEMA_VERSION),
        Integer.toString(table.schemaVersion()),
        Reason.SCHEMA_UNVERIFIABLE,
        Reason.SCHEMA_MISMATCH,
        assessment);
    compareValue(
        actual.getValue(PROFILE_VERSION),
        Integer.toString(table.profileVersion()),
        Reason.PROFILE_UNVERIFIABLE,
        Reason.PROFILE_MISMATCH,
        assessment);
    compareValue(
        actual.getValue(HISTORY_LAYOUT),
        expected.historyLayout(),
        Reason.HISTORY_LAYOUT_UNVERIFIABLE,
        Reason.HISTORY_LAYOUT_MISMATCH,
        assessment);
    compareSaltValue(actual.getValue(SALT_PROFILE_ID), expected.saltProfileId(), assessment);
    compareSaltValue(actual.getValue(SALT_STRATEGY_ID), expected.saltStrategyId(), assessment);
    compareSaltValue(
        actual.getValue(SALT_ENCODING_VERSION),
        Integer.toString(expected.saltEncodingVersion()),
        assessment);
    compareSaltValue(
        actual.getValue(SALT_BUCKET_COUNT),
        Integer.toString(expected.saltBucketCount()),
        assessment);
    compareSaltValue(
        actual.getValue(SALT_WIDTH_BYTES),
        Integer.toString(expected.saltWidthBytes()),
        assessment);
  }

  private static void compareStorage(
      PlanSnapshot expected,
      ExpectedTable table,
      TableDescriptor actual,
      Assessment assessment) {
    String rowKeyFormat = actual.getValue(STORAGE_ROWKEY);
    if (rowKeyFormat == null || rowKeyFormat.isBlank()) {
      assessment.unknown(Reason.STORAGE_FORMAT_UNVERIFIABLE);
    } else if (!RowKeyCodec.FORMAT_ID.equals(rowKeyFormat)) {
      assessment.reject(Reason.STORAGE_FORMAT_UNKNOWN);
    }
    compareValue(
        actual.getValue(STORAGE_LAYOUT),
        table.storageLayout(),
        Reason.STORAGE_LAYOUT_UNVERIFIABLE,
        Reason.STORAGE_LAYOUT_MISMATCH,
        assessment);
    compareSaltValue(
        actual.getValue(STORAGE_SALT_STRATEGY), expected.saltStrategyId(), assessment);
    compareSaltValue(
        actual.getValue(STORAGE_SALT_VERSION),
        Integer.toString(expected.saltEncodingVersion()),
        assessment);
    compareSaltValue(
        actual.getValue(STORAGE_SALT_BUCKETS),
        Integer.toString(expected.saltBucketCount()),
        assessment);
    compareSaltValue(
        actual.getValue(STORAGE_SALT_WIDTH),
        Integer.toString(expected.saltWidthBytes()),
        assessment);

    if (table.families().size() != 1) {
      assessment.unknown(Reason.BOOTSTRAP_PLAN_UNVERIFIABLE);
      return;
    }
    String familyHex =
        java.util.HexFormat.of().formatHex(Bytes.toBytes(table.families().getFirst().name()));
    compareValue(
        actual.getValue(STORAGE_FAMILY),
        familyHex,
        Reason.COLUMN_FAMILY_UNVERIFIABLE,
        Reason.COLUMN_FAMILY_MISMATCH,
        assessment);
  }

  private static void compareFamilies(
      ExpectedTable expected, TableDescriptor actual,
      Optional<SystemTableBinding> systemBinding, Assessment assessment) {
    boolean gcFenceFamily = actual.getColumnFamilyCount() == expected.families().size() + 1
        && systemBinding.filter(binding -> supportsGcFenceFamily(binding, expected, actual))
            .isPresent();
    if (actual.getColumnFamilyCount() != expected.families().size() && !gcFenceFamily) {
      assessment.reject(Reason.COLUMN_FAMILY_MISMATCH);
      return;
    }
    for (ExpectedFamily family : expected.families()) {
      ColumnFamilyDescriptor observed = actual.getColumnFamily(Bytes.toBytes(family.name()));
      if (observed == null) {
        assessment.reject(Reason.COLUMN_FAMILY_MISMATCH);
      } else if (observed.getMinVersions() != family.minVersions()
          || observed.getMaxVersions() != family.maxVersions()
          || observed.getTimeToLive() != family.hbaseTtl()
          || !observed.getKeepDeletedCells().name().equals(family.keepDeletedCells())) {
        assessment.reject(Reason.RETENTION_MISMATCH);
      }
    }
    if (gcFenceFamily) {
      byte[] payloadFamily = Bytes.toBytes(expected.families().getFirst().name());
      for (ColumnFamilyDescriptor family : actual.getColumnFamilies()) {
        if (!Bytes.equals(family.getName(), payloadFamily)
            && (family.getMinVersions() != 0
                || family.getKeepDeletedCells() != KeepDeletedCells.FALSE)) {
          assessment.reject(Reason.RETENTION_MISMATCH);
        }
      }
    }
  }

  private static boolean supportsGcFenceFamily(
      SystemTableBinding binding, ExpectedTable expected, TableDescriptor actual) {
    if (!binding.table().equals(expected.name()) || expected.families().size() != 1
        || !Bytes.equals(binding.family(), Bytes.toBytes(expected.families().getFirst().name()))) {
      return false;
    }
    try {
      return binding.supportsGcFencing(actual);
    } catch (IllegalArgumentException | IllegalStateException invalidBinding) {
      return false;
    }
  }

  private static void compareDurability(
      String expected, TableDescriptor actual, Assessment assessment) {
    if (expected == null) {
      assessment.unknownWrite(Reason.BOOTSTRAP_PLAN_UNVERIFIABLE);
    } else if (!expected.equals(actual.getDurability().name())) {
      assessment.rejectWrite(Reason.DURABILITY_MISMATCH);
    }
  }

  private static void compareSaltValue(
      String actual, String expected, Assessment assessment) {
    compareValue(
        actual,
        expected,
        Reason.SALT_PROFILE_UNVERIFIABLE,
        Reason.SALT_PROFILE_MISMATCH,
        assessment);
  }

  private static void compareValue(
      String actual,
      String expected,
      Reason unverifiable,
      Reason mismatch,
      Assessment assessment) {
    if (actual == null || actual.isBlank()) {
      assessment.unknown(unverifiable);
    } else if (!expected.equals(actual)) {
      assessment.reject(mismatch);
    }
  }

  private static PlanSnapshot snapshot(BootstrapPlan bootstrapPlan) {
    try {
      BootstrapPlanReference reference = BootstrapPlanReference.from(bootstrapPlan);
      JsonNode root = PLAN_MAPPER.readTree(reference.canonicalSummaryJson());
      PlanHeader header = snapshotHeader(root);
      if (header == null) {
        return null;
      }
      List<ExpectedTable> expectedTables =
          snapshotTables(header, root.path("physical_tables"));
      if (expectedTables == null) return null;
      return new PlanSnapshot(
          header.tableGroupId(),
          header.schemaVersion(),
          header.historyLayout(),
          header.saltProfileId(),
          header.saltStrategyId(),
          header.saltEncodingVersion(),
          header.saltBucketCount(),
          header.saltWidthBytes(),
          header.durability(),
          expectedTables);
    } catch (IOException | IllegalArgumentException invalidSummary) {
      return null;
    }
  }

  private static PlanHeader snapshotHeader(JsonNode root) {
    JsonNode group = root.path("table_group");
    JsonNode salt = root.path("salt_profile");
    String tableGroupId = text(group, "id");
    String historyLayout = text(root, "history_layout");
    Integer schemaVersion = integer(group, "schema_version");
    String saltProfileId = text(salt, "id");
    String saltStrategyId = text(salt, "strategy_id");
    Integer saltEncodingVersion = integer(salt, "encoding_version");
    Integer saltBucketCount = integer(salt, "bucket_count");
    Integer saltWidthBytes = integer(salt, "salt_width_bytes");
    String durability = text(root, "durability");
    JsonNode tables = root.path("physical_tables");
    if (tableGroupId == null || historyLayout == null || schemaVersion == null
        || saltProfileId == null || saltStrategyId == null || saltEncodingVersion == null
        || saltBucketCount == null || saltWidthBytes == null || durability == null
        || !tables.isArray() || !supportsHistoryLayout(historyLayout)
        || !supportsDurability(durability)) {
      return null;
    }

    int expectedTableCount = "SEPARATE_HISTORY_TABLE".equals(historyLayout) ? 3 : 2;
    if (tables.size() != expectedTableCount) return null;
    return new PlanHeader(
        tableGroupId,
        schemaVersion,
        historyLayout,
        saltProfileId,
        saltStrategyId,
        saltEncodingVersion,
        saltBucketCount,
        saltWidthBytes,
        durability);
  }

  private static List<ExpectedTable> snapshotTables(PlanHeader header, JsonNode tables) {
    List<ExpectedTable> expectedTables = new ArrayList<>();
    for (int index = 0; index < tables.size(); index++) {
      ExpectedTable table = snapshotTable(header, index, tables.get(index));
      if (table == null) return null;
      expectedTables.add(table);
    }
    return List.copyOf(expectedTables);
  }

  private static ExpectedTable snapshotTable(
      PlanHeader header, int index, JsonNode table) {
    String name = text(table, "physical_name");
    Integer tableSchemaVersion = integer(table, "schema_version");
    Integer profileVersion = integer(table, "profile_version");
    JsonNode categoriesNode = table.path("record_categories");
    JsonNode familiesNode = table.path("column_families");
    if (name == null || tableSchemaVersion == null || profileVersion == null
        || !categoriesNode.isArray() || !familiesNode.isArray() || familiesNode.size() == 0) {
      return null;
    }

    Set<String> categories = snapshotCategories(index, categoriesNode);
    if (categories == null) return null;
    List<ExpectedFamily> families = snapshotFamilies(familiesNode);
    if (families == null) return null;

    String storageLayout = index == 0 ? null : storageLayout(header.historyLayout(), categories);
    if (index > 0 && storageLayout == null) return null;
    return new ExpectedTable(
        TableName.valueOf(name),
        tableSchemaVersion,
        profileVersion,
        families,
        storageLayout);
  }

  private static Set<String> snapshotCategories(int tableIndex, JsonNode categoriesNode) {
    Set<String> categories = new HashSet<>();
    if (tableIndex == 0) return categories;
    for (JsonNode category : categoriesNode) {
      if (!category.isTextual() || !categories.add(category.asText())) return null;
    }
    return Set.copyOf(categories);
  }

  private static List<ExpectedFamily> snapshotFamilies(JsonNode familiesNode) {
    List<ExpectedFamily> families = new ArrayList<>();
    Set<String> familyNames = new HashSet<>();
    for (JsonNode familyNode : familiesNode) {
      ExpectedFamily family = snapshotFamily(familyNode);
      if (family == null || !familyNames.add(family.name())) return null;
      families.add(family);
    }
    return List.copyOf(families);
  }

  private static ExpectedFamily snapshotFamily(JsonNode family) {
    String familyName = text(family, "name");
    Integer minVersions = integer(family, "min_versions");
    Integer maxVersions = integer(family, "max_versions");
    Integer ttlSeconds = integer(family, "ttl_seconds");
    String keepDeletedCells = text(family, "keep_deleted_cells");
    if (familyName == null || minVersions == null || maxVersions == null || ttlSeconds == null
        || keepDeletedCells == null || minVersions < 0 || maxVersions < 1
        || minVersions > maxVersions || (ttlSeconds < 0 && ttlSeconds != -1)) {
      return null;
    }
    int hbaseTtl = ttlSeconds == -1 ? HConstants.FOREVER : ttlSeconds;
    return new ExpectedFamily(
        familyName, minVersions, maxVersions, hbaseTtl, keepDeletedCells);
  }

  private static boolean supportsHistoryLayout(String historyLayout) {
    return "SEPARATE_HISTORY_TABLE".equals(historyLayout)
        || "NATIVE_CELL_VERSIONS".equals(historyLayout);
  }

  private static boolean supportsDurability(String durability) {
    try {
      Durability.valueOf(durability);
      return true;
    } catch (IllegalArgumentException unsupportedDurability) {
      return false;
    }
  }

  private static String storageLayout(String historyLayout, Set<String> categories) {
    if ("SEPARATE_HISTORY_TABLE".equals(historyLayout)) {
      if (categories.equals(Set.of("HISTORY"))) {
        return "HISTORY";
      }
      if (categories.equals(Set.of("CURRENT"))) {
        return "CURRENT";
      }
    } else if ("NATIVE_CELL_VERSIONS".equals(historyLayout)
        && categories.equals(Set.of("CURRENT", "HISTORY"))) {
      return "NATIVE";
    }
    return null;
  }

  private static String text(JsonNode parent, String field) {
    JsonNode value = parent.path(field);
    return value.isTextual() && !value.asText().isBlank() ? value.asText() : null;
  }

  private static Integer integer(JsonNode parent, String field) {
    JsonNode value = parent.path(field);
    return value.isIntegralNumber() && value.canConvertToInt() ? value.intValue() : null;
  }

  enum Compatibility {
    COMPATIBLE,
    INCOMPATIBLE,
    UNKNOWN
  }

  enum Reason {
    TABLE_SET_MISMATCH,
    TABLE_DESCRIPTOR_UNVERIFIABLE,
    TABLE_GROUP_UNVERIFIABLE,
    TABLE_GROUP_MISMATCH,
    CLUSTER_ID_UNVERIFIABLE,
    CLUSTER_ID_MISMATCH,
    SCHEMA_UNVERIFIABLE,
    SCHEMA_MISMATCH,
    PROFILE_UNVERIFIABLE,
    PROFILE_MISMATCH,
    HISTORY_LAYOUT_UNVERIFIABLE,
    HISTORY_LAYOUT_MISMATCH,
    SALT_PROFILE_UNVERIFIABLE,
    SALT_PROFILE_MISMATCH,
    STORAGE_LAYOUT_UNVERIFIABLE,
    STORAGE_LAYOUT_MISMATCH,
    STORAGE_FORMAT_UNVERIFIABLE,
    STORAGE_FORMAT_UNKNOWN,
    COLUMN_FAMILY_UNVERIFIABLE,
    COLUMN_FAMILY_MISMATCH,
    RETENTION_MISMATCH,
    DURABILITY_MISMATCH,
    BOOTSTRAP_GENERATION_UNVERIFIABLE,
    CAPABILITIES_UNVERIFIABLE,
    BOOTSTRAP_PLAN_UNVERIFIABLE,
    BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE,
    BOOTSTRAP_FORMAT_UNKNOWN,
    BOOTSTRAP_PROFILE_MISMATCH,
    BOOTSTRAP_GENERATION_MISMATCH,
    BOOTSTRAP_PLAN_MISMATCH,
    BOOTSTRAP_OPERATION_MISSING,
    BOOTSTRAP_OPERATION_MISMATCH,
    BOOTSTRAP_TARGET_MISMATCH,
    REGISTRY_OPERATION_MISSING,
    REGISTRY_OPERATION_MISMATCH,
    REGISTRY_PHASE_UNREADY,
    REGISTRY_RECORD_UNVERIFIABLE,
    CONTROL_STATE_MISSING,
    CONTROL_STATE_UNVERIFIABLE,
    CONTROL_PROFILE_MISMATCH,
    CONTROL_CAPABILITY_MISMATCH,
    CAPABILITY_MISSING,
    CAPABILITY_UNKNOWN,
    CAPABILITY_MISMATCH,
    LEGACY_FORMAT_READ_ONLY
  }

  record Evaluation(
      Compatibility readCompatibility,
      Compatibility writeCompatibility,
      List<Reason> reasons) {
    Evaluation {
      Objects.requireNonNull(readCompatibility, "readCompatibility");
      Objects.requireNonNull(writeCompatibility, "writeCompatibility");
      reasons = List.copyOf(reasons);
    }

    boolean allowsRead() {
      return readCompatibility == Compatibility.COMPATIBLE;
    }

    boolean allowsWrite() {
      return writeCompatibility == Compatibility.COMPATIBLE;
    }
  }

  private record PlanHeader(
      String tableGroupId,
      int schemaVersion,
      String historyLayout,
      String saltProfileId,
      String saltStrategyId,
      int saltEncodingVersion,
      int saltBucketCount,
      int saltWidthBytes,
      String durability) {}

  private record PlanSnapshot(
      String tableGroupId,
      int schemaVersion,
      String historyLayout,
      String saltProfileId,
      String saltStrategyId,
      int saltEncodingVersion,
      int saltBucketCount,
      int saltWidthBytes,
      String durability,
      List<ExpectedTable> tables) {}

  private record ExpectedTable(
      TableName name,
      int schemaVersion,
      int profileVersion,
      List<ExpectedFamily> families,
      String storageLayout) {}

  private record ExpectedFamily(
      String name, int minVersions, int maxVersions, int hbaseTtl, String keepDeletedCells) {}

  private static final class Assessment {
    private Compatibility read = Compatibility.COMPATIBLE;
    private Compatibility write = Compatibility.COMPATIBLE;
    private final EnumSet<Reason> reasons = EnumSet.noneOf(Reason.class);

    private void reject(Reason reason) {
      reasons.add(reason);
      read = Compatibility.INCOMPATIBLE;
      write = Compatibility.INCOMPATIBLE;
    }

    private void rejectWrite(Reason reason) {
      reasons.add(reason);
      write = Compatibility.INCOMPATIBLE;
    }

    private void unknown(Reason reason) {
      reasons.add(reason);
      if (read == Compatibility.COMPATIBLE) {
        read = Compatibility.UNKNOWN;
      }
      if (write == Compatibility.COMPATIBLE) {
        write = Compatibility.UNKNOWN;
      }
    }

    private void unknownWrite(Reason reason) {
      reasons.add(reason);
      if (write == Compatibility.COMPATIBLE) {
        write = Compatibility.UNKNOWN;
      }
    }

    private Evaluation result() {
      return new Evaluation(read, write, List.copyOf(reasons));
    }
  }
}
