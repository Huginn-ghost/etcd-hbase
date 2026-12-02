package io.etcdhbase.admin;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.HBaseQuorum;
import io.etcdhbase.admin.config.InitializationConfiguration.ColumnFamilySchema;
import io.etcdhbase.admin.config.InitializationConfiguration.HBaseProfile;
import io.etcdhbase.admin.config.InitializationConfiguration.IdentityPermission;
import io.etcdhbase.admin.config.InitializationConfiguration.TableSchemaCandidate;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Immutable, offline J55 bootstrap summary derived from the validated M3 physical plan. */
public final class BootstrapPlan {
  public static final int FORMAT_VERSION = 1;

  private static final ObjectMapper CANONICAL_JSON =
      JsonMapper.builder()
          .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
          .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
          .build();

  private final String canonicalSummary;
  private final String digest;
  private final String operationIdCandidate;

  private BootstrapPlan(
      M3TableGroupPlan plan, SnapshotPinConfiguration pins, BootstrapPlanInput input) {
    Map<String, Object> summary = summary(plan, pins, input);
    try {
      byte[] canonical = CANONICAL_JSON.writeValueAsBytes(summary);
      String hex = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical));
      canonicalSummary = new String(canonical, StandardCharsets.UTF_8);
      digest = "sha256:" + hex;
      operationIdCandidate = "bootstrap-candidate-v1-" + hex;
    } catch (IOException | NoSuchAlgorithmException failure) {
      throw new IllegalStateException("cannot summarize the validated bootstrap plan", failure);
    }
  }

  public static BootstrapPlan create(
      M3TableGroupPlan plan, SnapshotPinConfiguration pins, BootstrapPlanInput input) {
    return new BootstrapPlan(
        Objects.requireNonNull(plan, "plan"),
        Objects.requireNonNull(pins, "pins"),
        Objects.requireNonNull(input, "input"));
  }

  /** Canonical, credential-free input for a later durable registration. */
  public String canonicalSummary() {
    return canonicalSummary;
  }

  public String digest() {
    return digest;
  }

  /**
   * Stable candidate for the same effective plan and generation, including across request retries.
   * Durable registration remains authoritative for the operation ID.
   */
  public String operationIdCandidate() {
    return operationIdCandidate;
  }

  private static Map<String, Object> summary(
      M3TableGroupPlan plan, SnapshotPinConfiguration pins, BootstrapPlanInput input) {
    var source = plan.source();
    var profile = source.hbaseProfile();
    var salt = source.saltProfile();
    // Preserve M3 table order because provisioning may stop partway through the table list.
    List<TableSchemaCandidate> tables = source.tables();
    List<String> requiredCapabilities =
        source.tables().getFirst().recordCategories().stream().map(Enum::name).sorted().toList();

    return Map.ofEntries(
        Map.entry("format", "etcd-hbase/bootstrap-plan"),
        Map.entry("format_version", FORMAT_VERSION),
        Map.entry("input_schema_version", input.schemaVersion()),
        Map.entry("generation", input.generation()),
        // The existing M3 fingerprint is persisted in every planned table descriptor.
        Map.entry("m3_plan_fingerprint", "sha256:" + source.fingerprint()),
        Map.entry(
            "table_group",
            Map.of(
                "id", source.tableGroupId(),
                "schema_version", source.schemaVersion(),
                "identity_provider_id", source.identityProviderId())),
        Map.entry(
            "hbase_profile",
            Map.of(
                "id", profile.id(),
                "namespace", profile.namespace(),
                "authentication_mode", profile.authenticationMode().name(),
                "binding_fingerprint", profileFingerprint(profile))),
        Map.entry("history_layout", source.historyLayout().name()),
        Map.entry(
            "salt_profile",
            Map.of(
                "id", salt.id(),
                "strategy_id", salt.strategyId(),
                "encoding_version", salt.encodingVersion(),
                "bucket_count", salt.bucketCount(),
                "salt_width_bytes", salt.saltWidthBytes(),
                "split_keys_hex", normalizedHex(salt.splitKeysHex()))),
        Map.entry(
            "physical_tables",
            tables.stream().map(table -> tableSummary(source.namespace(), table)).toList()),
        Map.entry("configured_namespace_tables", source.configuredNamespaceTableNames()),
        Map.entry("required_capabilities", requiredCapabilities),
        Map.entry("durability", PlannedHBaseTable.INITIAL_DURABILITY.name()),
        Map.entry("region_replication", 1),
        Map.entry(
            "pin_registry",
            Map.of(
                "shard_count", pins.shardCount(),
                "slots_per_shard", pins.slotsPerShard(),
                "lease_millis", pins.leaseMillis())));
  }

  private static Map<String, Object> tableSummary(String namespace, TableSchemaCandidate table) {
    List<Map<String, Object>> families =
        table.columnFamilies().stream()
            .sorted(Comparator.comparing(ColumnFamilySchema::name))
            .map(
                family ->
                    Map.<String, Object>of(
                        "name", family.name(),
                        "min_versions", family.minVersions(),
                        "max_versions", family.maxVersions(),
                        "ttl_seconds", family.ttlSeconds(),
                        "keep_deleted_cells", family.keepDeletedCells().name()))
            .toList();
    return Map.of(
        "physical_name", namespace + ":" + table.tableName(),
        "schema_version", table.schemaVersion(),
        "profile_version", table.profileVersion(),
        "split_keys_hex", normalizedHex(table.splitKeysHex()),
        "record_categories", table.recordCategories().stream().map(Enum::name).sorted().toList(),
        "identity_permissions_fingerprint", permissionsFingerprint(table.identityPermissions()),
        "column_families", families);
  }

  private static String profileFingerprint(HBaseProfile profile) {
    var binding = new LinkedHashMap<String, Object>();
    binding.put("id", profile.id());
    binding.put("connection_string", HBaseQuorum.connectionString(profile));
    binding.put("client_port", profile.clientPort());
    binding.put("namespace", profile.namespace());
    binding.put("authentication_mode", profile.authenticationMode().name());
    binding.put("credential_reference", profile.credentialReference());
    return fingerprint(binding);
  }

  private static String permissionsFingerprint(List<IdentityPermission> permissions) {
    List<Map<String, Object>> normalized =
        permissions.stream()
            .sorted(Comparator.comparing(IdentityPermission::identityRef))
            .map(
                permission ->
                    Map.<String, Object>of(
                        "identity_ref", permission.identityRef(),
                        "permissions",
                            permission.permissions().stream().map(Enum::name).sorted().toList()))
            .toList();
    return fingerprint(normalized);
  }

  private static String fingerprint(Object value) {
    try {
      return "sha256:" + HexFormat.of().formatHex(
          MessageDigest.getInstance("SHA-256").digest(CANONICAL_JSON.writeValueAsBytes(value)));
    } catch (IOException | NoSuchAlgorithmException failure) {
      throw new IllegalStateException("cannot fingerprint bootstrap plan input", failure);
    }
  }

  private static List<String> normalizedHex(List<String> values) {
    return values.stream().map(value -> value.toLowerCase(Locale.ROOT)).toList();
  }
}
