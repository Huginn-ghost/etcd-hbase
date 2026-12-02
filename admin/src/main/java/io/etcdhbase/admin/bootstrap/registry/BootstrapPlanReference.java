package io.etcdhbase.admin.bootstrap.registry;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.etcdhbase.admin.BootstrapPlan;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/** Validated, credential-free reference to the exact J55.1a plan output. */
public final class BootstrapPlanReference {
  private static final String SUMMARY_FORMAT = "etcd-hbase/bootstrap-plan";
  private static final String DIGEST_PREFIX = "sha256:";
  private static final String M3_PLAN_FINGERPRINT = "m3_plan_fingerprint";
  private static final Pattern SHA256_FINGERPRINT = Pattern.compile("sha256:[0-9a-f]{64}");
  private static final String OPERATION_ID_CANDIDATE_PREFIX = "bootstrap-candidate-v1-";
  private static final int MAX_SUMMARY_BYTES = 64 * 1024;
  private static final Set<String> SUMMARY_FIELDS =
      Set.of(
          "format",
          "format_version",
          "input_schema_version",
          "generation",
          "table_group",
          "hbase_profile",
          "history_layout",
          "salt_profile",
          "physical_tables",
          "configured_namespace_tables",
          "required_capabilities",
          "durability",
          "region_replication",
          "pin_registry");
  private static final Set<String> TABLE_GROUP_FIELDS =
      Set.of("id", "schema_version", "identity_provider_id");
  private static final Set<String> HBASE_PROFILE_FIELDS =
      Set.of("id", "namespace", "authentication_mode", "binding_fingerprint");
  private static final Set<String> SALT_PROFILE_FIELDS =
      Set.of(
          "id",
          "strategy_id",
          "encoding_version",
          "bucket_count",
          "salt_width_bytes",
          "split_keys_hex");
  private static final Set<String> PHYSICAL_TABLE_FIELDS =
      Set.of(
          "physical_name",
          "schema_version",
          "profile_version",
          "split_keys_hex",
          "record_categories",
          "identity_permissions_fingerprint",
          "column_families");
  private static final Set<String> COLUMN_FAMILY_FIELDS =
      Set.of("name", "min_versions", "max_versions", "ttl_seconds", "keep_deleted_cells");
  private static final Set<String> PIN_REGISTRY_FIELDS =
      Set.of("shard_count", "slots_per_shard", "lease_millis");
  private static final Set<String> SENSITIVE_FIELDS =
      Set.of("connection_string", "credential_reference", "password", "quorum", "secret", "token");
  private static final ObjectMapper CANONICAL_JSON =
      JsonMapper.builder(
              JsonFactory.builder()
                  .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                  .streamReadConstraints(
                      StreamReadConstraints.builder().maxNestingDepth(32).build())
                  .build())
          .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
          .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .build();

  private final String canonicalSummaryJson;
  private final String digest;
  private final String operationIdCandidate;
  private final String targetProfileId;
  private final String targetNamespace;
  private final String targetTableGroupId;
  private final long targetGeneration;

  private BootstrapPlanReference(
      String canonicalSummaryJson, String digest, String operationIdCandidate) {
    this.canonicalSummaryJson =
        Objects.requireNonNull(canonicalSummaryJson, "canonicalSummaryJson");
    this.digest = Objects.requireNonNull(digest, "digest");
    this.operationIdCandidate =
        Objects.requireNonNull(operationIdCandidate, "operationIdCandidate");
    if (canonicalSummaryJson.getBytes(StandardCharsets.UTF_8).length > MAX_SUMMARY_BYTES) {
      throw new IllegalArgumentException(
          "bootstrap plan summary exceeds the registry record limit");
    }

    Map<?, ?> summary = readCanonicalSummary(canonicalSummaryJson);
    String planHash = sha256Hex(canonicalSummaryJson);
    if (!digest.equals(DIGEST_PREFIX + planHash)
        || !operationIdCandidate.equals(OPERATION_ID_CANDIDATE_PREFIX + planHash)) {
      throw new IllegalArgumentException(
          "bootstrap plan digest or operation identifier candidate is invalid");
    }
    requireString(summary, "format", SUMMARY_FORMAT);
    requireInteger(summary, "format_version", BootstrapPlan.FORMAT_VERSION);
    targetGeneration = integer(summary, "generation");
    if (targetGeneration < 1) {
      throw new IllegalArgumentException("bootstrap plan generation must be positive");
    }
    targetProfileId = nestedString(summary, "hbase_profile", "id");
    targetNamespace = nestedString(summary, "hbase_profile", "namespace");
    targetTableGroupId = nestedString(summary, "table_group", "id");
    requireSupportedCredentialFreeSummary(summary);
  }

  public static BootstrapPlanReference from(BootstrapPlan plan) {
    Objects.requireNonNull(plan, "plan");
    return new BootstrapPlanReference(
        plan.canonicalSummary(), plan.digest(), plan.operationIdCandidate());
  }

  static BootstrapPlanReference fromStored(String canonicalSummaryJson, String digest) {
    return new BootstrapPlanReference(
        canonicalSummaryJson,
        digest,
        OPERATION_ID_CANDIDATE_PREFIX + sha256Hex(canonicalSummaryJson));
  }

  public String canonicalSummaryJson() {
    return canonicalSummaryJson;
  }

  public String digest() {
    return digest;
  }

  public String operationIdCandidate() {
    return operationIdCandidate;
  }

  public void requireMatches(BootstrapTargetBinding target) {
    Objects.requireNonNull(target, "target");
    if (!target.targetProfileId().equals(targetProfileId)
        || !target.namespace().equals(targetNamespace)
        || !target.tableGroupId().equals(targetTableGroupId)
        || target.generation() != targetGeneration) {
      throw new IllegalArgumentException(
          "bootstrap plan summary does not match the target binding");
    }
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof BootstrapPlanReference that)) {
      return false;
    }
    return canonicalSummaryJson.equals(that.canonicalSummaryJson)
        && digest.equals(that.digest);
  }

  @Override
  public int hashCode() {
    return Objects.hash(canonicalSummaryJson, digest);
  }

  @Override
  public String toString() {
    return "BootstrapPlanReference[canonicalSummaryJson=<redacted>, "
        + "digest=<redacted>, operationIdCandidate=<redacted>]";
  }

  private static Map<?, ?> readCanonicalSummary(String summaryJson) {
    try {
      Object parsed = CANONICAL_JSON.readValue(summaryJson, Object.class);
      if (!(parsed instanceof Map<?, ?> summary)
          || !CANONICAL_JSON.writeValueAsString(parsed).equals(summaryJson)) {
        throw new IllegalArgumentException("bootstrap plan summary is not canonical JSON");
      }
      return summary;
    } catch (IOException failure) {
      throw new IllegalArgumentException("bootstrap plan summary is invalid JSON");
    }
  }

  private static void requireSupportedCredentialFreeSummary(Map<?, ?> summary) {
    // Version 1 exists both before and after J55.1a added the descriptor fingerprint.
    if (summary.containsKey(M3_PLAN_FINGERPRINT)) {
      if (summary.size() != SUMMARY_FIELDS.size() + 1
          || !summary.keySet().containsAll(SUMMARY_FIELDS)
          || !(summary.get(M3_PLAN_FINGERPRINT) instanceof String fingerprint)
          || !SHA256_FINGERPRINT.matcher(fingerprint).matches()) {
        throw new IllegalArgumentException("bootstrap plan summary schema is unsupported");
      }
    } else {
      requireFields(summary, SUMMARY_FIELDS);
    }
    Map<?, ?> tableGroup = requireObject(summary.get("table_group"), TABLE_GROUP_FIELDS);
    Map<?, ?> hbaseProfile = requireObject(summary.get("hbase_profile"), HBASE_PROFILE_FIELDS);
    Map<?, ?> saltProfile = requireObject(summary.get("salt_profile"), SALT_PROFILE_FIELDS);
    Map<?, ?> pinRegistry = requireObject(summary.get("pin_registry"), PIN_REGISTRY_FIELDS);

    requireStringFields(summary, "format", "history_layout", "durability");
    requireInteger(summary, "input_schema_version", BootstrapPlanInput.CURRENT_SCHEMA_VERSION);
    requireInteger(summary, "region_replication");
    requireStringFields(tableGroup, "id", "identity_provider_id");
    requireInteger(tableGroup, "schema_version");
    requireStringFields(
        hbaseProfile, "id", "namespace", "authentication_mode", "binding_fingerprint");
    requireStringFields(saltProfile, "id", "strategy_id");
    requireInteger(saltProfile, "encoding_version");
    requireInteger(saltProfile, "bucket_count");
    requireInteger(saltProfile, "salt_width_bytes");
    requireStringArray(saltProfile, "split_keys_hex");
    requireStringArray(summary, "configured_namespace_tables");
    requireStringArray(summary, "required_capabilities");
    requireInteger(pinRegistry, "shard_count");
    requireInteger(pinRegistry, "slots_per_shard");
    requireInteger(pinRegistry, "lease_millis");

    for (Object physicalTableValue : requireArray(summary, "physical_tables")) {
      Map<?, ?> physicalTable = requireObject(physicalTableValue, PHYSICAL_TABLE_FIELDS);
      requireStringFields(physicalTable, "physical_name", "identity_permissions_fingerprint");
      requireInteger(physicalTable, "schema_version");
      requireInteger(physicalTable, "profile_version");
      requireStringArray(physicalTable, "split_keys_hex");
      requireStringArray(physicalTable, "record_categories");
      for (Object columnFamilyValue : requireArray(physicalTable, "column_families")) {
        Map<?, ?> columnFamily = requireObject(columnFamilyValue, COLUMN_FAMILY_FIELDS);
        requireStringFields(columnFamily, "name", "keep_deleted_cells");
        requireInteger(columnFamily, "min_versions");
        requireInteger(columnFamily, "max_versions");
        requireInteger(columnFamily, "ttl_seconds");
      }
    }

    requireNoSensitiveFields(summary);
  }

  private static void requireFields(Map<?, ?> value, Set<String> expectedFields) {
    if (!value.keySet().equals(expectedFields)) {
      throw new IllegalArgumentException("bootstrap plan summary schema is unsupported");
    }
  }

  private static Map<?, ?> requireObject(Object value, Set<String> expectedFields) {
    if (!(value instanceof Map<?, ?> object)) {
      throw new IllegalArgumentException("bootstrap plan summary schema is unsupported");
    }
    requireFields(object, expectedFields);
    return object;
  }

  private static List<?> requireArray(Map<?, ?> value, String field) {
    Object array = value.get(field);
    if (!(array instanceof List<?> elements)) {
      throw new IllegalArgumentException("bootstrap plan summary schema is unsupported");
    }
    return elements;
  }

  private static void requireStringFields(Map<?, ?> value, String... fields) {
    for (String field : fields) {
      if (!(value.get(field) instanceof String)) {
        throw new IllegalArgumentException("bootstrap plan summary schema is unsupported");
      }
    }
  }

  private static void requireStringArray(Map<?, ?> value, String field) {
    if (requireArray(value, field).stream().anyMatch(element -> !(element instanceof String))) {
      throw new IllegalArgumentException("bootstrap plan summary schema is unsupported");
    }
  }

  private static void requireInteger(Map<?, ?> value, String field) {
    integer(value, field);
  }

  private static void requireNoSensitiveFields(Object value) {
    if (value instanceof Map<?, ?> object) {
      for (Map.Entry<?, ?> entry : object.entrySet()) {
        if (entry.getKey() instanceof String field && SENSITIVE_FIELDS.contains(field)) {
          throw new IllegalArgumentException("bootstrap plan summary contains a sensitive field");
        }
        requireNoSensitiveFields(entry.getValue());
      }
    } else if (value instanceof List<?> array) {
      array.forEach(BootstrapPlanReference::requireNoSensitiveFields);
    }
  }

  private static void requireString(Map<?, ?> values, String name, String expected) {
    if (!expected.equals(values.get(name))) {
      throw new IllegalArgumentException("bootstrap plan summary format is unsupported");
    }
  }

  private static void requireInteger(Map<?, ?> values, String name, long expected) {
    if (integer(values, name) != expected) {
      throw new IllegalArgumentException("bootstrap plan summary version is unsupported");
    }
  }

  private static String nestedString(Map<?, ?> values, String objectName, String fieldName) {
    Object object = values.get(objectName);
    if (!(object instanceof Map<?, ?> nested)
        || !(nested.get(fieldName) instanceof String text)
        || text.isBlank()) {
      throw new IllegalArgumentException(
          "bootstrap plan summary is missing a target binding field");
    }
    return text;
  }

  private static long integer(Map<?, ?> values, String name) {
    Object value = values.get(name);
    if (!(value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long)) {
      throw new IllegalArgumentException("bootstrap plan summary is missing an integer field");
    }
    return ((Number) value).longValue();
  }

  private static String sha256Hex(String value) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("SHA-256 is unavailable", unavailable);
    }
  }
}
