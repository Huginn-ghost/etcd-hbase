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
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Validated, credential-free reference to the exact J55.1a plan output. */
public final class BootstrapPlanReference {
  private static final String SUMMARY_FORMAT = "etcd-hbase/bootstrap-plan";
  private static final String DIGEST_PREFIX = "sha256:";
  private static final String OPERATION_ID_CANDIDATE_PREFIX = "bootstrap-candidate-v1-";
  private static final int MAX_SUMMARY_BYTES = 64 * 1024;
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
    requireCredentialFree(summary);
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

  private static void requireCredentialFree(Object value) {
    if (value instanceof Map<?, ?> object) {
      for (Map.Entry<?, ?> entry : object.entrySet()) {
        if (entry.getKey() instanceof String field && SENSITIVE_FIELDS.contains(field)) {
          throw new IllegalArgumentException("bootstrap plan summary contains a sensitive field");
        }
        requireCredentialFree(entry.getValue());
      }
    } else if (value instanceof List<?> array) {
      array.forEach(BootstrapPlanReference::requireCredentialFree);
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
