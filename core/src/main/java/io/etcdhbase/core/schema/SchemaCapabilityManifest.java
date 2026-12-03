package io.etcdhbase.core.schema;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;

/** Versioned, canonical descriptor value containing producer-owned schema capabilities. */
public record SchemaCapabilityManifest(List<SchemaCapability> capabilities) {
  public static final String DESCRIPTOR_ATTRIBUTE = "etcdhbase.schema-capabilities";
  public static final int FORMAT_VERSION = 1;

  private static final int MAX_ENCODED_BYTES = 64 * 1024;
  private static final int MAX_CAPABILITIES = 256;
  private static final Set<String> MANIFEST_FIELDS = Set.of("format_version", "capabilities");
  private static final Set<String> CAPABILITY_FIELDS =
      Set.of("id", "minimum_reader_version", "minimum_writer_version");
  private static final ObjectMapper JSON =
      JsonMapper.builder(
              JsonFactory.builder()
                  .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                  .streamReadConstraints(
                      StreamReadConstraints.builder().maxNestingDepth(8).build())
                  .build())
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .build();

  public SchemaCapabilityManifest {
    if (capabilities == null || capabilities.size() > MAX_CAPABILITIES) {
      throw new IllegalArgumentException("schema capability manifest has an invalid size");
    }
    List<SchemaCapability> sorted = new ArrayList<>(capabilities);
    if (sorted.stream().anyMatch(capability -> capability == null)) {
      throw new IllegalArgumentException("schema capability manifest contains an empty entry");
    }
    sorted.sort(Comparator.comparing(SchemaCapability::id));
    Set<String> identifiers = new HashSet<>();
    for (SchemaCapability capability : sorted) {
      if (!identifiers.add(capability.id())) {
        throw new IllegalArgumentException(
            "schema capability manifest contains duplicate identifiers");
      }
    }
    capabilities = List.copyOf(sorted);
  }

  public static SchemaCapabilityManifest of(Collection<SchemaCapability> capabilities) {
    if (capabilities == null) {
      throw new IllegalArgumentException("schema capability manifest is required");
    }
    return new SchemaCapabilityManifest(List.copyOf(capabilities));
  }

  /** Returns the canonical JSON value to store under {@link #DESCRIPTOR_ATTRIBUTE}. */
  public String encode() {
    ObjectNode root = JSON.createObjectNode();
    root.put("format_version", FORMAT_VERSION);
    ArrayNode entries = root.putArray("capabilities");
    for (SchemaCapability capability : capabilities) {
      ObjectNode entry = JSON.createObjectNode();
      entry.put("id", capability.id());
      entry.put("minimum_reader_version", capability.minimumReaderVersion());
      if (capability.minimumWriterVersion().isPresent()) {
        entry.put("minimum_writer_version", capability.minimumWriterVersion().getAsInt());
      } else {
        entry.putNull("minimum_writer_version");
      }
      entries.add(entry);
    }
    try {
      String encoded = JSON.writeValueAsString(root);
      if (encoded.getBytes(StandardCharsets.UTF_8).length > MAX_ENCODED_BYTES) {
        throw new IllegalArgumentException("schema capability manifest exceeds the size limit");
      }
      return encoded;
    } catch (IOException failure) {
      throw new IllegalStateException("cannot encode schema capability manifest", failure);
    }
  }

  /**
   * Parses a required descriptor value. Missing, non-canonical, or unknown versions are rejected.
   */
  public static SchemaCapabilityManifest parse(String encoded) {
    if (encoded == null || encoded.isBlank()) {
      throw new IllegalArgumentException("schema capability manifest is missing");
    }
    if (encoded.getBytes(StandardCharsets.UTF_8).length > MAX_ENCODED_BYTES) {
      throw new IllegalArgumentException("schema capability manifest exceeds the size limit");
    }

    JsonNode root;
    try {
      root = JSON.readTree(encoded);
    } catch (IOException failure) {
      throw new IllegalArgumentException("schema capability manifest is invalid JSON");
    }
    requireObjectFields(root, MANIFEST_FIELDS);
    int formatVersion = positiveInteger(root.get("format_version"), "format_version");
    if (formatVersion != FORMAT_VERSION) {
      throw new IllegalArgumentException("schema capability manifest format is unsupported");
    }
    JsonNode entries = root.get("capabilities");
    if (!entries.isArray() || entries.size() > MAX_CAPABILITIES) {
      throw new IllegalArgumentException(
          "schema capability manifest has an invalid capability list");
    }

    List<SchemaCapability> capabilities = new ArrayList<>(entries.size());
    for (JsonNode entry : entries) {
      requireObjectFields(entry, CAPABILITY_FIELDS);
      JsonNode id = entry.get("id");
      if (!id.isTextual()) {
        throw new IllegalArgumentException("schema capability identifier is invalid");
      }
      int minimumReaderVersion =
          positiveInteger(entry.get("minimum_reader_version"), "minimum_reader_version");
      JsonNode minimumWriterValue = entry.get("minimum_writer_version");
      OptionalInt minimumWriterVersion =
          minimumWriterValue.isNull()
              ? OptionalInt.empty()
              : OptionalInt.of(
                  positiveInteger(minimumWriterValue, "minimum_writer_version"));
      capabilities.add(
          new SchemaCapability(id.textValue(), minimumReaderVersion, minimumWriterVersion));
    }

    SchemaCapabilityManifest manifest = new SchemaCapabilityManifest(capabilities);
    if (!manifest.encode().equals(encoded)) {
      throw new IllegalArgumentException("schema capability manifest is not canonical JSON");
    }
    return manifest;
  }

  private static void requireObjectFields(JsonNode value, Set<String> expectedFields) {
    if (value == null || !value.isObject()) {
      throw new IllegalArgumentException("schema capability manifest has an invalid object");
    }
    Set<String> actualFields = new HashSet<>();
    value.fieldNames().forEachRemaining(actualFields::add);
    if (!actualFields.equals(expectedFields)) {
      throw new IllegalArgumentException("schema capability manifest contains unsupported fields");
    }
  }

  private static int positiveInteger(JsonNode value, String field) {
    if (value == null
        || !value.isIntegralNumber()
        || !value.canConvertToInt()
        || value.intValue() < 1) {
      throw new IllegalArgumentException(field + " must be positive");
    }
    return value.intValue();
  }
}
