package io.etcdhbase.admin.backup;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonStreamContext;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.Set;

/**
 * Bounded, internal JSON reader for the existing manifest model. Parsing is not verification of
 * artifact contents or of source completeness. This reader does not publish a persistence format.
 */
final class BackupManifestJsonReader {
  static final int MAX_INPUT_BYTES = 8 * 1024 * 1024;
  private static final int MAX_NAME_LENGTH = 128;
  private static final int MAX_OBJECT_PROPERTIES = 19;
  private static final int MAX_NUMBER_LENGTH = 20;
  private static final int MAX_FIXED_STRING_LENGTH = 64;
  private static final Set<String> IDENTIFIER_FIELDS = Set.of(
      "trust_domain_id", "cluster_id", "table_group_id", "salt_profile_id", "salt_strategy_id",
      "history_layout_id", "table_id", "physical_name", "artifact_id", "snapshot_name",
      "table_artifact_id");

  private final int maxInputBytes;
  private final BackupManifestLimits limits;
  private final JsonFactory factory;
  private final ObjectMapper mapper;

  BackupManifestJsonReader(int maxInputBytes, BackupManifestLimits limits) {
    if (maxInputBytes <= 0 || maxInputBytes > MAX_INPUT_BYTES) {
      throw new IllegalArgumentException("invalid manifest input byte limit");
    }
    this.maxInputBytes = maxInputBytes;
    this.limits = Objects.requireNonNull(limits, "limits");
    int maxStringLength = Math.min(maxInputBytes,
        Math.max(MAX_FIXED_STRING_LENGTH, limits.maxIdentifierBytes()));
    factory = JsonFactory.builder()
        .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
        .streamReadConstraints(StreamReadConstraints.builder()
            .maxNestingDepth(8)
            .maxTokenCount(Math.min((long) maxInputBytes,
                512L + 40L * ((long) limits.maxTables() + limits.maxArtifacts())))
            .maxNameLength(MAX_NAME_LENGTH)
            .maxNumberLength(MAX_NUMBER_LENGTH)
            .maxStringLength(maxStringLength)
            .build())
        .build();
    mapper = JsonMapper.builder(factory)
        .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
        .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
        .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
        .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
        .build();
  }

  /** Reads one bounded JSON object; the caller retains ownership of the input stream. */
  BackupManifest read(InputStream input) throws IOException {
    Objects.requireNonNull(input, "input");
    byte[] bytes;
    try {
      bytes = input.readNBytes(maxInputBytes + 1);
    } catch (IOException ignored) {
      throw new SourceReadException();
    }
    if (bytes.length == 0 || bytes.length > maxInputBytes) {
      throw invalidInput();
    }
    try {
      preflight(bytes);
      ObjectNode root = mapper.readValue(bytes, ObjectNode.class);
      JsonNode version = root.get("format_version");
      if (version != null && version.isIntegralNumber()
          && version.canConvertToInt()
          && version.intValue() == BackupManifest.CURRENT_FORMAT_VERSION
          && !root.has("snapshot_proof")) {
        // v1 manifests predate the optional J57.3 proof; inject its explicit null so strict
        // creator-property checks remain enabled for every required field.
        root.putNull("snapshot_proof");
      }
      return mapper.treeToValue(root, BackupManifest.class);
    } catch (IOException parseFailure) {
      // Parser errors can include input values; source read failures were handled separately.
      throw invalidInput();
    }
  }

  static final class SourceReadException extends IOException {
    SourceReadException() {
      super("backup manifest input is unavailable");
    }
  }

  /** Validate collection and token bounds before Jackson allocates record collections. */
  private void preflight(byte[] bytes) throws IOException {
    Deque<ArrayCounter> arrays = new ArrayDeque<>();
    try (JsonParser parser = factory.createParser(bytes)) {
      JsonToken token = parser.nextToken();
      if (token != JsonToken.START_OBJECT) {
        throw invalidInput();
      }
      while ((token = parser.nextToken()) != null) {
        inspectToken(parser, token, arrays);
      }
    }
  }

  private void inspectToken(
      JsonParser parser, JsonToken token, Deque<ArrayCounter> arrays) throws IOException {
    switch (token) {
      case FIELD_NAME -> checkObjectField(parser.getParsingContext());
      case START_ARRAY -> arrays.push(arrayCounter(parser.getParsingContext(), arrays));
      case END_ARRAY -> arrays.pop();
      case START_OBJECT -> countNestedObject(parser.getParsingContext(), arrays);
      default -> inspectScalar(parser, token, arrays);
    }
  }

  private static void checkObjectField(JsonStreamContext context) {
    if (context.getEntryCount() > MAX_OBJECT_PROPERTIES) {
      throw invalidInput();
    }
  }

  private static void countNestedObject(
      JsonStreamContext context, Deque<ArrayCounter> arrays) {
    JsonStreamContext parent = context.getParent();
    if (parent != null && parent.inArray()) {
      countArrayEntry(arrays);
    }
  }

  private void inspectScalar(
      JsonParser parser, JsonToken token, Deque<ArrayCounter> arrays) throws IOException {
    if (!token.isScalarValue()) {
      return;
    }
    if (parser.getParsingContext().inArray()) {
      countArrayEntry(arrays);
    }
    if (token == JsonToken.VALUE_STRING) {
      checkString(parser);
    }
  }

  private static void countArrayEntry(Deque<ArrayCounter> arrays) {
    if (arrays.isEmpty()) {
      throw invalidInput();
    }
    arrays.peek().countEntry();
  }

  private ArrayCounter arrayCounter(JsonStreamContext context, Deque<ArrayCounter> arrays) {
    JsonStreamContext parent = context.getParent();
    if (!arrays.isEmpty() || parent == null || !parent.inObject() || parent.getParent() == null) {
      throw invalidInput();
    }
    String name = parent.getCurrentName();
    if (parent.getParent().inRoot() && "tables".equals(name)) {
      return new ArrayCounter(limits.maxTables());
    }
    if (parent.getParent().inRoot() && "artifacts".equals(name)) {
      return new ArrayCounter(limits.maxArtifacts());
    }
    JsonStreamContext proof = parent.getParent();
    if ("tables".equals(name) && proof.inObject() && "snapshot_proof".equals(proof.getCurrentName())
        && proof.getParent() != null && proof.getParent().inRoot()) {
      return new ArrayCounter(limits.maxTables());
    }
    if ("retained_system_record_type_ids".equals(name) && proof.inObject()
        && "snapshot_proof".equals(proof.getCurrentName())
        && proof.getParent() != null && proof.getParent().inRoot()) {
      return new ArrayCounter(64);
    }
    throw invalidInput();
  }

  private void checkString(JsonParser parser) throws IOException {
    String value = parser.getText();
    String name = parser.currentName();
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
      throw invalidInput();
    }
    if (name != null && IDENTIFIER_FIELDS.contains(name)
        && value.getBytes(StandardCharsets.UTF_8).length > limits.maxIdentifierBytes()) {
      throw invalidInput();
    }
  }

  private static IllegalArgumentException invalidInput() {
    return new IllegalArgumentException("backup manifest input is invalid or exceeds its limits");
  }

  private static final class ArrayCounter {
    private final int maxEntries;
    private int entries;

    private ArrayCounter(int maxEntries) {
      this.maxEntries = maxEntries;
    }

    private void countEntry() {
      if (entries == maxEntries) {
        throw invalidInput();
      }
      entries++;
    }
  }
}
