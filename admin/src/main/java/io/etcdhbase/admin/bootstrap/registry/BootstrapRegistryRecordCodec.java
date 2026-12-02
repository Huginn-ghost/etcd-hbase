package io.etcdhbase.admin.bootstrap.registry;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/** Canonical, strict JSON codec for a bounded J55.1b1 bootstrap registry record. */
public final class BootstrapRegistryRecordCodec {
  public static final int MAX_RECORD_BYTES = 64 * 1024;

  private static final ObjectMapper JSON =
      JsonMapper.builder(
              JsonFactory.builder()
                  .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                  .streamReadConstraints(
                      StreamReadConstraints.builder().maxNestingDepth(32).build())
                  .build())
          .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
          .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
          .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
          .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
          .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
          .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
          .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
          .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
          .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
          .build();

  public byte[] encode(BootstrapRegistryRecord record) {
    Objects.requireNonNull(record, "record");
    Object document = switch (record.recordVersion()) {
      case BootstrapRegistryRecord.INITIAL_RECORD_VERSION -> new WireRecordV1(
            BootstrapRegistryRecord.FORMAT,
            record.recordVersion(),
            record.targetBinding(),
            record.plan().canonicalSummaryJson(),
            record.plan().digest(),
            record.operationId(),
            record.phase(),
            record.registryTableContract());
      case BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION -> new WireRecordV2(
            BootstrapRegistryRecord.FORMAT,
            record.recordVersion(),
            record.targetBinding(),
            record.plan().canonicalSummaryJson(),
            record.plan().digest(),
            record.operationId(),
            record.phase(),
            record.registryTableContract(),
            record.authControlBindingFingerprint());
      case BootstrapRegistryRecord.ACTIVE_RECORD_VERSION -> new WireRecordV3(
          BootstrapRegistryRecord.FORMAT,
          record.recordVersion(),
          record.targetBinding(),
          record.plan().canonicalSummaryJson(),
          record.plan().digest(),
          record.operationId(),
          record.phase(),
          record.registryTableContract(),
          record.authControlBindingFingerprint());
      default -> throw new IllegalArgumentException("unsupported bootstrap registry record version");
    };
    byte[] encoded = write(document);
    if (encoded.length > MAX_RECORD_BYTES) {
      throw new IllegalArgumentException("bootstrap registry record exceeds 65536 bytes");
    }
    return encoded;
  }

  public BootstrapRegistryRecord decode(byte[] encoded) {
    if (encoded == null || encoded.length == 0 || encoded.length > MAX_RECORD_BYTES) {
      throw new IllegalArgumentException("bootstrap registry record must be 1..65536 bytes");
    }

    BootstrapRegistryRecord record;
    try {
      String json =
          StandardCharsets.UTF_8
              .newDecoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT)
              .decode(ByteBuffer.wrap(encoded))
              .toString();
      JsonNode root = JSON.readTree(json);
      if (root == null || !root.isObject()) {
        throw new IllegalArgumentException("bootstrap registry record must be a JSON object");
      }
      JsonNode version = root.get("record_version");
      if (version == null || !version.isIntegralNumber() || !version.canConvertToInt()) {
        throw new IllegalArgumentException("bootstrap registry record version is invalid");
      }
      record = switch (version.intValue()) {
        case BootstrapRegistryRecord.INITIAL_RECORD_VERSION -> decodeV1(root);
        case BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION -> decodeV2(root);
        case BootstrapRegistryRecord.ACTIVE_RECORD_VERSION -> decodeV3(root);
        default -> throw new IllegalArgumentException(
            "unsupported bootstrap registry record version");
      };
    } catch (IOException failure) {
      throw new IllegalArgumentException(
          "bootstrap registry record violates its JSON contract", failure);
    }

    if (!Arrays.equals(encode(record), encoded)) {
      throw new IllegalArgumentException("bootstrap registry record is not canonical JSON");
    }
    return record;
  }

  private static BootstrapRegistryRecord decodeV1(JsonNode root) throws IOException {
    WireRecordV1 document = JSON.treeToValue(root, WireRecordV1.class);
    if (!BootstrapRegistryRecord.FORMAT.equals(document.format())
        || document.recordVersion() != BootstrapRegistryRecord.INITIAL_RECORD_VERSION) {
      throw new IllegalArgumentException("bootstrap registry record format is unsupported");
    }
    BootstrapPlanReference plan =
        BootstrapPlanReference.fromStored(
            document.bootstrapPlanSummaryJson(), document.bootstrapPlanDigest());
    return new BootstrapRegistryRecord(
        document.recordVersion(),
        document.targetBinding(),
        plan,
        document.operationId(),
        document.phase(),
        document.registryTableContract(),
        null);
  }

  private static BootstrapRegistryRecord decodeV2(JsonNode root) throws IOException {
    WireRecordV2 document = JSON.treeToValue(root, WireRecordV2.class);
    if (!BootstrapRegistryRecord.FORMAT.equals(document.format())
        || document.recordVersion() != BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION) {
      throw new IllegalArgumentException("bootstrap registry record format is unsupported");
    }
    BootstrapPlanReference plan =
        BootstrapPlanReference.fromStored(
            document.bootstrapPlanSummaryJson(), document.bootstrapPlanDigest());
    return new BootstrapRegistryRecord(
        document.recordVersion(),
        document.targetBinding(),
        plan,
        document.operationId(),
        document.phase(),
        document.registryTableContract(),
        document.authControlBindingFingerprint());
  }

  private static BootstrapRegistryRecord decodeV3(JsonNode root) throws IOException {
    WireRecordV3 document = JSON.treeToValue(root, WireRecordV3.class);
    if (!BootstrapRegistryRecord.FORMAT.equals(document.format())
        || document.recordVersion() != BootstrapRegistryRecord.ACTIVE_RECORD_VERSION) {
      throw new IllegalArgumentException("bootstrap registry record format is unsupported");
    }
    BootstrapPlanReference plan =
        BootstrapPlanReference.fromStored(
            document.bootstrapPlanSummaryJson(), document.bootstrapPlanDigest());
    return new BootstrapRegistryRecord(
        document.recordVersion(),
        document.targetBinding(),
        plan,
        document.operationId(),
        document.phase(),
        document.registryTableContract(),
        document.authControlBindingFingerprint());
  }

  private static byte[] write(Object document) {
    try {
      return JSON.writeValueAsBytes(document);
    } catch (IOException failure) {
      throw new IllegalStateException("cannot encode bootstrap registry record", failure);
    }
  }

  private record WireRecordV1(
      String format,
      int recordVersion,
      BootstrapTargetBinding targetBinding,
      String bootstrapPlanSummaryJson,
      String bootstrapPlanDigest,
      String operationId,
      BootstrapRegistryPhase phase,
      BootstrapRegistryTableContract registryTableContract) {}

  private record WireRecordV2(
      String format,
      int recordVersion,
      BootstrapTargetBinding targetBinding,
      String bootstrapPlanSummaryJson,
      String bootstrapPlanDigest,
      String operationId,
      BootstrapRegistryPhase phase,
      BootstrapRegistryTableContract registryTableContract,
      String authControlBindingFingerprint) {}

  private record WireRecordV3(
      String format,
      int recordVersion,
      BootstrapTargetBinding targetBinding,
      String bootstrapPlanSummaryJson,
      String bootstrapPlanDigest,
      String operationId,
      BootstrapRegistryPhase phase,
      BootstrapRegistryTableContract registryTableContract,
      String authControlBindingFingerprint) {}
}
