package io.etcdhbase.admin.bootstrap.registry;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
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
    WireRecord document =
        new WireRecord(
            BootstrapRegistryRecord.FORMAT,
            record.recordVersion(),
            record.targetBinding(),
            record.plan().canonicalSummaryJson(),
            record.plan().digest(),
            record.operationId(),
            record.phase(),
            record.registryTableContract());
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

    WireRecord document;
    try {
      String json =
          StandardCharsets.UTF_8
              .newDecoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT)
              .decode(ByteBuffer.wrap(encoded))
              .toString();
      document = JSON.readValue(json, WireRecord.class);
    } catch (IOException failure) {
      throw new IllegalArgumentException("bootstrap registry record violates its JSON contract");
    }

    if (document == null) {
      throw new IllegalArgumentException("bootstrap registry record must be a JSON object");
    }
    if (!BootstrapRegistryRecord.FORMAT.equals(document.format())) {
      throw new IllegalArgumentException("bootstrap registry record format is unsupported");
    }
    if (document.recordVersion() != BootstrapRegistryRecord.CURRENT_RECORD_VERSION) {
      throw new IllegalArgumentException("unsupported bootstrap registry record version");
    }

    BootstrapPlanReference plan =
        BootstrapPlanReference.fromStored(
            document.bootstrapPlanSummaryJson(), document.bootstrapPlanDigest());
    BootstrapRegistryRecord record =
        new BootstrapRegistryRecord(
            document.recordVersion(),
            document.targetBinding(),
            plan,
            document.operationId(),
            document.phase(),
            document.registryTableContract());
    if (!Arrays.equals(encode(record), encoded)) {
      throw new IllegalArgumentException("bootstrap registry record is not canonical JSON");
    }
    return record;
  }

  private static byte[] write(WireRecord document) {
    try {
      return JSON.writeValueAsBytes(document);
    } catch (IOException failure) {
      throw new IllegalStateException("cannot encode bootstrap registry record", failure);
    }
  }

  private record WireRecord(
      String format,
      int recordVersion,
      BootstrapTargetBinding targetBinding,
      String bootstrapPlanSummaryJson,
      String bootstrapPlanDigest,
      String operationId,
      BootstrapRegistryPhase phase,
      BootstrapRegistryTableContract registryTableContract) {}
}
