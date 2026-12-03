package io.etcdhbase.core.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

class SchemaCapabilityManifestTest {
  @Test
  void manifestEncodingIsCanonicalAndRoundTripsProducerOwnedDeclarations() {
    var writerCapability =
        new SchemaCapability("system.record.DEPLOYMENT_BINDING", 2, OptionalInt.of(3));
    var readOnlyCapability = new SchemaCapability("producer.read-only", 1, OptionalInt.empty());
    var manifest = new SchemaCapabilityManifest(List.of(writerCapability, readOnlyCapability));

    String encoded = manifest.encode();
    var parsed = SchemaCapabilityManifest.parse(encoded);

    assertEquals(List.of(readOnlyCapability, writerCapability), parsed.capabilities());
    assertEquals(encoded, parsed.encode());
  }

  @Test
  void unknownVersionsUnknownFieldsAndNonCanonicalJsonFailClosed() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SchemaCapabilityManifest.parse("{\"format_version\":2,\"capabilities\":[]}"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SchemaCapabilityManifest.parse(
                "{\"format_version\":1,\"capabilities\":[],\"future\":true}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> SchemaCapabilityManifest.parse("{ \"format_version\":1,\"capabilities\":[]}"));
  }

  @Test
  void duplicateIdentifiersAndMalformedJsonAreRejected() {
    var capability = new SchemaCapability("producer.duplicate", 1, OptionalInt.of(1));
    assertThrows(
        IllegalArgumentException.class,
        () -> new SchemaCapabilityManifest(List.of(capability, capability)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SchemaCapabilityManifest.parse(
                "{\"format_version\":1,\"format_version\":1,\"capabilities\":[]}"));
    assertThrows(IllegalArgumentException.class, () -> SchemaCapabilityManifest.parse(null));
  }

  @Test
  void trailingValuesOversizedPayloadsAndExcessiveCapabilityListsAreRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SchemaCapabilityManifest.parse(
                "{\"format_version\":1,\"capabilities\":[]} {}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> SchemaCapabilityManifest.parse("x".repeat(64 * 1024 + 1)));

    List<SchemaCapability> tooMany = new ArrayList<>();
    for (int index = 0; index < 257; index++) {
      tooMany.add(new SchemaCapability("producer.capability-" + index, 1, OptionalInt.of(1)));
    }
    assertThrows(
        IllegalArgumentException.class, () -> new SchemaCapabilityManifest(tooMany));
  }
}
