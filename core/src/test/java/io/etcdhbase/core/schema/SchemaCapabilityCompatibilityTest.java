package io.etcdhbase.core.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SchemaCapabilityCompatibilityTest {
  @Test
  void producerDefinedCapabilityCanDeclareItsOwnReaderAndWriterRequirements() {
    String capabilityId = "system.record.DEPLOYMENT_BINDING";
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Set.of(capabilityId),
            List.of(new SchemaCapability(capabilityId, 2, OptionalInt.of(3))),
            List.of(new SchemaCapabilityCompatibility.Support(capabilityId, 2, OptionalInt.of(3))));

    assertTrue(assessment.canRead());
    assertTrue(assessment.canWrite());
    assertTrue(assessment.unknownCapabilities().isEmpty());
  }

  @Test
  void readerAndWriterCompatibilityAreReportedSeparately() {
    String capabilityId = "producer.append-only";
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Set.of(capabilityId),
            List.of(new SchemaCapability(capabilityId, 2, OptionalInt.of(4))),
            List.of(new SchemaCapabilityCompatibility.Support(capabilityId, 2, OptionalInt.of(3))));

    assertTrue(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.writerIncompatibleCapabilities());
  }

  @Test
  void readCompatibilityCanExistWhenReaderVersionIsTooOldForTheDeclaredFormat() {
    String capabilityId = "producer.write-path";
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Set.of(capabilityId),
            List.of(new SchemaCapability(capabilityId, 3, OptionalInt.of(2))),
            List.of(new SchemaCapabilityCompatibility.Support(capabilityId, 2, OptionalInt.of(2))));

    assertFalse(assessment.canRead());
    assertTrue(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.readerIncompatibleCapabilities());
  }

  @Test
  void producerCanDeclareAReadOnlyCapability() {
    String capabilityId = "producer.archived-layout";
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Set.of(capabilityId),
            List.of(new SchemaCapability(capabilityId, 2, OptionalInt.empty())),
            List.of(
                new SchemaCapabilityCompatibility.Support(
                    capabilityId, 2, OptionalInt.empty())));

    assertTrue(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.writerIncompatibleCapabilities());
  }

  @Test
  void unmanifestedDescriptorCategoryFailsClosed() {
    String capabilityId = "producer.future-format";
    var assessment = evaluate(Set.of(), Set.of(capabilityId), List.of(), List.of());

    assertFalse(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.unknownCapabilities());
  }

  @Test
  void requiredCategoryMissingFromDescriptorFailsClosed() {
    String capabilityId = "producer.required-index";
    var assessment = evaluate(Set.of(capabilityId), Set.of(), List.of(), List.of());

    assertFalse(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.missingCapabilities());
  }

  @Test
  void manifestEntryMissingFromDescriptorIsAContradiction() {
    String capabilityId = "producer.orphaned-entry";
    var assessment =
        evaluate(
            Set.of(),
            Set.of(),
            List.of(new SchemaCapability(capabilityId, 1, OptionalInt.of(1))),
            List.of(new SchemaCapabilityCompatibility.Support(capabilityId, 1, OptionalInt.of(1))));

    assertFalse(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.mismatchedCapabilities());
  }

  @Test
  void declaredCategoryWithoutConsumerSupportIsUnknown() {
    String capabilityId = "producer.unsupported";
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Set.of(capabilityId),
            List.of(new SchemaCapability(capabilityId, 1, OptionalInt.of(1))),
            List.of());

    assertFalse(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.unknownCapabilities());
  }

  @Test
  void duplicateConsumerSupportIsUnknown() {
    String capabilityId = "producer.ambiguous-support";
    var declaration = new SchemaCapability(capabilityId, 1, OptionalInt.of(1));
    var support = new SchemaCapabilityCompatibility.Support(capabilityId, 1, OptionalInt.of(1));
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Set.of(capabilityId),
            List.of(declaration),
            List.of(support, support));

    assertFalse(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertEquals(Set.of(capabilityId), assessment.unknownCapabilities());
  }

  @Test
  void duplicateDescriptorCategoriesFailClosed() {
    String capabilityId = "producer.duplicate";
    var assessment =
        evaluate(
            Set.of(capabilityId),
            Arrays.asList(capabilityId, capabilityId),
            List.of(new SchemaCapability(capabilityId, 1, OptionalInt.of(1))),
            List.of(new SchemaCapabilityCompatibility.Support(capabilityId, 1, OptionalInt.of(1))));

    assertFalse(assessment.canRead());
    assertFalse(assessment.canWrite());
    assertTrue(assessment.malformedEvidence());
  }

  @Test
  void invalidCapabilityIdsAndVersionsAreRejectedAtConstruction() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new SchemaCapability("producer id", 1, OptionalInt.of(1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> new SchemaCapability("producer.valid", 0, OptionalInt.of(1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> new SchemaCapabilityCompatibility.Support("producer.valid", 1, OptionalInt.of(0)));
  }

  private static SchemaCapabilityCompatibility.Assessment evaluate(
      Set<String> required,
      Collection<String> descriptorCategories,
      List<SchemaCapability> capabilities,
      List<SchemaCapabilityCompatibility.Support> support) {
    return SchemaCapabilityCompatibility.evaluate(
        required,
        descriptorCategories,
        new SchemaCapabilityManifest(capabilities),
        support);
  }
}
