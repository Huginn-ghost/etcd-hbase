package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class GenerationRebuildPlanTest {
  private static final UUID OPERATION = new UUID(0, 1);
  private static final long SOURCE_ID = 2;
  private static final long TARGET_ID = 3;
  private static final ByteKey GROUP = name("group");
  private static final ByteKey SOURCE_PROFILE = digest(1);
  private static final ByteKey TARGET_PROFILE = digest(2);
  private static final ByteKey DESCRIPTOR = digest(3);

  @Test
  void restorePolicyExcludesSourceInvocationResultsAndPinIncarnations() {
    var mapping = new GenerationRebuildPlan.SystemTableMapping("system", name("ns:system"),
        name("ns:new-system"), digest(4), digest(6), 2, 2,
        GenerationRebuildPlan.SystemTableMapping.RESTORE_RETAINED_RECORD_TYPES);
    assertFalse(mapping.retainedRecordTypes().contains(SystemRecordType.INVOCATION));
    assertFalse(mapping.retainedRecordTypes().contains(SystemRecordType.RESULT));
    assertFalse(mapping.retainedRecordTypes().contains(SystemRecordType.SNAPSHOT_PIN));
    assertTrue(mapping.retainedRecordTypes().contains(SystemRecordType.LEASE_BINDING));
    assertTrue(mapping.retainedRecordTypes().contains(SystemRecordType.EVENT_REVISION_INDEX));
    var unrecognized = new ArrayList<>(mapping.retainedRecordTypes());
    unrecognized.remove(SystemRecordType.LEASE_BINDING);
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan.SystemTableMapping(
        "system", name("ns:system"), name("ns:new-system"), digest(4), digest(6), 2, 2, unrecognized));
  }

  @Test
  void canonicalizesTableOrderAndCopiesCallerLists() {
    var sourceTables = new ArrayList<>(List.of(name("ns:history"), name("ns:system")));
    var source = generation(SOURCE_ID, SOURCE_PROFILE, sourceTables);
    var plan = new GenerationRebuildPlan(OPERATION, GROUP, source,
        generation(TARGET_ID, TARGET_PROFILE, List.of(name("ns:new-system"), name("ns:new-history"))),
        mappings(), systemMapping());
    var samePlan = new GenerationRebuildPlan(OPERATION, GROUP,
        generation(SOURCE_ID, SOURCE_PROFILE, List.of(name("ns:system"), name("ns:history"))),
        generation(TARGET_ID, TARGET_PROFILE, List.of(name("ns:new-history"), name("ns:new-system"))),
        mappings(), systemMapping());

    sourceTables.clear();
    assertEquals(samePlan, plan);
    assertEquals(samePlan.digest(), plan.digest());
    assertEquals(32, plan.digest().length());
    assertThrows(UnsupportedOperationException.class, () -> source.physicalTables().clear());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(new UUID(0, 4), GROUP,
        plan.source(), plan.target(), plan.tableMappings(), plan.systemTableMapping()).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP,
        plan.source(), plan.target(), List.of(
            new GenerationRebuildPlan.TableMapping("history-v2", name("ns:history"),
                name("ns:new-history"), List.of(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD))),
        systemMapping()).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP,
        generation(SOURCE_ID, 8, SOURCE_PROFILE, plan.source().physicalTables()), plan.target(),
        plan.tableMappings(), plan.systemTableMapping()).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP, plan.source(),
        generation(TARGET_ID, 9, TARGET_PROFILE, plan.target().physicalTables()),
        plan.tableMappings(), plan.systemTableMapping()).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP, plan.source(),
        plan.target(), plan.tableMappings(), new GenerationRebuildPlan.SystemTableMapping(
            "system", name("ns:system"), name("ns:new-system"), digest(4), digest(6),
            2, 2, GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES)).digest());
  }

  @Test
  void rejectsReusedNamesAndGenerationOrProfile() {
    var source = generation(SOURCE_ID, SOURCE_PROFILE, List.of(name("ns:system"), name("ns:data")));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, generation(TARGET_ID, TARGET_PROFILE, List.of(name("ns:new"), name("ns:data"))),
        mappings(), systemMapping()));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, generation(SOURCE_ID, TARGET_PROFILE, List.of(name("ns:new"))), mappings(),
        systemMapping()));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, generation(TARGET_ID, SOURCE_PROFILE, List.of(name("ns:new"))), mappings(),
        systemMapping()));
  }

  @Test
  void requiresUniqueMappingsCoveringBothPhysicalTableSets() {
    var source = generation(SOURCE_ID, SOURCE_PROFILE,
        List.of(name("ns:history"), name("ns:system")));
    var target = generation(TARGET_ID, TARGET_PROFILE,
        List.of(name("ns:new-history"), name("ns:new-system")));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, target, List.of(), systemMapping()));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, target, List.of(
            mappings().getFirst(),
            new GenerationRebuildPlan.TableMapping("history-v2", name("ns:system"),
                name("ns:new-system"), List.of())), systemMapping()));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan.TableMapping(
        "system", name("ns:system"), name("ns:system"), List.of()));
  }

  @Test
  void keepsSystemRecordsInTheirOwnBindingAndRetentionContract() {
    var source = generation(SOURCE_ID, SOURCE_PROFILE,
        List.of(name("ns:history"), name("ns:system")));
    var target = generation(TARGET_ID, TARGET_PROFILE,
        List.of(name("ns:new-history"), name("ns:new-system")));
    var plan = new GenerationRebuildPlan(OPERATION, GROUP, source, target, mappings(), systemMapping());

    assertEquals(List.of(mappings().getFirst()), plan.tableMappings());
    assertEquals(systemMapping(), plan.systemTableMapping());
    assertEquals(GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES,
        plan.systemTableMapping().retainedRecordTypes());
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan.SystemTableMapping(
        "system", name("ns:system"), name("ns:new-system"), digest(4), digest(5), 2, 2,
        List.of(SystemRecordType.CONTROL)));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan.SystemTableMapping(
        "system", name("ns:system"), name("ns:new-system"), digest(4), digest(5), 0, 2,
        GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, target, List.of(mappings().getFirst(),
            new GenerationRebuildPlan.TableMapping("system", name("ns:system"),
                name("ns:new-system"), List.of())), systemMapping()));
  }

  @Test
  void j57RestorePolicyExcludesInvocationResultAndPinsWithoutChangingOrdinaryRebuildPolicy() {
    var restoreTypes = GenerationRebuildPlan.SystemTableMapping.RESTORE_RETAINED_RECORD_TYPES;
    assertEquals(GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES.size() - 3,
        restoreTypes.size());
    assertFalse(restoreTypes.contains(SystemRecordType.INVOCATION));
    assertFalse(restoreTypes.contains(SystemRecordType.RESULT));
    assertFalse(restoreTypes.contains(SystemRecordType.SNAPSHOT_PIN));
    assertTrue(GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES
        .contains(SystemRecordType.INVOCATION));
    assertTrue(GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES
        .contains(SystemRecordType.RESULT));
    assertTrue(GenerationRebuildPlan.SystemTableMapping.isSupportedRetainedRecordPolicy(restoreTypes));
    assertTrue(GenerationRebuildPlan.SystemTableMapping.isSupportedRetainedRecordPolicy(
        GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES));
    assertFalse(GenerationRebuildPlan.SystemTableMapping.isSupportedRetainedRecordPolicy(
        List.of(SystemRecordType.INVOCATION)));
  }

  @Test
  void rejectsInvalidAndDuplicateTableIdentities() {
    assertThrows(IllegalArgumentException.class,
        () -> generation(0, SOURCE_PROFILE, List.of(name("ns:data"))));
    assertThrows(IllegalArgumentException.class,
        () -> generation(-1, SOURCE_PROFILE, List.of(name("ns:data"))));
    assertThrows(IllegalArgumentException.class,
        () -> generation(SOURCE_ID, SOURCE_PROFILE, List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> generation(SOURCE_ID, SOURCE_PROFILE, List.of(name("ns:data"), name("ns:data"))));
    assertThrows(IllegalArgumentException.class,
        () -> generation(SOURCE_ID, SOURCE_PROFILE, List.of(ByteKey.empty())));
    assertThrows(IllegalArgumentException.class,
        () -> generation(SOURCE_ID, SOURCE_PROFILE, List.of(ByteKey.copyOf(new byte[257]))));
    assertThrows(IllegalArgumentException.class,
        () -> generation(SOURCE_ID, ByteKey.empty(), List.of(name("ns:data"))));
    assertThrows(IllegalArgumentException.class,
        () -> generation(SOURCE_ID, SOURCE_PROFILE, java.util.Collections.nCopies(65, name("ns:data"))));
  }

  static GenerationRebuildPlan.Generation generation(long id, ByteKey profile, List<ByteKey> tables) {
    return generation(id, 7, profile, tables);
  }

  static GenerationRebuildPlan.Generation generation(long id, long clusterId, ByteKey profile,
      List<ByteKey> tables) {
    return new GenerationRebuildPlan.Generation(id, clusterId, profile, DESCRIPTOR, tables);
  }

  static List<GenerationRebuildPlan.TableMapping> mappings() {
    return List.of(new GenerationRebuildPlan.TableMapping("history", name("ns:history"),
        name("ns:new-history"), List.of(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD)));
  }

  static GenerationRebuildPlan.SystemTableMapping systemMapping() {
    return new GenerationRebuildPlan.SystemTableMapping("system", name("ns:system"),
        name("ns:new-system"), digest(4), digest(5), 2, 2,
        GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES);
  }

  static ByteKey name(String value) {
    return ByteKey.copyOf(value.getBytes(StandardCharsets.UTF_8));
  }

  static ByteKey digest(int value) {
    byte[] bytes = new byte[32];
    java.util.Arrays.fill(bytes, (byte) value);
    return ByteKey.copyOf(bytes);
  }
}
