package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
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
  void canonicalizesTableOrderAndCopiesCallerLists() {
    var sourceTables = new ArrayList<>(List.of(name("ns:history"), name("ns:system")));
    var source = generation(SOURCE_ID, SOURCE_PROFILE, sourceTables);
    var plan = new GenerationRebuildPlan(OPERATION, GROUP, source,
        generation(TARGET_ID, TARGET_PROFILE, List.of(name("ns:new-system"), name("ns:new-history"))),
        mappings());
    var samePlan = new GenerationRebuildPlan(OPERATION, GROUP,
        generation(SOURCE_ID, SOURCE_PROFILE, List.of(name("ns:system"), name("ns:history"))),
        generation(TARGET_ID, TARGET_PROFILE, List.of(name("ns:new-history"), name("ns:new-system"))),
        mappings());

    sourceTables.clear();
    assertEquals(samePlan, plan);
    assertEquals(samePlan.digest(), plan.digest());
    assertEquals(32, plan.digest().length());
    assertThrows(UnsupportedOperationException.class, () -> source.physicalTables().clear());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(new UUID(0, 4), GROUP,
        plan.source(), plan.target(), plan.tableMappings()).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP,
        plan.source(), plan.target(), List.of(
            new GenerationRebuildPlan.TableMapping("history-v2", name("ns:history"),
                name("ns:new-history"), List.of(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD)),
            new GenerationRebuildPlan.TableMapping("system", name("ns:system"),
                name("ns:new-system"), List.of(RestoreRoot.DerivedDomain.LEASE_ENUMERATION)))).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP,
        generation(SOURCE_ID, 8, SOURCE_PROFILE, plan.source().physicalTables()), plan.target(),
        plan.tableMappings()).digest());
    assertNotEquals(plan.digest(), new GenerationRebuildPlan(OPERATION, GROUP, plan.source(),
        generation(TARGET_ID, 9, TARGET_PROFILE, plan.target().physicalTables()),
        plan.tableMappings()).digest());
  }

  @Test
  void rejectsReusedNamesAndGenerationOrProfile() {
    var source = generation(SOURCE_ID, SOURCE_PROFILE, List.of(name("ns:system"), name("ns:data")));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, generation(TARGET_ID, TARGET_PROFILE, List.of(name("ns:new"), name("ns:data"))),
        mappings()));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, generation(SOURCE_ID, TARGET_PROFILE, List.of(name("ns:new"))), mappings()));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, generation(TARGET_ID, SOURCE_PROFILE, List.of(name("ns:new"))), mappings()));
  }

  @Test
  void requiresUniqueMappingsCoveringBothPhysicalTableSets() {
    var source = generation(SOURCE_ID, SOURCE_PROFILE,
        List.of(name("ns:history"), name("ns:system")));
    var target = generation(TARGET_ID, TARGET_PROFILE,
        List.of(name("ns:new-history"), name("ns:new-system")));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, target, List.of(mappings().getFirst())));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan(OPERATION, GROUP,
        source, target, List.of(
            mappings().getFirst(),
            new GenerationRebuildPlan.TableMapping("history", name("ns:system"),
                name("ns:new-system"), List.of()))));
    assertThrows(IllegalArgumentException.class, () -> new GenerationRebuildPlan.TableMapping(
        "system", name("ns:system"), name("ns:system"), List.of()));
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
    return List.of(
        new GenerationRebuildPlan.TableMapping("history", name("ns:history"),
            name("ns:new-history"), List.of(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD)),
        new GenerationRebuildPlan.TableMapping("system", name("ns:system"),
            name("ns:new-system"), List.of(RestoreRoot.DerivedDomain.LEASE_ENUMERATION)));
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
