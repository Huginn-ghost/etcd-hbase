package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class GenerationRebuildProgressTest {
  private static final RestoreRoot.SourceCut SOURCE_CUT =
      new RestoreRoot.SourceCut(101, 1, 4, 3, 4, 3, 4, 0);

  static GenerationRebuildPlan plan() {
    return new GenerationRebuildPlan(new UUID(0, 99), GenerationRebuildPlanTest.name("group"),
        GenerationRebuildPlanTest.generation(2, 101, GenerationRebuildPlanTest.digest(1),
            List.of(GenerationRebuildPlanTest.name("ns:history"),
                GenerationRebuildPlanTest.name("ns:system"))),
        GenerationRebuildPlanTest.generation(3, 202, GenerationRebuildPlanTest.digest(2),
            List.of(GenerationRebuildPlanTest.name("ns:new-history"),
                GenerationRebuildPlanTest.name("ns:new-system"))),
        GenerationRebuildPlanTest.mappings());
  }

  @Test
  void recordsOnlyTheOrderedImportStagesAndRetriesIdentically() {
    var plan = plan();
    var initial = GenerationRebuildProgress.begin(plan, SOURCE_CUT);
    assertEquals(1, initial.stateVersion());
    assertTrue(initial.completedStage().isEmpty());
    assertEquals(GenerationRebuildProgress.Stage.TARGET_VALIDATED_EMPTY,
        initial.nextStage().orElseThrow());
    assertThrows(IllegalArgumentException.class, initial::importStarted);

    var validated = initial.targetValidatedEmpty();
    assertSame(validated, validated.targetValidatedEmpty());
    assertTrue(validated.isDirectSuccessorOf(initial));
    assertEquals(2, validated.stateVersion());

    var started = validated.importStarted();
    assertTrue(started.isDirectSuccessorOf(validated));
    assertEquals(GenerationRebuildProgress.Stage.DATA_IMPORTED,
        started.nextStage().orElseThrow());
    assertSame(started, started.importStarted());
    assertThrows(NullPointerException.class, () -> initial.targetVerified(null));
  }

  @Test
  void bindsProgressToThePlanAndClosedSourceCut() {
    var plan = plan();
    var progress = GenerationRebuildProgress.begin(plan, SOURCE_CUT)
        .targetValidatedEmpty();
    var differentCut = new RestoreRoot.SourceCut(101, 2, 5, 3, 4, 3, 4, 0);

    assertFalse(progress.isBoundTo(plan, differentCut));
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgress.begin(plan, new RestoreRoot.SourceCut(
            102, 1, 4, 3, 4, 3, 4, 0)));
    assertThrows(NullPointerException.class,
        () -> GenerationRebuildProgress.begin(plan, null));
  }

  @Test
  void codecRoundTripsProgressAndRejectsChangedIdentityOrBytes() {
    var plan = plan();
    var progress = GenerationRebuildProgress.begin(plan, SOURCE_CUT)
        .targetValidatedEmpty()
        .importStarted();
    byte[] encoded = GenerationRebuildProgressCodec.encode(progress);

    var decoded = GenerationRebuildProgressCodec.decode(encoded, plan, SOURCE_CUT);
    assertTrue(decoded.sameState(progress));
    assertArrayEquals(encoded, GenerationRebuildProgressCodec.encode(decoded));
    assertEquals(1, GenerationRebuildProgressCodec.FORMAT_VERSION);

    byte[] corrupted = encoded.clone();
    corrupted[corrupted.length - 1] ^= 1;
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgressCodec.decode(corrupted, plan, SOURCE_CUT));

    var differentPlan = new GenerationRebuildPlan(new UUID(0, 100), plan.tableGroupIdentity(),
        plan.source(), plan.target(), plan.tableMappings());
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgressCodec.decode(encoded, differentPlan, SOURCE_CUT));
    var differentCut = new RestoreRoot.SourceCut(101, 2, 5, 3, 4, 3, 4, 0);
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgressCodec.decode(encoded, plan, differentCut));
  }
}
