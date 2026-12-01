package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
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
        GenerationRebuildPlanTest.mappings(), GenerationRebuildPlanTest.systemMapping());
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
  void pageCheckpointsAdvanceInSourceOrderAndRequireExplicitStreamCompletion() {
    var started = GenerationRebuildProgress.begin(plan(), SOURCE_CUT)
        .targetValidatedEmpty()
        .importStarted();
    ByteKey firstRow = ByteKey.copyOf(new byte[] {1});
    ByteKey secondRow = ByteKey.copyOf(new byte[] {2});
    ByteKey firstDigest = digest("first page");
    ByteKey secondDigest = digest("second page");

    var firstPage = started.pageImported("storage:history", Optional.of(firstRow),
        2, 3, 128, firstDigest, false);
    assertTrue(firstPage.isDirectSuccessorOf(started));
    assertEquals(4, firstPage.stateVersion());
    assertThrows(IllegalArgumentException.class, () -> firstPage.pageImported(
        "storage:history", Optional.of(firstRow), 1, 1, 32, secondDigest, false));

    var lastDataPage = firstPage.pageImported("storage:history", Optional.of(secondRow),
        1, 2, 64, secondDigest, false);
    assertTrue(lastDataPage.isDirectSuccessorOf(firstPage));
    var completedTable = lastDataPage.pageImported("storage:history", Optional.of(secondRow),
        0, 0, 0, digest("end of source stream"), true);
    assertTrue(completedTable.isDirectSuccessorOf(lastDataPage));
    assertTrue(completedTable.pageCheckpoint("storage:history").orElseThrow().complete());
    assertThrows(IllegalStateException.class, () -> completedTable.pageImported(
        "storage:history", Optional.of(ByteKey.copyOf(new byte[] {3})),
        1, 1, 32, digest("after completion"), false));

    var completedEmptyStream = completedTable.pageImported("system:system", Optional.empty(),
        0, 0, 0, digest("empty stream"), true);
    assertTrue(completedEmptyStream.isDirectSuccessorOf(completedTable));
    assertEquals(2, completedEmptyStream.pageCheckpoints().size());
    assertEquals(0, completedEmptyStream.pageCheckpoint("system:system")
        .orElseThrow().sourceRows());
  }

  @Test
  void rejectsPageCheckpointsForStreamsOutsideThePlan() {
    var plan = plan();
    var started = GenerationRebuildProgress.begin(plan, SOURCE_CUT)
        .targetValidatedEmpty()
        .importStarted();
    ByteKey row = ByteKey.copyOf(new byte[] {1});

    assertThrows(IllegalArgumentException.class, () -> started.pageImported(
        "storage:unplanned", Optional.of(row), 1, 1, 32, digest("unplanned"), true));

    var receipts = started.receipts().stream()
        .map(receipt -> new GenerationRebuildProgress.EncodedReceipt(
            receipt.stage(), receipt.resultDigest()))
        .toList();
    var unplanned = new GenerationRebuildProgress.PageCheckpoint("storage:unplanned",
        Optional.of(row), 1, 1, 1, 32, digest("unplanned checkpoint"), true);
    assertThrows(IllegalArgumentException.class, () -> GenerationRebuildProgress.replay(
        plan, SOURCE_CUT, receipts, List.of(unplanned)));
  }

  @Test
  void replayRejectsCompletedImportWithoutEveryCompletePlannedStream() {
    var plan = plan();
    var started = GenerationRebuildProgress.begin(plan, SOURCE_CUT)
        .targetValidatedEmpty()
        .importStarted();
    var receipts = List.of(
        new GenerationRebuildProgress.EncodedReceipt(
            GenerationRebuildProgress.Stage.TARGET_VALIDATED_EMPTY,
            started.receipts().get(0).resultDigest()),
        new GenerationRebuildProgress.EncodedReceipt(
            GenerationRebuildProgress.Stage.IMPORT_STARTED,
            started.receipts().get(1).resultDigest()),
        new GenerationRebuildProgress.EncodedReceipt(
            GenerationRebuildProgress.Stage.DATA_IMPORTED, digest("import receipt")));

    var partialStreams = started.pageImported("storage:history",
        Optional.of(ByteKey.copyOf(new byte[] {1})), 1, 1, 32,
        digest("unfinished storage page"), false)
        .pageImported("system:system", Optional.empty(), 0, 0, 0,
            digest("completed empty system stream"), true)
        .pageCheckpoints();
    var completeStreams = started.pageImported("storage:history",
        Optional.of(ByteKey.copyOf(new byte[] {1})), 1, 1, 32,
        digest("complete storage page"), true)
        .pageImported("system:system", Optional.empty(), 0, 0, 0,
            digest("complete empty system stream"), true)
        .pageCheckpoints();

    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgress.replay(plan, SOURCE_CUT, receipts, List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgress.replay(plan, SOURCE_CUT, receipts, partialStreams));

    var completed = GenerationRebuildProgress.replay(plan, SOURCE_CUT, receipts, completeStreams);
    assertEquals(GenerationRebuildProgress.Stage.DATA_IMPORTED,
        completed.completedStage().orElseThrow());
    byte[] encoded = GenerationRebuildProgressCodec.encode(completed);
    assertTrue(GenerationRebuildProgressCodec.decode(encoded, plan, SOURCE_CUT)
        .sameState(completed));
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
        .importStarted()
        .pageImported("storage:history", Optional.of(ByteKey.copyOf(new byte[] {1, 2})),
            2, 3, 128, digest("history page one"), false)
        .pageImported("storage:history", Optional.of(ByteKey.copyOf(new byte[] {1, 3})),
            1, 2, 64, digest("history page two"), true)
        .pageImported("system:system", Optional.empty(), 0, 0, 0,
            digest("empty system stream"), true);
    byte[] encoded = GenerationRebuildProgressCodec.encode(progress);

    var decoded = GenerationRebuildProgressCodec.decode(encoded, plan, SOURCE_CUT);
    assertTrue(decoded.sameState(progress));
    assertArrayEquals(encoded, GenerationRebuildProgressCodec.encode(decoded));
    assertEquals(2, GenerationRebuildProgressCodec.FORMAT_VERSION);

    byte[] corrupted = encoded.clone();
    corrupted[corrupted.length - 1] ^= 1;
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgressCodec.decode(corrupted, plan, SOURCE_CUT));

    var differentPlan = new GenerationRebuildPlan(new UUID(0, 100), plan.tableGroupIdentity(),
        plan.source(), plan.target(), plan.tableMappings(), plan.systemTableMapping());
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgressCodec.decode(encoded, differentPlan, SOURCE_CUT));
    var differentCut = new RestoreRoot.SourceCut(101, 2, 5, 3, 4, 3, 4, 0);
    assertThrows(IllegalArgumentException.class,
        () -> GenerationRebuildProgressCodec.decode(encoded, plan, differentCut));
  }

  private static ByteKey digest(String value) {
    return GenerationRebuildProgress.sha256(value.getBytes(StandardCharsets.UTF_8));
  }
}
