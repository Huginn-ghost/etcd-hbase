package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RestoreRootTest {
  private static final UUID OPERATION = new UUID(0, 1);
  private static final RestoreRoot.SourceCut SOURCE_CUT =
      new RestoreRoot.SourceCut(7, 2, 4, 10, 12, 10, 12, 0);

  @Test
  void encodingIsDeterministicAndBindsTargetProfileAndSourceCut() {
    var plan = plan();
    var proofs = proofs();
    RestoreRoot root = RestoreRoot.create(plan, SOURCE_CUT, proofs);
    RestoreRoot reordered = RestoreRoot.create(plan, SOURCE_CUT,
        List.of(proofs.get(1), proofs.get(0)));

    assertEquals(RestoreRoot.FORMAT_VERSION, root.formatVersion());
    assertEquals(RestoreRoot.TRANSFORMATION_VERSION, root.transformationVersion());
    assertEquals(plan.target().generationId(), root.targetGenerationId());
    assertEquals(plan.target().clusterId(), root.targetClusterId());
    assertEquals(plan.target().profileFingerprint(), root.targetProfileFingerprint());
    assertEquals(plan.target().descriptorDigest(), root.targetDescriptorDigest());
    assertEquals(root.digest(), reordered.digest());
    assertArrayEquals(root.encode(), reordered.encode());
    assertNotEquals(root.sourcePhysicalClosureDigest(), root.targetPhysicalContentDigest());
    assertEquals(root.logicalClosureDigest(), reordered.logicalClosureDigest());
    assertEquals(root.targetDerivedContentDigest(), reordered.targetDerivedContentDigest());

    RestoreRoot decoded = RestoreRoot.decode(root.encode(), plan);
    assertEquals(root.planDigest(), decoded.planDigest());
    assertEquals(root.tableProofs(), decoded.tableProofs());
    assertEquals(root.sourceCut(), decoded.sourceCut());
    assertEquals(root.digest(), decoded.digest());
    decoded.verify(plan, SOURCE_CUT);
  }

  @Test
  void permitsPhysicalChangesWhenNormalizedLogicalContentAndDerivedReadbackMatch() {
    var root = RestoreRoot.create(plan(), SOURCE_CUT, proofs());
    var system = root.tableProofs().get(1);

    assertNotEquals(system.sourcePhysical().rowCount(), system.targetPhysical().rowCount());
    assertNotEquals(system.sourcePhysical().cellCount(), system.targetPhysical().cellCount());
    assertNotEquals(system.sourcePhysical().encodedBytes(), system.targetPhysical().encodedBytes());
    assertNotEquals(system.sourcePhysical().contentDigest(), system.targetPhysical().contentDigest());
    assertEquals(system.logical().sourceRecordCount(), system.logical().targetRecordCount());
    assertEquals(system.logical().sourceDigest(), system.logical().targetDigest());
    assertEquals(RestoreRoot.DerivedDomain.LEASE_ENUMERATION,
        system.derived().getFirst().domain());
  }

  @Test
  void rejectsTamperingWrongPlanWrongTargetProfileAndAnotherSourceCut() {
    var plan = plan();
    byte[] encoded = RestoreRoot.create(plan, SOURCE_CUT, proofs()).encode();
    encoded[encoded.length - 1] ^= 1;
    assertThrows(IllegalArgumentException.class, () -> RestoreRoot.decode(encoded, plan));

    RestoreRoot root = RestoreRoot.create(plan, SOURCE_CUT, proofs());
    var otherOperation = new GenerationRebuildPlan(new UUID(0, 2), plan.tableGroupIdentity(),
        plan.source(), plan.target(), plan.tableMappings());
    assertThrows(IllegalArgumentException.class, () -> root.verify(otherOperation));
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.decode(root.encode(), otherOperation));

    var wrongTarget = new GenerationRebuildPlan.Generation(4, 9, digest(9), digest(10),
        plan.target().physicalTables());
    var wrongProfilePlan = new GenerationRebuildPlan(OPERATION, plan.tableGroupIdentity(),
        plan.source(), wrongTarget, plan.tableMappings());
    assertThrows(IllegalArgumentException.class, () -> root.verify(wrongProfilePlan));
    assertThrows(IllegalArgumentException.class,
        () -> root.verify(plan, new RestoreRoot.SourceCut(8, 2, 4, 10, 12, 10, 12, 0)));
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.create(plan, new RestoreRoot.SourceCut(8, 2, 4, 10, 12, 10, 12, 0), proofs()));

    var wrongTargetCluster = new GenerationRebuildPlan(OPERATION, plan.tableGroupIdentity(),
        plan.source(), GenerationRebuildPlanTest.generation(plan.target().generationId(), 9,
            plan.target().profileFingerprint(), plan.target().physicalTables()), plan.tableMappings());
    assertThrows(IllegalArgumentException.class, () -> root.verify(wrongTargetCluster));
  }

  @Test
  void rejectsMissingDuplicateAndUnplannedTablePairs() {
    var plan = plan();
    List<RestoreRoot.TableProof> proofs = proofs();
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.create(plan, SOURCE_CUT, List.of(proofs.getFirst())));
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.create(plan, SOURCE_CUT,
            List.of(proofs.getFirst(), proofs.getFirst())));

    var wrongPair = tableProof("history", "source-history", "unplanned-target-history",
        2, 2, 200, 1, 3, digest(3), 3, digest(3), List.of());
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.create(plan, SOURCE_CUT, List.of(proofs.getFirst(), wrongPair)));

    var missingDerived = new ArrayList<>(proofs);
    missingDerived.set(0, tableProof("system", "source-system", "target-system",
        4, 8, 600, 4, 11, digest(3), 4, digest(3), List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.create(plan, SOURCE_CUT, missingDerived));
  }

  @Test
  void rejectsLogicalDamageAndMismatchedRebuiltDerivedState() {
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.LogicalProof(
        RestoreRoot.LOGICAL_NORMALIZATION_VERSION, 3, 3, digest(3), digest(8)));

    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.DerivedProof(
        RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD, 2, 2, 2, 2, 90, 90,
        digest(5), digest(6)));
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.DerivedProof(
        RestoreRoot.DerivedDomain.EVENT_REVISION_INDEX, 2, 1, 2, 1, 90, 45,
        digest(5), digest(5)));
  }

  @Test
  void rejectsInvalidPhysicalProofsAndOpenSourceCuts() {
    assertThrows(IllegalArgumentException.class, () -> physical(-1, 0, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> physical(2, 1, 20, 1));
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.SourceCut(7, 2, 4,
        10, 12, 9, 12, 0));
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.SourceCut(7, 2, 4,
        10, 12, 10, 12, 13));
  }

  private static GenerationRebuildPlan plan() {
    return new GenerationRebuildPlan(OPERATION, name("group"),
        GenerationRebuildPlanTest.generation(2, 7, digest(1),
            List.of(name("source-history"), name("source-system"))),
        GenerationRebuildPlanTest.generation(3, 8, digest(2),
            List.of(name("target-history"), name("target-system"))),
        List.of(
            new GenerationRebuildPlan.TableMapping("history", name("source-history"),
                name("target-history"), List.of(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD)),
            new GenerationRebuildPlan.TableMapping("system", name("source-system"),
                name("target-system"), List.of(RestoreRoot.DerivedDomain.LEASE_ENUMERATION))));
  }

  private static List<RestoreRoot.TableProof> proofs() {
    var system = tableProof("system", "source-system", "target-system",
        4, 8, 600, 6, 11, digest(2), 4, digest(3),
        List.of(new RestoreRoot.DerivedProof(RestoreRoot.DerivedDomain.LEASE_ENUMERATION,
            2, 2, 2, 2, 90, 90, digest(5), digest(5))));
    var history = tableProof("history", "source-history", "target-history",
        2, 4, 200, 3, 6, digest(4), 3, digest(7),
        List.of(new RestoreRoot.DerivedProof(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD,
            2, 2, 2, 2, 80, 80, digest(8), digest(8))));
    return List.of(system, history);
  }

  private static RestoreRoot.TableProof tableProof(String tableId, String source, String target,
      long sourceRows, long sourceCells, long sourceBytes, long targetRows, long targetCells,
      ByteKey targetDigest, long logicalRecords, ByteKey logicalDigest,
      List<RestoreRoot.DerivedProof> derived) {
    return new RestoreRoot.TableProof(tableId, name(source), name(target),
        physical(sourceRows, sourceCells, sourceBytes, 1),
        physical(targetRows, targetCells, sourceBytes + 120, targetDigest.bytes()[0]),
        new RestoreRoot.LogicalProof(RestoreRoot.LOGICAL_NORMALIZATION_VERSION,
            logicalRecords, logicalRecords, logicalDigest, logicalDigest), derived);
  }

  private static RestoreRoot.PhysicalProof physical(long rows, long cells, long bytes, int marker) {
    return new RestoreRoot.PhysicalProof(rows, cells, bytes, digest(marker));
  }

  private static ByteKey name(String value) {
    return GenerationRebuildPlanTest.name(value);
  }

  private static ByteKey digest(int value) {
    return GenerationRebuildPlanTest.digest(value);
  }
}
