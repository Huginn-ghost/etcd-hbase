package io.etcdhbase.core.maintenance;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RestoreRootTest {
  private static final UUID OPERATION = new UUID(0, 1);
  private static final RestoreRoot.SourceCut SOURCE_CUT =
      new RestoreRoot.SourceCut(7, 2, 4, 10, 12, 10, 12, 0);

  @Test
  void encodingBindsStorageAndSystemClosureBindingsCutAndPageReceipts() {
    var plan = plan();
    var proofs = proofs(plan);
    var systemProof = systemProof(plan);
    var checkpoints = pageCheckpoints(plan, SOURCE_CUT, proofs, systemProof);
    RestoreRoot root = create(plan, SOURCE_CUT, proofs, systemProof, checkpoints);
    var reversedTypes = new ArrayList<>(systemProof.recordTypeProofs());
    java.util.Collections.reverse(reversedTypes);
    var reorderedSystemProof = new RestoreRoot.SystemTableProof(systemProof.tableId(),
        systemProof.sourcePhysicalTable(), systemProof.targetPhysicalTable(),
        systemProof.sourceBindingFingerprint(), systemProof.targetBindingFingerprint(),
        systemProof.sourceKeyCodecFormat(), systemProof.targetKeyCodecFormat(),
        systemProof.sourcePhysical(), systemProof.targetPhysical(), reversedTypes);
    var reorderedPages = new ArrayList<>(checkpoints);
    java.util.Collections.reverse(reorderedPages);
    RestoreRoot reordered = create(plan, SOURCE_CUT, List.of(proofs.getFirst()),
        reorderedSystemProof, reorderedPages);

    assertEquals(6, root.formatVersion());
    assertEquals(4, root.transformationVersion());
    assertEquals(plan.target().generationId(), root.targetGenerationId());
    assertEquals(plan.target().clusterId(), root.targetClusterId());
    assertEquals(plan.target().profileFingerprint(), root.targetProfileFingerprint());
    assertEquals(plan.target().descriptorDigest(), root.targetDescriptorDigest());
    assertEquals(root.digest(), reordered.digest());
    assertArrayEquals(root.encode(), reordered.encode());
    assertEquals(24, root.systemTableProof().recordTypeProofs().get(23).type().id());
    assertEquals(33, root.systemTableProof().recordTypeProofs().get(24).type().id());
    assertEquals(34, root.systemTableProof().recordTypeProofs().get(25).type().id());
    assertNotEquals(root.sourcePhysicalClosureDigest(), root.targetPhysicalContentDigest());
    assertEquals(root.logicalClosureDigest(), reordered.logicalClosureDigest());
    assertEquals(root.targetDerivedContentDigest(), reordered.targetDerivedContentDigest());

    RestoreRoot decoded = RestoreRoot.decode(root.encode(), plan);
    assertEquals(root.planDigest(), decoded.planDigest());
    assertEquals(root.tableProofs(), decoded.tableProofs());
    assertEquals(root.systemTableProof(), decoded.systemTableProof());
    assertEquals(root.pageCheckpoints(), decoded.pageCheckpoints());
    assertEquals(root.sourceCut(), decoded.sourceCut());
    assertEquals(root.digest(), decoded.digest());
    decoded.verify(plan, SOURCE_CUT);
  }

  @Test
  void decodesFixedV4SampleWithTheOriginalSystemRecordMeanings() throws IOException {
    byte[] encoded;
    try (var fixture = RestoreRootTest.class.getResourceAsStream(
        "/restore-root-v4-base14b8.base64")) {
      assertNotNull(fixture);
      encoded = Base64.getMimeDecoder().decode(fixture.readAllBytes());
    }

    var plan = plan();
    RestoreRoot decoded = RestoreRoot.decode(encoded, plan);

    assertEquals(4, decoded.formatVersion());
    assertEquals("71a624191bcd38b65ab87f4385b18c54fee98056f533da12dc9f286c4d79fc06",
        java.util.HexFormat.of().formatHex(plan.digest().bytes()));
    assertEquals(25, decoded.systemTableProof().recordTypeProofs().size());
    assertEquals(SystemRecordType.MAINTENANCE_ALARM,
        decoded.systemTableProof().recordTypeProofs().get(23).type());
    assertEquals(SystemRecordType.DEPLOYMENT_BINDING,
        decoded.systemTableProof().recordTypeProofs().get(24).type());
    assertEquals("49efd190951c867ba4c5f5a29e398ece1149b7e3bdc88f52c1584ec99a927a44",
        java.util.HexFormat.of().formatHex(decoded.logicalClosureDigest().bytes()));
    assertArrayEquals(encoded, decoded.encode());
  }

  @Test
  void decodesFixedV5SampleWithoutChangingItsDigestOrEncoding() throws IOException {
    byte[] encoded;
    try (var fixture = RestoreRootTest.class.getResourceAsStream(
        "/restore-root-v5-f176.base64")) {
      assertNotNull(fixture);
      encoded = Base64.getMimeDecoder().decode(fixture.readAllBytes());
    }
    var plan = plan();
    RestoreRoot decoded = RestoreRoot.decode(encoded, plan);
    assertEquals(5, decoded.formatVersion());
    assertEquals(27, decoded.systemTableProof().recordTypeProofs().size());
    assertFalse(decoded.systemTableProof().recordTypeProofs().stream()
        .anyMatch(proof -> proof.type() == SystemRecordType.BOOTSTRAP_ACTIVE));
    assertEquals("a0e8f57168e38786ae1310725c4cf129def1928e76e023719fe405aed938b26d",
        java.util.HexFormat.of().formatHex(decoded.logicalClosureDigest().bytes()));
    assertArrayEquals(encoded, decoded.encode());
    decoded.verify(plan, SOURCE_CUT);
  }

  @Test
  void currentRootRequiresAndExcludesGenerationBoundActiveMarker() {
    var plan = plan();
    var storage = proofs(plan);
    var system = systemProof(plan);
    var checkpoints = pageCheckpoints(plan, SOURCE_CUT, storage, system);
    var active = system.recordTypeProofs().get(SystemRecordType.BOOTSTRAP_ACTIVE.ordinal());
    assertEquals(1, active.sourceRowCount());
    assertEquals(0, active.targetRowCount());

    var withoutActive = new ArrayList<>(system.recordTypeProofs());
    withoutActive.removeIf(proof -> proof.type() == SystemRecordType.BOOTSTRAP_ACTIVE);
    var oldCoverage = new RestoreRoot.SystemTableProof(system.tableId(), system.sourcePhysicalTable(),
        system.targetPhysicalTable(), system.sourceBindingFingerprint(), system.targetBindingFingerprint(),
        system.sourceKeyCodecFormat(), system.targetKeyCodecFormat(),
        physical(system.sourcePhysical().rowCount() - 1, system.sourcePhysical().cellCount() - 1,
            system.sourcePhysical().encodedBytes(), 31), system.targetPhysical(), withoutActive);
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, storage, oldCoverage, checkpoints));

    var copiedActive = new ArrayList<>(system.recordTypeProofs());
    copiedActive.set(SystemRecordType.BOOTSTRAP_ACTIVE.ordinal(), new RestoreRoot.SystemRecordTypeProof(
        active.type(), active.sourceRowCount(), 1, active.sourceRetiredRowCount(), 0,
        active.sourceDigest(), active.sourceDigest()));
    var targetPhysical = system.targetPhysical();
    var invalid = new RestoreRoot.SystemTableProof(system.tableId(), system.sourcePhysicalTable(),
        system.targetPhysicalTable(), system.sourceBindingFingerprint(), system.targetBindingFingerprint(),
        system.sourceKeyCodecFormat(), system.targetKeyCodecFormat(), system.sourcePhysical(),
        physical(targetPhysical.rowCount() + 1, targetPhysical.cellCount() + 1,
            targetPhysical.encodedBytes(), 32), copiedActive);
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, storage, invalid, checkpoints));
  }

  @Test
  void progressReceiptsRemainBoundToTheExactRestoreRoot() {
    var plan = plan();
    RestoreRoot importedRoot = root(plan, SOURCE_CUT);
    RestoreRoot.TableProof originalProof = importedRoot.tableProofs().getFirst();
    RestoreRoot.PhysicalProof originalTarget = originalProof.targetPhysical();
    var changedTarget = new RestoreRoot.PhysicalProof(originalTarget.rowCount(),
        originalTarget.cellCount(), originalTarget.encodedBytes(), digest(999));
    var changedProof = new RestoreRoot.TableProof(originalProof.tableId(),
        originalProof.sourcePhysicalTable(), originalProof.targetPhysicalTable(),
        originalProof.sourcePhysical(), changedTarget, originalProof.logical(),
        originalProof.derived());
    RestoreRoot alternateRoot = RestoreRoot.create(plan, SOURCE_CUT,
        List.of(changedProof), importedRoot.systemTableProof(), importedRoot.pageCheckpoints());

    var importStarted = GenerationRebuildProgress.begin(plan, SOURCE_CUT)
        .targetValidatedEmpty()
        .importStarted();
    var importReceipts = importStarted.receipts().stream()
        .map(receipt -> new GenerationRebuildProgress.EncodedReceipt(
            receipt.stage(), receipt.resultDigest()))
        .toList();
    GenerationRebuildProgress readyForReceipt = GenerationRebuildProgress.replay(
        plan, SOURCE_CUT, importReceipts, importedRoot.pageCheckpoints());
    GenerationRebuildProgress dataImported = readyForReceipt.dataImported(importedRoot);

    assertNotEquals(importedRoot.targetPhysicalContentDigest(),
        alternateRoot.targetPhysicalContentDigest());
    assertThrows(IllegalArgumentException.class,
        () -> dataImported.targetVerified(alternateRoot));
    GenerationRebuildProgress targetVerified = dataImported.targetVerified(importedRoot);
    assertThrows(IllegalArgumentException.class,
        () -> targetVerified.targetVerified(alternateRoot));

    var branchedReceipts = new ArrayList<>(dataImported.receipts().stream()
        .map(receipt -> new GenerationRebuildProgress.EncodedReceipt(
            receipt.stage(), receipt.resultDigest()))
        .toList());
    branchedReceipts.set(GenerationRebuildProgress.Stage.DATA_IMPORTED.ordinal(),
        new GenerationRebuildProgress.EncodedReceipt(
            GenerationRebuildProgress.Stage.DATA_IMPORTED,
            alternateRoot.targetPhysicalContentDigest()));
    branchedReceipts.add(new GenerationRebuildProgress.EncodedReceipt(
        GenerationRebuildProgress.Stage.TARGET_VERIFIED, alternateRoot.digest()));
    GenerationRebuildProgress branched = GenerationRebuildProgress.replay(
        plan, SOURCE_CUT, branchedReceipts, dataImported.pageCheckpoints());
    assertFalse(branched.isDirectSuccessorOf(dataImported));
  }

  @Test
  void keepsTheVersionedRecordAllowlistAndExcludesControlAndMaintenanceState() {
    var plan = plan();
    RestoreRoot root = root(plan, SOURCE_CUT);
    var typeProofs = root.systemTableProof().recordTypeProofs();

    assertEquals(SystemRecordType.values().length, typeProofs.size());
    for (SystemRecordType type : SystemRecordType.values()) {
      var proof = typeProofs.get(type.ordinal());
      assertEquals(type, proof.type());
      boolean retained = plan.systemTableMapping().retainedRecordTypes().contains(type);
      if (retained) {
        assertEquals(proof.sourceRowCount(), proof.targetRowCount());
        assertEquals(proof.sourceRetiredRowCount(), proof.targetRetiredRowCount());
        if (type != SystemRecordType.TABLE_GROUP_IDENTITY) {
          assertEquals(proof.sourceDigest(), proof.targetDigest());
        }
      } else {
        assertEquals(0, proof.targetRowCount());
        assertEquals(0, proof.targetRetiredRowCount());
      }
    }
    assertEquals(1, typeProofs.get(SystemRecordType.TABLE_GROUP_IDENTITY.ordinal()).targetRowCount());
    assertNotEquals(
        typeProofs.get(SystemRecordType.TABLE_GROUP_IDENTITY.ordinal()).sourceDigest(),
        typeProofs.get(SystemRecordType.TABLE_GROUP_IDENTITY.ordinal()).targetDigest());
    assertEquals(0, typeProofs.get(SystemRecordType.BOOTSTRAP_ACTIVE.ordinal()).targetRowCount());
    assertEquals(0, typeProofs.get(SystemRecordType.MAINTENANCE_ALARM.ordinal()).targetRowCount());
    assertEquals(SystemRecordType.MEMBER_DIRECTORY_ROOT,
        typeProofs.get(SystemRecordType.MEMBER_DIRECTORY_ROOT.ordinal()).type());
    assertEquals(SystemRecordType.MEMBER_DIRECTORY_PAGE,
        typeProofs.get(SystemRecordType.MEMBER_DIRECTORY_PAGE.ordinal()).type());
  }

  @Test
  void rejectsTamperingWrongPlanWrongBindingFormatAndAnotherSourceCut() {
    var plan = plan();
    RestoreRoot root = root(plan, SOURCE_CUT);
    byte[] encoded = root.encode();
    encoded[encoded.length - 1] ^= 1;
    assertThrows(IllegalArgumentException.class, () -> RestoreRoot.decode(encoded, plan));

    var otherOperation = new GenerationRebuildPlan(new UUID(0, 2), plan.tableGroupIdentity(),
        plan.source(), plan.target(), plan.tableMappings(), plan.systemTableMapping());
    assertThrows(IllegalArgumentException.class, () -> root.verify(otherOperation));
    assertThrows(IllegalArgumentException.class,
        () -> RestoreRoot.decode(root.encode(), otherOperation));

    var wrongTarget = new GenerationRebuildPlan.Generation(4, 8, digest(9), digest(10),
        plan.target().physicalTables());
    var wrongProfilePlan = new GenerationRebuildPlan(OPERATION, plan.tableGroupIdentity(),
        plan.source(), wrongTarget, plan.tableMappings(), plan.systemTableMapping());
    assertThrows(IllegalArgumentException.class, () -> root.verify(wrongProfilePlan));
    assertThrows(IllegalArgumentException.class,
        () -> root.verify(plan, new RestoreRoot.SourceCut(7, 2, 4, 10, 12, 10, 12, 1)));
    assertThrows(IllegalArgumentException.class,
        () -> root(plan, new RestoreRoot.SourceCut(8, 2, 4, 10, 12, 10, 12, 0)));

    var wrongTargetCluster = new GenerationRebuildPlan(OPERATION, plan.tableGroupIdentity(),
        plan.source(), GenerationRebuildPlanTest.generation(plan.target().generationId(), 9,
            plan.target().profileFingerprint(), plan.target().physicalTables()),
        plan.tableMappings(), plan.systemTableMapping());
    assertThrows(IllegalArgumentException.class, () -> root.verify(wrongTargetCluster));

    var systemProof = systemProof(plan);
    var wrongBinding = new RestoreRoot.SystemTableProof(systemProof.tableId(),
        systemProof.sourcePhysicalTable(), systemProof.targetPhysicalTable(), digest(30),
        systemProof.targetBindingFingerprint(), systemProof.sourceKeyCodecFormat(),
        systemProof.targetKeyCodecFormat(), systemProof.sourcePhysical(),
        systemProof.targetPhysical(), systemProof.recordTypeProofs());
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, proofs(plan), wrongBinding,
            pageCheckpoints(plan, SOURCE_CUT, proofs(plan), systemProof)));
    var wrongFormat = new RestoreRoot.SystemTableProof(systemProof.tableId(),
        systemProof.sourcePhysicalTable(), systemProof.targetPhysicalTable(),
        systemProof.sourceBindingFingerprint(), systemProof.targetBindingFingerprint(), 9,
        systemProof.targetKeyCodecFormat(), systemProof.sourcePhysical(),
        systemProof.targetPhysical(), systemProof.recordTypeProofs());
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, proofs(plan), wrongFormat,
            pageCheckpoints(plan, SOURCE_CUT, proofs(plan), systemProof)));
  }

  @Test
  void rejectsMissingDuplicateAndUnplannedTablePairsAndIncompleteSystemEvidence() {
    var plan = plan();
    List<RestoreRoot.TableProof> proofs = proofs(plan);
    var systemProof = systemProof(plan);
    var checkpoints = pageCheckpoints(plan, SOURCE_CUT, proofs, systemProof);
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, List.of(), systemProof, checkpoints));
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, List.of(proofs.getFirst(), proofs.getFirst()),
            systemProof, checkpoints));

    var wrongPair = tableProof("history", "source-history", "unplanned-target-history",
        2, 4, 200, 3, 6, digest(3), 3, digest(7),
        List.of(new RestoreRoot.DerivedProof(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD,
            2, 2, 2, 2, 80, 80, digest(8), digest(8))));
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, List.of(wrongPair), systemProof, checkpoints));

    var missingDerived = tableProof("history", "source-history", "target-history",
        2, 4, 200, 3, 6, digest(3), 3, digest(7), List.of());
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, List.of(missingDerived), systemProof, checkpoints));

    var missingType = new ArrayList<>(systemProof.recordTypeProofs());
    missingType.removeIf(proof -> proof.type() == SystemRecordType.MEMBER_DIRECTORY_ROOT);
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.SystemTableProof(
        systemProof.tableId(), systemProof.sourcePhysicalTable(), systemProof.targetPhysicalTable(),
        systemProof.sourceBindingFingerprint(), systemProof.targetBindingFingerprint(),
        systemProof.sourceKeyCodecFormat(), systemProof.targetKeyCodecFormat(),
        systemProof.sourcePhysical(), systemProof.targetPhysical(), missingType));

    var changedTypes = new ArrayList<>(systemProof.recordTypeProofs());
    var decision = changedTypes.get(SystemRecordType.DECISION.ordinal());
    changedTypes.set(SystemRecordType.DECISION.ordinal(), new RestoreRoot.SystemRecordTypeProof(
        decision.type(), decision.sourceRowCount(), decision.targetRowCount(),
        decision.sourceRetiredRowCount(), decision.targetRetiredRowCount(),
        decision.sourceDigest(), digest(29)));
    var mismatchedSystem = withTypeProofs(systemProof, changedTypes);
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, proofs, mismatchedSystem, checkpoints));

    var includedControl = new ArrayList<>(systemProof.recordTypeProofs());
    var control = includedControl.get(SystemRecordType.CONTROL.ordinal());
    includedControl.set(SystemRecordType.CONTROL.ordinal(), new RestoreRoot.SystemRecordTypeProof(
        control.type(), control.sourceRowCount(), 1, control.sourceRetiredRowCount(), 0,
        control.sourceDigest(), digest(28)));
    var controlSystem = new RestoreRoot.SystemTableProof(systemProof.tableId(),
        systemProof.sourcePhysicalTable(), systemProof.targetPhysicalTable(),
        systemProof.sourceBindingFingerprint(), systemProof.targetBindingFingerprint(),
        systemProof.sourceKeyCodecFormat(), systemProof.targetKeyCodecFormat(),
        systemProof.sourcePhysical(), physical(19, 20, 2_000, 33), includedControl);
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, proofs, controlSystem, checkpoints));

    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, proofs, systemProof, checkpoints.subList(0, 1)));
    var wrongPageCounts = new ArrayList<>(checkpoints);
    var history = wrongPageCounts.getFirst();
    wrongPageCounts.set(0, new GenerationRebuildProgress.PageCheckpoint(history.streamId(),
        history.lastSourceRow(), history.pageCount(), history.sourceRows() + 1,
        history.sourceCells(), history.sourceBytes(), history.rollingDigest(), history.complete()));
    assertThrows(IllegalArgumentException.class,
        () -> create(plan, SOURCE_CUT, proofs, systemProof, wrongPageCounts));
  }

  @Test
  void rejectsLogicalDamageMismatchedDerivedStateAndInvalidPhysicalProofs() {
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.LogicalProof(
        RestoreRoot.LOGICAL_NORMALIZATION_VERSION, 3, 3, digest(3), digest(8)));
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.DerivedProof(
        RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD, 2, 2, 2, 2, 90, 90,
        digest(5), digest(6)));
    assertThrows(IllegalArgumentException.class, () -> new RestoreRoot.DerivedProof(
        RestoreRoot.DerivedDomain.EVENT_REVISION_INDEX, 2, 1, 2, 1, 90, 45,
        digest(5), digest(5)));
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
        List.of(new GenerationRebuildPlan.TableMapping("history", name("source-history"),
            name("target-history"), List.of(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD))),
        new GenerationRebuildPlan.SystemTableMapping("system", name("source-system"),
            name("target-system"), digest(4), digest(5), 2, 2,
            GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES));
  }

  private static List<RestoreRoot.TableProof> proofs(GenerationRebuildPlan plan) {
    return List.of(tableProof("history", "source-history", "target-history",
        2, 4, 200, 3, 6, digest(4), 3, digest(7),
        List.of(new RestoreRoot.DerivedProof(RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD,
            2, 2, 2, 2, 80, 80, digest(8), digest(8)))));
  }

  private static RestoreRoot.SystemTableProof systemProof(GenerationRebuildPlan plan) {
    List<RestoreRoot.SystemRecordTypeProof> typeProofs = new ArrayList<>();
    for (SystemRecordType type : SystemRecordType.values()) {
      boolean retained = plan.systemTableMapping().retainedRecordTypes().contains(type);
      long targetRows = retained ? 1 : 0;
      long sourceRetiredRows = type == SystemRecordType.MANIFEST ? 1 : 0;
      long targetRetiredRows = retained ? sourceRetiredRows : 0;
      ByteKey sourceDigest = digest(20 + type.ordinal());
      ByteKey targetDigest = !retained ? digest(60 + type.ordinal())
          : type == SystemRecordType.TABLE_GROUP_IDENTITY ? digest(80) : sourceDigest;
      typeProofs.add(new RestoreRoot.SystemRecordTypeProof(type, 1, targetRows,
          sourceRetiredRows, targetRetiredRows, sourceDigest, targetDigest));
    }
    var mapping = plan.systemTableMapping();
    long sourceRows = typeProofs.stream()
        .mapToLong(RestoreRoot.SystemRecordTypeProof::sourceRowCount)
        .reduce(0L, Math::addExact);
    long sourceRetiredRows = typeProofs.stream()
        .mapToLong(RestoreRoot.SystemRecordTypeProof::sourceRetiredRowCount)
        .reduce(0L, Math::addExact);
    long targetRows = typeProofs.stream()
        .mapToLong(RestoreRoot.SystemRecordTypeProof::targetRowCount)
        .reduce(0L, Math::addExact);
    long targetRetiredRows = typeProofs.stream()
        .mapToLong(RestoreRoot.SystemRecordTypeProof::targetRetiredRowCount)
        .reduce(0L, Math::addExact);
    return new RestoreRoot.SystemTableProof(mapping.tableId(), mapping.sourcePhysicalTable(),
        mapping.targetPhysicalTable(), mapping.sourceBindingFingerprint(),
        mapping.targetBindingFingerprint(), mapping.sourceKeyCodecFormat(),
        mapping.targetKeyCodecFormat(),
        physical(sourceRows, Math.addExact(sourceRows, sourceRetiredRows), 2_400, 31),
        physical(targetRows, Math.addExact(targetRows, targetRetiredRows), 1_900, 32),
        typeProofs);
  }

  private static List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints(
      GenerationRebuildPlan plan, RestoreRoot.SourceCut cut,
      List<RestoreRoot.TableProof> proofs, RestoreRoot.SystemTableProof systemProof) {
    var progress = GenerationRebuildProgress.begin(plan, cut)
        .targetValidatedEmpty()
        .importStarted();
    for (GenerationRebuildPlan.TableMapping mapping : plan.tableMappings()) {
      var proof = proofs.stream().filter(value -> value.tableId().equals(mapping.tableId()))
          .findFirst().orElseThrow();
      var physical = proof.sourcePhysical();
      var cursor = physical.rowCount() == 0 ? Optional.<ByteKey>empty()
          : Optional.of(name("last:" + mapping.tableId()));
      progress = progress.pageImported("storage:" + mapping.tableId(), cursor,
          physical.rowCount(), physical.cellCount(), physical.encodedBytes(),
          digest(100 + mapping.tableId().hashCode()), true);
    }
    var physical = systemProof.sourcePhysical();
    progress = progress.pageImported("system:" + plan.systemTableMapping().tableId(),
        Optional.of(name("last-system")), physical.rowCount(), physical.cellCount(),
        physical.encodedBytes(), digest(111), true);
    return progress.pageCheckpoints();
  }

  static RestoreRoot root(GenerationRebuildPlan plan, RestoreRoot.SourceCut cut) {
    var proofs = proofs(plan);
    var systemProof = systemProof(plan);
    return create(plan, cut, proofs, systemProof,
        pageCheckpoints(plan, cut, proofs, systemProof));
  }

  static RestoreRoot create(GenerationRebuildPlan plan, RestoreRoot.SourceCut cut,
      List<RestoreRoot.TableProof> proofs, RestoreRoot.SystemTableProof systemProof,
      List<GenerationRebuildProgress.PageCheckpoint> checkpoints) {
    return RestoreRoot.create(plan, cut, proofs, systemProof, checkpoints);
  }

  private static RestoreRoot.SystemTableProof withTypeProofs(
      RestoreRoot.SystemTableProof proof, List<RestoreRoot.SystemRecordTypeProof> typeProofs) {
    return new RestoreRoot.SystemTableProof(proof.tableId(), proof.sourcePhysicalTable(),
        proof.targetPhysicalTable(), proof.sourceBindingFingerprint(), proof.targetBindingFingerprint(),
        proof.sourceKeyCodecFormat(), proof.targetKeyCodecFormat(), proof.sourcePhysical(),
        proof.targetPhysical(), typeProofs);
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
