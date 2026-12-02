package io.etcdhbase.core.lease;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class LeaseExpiryCandidateGcPlannerTest {
  private static final long LEASE_ID = 101;
  private static final long LEASE_INCARNATION = 1;
  private static final long CANDIDATE_SEQUENCE = 40;
  private static final long FINALIZED_SEQUENCE = 120;
  private static final long CURRENT_OWNER_EPOCH = 7;
  private static final LeaseExpiryCandidateGcPlanner.ExpiryWindow WINDOW =
      new LeaseExpiryCandidateGcPlanner.ExpiryWindow(0, 2_000);

  @Test
  void matchingActiveLeaseCandidateIsNeverRetiredByIndexGc() {
    LeaseState current = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE);

    var assessment = assess(current, checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000)), 100, false);

    assertEquals(LeaseExpiryCandidateGcPlanner.Decision.KEEP_CURRENT, assessment.decision());
    assertEquals(LeaseExpiryCandidateGcPlanner.Reason.CURRENT_LEASE_CANDIDATE,
        assessment.reason());
  }

  @Test
  void renewalMakesOldCandidateRetirableOnlyAfterProtectionAndClosureEvidence() {
    LeaseState renewed = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).renew(1_500, 50);
    var completedWindow = checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000));

    var stillProtected = assess(renewed, completedWindow, CANDIDATE_SEQUENCE, false);
    var retirable = assess(renewed, completedWindow, CANDIDATE_SEQUENCE + 1, false);

    assertEquals(LeaseExpiryCandidateGcPlanner.Decision.RETAIN, stillProtected.decision());
    assertEquals(LeaseExpiryCandidateGcPlanner.Reason.SNAPSHOT_PROTECTED, stillProtected.reason());
    assertTrue(retirable.mayRetireCandidateOnly());
    assertEquals(LeaseExpiryCandidateGcPlanner.Reason.LEASE_RENEWED, retirable.reason());
  }

  @Test
  void absentRevokedOrReusedLeaseCanRetireOnlyTheCandidateAfterAllFences() {
    LeaseState revoked = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).revoke(50);
    LeaseState reused = LeaseState.grant(identity(LEASE_INCARNATION + 1), 60, 1_500, 50);
    var checkpoint = checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000));

    assertRetirable(assess(Optional.empty(), checkpoint, CANDIDATE_SEQUENCE + 1, false),
        LeaseExpiryCandidateGcPlanner.Reason.LEASE_ABSENT);
    assertRetirable(assess(Optional.of(revoked), checkpoint, CANDIDATE_SEQUENCE + 1, false),
        LeaseExpiryCandidateGcPlanner.Reason.LEASE_REVOKED);
    assertRetirable(assess(Optional.of(reused), checkpoint, CANDIDATE_SEQUENCE + 1, false),
        LeaseExpiryCandidateGcPlanner.Reason.LEASE_INCARNATION_CHANGED);
  }

  @Test
  void pendingWorkUnfinalizedStateOrFutureOwnerCheckpointRetainsCandidate() {
    LeaseState renewed = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).renew(1_500, 50);
    var completed = checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000));

    assertRetained(assess(renewed, completed, 100, true),
        LeaseExpiryCandidateGcPlanner.Reason.PENDING_LEASE_WORK);
    assertRetained(assess(renewed, completed, 0, false, CANDIDATE_SEQUENCE - 1,
        CURRENT_OWNER_EPOCH), LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_NOT_FINALIZED);
    assertRetained(assess(renewed, checkpoint(CURRENT_OWNER_EPOCH, 80,
        LeaseExpiryCheckpoint.idleAt(2_000)), 60, false, 79, CURRENT_OWNER_EPOCH),
        LeaseExpiryCandidateGcPlanner.Reason.CHECKPOINT_NOT_FINALIZED);
    assertRetained(assess(renewed, new LeaseExpiryCheckpoint(CURRENT_OWNER_EPOCH, 30, 4,
        20, 2_000, LeaseExpiryCheckpoint.idleAt(2_000)), 100, false),
        LeaseExpiryCandidateGcPlanner.Reason.WINDOW_CHECKPOINT_PRECEDES_CANDIDATE);
    assertRetained(assess(renewed, checkpoint(CURRENT_OWNER_EPOCH + 1, 60,
        LeaseExpiryCheckpoint.idleAt(2_000)), 100, false),
        LeaseExpiryCandidateGcPlanner.Reason.OWNER_EPOCH_CHANGED);
  }

  @Test
  void checkpointFromPreviousOwnerCanBeResumedAfterOwnershipChanges() {
    LeaseState renewed = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).renew(1_500, 50);
    var priorOwnerCheckpoint = checkpoint(CURRENT_OWNER_EPOCH - 1, 60,
        LeaseExpiryCheckpoint.idleAt(2_000));

    assertRetirable(assess(renewed, priorOwnerCheckpoint, CANDIDATE_SEQUENCE + 1,
        false, FINALIZED_SEQUENCE, CURRENT_OWNER_EPOCH),
        LeaseExpiryCandidateGcPlanner.Reason.LEASE_RENEWED);
  }

  @Test
  void checkpointReadBarrierMustIncludeCandidateSequence() {
    LeaseState renewed = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).renew(1_500, 50);
    var checkpointBehindCandidate = new LeaseExpiryCheckpoint(CURRENT_OWNER_EPOCH, 60,
        4, CANDIDATE_SEQUENCE - 1, 2_000, LeaseExpiryCheckpoint.idleAt(2_000));

    assertRetained(assess(renewed, checkpointBehindCandidate,
        CANDIDATE_SEQUENCE + 1, false),
        LeaseExpiryCandidateGcPlanner.Reason.CHECKPOINT_PROTECTED_SEQUENCE_PRECEDES_CANDIDATE);
  }

  @Test
  void referencedOrUnfinalizedProtectedViewRetainsCandidate() {
    LeaseState renewed = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).renew(1_500, 50);
    var completed = checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000));

    var referenced = assess(renewed, completed, CANDIDATE_SEQUENCE + 1,
        List.of(new LeaseExpiryCandidateGcPlanner.ProtectedView(80, true)), false);
    var unfinalized = assess(renewed, completed, CANDIDATE_SEQUENCE + 1,
        List.of(new LeaseExpiryCandidateGcPlanner.ProtectedView(
            FINALIZED_SEQUENCE + 1, false)), false);

    assertRetained(referenced,
        LeaseExpiryCandidateGcPlanner.Reason.PROTECTED_VIEW_REFERENCES_CANDIDATE);
    assertRetained(unfinalized,
        LeaseExpiryCandidateGcPlanner.Reason.PROTECTED_VIEW_NOT_FINALIZED);
  }

  @Test
  void openOrUnscannedExpiryWindowAndInconsistentCurrentVersionAreRetained() {
    LeaseState renewed = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE).renew(1_500, 50);

    var openWindow = LeaseExpiryCandidateGcPlanner.assess(candidate(), candidateRecord(),
        Optional.of(renewed), checkpoint(CURRENT_OWNER_EPOCH, 60,
            LeaseExpiryCheckpoint.idleAt(2_000)),
        new LeaseExpiryCandidateGcPlanner.ExpiryWindow(0, 2_002),
        CURRENT_OWNER_EPOCH, FINALIZED_SEQUENCE, CANDIDATE_SEQUENCE + 1, List.of(), false);
    var notScanned = checkpoint(CURRENT_OWNER_EPOCH, 60,
        new LeaseExpiryCheckpoint.Position(1_000, 2_000, 0, Optional.empty()), 2_000);
    var inconsistentCurrent = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000, 41);

    assertRetained(openWindow, LeaseExpiryCandidateGcPlanner.Reason.EXPIRY_WINDOW_NOT_CLOSED);
    assertRetained(assess(renewed, notScanned, 100, false),
        LeaseExpiryCandidateGcPlanner.Reason.EXPIRY_WINDOW_NOT_SCANNED);
    assertRetained(assess(inconsistentCurrent, checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000)), 100, false),
        LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_VERSION_INCONSISTENT);
  }

  @Test
  void candidateVersionAheadOfAuthorityIsNotTreatedAsStale() {
    LeaseState current = LeaseState.grant(identity(LEASE_INCARNATION), 60, 1_000,
        CANDIDATE_SEQUENCE);
    var checkpoint = checkpoint(CURRENT_OWNER_EPOCH, 60,
        LeaseExpiryCheckpoint.idleAt(2_000));

    var futureIncarnation = LeaseExpiryCandidateGcPlanner.assess(
        new ExpiryCandidateIdentity(1_000, LEASE_ID, LEASE_INCARNATION + 1, 0),
        candidateRecord(), Optional.of(current), checkpoint, WINDOW, CURRENT_OWNER_EPOCH,
        FINALIZED_SEQUENCE, CANDIDATE_SEQUENCE + 1, List.of(), false);
    var futureGeneration = LeaseExpiryCandidateGcPlanner.assess(
        new ExpiryCandidateIdentity(1_000, LEASE_ID, LEASE_INCARNATION, 1),
        candidateRecord(), Optional.of(current), checkpoint, WINDOW, CURRENT_OWNER_EPOCH,
        FINALIZED_SEQUENCE, CANDIDATE_SEQUENCE + 1, List.of(), false);
    var mismatchedDeadline = LeaseExpiryCandidateGcPlanner.assess(
        new ExpiryCandidateIdentity(1_500, LEASE_ID, LEASE_INCARNATION, 0),
        candidateRecord(), Optional.of(current), checkpoint, WINDOW, CURRENT_OWNER_EPOCH,
        FINALIZED_SEQUENCE, CANDIDATE_SEQUENCE + 1, List.of(), false);
    var futureCandidateSequence = LeaseExpiryCandidateGcPlanner.assess(
        new ExpiryCandidateIdentity(1_000, LEASE_ID, LEASE_INCARNATION, 1),
        new ExpiryCandidateRecord(CANDIDATE_SEQUENCE + 1), Optional.of(current),
        new LeaseExpiryCheckpoint(CURRENT_OWNER_EPOCH, 60, 4, 50, 2_000,
            LeaseExpiryCheckpoint.idleAt(2_000)), WINDOW, CURRENT_OWNER_EPOCH,
        FINALIZED_SEQUENCE, 60, List.of(), false);

    assertRetained(futureIncarnation,
        LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_VERSION_INCONSISTENT);
    assertRetained(futureGeneration,
        LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_VERSION_INCONSISTENT);
    assertRetained(mismatchedDeadline,
        LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_VERSION_INCONSISTENT);
    assertRetained(futureCandidateSequence,
        LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_VERSION_INCONSISTENT);
  }

  @Test
  void rejectsEvidenceForAnotherLeaseOrWindow() {
    LeaseState otherLease = LeaseState.grant(new LeaseIdentity(LEASE_ID + 1,
        LEASE_INCARNATION), 60, 1_500, 50);

    assertThrows(IllegalArgumentException.class, () -> assess(Optional.of(otherLease),
        checkpoint(CURRENT_OWNER_EPOCH, 60, LeaseExpiryCheckpoint.idleAt(2_000)),
        100, false));
    assertThrows(IllegalArgumentException.class, () -> LeaseExpiryCandidateGcPlanner.assess(
        candidate(), candidateRecord(), Optional.empty(),
        checkpoint(CURRENT_OWNER_EPOCH, 60, LeaseExpiryCheckpoint.idleAt(2_000)),
        new LeaseExpiryCandidateGcPlanner.ExpiryWindow(1_001, 2_000),
        CURRENT_OWNER_EPOCH, FINALIZED_SEQUENCE, CANDIDATE_SEQUENCE + 1, List.of(), false));
    assertThrows(IllegalArgumentException.class, () -> LeaseExpiryCandidateGcPlanner.assess(
        candidate(), candidateRecord(), Optional.empty(),
        checkpoint(CURRENT_OWNER_EPOCH, 60, LeaseExpiryCheckpoint.idleAt(2_000)),
        WINDOW, CURRENT_OWNER_EPOCH, FINALIZED_SEQUENCE, FINALIZED_SEQUENCE + 1, List.of(), false));
  }

  private static void assertRetirable(LeaseExpiryCandidateGcPlanner.Assessment assessment,
      LeaseExpiryCandidateGcPlanner.Reason expectedReason) {
    assertTrue(assessment.mayRetireCandidateOnly());
    assertEquals(expectedReason, assessment.reason());
  }

  private static void assertRetained(LeaseExpiryCandidateGcPlanner.Assessment assessment,
      LeaseExpiryCandidateGcPlanner.Reason expectedReason) {
    assertFalse(assessment.mayRetireCandidateOnly());
    assertEquals(LeaseExpiryCandidateGcPlanner.Decision.RETAIN, assessment.decision());
    assertEquals(expectedReason, assessment.reason());
  }

  private static LeaseExpiryCandidateGcPlanner.Assessment assess(LeaseState lease,
      LeaseExpiryCheckpoint checkpoint, long safeSequence, boolean pendingWork) {
    return assess(Optional.of(lease), checkpoint, safeSequence, pendingWork);
  }

  private static LeaseExpiryCandidateGcPlanner.Assessment assess(LeaseState lease,
      LeaseExpiryCheckpoint checkpoint, long safeSequence, boolean pendingWork,
      long finalizedSequence, long ownerEpoch) {
    return assess(Optional.of(lease), checkpoint, safeSequence, pendingWork,
        finalizedSequence, ownerEpoch);
  }

  private static LeaseExpiryCandidateGcPlanner.Assessment assess(Optional<LeaseState> lease,
      LeaseExpiryCheckpoint checkpoint, long safeSequence, boolean pendingWork) {
    return assess(lease, checkpoint, safeSequence, pendingWork, FINALIZED_SEQUENCE,
        CURRENT_OWNER_EPOCH);
  }

  private static LeaseExpiryCandidateGcPlanner.Assessment assess(Optional<LeaseState> lease,
      LeaseExpiryCheckpoint checkpoint, long safeSequence, boolean pendingWork,
      long finalizedSequence, long ownerEpoch) {
    return LeaseExpiryCandidateGcPlanner.assess(candidate(), candidateRecord(), lease,
        checkpoint, WINDOW, ownerEpoch, finalizedSequence, safeSequence, List.of(), pendingWork);
  }

  private static LeaseExpiryCandidateGcPlanner.Assessment assess(LeaseState lease,
      LeaseExpiryCheckpoint checkpoint, long safeSequence,
      List<LeaseExpiryCandidateGcPlanner.ProtectedView> protectedViews,
      boolean pendingWork) {
    return LeaseExpiryCandidateGcPlanner.assess(candidate(), candidateRecord(),
        Optional.of(lease), checkpoint, WINDOW, CURRENT_OWNER_EPOCH, FINALIZED_SEQUENCE,
        safeSequence, protectedViews, pendingWork);
  }

  private static LeaseExpiryCheckpoint checkpoint(long ownerEpoch, long sequence,
      LeaseExpiryCheckpoint.Position position) {
    return checkpoint(ownerEpoch, sequence, position,
        Math.max(2_000, position.windowStopExclusive()));
  }

  private static LeaseExpiryCheckpoint checkpoint(long ownerEpoch, long sequence,
      LeaseExpiryCheckpoint.Position position, long trustedTimeLower) {
    return new LeaseExpiryCheckpoint(ownerEpoch, sequence, 4, CANDIDATE_SEQUENCE,
        trustedTimeLower, position);
  }

  private static ExpiryCandidateIdentity candidate() {
    return new ExpiryCandidateIdentity(1_000, LEASE_ID, LEASE_INCARNATION, 0);
  }

  private static ExpiryCandidateRecord candidateRecord() {
    return new ExpiryCandidateRecord(CANDIDATE_SEQUENCE);
  }

  private static LeaseIdentity identity(long incarnation) {
    return new LeaseIdentity(LEASE_ID, incarnation);
  }
}
