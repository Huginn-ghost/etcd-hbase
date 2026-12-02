package io.etcdhbase.core.lease;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Determines whether an obsolete expiry-index row is only a candidate for retirement. It never
 * retires a Lease, a binding, or the expiry row itself.
 */
public final class LeaseExpiryCandidateGcPlanner {
  public enum Decision { KEEP_CURRENT, RETAIN, CANDIDATE_ONLY_RETIRABLE }

  public enum Reason {
    CURRENT_LEASE_CANDIDATE,
    LEASE_ABSENT,
    LEASE_REVOKED,
    LEASE_INCARNATION_CHANGED,
    LEASE_RENEWED,
    CANDIDATE_VERSION_INCONSISTENT,
    OWNER_EPOCH_CHANGED,
    PENDING_LEASE_WORK,
    CANDIDATE_NOT_FINALIZED,
    CHECKPOINT_NOT_FINALIZED,
    CHECKPOINT_PROTECTED_SEQUENCE_PRECEDES_CANDIDATE,
    WINDOW_CHECKPOINT_PRECEDES_CANDIDATE,
    EXPIRY_WINDOW_NOT_CLOSED,
    EXPIRY_WINDOW_NOT_SCANNED,
    PROTECTED_VIEW_NOT_FINALIZED,
    PROTECTED_VIEW_REFERENCES_CANDIDATE,
    SNAPSHOT_PROTECTED
  }

  /** The exact deadline interval whose every bucket the durable checkpoint has passed. */
  public record ExpiryWindow(long startInclusive, long stopExclusive) {
    public ExpiryWindow {
      if (startInclusive < 0 || stopExclusive <= startInclusive) {
        throw new IllegalArgumentException("invalid Lease expiry GC window");
      }
    }

    public boolean contains(long deadlineEpochMillis) {
      return deadlineEpochMillis >= startInclusive && deadlineEpochMillis < stopExclusive;
    }
  }

  public record Assessment(Decision decision, Reason reason) {
    public Assessment {
      Objects.requireNonNull(decision, "decision");
      Objects.requireNonNull(reason, "reason");
    }

    public boolean mayRetireCandidateOnly() {
      return decision == Decision.CANDIDATE_ONLY_RETIRABLE;
    }
  }

  /** A durable snapshot boundary and whether its Lease state still names this candidate. */
  public record ProtectedView(long requiredSequence, boolean referencesCandidate) {
    public ProtectedView {
      if (requiredSequence < 0) {
        throw new IllegalArgumentException("invalid Lease GC protected-view sequence");
      }
    }
  }

  private LeaseExpiryCandidateGcPlanner() {}

  /**
   * Requires the finalized Lease state, exact expiry row, protected-view evidence, and a finalized
   * checkpoint that has already scanned the complete closed window. A caller must not translate
   * failed or incomplete reads into empty state; it must fail the operation so no cursor can pass
   * the uncertain record.
   */
  public static Assessment assess(ExpiryCandidateIdentity candidate,
      ExpiryCandidateRecord candidateRecord, Optional<LeaseState> authoritativeLease,
      LeaseExpiryCheckpoint expiryCheckpoint, ExpiryWindow candidateWindow,
      long currentOwnerEpoch, long finalizedSequence, long safeSequence,
      List<ProtectedView> protectedViews, boolean pendingLeaseWork) {
    Objects.requireNonNull(candidate, "candidate");
    Objects.requireNonNull(candidateRecord, "candidateRecord");
    Objects.requireNonNull(authoritativeLease, "authoritativeLease");
    Objects.requireNonNull(expiryCheckpoint, "expiryCheckpoint");
    Objects.requireNonNull(candidateWindow, "candidateWindow");
    protectedViews = List.copyOf(Objects.requireNonNull(protectedViews, "protectedViews"));
    if (currentOwnerEpoch <= 0 || finalizedSequence < 0 || safeSequence < 0
        || safeSequence > finalizedSequence) {
      throw new IllegalArgumentException("invalid Lease expiry GC evidence");
    }
    if (!candidateWindow.contains(candidate.deadlineEpochMillis())) {
      throw new IllegalArgumentException("expiry candidate does not belong to the supplied window");
    }

    Reason staleReason = staleReason(candidate, candidateRecord, authoritativeLease);
    if (staleReason == Reason.CURRENT_LEASE_CANDIDATE) {
      return new Assessment(Decision.KEEP_CURRENT, staleReason);
    }
    if (staleReason == Reason.CANDIDATE_VERSION_INCONSISTENT) {
      return new Assessment(Decision.RETAIN, staleReason);
    }
    // J43 allows a new owner to resume a checkpoint from an older owner. A checkpoint from a
    // future epoch is invalid; the HBase retirement adapter separately fences stale workers.
    if (expiryCheckpoint.ownerEpoch() > currentOwnerEpoch) {
      return new Assessment(Decision.RETAIN, Reason.OWNER_EPOCH_CHANGED);
    }
    if (pendingLeaseWork) {
      return new Assessment(Decision.RETAIN, Reason.PENDING_LEASE_WORK);
    }
    if (candidateRecord.stateSequence() > finalizedSequence) {
      return new Assessment(Decision.RETAIN, Reason.CANDIDATE_NOT_FINALIZED);
    }
    if (expiryCheckpoint.sequence() > finalizedSequence) {
      return new Assessment(Decision.RETAIN, Reason.CHECKPOINT_NOT_FINALIZED);
    }
    if (expiryCheckpoint.sequence() < candidateRecord.stateSequence()) {
      return new Assessment(Decision.RETAIN, Reason.WINDOW_CHECKPOINT_PRECEDES_CANDIDATE);
    }
    if (expiryCheckpoint.protectedSequence() < candidateRecord.stateSequence()) {
      return new Assessment(Decision.RETAIN,
          Reason.CHECKPOINT_PROTECTED_SEQUENCE_PRECEDES_CANDIDATE);
    }
    Optional<Reason> windowBlock = windowProgressBlockReason(expiryCheckpoint, candidateWindow);
    if (windowBlock.isPresent()) {
      return new Assessment(Decision.RETAIN, windowBlock.orElseThrow());
    }
    if (protectedViews.stream().anyMatch(view -> view.requiredSequence() > finalizedSequence)) {
      return new Assessment(Decision.RETAIN, Reason.PROTECTED_VIEW_NOT_FINALIZED);
    }
    if (protectedViews.stream().anyMatch(ProtectedView::referencesCandidate)) {
      return new Assessment(Decision.RETAIN, Reason.PROTECTED_VIEW_REFERENCES_CANDIDATE);
    }
    if (candidateRecord.stateSequence() >= safeSequence) {
      return new Assessment(Decision.RETAIN, Reason.SNAPSHOT_PROTECTED);
    }
    return new Assessment(Decision.CANDIDATE_ONLY_RETIRABLE, staleReason);
  }

  /** Shared pre-scan and per-candidate checks for owner, finalization and closed-window progress. */
  public static Optional<Reason> windowBlockReason(LeaseExpiryCheckpoint checkpoint,
      ExpiryWindow window, long currentOwnerEpoch, long finalizedSequence) {
    Objects.requireNonNull(checkpoint, "checkpoint");
    Objects.requireNonNull(window, "window");
    if (currentOwnerEpoch <= 0 || finalizedSequence < 0) {
      throw new IllegalArgumentException("invalid Lease expiry GC window evidence");
    }
    if (checkpoint.ownerEpoch() > currentOwnerEpoch) return Optional.of(Reason.OWNER_EPOCH_CHANGED);
    if (checkpoint.sequence() > finalizedSequence) return Optional.of(Reason.CHECKPOINT_NOT_FINALIZED);
    return windowProgressBlockReason(checkpoint, window);
  }

  /** Closed-time and completed-scan checks shared by the planner after candidate barriers. */
  private static Optional<Reason> windowProgressBlockReason(LeaseExpiryCheckpoint checkpoint,
      ExpiryWindow window) {
    if (window.stopExclusive() > LeaseExpiryCheckpoint.closedWindowStopExclusive(
        checkpoint.trustedTimeLowerEpochMillis())) {
      return Optional.of(Reason.EXPIRY_WINDOW_NOT_CLOSED);
    }
    if (checkpoint.position().windowStartInclusive() < window.stopExclusive()) {
      return Optional.of(Reason.EXPIRY_WINDOW_NOT_SCANNED);
    }
    return Optional.empty();
  }

  private static Reason staleReason(ExpiryCandidateIdentity candidate,
      ExpiryCandidateRecord candidateRecord, Optional<LeaseState> authoritativeLease) {
    if (authoritativeLease.isEmpty()) return Reason.LEASE_ABSENT;
    LeaseState state = authoritativeLease.orElseThrow();
    if (candidate.leaseId() != state.identity().leaseId()) {
      throw new IllegalArgumentException("authoritative Lease lookup returned another lease ID");
    }
    if (candidateRecord.stateSequence() > state.expiryCandidateSequence()
        || candidate.incarnation() > state.identity().incarnation()) {
      return Reason.CANDIDATE_VERSION_INCONSISTENT;
    }
    if (candidate.incarnation() < state.identity().incarnation()) {
      return Reason.LEASE_INCARNATION_CHANGED;
    }
    if (candidate.renewalGeneration() > state.renewalGeneration()) {
      return Reason.CANDIDATE_VERSION_INCONSISTENT;
    }
    if (candidate.renewalGeneration() == state.renewalGeneration()
        && (candidate.deadlineEpochMillis() != state.deadlineEpochMillis()
            || candidateRecord.stateSequence() != state.expiryCandidateSequence())) {
      return Reason.CANDIDATE_VERSION_INCONSISTENT;
    }
    if (state.status() == LeaseState.Status.REVOKED) return Reason.LEASE_REVOKED;
    if (candidate.renewalGeneration() < state.renewalGeneration()) {
      return Reason.LEASE_RENEWED;
    }
    return Reason.CURRENT_LEASE_CANDIDATE;
  }
}
