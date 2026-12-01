package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class NotSelectedPreparationGcPlannerTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);
  private static final ByteKey DIGEST = ByteKey.copyOf(new byte[32]);
  private static final ByteKey ATTEMPT_ROOT = ByteKey.copyOf(new byte[] {1});
  private static final ByteKey COMPETITOR_ROOT = ByteKey.copyOf(new byte[] {2});
  private static final InvocationId ATTEMPT_ID = id(1);
  private static final TransactionId ATTEMPT_TX = transaction(1);
  private static final InvocationId COMPETITOR_ID = id(2);
  private static final TransactionId COMPETITOR_TX = transaction(2);
  private final NotSelectedPreparationGcPlanner planner = new NotSelectedPreparationGcPlanner();

  @Test
  void sameEpochEmptySlotCannotRetireAClosedRootlessInvocation() {
    InvocationBinding closed = closedNoChange();
    var resolution = resolve(closed, control(1, 0, 1, 0, 1, Optional.empty()), Optional.empty());

    assertEquals(CommitOutcomeResolver.State.INDETERMINATE, resolution.state());
    assertEquals(new NotSelectedPreparationGcPlanner.Plan(
        NotSelectedPreparationGcPlanner.Action.RETAIN,
        NotSelectedPreparationGcPlanner.Reason.OUTCOME_UNRESOLVED),
        planner.plan(closed, resolution, true));
  }

  @Test
  void ownerEpochAdvanceProvesClosedRootlessAttemptNotSelected() {
    InvocationBinding closed = closedNoChange();
    var resolution = resolve(closed, control(2, 0, 1, 0, 1, Optional.empty()), Optional.empty());

    assertEquals(CommitOutcomeResolver.State.NOT_SELECTED, resolution.state());
    assertEquals(new NotSelectedPreparationGcPlanner.Plan(
        NotSelectedPreparationGcPlanner.Action.RETIRE,
        NotSelectedPreparationGcPlanner.Reason.PROVEN_NOT_SELECTED),
        planner.plan(closed, resolution, true));
  }

  @Test
  void competingPublicationProvesASealedAttemptCannotBeSelected() {
    PublicationSlot competing = slot(COMPETITOR_TX, COMPETITOR_ID, COMPETITOR_ROOT, 1, 0, 1, 1);
    CommitState state = CommitState.initial(PROFILE, 1).claimOwner("owner", 0, 50_000)
        .publish(competing);
    InvocationBinding sealed = InvocationBinding.begin(
        ATTEMPT_ID, DIGEST, DIGEST, ATTEMPT_TX, 1, 0, 1).seal(ATTEMPT_ROOT);
    InvocationBinding closed = closeAfterNotSelected(sealed, state);
    var resolution = resolve(closed, state, Optional.empty());

    assertEquals(CommitOutcomeResolver.State.NOT_SELECTED, resolution.state());
    assertEquals(NotSelectedPreparationGcPlanner.Action.RETIRE,
        planner.plan(closed, resolution, true).action());
  }

  @Test
  void selectedInvocationAndUnknownDecisionAreRetained() {
    PublicationSlot selected = slot(ATTEMPT_TX, ATTEMPT_ID, ATTEMPT_ROOT, 1, 0, 1, 1);
    CommitState selectedState = CommitState.initial(PROFILE, 1).claimOwner("owner", 0, 50_000)
        .publish(selected);
    InvocationBinding selectedClosed = closedSelected();
    var selectedResolution = resolve(selectedClosed, selectedState, Optional.empty());
    InvocationBinding notSelectedClosed = closedSealed();
    var unknownResolution = resolve(notSelectedClosed,
        control(1, 1, 2, 1, 2, Optional.empty()), Optional.empty());

    assertEquals(NotSelectedPreparationGcPlanner.Reason.SELECTED,
        planner.plan(selectedClosed, selectedResolution, true).reason());
    assertEquals(NotSelectedPreparationGcPlanner.Reason.OUTCOME_UNRESOLVED,
        planner.plan(notSelectedClosed, unknownResolution, true).reason());
  }

  @Test
  void missingManifestRootKeepsTheReplayFence() {
    CommitState state = control(2, 0, 1, 0, 1, Optional.empty());
    InvocationBinding sealed = InvocationBinding.begin(
        ATTEMPT_ID, DIGEST, DIGEST, ATTEMPT_TX, 1, 0, 1).seal(ATTEMPT_ROOT);
    InvocationBinding closed = closeAfterNotSelected(sealed, state);
    var resolution = resolve(closed, state, Optional.empty());

    assertEquals(NotSelectedPreparationGcPlanner.Reason.MANIFEST_ROOT_INCOMPLETE,
        planner.plan(closed, resolution, false).reason());
  }

  @Test
  void ownerLaneEmptySlotProofCannotRetireEvenAfterWindowClosure() {
    InvocationBinding preparing = InvocationBinding.begin(
        ATTEMPT_ID, DIGEST, DIGEST, ATTEMPT_TX, 1, 0, 1);
    var state = CommitState.initial(PROFILE, 1).claimOwner("owner", 0, 50_000);
    var scope = RequestScope.withoutDeadline();
    NotSelectedProof proof;
    try {
      proof = new CommitOutcomeResolver(new FixedControlStore(state), new FixedDecisionRepository(Optional.empty()))
          .proveNotSelectedForOwnerLane(preparing,
              new CommitOwnerService.OwnerToken("owner", 1), 1, scope)
          .join().notSelectedProof().orElseThrow();
    } finally {
      scope.close();
    }
    InvocationBinding closed = preparing.notSelected(proof).closeQueryWindow();
    var resolution = new CommitOutcomeResolver.Resolution(
        CommitOutcomeResolver.State.NOT_SELECTED, Optional.empty(), Optional.of(proof));

    assertEquals(NotSelectedPreparationGcPlanner.Reason.OWNER_LANE_PROOF_NOT_FENCED,
        planner.plan(closed, resolution, true).reason());
  }

  @Test
  void proofForAnotherSelectedTransactionCannotRetireThisAttempt() {
    InvocationBinding closed = closedSealed();
    InvocationBinding other = InvocationBinding.begin(
        id(3), DIGEST, DIGEST, transaction(3), 1, 0, 1)
        .seal(ByteKey.copyOf(new byte[] {3}));
    PublicationSlot selected = slot(ATTEMPT_TX, ATTEMPT_ID, ATTEMPT_ROOT, 1, 0, 1, 1);
    CommitState state = CommitState.initial(PROFILE, 1).claimOwner("owner", 0, 50_000)
        .publish(selected);
    var proof = resolveOpen(other, state, Optional.empty()).notSelectedProof().orElseThrow();
    var resolution = new CommitOutcomeResolver.Resolution(
        CommitOutcomeResolver.State.NOT_SELECTED, Optional.empty(), Optional.of(proof));

    assertThrows(IllegalArgumentException.class, () -> planner.plan(closed, resolution, true));
  }

  private static InvocationBinding closedNoChange() {
    var preparing = InvocationBinding.begin(ATTEMPT_ID, DIGEST, DIGEST, ATTEMPT_TX, 1, 0, 1);
    return preparing.completeWithoutChanges(ByteKey.copyOf(new byte[] {9})).closeQueryWindow();
  }

  private static InvocationBinding closedSealed() {
    var sealed = InvocationBinding.begin(ATTEMPT_ID, DIGEST, DIGEST, ATTEMPT_TX, 1, 0, 1)
        .seal(ATTEMPT_ROOT);
    return closeAfterNotSelected(sealed, control(2, 0, 1, 0, 1, Optional.empty()));
  }

  private static InvocationBinding closedSelected() {
    return InvocationBinding.begin(ATTEMPT_ID, DIGEST, DIGEST, ATTEMPT_TX, 1, 0, 1)
        .seal(ATTEMPT_ROOT).selected(ByteKey.copyOf(new byte[] {7})).closeQueryWindow();
  }

  private static InvocationBinding closeAfterNotSelected(
      InvocationBinding sealed, CommitState state) {
    NotSelectedProof proof = resolveOpen(sealed, state, Optional.empty())
        .notSelectedProof().orElseThrow();
    return sealed.notSelected(proof).closeQueryWindow();
  }

  private static CommitState control(long epoch, long publishedSequence, long publishedRevision,
      long finalizedSequence, long finalizedRevision, Optional<PublicationSlot> publication) {
    return CommitState.restore(PROFILE, Optional.of("owner"), epoch, 50_000, 10,
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision, publication, 0);
  }

  private static CommitOutcomeResolver.Resolution resolve(InvocationBinding closed,
      CommitState state, Optional<CommitDecision> decision) {
    var scope = RequestScope.withoutDeadline();
    try {
      return new CommitOutcomeResolver(new FixedControlStore(state), new FixedDecisionRepository(decision))
          .resolveForGc(closed, scope).join();
    } finally {
      scope.close();
    }
  }

  private static CommitOutcomeResolver.Resolution resolveOpen(InvocationBinding sealed,
      CommitState state, Optional<CommitDecision> decision) {
    var scope = RequestScope.withoutDeadline();
    try {
      return new CommitOutcomeResolver(new FixedControlStore(state), new FixedDecisionRepository(decision))
          .resolve(sealed, scope).join();
    } finally {
      scope.close();
    }
  }

  private static PublicationSlot slot(TransactionId transaction, InvocationId invocation,
      ByteKey root, long sequence, long baseSequence, long baseRevision, long ownerEpoch) {
    return new PublicationSlot(transaction, invocation, ownerEpoch, baseSequence, baseRevision,
        sequence, baseRevision + 1, true, root, DIGEST);
  }

  private static InvocationId id(long value) {
    return new InvocationId(new UUID(0, value));
  }

  private static TransactionId transaction(long value) {
    return new TransactionId(new UUID(0, value));
  }

  private static final class FixedControlStore implements CommitControlStore {
    private final ControlSnapshot snapshot;

    private FixedControlStore(CommitState state) {
      snapshot = new ControlSnapshot(state, new byte[] {1});
    }

    @Override
    public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.of(snapshot));
    }

    @Override
    public CompletableFuture<Boolean> initializeIfAbsent(CommitState state, RequestScope scope) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(
        ControlSnapshot observed, CommitState replacement, RequestScope scope) {
      throw new UnsupportedOperationException();
    }
  }

  private static final class FixedDecisionRepository implements CommitDecisionRepository {
    private final Optional<CommitDecision> decision;

    private FixedDecisionRepository(Optional<CommitDecision> decision) {
      this.decision = decision;
    }

    @Override
    public CompletableFuture<Optional<CommitDecision>> read(long sequence, RequestScope scope) {
      return CompletableFuture.completedFuture(decision);
    }

    @Override
    public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
        CommitDecision decision, RequestScope scope) {
      throw new UnsupportedOperationException();
    }
  }
}
