package io.etcdhbase.core.commit;

import java.util.Objects;

/** Makes the final, fail-closed decision to retire an unselected invocation replay fence. */
public final class NotSelectedPreparationGcPlanner {
  public enum Action { RETAIN, RETIRE }

  public enum Reason {
    WINDOW_OPEN,
    SELECTED,
    OUTCOME_UNRESOLVED,
    OWNER_LANE_PROOF_NOT_FENCED,
    MANIFEST_ROOT_INCOMPLETE,
    PROVEN_NOT_SELECTED
  }

  public record Plan(Action action, Reason reason) {
    public Plan {
      Objects.requireNonNull(action, "action");
      Objects.requireNonNull(reason, "reason");
      if ((action == Action.RETIRE) != (reason == Reason.PROVEN_NOT_SELECTED)) {
        throw new IllegalArgumentException("only a proven not-selected invocation can be retired");
      }
    }

    public boolean mayRetire() {
      return action == Action.RETIRE;
    }
  }

  /**
   * Plans invocation-row retirement after the caller closes the query window and validates the
   * manifest root, when present. Reference completeness remains the closure executor's obligation.
   */
  public Plan plan(InvocationBinding invocation, CommitOutcomeResolver.Resolution resolution,
      boolean manifestRootComplete) {
    Objects.requireNonNull(invocation, "invocation");
    Objects.requireNonNull(resolution, "resolution");
    if (invocation.state() != InvocationBinding.State.WINDOW_CLOSED) {
      return retain(Reason.WINDOW_OPEN);
    }
    return switch (resolution.state()) {
      case SELECTED_PENDING, SELECTED_FINALIZED -> retain(Reason.SELECTED);
      case INDETERMINATE, WINDOW_CLOSED -> retain(Reason.OUTCOME_UNRESOLVED);
      case NOT_SELECTED -> planNotSelected(invocation, resolution, manifestRootComplete);
    };
  }

  private Plan planNotSelected(InvocationBinding invocation,
      CommitOutcomeResolver.Resolution resolution, boolean manifestRootComplete) {
    NotSelectedProof proof = resolution.notSelectedProof().orElseThrow(
        () -> new IllegalArgumentException("not-selected resolution has no durable proof"));
    if (!proof.proves(invocation)) {
      throw new IllegalArgumentException("not-selected proof belongs to another invocation");
    }
    if (!proof.authorizesGcRetirement()) return retain(Reason.OWNER_LANE_PROOF_NOT_FENCED);
    if (invocation.manifestRoot().isPresent() && !manifestRootComplete) {
      return retain(Reason.MANIFEST_ROOT_INCOMPLETE);
    }
    return new Plan(Action.RETIRE, Reason.PROVEN_NOT_SELECTED);
  }

  private static Plan retain(Reason reason) {
    return new Plan(Action.RETAIN, reason);
  }
}
