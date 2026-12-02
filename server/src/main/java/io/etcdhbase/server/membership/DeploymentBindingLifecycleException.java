package io.etcdhbase.server.membership;

import java.util.Objects;

/** Stable, redacted failure categories for deployment binding lifecycle operations. */
public final class DeploymentBindingLifecycleException extends RuntimeException {
  public enum Reason {
    UNAVAILABLE,
    NOT_FOUND,
    NOT_REGISTERED,
    STALE_INCARNATION,
    ACTIVE_INCARNATION,
    IDENTITY_MISMATCH,
    EXPIRED,
    REVOCATION_IN_PROGRESS,
    REVOKED,
    STALE_FENCE,
    RETRY_LIMIT,
    OUTCOME_UNKNOWN
  }

  private final Reason reason;

  public DeploymentBindingLifecycleException(Reason reason) {
    this(reason, null);
  }

  public DeploymentBindingLifecycleException(Reason reason, Throwable cause) {
    super("deployment binding operation failed: "
        + Objects.requireNonNull(reason, "reason"), cause);
    this.reason = reason;
  }

  public Reason reason() {
    return reason;
  }
}
