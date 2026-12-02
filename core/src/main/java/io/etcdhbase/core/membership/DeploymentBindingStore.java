package io.etcdhbase.core.membership;

import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

/** Strong-read, exact-record CAS port for durable deployment bindings. */
public interface DeploymentBindingStore {
  /**
   * Reads the current value, including expired bindings and revocation phases.
   *
   * <p>Missing and malformed stored values must not be projected as an absent binding. Reads after
   * a completed write must be strongly consistent.
   */
  CompletionStage<Optional<DeploymentBinding>> read(
      DeploymentBinding.Key key, RequestScope scope);

  /**
   * Atomically replaces the exact observed value; an empty expected value means the key is absent.
   *
   * <p>Implementations persist records in the dedicated type-36 domain. A synchronous exception
   * means validation or setup failed before submission. An exceptional completion is ambiguous
   * only when it is a {@code BackendFailure} categorized as unavailable, timeout, cancelled, or
   * unknown; callers resolve it using an exact strong readback. Other failures are definitive.
   */
  CompletionStage<Boolean> compareAndSet(
      DeploymentBinding.Key key,
      Optional<DeploymentBinding> expected,
      DeploymentBinding replacement,
      RequestScope scope);
}
