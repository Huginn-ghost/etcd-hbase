package io.etcdhbase.core.maintenance;

import java.io.IOException;
import java.util.Optional;

/** Durable, single-row CAS boundary for one generation rebuild operation. */
public interface GenerationRebuildProgressStore {
  /** Loads with a strong read and rejects a stored record bound to another plan or source cut. */
  Optional<GenerationRebuildProgress> load(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) throws IOException;

  /**
   * Creates the initial state, or returns true if that exact state is already durable. Returns
   * false for a conflicting operation ID. An uncertain acknowledgement must be resolved by a
   * strong read of the operation row; implementations throw if the desired state is not confirmed.
   */
  boolean createIfAbsent(GenerationRebuildProgress initial) throws IOException;

  /**
   * Atomically replaces the exact expected state with its direct successor. Returns false when a
   * different state is observed. After an uncertain acknowledgement, implementations must read
   * strongly and return true only when the exact replacement is durable; otherwise they throw.
   */
  boolean compareAndSet(GenerationRebuildProgress expected,
      GenerationRebuildProgress replacement) throws IOException;
}
