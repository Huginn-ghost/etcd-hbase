package io.etcdhbase.core.maintenance;

import java.io.IOException;
import java.util.Optional;

/** Durable, single-row CAS boundary for one generation rebuild operation. */
public interface GenerationRebuildProgressStore {
  /** Loads with a strong read and rejects a stored record bound to another plan or source cut. */
  Optional<GenerationRebuildProgress> load(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) throws IOException;

  /** Loads a strongly read, canonical restore root bound to the same durable import operation. */
  Optional<RestoreRoot> loadRoot(GenerationRebuildPlan plan,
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
   * Replacements at DATA_IMPORTED or TARGET_VERIFIED must also match an already durable restore
   * root before the stage can be persisted.
   */
  boolean compareAndSet(GenerationRebuildProgress expected,
      GenerationRebuildProgress replacement) throws IOException;

  /**
   * Persists one immutable restore root after all planned import streams are complete and the root
   * carries the exact page checkpoints in the durable progress state. Returns true only when the
   * exact requested root is durable, including after an uncertain acknowledgement; returns false
   * when another root already owns this operation ID.
   */
  boolean createRootIfAbsent(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      RestoreRoot root) throws IOException;
}
