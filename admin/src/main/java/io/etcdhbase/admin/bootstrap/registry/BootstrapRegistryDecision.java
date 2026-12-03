package io.etcdhbase.admin.bootstrap.registry;

import java.util.Objects;
import java.util.Optional;

/** Compares a proposal with a stored row without treating the proposal ID as authoritative. */
public enum BootstrapRegistryDecision {
  NEW,
  REUSE_EXISTING,
  CONFLICT;

  public static BootstrapRegistryDecision classify(
      Optional<BootstrapRegistryRecord> existing, BootstrapRegistryRecord requested) {
    Objects.requireNonNull(existing, "existing");
    Objects.requireNonNull(requested, "requested");
    if (existing.isEmpty()) {
      return NEW;
    }

    BootstrapRegistryRecord stored = existing.orElseThrow();
    if (requested.recordVersion() != BootstrapRegistryRecord.INITIAL_RECORD_VERSION
        || requested.phase() != BootstrapRegistryPhase.NEW
        || !stored.targetBinding().equals(requested.targetBinding())
        || !stored.registryTableContract().equals(requested.registryTableContract())) {
      return CONFLICT;
    }
    return stored.plan().equals(requested.plan())
        ? REUSE_EXISTING
        : CONFLICT;
  }
}
