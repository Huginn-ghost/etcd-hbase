package io.etcdhbase.admin.bootstrap.registry;

/** Monotone phases persisted by the J55 bootstrap operation. */
public enum BootstrapRegistryPhase {
  NEW,
  TABLES_CREATED,
  METADATA_READY,
  ACTIVE
}
