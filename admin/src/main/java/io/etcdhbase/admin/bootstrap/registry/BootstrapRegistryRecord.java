package io.etcdhbase.admin.bootstrap.registry;

import io.etcdhbase.admin.BootstrapPlan;
import java.util.Objects;
import java.util.regex.Pattern;

/** Immutable version-1 registry row; only a persisted claim result is authoritative. */
public record BootstrapRegistryRecord(
    int recordVersion,
    BootstrapTargetBinding targetBinding,
    BootstrapPlanReference plan,
    String operationId,
    BootstrapRegistryPhase phase,
    BootstrapRegistryTableContract registryTableContract) {
  public static final int CURRENT_RECORD_VERSION = 1;
  public static final String FORMAT = "etcd-hbase/bootstrap-registry-record";
  private static final Pattern OPERATION_ID_FORMAT =
      Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");

  public BootstrapRegistryRecord {
    if (recordVersion != CURRENT_RECORD_VERSION) {
      throw new IllegalArgumentException("unsupported bootstrap registry record version");
    }
    Objects.requireNonNull(targetBinding, "targetBinding");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(operationId, "operationId");
    if (!OPERATION_ID_FORMAT.matcher(operationId).matches()) {
      throw new IllegalArgumentException("bootstrap operation identifier format is invalid");
    }
    Objects.requireNonNull(phase, "phase");
    if (!BootstrapRegistryTableContract.required().equals(registryTableContract)) {
      throw new IllegalArgumentException("bootstrap registry table contract is invalid");
    }
    plan.requireMatches(targetBinding);
  }

  public static BootstrapRegistryRecord newRegistration(
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding targetBinding,
      BootstrapPlan plan) {
    return newRegistration(configuration, targetBinding, BootstrapPlanReference.from(plan));
  }

  /** Builds a proposed NEW row; its operation ID is authoritative only after a successful claim. */
  public static BootstrapRegistryRecord newRegistration(
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding targetBinding,
      BootstrapPlanReference plan) {
    Objects.requireNonNull(configuration, "configuration");
    Objects.requireNonNull(plan, "plan");
    configuration.requireDedicatedFrom(targetBinding);
    return new BootstrapRegistryRecord(
        CURRENT_RECORD_VERSION,
        targetBinding,
        plan,
        plan.operationIdCandidate(),
        BootstrapRegistryPhase.NEW,
        BootstrapRegistryTableContract.required());
  }

  public BootstrapRegistryKey key() {
    return BootstrapRegistryKey.forTarget(targetBinding);
  }

  /** Returns the next supported phase without changing the operation's immutable identity. */
  public BootstrapRegistryRecord markTablesCreated() {
    if (phase == BootstrapRegistryPhase.TABLES_CREATED) {
      return this;
    }
    if (phase != BootstrapRegistryPhase.NEW) {
      throw new IllegalStateException("bootstrap registry phase cannot advance to TABLES_CREATED");
    }
    return new BootstrapRegistryRecord(
        recordVersion,
        targetBinding,
        plan,
        operationId,
        BootstrapRegistryPhase.TABLES_CREATED,
        registryTableContract);
  }

  @Override
  public String toString() {
    return "BootstrapRegistryRecord[recordVersion="
        + recordVersion
        + ", targetBinding="
        + targetBinding
        + ", plan=<redacted>, phase="
        + phase
        + ", registryTableContract="
        + registryTableContract
        + "]";
  }
}
