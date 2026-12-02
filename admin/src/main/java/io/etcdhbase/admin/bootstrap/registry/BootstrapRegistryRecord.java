package io.etcdhbase.admin.bootstrap.registry;

import io.etcdhbase.admin.BootstrapPlan;
import java.util.Objects;
import java.util.regex.Pattern;

/** Immutable versioned registry row; only a persisted claim result is authoritative. */
public record BootstrapRegistryRecord(
    int recordVersion,
    BootstrapTargetBinding targetBinding,
    BootstrapPlanReference plan,
    String operationId,
    BootstrapRegistryPhase phase,
    BootstrapRegistryTableContract registryTableContract,
    String authControlBindingFingerprint) {
  public static final int INITIAL_RECORD_VERSION = 1;
  public static final int METADATA_READY_RECORD_VERSION = 2;
  public static final int ACTIVE_RECORD_VERSION = 3;
  public static final int CURRENT_RECORD_VERSION = ACTIVE_RECORD_VERSION;
  public static final String FORMAT = "etcd-hbase/bootstrap-registry-record";
  private static final Pattern OPERATION_ID_FORMAT =
      Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");
  private static final Pattern BINDING_FINGERPRINT_FORMAT =
      Pattern.compile("sha256:[0-9a-f]{64}");

  /** Source-compatible constructor for the original v1 NEW/TABLES_CREATED wire record. */
  public BootstrapRegistryRecord(
      int recordVersion,
      BootstrapTargetBinding targetBinding,
      BootstrapPlanReference plan,
      String operationId,
      BootstrapRegistryPhase phase,
      BootstrapRegistryTableContract registryTableContract) {
    this(recordVersion, targetBinding, plan, operationId, phase, registryTableContract, null);
  }

  public BootstrapRegistryRecord {
    if (recordVersion != INITIAL_RECORD_VERSION
        && recordVersion != METADATA_READY_RECORD_VERSION
        && recordVersion != ACTIVE_RECORD_VERSION) {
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
    if (recordVersion == INITIAL_RECORD_VERSION) {
      if ((phase != BootstrapRegistryPhase.NEW && phase != BootstrapRegistryPhase.TABLES_CREATED)
          || authControlBindingFingerprint != null) {
        throw new IllegalArgumentException(
            "v1 bootstrap registry records cannot be METADATA_READY or ACTIVE");
      }
    } else if (recordVersion == METADATA_READY_RECORD_VERSION
        && (phase != BootstrapRegistryPhase.METADATA_READY
            || authControlBindingFingerprint == null
            || !BINDING_FINGERPRINT_FORMAT.matcher(authControlBindingFingerprint).matches())) {
      throw new IllegalArgumentException(
          "v2 bootstrap registry records require a METADATA_READY auth-control binding");
    } else if (recordVersion == ACTIVE_RECORD_VERSION
        && (phase != BootstrapRegistryPhase.ACTIVE
            || authControlBindingFingerprint == null
            || !BINDING_FINGERPRINT_FORMAT.matcher(authControlBindingFingerprint).matches())) {
      throw new IllegalArgumentException(
          "v3 bootstrap registry records require an ACTIVE auth-control binding");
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
        INITIAL_RECORD_VERSION,
        targetBinding,
        plan,
        plan.operationIdCandidate(),
        BootstrapRegistryPhase.NEW,
        BootstrapRegistryTableContract.required(),
        null);
  }

  public BootstrapRegistryKey key() {
    return BootstrapRegistryKey.forTarget(targetBinding);
  }

  /** Returns the next supported phase without changing the operation's immutable identity. */
  public BootstrapRegistryRecord markTablesCreated() {
    if (phase == BootstrapRegistryPhase.TABLES_CREATED
        || phase == BootstrapRegistryPhase.METADATA_READY
        || phase == BootstrapRegistryPhase.ACTIVE) {
      return this;
    }
    if (recordVersion != INITIAL_RECORD_VERSION || phase != BootstrapRegistryPhase.NEW) {
      throw new IllegalStateException("bootstrap registry phase cannot advance to TABLES_CREATED");
    }
    return new BootstrapRegistryRecord(
        recordVersion,
        targetBinding,
        plan,
        operationId,
        BootstrapRegistryPhase.TABLES_CREATED,
        registryTableContract,
        null);
  }

  /** Advances the exact v1 table-created row after auth-control storage has been verified. */
  public BootstrapRegistryRecord markMetadataReady(String bindingFingerprint) {
    Objects.requireNonNull(bindingFingerprint, "bindingFingerprint");
    if (phase == BootstrapRegistryPhase.METADATA_READY
        || phase == BootstrapRegistryPhase.ACTIVE) {
      if (!bindingFingerprint.equals(authControlBindingFingerprint)) {
        throw new IllegalStateException(
            "bootstrap auth-control binding differs from the persisted operation");
      }
      return this;
    }
    if (recordVersion != INITIAL_RECORD_VERSION || phase != BootstrapRegistryPhase.TABLES_CREATED) {
      throw new IllegalStateException(
          "bootstrap registry phase cannot advance to METADATA_READY");
    }
    return new BootstrapRegistryRecord(
        METADATA_READY_RECORD_VERSION,
        targetBinding,
        plan,
        operationId,
        BootstrapRegistryPhase.METADATA_READY,
        registryTableContract,
        bindingFingerprint);
  }

  /** Advances the exact METADATA_READY operation after its separate ACTIVE marker is durable. */
  public BootstrapRegistryRecord markActive() {
    if (phase == BootstrapRegistryPhase.ACTIVE) {
      return this;
    }
    if (recordVersion != METADATA_READY_RECORD_VERSION
        || phase != BootstrapRegistryPhase.METADATA_READY) {
      throw new IllegalStateException("bootstrap registry phase cannot advance to ACTIVE");
    }
    return new BootstrapRegistryRecord(
        ACTIVE_RECORD_VERSION,
        targetBinding,
        plan,
        operationId,
        BootstrapRegistryPhase.ACTIVE,
        registryTableContract,
        authControlBindingFingerprint);
  }

  @Override
  public String toString() {
    return "BootstrapRegistryRecord[recordVersion="
        + recordVersion
        + ", targetBinding="
        + targetBinding
        + ", plan=<redacted>, phase="
        + phase
        + ", authControlBindingFingerprint=<redacted>"
        + ", registryTableContract="
        + registryTableContract
        + "]";
  }
}
