package io.etcdhbase.admin;

import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Read-only J55 admission checks shared by activation and runtime startup. */
public final class BootstrapRuntimeAdmission {
  private BootstrapRuntimeAdmission() {}

  /**
   * Returns the configured target key needed to read an ACTIVE marker, derived from the system
   * descriptor's persisted generation. A partially marked or unparseable binding fails closed.
   */
  public static Optional<BootstrapTargetBinding> targetForActiveMarker(
      M3TableGroupPlan plan, Map<TableName, TableDescriptor> descriptors) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(descriptors, "descriptors");
    if (!BootstrapTableGroupCompatibilityEvaluator.hasBootstrapMarkers(plan, descriptors)) {
      return Optional.empty();
    }
    TableDescriptor system = descriptors.get(plan.system().table());
    if (system == null) {
      throw new IllegalStateException("bootstrap system descriptor is missing");
    }
    String encodedGeneration = system.getValue(BootstrapDescriptorAttributes.GENERATION);
    if (encodedGeneration == null || encodedGeneration.isBlank()) {
      throw new IllegalStateException("bootstrap generation is missing from the system descriptor");
    }
    long generation;
    try {
      generation = Long.parseLong(encodedGeneration);
    } catch (NumberFormatException invalid) {
      throw new IllegalStateException("bootstrap generation is invalid", invalid);
    }
    if (generation < 1 || !Long.toString(generation).equals(encodedGeneration)) {
      throw new IllegalStateException("bootstrap generation is invalid");
    }
    var source = plan.source();
    return Optional.of(new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), generation));
  }

  /** Validates the metadata-ready operation before its ACTIVE marker is published. */
  public static void requireActivationReady(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pins,
      BootstrapPlanInput input,
      BootstrapTargetBinding target,
      BootstrapRegistryRecord operation,
      Optional<String> backendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      ControlSnapshot controlState) {
    Objects.requireNonNull(input, "input");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(operation, "operation");
    if (!isMetadataReadyOrActive(operation)) {
      throw new IllegalStateException("bootstrap registration is not METADATA_READY");
    }
    BootstrapPlan bootstrapPlan = BootstrapPlan.create(plan, pins, input);
    BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluation =
        evaluateBootstrapOperation(
            plan, bootstrapPlan, target, operation, backendClusterId, descriptors, controlState);
    requireWritable(evaluation, "bootstrap metadata is not write compatible");
  }

  /**
   * Requires ACTIVE for any table group with bootstrap descriptor markers. Unmarked groups use
   * the existing explicitly selected M3 format only after its physical and persisted identity
   * checks have passed.
   */
  public static void requireRuntimeAdmission(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pins,
      Optional<String> backendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      Optional<BootstrapRegistryRecord> activeMarker,
      Optional<ControlSnapshot> controlState,
      Optional<String> authControlBindingFingerprint,
      long persistedClusterId) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(pins, "pins");
    Objects.requireNonNull(backendClusterId, "backendClusterId");
    Objects.requireNonNull(descriptors, "descriptors");
    Objects.requireNonNull(activeMarker, "activeMarker");
    Objects.requireNonNull(controlState, "controlState");
    Objects.requireNonNull(authControlBindingFingerprint, "authControlBindingFingerprint");
    if (persistedClusterId == 0) {
      throw new IllegalStateException("table-group persistent identity is missing");
    }
    ControlSnapshot control = controlState.orElseThrow(
        () -> new IllegalStateException("table-group control state is not initialized"));

    Optional<BootstrapTargetBinding> descriptorTarget = targetForActiveMarker(plan, descriptors);
    if (descriptorTarget.isEmpty()) {
      if (activeMarker.isPresent()) {
        throw new IllegalStateException(
            "bootstrap ACTIVE marker has no matching descriptor binding");
      }
      requireLegacyCompatibility(plan, pins, backendClusterId, descriptors, control);
      return;
    }

    BootstrapRegistryRecord active = activeMarker.orElseThrow(
        () -> new IllegalStateException("bootstrap ACTIVE marker is missing"));
    if (active.phase() != BootstrapRegistryPhase.ACTIVE
        || active.recordVersion() != BootstrapRegistryRecord.ACTIVE_RECORD_VERSION
        || !descriptorTarget.orElseThrow().equals(active.targetBinding())) {
      throw new IllegalStateException("bootstrap ACTIVE marker does not match the table group");
    }
    if (authControlBindingFingerprint.isEmpty()
        || !active.authControlBindingFingerprint().equals(authControlBindingFingerprint.orElseThrow())) {
      throw new IllegalStateException("bootstrap ACTIVE auth-control binding differs or is missing");
    }
    var source = plan.source();
    BootstrapPlan bootstrapPlan = BootstrapPlan.create(
        plan,
        pins,
        new BootstrapPlanInput(
            BootstrapPlanInput.CURRENT_SCHEMA_VERSION,
            "runtime-admission",
            active.targetBinding().generation()));
    BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluation =
        evaluateBootstrapOperation(
            plan,
            bootstrapPlan,
            new BootstrapTargetBinding(
                source.hbaseProfile().id(), source.namespace(), source.tableGroupId(),
                active.targetBinding().generation()),
            active,
            backendClusterId,
            descriptors,
            control);
    requireWritable(evaluation, "bootstrap ACTIVE admission is not write compatible");
  }

  private static void requireLegacyCompatibility(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pins,
      Optional<String> backendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      ControlSnapshot control) {
    var source = plan.source();
    BootstrapPlan legacyPlan = BootstrapPlan.create(
        plan,
        pins,
        new BootstrapPlanInput(
            BootstrapPlanInput.CURRENT_SCHEMA_VERSION, "legacy-runtime", 1));
    var legacyTarget = new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), 1);
    BootstrapTableGroupCompatibilityEvaluator.Evaluation metadata =
        BootstrapTableGroupCompatibilityEvaluator.evaluate(
            plan,
            legacyPlan,
            legacyTarget,
            backendClusterId,
            descriptors,
            BootstrapTableGroupCompatibilityEvaluator.Evidence.notRead(),
            BootstrapTableGroupCompatibilityEvaluator.Evidence.present(control));
    if (metadata.readCompatibility()
            != BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE
        || !metadata.reasons().equals(
            List.of(BootstrapFormatDescriptorEvaluator.Reason.LEGACY_FORMAT_READ_ONLY))) {
      throw new IllegalStateException(
          "legacy M3 format admission failed: " + metadata.reasons());
    }
  }

  private static BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluateBootstrapOperation(
      M3TableGroupPlan plan,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target,
      BootstrapRegistryRecord operation,
      Optional<String> backendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      ControlSnapshot controlState) {
    return BootstrapTableGroupCompatibilityEvaluator.evaluate(
        plan,
        bootstrapPlan,
        target,
        backendClusterId,
        descriptors,
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(operation),
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(controlState));
  }

  private static boolean isMetadataReadyOrActive(BootstrapRegistryRecord operation) {
    return (operation.phase() == BootstrapRegistryPhase.METADATA_READY
            && operation.recordVersion() == BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION)
        || (operation.phase() == BootstrapRegistryPhase.ACTIVE
            && operation.recordVersion() == BootstrapRegistryRecord.ACTIVE_RECORD_VERSION);
  }

  private static void requireWritable(
      BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluation, String message) {
    if (evaluation.writeCompatibility()
        != BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE) {
      throw new IllegalStateException(message + ": " + evaluation.reasons());
    }
  }
}
