package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.await;

import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryKey;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import java.time.Duration;
import java.util.Optional;

/** Publishes the durable marker before advancing the matching registry operation. */
final class BootstrapActivationPublisher {
  private static final Duration BOOTSTRAP_TIMEOUT = Duration.ofMinutes(2);

  private BootstrapActivationPublisher() {}

  static BootstrapRegistryRecord publishOrValidate(
      HBaseBootstrapRegistryStore registry, HBaseSystemRecordStore records,
      BootstrapTargetBinding target, BootstrapRegistryKey registryKey,
      BootstrapRegistryRecord latest, RequestScope scope) throws Exception {
    Optional<BootstrapRegistryRecord> marker = await(
        BootstrapActivationStore.read(records, target, scope), BOOTSTRAP_TIMEOUT);
    if (latest.phase() == BootstrapRegistryPhase.ACTIVE) {
      if (marker.isEmpty() || !latest.equals(marker.orElseThrow())) {
        throw new IllegalStateException(
            "ACTIVE bootstrap registration has no exact durable activation marker");
      }
      return latest;
    }

    BootstrapRegistryRecord expectedActive = latest.markActive();
    if (marker.isPresent() && !expectedActive.equals(marker.orElseThrow())) {
      throw new IllegalStateException(
          "bootstrap ACTIVE marker conflicts with the registered operation");
    }
    if (marker.isEmpty()) {
      await(BootstrapActivationStore.publish(records, expectedActive, scope), BOOTSTRAP_TIMEOUT);
    }

    Optional<BootstrapRegistryRecord> markerReadback = await(
        BootstrapActivationStore.read(records, target, scope), BOOTSTRAP_TIMEOUT);
    if (markerReadback.isEmpty() || !expectedActive.equals(markerReadback.orElseThrow())) {
      throw new IllegalStateException(
          "bootstrap ACTIVE marker did not strongly read back as the exact operation");
    }
    return advanceRegistryAfterActiveMarker(
        registry, records, target, registryKey, latest, expectedActive, scope);
  }

  private static BootstrapRegistryRecord advanceRegistryAfterActiveMarker(
      HBaseBootstrapRegistryStore registry,
      HBaseSystemRecordStore records,
      BootstrapTargetBinding target,
      BootstrapRegistryKey registryKey,
      BootstrapRegistryRecord metadataReady,
      BootstrapRegistryRecord expectedActive,
      RequestScope scope)
      throws Exception {
    try {
      BootstrapRegistryRecord active = registry.markActive(metadataReady);
      if (!expectedActive.equals(active)) {
        throw new IllegalStateException(
            "bootstrap registry advanced to a different ACTIVE operation");
      }
      return active;
    } catch (Exception advancementFailure) {
      return repairRegistryAfterActiveMarker(
          registry, records, target, registryKey, expectedActive, scope, advancementFailure);
    }
  }

  private static BootstrapRegistryRecord repairRegistryAfterActiveMarker(
      HBaseBootstrapRegistryStore registry,
      HBaseSystemRecordStore records,
      BootstrapTargetBinding target,
      BootstrapRegistryKey registryKey,
      BootstrapRegistryRecord expectedActive,
      RequestScope scope,
      Exception advancementFailure)
      throws Exception {
    requireMarkerForRepair(records, target, expectedActive, scope, advancementFailure);
    BootstrapRegistryRecord current = readRegistryForRepair(registry, registryKey, advancementFailure);
    if (expectedActive.equals(current)) {
      return current;
    }
    if (current.recordVersion() != BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION
        || current.phase() != BootstrapRegistryPhase.METADATA_READY
        || !current.markActive().equals(expectedActive)) {
      advancementFailure.addSuppressed(new IllegalStateException(
          "bootstrap registry phase no longer matches the exact ACTIVE repair operation"));
      throw advancementFailure;
    }
    return retryRegistryAdvance(registry, registryKey, current, expectedActive, advancementFailure);
  }

  private static void requireMarkerForRepair(
      HBaseSystemRecordStore records, BootstrapTargetBinding target,
      BootstrapRegistryRecord expectedActive, RequestScope scope, Exception advancementFailure)
      throws Exception {
    try {
      Optional<BootstrapRegistryRecord> marker = await(
          BootstrapActivationStore.read(records, target, scope), BOOTSTRAP_TIMEOUT);
      if (marker.isEmpty() || !expectedActive.equals(marker.orElseThrow())) {
        throw new IllegalStateException(
            "bootstrap ACTIVE marker changed before registry repair");
      }
    } catch (Exception markerReadFailure) {
      if (markerReadFailure != advancementFailure) {
        advancementFailure.addSuppressed(markerReadFailure);
      }
      throw advancementFailure;
    }
  }

  private static BootstrapRegistryRecord readRegistryForRepair(
      HBaseBootstrapRegistryStore registry, BootstrapRegistryKey registryKey,
      Exception advancementFailure) throws Exception {
    try {
      return registry.read(registryKey).orElseThrow(
          () -> new IllegalStateException("bootstrap registration is missing during ACTIVE repair"));
    } catch (Exception registryReadFailure) {
      if (registryReadFailure != advancementFailure) {
        advancementFailure.addSuppressed(registryReadFailure);
      }
      throw advancementFailure;
    }
  }

  private static BootstrapRegistryRecord retryRegistryAdvance(
      HBaseBootstrapRegistryStore registry, BootstrapRegistryKey registryKey,
      BootstrapRegistryRecord current, BootstrapRegistryRecord expectedActive,
      Exception advancementFailure) throws Exception {
    try {
      BootstrapRegistryRecord repaired = registry.markActive(current);
      if (expectedActive.equals(repaired)) {
        return repaired;
      }
      throw new IllegalStateException(
          "bootstrap registry repair returned a different ACTIVE operation");
    } catch (Exception retryFailure) {
      if (retryFailure != advancementFailure) {
        advancementFailure.addSuppressed(retryFailure);
      }
      return readAfterFailedRetry(registry, registryKey, expectedActive, advancementFailure);
    }
  }

  private static BootstrapRegistryRecord readAfterFailedRetry(
      HBaseBootstrapRegistryStore registry, BootstrapRegistryKey registryKey,
      BootstrapRegistryRecord expectedActive, Exception advancementFailure) throws Exception {
    try {
      BootstrapRegistryRecord readback = registry.read(registryKey)
          .orElseThrow(() -> new IllegalStateException(
              "bootstrap registration is missing after ACTIVE repair"));
      if (expectedActive.equals(readback)) {
        return readback;
      }
    } catch (Exception finalReadFailure) {
      if (finalReadFailure != advancementFailure) {
        advancementFailure.addSuppressed(finalReadFailure);
      }
    }
    throw advancementFailure;
  }
}
