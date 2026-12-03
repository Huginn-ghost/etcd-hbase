package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.await;

import io.etcdhbase.admin.config.InitializationConfiguration.RecordCategory;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.TableGroupIdentityService;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.Optional;

/** Installs or verifies business metadata without resetting an existing table group. */
final class BootstrapBusinessMetadata {
  private static final Duration BOOTSTRAP_TIMEOUT = Duration.ofMinutes(2);

  private BootstrapBusinessMetadata() {}

  static void verifyBinding(
      M3TableGroupPlan plan,
      AuthorizedBackendIdentity identity,
      HBaseConnectionFactory connections,
      RequestScope scope)
      throws Exception {
    await(HBaseMaterializationStore.openForTableGroup(
        connections, identity, plan.system(), plan.primary(), plan.current(), scope),
        BOOTSTRAP_TIMEOUT);
  }

  static long initialize(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      AuthorizedBackendIdentity identity,
      HBaseConnectionFactory connections,
      RequestScope scope)
      throws Exception {
    HBaseSystemRecordStore records = await(
        HBaseSystemRecordStore.open(connections, identity, plan.system(), scope), BOOTSTRAP_TIMEOUT);
    HBaseCommitControlStore control = await(
        HBaseCommitControlStore.open(connections, identity, plan.system(), scope), BOOTSTRAP_TIMEOUT);
    Optional<ControlSnapshot> existingControl = await(control.read(scope), BOOTSTRAP_TIMEOUT);
    existingControl.ifPresent(snapshot -> requireExistingControlStateMatchesPlan(
        plan, control, snapshot.state()));

    await(SnapshotPinManager.initializeFresh(records, pinConfiguration, scope), BOOTSTRAP_TIMEOUT);
    initializeEventPinsIfRequired(
        plan, records, control, existingControl, pinConfiguration, scope);

    TableGroupIdentityService identities = new TableGroupIdentityService(records);
    long clusterId = await(identities.initialize(scope), BOOTSTRAP_TIMEOUT);
    long readBackClusterId = await(identities.readExisting(scope), BOOTSTRAP_TIMEOUT);
    if (clusterId != readBackClusterId) {
      throw new IllegalStateException("cluster ID changed during bootstrap readback");
    }

    CommitState initial = initialBootstrapControlState(plan, control);
    initializeControlState(control, initial, existingControl, plan, scope);
    return clusterId;
  }

  static void verifyUnchanged(
      M3TableGroupPlan plan, SnapshotPinConfiguration pinConfiguration,
      AuthorizedBackendIdentity identity, HBaseConnectionFactory connections,
      RequestScope scope, long expectedClusterId) throws Exception {
    verifyBinding(plan, identity, connections, scope);
    long verifiedClusterId = initialize(plan, pinConfiguration, identity, connections, scope);
    if (verifiedClusterId != expectedClusterId) {
      throw new IllegalStateException("cluster ID changed during bootstrap metadata verification");
    }
  }

  private static void initializeEventPinsIfRequired(
      M3TableGroupPlan plan,
      HBaseSystemRecordStore records,
      HBaseCommitControlStore control,
      Optional<ControlSnapshot> existingControl,
      SnapshotPinConfiguration pinConfiguration,
      RequestScope scope)
      throws Exception {
    boolean eventRegistrySelected = existingControl
        .flatMap(snapshot -> snapshot.state().eventRegistryNamespace())
        .isPresent();
    if (eventRegistrySelected) {
      await(EventHistoryPinManager.openSelected(
          records, control, pinConfiguration, Clock.systemUTC(), scope), BOOTSTRAP_TIMEOUT);
      return;
    }

    boolean eventPinsRequired = control.supportsEventRevisionIndex()
        || plan.source().tables().stream()
            .anyMatch(table -> table.recordCategories().contains(RecordCategory.EVENT));
    if (eventPinsRequired) {
      await(EventHistoryPinManager.initializeFresh(
          records, pinConfiguration, Clock.systemUTC(), scope), BOOTSTRAP_TIMEOUT);
    }
  }

  private static CommitState initialBootstrapControlState(
      M3TableGroupPlan plan, HBaseCommitControlStore control) {
    int format = control.supportsEventRevisionIndex() ? CommitState.EVENT_INDEX_FORMAT_VERSION
        : control.supportsLeaseExpiryCheckpoints() ? CommitState.LEASE_EXPIRY_FORMAT_VERSION
        : control.supportsLeaseBindings() ? CommitState.LEASE_BINDING_FORMAT_VERSION
        : control.supportsAuxiliary() ? CommitState.AUXILIARY_FORMAT_VERSION
        : CommitState.FORMAT_VERSION;
    return CommitState.restore(
        format,
        plan.system().profileFingerprint(),
        Optional.empty(),
        0,
        0,
        1,
        0,
        1,
        0,
        1,
        Optional.empty(),
        0,
        Optional.empty(),
        Optional.empty(),
        0);
  }

  private static CommitState initializeControlState(
      HBaseCommitControlStore control,
      CommitState initial,
      Optional<ControlSnapshot> previouslyObserved,
      M3TableGroupPlan plan,
      RequestScope scope)
      throws Exception {
    if (previouslyObserved.isPresent()) {
      ControlSnapshot latest = await(control.read(scope), BOOTSTRAP_TIMEOUT).orElseThrow(
          () -> new IllegalStateException("control row disappeared during bootstrap"));
      requireExistingControlStateMatchesPlan(plan, control, latest.state());
      return latest.state();
    }

    ControlInitializationAttempt attempt = tryInitializeControl(control, initial, scope);
    Optional<ControlSnapshot> readback = readControlAfterAttempt(control, scope, attempt.failure());
    return resolveControlInitialization(plan, control, initial, attempt, readback);
  }

  private static ControlInitializationAttempt tryInitializeControl(
      HBaseCommitControlStore control, CommitState initial, RequestScope scope) throws Exception {
    try {
      return new ControlInitializationAttempt(
          await(control.initializeIfAbsent(initial, scope), BOOTSTRAP_TIMEOUT), null);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw interrupted;
    } catch (Exception failure) {
      return new ControlInitializationAttempt(null, failure);
    }
  }

  private static Optional<ControlSnapshot> readControlAfterAttempt(
      HBaseCommitControlStore control, RequestScope scope, Exception initializeFailure)
      throws Exception {
    try {
      return await(control.read(scope), BOOTSTRAP_TIMEOUT);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      if (initializeFailure != null) interrupted.addSuppressed(initializeFailure);
      throw interrupted;
    } catch (Exception readFailure) {
      if (initializeFailure != null && initializeFailure != readFailure) {
        readFailure.addSuppressed(initializeFailure);
      }
      throw readFailure;
    }
  }

  private static CommitState resolveControlInitialization(
      M3TableGroupPlan plan, HBaseCommitControlStore control, CommitState initial,
      ControlInitializationAttempt attempt, Optional<ControlSnapshot> readback) throws Exception {
    Exception initializeFailure = attempt.failure();
    if (readback.isEmpty()) {
      if (initializeFailure != null) throw initializeFailure;
      throw new IllegalStateException("control row is missing after bootstrap initialization");
    }
    ControlSnapshot observed = readback.orElseThrow();
    boolean exactInitialValue = Arrays.equals(
        CommitControlMessages.encode(initial), observed.comparisonToken());
    if (initializeFailure != null) {
      if (exactInitialValue) return observed.state();
      throw initializeFailure;
    }
    if (attempt.created() == null) {
      throw new IllegalStateException("control initializer returned no result");
    }
    if (attempt.created()) {
      if (!exactInitialValue) {
        throw new IllegalStateException("new control row differs from the exact initial state");
      }
      return observed.state();
    }

    requireExistingControlStateMatchesPlan(plan, control, observed.state());
    return observed.state();
  }

  private record ControlInitializationAttempt(Boolean created, Exception failure) {}

  private static void requireExistingControlStateMatchesPlan(
      M3TableGroupPlan plan, HBaseCommitControlStore control, CommitState state) {
    if (!plan.system().profileFingerprint().equals(state.profileFingerprint())
        || state.supportsAuxiliaryRecords() != control.supportsAuxiliary()
        || state.supportsLeaseBindings() != control.supportsLeaseBindings()
        || state.supportsLeaseExpiryCheckpoints() != control.supportsLeaseExpiryCheckpoints()
        || state.supportsEventRevisionIndex() != control.supportsEventRevisionIndex()) {
      throw new IllegalStateException(
          "existing control state conflicts with the declared table capabilities");
    }
  }

}
