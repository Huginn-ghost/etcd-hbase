package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.await;

import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration.RecordCategory;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.TableGroupIdentityService;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.storage.HBaseAuthControlInitializer;
import io.etcdhbase.hbase.storage.HBaseAuthSessionStore;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Verifies durable table-group and auth-control evidence before ACTIVE publication. */
final class BootstrapActivationVerifier {
  private static final Duration BOOTSTRAP_TIMEOUT = Duration.ofMinutes(2);

  private BootstrapActivationVerifier() {}

  static Readiness verify(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      BootstrapTargetBinding target,
      BootstrapRegistryRecord operation,
      BootstrapAuthControlContext authControlContext,
      RequestScope scope)
      throws Exception {
    String expectedAuthControlFingerprint = authControlContext.authControlBindingFingerprint();
    if (!expectedAuthControlFingerprint.equals(operation.authControlBindingFingerprint())) {
      throw new IllegalStateException(
          "bootstrap auth-control binding differs from the METADATA_READY operation");
    }

    BootstrapBusinessMetadata.verifyBinding(
        plan,
        authControlContext.managementIdentity(),
        authControlContext.managementConnections(),
        scope);
    TableEvidence tableEvidence = readTableEvidence(plan, authControlContext, scope);

    HBaseSystemRecordStore records = await(
        HBaseSystemRecordStore.open(
            authControlContext.managementConnections(),
            authControlContext.managementIdentity(),
            plan.system(),
            scope),
        BOOTSTRAP_TIMEOUT);
    HBaseCommitControlStore control = await(
        HBaseCommitControlStore.open(
            authControlContext.managementConnections(),
            authControlContext.managementIdentity(),
            plan.system(),
            scope),
        BOOTSTRAP_TIMEOUT);
    ControlSnapshot controlState = await(control.read(scope), BOOTSTRAP_TIMEOUT)
        .orElseThrow(() -> new IllegalStateException(
            "bootstrap control state is missing before activation"));
    BootstrapRuntimeAdmission.requireActivationReady(
        plan,
        pinConfiguration,
        input,
        target,
        operation,
        Optional.ofNullable(tableEvidence.backendClusterId()).filter(value -> !value.isBlank()),
        Map.copyOf(tableEvidence.descriptors()),
        controlState);

    long clusterId = await(
        new TableGroupIdentityService(records).readExisting(scope), BOOTSTRAP_TIMEOUT);
    verifyPinBoundaries(plan, pinConfiguration, records, control, controlState, scope);
    verifyAuthControl(authControlContext, scope);
    return new Readiness(records, clusterId);
  }

  private static TableEvidence readTableEvidence(
      M3TableGroupPlan plan, BootstrapAuthControlContext authControlContext, RequestScope scope)
      throws Exception {
    HBaseRequestContext request = new HBaseRequestContext(scope);
    AsyncConnection connection = await(
        request.borrowConnection(
            authControlContext.managementConnections(), authControlContext.managementIdentity()),
        BOOTSTRAP_TIMEOUT);
    AsyncAdmin admin = connection.getAdmin();
    Map<TableName, TableDescriptor> descriptors = new LinkedHashMap<>();
    for (var table : plan.source().tables()) {
      TableName name = TableName.valueOf(plan.source().namespace(), table.tableName());
      TableDescriptor descriptor = await(
          request.execute(() -> admin.getDescriptor(name)), BOOTSTRAP_TIMEOUT);
      descriptors.put(name, descriptor);
    }
    ClusterMetrics metrics = await(
        request.execute(() -> admin.getClusterMetrics(
            EnumSet.of(ClusterMetrics.Option.CLUSTER_ID))),
        BOOTSTRAP_TIMEOUT);
    return new TableEvidence(descriptors, metrics.getClusterId());
  }

  private static void verifyPinBoundaries(
      M3TableGroupPlan plan, SnapshotPinConfiguration pinConfiguration,
      HBaseSystemRecordStore records, HBaseCommitControlStore control,
      ControlSnapshot controlState, RequestScope scope) throws Exception {
    await(
        SnapshotPinManager.openSealed(records, pinConfiguration, Clock.systemUTC(), scope)
            .thenCompose(manager -> manager.readBoundary(scope)),
        BOOTSTRAP_TIMEOUT);
    boolean eventPinsRequired = control.supportsEventRevisionIndex()
        || plan.source().tables().stream()
            .anyMatch(table -> table.recordCategories().contains(RecordCategory.EVENT));
    if (eventPinsRequired) {
      EventHistoryPinManager eventPins = controlState.state().eventRegistryNamespace().isPresent()
          ? await(EventHistoryPinManager.openSelected(
              records, control, pinConfiguration, Clock.systemUTC(), scope), BOOTSTRAP_TIMEOUT)
          : await(EventHistoryPinManager.openSealed(
              records, pinConfiguration, Clock.systemUTC(), scope), BOOTSTRAP_TIMEOUT);
      await(eventPins.readBoundary(scope), BOOTSTRAP_TIMEOUT);
    }

  }

  private static void verifyAuthControl(
      BootstrapAuthControlContext authControlContext, RequestScope scope) throws Exception {
    await(HBaseAuthControlInitializer.verifyExistingBinding(
        authControlContext.authControlAdministratorConnections(),
        authControlContext.authControlAdministratorIdentity(),
        authControlContext.binding(),
        scope), BOOTSTRAP_TIMEOUT);
    HBaseAuthSessionStore authStore = await(HBaseAuthSessionStore.open(
        authControlContext.authControlConnections(),
        authControlContext.authControlIdentity(),
        authControlContext.binding(),
        scope), BOOTSTRAP_TIMEOUT);
    await(authStore.readRegistry(scope).toCompletableFuture(), BOOTSTRAP_TIMEOUT);
  }

  private record TableEvidence(Map<TableName, TableDescriptor> descriptors, String backendClusterId) {}

  record Readiness(HBaseSystemRecordStore records, long clusterId) {
    Readiness {
      Objects.requireNonNull(records, "records");
      if (clusterId == 0) {
        throw new IllegalArgumentException("table-group cluster ID must not be zero");
      }
    }
  }
}
