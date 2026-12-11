package io.etcdhbase.server.commit;

import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.BootstrapRuntimeAdmission;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.backup.BackupClosureVerifier;
import io.etcdhbase.admin.backup.BackupConsistentCutCoordinator;
import io.etcdhbase.admin.backup.BackupMaintenanceOperationStore;
import io.etcdhbase.core.commit.CommitFinalizationService;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.AuxiliaryMaterializationStore;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventIndexBackfillMaterializer;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.InvocationResultResolver;
import io.etcdhbase.core.commit.ManifestCatalog;
import io.etcdhbase.core.commit.ReadViewService;
import io.etcdhbase.core.commit.ResultCatalog;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.SystemRecordAuxiliaryMaterializationStore;
import io.etcdhbase.core.commit.TableGroupIdentityService;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarmService;
import io.etcdhbase.core.membership.MaintenanceAlarmWriter;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseEventRevisionIndexRepository;
import io.etcdhbase.hbase.storage.HBaseCommitDecisionRepository;
import io.etcdhbase.hbase.storage.HBaseInvocationRepository;
import io.etcdhbase.hbase.storage.HBaseManifestRepository;
import io.etcdhbase.hbase.storage.HBaseMaintenanceAlarmStore;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseResultRepository;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.EnumSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Opens the established HBase components of one table group without creating or adopting tables. */
public final class TableGroupStores {
  private final HBaseSystemRecordStore records;
  private final HBaseCommitControlStore control;
  private final HBaseInvocationRepository invocations;
  private final HBaseManifestRepository manifestRepository;
  private final ManifestCatalog manifests;
  private final HBaseResultRepository resultRepository;
  private final ResultCatalog results;
  private final HBaseCommitDecisionRepository decisions;
  private final HBaseEventRevisionIndexRepository eventIndexes;
  private final CommitOutcomeResolver outcomes;
  private final HBaseMaterializationStore materialization;
  private final AuxiliaryMaterializationStore auxiliaryMaterialization;
  private final CommitFinalizationService finalizer;
  private final SnapshotPinManager pins;
  private final ReadViewService views;
  private final InvocationResultResolver invocationResults;
  private final long clusterId;
  private final SystemTableBinding systemBinding;
  private final StorageTableBinding primaryBinding;
  private final Optional<StorageTableBinding> currentBinding;

  private TableGroupStores(HBaseSystemRecordStore records, HBaseCommitControlStore control,
      HBaseInvocationRepository invocations, HBaseManifestRepository manifestRepository,
      ManifestCatalog manifests, HBaseResultRepository resultRepository, ResultCatalog results,
      HBaseCommitDecisionRepository decisions, HBaseEventRevisionIndexRepository eventIndexes,
      CommitOutcomeResolver outcomes,
      HBaseMaterializationStore materialization,
      AuxiliaryMaterializationStore auxiliaryMaterialization,
      CommitFinalizationService finalizer,
      SnapshotPinManager pins, ReadViewService views, InvocationResultResolver invocationResults,
      long clusterId, SystemTableBinding systemBinding, StorageTableBinding primaryBinding,
      Optional<StorageTableBinding> currentBinding) {
    if (clusterId == 0) throw new IllegalArgumentException("table-group cluster ID must not be zero");
    this.records = records;
    this.control = control;
    this.invocations = invocations;
    this.manifestRepository = manifestRepository;
    this.manifests = manifests;
    this.resultRepository = resultRepository;
    this.results = results;
    this.decisions = decisions;
    this.eventIndexes = eventIndexes;
    this.outcomes = outcomes;
    this.materialization = materialization;
    this.auxiliaryMaterialization = auxiliaryMaterialization;
    this.finalizer = finalizer;
    this.pins = pins;
    this.views = views;
    this.invocationResults = invocationResults;
    this.clusterId = clusterId;
    this.systemBinding = Objects.requireNonNull(systemBinding, "systemBinding");
    this.primaryBinding = Objects.requireNonNull(primaryBinding, "primaryBinding");
    this.currentBinding = Objects.requireNonNull(currentBinding, "currentBinding");
  }

  public HBaseSystemRecordStore records() { return records; }
  public HBaseCommitControlStore control() { return control; }
  public HBaseInvocationRepository invocations() { return invocations; }
  public HBaseManifestRepository manifestRepository() { return manifestRepository; }
  public ManifestCatalog manifests() { return manifests; }
  public HBaseResultRepository resultRepository() { return resultRepository; }
  public ResultCatalog results() { return results; }
  public HBaseCommitDecisionRepository decisions() { return decisions; }
  HBaseEventRevisionIndexRepository eventIndexes() { return eventIndexes; }
  public CommitOutcomeResolver outcomes() { return outcomes; }
  public HBaseMaterializationStore materialization() { return materialization; }
  public AuxiliaryMaterializationStore auxiliaryMaterialization() { return auxiliaryMaterialization; }
  public CommitFinalizationService finalizer() { return finalizer; }
  public SnapshotPinManager pins() { return pins; }
  public ReadViewService views() { return views; }
  public InvocationResultResolver invocationResults() { return invocationResults; }
  public long clusterId() { return clusterId; }

  /**
   * Binds the maintenance coordinator to this opened physical inventory and its durable pin
   * registries. A J44 capable group cannot establish a cut until its selected Watch registry is
   * supplied and independently read by the verifier.
   */
  public BackupConsistentCutCoordinator backupConsistentCutCoordinator(
      Optional<EventHistoryPinManager> eventPins) {
    Objects.requireNonNull(eventPins, "eventPins");
    if (records.supportsEventRevisionIndex() && eventPins.isEmpty()) {
      throw new IllegalStateException("event-index table group requires its selected Watch pin registry");
    }
    BackupClosureVerifier verifier = new TableGroupBackupClosureVerifier(records, control,
        invocations, decisions, eventIndexes, manifests, results, materialization, pins, eventPins,
        systemBinding, primaryBinding, currentBinding, clusterId);
    return new BackupConsistentCutCoordinator(new BackupMaintenanceOperationStore(control), verifier);
  }

  /** Opens a configured group only when its provisioning plan and actual HBase cluster agree. */
  public static CompletableFuture<TableGroupStores> openConfigured(HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity, M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope) {
    return openConfigured(factory, identity, plan, pinConfiguration, scope, Optional.empty());
  }

  /** Opens a configured group with the trusted runtime's auth-control binding fingerprint. */
  public static CompletableFuture<TableGroupStores> openConfigured(HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity, M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope,
      Optional<String> authControlBindingFingerprint) {
    Objects.requireNonNull(factory, "factory");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(authControlBindingFingerprint, "authControlBindingFingerprint");
    var source = plan.source();
    var expected = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
    if (!expected.equals(identity.scope()) || !source.identityProviderId().equals(identity.providerId())
        || !identity.allowedTableGroupIds().contains(source.tableGroupId())) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.PERMISSION));
    }
    if (!hasCompatibleBindings(plan.system(), plan.primary(), plan.current())) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "table-group identity, salt, or physical bindings differ"));
    }
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(factory, identity).thenCompose(connection -> {
      var admin = connection.getAdmin();
      var descriptors = readDescriptors(request, admin, plan);
      var metrics = request.execute(() ->
          admin.getClusterMetrics(EnumSet.of(ClusterMetrics.Option.CLUSTER_ID)));
      return descriptors.thenCombine(metrics, (actualDescriptors, cluster) -> {
        var table = actualDescriptors.get(plan.system().table());
        if (table == null) {
          throw new IllegalArgumentException("table group system descriptor is missing");
        }
        String actualCluster = cluster.getClusterId();
        if (actualCluster == null || actualCluster.isBlank()
            || !actualCluster.equals(table.getValue("etcdhbase.m0.backend-cluster-id"))
            || !source.fingerprint().equals(table.getValue("etcdhbase.m0.plan-fingerprint"))) {
          throw new IllegalArgumentException("table group provisioning or backend identity differs");
        }
        return new BootstrapDescriptorEvidence(Map.copyOf(actualDescriptors), Optional.of(actualCluster));
      }).thenCompose(evidence -> verifyAdmissionThenOpen(
          factory, identity, plan, pinConfiguration, scope, evidence, authControlBindingFingerprint));
    });
  }

  private static CompletableFuture<Map<TableName, TableDescriptor>> readDescriptors(
      HBaseRequestContext request,
      org.apache.hadoop.hbase.client.AsyncAdmin admin,
      M3TableGroupPlan plan) {
    List<CompletableFuture<Map.Entry<TableName, TableDescriptor>>> reads = new ArrayList<>();
    for (var table : plan.source().tables()) {
      TableName name = TableName.valueOf(plan.source().namespace(), table.tableName());
      reads.add(request.execute(() -> admin.getDescriptor(name))
          .thenApply(descriptor -> Map.entry(name, descriptor)));
    }
    CompletableFuture<?>[] futures = reads.toArray(CompletableFuture[]::new);
    return CompletableFuture.allOf(futures).thenApply(ignored -> {
      Map<TableName, TableDescriptor> descriptors = new LinkedHashMap<>();
      for (CompletableFuture<Map.Entry<TableName, TableDescriptor>> read : reads) {
        Map.Entry<TableName, TableDescriptor> entry = read.join();
        descriptors.put(entry.getKey(), entry.getValue());
      }
      return Map.copyOf(descriptors);
    });
  }

  private record BootstrapDescriptorEvidence(
      Map<TableName, TableDescriptor> descriptors, Optional<String> backendClusterId) {}

  private record RuntimeAdmissionEvidence(
      Optional<BootstrapRegistryRecord> activeMarker,
      Optional<ControlSnapshot> controlState) {}

  /**
   * Reads all runtime-admission evidence before opening stores. SnapshotPinManager.open can resume
   * an unsealed initialization and write pin metadata, so that work must remain behind admission.
   */
  private static CompletableFuture<TableGroupStores> verifyAdmissionThenOpen(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      RequestScope scope,
      BootstrapDescriptorEvidence evidence, Optional<String> authControlBindingFingerprint) {
    return HBaseSystemRecordStore.open(factory, identity, plan.system(), scope)
        .thenCompose(records -> openAdmissionControl(
            factory, identity, plan, pinConfiguration, scope, evidence, records,
            authControlBindingFingerprint));
  }

  private static CompletableFuture<TableGroupStores> openAdmissionControl(
      HBaseConnectionFactory factory, AuthorizedBackendIdentity identity, M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope,
      BootstrapDescriptorEvidence evidence, HBaseSystemRecordStore records,
      Optional<String> authControlBindingFingerprint) {
    return HBaseCommitControlStore.open(factory, identity, plan.system(), scope)
        .thenCompose(control -> readAdmissionEvidence(records, control, plan, scope, evidence)
            .thenCompose(reads -> verifyAdmissionAndOpenStores(factory, identity, plan,
                pinConfiguration, scope, evidence, records, control, reads,
                authControlBindingFingerprint)));
  }

  private static CompletableFuture<RuntimeAdmissionEvidence> readAdmissionEvidence(
      HBaseSystemRecordStore records, HBaseCommitControlStore control, M3TableGroupPlan plan,
      RequestScope scope, BootstrapDescriptorEvidence evidence) {
    Optional<BootstrapTargetBinding> target =
        BootstrapRuntimeAdmission.targetForActiveMarker(plan, evidence.descriptors());
    CompletableFuture<Optional<BootstrapRegistryRecord>> activeMarker = target
        .map(value -> BootstrapActivationStore.read(records, value, scope))
        .orElseGet(() -> CompletableFuture.completedFuture(Optional.empty()));
    return activeMarker.thenCombine(control.read(scope), RuntimeAdmissionEvidence::new);
  }

  private static CompletableFuture<TableGroupStores> verifyAdmissionAndOpenStores(
      HBaseConnectionFactory factory, AuthorizedBackendIdentity identity, M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope,
      BootstrapDescriptorEvidence evidence, HBaseSystemRecordStore records,
      HBaseCommitControlStore control, RuntimeAdmissionEvidence reads,
      Optional<String> authControlBindingFingerprint) {
    return readClusterIdentity(records, scope).thenCompose(persistedClusterId -> {
      var controlState = reads.controlState();
      var state = controlState.orElseThrow(() ->
          new IllegalStateException("table-group control state is not initialized")).state();
      if (!state.profileFingerprint().equals(plan.system().profileFingerprint())) {
        throw new IllegalStateException("table-group control profile differs");
      }
      BootstrapRuntimeAdmission.requireRuntimeAdmission(
          plan, pinConfiguration, evidence.backendClusterId(), evidence.descriptors(),
          reads.activeMarker(), controlState, authControlBindingFingerprint, persistedClusterId);
      records.installBackupWriterControl(control);
      return openReadyStores(factory, identity, plan.system(), plan.primary(), plan.current(),
          pinConfiguration, scope, records, control, persistedClusterId);
    });
  }

  /**
   * The caller owns the factory and identity. Missing control or pin metadata is an error; this
   * method never infers freshness from an empty table and never initializes M2 metadata.
   */
  public static CompletableFuture<TableGroupStores> open(HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity, SystemTableBinding system, StorageTableBinding primary,
      Optional<StorageTableBinding> current, SnapshotPinConfiguration pinConfiguration,
      RequestScope scope) {
    Objects.requireNonNull(factory, "factory");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(system, "system");
    Objects.requireNonNull(primary, "primary");
    Objects.requireNonNull(current, "current");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    Objects.requireNonNull(scope, "scope");
    if (!identity.scope().tableGroupId().equals(system.tableGroupId())
        || !identity.allowedTableGroupIds().contains(system.tableGroupId())
        || !hasCompatibleBindings(system, primary, current)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "table-group identity, salt, or physical bindings differ"));
    }
    return HBaseSystemRecordStore.open(factory, identity, system, scope).thenCompose(records ->
        openControlAndVerifyReadiness(factory, identity, system, primary, current,
            pinConfiguration, scope, records));
  }

  private static boolean hasCompatibleBindings(
      SystemTableBinding system,
      StorageTableBinding primary,
      Optional<StorageTableBinding> current) {
    return system.saltProfile().equals(primary.codec().saltProfile())
        && current.filter(value -> !system.saltProfile().equals(value.codec().saltProfile())).isEmpty()
        && !system.table().equals(primary.table())
        && current.filter(value -> value.table().equals(system.table())
            || value.table().equals(primary.table())).isEmpty();
  }

  private static CompletableFuture<TableGroupStores> openControlAndVerifyReadiness(
      HBaseConnectionFactory factory, AuthorizedBackendIdentity identity, SystemTableBinding system,
      StorageTableBinding primary, Optional<StorageTableBinding> current,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope, HBaseSystemRecordStore records) {
    return HBaseCommitControlStore.open(factory, identity, system, scope).thenCompose(control ->
        control.read(scope).thenCompose(found -> {
          records.installBackupWriterControl(control);
          var state = found.orElseThrow(() ->
              new IllegalStateException("table-group control state is not initialized")).state();
          if (!state.profileFingerprint().equals(system.profileFingerprint())) {
            return CompletableFuture.failedFuture(
                new IllegalStateException("table-group control profile differs"));
          }
          return openReadyStores(factory, identity, system, primary, current,
              pinConfiguration, scope, records, control);
        }));
  }

  private static CompletableFuture<TableGroupStores> openReadyStores(
      HBaseConnectionFactory factory, AuthorizedBackendIdentity identity, SystemTableBinding system,
      StorageTableBinding primary, Optional<StorageTableBinding> current,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope,
      HBaseSystemRecordStore records, HBaseCommitControlStore control) {
    return readClusterIdentity(records, scope).thenCompose(clusterId -> openReadyStores(
        factory,
        identity,
        system,
        primary,
        current,
        pinConfiguration,
        scope,
        records,
        control,
        clusterId));
  }

  private static CompletableFuture<TableGroupStores> openReadyStores(
      HBaseConnectionFactory factory, AuthorizedBackendIdentity identity, SystemTableBinding system,
      StorageTableBinding primary, Optional<StorageTableBinding> current,
      SnapshotPinConfiguration pinConfiguration, RequestScope scope,
      HBaseSystemRecordStore records, HBaseCommitControlStore control, long clusterId) {
    return SnapshotPinManager.open(records, pinConfiguration, scope).thenCompose(pins ->
        HBaseMaterializationStore.openForTableGroup(
            factory, identity, system, primary, current, maintenanceAlarmWriter(records), scope)
            .thenApply(materialization -> {
              materialization.installBackupWriterControl(control, system.tableGroupId());
              return assemble(records, control, materialization, pins, system, primary, current,
                  clusterId);
            }));
  }

  static Optional<MaintenanceAlarmWriter> maintenanceAlarmWriter(HBaseSystemRecordStore records) {
    Objects.requireNonNull(records, "records");
    if (!records.supportsMaintenanceAlarms()) return Optional.empty();
    return Optional.of(new MaintenanceAlarmService(new HBaseMaintenanceAlarmStore(records)));
  }

  private static CompletableFuture<Long> readClusterIdentity(
      HBaseSystemRecordStore records, RequestScope scope) {
    return new TableGroupIdentityService(records).readExisting(scope);
  }

  private static TableGroupStores assemble(HBaseSystemRecordStore records,
      HBaseCommitControlStore control, HBaseMaterializationStore materialization,
      SnapshotPinManager pins, SystemTableBinding system, StorageTableBinding primary,
      Optional<StorageTableBinding> current, long clusterId) {
    var invocations = new HBaseInvocationRepository(records);
    var manifestRepository = new HBaseManifestRepository(records);
    var manifests = new ManifestCatalog(manifestRepository);
    var resultRepository = new HBaseResultRepository(records);
    var results = new ResultCatalog(resultRepository);
    var decisions = new HBaseCommitDecisionRepository(records);
    var outcomes = new CommitOutcomeResolver(control, decisions);
    var eventIndexes = new HBaseEventRevisionIndexRepository(records);
    var backfill = new EventIndexBackfillMaterializer(control, decisions, manifests, eventIndexes);
    var auxiliaryMaterialization = new SystemRecordAuxiliaryMaterializationStore(records,
        LeaseStateMessages::decode, LeaseBindingMessages::decode, backfill);
    var finalizer = new CommitFinalizationService(control, outcomes, decisions, manifests,
        materialization, results, auxiliaryMaterialization, eventIndexes);
    var views = new ReadViewService(control, manifests, pins, system.profileFingerprint());
    var invocationResults = new InvocationResultResolver(invocations, outcomes, manifests, results, pins);
    return new TableGroupStores(records, control, invocations, manifestRepository, manifests,
        resultRepository, results, decisions, eventIndexes, outcomes, materialization, auxiliaryMaterialization,
        finalizer, pins, views, invocationResults, clusterId, system, primary, current);
  }
}
