package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.OPERATION_TIMEOUT;
import static io.etcdhbase.admin.HBaseOperationAwaiter.await;
import static io.etcdhbase.admin.HBaseOperationAwaiter.awaitOwned;

import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.registry.BootstrapPlanReference;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryStore;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration.AuthenticationMode;
import io.etcdhbase.admin.config.InitializationConfiguration.HBaseProfile;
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
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.storage.HBaseAuthControlInitializer;
import io.etcdhbase.hbase.storage.HBaseAuthSessionStore;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Explicit offline initialization and resumable bootstrap for an M3 table group. */
public final class M3TableGroupInitializer {
  private static final Duration BOOTSTRAP_TIMEOUT = Duration.ofMinutes(2);

  private M3TableGroupInitializer() {}

  /**
   * Creates new tables and installs durable metadata. The operator must exclude other bootstraps
   * and direct writes for this group; this method never adopts existing tables or retries an
   * uncertain creation. The caller owns the authorized identity and connection factory.
   */
  public static InitializationResult initializeFresh(M3TableGroupPlan plan, String confirmation,
      AuthorizedBackendIdentity identity, HBaseConnectionFactory connections,
      SnapshotPinConfiguration pinConfiguration) throws Exception {
    Objects.requireNonNull(plan, "plan");
    TableGroupInitializer.confirm(plan.source(), confirmation);
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(connections, "connections");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    var source = plan.source();
    requireRuntimeDataIdentity(plan, identity);
    var connection = await(connections.connectionFor(identity).toCompletableFuture(), OPERATION_TIMEOUT);
    M3FreshTableCreator.FreshTables created;
    try {
      created = M3FreshTableCreator.create(plan, new AsyncTableGroupAdmin(connection));
    } catch (M3FreshTableCreator.PartialCreationException failure) {
      throw new TableCreationException(failure.observedCreated(), source.fingerprint(), failure);
    }
    try (var scope = RequestScope.withTimeout(BOOTSTRAP_TIMEOUT)) {
      await(HBaseMaterializationStore.openForTableGroup(connections, identity, plan.system(),
          plan.primary(), plan.current(), scope), BOOTSTRAP_TIMEOUT);
      var records = await(HBaseSystemRecordStore.open(connections, identity, plan.system(), scope),
          BOOTSTRAP_TIMEOUT);
      await(SnapshotPinManager.initializeFresh(records, pinConfiguration, scope), BOOTSTRAP_TIMEOUT);
      long clusterId = await(new TableGroupIdentityService(records).initialize(scope), BOOTSTRAP_TIMEOUT);
      var control = await(HBaseCommitControlStore.open(connections, identity, plan.system(), scope),
          BOOTSTRAP_TIMEOUT);
      boolean initialized = await(control.initializeIfAbsent(
          CommitState.initial(plan.system().profileFingerprint(), 1), scope), BOOTSTRAP_TIMEOUT);
      if (!initialized) throw new IllegalStateException("fresh M3 control row already exists");
      return new InitializationResult(created.tables(), created.planFingerprint(), clusterId);
    } catch (Exception failure) {
      // Control is written last. A timed-out write may still complete; no implicit retry or
      // deletion is safe until the operator has established that prior writers have stopped.
      throw new MetadataInitializationException(created.tables(), created.planFingerprint(), failure);
    }
  }

  /**
   * Explicit J55 bootstrap entry. It claims the plan in the external registry, opens target DDL
   * access through the dedicated credential reference, creates or verifies the exact empty table
   * group, and advances only to TABLES_CREATED. It never initializes business metadata or ACTIVE.
   * A retry after that phase reports the registered progress without opening the target or
   * rechecking freshness; the returned table names are from the registered plan.
   */
  public static BootstrapTablesResult bootstrapTables(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      String confirmation,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      TargetTableDdlConnectionProvider targetConnections)
      throws Exception {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    Objects.requireNonNull(input, "input");
    Objects.requireNonNull(registryConfiguration, "registryConfiguration");
    Objects.requireNonNull(registry, "registry");
    Objects.requireNonNull(targetConnections, "targetConnections");

    var bootstrapPlan = BootstrapPlan.create(plan, pinConfiguration, input);
    if (!bootstrapPlan.digest().equals(confirmation)) {
      throw new IllegalArgumentException(
          "bootstrap confirmation does not match the current plan summary");
    }
    var source = plan.source();
    registryConfiguration.requireSeparateFromRuntimeDataIdentity(
        source.hbaseProfile().credentialReference());
    var target =
        new BootstrapTargetBinding(
            source.hbaseProfile().id(),
            source.namespace(),
            source.tableGroupId(),
            input.generation());
    registry.requireBoundTo(registryConfiguration, target);
    BootstrapRegistryRecord requested =
        BootstrapRegistryRecord.newRegistration(registryConfiguration, target, bootstrapPlan);
    BootstrapRegistryRecord claimed = registry.claim(requested).storedRecord();
    BootstrapPlanReference expectedPlan = BootstrapPlanReference.from(bootstrapPlan);
    if (!claimed.targetBinding().equals(target) || !claimed.plan().equals(expectedPlan)) {
      throw new IllegalStateException("bootstrap registry returned a different operation");
    }

    if (claimed.phase() != BootstrapRegistryPhase.NEW) {
      BootstrapRegistryRecord completed = registry.markTablesCreated(claimed);
      return new BootstrapTablesResult(
          expectedBootstrapTables(plan), completed.operationId(), completed.plan().digest(),
          completed.phase());
    }

    List<TableName> tables;
    CompletionStage<AsyncConnection> connectionOpening =
        Objects.requireNonNull(
            targetConnections.open(
                registryConfiguration.targetTableDdlCredentialReference(),
                BootstrapTargetProfile.from(source.hbaseProfile())),
            "target DDL connection stage");
    AsyncConnection connection = awaitOwned(connectionOpening, OPERATION_TIMEOUT);
    try (connection) {
      try {
        tables =
            M3FreshTableCreator.createBootstrap(
                plan, claimed, new AsyncTableGroupAdmin(connection));
      } catch (M3FreshTableCreator.PartialBootstrapCreationException partial) {
        throw new BootstrapTableCreationException(
            partial.verifiedTables(), bootstrapPlan.digest(), partial);
      }
    }

    BootstrapRegistryRecord completed = registry.markTablesCreated(claimed);
    return new BootstrapTablesResult(
        tables, completed.operationId(), completed.plan().digest(), completed.phase());
  }

  /**
   * Installs business metadata for the exact registered J55 operation. This entry is safe to
   * repeat after interruption: it never runs DDL, creates metadata only when absent, and stops
   * at TABLES_CREATED for the later authentication and ACTIVE slices.
   */
  public static BootstrapMetadataResult initializeBootstrapMetadata(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      String confirmation,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      AuthorizedBackendIdentity identity,
      HBaseConnectionFactory connections)
      throws Exception {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    Objects.requireNonNull(input, "input");
    Objects.requireNonNull(registryConfiguration, "registryConfiguration");
    Objects.requireNonNull(registry, "registry");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(connections, "connections");

    BootstrapPlan bootstrapPlan = BootstrapPlan.create(plan, pinConfiguration, input);
    if (!bootstrapPlan.digest().equals(confirmation)) {
      throw new IllegalArgumentException(
          "bootstrap confirmation does not match the current plan summary");
    }

    var source = plan.source();
    BootstrapPlanReference planReference = BootstrapPlanReference.from(bootstrapPlan);
    BootstrapTargetBinding target = new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), input.generation());
    planReference.requireMatches(target);
    registryConfiguration.requireSeparateFromRuntimeDataIdentity(
        source.hbaseProfile().credentialReference());
    registry.requireBoundTo(registryConfiguration, target);
    requireRuntimeDataIdentity(plan, identity);

    BootstrapRegistryRecord expectedRegistration = BootstrapRegistryRecord
        .newRegistration(registryConfiguration, target, planReference)
        .markTablesCreated();
    BootstrapRegistryRecord registered = requireBootstrapTablesCreatedRegistration(
        registry, expectedRegistration);
    List<TableName> tables = expectedBootstrapTables(plan);

    long clusterId;
    try (var scope = RequestScope.withTimeout(BOOTSTRAP_TIMEOUT)) {
      try {
        // This validates the configured system/data bindings without requiring empty tables.
        await(HBaseMaterializationStore.openForTableGroup(
            connections, identity, plan.system(), plan.primary(), plan.current(), scope),
            BOOTSTRAP_TIMEOUT);
        requireExactBootstrapRegistration(registry, registered);
        clusterId = installBusinessMetadata(
            plan, pinConfiguration, identity, connections, scope);
        requireExactBootstrapRegistration(registry, registered);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new BootstrapMetadataInitializationException(
            tables, bootstrapPlan.digest(), registered.operationId(), interrupted);
      } catch (Exception failure) {
        throw new BootstrapMetadataInitializationException(
            tables, bootstrapPlan.digest(), registered.operationId(), failure);
      }
    }

    return new BootstrapMetadataResult(
        tables,
        bootstrapPlan.digest(),
        registered.operationId(),
        BootstrapRegistryPhase.TABLES_CREATED,
        clusterId);
  }

  /**
   * Completes J55.2b with separate target-management, auth-control administration, and
   * auth-control service identities. The registry advances only after both stores are revalidated.
   */
  public static BootstrapMetadataReadyResult initializeBootstrapMetadataAndAuthControl(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      String confirmation,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      BootstrapAuthControlContext authControlContext)
      throws Exception {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    Objects.requireNonNull(input, "input");
    Objects.requireNonNull(registryConfiguration, "registryConfiguration");
    Objects.requireNonNull(registry, "registry");
    Objects.requireNonNull(authControlContext, "authControlContext");

    BootstrapPlan bootstrapPlan = BootstrapPlan.create(plan, pinConfiguration, input);
    if (!bootstrapPlan.digest().equals(confirmation)) {
      throw new IllegalArgumentException(
          "bootstrap confirmation does not match the current plan summary");
    }

    var source = plan.source();
    BootstrapPlanReference planReference = BootstrapPlanReference.from(bootstrapPlan);
    BootstrapTargetBinding target = new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), input.generation());
    planReference.requireMatches(target);
    registryConfiguration.requireSeparateFromRuntimeDataIdentity(
        source.hbaseProfile().credentialReference());
    registry.requireBoundTo(registryConfiguration, target);
    authControlContext.validateForBootstrap(plan);

    BootstrapRegistryRecord expectedRegistration = BootstrapRegistryRecord
        .newRegistration(registryConfiguration, target, planReference)
        .markTablesCreated();
    String authControlFingerprint = authControlContext.authControlBindingFingerprint();
    BootstrapRegistryRecord registered = requireBootstrapMetadataRegistration(
        registry, expectedRegistration, null, authControlFingerprint);
    List<TableName> tables = expectedBootstrapTables(plan);

    long clusterId;
    try (var scope = RequestScope.withTimeout(BOOTSTRAP_TIMEOUT)) {
      try {
        verifyBusinessTableBinding(plan, authControlContext.managementIdentity(),
            authControlContext.managementConnections(), scope);
        requireBootstrapMetadataRegistration(
            registry, expectedRegistration, registered.operationId(), authControlFingerprint);
        clusterId = installBusinessMetadata(
            plan,
            pinConfiguration,
            authControlContext.managementIdentity(),
            authControlContext.managementConnections(),
            scope);

        BootstrapRegistryRecord beforeAuthControl = requireBootstrapMetadataRegistration(
            registry, expectedRegistration, registered.operationId(), authControlFingerprint);
        if (beforeAuthControl.phase() == BootstrapRegistryPhase.METADATA_READY) {
          await(HBaseAuthControlInitializer.verifyExistingBinding(
              authControlContext.authControlAdministratorConnections(),
              authControlContext.authControlAdministratorIdentity(),
              authControlContext.binding(),
              scope), BOOTSTRAP_TIMEOUT);
        } else {
          await(HBaseAuthControlInitializer.initializeOrVerify(
              authControlContext.authControlAdministratorConnections(),
              authControlContext.authControlAdministratorIdentity(),
              authControlContext.binding(),
              scope), BOOTSTRAP_TIMEOUT);
        }
        HBaseAuthSessionStore authStore = await(HBaseAuthSessionStore.open(
            authControlContext.authControlConnections(),
            authControlContext.authControlIdentity(),
            authControlContext.binding(),
            scope), BOOTSTRAP_TIMEOUT);
        // A strong read validates the existing auth metadata without creating or resetting it.
        await(authStore.readRegistry(scope).toCompletableFuture(), BOOTSTRAP_TIMEOUT);

        verifyBusinessTableBinding(plan, authControlContext.managementIdentity(),
            authControlContext.managementConnections(), scope);
        long verifiedClusterId = installBusinessMetadata(
            plan,
            pinConfiguration,
            authControlContext.managementIdentity(),
            authControlContext.managementConnections(),
            scope);
        if (verifiedClusterId != clusterId) {
          throw new IllegalStateException("cluster ID changed during bootstrap metadata verification");
        }

        BootstrapRegistryRecord current = requireBootstrapMetadataRegistration(
            registry, expectedRegistration, registered.operationId(), authControlFingerprint);
        BootstrapRegistryRecord ready = registry.markMetadataReady(
            current, authControlFingerprint);
        if (ready.phase() != BootstrapRegistryPhase.METADATA_READY
            || ready.recordVersion() != BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION
            || !authControlFingerprint.equals(ready.authControlBindingFingerprint())) {
          throw new IllegalStateException("bootstrap registry did not persist METADATA_READY");
        }
        registered = ready;
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new BootstrapMetadataReadyInitializationException(
            tables, bootstrapPlan.digest(), registered.operationId(),
            authControlFingerprint, interrupted);
      } catch (Exception failure) {
        throw new BootstrapMetadataReadyInitializationException(
            tables, bootstrapPlan.digest(), registered.operationId(),
            authControlFingerprint, failure);
      }
    }

    return new BootstrapMetadataReadyResult(
        tables,
        bootstrapPlan.digest(),
        registered.operationId(),
        authControlFingerprint,
        BootstrapRegistryPhase.METADATA_READY,
        clusterId);
  }

  /**
   * Reads the persisted J55 operation state without initializing or changing table-group data.
   * An ACTIVE marker written before the registry CAS is reported separately so resume can repair
   * that durable, expected two-record transition.
   */
  public static BootstrapStatusResult statusBootstrap(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      BootstrapAuthControlContext authControlContext)
      throws Exception {
    BootstrapInvocation invocation = bootstrapInvocation(
        plan, pinConfiguration, input, registryConfiguration, registry, authControlContext);
    BootstrapRegistryRecord operation = readExactBootstrapOperation(registry, invocation);
    BootstrapActivationStatus status;

    if (operation.phase() == BootstrapRegistryPhase.NEW) {
      status = BootstrapActivationStatus.NEW;
    } else {
      try (var scope = RequestScope.withTimeout(BOOTSTRAP_TIMEOUT)) {
        HBaseSystemRecordStore records = await(
            HBaseSystemRecordStore.open(
                authControlContext.managementConnections(),
                authControlContext.managementIdentity(),
                plan.system(),
                scope),
            BOOTSTRAP_TIMEOUT);
        Optional<BootstrapRegistryRecord> activeMarker = await(
            BootstrapActivationStore.read(records, invocation.target(), scope),
            BOOTSTRAP_TIMEOUT);
        Optional<BootstrapRegistryRecord> expectedMarker =
            expectedActiveMarker(operation);
        if (activeMarker.isPresent()
            && (expectedMarker.isEmpty()
                || !activeMarker.orElseThrow().equals(expectedMarker.orElseThrow()))) {
          throw new IllegalStateException(
              "bootstrap ACTIVE marker conflicts with the registered operation");
        }
        if (operation.phase() == BootstrapRegistryPhase.ACTIVE) {
          if (activeMarker.isEmpty()) {
            throw new IllegalStateException(
                "ACTIVE bootstrap registration has no durable activation marker");
          }
          status = BootstrapActivationStatus.ACTIVE;
        } else if (operation.phase() == BootstrapRegistryPhase.METADATA_READY
            && activeMarker.isPresent()) {
          status = BootstrapActivationStatus.ACTIVE_MARKER_PUBLISHED;
        } else if (operation.phase() == BootstrapRegistryPhase.METADATA_READY) {
          status = BootstrapActivationStatus.METADATA_READY;
        } else if (operation.phase() == BootstrapRegistryPhase.TABLES_CREATED) {
          if (activeMarker.isPresent()) {
            throw new IllegalStateException(
                "bootstrap ACTIVE marker exists before METADATA_READY");
          }
          status = BootstrapActivationStatus.TABLES_CREATED;
        } else {
          throw new IllegalStateException("bootstrap registration phase is unsupported");
        }
      }
    }

    return new BootstrapStatusResult(
        status, operation.phase(), operation.operationId(), operation.plan().digest());
  }

  /**
   * Continues the exact persisted bootstrap operation. TABLES_CREATED may run the idempotent
   * metadata/auth-control stage; METADATA_READY and ACTIVE are validation-only before any ACTIVE
   * publication or registry repair.
   */
  public static BootstrapActivationResult resumeBootstrap(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      String confirmation,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      BootstrapAuthControlContext authControlContext)
      throws Exception {
    BootstrapInvocation invocation = bootstrapInvocation(
        plan, pinConfiguration, input, registryConfiguration, registry, authControlContext);
    if (!invocation.plan().digest().equals(confirmation)) {
      throw new IllegalArgumentException(
          "bootstrap confirmation does not match the current plan summary");
    }

    BootstrapRegistryRecord operation = readExactBootstrapOperation(registry, invocation);
    if (operation.phase() == BootstrapRegistryPhase.NEW) {
      throw new IllegalStateException(
          "bootstrap tables have not been created; resume cannot run DDL");
    }
    if (operation.phase() == BootstrapRegistryPhase.TABLES_CREATED) {
      initializeBootstrapMetadataAndAuthControl(
          plan,
          pinConfiguration,
          input,
          confirmation,
          registryConfiguration,
          registry,
          authControlContext);
    }

    return activateOrValidateBootstrap(
        plan,
        pinConfiguration,
        input,
        invocation,
        registry,
        authControlContext);
  }

  private static BootstrapActivationResult activateOrValidateBootstrap(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      BootstrapInvocation invocation,
      HBaseBootstrapRegistryStore registry,
      BootstrapAuthControlContext authControlContext)
      throws Exception {
    String authControlFingerprint = authControlContext.authControlBindingFingerprint();
    BootstrapRegistryRecord operation = requireBootstrapActivationRegistration(
        registry, invocation, null, authControlFingerprint);
    if (operation.phase() == BootstrapRegistryPhase.TABLES_CREATED) {
      throw new IllegalStateException(
          "bootstrap metadata and auth-control storage are not ready for activation");
    }

    try (var scope = RequestScope.withTimeout(BOOTSTRAP_TIMEOUT)) {
      BootstrapActivationReadiness readiness = verifyBootstrapActivationReadiness(
          plan,
          pinConfiguration,
          input,
          invocation,
          operation,
          authControlContext,
          scope);
      BootstrapRegistryRecord latest = requireBootstrapActivationRegistration(
          registry, invocation, operation.operationId(), authControlFingerprint);
      if (!sameBootstrapOperation(operation, latest)) {
        throw new IllegalStateException(
            "bootstrap operation changed during ACTIVE readiness validation");
      }

      Optional<BootstrapRegistryRecord> marker = await(
          BootstrapActivationStore.read(readiness.records(), invocation.target(), scope),
          BOOTSTRAP_TIMEOUT);
      if (latest.phase() == BootstrapRegistryPhase.ACTIVE) {
        if (marker.isEmpty() || !latest.equals(marker.orElseThrow())) {
          throw new IllegalStateException(
              "ACTIVE bootstrap registration has no exact durable activation marker");
        }
        return activationResult(latest, plan.source().tables().stream()
            .map(table -> TableName.valueOf(plan.source().namespace(), table.tableName()))
            .toList(), readiness.clusterId());
      }

      BootstrapRegistryRecord expectedActive = latest.markActive();
      if (marker.isPresent() && !expectedActive.equals(marker.orElseThrow())) {
        throw new IllegalStateException(
            "bootstrap ACTIVE marker conflicts with the registered operation");
      }
      if (marker.isEmpty()) {
        await(BootstrapActivationStore.publish(
            readiness.records(), expectedActive, scope), BOOTSTRAP_TIMEOUT);
      }

      Optional<BootstrapRegistryRecord> markerReadback = await(
          BootstrapActivationStore.read(readiness.records(), invocation.target(), scope),
          BOOTSTRAP_TIMEOUT);
      if (markerReadback.isEmpty() || !expectedActive.equals(markerReadback.orElseThrow())) {
        throw new IllegalStateException(
            "bootstrap ACTIVE marker did not strongly read back as the exact operation");
      }

      BootstrapRegistryRecord active = advanceRegistryAfterActiveMarker(
          registry, readiness.records(), invocation, latest, expectedActive, scope);
      return activationResult(
          active,
          plan.source().tables().stream()
              .map(table -> TableName.valueOf(plan.source().namespace(), table.tableName()))
              .toList(),
          readiness.clusterId());
    }
  }

  private static BootstrapActivationReadiness verifyBootstrapActivationReadiness(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      BootstrapInvocation invocation,
      BootstrapRegistryRecord operation,
      BootstrapAuthControlContext authControlContext,
      RequestScope scope)
      throws Exception {
    String expectedAuthControlFingerprint = authControlContext.authControlBindingFingerprint();
    if (!expectedAuthControlFingerprint.equals(operation.authControlBindingFingerprint())) {
      throw new IllegalStateException(
          "bootstrap auth-control binding differs from the METADATA_READY operation");
    }

    verifyBusinessTableBinding(
        plan,
        authControlContext.managementIdentity(),
        authControlContext.managementConnections(),
        scope);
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
    String backendClusterId = metrics.getClusterId();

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
        invocation.target(),
        operation,
        Optional.ofNullable(backendClusterId).filter(value -> !value.isBlank()),
        Map.copyOf(descriptors),
        controlState);

    long clusterId = await(
        new TableGroupIdentityService(records).readExisting(scope), BOOTSTRAP_TIMEOUT);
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
    return new BootstrapActivationReadiness(records, clusterId);
  }

  private static BootstrapRegistryRecord advanceRegistryAfterActiveMarker(
      HBaseBootstrapRegistryStore registry,
      HBaseSystemRecordStore records,
      BootstrapInvocation invocation,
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
          registry, records, invocation, expectedActive, scope, advancementFailure);
    }
  }

  private static BootstrapRegistryRecord repairRegistryAfterActiveMarker(
      HBaseBootstrapRegistryStore registry,
      HBaseSystemRecordStore records,
      BootstrapInvocation invocation,
      BootstrapRegistryRecord expectedActive,
      RequestScope scope,
      Exception advancementFailure)
      throws Exception {
    try {
      Optional<BootstrapRegistryRecord> marker = await(
          BootstrapActivationStore.read(records, invocation.target(), scope), BOOTSTRAP_TIMEOUT);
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

    BootstrapRegistryRecord current;
    try {
      current = registry.read(invocation.expectedRegistration().key()).orElseThrow(
          () -> new IllegalStateException("bootstrap registration is missing during ACTIVE repair"));
    } catch (Exception registryReadFailure) {
      if (registryReadFailure != advancementFailure) {
        advancementFailure.addSuppressed(registryReadFailure);
      }
      throw advancementFailure;
    }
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
      try {
        BootstrapRegistryRecord readback = registry.read(invocation.expectedRegistration().key())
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

  private static BootstrapActivationResult activationResult(
      BootstrapRegistryRecord active, List<TableName> tables, long clusterId) {
    return new BootstrapActivationResult(
        tables,
        active.plan().digest(),
        active.operationId(),
        active.authControlBindingFingerprint(),
        active.phase(),
        clusterId);
  }

  private static boolean sameBootstrapOperation(
      BootstrapRegistryRecord expected, BootstrapRegistryRecord actual) {
    return expected.targetBinding().equals(actual.targetBinding())
        && expected.plan().equals(actual.plan())
        && expected.operationId().equals(actual.operationId())
        && expected.registryTableContract().equals(actual.registryTableContract())
        && expected.authControlBindingFingerprint().equals(actual.authControlBindingFingerprint());
  }

  private static BootstrapRegistryRecord requireBootstrapActivationRegistration(
      HBaseBootstrapRegistryStore registry,
      BootstrapInvocation invocation,
      String expectedOperationId,
      String expectedAuthControlFingerprint)
      throws java.io.IOException {
    BootstrapRegistryRecord expected = invocation.expectedRegistration();
    BootstrapRegistryRecord observed = registry.read(expected.key()).orElseThrow(
        () -> new IllegalStateException("bootstrap registration is missing"));
    if (!expected.targetBinding().equals(observed.targetBinding())
        || !expected.plan().equals(observed.plan())
        || !expected.registryTableContract().equals(observed.registryTableContract())) {
      throw new IllegalStateException("bootstrap registration does not match the exact plan");
    }
    if (expectedOperationId != null && !expectedOperationId.equals(observed.operationId())) {
      throw new IllegalStateException("bootstrap operation ID changed during ACTIVE activation");
    }
    boolean metadataReady =
        observed.recordVersion() == BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION
            && observed.phase() == BootstrapRegistryPhase.METADATA_READY;
    boolean active =
        observed.recordVersion() == BootstrapRegistryRecord.ACTIVE_RECORD_VERSION
            && observed.phase() == BootstrapRegistryPhase.ACTIVE;
    if ((!metadataReady && !active)
        || !expectedAuthControlFingerprint.equals(observed.authControlBindingFingerprint())) {
      throw new IllegalStateException(
          "bootstrap registration is not a matching METADATA_READY or ACTIVE operation");
    }
    return observed;
  }

  private record BootstrapActivationReadiness(HBaseSystemRecordStore records, long clusterId) {
    private BootstrapActivationReadiness {
      Objects.requireNonNull(records, "records");
      if (clusterId == 0) {
        throw new IllegalArgumentException("table-group cluster ID must not be zero");
      }
    }
  }

  private static BootstrapInvocation bootstrapInvocation(
      M3TableGroupPlan plan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      BootstrapAuthControlContext authControlContext)
      throws BackendIdentityException {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(pinConfiguration, "pinConfiguration");
    Objects.requireNonNull(input, "input");
    Objects.requireNonNull(registryConfiguration, "registryConfiguration");
    Objects.requireNonNull(registry, "registry");
    Objects.requireNonNull(authControlContext, "authControlContext");

    BootstrapPlan bootstrapPlan = BootstrapPlan.create(plan, pinConfiguration, input);
    var source = plan.source();
    BootstrapTargetBinding target = new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), input.generation());
    BootstrapPlanReference planReference = BootstrapPlanReference.from(bootstrapPlan);
    planReference.requireMatches(target);
    registryConfiguration.requireSeparateFromRuntimeDataIdentity(
        source.hbaseProfile().credentialReference());
    registry.requireBoundTo(registryConfiguration, target);
    authControlContext.validateForBootstrap(plan);

    BootstrapRegistryRecord expectedRegistration = BootstrapRegistryRecord.newRegistration(
        registryConfiguration, target, planReference);
    return new BootstrapInvocation(bootstrapPlan, target, expectedRegistration);
  }

  /** Returns the exact persisted operation, or the stable unclaimed NEW proposal for this plan. */
  private static BootstrapRegistryRecord readExactBootstrapOperation(
      HBaseBootstrapRegistryStore registry, BootstrapInvocation invocation)
      throws java.io.IOException {
    BootstrapRegistryRecord expected = invocation.expectedRegistration();
    BootstrapRegistryRecord observed = registry.read(expected.key()).orElse(expected);
    if (!expected.targetBinding().equals(observed.targetBinding())
        || !expected.plan().equals(observed.plan())
        || !expected.registryTableContract().equals(observed.registryTableContract())) {
      throw new IllegalStateException("bootstrap registration does not match the exact plan");
    }
    return observed;
  }

  private static Optional<BootstrapRegistryRecord> expectedActiveMarker(
      BootstrapRegistryRecord operation) {
    return switch (operation.phase()) {
      case METADATA_READY -> Optional.of(operation.markActive());
      case ACTIVE -> Optional.of(operation);
      case NEW, TABLES_CREATED -> Optional.empty();
    };
  }

  private static void verifyBusinessTableBinding(
      M3TableGroupPlan plan,
      AuthorizedBackendIdentity identity,
      HBaseConnectionFactory connections,
      RequestScope scope)
      throws Exception {
    await(HBaseMaterializationStore.openForTableGroup(
        connections, identity, plan.system(), plan.primary(), plan.current(), scope),
        BOOTSTRAP_TIMEOUT);
  }

  private static BootstrapRegistryRecord requireBootstrapMetadataRegistration(
      HBaseBootstrapRegistryStore registry,
      BootstrapRegistryRecord expectedTableCreated,
      String expectedOperationId,
      String expectedAuthControlFingerprint)
      throws java.io.IOException {
    BootstrapRegistryRecord observed = registry.read(expectedTableCreated.key()).orElseThrow(
        () -> new IllegalStateException("bootstrap registration is missing"));
    if (!expectedTableCreated.targetBinding().equals(observed.targetBinding())
        || !expectedTableCreated.plan().equals(observed.plan())
        || !expectedTableCreated.registryTableContract().equals(observed.registryTableContract())) {
      throw new IllegalStateException("bootstrap registration does not match the exact plan");
    }
    if (expectedOperationId != null && !expectedOperationId.equals(observed.operationId())) {
      throw new IllegalStateException("bootstrap operation ID changed during metadata recovery");
    }
    boolean tablesCreated =
        observed.recordVersion() == BootstrapRegistryRecord.INITIAL_RECORD_VERSION
            && observed.phase() == BootstrapRegistryPhase.TABLES_CREATED;
    boolean metadataReady =
        observed.recordVersion() == BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION
            && observed.phase() == BootstrapRegistryPhase.METADATA_READY
            && expectedAuthControlFingerprint.equals(observed.authControlBindingFingerprint());
    if (!tablesCreated && !metadataReady) {
      throw new IllegalStateException(
          "bootstrap registration is not TABLES_CREATED or matching METADATA_READY");
    }
    return observed;
  }

  /**
   * Reads the authoritative persisted operation ID for a matching TABLES_CREATED plan. The ID
   * may differ from the current request's candidate because the registry claim is authoritative.
   */
  private static BootstrapRegistryRecord requireBootstrapTablesCreatedRegistration(
      HBaseBootstrapRegistryStore registry, BootstrapRegistryRecord expectedPlan)
      throws java.io.IOException {
    BootstrapRegistryRecord observed = registry.read(expectedPlan.key()).orElseThrow(
        () -> new IllegalStateException("bootstrap registration is missing"));
    if (!expectedPlan.targetBinding().equals(observed.targetBinding())
        || !expectedPlan.plan().equals(observed.plan())
        || !expectedPlan.registryTableContract().equals(observed.registryTableContract())
        || observed.recordVersion() != BootstrapRegistryRecord.INITIAL_RECORD_VERSION
        || observed.phase() != BootstrapRegistryPhase.TABLES_CREATED) {
      throw new IllegalStateException(
          "bootstrap registration is not the exact TABLES_CREATED plan");
    }
    return observed;
  }

  private static long installBusinessMetadata(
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

    Boolean created = null;
    Exception initializeFailure = null;
    try {
      created = await(control.initializeIfAbsent(initial, scope), BOOTSTRAP_TIMEOUT);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw interrupted;
    } catch (Exception failure) {
      initializeFailure = failure;
    }

    Optional<ControlSnapshot> readback;
    try {
      readback = await(control.read(scope), BOOTSTRAP_TIMEOUT);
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
    if (created == null) {
      throw new IllegalStateException("control initializer returned no result");
    }
    if (created) {
      if (!exactInitialValue) {
        throw new IllegalStateException("new control row differs from the exact initial state");
      }
      return observed.state();
    }

    requireExistingControlStateMatchesPlan(plan, control, observed.state());
    return observed.state();
  }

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

  private static void requireRuntimeDataIdentity(
      M3TableGroupPlan plan, AuthorizedBackendIdentity identity)
      throws BackendIdentityException {
    var source = plan.source();
    var expectedScope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
    if (!expectedScope.equals(identity.scope())
        || !source.identityProviderId().equals(identity.providerId())
        || !identity.allowedTableGroupIds().contains(source.tableGroupId())) {
      throw new BackendIdentityException(BackendIdentityException.Reason.INSUFFICIENT_PERMISSION);
    }
  }

  private static BootstrapRegistryRecord requireExactBootstrapRegistration(
      HBaseBootstrapRegistryStore registry, BootstrapRegistryRecord expected)
      throws java.io.IOException {
    BootstrapRegistryRecord observed = registry.read(expected.key()).orElseThrow(
        () -> new IllegalStateException("bootstrap registration is missing"));
    if (!expected.equals(observed)) {
      throw new IllegalStateException(
          "bootstrap registration is not the exact TABLES_CREATED plan");
    }
    return observed;
  }

  private static List<TableName> expectedBootstrapTables(M3TableGroupPlan plan) {
    return plan.source().tables().stream()
        .map(table -> TableName.valueOf(plan.source().namespace(), table.tableName()))
        .toList();
  }

  public static final class TableCreationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> observedCreated;
    private final String planFingerprint;

    private TableCreationException(
        List<TableName> observedCreated, String planFingerprint, Throwable cause) {
      super("M3 table creation failed or has an unknown outcome", cause);
      this.observedCreated = List.copyOf(observedCreated);
      this.planFingerprint = planFingerprint;
    }

    public List<TableName> observedCreated() { return observedCreated; }
    public String planFingerprint() { return planFingerprint; }
  }

  public record InitializationResult(List<TableName> tables, String planFingerprint, long clusterId) {
    public InitializationResult {
      tables = List.copyOf(tables);
      Objects.requireNonNull(planFingerprint, "planFingerprint");
      if (clusterId == 0) throw new IllegalArgumentException("cluster ID must not be zero");
    }
  }

  /** Resolves a separate target-table DDL credential; implementations must not fall back to the
   * runtime data identity or the registry writer identity. The caller owns the returned connection.
   */
  @FunctionalInterface
  public interface TargetTableDdlConnectionProvider {
    CompletionStage<AsyncConnection> open(
        String credentialReference,
        BootstrapTargetProfile targetProfile) throws Exception;
  }

  /** Target connection fields with the runtime data identity's credential reference removed. */
  public record BootstrapTargetProfile(
      String id,
      String quorum,
      int clientPort,
      String namespace,
      AuthenticationMode authenticationMode) {
    public BootstrapTargetProfile {
      Objects.requireNonNull(id, "id");
      Objects.requireNonNull(quorum, "quorum");
      Objects.requireNonNull(namespace, "namespace");
      Objects.requireNonNull(authenticationMode, "authenticationMode");
    }

    private static BootstrapTargetProfile from(HBaseProfile profile) {
      return new BootstrapTargetProfile(
          profile.id(),
          profile.quorum(),
          profile.clientPort(),
          profile.namespace(),
          profile.authenticationMode());
    }
  }

  public record BootstrapTablesResult(
      List<TableName> tables,
      String operationId,
      String planDigest,
      BootstrapRegistryPhase phase) {
    public BootstrapTablesResult {
      tables = List.copyOf(tables);
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(planDigest, "planDigest");
      if (phase != BootstrapRegistryPhase.TABLES_CREATED
          && phase != BootstrapRegistryPhase.METADATA_READY
          && phase != BootstrapRegistryPhase.ACTIVE) {
        throw new IllegalArgumentException("bootstrap tables have not been created");
      }
    }
  }

  /** Metadata is complete for J55.2a while the registry remains at TABLES_CREATED. */
  public record BootstrapMetadataResult(
      List<TableName> tables,
      String planDigest,
      String operationId,
      BootstrapRegistryPhase phase,
      long clusterId) {
    public BootstrapMetadataResult {
      tables = List.copyOf(tables);
      Objects.requireNonNull(planDigest, "planDigest");
      Objects.requireNonNull(operationId, "operationId");
      if (phase != BootstrapRegistryPhase.TABLES_CREATED || clusterId == 0) {
        throw new IllegalArgumentException(
            "J55.2a must stop at TABLES_CREATED with a nonzero cluster ID");
      }
    }
  }

  /** Metadata and auth-control storage are verified; runtime admission remains a later slice. */
  public record BootstrapMetadataReadyResult(
      List<TableName> tables,
      String planDigest,
      String operationId,
      String authControlBindingFingerprint,
      BootstrapRegistryPhase phase,
      long clusterId) {
    public BootstrapMetadataReadyResult {
      tables = List.copyOf(tables);
      Objects.requireNonNull(planDigest, "planDigest");
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(authControlBindingFingerprint, "authControlBindingFingerprint");
      if (phase != BootstrapRegistryPhase.METADATA_READY || clusterId == 0) {
        throw new IllegalArgumentException(
            "J55.2b must stop at METADATA_READY with a nonzero cluster ID");
      }
    }
  }

  public enum BootstrapActivationStatus {
    NEW,
    TABLES_CREATED,
    METADATA_READY,
    ACTIVE_MARKER_PUBLISHED,
    ACTIVE
  }

  /**
   * Read-only status for one plan. In NEW, operationId is the stable candidate and is not yet
   * authoritative; after claim it is the ID persisted by the registry.
   */
  public record BootstrapStatusResult(
      BootstrapActivationStatus status,
      BootstrapRegistryPhase registryPhase,
      String operationId,
      String planDigest) {
    public BootstrapStatusResult {
      Objects.requireNonNull(status, "status");
      Objects.requireNonNull(registryPhase, "registryPhase");
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(planDigest, "planDigest");
      BootstrapRegistryPhase expectedPhase = switch (status) {
        case NEW -> BootstrapRegistryPhase.NEW;
        case TABLES_CREATED -> BootstrapRegistryPhase.TABLES_CREATED;
        case METADATA_READY, ACTIVE_MARKER_PUBLISHED -> BootstrapRegistryPhase.METADATA_READY;
        case ACTIVE -> BootstrapRegistryPhase.ACTIVE;
      };
      if (registryPhase != expectedPhase) {
        throw new IllegalArgumentException("bootstrap status does not match its registry phase");
      }
    }
  }

  public record BootstrapActivationResult(
      List<TableName> tables,
      String planDigest,
      String operationId,
      String authControlBindingFingerprint,
      BootstrapRegistryPhase phase,
      long clusterId) {
    public BootstrapActivationResult {
      tables = List.copyOf(tables);
      Objects.requireNonNull(planDigest, "planDigest");
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(authControlBindingFingerprint, "authControlBindingFingerprint");
      if (phase != BootstrapRegistryPhase.ACTIVE || clusterId == 0) {
        throw new IllegalArgumentException(
            "bootstrap activation result must be ACTIVE with a nonzero cluster ID");
      }
    }
  }

  private record BootstrapInvocation(
      BootstrapPlan plan,
      BootstrapTargetBinding target,
      BootstrapRegistryRecord expectedRegistration) {
    private BootstrapInvocation {
      Objects.requireNonNull(plan, "plan");
      Objects.requireNonNull(target, "target");
      Objects.requireNonNull(expectedRegistration, "expectedRegistration");
    }
  }

  public static final class BootstrapTableCreationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> verifiedTables;
    private final String planDigest;

    private BootstrapTableCreationException(
        List<TableName> verifiedTables, String planDigest, Throwable cause) {
      super("bootstrap table creation failed or has an unknown outcome; retry the same plan", cause);
      this.verifiedTables = List.copyOf(verifiedTables);
      this.planDigest = Objects.requireNonNull(planDigest, "planDigest");
    }

    public List<TableName> verifiedTables() {
      return verifiedTables;
    }

    public String planDigest() {
      return planDigest;
    }
  }

  public static final class MetadataInitializationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> createdTables;
    private final String planFingerprint;

    private MetadataInitializationException(
        List<TableName> createdTables, String planFingerprint, Throwable cause) {
      super("M3 metadata initialization failed or has an unknown outcome", cause);
      this.createdTables = List.copyOf(createdTables);
      this.planFingerprint = planFingerprint;
    }

    public List<TableName> createdTables() { return createdTables; }
    public String planFingerprint() { return planFingerprint; }
  }

  public static final class BootstrapMetadataInitializationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> verifiedTables;
    private final String planDigest;
    private final String operationId;

    private BootstrapMetadataInitializationException(
        List<TableName> verifiedTables, String planDigest, String operationId, Throwable cause) {
      super("J55.2a business metadata initialization failed or has an unknown outcome", cause);
      this.verifiedTables = List.copyOf(verifiedTables);
      this.planDigest = Objects.requireNonNull(planDigest, "planDigest");
      this.operationId = Objects.requireNonNull(operationId, "operationId");
    }

    public List<TableName> verifiedTables() { return verifiedTables; }
    public String planDigest() { return planDigest; }
    public String operationId() { return operationId; }
  }

  public static final class BootstrapMetadataReadyInitializationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> verifiedTables;
    private final String planDigest;
    private final String operationId;
    private final String authControlBindingFingerprint;

    private BootstrapMetadataReadyInitializationException(
        List<TableName> verifiedTables,
        String planDigest,
        String operationId,
        String authControlBindingFingerprint,
        Throwable cause) {
      super("J55 bootstrap metadata and auth-control verification failed or has an unknown outcome",
          cause);
      this.verifiedTables = List.copyOf(verifiedTables);
      this.planDigest = Objects.requireNonNull(planDigest, "planDigest");
      this.operationId = Objects.requireNonNull(operationId, "operationId");
      this.authControlBindingFingerprint = Objects.requireNonNull(
          authControlBindingFingerprint, "authControlBindingFingerprint");
    }

    public List<TableName> verifiedTables() { return verifiedTables; }
    public String planDigest() { return planDigest; }
    public String operationId() { return operationId; }
    public String authControlBindingFingerprint() { return authControlBindingFingerprint; }
  }
}
