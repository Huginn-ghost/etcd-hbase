package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.OPERATION_TIMEOUT;
import static io.etcdhbase.admin.HBaseOperationAwaiter.await;
import static io.etcdhbase.admin.HBaseOperationAwaiter.awaitOwned;

import io.etcdhbase.admin.bootstrap.registry.BootstrapPlanReference;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryStore;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration.AuthenticationMode;
import io.etcdhbase.admin.config.InitializationConfiguration.HBaseProfile;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.TableGroupIdentityService;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;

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
    var expectedScope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
    if (!expectedScope.equals(identity.scope())
        || !source.identityProviderId().equals(identity.providerId())
        || !identity.allowedTableGroupIds().contains(source.tableGroupId())) {
      throw new BackendIdentityException(BackendIdentityException.Reason.INSUFFICIENT_PERMISSION);
    }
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
      if (phase != BootstrapRegistryPhase.TABLES_CREATED) {
        throw new IllegalArgumentException("bootstrap result must stop at TABLES_CREATED");
      }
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
}
