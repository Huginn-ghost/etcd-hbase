package io.etcdhbase.admin;

import static io.etcdhbase.admin.BootstrapOperatorConnections.activate;
import static io.etcdhbase.admin.BootstrapOperatorConnections.openOwnedAsync;
import static io.etcdhbase.admin.BootstrapOperatorConnections.openSync;
import static io.etcdhbase.admin.BootstrapOperatorConnections.profile;
import static io.etcdhbase.admin.BootstrapOperatorConnections.provider;

import io.etcdhbase.admin.M3InitializeTablesCommand.BootstrapAction;
import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryStore;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.storage.AuthControlBinding;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.io.PrintStream;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.security.access.Permission.Action;

/** Operator-only assembly for the existing bootstrap state machine. */
final class BootstrapProductionCommand {
  private BootstrapProductionCommand() {}

  static void execute(BootstrapAction action, M3TableGroupPlan plan,
      SnapshotPinConfiguration pins, BootstrapPlanInput input,
      InitializationConfiguration initialization, BootstrapOperatorConfiguration operator,
      PrintStream output) throws Exception {
    var source = plan.source();
    var target = new BootstrapTargetBinding(source.hbaseProfile().id(), source.namespace(),
        source.tableGroupId(), input.generation());
    var registryScope = new AuthenticationScope("bootstrap-registry", operator.registry().registryProfileId());
    try (var reader = openSync(initialization, operator, operator.registryReader(), registryScope);
         var writer = openSync(initialization, operator, operator.registryWriter(), registryScope);
         var descriptor = reader.connection().getAdmin()) {
      var registry = HBaseBootstrapRegistryStore.open(descriptor, writer.connection(),
          operator.registry(), target);
      String digest = BootstrapPlan.create(plan, pins, input).digest();
      if (action == BootstrapAction.APPLY) {
        var tables = M3TableGroupInitializer.bootstrapTables(plan, pins, input, digest,
            operator.registry(), registry, (reference, profile) -> openTargetDdl(
                initialization, operator, plan, reference, profile.id()));
        output.printf("bootstrap tables phase=%s operation_id=%s%n", tables.phase(), tables.operationId());
      } else if (reportBeforeTables(action, plan, pins, input, operator, registry, output)) {
        return;
      }
      try (var identities = new MetadataIdentities(initialization, operator, plan)) {
        if (action == BootstrapAction.STATUS) {
          printStatus(output, M3TableGroupInitializer.statusBootstrap(plan, pins, input,
              operator.registry(), registry, identities.context()));
        } else {
          var result = M3TableGroupInitializer.resumeBootstrap(plan, pins, input, digest,
              operator.registry(), registry, identities.context());
          output.printf("bootstrap phase=%s operation_id=%s cluster_id=%s%n", result.phase(),
              result.operationId(), Long.toUnsignedString(result.clusterId()));
        }
      }
    }
  }

  private static CompletionStage<AsyncConnection> openTargetDdl(
      InitializationConfiguration initialization, BootstrapOperatorConfiguration operator,
      M3TableGroupPlan plan, String reference, String profileId) throws Exception {
    var source = plan.source();
    if (!reference.equals(operator.targetDdl().credentialReference())
        || !profileId.equals(source.hbaseProfile().id())) {
      throw new IllegalArgumentException("target DDL binding does not match");
    }
    return openOwnedAsync(initialization, operator, operator.targetDdl(),
        new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id()));
  }

  private static boolean reportBeforeTables(BootstrapAction action, M3TableGroupPlan plan,
      SnapshotPinConfiguration pins, BootstrapPlanInput input,
      BootstrapOperatorConfiguration operator, HBaseBootstrapRegistryStore registry,
      PrintStream output) throws Exception {
    var beforeTables = M3TableGroupInitializer.statusBeforeTablesCreated(
        plan, pins, input, operator.registry(), registry);
    if (beforeTables.isEmpty()) return false;
    if (action == BootstrapAction.RESUME) {
      throw new IllegalStateException("bootstrap tables have not been created; resume cannot run DDL");
    }
    printStatus(output, beforeTables.orElseThrow());
    return true;
  }

  private static void printStatus(PrintStream output, M3TableGroupInitializer.BootstrapStatusResult result) {
    output.printf("bootstrap status=%s registry_phase=%s operation_id=%s%n",
        result.status(), result.registryPhase(), result.operationId());
  }

  private static final class MetadataIdentities implements AutoCloseable {
    private final HBaseBackendIdentityProvider management;
    private final HBaseBackendIdentityProvider administrator;
    private final HBaseBackendIdentityProvider service;
    private final BootstrapAuthControlContext context;

    MetadataIdentities(InitializationConfiguration initialization,
        BootstrapOperatorConfiguration operator, M3TableGroupPlan plan) throws Exception {
      var source = plan.source();
      var managementScope = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
      var controlScope = new AuthenticationScope("auth-control", operator.authControl().hbaseProfileId());
      var controlProfile = profile(initialization, operator.authControl().hbaseProfileId());
      var configuredSalt = initialization.saltProfiles().stream()
          .filter(salt -> salt.id().equals(operator.authControl().saltProfileId())).findFirst().orElseThrow();
      var salt = new SaltProfile(configuredSalt.strategyId(), configuredSalt.encodingVersion(),
          configuredSalt.bucketCount(), configuredSalt.saltWidthBytes());
      var binding = new AuthControlBinding(TableName.valueOf(controlProfile.namespace(),
          operator.authControl().tableName()), operator.authControl().trustDomain(), new HashSaltStrategy(salt));
      var businessTables = new LinkedHashSet<TableName>();
      businessTables.add(plan.system().table());
      businessTables.add(plan.primary().table());
      plan.current().ifPresent(table -> businessTables.add(table.table()));
      var businessAccess = businessTables.stream().map(table -> new HBaseAccessVerifiers.TableAccess(
          table, Set.of(Action.READ, Action.WRITE, Action.CREATE))).toList();
      management = provider(initialization, operator, operator.management(), managementScope, businessAccess);
      HBaseBackendIdentityProvider createdAdministrator = null;
      HBaseBackendIdentityProvider createdService = null;
      try {
        createdAdministrator = provider(initialization, operator, operator.authControlAdministrator(),
            controlScope, List.of(new HBaseAccessVerifiers.TableAccess(binding.table(),
                Set.of(Action.CREATE, Action.ADMIN))));
        createdService = provider(initialization, operator, operator.authControlService(),
            controlScope, List.of(new HBaseAccessVerifiers.TableAccess(binding.table(),
                Set.of(Action.READ, Action.WRITE, Action.ADMIN))));
        var managementIdentity = activate(management, initialization, operator, operator.management(), managementScope);
        var adminIdentity = activate(createdAdministrator, initialization, operator, operator.authControlAdministrator(), controlScope);
        var serviceIdentity = activate(createdService, initialization, operator, operator.authControlService(), controlScope);
        context = new BootstrapAuthControlContext(management, managementIdentity,
            operator.management().providerId(), managementScope, createdAdministrator, adminIdentity,
            operator.authControlAdministrator().providerId(), createdService, serviceIdentity,
            operator.authControlService().providerId(), controlScope, binding);
        administrator = createdAdministrator;
        service = createdService;
      } catch (Exception | Error failure) {
        closeAfterFailure(failure, createdService, createdAdministrator, management);
        throw failure;
      }
    }

    BootstrapAuthControlContext context() { return context; }
    @Override public void close() throws Exception {
      closeProviders(management, administrator, service);
    }
  }

  static void closeAfterFailure(Throwable failure, AutoCloseable... resources) {
    for (AutoCloseable resource : resources) {
      if (resource == null) continue;
      try {
        resource.close();
      } catch (Throwable cleanup) {
        if (failure != cleanup) failure.addSuppressed(cleanup);
      }
    }
  }

  static void closeProviders(AutoCloseable management, AutoCloseable administrator,
      AutoCloseable service) throws Exception {
    try (management; administrator; service) { /* close in reverse acquisition order */ }
  }

}
