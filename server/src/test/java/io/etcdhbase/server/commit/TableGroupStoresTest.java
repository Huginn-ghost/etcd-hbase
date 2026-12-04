package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.membership.MaintenanceAlarmService;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.BiFunction;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

class TableGroupStoresTest {
  @Test
  void onlyCreatesAlarmWriterWhenSystemRecordCapabilityIsAdvertised() {
    var records = mock(HBaseSystemRecordStore.class);
    when(records.supportsMaintenanceAlarms()).thenReturn(false);
    assertTrue(TableGroupStores.maintenanceAlarmWriter(records).isEmpty());

    when(records.supportsMaintenanceAlarms()).thenReturn(true);
    assertInstanceOf(MaintenanceAlarmService.class,
        TableGroupStores.maintenanceAlarmWriter(records).orElseThrow());
  }

  @Test
  void rejectsWrongProvisioningPlanAndBackendClusterBeforeOpeningData() throws Exception {
    var plan = plan();
    for (var candidate : new String[][] {
        {"0".repeat(64), "backend-a", "backend-a"},
        {plan.source().fingerprint(), "backend-a", "backend-b"},
        {plan.source().fingerprint(), "backend-a", ""}}) {
      try (var scope = RequestScope.withoutDeadline();
           var connections = connection(plan, candidate[0], candidate[1], candidate[2])) {
        var failure = assertThrows(CompletionException.class, () -> TableGroupStores.openConfigured(
            connections, identity(), plan, new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60)),
            scope).join());
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
      }
    }
  }

  private static M3TableGroupPlan plan() throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "j05", "history-table.json")));
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    var config = new InitializationConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
    return M3TableGroupPlan.from(TableGroupPlanFactory.create(config, "local", null));
  }

  private static AuthorizedBackendIdentity identity() {
    return new AuthorizedBackendIdentity("dev-no-auth", "fixture", "fixture-context",
        new AuthenticationScope("local", "local-hbase"), Set.of("local"), 1);
  }

  private static HBaseConnectionFactory connection(M3TableGroupPlan plan,
      String descriptorPlan, String descriptorCluster, String actualCluster) {
    TableDescriptor descriptor = descriptor(plan, descriptorPlan, descriptorCluster);
    ClusterMetrics metrics = proxy(ClusterMetrics.class, (method, arguments) -> {
      if (method.equals("getClusterId")) return actualCluster;
      throw new AssertionError("unexpected cluster metrics access");
    });
    AsyncAdmin admin = proxy(AsyncAdmin.class, (method, arguments) -> switch (method) {
      case "getDescriptor" -> CompletableFuture.completedFuture(descriptor);
      case "getClusterMetrics" -> CompletableFuture.completedFuture(metrics);
      default -> throw new AssertionError("unexpected admin access");
    });
    AsyncConnection connection = proxy(AsyncConnection.class, (method, arguments) -> {
      if (method.equals("getAdmin")) return admin;
      throw new AssertionError("unexpected connection access");
    });
    return new HBaseConnectionFactory() {
      @Override public CompletableFuture<AsyncConnection> connectionFor(AuthorizedBackendIdentity identity) {
        return CompletableFuture.completedFuture(connection);
      }
      @Override public void close() {}
    };
  }

  private static TableDescriptor descriptor(M3TableGroupPlan plan,
      String descriptorPlan, String descriptorCluster) {
    var source = plan.source();
    var system = source.tables().getFirst();
    var salt = source.saltProfile();
    var family = system.columnFamilies().getFirst();
    int ttl = family.ttlSeconds() == -1 ? HConstants.FOREVER : family.ttlSeconds();
    String categories = system.recordCategories().stream().map(Enum::name).sorted()
        .collect(java.util.stream.Collectors.joining(","));
    return TableDescriptorBuilder.newBuilder(plan.system().table())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.table-group-id", source.tableGroupId())
        .setValue("etcdhbase.m0.backend-cluster-id", descriptorCluster)
        .setValue("etcdhbase.m0.schema-version", Integer.toString(source.schemaVersion()))
        .setValue("etcdhbase.m0.table-schema-version", Integer.toString(system.schemaVersion()))
        .setValue("etcdhbase.m0.profile-version", Integer.toString(system.profileVersion()))
        .setValue("etcdhbase.m0.salt-profile-id", salt.id())
        .setValue("etcdhbase.m0.salt-strategy-id", salt.strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version", Integer.toString(salt.encodingVersion()))
        .setValue("etcdhbase.m0.salt-bucket-count", Integer.toString(salt.bucketCount()))
        .setValue("etcdhbase.m0.salt-width-bytes", Integer.toString(salt.saltWidthBytes()))
        .setValue("etcdhbase.m0.history-layout", source.historyLayout().name())
        .setValue("etcdhbase.m0.plan-fingerprint", descriptorPlan)
        .setValue("etcdhbase.m0.record-categories", categories)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(
                family.name().getBytes(java.nio.charset.StandardCharsets.UTF_8))
            .setMinVersions(family.minVersions())
            .setMaxVersions(family.maxVersions())
            .setTimeToLive(ttl)
            .build())
        .build();
  }

  private static <T> T proxy(Class<T> type, BiFunction<String, Object[], Object> invocation) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
        (ignored, method, arguments) -> invocation.apply(method.getName(), arguments)));
  }
}
