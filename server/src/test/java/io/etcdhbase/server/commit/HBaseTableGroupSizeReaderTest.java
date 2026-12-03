package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.AuthenticationScope;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionMetrics;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.Size;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTableRegionLocator;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.junit.jupiter.api.Test;

class HBaseTableGroupSizeReaderTest {
  private static final String TABLE_GROUP = "size-group";
  private static final AuthenticationScope AUTH_SCOPE =
      new AuthenticationScope(TABLE_GROUP, "size-profile");

  @Test
  void readsOnlyConfiguredPrimaryRegionsFromTheirHostingServers() {
    TableName firstTable = TableName.valueOf("status:first");
    TableName secondTable = TableName.valueOf("status:second");
    ServerName firstServer = ServerName.valueOf("first-host", 16_020, 1);
    ServerName secondServer = ServerName.valueOf("second-host", 16_021, 2);
    RegionInfo firstPrimary = region(firstTable, 1, RegionInfo.DEFAULT_REPLICA_ID);
    RegionInfo firstSecondary = region(firstTable, 1, 1);
    RegionInfo secondPrimary = region(firstTable, 2, RegionInfo.DEFAULT_REPLICA_ID);
    RegionInfo otherTablePrimary = region(secondTable, 3, RegionInfo.DEFAULT_REPLICA_ID);
    Fixture fixture = new Fixture();
    fixture.locations(firstTable,
        new HRegionLocation(firstPrimary, firstServer),
        new HRegionLocation(firstSecondary, firstServer),
        new HRegionLocation(secondPrimary, secondServer));
    fixture.locations(secondTable, new HRegionLocation(otherTablePrimary, secondServer));
    fixture.metrics(firstServer, firstTable,
        regionMetrics(firstPrimary, 5, 13), regionMetrics(firstSecondary, 100, 200));
    fixture.metrics(secondServer, firstTable, regionMetrics(secondPrimary, 7, 17));
    fixture.metrics(secondServer, secondTable, regionMetrics(otherTablePrimary, 11, 19));

    assertEquals(HBaseTableGroupSizeReader.Sizes.available(23, 49),
        fixture.read(firstTable, secondTable));

    verify(fixture.admin).getRegionMetrics(firstServer, firstTable);
    verify(fixture.admin).getRegionMetrics(secondServer, firstTable);
    verify(fixture.admin).getRegionMetrics(secondServer, secondTable);
    verify(fixture.admin, never()).getRegionMetrics(firstServer, secondTable);
    verify(fixture.admin, never()).getClusterMetrics(any());
  }

  @Test
  void treatsRealEmptyTablesDifferentlyFromMissingRegionMetrics() {
    TableName table = TableName.valueOf("status:empty");
    ServerName server = ServerName.valueOf("empty-host", 16_022, 3);
    RegionInfo primary = region(table, 4, RegionInfo.DEFAULT_REPLICA_ID);

    Fixture emptyStoreFiles = new Fixture();
    emptyStoreFiles.locations(table, new HRegionLocation(primary, server));
    emptyStoreFiles.metrics(server, table, regionMetrics(primary, 0, 0));
    assertEquals(HBaseTableGroupSizeReader.Sizes.available(0, 0), emptyStoreFiles.read(table));

    Fixture missingMetrics = new Fixture();
    missingMetrics.locations(table, new HRegionLocation(primary, server));
    missingMetrics.metrics(server, table);
    assertEquals(HBaseTableGroupSizeReader.Sizes.unavailable(), missingMetrics.read(table));
  }

  @Test
  void returnsUnavailableForUnassignedRegionsDuplicateMetricsAndOverflow() {
    TableName table = TableName.valueOf("status:invalid");
    RegionInfo primary = region(table, 5, RegionInfo.DEFAULT_REPLICA_ID);
    ServerName server = ServerName.valueOf("invalid-host", 16_023, 4);

    Fixture unassignedRegion = new Fixture();
    unassignedRegion.locations(table, new HRegionLocation(primary, null));
    assertEquals(HBaseTableGroupSizeReader.Sizes.unavailable(), unassignedRegion.read(table));

    Fixture duplicateMetrics = new Fixture();
    duplicateMetrics.locations(table, new HRegionLocation(primary, server));
    duplicateMetrics.metrics(server, table,
        regionMetrics(primary, 1, 2), regionMetrics(primary, 1, 2));
    assertEquals(HBaseTableGroupSizeReader.Sizes.unavailable(), duplicateMetrics.read(table));

    Fixture overflow = new Fixture();
    RegionInfo first = region(table, 6, RegionInfo.DEFAULT_REPLICA_ID);
    RegionInfo second = region(table, 7, RegionInfo.DEFAULT_REPLICA_ID);
    overflow.locations(table, new HRegionLocation(first, server), new HRegionLocation(second, server));
    overflow.metrics(server, table,
        regionMetrics(first, 5_000_000_000_000_000_000L, 1),
        regionMetrics(second, 5_000_000_000_000_000_000L, 1));
    assertEquals(HBaseTableGroupSizeReader.Sizes.unavailable(), overflow.read(table));
  }

  @Test
  void cancellationWaitsForLocationProducerAndDoesNotStartMetrics() throws Exception {
    TableName table = TableName.valueOf("status:pending-location");
    ServerName server = ServerName.valueOf("location-host", 16_024, 5);
    RegionInfo primary = region(table, 8, RegionInfo.DEFAULT_REPLICA_ID);
    Fixture fixture = new Fixture();
    var locations = new CompletableFuture<List<HRegionLocation>>();
    AsyncTableRegionLocator locator = mock(AsyncTableRegionLocator.class);
    when(fixture.connection.getRegionLocator(table)).thenReturn(locator);
    when(locator.getAllRegionLocations()).thenReturn(locations);
    try (RequestScope scope = RequestScope.withoutDeadline()) {
      var result = new HBaseTableGroupSizeReader(fixture.connections, fixture.identity, List.of(table))
          .read(scope);
      scope.cancel();
      assertTrue(result.isCompletedExceptionally());
      assertFalse(locations.isCancelled());
      assertFalse(scope.cleanupCompletion().toCompletableFuture().isDone());
      assertFalse(scope.physicalProducersCompletion().toCompletableFuture().isDone());
      locations.complete(List.of(new HRegionLocation(primary, server)));
      assertTrue(scope.cleanupCompletion().toCompletableFuture().isDone());
      verify(fixture.admin, never()).getRegionMetrics(any(), any());
      verify(fixture.connection, never()).close();
    }
  }

  @Test
  void cancellationWaitsForMetricsProducerWithoutCancellingSharedConnection() throws Exception {
    TableName table = TableName.valueOf("status:pending-metrics");
    ServerName server = ServerName.valueOf("metrics-host", 16_025, 6);
    RegionInfo primary = region(table, 9, RegionInfo.DEFAULT_REPLICA_ID);
    Fixture fixture = new Fixture();
    fixture.locations(table, new HRegionLocation(primary, server));
    var metrics = new CompletableFuture<List<RegionMetrics>>();
    when(fixture.admin.getRegionMetrics(server, table)).thenReturn(metrics);
    try (RequestScope scope = RequestScope.withoutDeadline()) {
      var result = new HBaseTableGroupSizeReader(fixture.connections, fixture.identity, List.of(table))
          .read(scope);
      scope.cancel();
      assertTrue(result.isCompletedExceptionally());
      assertFalse(metrics.isCancelled());
      assertFalse(scope.cleanupCompletion().toCompletableFuture().isDone());
      assertFalse(scope.physicalProducersCompletion().toCompletableFuture().isDone());
      metrics.complete(List.of(regionMetrics(primary, 5, 8)));
      assertTrue(scope.cleanupCompletion().toCompletableFuture().isDone());
      verify(fixture.connection, never()).close();
    }
  }

  private static RegionInfo region(TableName table, long regionId, int replicaId) {
    return RegionInfoBuilder.newBuilder(table).setRegionId(regionId).setReplicaId(replicaId).build();
  }

  private static RegionMetrics regionMetrics(
      RegionInfo region, long compressedBytes, long uncompressedBytes) {
    RegionMetrics metrics = mock(RegionMetrics.class);
    when(metrics.getRegionName()).thenReturn(region.getRegionName());
    when(metrics.getStoreFileSize()).thenReturn(new Size(compressedBytes, Size.Unit.BYTE));
    when(metrics.getUncompressedStoreFileSize())
        .thenReturn(new Size(uncompressedBytes, Size.Unit.BYTE));
    return metrics;
  }

  private static final class Fixture {
    private final HBaseConnectionFactory connections = mock(HBaseConnectionFactory.class);
    private final AuthorizedBackendIdentity identity = new AuthorizedBackendIdentity(
        "size-provider", "fixture-subject", "fixture-context", AUTH_SCOPE,
        Set.of(TABLE_GROUP), 1);
    private final AsyncConnection connection = mock(AsyncConnection.class);
    private final AsyncAdmin admin = mock(AsyncAdmin.class);

    private Fixture() {
      when(connections.connectionFor(identity))
          .thenReturn(CompletableFuture.completedFuture(connection));
      when(connection.getAdmin()).thenReturn(admin);
    }

    private void locations(TableName table, HRegionLocation... locations) {
      AsyncTableRegionLocator locator = mock(AsyncTableRegionLocator.class);
      when(connection.getRegionLocator(table)).thenReturn(locator);
      when(locator.getAllRegionLocations())
          .thenReturn(CompletableFuture.completedFuture(List.of(locations)));
    }

    private void metrics(ServerName server, TableName table, RegionMetrics... values) {
      when(admin.getRegionMetrics(server, table))
          .thenReturn(CompletableFuture.completedFuture(List.of(values)));
    }

    private HBaseTableGroupSizeReader.Sizes read(TableName... tables) {
      try (RequestScope scope = RequestScope.withoutDeadline()) {
        return new HBaseTableGroupSizeReader(connections, identity, List.of(tables))
            .read(scope).join();
      }
    }
  }
}
