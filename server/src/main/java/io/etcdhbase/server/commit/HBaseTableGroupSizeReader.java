package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionMetrics;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.Size;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.RegionInfo;

/** Reads compressed and uncompressed StoreFile sizes for every expected primary table-group region. */
final class HBaseTableGroupSizeReader {
  private final HBaseConnectionFactory connections;
  private final AuthorizedBackendIdentity identity;
  private final List<TableName> tables;

  HBaseTableGroupSizeReader(HBaseConnectionFactory connections,
      AuthorizedBackendIdentity identity, List<TableName> tables) {
    this.connections = Objects.requireNonNull(connections, "connections");
    this.identity = Objects.requireNonNull(identity, "identity");
    LinkedHashSet<TableName> uniqueTables = new LinkedHashSet<>(
        Objects.requireNonNull(tables, "tables"));
    if (uniqueTables.isEmpty() || uniqueTables.size() > 64 || uniqueTables.contains(null)) {
      throw new IllegalArgumentException("table-group size requires 1 to 64 physical tables");
    }
    this.tables = List.copyOf(uniqueTables);
  }

  CompletableFuture<Sizes> read(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    HBaseRequestContext request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity)
        .thenCompose(connection -> readFromTables(scope, connection));
  }

  private CompletableFuture<Sizes> readFromTables(
      RequestScope scope, AsyncConnection connection) {
    var admin = connection.getAdmin();
    List<CompletableFuture<List<HRegionLocation>>> regionLocations = tables.stream()
        .map(table -> startPhysicalRead(scope,
            () -> connection.getRegionLocator(table).getAllRegionLocations()))
        .toList();
    CompletableFuture<?>[] locationReads = regionLocations.toArray(CompletableFuture[]::new);
    return CompletableFuture.allOf(locationReads).thenCompose(ignored -> {
      Optional<List<RegionMetricsTarget>> targets = regionMetricsTargets(tables, regionLocations);
      if (targets.isEmpty()) return CompletableFuture.completedFuture(Sizes.unavailable());

      List<CompletableFuture<List<RegionMetrics>>> metricReads = new ArrayList<>(targets.get().size());
      for (RegionMetricsTarget target : targets.get()) {
        metricReads.add(startPhysicalRead(scope,
            () -> admin.getRegionMetrics(target.server(), target.table())));
      }
      CompletableFuture<?>[] reads = metricReads.toArray(CompletableFuture[]::new);
      return CompletableFuture.allOf(reads).thenApply(done -> aggregate(targets.get(), metricReads));
    });
  }

  private static <T> CompletableFuture<T> startPhysicalRead(
      RequestScope scope, Supplier<CompletableFuture<T>> start) {
    var result = new CompletableFuture<T>();
    var drained = new CompletableFuture<Void>();
    boolean accepted = scope.startIfOpen(() -> {
      scope.trackPhysicalProducer(drained);
      var registration = scope.registerScopedCleanup(
          () -> result.completeExceptionally(stopped(scope)), drained);
      startProducer(scope, start, result, drained, registration);
    });
    return accepted ? result : CompletableFuture.failedFuture(stopped(scope));
  }

  private static <T> void startProducer(RequestScope scope, Supplier<CompletableFuture<T>> start,
      CompletableFuture<T> result, CompletableFuture<Void> drained,
      RequestScope.ScopedCleanup registration) {
    try {
      CompletableFuture<T> producer = Objects.requireNonNull(start.get(), "HBase producer");
      producer.whenComplete((value, failure) ->
          finishPhysicalRead(scope, result, drained, registration, value, failure));
    } catch (RuntimeException | Error failure) {
      finishPhysicalRead(scope, result, drained, registration, null, failure);
      if (failure instanceof Error fatal) throw fatal;
    }
  }

  private static <T> void finishPhysicalRead(RequestScope scope, CompletableFuture<T> result,
      CompletableFuture<Void> drained, RequestScope.ScopedCleanup registration,
      T value, Throwable failure) {
    try {
      if (failure != null) result.completeExceptionally(failure);
      else if (scope.isClosed() || scope.isDeadlineExceeded()) {
        result.completeExceptionally(stopped(scope));
      } else result.complete(value);
    } finally {
      drained.complete(null);
      closeRegistration(registration, result);
    }
  }

  private static BackendFailure stopped(RequestScope scope) {
    return new BackendFailure(scope.isDeadlineExceeded()
        ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED);
  }

  private static void closeRegistration(RequestScope.ScopedCleanup registration,
      CompletableFuture<?> result) {
    try {
      registration.close();
    } catch (Exception failure) {
      result.completeExceptionally(failure);
    }
  }

  private static Optional<List<RegionMetricsTarget>> regionMetricsTargets(
      List<TableName> tables, List<CompletableFuture<List<HRegionLocation>>> regionLocations) {
    if (tables.size() != regionLocations.size()) return Optional.empty();

    Map<TableServer, LinkedHashSet<ByteKey>> primaryRegionsByServer = new LinkedHashMap<>();
    Map<TableName, LinkedHashSet<ByteKey>> secondaryRegionsByTable = new HashMap<>();
    for (int index = 0; index < tables.size(); index++) {
      TableName table = tables.get(index);
      List<HRegionLocation> locations = regionLocations.get(index).join();
      if (locations == null || locations.isEmpty()) return Optional.empty();

      Set<ByteKey> regionNames = new HashSet<>();
      LinkedHashSet<ByteKey> secondaryNames = new LinkedHashSet<>();
      int primaryCount = 0;
      for (HRegionLocation location : locations) {
        if (location == null) return Optional.empty();
        RegionInfo region = location.getRegion();
        if (region == null || !table.equals(region.getTable()) || region.getReplicaId() < 0) {
          return Optional.empty();
        }
        byte[] regionName = region.getRegionName();
        if (regionName == null || regionName.length == 0) return Optional.empty();
        ByteKey name = ByteKey.copyOf(regionName);
        if (!regionNames.add(name)) return Optional.empty();
        if (region.getReplicaId() != RegionInfo.DEFAULT_REPLICA_ID) {
          secondaryNames.add(name);
          continue;
        }

        ServerName server = location.getServerName();
        if (server == null) return Optional.empty();
        TableServer target = new TableServer(table, server);
        if (!primaryRegionsByServer.computeIfAbsent(target, ignored -> new LinkedHashSet<>())
            .add(name)) {
          return Optional.empty();
        }
        primaryCount++;
      }
      if (primaryCount == 0) return Optional.empty();
      secondaryRegionsByTable.put(table, secondaryNames);
    }

    List<RegionMetricsTarget> targets = new ArrayList<>(primaryRegionsByServer.size());
    primaryRegionsByServer.forEach((target, regions) -> targets.add(new RegionMetricsTarget(
        target.table(), target.server(), regions,
        secondaryRegionsByTable.getOrDefault(target.table(), new LinkedHashSet<>()))));
    return targets.isEmpty() ? Optional.empty() : Optional.of(List.copyOf(targets));
  }

  private static Sizes aggregate(List<RegionMetricsTarget> targets,
      List<CompletableFuture<List<RegionMetrics>>> metricReads) {
    if (targets.size() != metricReads.size()) return Sizes.unavailable();
    long compressedBytes = 0;
    long uncompressedBytes = 0;
    for (int index = 0; index < targets.size(); index++) {
      RegionMetricsTarget target = targets.get(index);
      List<RegionMetrics> metrics = metricReads.get(index).join();
      if (metrics == null) return Sizes.unavailable();
      Set<ByteKey> observedRegions = new HashSet<>();
      for (RegionMetrics regionMetrics : metrics) {
        if (regionMetrics == null) return Sizes.unavailable();
        byte[] regionName = regionMetrics.getRegionName();
        if (regionName == null || regionName.length == 0) return Sizes.unavailable();
        ByteKey name = ByteKey.copyOf(regionName);
        if (target.secondaryRegionNames().contains(name)) continue;
        if (!target.primaryRegionNames().contains(name) || !observedRegions.add(name)) {
          return Sizes.unavailable();
        }

        OptionalLong compressed = bytes(regionMetrics.getStoreFileSize());
        OptionalLong uncompressed = bytes(regionMetrics.getUncompressedStoreFileSize());
        if (compressed.isEmpty() || uncompressed.isEmpty()) return Sizes.unavailable();
        try {
          compressedBytes = Math.addExact(compressedBytes, compressed.getAsLong());
          uncompressedBytes = Math.addExact(uncompressedBytes, uncompressed.getAsLong());
        } catch (ArithmeticException overflow) {
          return Sizes.unavailable();
        }
      }
      if (!observedRegions.equals(target.primaryRegionNames())) return Sizes.unavailable();
    }
    return Sizes.available(compressedBytes, uncompressedBytes);
  }

  private static OptionalLong bytes(Size size) {
    if (size == null) return OptionalLong.empty();
    double value = size.get(Size.Unit.BYTE);
    if (!Double.isFinite(value) || value < 0 || value >= 0x1.0p63 || value != Math.rint(value)) {
      return OptionalLong.empty();
    }
    return OptionalLong.of((long) value);
  }

  private record TableServer(TableName table, ServerName server) { }

  private record RegionMetricsTarget(TableName table, ServerName server,
      Set<ByteKey> primaryRegionNames, Set<ByteKey> secondaryRegionNames) {
    private RegionMetricsTarget {
      Objects.requireNonNull(table, "table");
      Objects.requireNonNull(server, "server");
      primaryRegionNames = Set.copyOf(Objects.requireNonNull(primaryRegionNames,
          "primaryRegionNames"));
      secondaryRegionNames = Set.copyOf(Objects.requireNonNull(secondaryRegionNames,
          "secondaryRegionNames"));
      if (primaryRegionNames.isEmpty()) {
        throw new IllegalArgumentException("region metrics target needs primary regions");
      }
    }
  }

  record Sizes(boolean available, long compressedBytes, long uncompressedBytes) {
    Sizes {
      if (compressedBytes < 0 || uncompressedBytes < 0
          || (!available && (compressedBytes != 0 || uncompressedBytes != 0))) {
        throw new IllegalArgumentException("table-group size result is invalid");
      }
    }

    static Sizes available(long compressedBytes, long uncompressedBytes) {
      return new Sizes(true, compressedBytes, uncompressedBytes);
    }

    static Sizes unavailable() {
      return new Sizes(false, 0, 0);
    }
  }
}
