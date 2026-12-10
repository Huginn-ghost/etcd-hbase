package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.MaterializationStore;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarmWriter;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.RevisionTimestamp;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.hbase.codec.StorageMessages;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.error.HBaseFailures;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Fenced HISTORY/CURRENT and NATIVE materialization; layout choice remains external evidence. */
public final class HBaseMaterializationStore implements MaterializationStore {
  static final byte[] METADATA = {'m'};
  static final byte[] VALUE = {'v'};
  static final byte[] CURRENT_FENCE = {'f'};
  static final byte[] HISTORY_GUARD = {'g'};
  private static final int MAX_CAS_ATTEMPTS = 32;
  private static final int MAX_NATIVE_VERSIONS = 1024;
  private static final int BACKUP_SCAN_ROWS = 256;
  private static final long BACKUP_SCAN_BYTES = 16L << 20;
  private static final long BACKUP_SCAN_MAX_ROWS = 10_000_000L;
  private static final long BACKUP_SCAN_MAX_BYTES = 1L << 30;
  private static final int BACKUP_SCAN_MAX_PAGES = 1_000_000;
  private static final java.util.concurrent.Executor BACKUP_CONTINUE =
      new io.etcdhbase.core.concurrent.ContinuationExecutor();

  private final AsyncConnection connection;
  private final StorageTableBinding primary;
  private final Optional<StorageTableBinding> current;
  private final Optional<MaintenanceAlarmWriter> maintenanceAlarms;
  private final int nativeVersionLimit;
  private volatile CommitControlStore backupWriterControl;
  private volatile String backupWriterTableGroupId;

  private HBaseMaterializationStore(AsyncConnection connection, StorageTableBinding primary,
      Optional<StorageTableBinding> current, Optional<MaintenanceAlarmWriter> maintenanceAlarms,
      int nativeVersionLimit) {
    this.connection = connection;
    this.primary = primary;
    this.current = current;
    this.maintenanceAlarms = Objects.requireNonNull(maintenanceAlarms, "maintenanceAlarms");
    this.nativeVersionLimit = nativeVersionLimit;
  }

  /** NATIVE requires only primary; HISTORY requires a matching CURRENT table binding. */
  public static CompletableFuture<HBaseMaterializationStore> open(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      StorageTableBinding primary,
      Optional<StorageTableBinding> current,
      RequestScope scope) {
    return open(factory, identity, Optional.empty(), primary, current, Optional.empty(), scope);
  }

  /** Opens only data tables provisioned as part of the supplied system-table group. */
  public static CompletableFuture<HBaseMaterializationStore> openForTableGroup(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      SystemTableBinding system,
      StorageTableBinding primary,
      Optional<StorageTableBinding> current,
      RequestScope scope) {
    return openForTableGroup(factory, identity, system, primary, current, Optional.empty(), scope);
  }

  /** Opens a provisioned group and reports only verified materialization alarms when supported. */
  public static CompletableFuture<HBaseMaterializationStore> openForTableGroup(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      SystemTableBinding system,
      StorageTableBinding primary,
      Optional<StorageTableBinding> current,
      Optional<MaintenanceAlarmWriter> maintenanceAlarms,
      RequestScope scope) {
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(system, "system");
    Objects.requireNonNull(maintenanceAlarms, "maintenanceAlarms");
    if (!identity.scope().tableGroupId().equals(system.tableGroupId())
        || !identity.allowedTableGroupIds().contains(system.tableGroupId())) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.PERMISSION));
    }
    return open(factory, identity, Optional.of(system), primary, current, maintenanceAlarms, scope);
  }

  private static CompletableFuture<HBaseMaterializationStore> open(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      Optional<SystemTableBinding> system,
      StorageTableBinding primary,
      Optional<StorageTableBinding> current,
      Optional<MaintenanceAlarmWriter> maintenanceAlarms,
      RequestScope scope) {
    Objects.requireNonNull(primary, "primary");
    Objects.requireNonNull(current, "current");
    Objects.requireNonNull(maintenanceAlarms, "maintenanceAlarms");
    boolean history = primary.layout() == StorageTableBinding.Layout.HISTORY;
    boolean nativeLayout = primary.layout() == StorageTableBinding.Layout.NATIVE;
    if (!history && !nativeLayout
        || history != current.isPresent()
        || current.filter(value -> value.layout() != StorageTableBinding.Layout.CURRENT).isPresent()) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("materialization requires HISTORY+CURRENT or NATIVE bindings"));
    }
    if (history && !primary.codec().saltProfile().equals(current.orElseThrow().codec().saltProfile())) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("HISTORY and CURRENT salt profiles differ"));
    }
    var context = new HBaseRequestContext(scope);
    return context.borrowConnection(factory, identity).thenCompose(connection -> {
      CompletableFuture<TableDescriptor> primaryDescriptor = context.execute(
          () -> connection.getAdmin().getDescriptor(primary.table()));
      CompletableFuture<Optional<TableDescriptor>> currentDescriptor = current.isPresent()
          ? context.execute(() -> connection.getAdmin().getDescriptor(current.orElseThrow().table()))
              .thenApply(Optional::of)
          : CompletableFuture.completedFuture(Optional.empty());
      CompletableFuture<Optional<TableDescriptor>> systemDescriptor = system.isPresent()
          ? context.execute(() -> connection.getAdmin().getDescriptor(system.orElseThrow().table()))
              .thenApply(Optional::of)
          : CompletableFuture.completedFuture(Optional.empty());
      return primaryDescriptor.thenCombine(currentDescriptor, Descriptors::new)
          .thenCombine(systemDescriptor, (tables, systemTable) -> {
        primary.validate(tables.primary());
        tables.current().ifPresent(descriptor -> current.orElseThrow().validate(descriptor));
        systemTable.ifPresent(descriptor -> validateTableGroupDescriptors(
            system.orElseThrow(), descriptor, primary, tables.primary(), tables.current()));
        int versions = nativeLayout
            ? tables.primary().getColumnFamily(primary.family()).getMaxVersions() : 1;
        if (nativeLayout && (versions < 2 || versions > MAX_NATIVE_VERSIONS)) {
          throw new IllegalArgumentException("native version limit is outside the bounded M2 range");
        }
        return new HBaseMaterializationStore(
            connection, primary, current, maintenanceAlarms, versions);
      });
    }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  int nativeVersionLimit() { return nativeVersionLimit; }

  /** Installs the group's authoritative admission row for every direct materialization mutation. */
  public void installBackupWriterControl(CommitControlStore control, String tableGroupId) {
    Objects.requireNonNull(control, "control");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    if (tableGroupId.isBlank() || tableGroupId.length() > 256) {
      throw new IllegalArgumentException("invalid materialization writer table group");
    }
    CommitControlStore previous = backupWriterControl;
    String previousGroup = backupWriterTableGroupId;
    if (previous != null && (previous != control || !tableGroupId.equals(previousGroup))) {
      throw new IllegalStateException("materialization store already uses another writer control row");
    }
    backupWriterControl = control;
    backupWriterTableGroupId = tableGroupId;
  }

  /** Bounded, read-only scan of every bound KV table and every retained Cell version. */
  public CompletableFuture<ByteKey> verifyBackupPhysicalClosure(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    var digest = newBackupDigest();
    writeInventory(digest, primary);
    digest.update((byte) (current.isPresent() ? 1 : 0));
    current.ifPresent(binding -> writeInventory(digest, binding));
    var scan = new BackupPhysicalScan(scope, digest);
    return scan.table(primary, Optional.empty(), 0).thenCompose(ignored -> current
        .map(binding -> scan.table(binding, Optional.empty(), 0))
        .orElseGet(() -> CompletableFuture.completedFuture(null)))
        .thenApply(ignored -> ByteKey.copyOf(digest.digest()));
  }

  private final class BackupPhysicalScan {
    private final RequestScope scope;
    private final MessageDigest digest;
    private long rows;
    private long bytes;
    private int pages;

    private BackupPhysicalScan(RequestScope scope, MessageDigest digest) {
      this.scope = scope;
      this.digest = digest;
    }

    private CompletableFuture<Void> table(StorageTableBinding binding, Optional<ByteKey> after,
        int pageNumber) {
      active();
      if (++pages > BACKUP_SCAN_MAX_PAGES || pageNumber > BACKUP_SCAN_MAX_PAGES
          || rows > BACKUP_SCAN_MAX_ROWS || bytes > BACKUP_SCAN_MAX_BYTES) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      }
      Scan request = new Scan().setLimit(BACKUP_SCAN_ROWS + 1).setCaching(1)
          .setMaxResultSize(BACKUP_SCAN_BYTES).readAllVersions().addFamily(binding.family());
      after.ifPresent(cursor -> request.withStartRow(cursor.bytes(), false));
      return execute(scope, binding, table -> scanPage(table, binding, request, after))
          .thenComposeAsync(found -> continueTable(binding, pageNumber, found.more, found.cursor),
              BACKUP_CONTINUE);
    }

    private CompletableFuture<PhysicalScanPage> scanPage(AsyncTable<?> table,
        StorageTableBinding binding, Scan request, Optional<ByteKey> after) {
      var completion = new CompletableFuture<PhysicalScanPage>();
      var page = new PhysicalScanPage(after.orElse(null));
      var stoppedByCollector = new AtomicReference<Throwable>();
      advancedScanTable(table).scan(request, new AdvancedScanResultConsumer() {
        @Override
        public void onNext(Result[] results, AdvancedScanResultConsumer.ScanController controller) {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            stopPhysicalScan(scope, controller);
            return;
          }
          try {
            for (Result result : results) {
              if (!acceptPhysicalResult(binding, result, page, controller)) return;
            }
          } catch (BackendFailure failure) {
            stopPhysicalScan(controller, stoppedByCollector, failure);
          } catch (RuntimeException failure) {
            stopPhysicalScan(controller, stoppedByCollector, failure);
          }
        }

        @Override
        public void onHeartbeat(AdvancedScanResultConsumer.ScanController controller) {
          if (scope.isDeadlineExceeded() || scope.isClosed()) stopPhysicalScan(scope, controller);
        }

        @Override
        public void onError(Throwable error) {
          Throwable failure = stoppedByCollector.get();
          completion.completeExceptionally(failure == null ? HBaseFailures.classify(error) : failure);
        }

        @Override
        public void onComplete() {
          if (completion.isDone()) return;
          Throwable failure = stoppedByCollector.get();
          if (failure != null) {
            completion.completeExceptionally(failure);
          } else if (scope.isDeadlineExceeded() || scope.isClosed()) {
            completion.completeExceptionally(new BackendFailure(scope.isDeadlineExceeded()
                ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
          } else {
            completion.complete(page);
          }
        }
      });
      return completion;
    }

    private boolean acceptPhysicalResult(StorageTableBinding binding, Result result,
        PhysicalScanPage page, AdvancedScanResultConsumer.ScanController controller)
        throws BackendFailure {
      long rowBytes = encodedResultBytes(result);
      if (!page.budget.tryAdd(rowBytes)) {
        page.more = true;
        controller.terminate();
        return false;
      }
      if (rows >= BACKUP_SCAN_MAX_ROWS || bytes > BACKUP_SCAN_MAX_BYTES - rowBytes) {
        throw new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
      }
      byte[] row = result.getRow();
      if (row == null || row.length == 0) {
        throw new IllegalStateException("KV closure scan returned a row without an identity");
      }
      ByteKey identity = ByteKey.copyOf(row);
      if (page.cursor != null && page.cursor.compareTo(identity) >= 0) {
        throw new IllegalStateException("KV closure scan cursor did not advance");
      }
      binding.codec().decode(row);
      validateBackupRow(binding, row, result, rowKind(binding));
      long digestedBytes = digestRow(binding, row, result);
      if (digestedBytes != rowBytes) throw new IllegalStateException("KV scan byte accounting differs");
      rows = Math.addExact(rows, 1);
      bytes = Math.addExact(bytes, rowBytes);
      page.cursor = identity;
      return true;
    }

    private CompletableFuture<Void> continueTable(StorageTableBinding binding, int pageNumber,
        boolean more, ByteKey cursor) {
      if (!more) return CompletableFuture.completedFuture(null);
      if (cursor == null) {
        return CompletableFuture.failedFuture(new IllegalStateException("KV closure scan has no continuation"));
      }
      return table(binding, Optional.of(cursor), pageNumber + 1);
    }

    private void active() {
      if (scope.isClosed() || scope.isCancelled() || scope.isDeadlineExceeded()) {
        throw new CompletionException(new BackendFailure(scope.isDeadlineExceeded()
            ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
      }
    }

    private long digestRow(StorageTableBinding binding, byte[] row, Result result) {
      Cell[] cells = result.rawCells();
      if (cells == null || cells.length == 0) {
        throw new IllegalStateException("KV closure scan returned a row without Cells");
      }
      digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(row.length).array());
      digest.update(row);
      digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(cells.length).array());
      long encodedBytes = row.length;
      for (Cell cell : cells) {
        if (!CellUtil.matchingFamily(cell, binding.family())) {
          throw new IllegalStateException("KV closure scan escaped its bound column family");
        }
        byte[] family = CellUtil.cloneFamily(cell);
        byte[] qualifier = CellUtil.cloneQualifier(cell);
        byte[] value = CellUtil.cloneValue(cell);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(family.length).array());
        digest.update(family);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(qualifier.length).array());
        digest.update(qualifier);
        digest.update(ByteBuffer.allocate(Long.BYTES + 1).putLong(cell.getTimestamp())
            .put(cell.getTypeByte()).array());
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
        digest.update(value);
        encodedBytes = Math.addExact(encodedBytes,
            family.length + (long) qualifier.length + value.length + Long.BYTES + 1);
      }
      return encodedBytes;
    }

    private long encodedResultBytes(Result result) {
      byte[] row = result.getRow();
      Cell[] cells = result.rawCells();
      if (row == null || row.length == 0 || cells == null || cells.length == 0) {
        throw new IllegalStateException("KV closure scan returned a row without bounded cell data");
      }
      long encodedBytes = row.length;
      for (Cell cell : cells) {
        encodedBytes = Math.addExact(encodedBytes, (cell.getFamilyLength() & 0xffL)
            + (cell.getQualifierLength() & 0xffffL) + (long) cell.getValueLength()
            + Long.BYTES + 1);
      }
      return encodedBytes;
    }

    private final class PhysicalScanPage {
      private ByteKey cursor;
      private final BackupPageBudget budget = new BackupPageBudget();
      private boolean more;

      private PhysicalScanPage(ByteKey cursor) { this.cursor = cursor; }
    }

    private void stopPhysicalScan(RequestScope requestScope,
        AdvancedScanResultConsumer.ScanController controller) {
      if (requestScope.isDeadlineExceeded()) requestScope.cancel();
      controller.terminate();
    }

    private void stopPhysicalScan(AdvancedScanResultConsumer.ScanController controller,
        AtomicReference<Throwable> stoppedByCollector, Throwable failure) {
      stoppedByCollector.compareAndSet(null, failure);
      try {
        controller.terminate();
      } catch (RuntimeException terminationFailure) {
        failure.addSuppressed(terminationFailure);
      }
    }
  }

  static final class BackupPageBudget {
    private long bytes;
    private int rows;

    boolean tryAdd(long rowBytes) throws BackendFailure {
      if (rowBytes <= 0) throw new IllegalArgumentException("KV scan row must have positive encoded size");
      if (rowBytes > BACKUP_SCAN_BYTES) {
        throw new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
      }
      if (rows >= BACKUP_SCAN_ROWS || bytes > BACKUP_SCAN_BYTES - rowBytes) return false;
      bytes = Math.addExact(bytes, rowBytes);
      rows++;
      return true;
    }
  }

  @SuppressWarnings("unchecked")
  private static AsyncTable<AdvancedScanResultConsumer> advancedScanTable(AsyncTable<?> table) {
    return (AsyncTable<AdvancedScanResultConsumer>) table;
  }

  private void validateBackupRow(StorageTableBinding binding, byte[] row, Result result,
      RowFenceMessages.RowKind expectedKind) {
    validateQualifiers(binding, result, expectedKind);
    byte[] guardQualifier = guardQualifier(expectedKind);
    var metadata = indexCells(cells(result, METADATA), "duplicate KV metadata timestamp");
    var guards = indexCells(cells(result, guardQualifier), "duplicate KV fence timestamp");
    var values = indexCells(cells(result, VALUE), "duplicate KV value timestamp");
    for (var entry : guards.entrySet()) {
      long timestamp = entry.getKey();
      RowFenceMessages.Fence fence = MaterializationAlarmSignals.persistedDecode(
          () -> RowFenceMessages.decode(copyFence(entry.getValue())));
      if (fence.rowKind() != expectedKind
          || RevisionTimestamp.timestamp(fence.revision()) != timestamp) {
        throw MaterializationAlarmSignals.corrupt("KV closure row fence does not match its table or timestamp");
      }
      if (fence.state() == RowFenceMessages.State.PRESENT) {
        verifyFenceData(binding, row, result, fence);
      } else if (metadata.containsKey(timestamp) || values.containsKey(timestamp)) {
        throw MaterializationAlarmSignals.corrupt("retired KV fence still has data at its revision");
      }
    }
    for (var entry : metadata.entrySet()) {
      if (!guards.containsKey(entry.getKey())) {
        throw MaterializationAlarmSignals.corrupt("KV metadata version has no durable row fence");
      }
    }
    for (var entry : values.entrySet()) {
      if (!metadata.containsKey(entry.getKey()) || !guards.containsKey(entry.getKey())) {
        throw MaterializationAlarmSignals.corrupt("KV value version has no metadata or durable row fence");
      }
    }
  }

  private static Map<Long, Cell> indexCells(List<Cell> cells, String error) {
    var indexed = new HashMap<Long, Cell>();
    for (Cell cell : cells) {
      if (indexed.put(cell.getTimestamp(), cell) != null) {
        throw MaterializationAlarmSignals.corrupt(error);
      }
    }
    return indexed;
  }

  private static RowFenceMessages.RowKind rowKind(StorageTableBinding binding) {
    return switch (binding.layout()) {
      case HISTORY -> RowFenceMessages.RowKind.HISTORY;
      case CURRENT -> RowFenceMessages.RowKind.CURRENT;
      case NATIVE -> RowFenceMessages.RowKind.NATIVE;
    };
  }

  private static void writeInventory(MessageDigest digest, StorageTableBinding binding) {
    writeBytes(digest, binding.table().getNameAsString().getBytes(StandardCharsets.UTF_8));
    writeBytes(digest, binding.family());
    writeBytes(digest, binding.layout().name().getBytes(StandardCharsets.UTF_8));
    var profile = binding.codec().saltProfile();
    writeBytes(digest, profile.strategyId().getBytes(StandardCharsets.UTF_8));
    digest.update(ByteBuffer.allocate(3 * Integer.BYTES).putInt(profile.encodingVersion())
        .putInt(profile.bucketCount()).putInt(profile.saltWidthBytes()).array());
  }

  private static MessageDigest newBackupDigest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void writeBytes(MessageDigest digest, byte[] bytes) {
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
    digest.update(bytes);
  }

  private record Descriptors(TableDescriptor primary, Optional<TableDescriptor> current) {}

  /** Rejects mixed or unowned tables before a group can be made ready for writes. */
  static void validateTableGroupDescriptors(SystemTableBinding system, TableDescriptor systemTable,
      StorageTableBinding primary, TableDescriptor primaryTable, Optional<TableDescriptor> currentTable) {
    system.validate(systemTable);
    String expectedLayout = switch (primary.layout()) {
      case HISTORY -> "SEPARATE_HISTORY_TABLE";
      case NATIVE -> "NATIVE_CELL_VERSIONS";
      case CURRENT -> throw new IllegalArgumentException("current table cannot be the primary history");
    };
    String cluster = systemTable.getValue("etcdhbase.m0.backend-cluster-id");
    String plan = systemTable.getValue("etcdhbase.m0.plan-fingerprint");
    String schema = systemTable.getValue("etcdhbase.m0.schema-version");
    String salt = systemTable.getValue("etcdhbase.m0.salt-profile-id");
    if (cluster == null || cluster.isBlank() || plan == null || !plan.matches("[0-9a-f]{64}")
        || !"1".equals(schema) || salt == null || salt.isBlank()
        || !expectedLayout.equals(systemTable.getValue("etcdhbase.m0.history-layout"))
        || (primary.layout() == StorageTableBinding.Layout.HISTORY) != currentTable.isPresent()) {
      throw new IllegalArgumentException("system table lacks matching group provisioning metadata");
    }
    validateDataOwner(system, primaryTable, cluster, plan, schema, salt, expectedLayout);
    currentTable.ifPresent(table -> validateDataOwner(
        system, table, cluster, plan, schema, salt, expectedLayout));
    if (system.table().equals(primaryTable.getTableName())
        || currentTable.filter(table -> table.getTableName().equals(system.table())
            || table.getTableName().equals(primaryTable.getTableName())).isPresent()) {
      throw new IllegalArgumentException("table group physical tables must be distinct");
    }
  }

  private static void validateDataOwner(SystemTableBinding system, TableDescriptor table,
      String cluster, String plan, String schema, String salt, String expectedLayout) {
    if (!system.table().getNamespaceAsString().equals(table.getTableName().getNamespaceAsString())
        || !system.tableGroupId().equals(table.getValue("etcdhbase.m0.table-group-id"))
        || !cluster.equals(table.getValue("etcdhbase.m0.backend-cluster-id"))
        || !plan.equals(table.getValue("etcdhbase.m0.plan-fingerprint"))
        || !schema.equals(table.getValue("etcdhbase.m0.schema-version"))
        || !salt.equals(table.getValue("etcdhbase.m0.salt-profile-id"))
        || !expectedLayout.equals(table.getValue("etcdhbase.m0.history-layout"))) {
      throw new IllegalArgumentException("data table does not belong to the configured table group");
    }
  }

  @Override
  public CompletableFuture<Void> preflight(PreparedCandidate candidate, RequestScope scope) {
    Objects.requireNonNull(candidate, "candidate");
    long revision = candidate.record().metadata().modificationRevision();
    byte[] primaryRow;
    try {
      primaryRow = primary.codec().encode(candidate.record().key(), revision);
      current.ifPresent(binding -> binding.codec().encode(candidate.record().key(), revision));
    } catch (RuntimeException invalidKey) {
      return CompletableFuture.failedFuture(invalidKey);
    }
    if (primary.layout() != StorageTableBinding.Layout.NATIVE) {
      return CompletableFuture.completedFuture(null);
    }
    return readNativeState(primaryRow, nativeVersionLimit + 1, scope).thenApply(observed -> {
      int versions = cells(observed.versions(), METADATA).size();
      if (versions >= nativeVersionLimit) {
        throw new CompletionException(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      }
      return null;
    });
  }

  @Override
  public CompletableFuture<MaterializationStore.ApplyResult> applySelected(
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope) {
    Objects.requireNonNull(decision, "decision");
    Objects.requireNonNull(candidate, "candidate");
    validateSelected(decision, candidate);
    if (primary.layout() == StorageTableBinding.Layout.NATIVE) {
      return applyNative(decision, candidate, scope, 0);
    }
    return applyHistory(decision, candidate, scope, 0).thenCompose(historyResult ->
        applyCurrent(decision, candidate, scope, 0).thenApply(currentResult ->
            combine(historyResult, currentResult)));
  }

  private CompletableFuture<MaterializationStore.ApplyResult> applyHistory(
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope, int attempt) {
    if (attempt >= MAX_CAS_ATTEMPTS) return resourceLimit();
    StorageTableBinding history = primary;
    byte[] row = history.codec().encode(candidate.record().key(), decision.revision());
    return readRow(history, row, 1, scope).thenCompose(result ->
        MaterializationAlarmSignals.observeIntegrity(
            () -> observedFence(history, row, result, RowFenceMessages.RowKind.HISTORY),
            row, maintenanceAlarms, scope))
        .thenCompose(observed -> continueHistory(
            history, row, observed, decision, candidate, scope, attempt));
  }

  private CompletableFuture<MaterializationStore.ApplyResult> continueHistory(
      StorageTableBinding history, byte[] row, Optional<ObservedFence> observed,
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope, int attempt) {
    if (observed.isPresent()) {
      RowFenceMessages.Fence fence = observed.orElseThrow().fence();
      if (!sameFence(fence, decision, candidate)) {
        throw new CompletionException(
            new IllegalStateException("history row is fenced by another version"));
      }
      // observedFence validates the stored bytes against the fence; sameFence binds that
      // validated result to the selected candidate without copying and hashing cells again.
      return CompletableFuture.completedFuture(MaterializationStore.ApplyResult.ALREADY_APPLIED);
    }
    StorageTableBinding currentBinding = current.orElseThrow();
    byte[] currentRow = currentBinding.codec().encode(candidate.record().key(), decision.revision());
    return readValidatedFence(currentBinding, currentRow, RowFenceMessages.RowKind.CURRENT, scope)
        .thenCompose(currentFence -> applyMissingHistory(
            history, row, currentFence, decision, candidate, scope, attempt));
  }

  private CompletableFuture<MaterializationStore.ApplyResult> applyMissingHistory(
      StorageTableBinding history, byte[] row, Optional<ObservedFence> currentFence,
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope, int attempt) {
    if (currentFence.filter(value -> value.fence().appliedSequence()
        >= decision.sequence()).isPresent()) {
      throw new CompletionException(new IllegalStateException(
          "selected history row is missing behind an equal or newer current fence"));
    }
    return mutateRow(history, row, Optional.empty(), HISTORY_GUARD,
        RowFenceMessages.RowKind.HISTORY, decision, candidate, 0, scope)
        .thenCompose(updated -> updated
            ? CompletableFuture.completedFuture(MaterializationStore.ApplyResult.APPLIED)
            : applyHistory(decision, candidate, scope, attempt + 1));
  }

  private CompletableFuture<MaterializationStore.ApplyResult> applyCurrent(
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope, int attempt) {
    if (attempt >= MAX_CAS_ATTEMPTS) return resourceLimit();
    StorageTableBinding binding = current.orElseThrow();
    byte[] row = binding.codec().encode(candidate.record().key(), decision.revision());
    return readRow(binding, row, 1, scope).thenCompose(result ->
        MaterializationAlarmSignals.observeIntegrity(
            () -> observedFence(binding, row, result, RowFenceMessages.RowKind.CURRENT),
            row, maintenanceAlarms, scope))
        .thenCompose(observed -> continueCurrent(
            binding, row, observed, decision, candidate, scope, attempt));
  }

  private CompletableFuture<MaterializationStore.ApplyResult> continueCurrent(
      StorageTableBinding binding, byte[] row, Optional<ObservedFence> observed,
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope, int attempt) {
    if (observed.isPresent()) {
      RowFenceMessages.Fence fence = observed.orElseThrow().fence();
      if (fence.appliedSequence() > decision.sequence()) {
        return CompletableFuture.completedFuture(MaterializationStore.ApplyResult.CURRENT_SUPERSEDED);
      }
      if (fence.appliedSequence() == decision.sequence()) {
        if (!sameFence(fence, decision, candidate)) {
          throw new CompletionException(new IllegalStateException("current row sequence conflicts"));
        }
        return CompletableFuture.completedFuture(MaterializationStore.ApplyResult.ALREADY_APPLIED);
      }
    }
    Optional<byte[]> expected = observed.map(value -> value.encoded().clone());
    return mutateRow(binding, row, expected, CURRENT_FENCE,
        RowFenceMessages.RowKind.CURRENT, decision, candidate,
        observed.map(value -> value.fence().maintenanceGeneration()).orElse(0L), scope)
        .thenCompose(updated -> updated
            ? CompletableFuture.completedFuture(MaterializationStore.ApplyResult.APPLIED)
            : applyCurrent(decision, candidate, scope, attempt + 1));
  }

  private CompletableFuture<MaterializationStore.ApplyResult> applyNative(
      CommitDecision decision, PreparedCandidate candidate, RequestScope scope, int attempt) {
    if (attempt >= MAX_CAS_ATTEMPTS) return resourceLimit();
    byte[] row = primary.codec().encode(candidate.record().key(), decision.revision());
    return readNativeState(row, nativeVersionLimit, scope).thenCompose(observed -> {
      if (observed.fence().isPresent()) {
        RowFenceMessages.Fence fence = observed.fence().orElseThrow().fence();
        if (fence.appliedSequence() > decision.sequence()) {
          return CompletableFuture.completedFuture(MaterializationStore.ApplyResult.CURRENT_SUPERSEDED);
        }
        if (fence.appliedSequence() == decision.sequence()) {
          if (!sameFence(fence, decision, candidate)) {
            throw new CompletionException(new IllegalStateException("native row sequence conflicts"));
          }
          return CompletableFuture.completedFuture(MaterializationStore.ApplyResult.ALREADY_APPLIED);
        }
      }
      int versions = cells(observed.versions(), METADATA).size();
      if (versions >= nativeVersionLimit) return resourceLimit();
      Optional<byte[]> expected = observed.fence().map(value -> value.encoded().clone());
      return mutateRow(primary, row, expected, CURRENT_FENCE,
          RowFenceMessages.RowKind.NATIVE, decision, candidate,
          observed.fence().map(value -> value.fence().maintenanceGeneration()).orElse(0L), scope)
          .thenCompose(updated -> updated
              ? CompletableFuture.completedFuture(MaterializationStore.ApplyResult.APPLIED)
              : applyNative(decision, candidate, scope, attempt + 1));
    });
  }

  CompletableFuture<NativeRowState> readNativeState(
      byte[] row, int versions, RequestScope scope) {
    return readNativeState(row, versions, scope, 0);
  }

  private CompletableFuture<NativeRowState> readNativeState(
      byte[] row, int versions, RequestScope scope, int attempt) {
    if (attempt >= MAX_CAS_ATTEMPTS) return resourceLimit();
    CompletableFuture<Result> readVersions;
    try {
      Get get = new Get(row).setConsistency(Consistency.STRONG).readVersions(versions)
          .addColumn(primary.family(), METADATA)
          .addColumn(primary.family(), CURRENT_FENCE);
      readVersions = execute(scope, primary, table -> table.get(get));
    } catch (IOException failure) {
      return CompletableFuture.failedFuture(HBaseFailures.classify(failure));
    }
    return readVersions.thenCompose(result ->
        observeNativeState(row, versions, scope, attempt, result));
  }

  private CompletableFuture<NativeRowState> observeNativeState(
      byte[] row, int versions, RequestScope scope, int attempt, Result result) {
    return MaterializationAlarmSignals.observeIntegrity(
        () -> observedNativeFence(result), row, maintenanceAlarms, scope)
        .thenCompose(observed -> readObservedNativeVersion(
            row, versions, scope, attempt, result, observed));
  }

  private CompletableFuture<NativeRowState> readObservedNativeVersion(
      byte[] row, int versions, RequestScope scope, int attempt, Result result,
      Optional<ObservedFence> observed) {
    if (observed.isEmpty()) {
      return CompletableFuture.completedFuture(new NativeRowState(result, Optional.empty()));
    }
    ObservedFence fence = observed.orElseThrow();
    return readNativeVersion(row, fence.fence().revision(), scope).thenCompose(latest ->
        reconcileNativeVersion(row, versions, scope, attempt, result, observed, latest));
  }

  private CompletableFuture<NativeRowState> reconcileNativeVersion(
      byte[] row, int versions, RequestScope scope, int attempt, Result result,
      Optional<ObservedFence> observed, Result latest) {
    ObservedFence fence = observed.orElseThrow();
    long timestamp = RevisionTimestamp.timestamp(fence.fence().revision());
    Cell laterFence = cellAt(latest, CURRENT_FENCE, timestamp);
    // GC may replace or delete this fence between the two row snapshots.
    if (laterFence == null || !CellUtil.matchingValue(laterFence, fence.encoded())) {
      return readNativeState(row, versions, scope, attempt + 1);
    }
    return MaterializationAlarmSignals.observeIntegrity(() -> {
      verifyFenceData(primary, row, latest, fence.fence());
      return new NativeRowState(result, observed);
    }, row, maintenanceAlarms, scope);
  }

  CompletableFuture<Result> readNativeVersion(byte[] row, long revision, RequestScope scope) {
    long timestamp = RevisionTimestamp.timestamp(revision);
    try {
      Get get = new Get(row).setConsistency(Consistency.STRONG)
          .setTimeRange(timestamp, Math.addExact(timestamp, 1))
          .addFamily(primary.family());
      return execute(scope, primary, table -> table.get(get));
    } catch (IOException | ArithmeticException failure) {
      return CompletableFuture.failedFuture(HBaseFailures.classify(failure));
    }
  }

  Optional<ObservedFence> observedNativeFence(Result versions) {
    if (versions.isEmpty()) return Optional.empty();
    validateQualifiers(primary, versions, RowFenceMessages.RowKind.NATIVE);
    List<Cell> metadataVersions = cells(versions, METADATA);
    List<Cell> fenceVersions = cells(versions, CURRENT_FENCE);
    Cell guard = latestCell(versions, CURRENT_FENCE);
    byte[] encoded = guard == null ? null
        : MaterializationAlarmSignals.persistedDecode(() -> copyFence(guard));
    RowFenceMessages.Fence fence = encoded == null ? null
        : MaterializationAlarmSignals.persistedDecode(() -> RowFenceMessages.decode(encoded));
    if (fence != null) {
      if (fence.rowKind() != RowFenceMessages.RowKind.NATIVE) {
        throw MaterializationAlarmSignals.corrupt("native row fence kind differs from its layout");
      }
      // A retired fence is a durable refusal, not evidence that the stored row is corrupt.
      requirePresent(fence);
    }
    if (metadataVersions.size() != fenceVersions.size()) {
      throw MaterializationAlarmSignals.corrupt(
          "native metadata and fence versions are not aligned");
    }
    Map<Long, Cell> metadataByTimestamp = indexNativeMetadata(metadataVersions);
    long previousSequence = 0;
    for (Cell fenceCell : fenceVersions.stream()
        .sorted(java.util.Comparator.comparingLong(Cell::getTimestamp)).toList()) {
      previousSequence = validateNativeVersion(
          fenceCell, guard, fence, metadataByTimestamp, previousSequence);
    }
    return retainedNativeFence(versions, metadataVersions, guard, fence, encoded);
  }

  private static Map<Long, Cell> indexNativeMetadata(List<Cell> metadataVersions) {
    Map<Long, Cell> metadataByTimestamp = new java.util.HashMap<>();
    for (Cell metadata : metadataVersions) {
      if (metadataByTimestamp.put(metadata.getTimestamp(), metadata) != null) {
        throw MaterializationAlarmSignals.corrupt(
            "native metadata versions contain a duplicate timestamp");
      }
    }
    return metadataByTimestamp;
  }

  private static long validateNativeVersion(Cell fenceCell, Cell guard,
      RowFenceMessages.Fence fence, Map<Long, Cell> metadataByTimestamp, long previousSequence) {
    RowFenceMessages.Fence versionFence;
    if (fenceCell == guard) {
      versionFence = fence;
    } else {
      byte[] encodedFence = MaterializationAlarmSignals.persistedDecode(() -> copyFence(fenceCell));
      versionFence = MaterializationAlarmSignals.persistedDecode(
          () -> RowFenceMessages.decode(encodedFence));
    }
    Cell metadata = metadataByTimestamp.get(fenceCell.getTimestamp());
    if (metadata == null || versionFence.rowKind() != RowFenceMessages.RowKind.NATIVE
        || versionFence.state() != RowFenceMessages.State.PRESENT
        || versionFence.revision() != MaterializationAlarmSignals.persistedDecode(
            () -> RevisionTimestamp.revision(fenceCell.getTimestamp()))
        || versionFence.appliedSequence() <= previousSequence
        || decodePersistedMetadata(metadata).modificationRevision() != versionFence.revision()) {
      throw MaterializationAlarmSignals.corrupt(
          "native version fence does not match its metadata version");
    }
    return versionFence.appliedSequence();
  }

  private Optional<ObservedFence> retainedNativeFence(Result versions, List<Cell> metadataVersions,
      Cell guard, RowFenceMessages.Fence fence, byte[] encoded) {
    if (guard == null) {
      if (!metadataVersions.isEmpty() || !cells(versions, VALUE).isEmpty()) {
        throw MaterializationAlarmSignals.corrupt("native row data is missing its durable fence");
      }
      return Optional.empty();
    }
    long timestamp = MaterializationAlarmSignals.persistedDecode(
        () -> RevisionTimestamp.timestamp(fence.revision()));
    Cell timestampFence = cellAt(versions, CURRENT_FENCE, timestamp);
    if (timestampFence == null || !Arrays.equals(
        MaterializationAlarmSignals.persistedDecode(() -> copyFence(timestampFence)), encoded)) {
      throw MaterializationAlarmSignals.corrupt(
          "latest native fence differs from its retained version");
    }
    return Optional.of(new ObservedFence(fence, encoded));
  }

  private CompletableFuture<Optional<ObservedFence>> readValidatedFence(
      StorageTableBinding binding, byte[] row, RowFenceMessages.RowKind kind, RequestScope scope) {
    return readRow(binding, row, 1, scope).thenCompose(result ->
        MaterializationAlarmSignals.observeIntegrity(
            () -> observedFence(binding, row, result, kind), row, maintenanceAlarms, scope));
  }

  Optional<ObservedFence> observedFence(
      StorageTableBinding binding, byte[] row, Result result, RowFenceMessages.RowKind expectedKind) {
    if (result.isEmpty()) return Optional.empty();
    validateQualifiers(binding, result, expectedKind);
    byte[] guardQualifier = guardQualifier(expectedKind);
    Cell guard = latestCell(result, guardQualifier);
    if (guard == null) {
      if (!cells(result, METADATA).isEmpty() || !cells(result, VALUE).isEmpty()) {
        throw MaterializationAlarmSignals.corrupt("M2 row data is missing its durable fence");
      }
      return Optional.empty();
    }
    byte[] encoded = MaterializationAlarmSignals.persistedDecode(() -> copyFence(guard));
    RowFenceMessages.Fence fence = MaterializationAlarmSignals.persistedDecode(
        () -> RowFenceMessages.decode(encoded));
    if (fence.rowKind() != expectedKind) {
      throw MaterializationAlarmSignals.corrupt("row fence kind does not match its table layout");
    }
    requirePresent(fence);
    verifyFenceData(binding, row, result, fence);
    return Optional.of(new ObservedFence(fence, encoded));
  }

  private void verifyFenceData(StorageTableBinding binding, byte[] row, Result result,
      RowFenceMessages.Fence fence) {
    long timestamp = MaterializationAlarmSignals.persistedDecode(
        () -> RevisionTimestamp.timestamp(fence.revision()));
    Cell guard = cellAt(result, guardQualifier(fence.rowKind()), timestamp);
    if (guard == null || !Arrays.equals(MaterializationAlarmSignals.persistedDecode(
        () -> copyFence(guard)), RowFenceMessages.encode(fence))) {
      throw MaterializationAlarmSignals.corrupt("row fence is missing from its revision timestamp");
    }
    Cell metadata = cellAt(result, METADATA, timestamp);
    if (metadata == null) {
      throw MaterializationAlarmSignals.corrupt("row fence points to missing metadata");
    }
    byte[] encodedMetadata = MaterializationAlarmSignals.persistedDecode(
        () -> copyMetadata(metadata));
    StorageMetadata storageMetadata = MaterializationAlarmSignals.persistedDecode(
        () -> StorageMessages.decodeMetadata(encodedMetadata));
    if (storageMetadata.modificationRevision() != fence.revision()) {
      throw MaterializationAlarmSignals.corrupt("row fence revision differs from stored metadata");
    }
    var decodedRow = binding.codec().decode(row);
    if (decodedRow.revision().isPresent()
        && decodedRow.revision().getAsLong() != fence.revision()) {
      throw MaterializationAlarmSignals.corrupt(
          "history row revision differs from its row fence");
    }
    ByteKey key = decodedRow.key();
    Optional<byte[]> value = Optional.empty();
    if (storageMetadata.state() == StorageMetadata.State.LIVE) {
      Cell valueCell = cellAt(result, VALUE, timestamp);
      if (valueCell == null) {
        throw MaterializationAlarmSignals.corrupt("fenced live row is missing its value");
      }
      value = Optional.of(MaterializationAlarmSignals.persistedDecode(
          () -> copyValuePayload(valueCell)));
    } else if (cellAt(result, VALUE, timestamp) != null) {
      throw MaterializationAlarmSignals.corrupt(
          "fenced tombstone contains a value at its revision");
    }
    Optional<byte[]> valueSnapshot = value;
    StoredRecord record = MaterializationAlarmSignals.persistedDecode(
        () -> StorageMessages.decode(key, encodedMetadata, valueSnapshot));
    PreparedCandidate reconstructed = MaterializationAlarmSignals.persistedDecode(
        () -> new PreparedCandidate(fence.transactionId(), fence.ownerEpoch(), fence.baseSequence(),
            fence.revision() - 1, record));
    if (!reconstructed.contentDigest().equals(fence.contentDigest())) {
      throw MaterializationAlarmSignals.corrupt("row fence content digest differs from stored data");
    }
  }

  private CompletableFuture<Boolean> mutateRow(StorageTableBinding binding, byte[] row,
      Optional<byte[]> expectedFence, byte[] guardQualifier, RowFenceMessages.RowKind rowKind,
      CommitDecision decision, PreparedCandidate candidate, long generation, RequestScope scope) {
    long timestamp = RevisionTimestamp.timestamp(decision.revision());
    byte[] family = binding.family();
    byte[] metadata = StorageMessages.metadata(candidate.record().metadata());
    var fence = new RowFenceMessages.Fence(rowKind, RowFenceMessages.State.PRESENT,
        decision.sequence(), candidate.transactionId(), decision.revision(), candidate.contentDigest(),
        generation, candidate.ownerEpoch(), candidate.baseSequence());
    Put put = new Put(row).setDurability(Durability.SYNC_WAL)
        .addColumn(family, METADATA, timestamp, metadata)
        .addColumn(family, guardQualifier, timestamp, RowFenceMessages.encode(fence));
    if (candidate.record().hasValue()) {
      put.addColumn(family, VALUE, timestamp, StorageMessages.value(candidate.record()));
    }
    try {
      RowMutations mutations = RowMutations.of(List.of(put));
      var condition = CheckAndMutate.newBuilder(row);
      if (expectedFence.isPresent()) {
        condition.ifEquals(family, guardQualifier, expectedFence.orElseThrow());
      } else {
        condition.ifNotExists(family, guardQualifier);
      }
      CommitControlStore writerControl = backupWriterControl;
      if (writerControl == null) {
        return mutateRowAdmitted(binding, row, condition, mutations, row, scope);
      }
      return BackupWriterTicketWork.runForCurrentOwner(writerControl, backupWriterTableGroupId,
          BackupWriterTicket.Kind.OWNER_MUTATION, scope, admitted ->
              mutateRowAdmitted(binding, row, condition, mutations, row, admitted));
    } catch (IOException failure) {
      return CompletableFuture.failedFuture(HBaseFailures.classify(failure));
    }
  }

  private CompletableFuture<Boolean> mutateRowAdmitted(StorageTableBinding binding, byte[] row,
      CheckAndMutate.Builder condition, RowMutations mutations, byte[] alarmRow, RequestScope scope) {
    return execute(scope, binding, table -> table.checkAndMutate(condition.build(mutations)))
        .thenApply(result -> result.isSuccess())
        .exceptionallyCompose(failure -> MaterializationAlarmSignals.propagateWriteFailure(
            failure, alarmRow, maintenanceAlarms, scope));
  }

  CompletableFuture<Result> readRow(
      StorageTableBinding binding, byte[] row, int versions, RequestScope scope) {
    try {
      Get get = new Get(row).setConsistency(Consistency.STRONG).readVersions(versions)
          .addFamily(binding.family());
      return execute(scope, binding, table -> table.get(get));
    } catch (IOException failure) {
      return CompletableFuture.failedFuture(HBaseFailures.classify(failure));
    }
  }

  <T> CompletableFuture<T> execute(RequestScope scope, StorageTableBinding binding,
      Function<AsyncTable<?>, CompletableFuture<T>> operation) {
    return HBaseRequestCompletion.startRequest(scope, () -> {
      long timeout = Math.max(1, Math.min(TimeUnit.SECONDS.toNanos(30), scope.remainingDeadlineNanos()));
      AsyncTable<?> table = connection.getTableBuilder(binding.table())
          .setOperationTimeout(timeout, TimeUnit.NANOSECONDS)
          .setRpcTimeout(timeout, TimeUnit.NANOSECONDS).build();
      return operation.apply(table);
    });
  }

  private static void validateSelected(CommitDecision decision, PreparedCandidate candidate) {
    if (!decision.containsKeyChanges() || !decision.transactionId().equals(candidate.transactionId())
        || decision.baseRevision() != candidate.baseRevision()
        || decision.sequence() != Math.addExact(candidate.baseSequence(), 1)
        || decision.revision() != candidate.record().metadata().modificationRevision()) {
      throw new IllegalArgumentException("candidate does not belong to the selected decision");
    }
  }

  private static boolean sameFence(
      RowFenceMessages.Fence fence, CommitDecision decision, PreparedCandidate candidate) {
    // Callers validate persisted row bytes before comparing the fence to the selected candidate.
    return fence.appliedSequence() == decision.sequence()
        && fence.revision() == decision.revision()
        && fence.transactionId().equals(candidate.transactionId())
        && fence.ownerEpoch() == candidate.ownerEpoch()
        && fence.baseSequence() == candidate.baseSequence()
        && fence.contentDigest().equals(candidate.contentDigest());
  }

  private static void requirePresent(RowFenceMessages.Fence fence) {
    if (fence.state() != RowFenceMessages.State.PRESENT) {
      throw new IllegalStateException("retired row guard permanently rejects late materialization");
    }
  }

  static byte[] copyMetadata(Cell cell) {
    StorageMessages.requireMetadataLength(cell.getValueLength());
    return CellUtil.cloneValue(cell);
  }

  static byte[] copyValuePayload(Cell cell) {
    StorageMessages.requireValuePayloadLength(cell.getValueLength());
    return CellUtil.cloneValue(cell);
  }

  static byte[] copyFence(Cell cell) {
    RowFenceMessages.requireEncodedLength(cell.getValueLength());
    return CellUtil.cloneValue(cell);
  }

  private static byte[] guardQualifier(RowFenceMessages.RowKind kind) {
    return kind == RowFenceMessages.RowKind.HISTORY ? HISTORY_GUARD : CURRENT_FENCE;
  }

  private static List<Cell> cells(Result row, byte[] qualifier) {
    if (row == null || row.rawCells() == null) return List.of();
    return Arrays.stream(row.rawCells())
        .filter(cell -> matchesQualifier(cell, qualifier)).toList();
  }

  private static Cell latestCell(Result row, byte[] qualifier) {
    return cells(row, qualifier).stream().max(java.util.Comparator.comparingLong(Cell::getTimestamp))
        .orElse(null);
  }

  private static Cell cellAt(Result row, byte[] qualifier, long timestamp) {
    return cells(row, qualifier).stream().filter(cell -> cell.getTimestamp() == timestamp)
        .findFirst().orElse(null);
  }

  private static boolean matchesQualifier(Cell cell, byte[] qualifier) {
    return cell.getQualifierLength() == qualifier.length
        && CellUtil.matchingQualifier(cell, qualifier);
  }

  static void validateQualifiers(
      StorageTableBinding binding, Result row, RowFenceMessages.RowKind kind) {
    byte[] family = binding.family();
    byte[] guard = guardQualifier(kind);
    for (Cell cell : row.rawCells()) {
      if (!CellUtil.matchingFamily(cell, family)) {
        throw MaterializationAlarmSignals.corrupt("M2 row contains an unexpected column family");
      }
      if (!matchesQualifier(cell, METADATA) && !matchesQualifier(cell, VALUE)
          && !matchesQualifier(cell, guard)) {
        throw MaterializationAlarmSignals.corrupt("M2 row contains an unknown qualifier");
      }
    }
  }

  private static StorageMetadata decodePersistedMetadata(Cell cell) {
    byte[] encoded = MaterializationAlarmSignals.persistedDecode(() -> copyMetadata(cell));
    return MaterializationAlarmSignals.persistedDecode(
        () -> StorageMessages.decodeMetadata(encoded));
  }

  private static MaterializationStore.ApplyResult combine(
      MaterializationStore.ApplyResult history, MaterializationStore.ApplyResult current) {
    if (history == MaterializationStore.ApplyResult.CURRENT_SUPERSEDED
        || current == MaterializationStore.ApplyResult.CURRENT_SUPERSEDED) {
      return MaterializationStore.ApplyResult.CURRENT_SUPERSEDED;
    }
    if (history == MaterializationStore.ApplyResult.APPLIED
        || current == MaterializationStore.ApplyResult.APPLIED) {
      return MaterializationStore.ApplyResult.APPLIED;
    }
    return MaterializationStore.ApplyResult.ALREADY_APPLIED;
  }

  private static <T> CompletableFuture<T> resourceLimit() {
    return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
  }

  record ObservedFence(RowFenceMessages.Fence fence, byte[] encoded) {}
  record NativeRowState(Result versions, Optional<ObservedFence> fence) {}
}
