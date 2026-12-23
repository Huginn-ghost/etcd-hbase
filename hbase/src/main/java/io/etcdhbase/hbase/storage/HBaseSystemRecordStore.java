package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.EventIndexBackfillCheckpoint;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.RetirementTombstone;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordClosure.Proof;
import io.etcdhbase.core.commit.SystemRecordRetirement.Permit;
import io.etcdhbase.core.commit.SystemRecordRetirement.Reason;
import io.etcdhbase.core.commit.SystemRecordRetirement.Outcome;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.SystemRecordKeyCodec;
import io.etcdhbase.hbase.codec.SystemRecordRetirementMessages;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.error.HBaseFailures;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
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
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.filter.BinaryComparator;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.NullComparator;
import org.apache.hadoop.hbase.filter.SingleColumnValueFilter;

/** Strong-read, exact-CAS adapter for immutable system records; borrowed connections stay shared. */
public final class HBaseSystemRecordStore implements SystemRecordStore {
  public static final int MAX_RECORD_BYTES = 9 * 1024 * 1024;
  public static final int MAX_EXPIRY_CHECKPOINT_SCAN_BYTES = 1 << 20;
  private static final int MAX_SCAN_ENTRIES = 1024;
  private static final long MAX_SCAN_BYTES = 16L << 20;
  private static final int BACKUP_INVENTORY_ROWS = 256;
  private static final long BACKUP_INVENTORY_PAGE_BYTES = 16L << 20;
  private static final long BACKUP_INVENTORY_MAX_ROWS = 10_000_000L;
  private static final long BACKUP_INVENTORY_MAX_BYTES = 1L << 30;
  private static final int BACKUP_INVENTORY_MAX_PAGES = 1_000_000;
  private static final java.util.concurrent.Executor BACKUP_INVENTORY_CONTINUE =
      new io.etcdhbase.core.concurrent.ContinuationExecutor();
  static final byte[] VALUE = {'r'};
  static final byte[] TOMBSTONE = {'t'};
  static final byte[] RETIRED_VALUE_GUARD = {0};
  // A retired row keeps VALUE occupied, including against older value-only absent-CAS writers.
  static final long RETIREMENT_TIMESTAMP = Long.MAX_VALUE - 1;

  private final AsyncConnection connection;
  private final SystemTableBinding binding;
  private final boolean resultsSupported;
  private final boolean auxiliarySupported;
  private final boolean leaseBindingsSupported;
  private final boolean leaseExpiryCheckpointsSupported;
  private final boolean eventRevisionIndexSupported;
  private final boolean maintenanceAlarmsSupported;
  private final boolean deploymentBindingsSupported;
  private final boolean memberDirectorySupported;
  private final boolean compactionSupported;
  private final boolean gcFencingSupported;
  private volatile CommitControlStore backupWriterControl;

  HBaseSystemRecordStore(AsyncConnection connection, SystemTableBinding binding,
      boolean resultsSupported, boolean auxiliarySupported, boolean leaseBindingsSupported,
      boolean leaseExpiryCheckpointsSupported, boolean eventRevisionIndexSupported,
      boolean compactionSupported, boolean gcFencingSupported) {
    this(connection, binding, resultsSupported, auxiliarySupported, leaseBindingsSupported,
        leaseExpiryCheckpointsSupported, eventRevisionIndexSupported, compactionSupported,
        gcFencingSupported, false, false, false);
  }

  HBaseSystemRecordStore(AsyncConnection connection, SystemTableBinding binding,
      boolean resultsSupported, boolean auxiliarySupported, boolean leaseBindingsSupported,
      boolean leaseExpiryCheckpointsSupported, boolean eventRevisionIndexSupported,
      boolean compactionSupported, boolean gcFencingSupported,
      boolean maintenanceAlarmsSupported) {
    this(connection, binding, resultsSupported, auxiliarySupported, leaseBindingsSupported,
        leaseExpiryCheckpointsSupported, eventRevisionIndexSupported, compactionSupported,
        gcFencingSupported, maintenanceAlarmsSupported, false, false);
  }

  HBaseSystemRecordStore(AsyncConnection connection, SystemTableBinding binding,
      boolean resultsSupported, boolean auxiliarySupported, boolean leaseBindingsSupported,
      boolean leaseExpiryCheckpointsSupported, boolean eventRevisionIndexSupported,
      boolean compactionSupported, boolean gcFencingSupported,
      boolean maintenanceAlarmsSupported, boolean deploymentBindingsSupported) {
    this(connection, binding, resultsSupported, auxiliarySupported, leaseBindingsSupported,
        leaseExpiryCheckpointsSupported, eventRevisionIndexSupported, compactionSupported,
        gcFencingSupported, maintenanceAlarmsSupported, deploymentBindingsSupported, false);
  }

  HBaseSystemRecordStore(AsyncConnection connection, SystemTableBinding binding,
      boolean resultsSupported, boolean auxiliarySupported, boolean leaseBindingsSupported,
      boolean leaseExpiryCheckpointsSupported, boolean eventRevisionIndexSupported,
      boolean compactionSupported, boolean gcFencingSupported,
      boolean maintenanceAlarmsSupported, boolean deploymentBindingsSupported,
      boolean memberDirectorySupported) {
    this.compactionSupported = compactionSupported;
    this.gcFencingSupported = gcFencingSupported;
    this.connection = connection;
    this.binding = binding;
    this.resultsSupported = resultsSupported;
    this.auxiliarySupported = auxiliarySupported;
    this.leaseBindingsSupported = leaseBindingsSupported;
    this.leaseExpiryCheckpointsSupported = leaseExpiryCheckpointsSupported;
    this.eventRevisionIndexSupported = eventRevisionIndexSupported;
    this.maintenanceAlarmsSupported = maintenanceAlarmsSupported;
    this.deploymentBindingsSupported = deploymentBindingsSupported;
    this.memberDirectorySupported = memberDirectorySupported;
  }

  public boolean supportsAuxiliary() { return auxiliarySupported; }
  public boolean supportsLeaseBindings() { return leaseBindingsSupported; }
  public boolean supportsLeaseExpiryCheckpoints() { return leaseExpiryCheckpointsSupported; }
  public boolean supportsEventRevisionIndex() { return eventRevisionIndexSupported; }
  public boolean supportsMaintenanceAlarms() { return maintenanceAlarmsSupported; }
  public boolean supportsDeploymentBindings() { return deploymentBindingsSupported; }
  public boolean supportsMemberDirectory() { return memberDirectorySupported; }
  public String tableGroupId() { return binding.tableGroupId(); }
  public String systemTableName() { return binding.table().getNameAsString(); }
  public int bucketCount() { return binding.saltProfile().bucketCount(); }

  /** Returns every record domain declared by the validated table descriptor. */
  public List<SystemRecordType> supportedRecordTypes() {
    var supported = new ArrayList<SystemRecordType>();
    for (SystemRecordType type : SystemRecordType.values()) {
      try {
        requireTypeSupported(type);
        supported.add(type);
      } catch (IllegalStateException unsupported) {
        // An absent optional capability is excluded only because open() validated that exact descriptor.
      }
    }
    return List.copyOf(supported);
  }

  /** Enumerates every physical system row, including domains absent from the capability profile. */
  public CompletableFuture<BackupRowInventoryProof> verifyBackupRowInventory(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
    updateInventoryBytes(digest, "J57.2a-system-row-inventory-v1".getBytes(StandardCharsets.UTF_8));
    updateInventoryBytes(digest, binding.table().getNameAsString().getBytes(StandardCharsets.UTF_8));
    updateInventoryBytes(digest, binding.family());
    digest.update((byte) (gcFencingSupported ? 1 : 0));
    if (gcFencingSupported) updateInventoryBytes(digest, SystemTableBinding.GC_FENCE_FAMILY);
    updateInventoryBytes(digest, binding.profileFingerprint().bytes());
    var inventory = new BackupRowInventory(scope, digest);
    return inventory.page(Optional.empty(), 0).thenApply(ignored -> inventory.proof());
  }

  /** Result of scanning all physical system rows; counts are generated only from those rows. */
  public record BackupRowInventoryProof(ByteKey digest, Map<SystemRecordType, Long> rowCounts) {
    public BackupRowInventoryProof {
      Objects.requireNonNull(digest, "digest");
      Objects.requireNonNull(rowCounts, "rowCounts");
      rowCounts = Map.copyOf(rowCounts);
      if (digest.length() != 32 || rowCounts.values().stream().anyMatch(count -> count < 0)) {
        throw new IllegalArgumentException("invalid backup row inventory proof");
      }
    }
  }

  private final class BackupRowInventory {
    private final RequestScope scope;
    private final MessageDigest digest;
    private long rows;
    private long bytes;
    private long controlRows;
    private int pages;
    private final EnumMap<SystemRecordType, Long> rowCounts = new EnumMap<>(SystemRecordType.class);

    private BackupRowInventory(RequestScope scope, MessageDigest digest) {
      this.scope = scope;
      this.digest = digest;
    }

    private CompletableFuture<Void> page(Optional<ByteKey> after, int pageNumber) {
      active();
      if (++pages > BACKUP_INVENTORY_MAX_PAGES || pageNumber > BACKUP_INVENTORY_MAX_PAGES
          || rows > BACKUP_INVENTORY_MAX_ROWS || bytes > BACKUP_INVENTORY_MAX_BYTES) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      }
      Scan scan = new Scan().setLimit(BACKUP_INVENTORY_ROWS + 1).setCaching(1)
          .setMaxResultSize(BACKUP_INVENTORY_PAGE_BYTES).addFamily(binding.family());
      if (gcFencingSupported) scan.addFamily(SystemTableBinding.GC_FENCE_FAMILY);
      after.ifPresent(cursor -> scan.withStartRow(cursor.bytes(), false));
      var collector = new BackupInventoryPageCollector(this, after);
      return scan(scan, scope, collector).thenComposeAsync(found -> {
        if (found.more()) {
          return found.lastRow().<CompletableFuture<Void>>map(cursor ->
              page(Optional.of(cursor), pageNumber + 1)).orElseGet(() ->
                  CompletableFuture.failedFuture(
                      new IllegalStateException("system-table inventory has no continuation")));
        }
        return controlRows == 1 ? CompletableFuture.completedFuture(null)
            : CompletableFuture.failedFuture(new IllegalStateException(
                "system-table inventory does not contain exactly one authoritative control row"));
      }, BACKUP_INVENTORY_CONTINUE);
    }

    private BackupRowInventoryProof proof() {
      digest.update(ByteBuffer.allocate(Long.BYTES).putLong(rows).array());
      for (SystemRecordType type : SystemRecordType.values()) {
        long count = rowCounts.getOrDefault(type, 0L);
        digest.update(ByteBuffer.allocate(Integer.BYTES + Long.BYTES)
            .putInt(type.id()).putLong(count).array());
      }
      return new BackupRowInventoryProof(ByteKey.copyOf(digest.digest()), rowCounts);
    }

    private void accept(Result result, byte[] encodedRow, long rowBytes) {
      active();
      var decoded = binding.keyCodec().decode(encodedRow);
      try {
        requireTypeSupported(decoded.type());
      } catch (IllegalStateException undeclared) {
        throw new IllegalStateException(
            "system-table contains a row outside its declared record capability profile", undeclared);
      }
      if (decoded.type() == SystemRecordType.CONTROL) {
        controlRows++;
        if (!Arrays.equals(encodedRow, binding.controlRow())) {
          throw new IllegalStateException("system-table contains a non-authoritative control row");
        }
      }
      rowCounts.merge(decoded.type(), 1L, Math::addExact);
      Optional<SystemRecordGcFence> rowFence = gcFencingSupported
          ? SystemRecordGcFence.read(result, SystemTableBinding.GC_FENCE_FAMILY)
          : Optional.empty();
      validateBackupRetirement(decoded.type(), decoded.identity(), result, rowFence);
      digestInventoryResult(digest, result);
      int bucket = binding.keyCodec().bucket(decoded.type(), decoded.identity());
      digest.update(ByteBuffer.allocate(3 * Integer.BYTES).putInt(decoded.type().id())
          .putInt(bucket).putInt(decoded.identity().length()).array());
      updateInventoryBytes(digest, decoded.identity().bytes());
      rows = Math.addExact(rows, 1);
      bytes = Math.addExact(bytes, rowBytes);
      if (rows > BACKUP_INVENTORY_MAX_ROWS || bytes > BACKUP_INVENTORY_MAX_BYTES) {
        throw new CompletionException(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
      }
    }

    private void active() {
      if (scope.isClosed() || scope.isCancelled() || scope.isDeadlineExceeded()) {
        throw new CompletionException(new BackendFailure(scope.isDeadlineExceeded()
            ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
      }
    }

    private long inventoryResultBytes(org.apache.hadoop.hbase.client.Result result) {
      byte[] row = result.getRow();
      Cell[] cells = result.rawCells();
      if (row == null || row.length == 0 || cells == null || cells.length == 0) {
        throw new IllegalStateException("system-table inventory row is incomplete");
      }
      long resultBytes = row.length;
      for (Cell cell : cells) {
        resultBytes = Math.addExact(resultBytes, Byte.toUnsignedInt(cell.getFamilyLength())
            + (long) cell.getQualifierLength() + cell.getValueLength()
            + cell.getTagsLength() + 30L);
        byte[] family = CellUtil.cloneFamily(cell);
        if (!Arrays.equals(family, binding.family())
            && (!gcFencingSupported || !Arrays.equals(family, SystemTableBinding.GC_FENCE_FAMILY))) {
          throw new IllegalStateException("system-table inventory escaped its bound family");
        }
      }
      return resultBytes;
    }

    private void digestInventoryResult(MessageDigest digest,
        org.apache.hadoop.hbase.client.Result result) {
      byte[] row = result.getRow();
      Cell[] cells = result.rawCells();
      updateInventoryBytes(digest, row);
      digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(cells.length).array());
      for (Cell cell : cells) {
        byte[] family = CellUtil.cloneFamily(cell);
        byte[] qualifier = CellUtil.cloneQualifier(cell);
        byte[] value = CellUtil.cloneValue(cell);
        byte[] tags = CellUtil.cloneTags(cell);
        updateInventoryBytes(digest, family);
        updateInventoryBytes(digest, qualifier);
        digest.update(ByteBuffer.allocate(Long.BYTES + 1).putLong(cell.getTimestamp())
            .put(cell.getTypeByte()).array());
        updateInventoryBytes(digest, value);
        updateInventoryBytes(digest, tags);
      }
    }

    private void validateBackupRetirement(SystemRecordType type, ByteKey identity,
        org.apache.hadoop.hbase.client.Result result, Optional<SystemRecordGcFence> rowFence) {
      Cell[] payloadCells = Arrays.stream(result.rawCells())
          .filter(cell -> CellUtil.matchingFamily(cell, binding.family()))
          .toArray(Cell[]::new);
      if (payloadCells.length == 0) {
        throw new IllegalStateException("system table contains an unowned GC-family-only row");
      }
      if (type == SystemRecordType.CONTROL) {
        validateControlPayload(payloadCells, rowFence);
        return;
      }
      Cell tombstoneCell = retirementMarker(Result.create(payloadCells), binding.family());
      if (tombstoneCell == null) return;
      var tombstone = SystemRecordRetirementMessages.decode(CellUtil.cloneValue(tombstoneCell));
      if (tombstone.type() != type || !tombstone.identity().equals(identity)) {
        throw new IllegalStateException("J52 retirement marker differs from its physical row");
      }
      SystemRecordGcFence fence = rowFence.orElseThrow(() -> new IllegalStateException(
          "J52 retirement marker has no durable same-row GC fence"));
      if (fence.compactGeneration() != tombstone.maintenanceGeneration()) {
        throw new IllegalStateException("J52 retirement marker generation differs from its row fence");
      }
    }

    private void validateControlPayload(Cell[] payloadCells,
        Optional<SystemRecordGcFence> rowFence) {
      if (payloadCells.length != 1
          || !CellUtil.matchingQualifier(payloadCells[0], HBaseCommitControlStore.STATE)
          || payloadCells[0].getValueLength() == 0
          || rowFence.isPresent()) {
        throw new IllegalStateException("authoritative control row has an invalid inventory layout");
      }
    }

    private final class BackupInventoryPageCollector implements ScanCollector<InventoryPage> {
      private final BackupRowInventory inventory;
      private final Optional<ByteKey> after;
      private ByteKey lastRow;
      private byte[] previousRow;
      private long pageBytes;
      private int acceptedRows;
      private boolean more;

      private BackupInventoryPageCollector(BackupRowInventory inventory, Optional<ByteKey> after) {
        this.inventory = inventory;
        this.after = after;
      }

      @Override
      public boolean onResult(Result result) {
        inventory.active();
        byte[] encodedRow = result.getRow();
        if (encodedRow == null || encodedRow.length == 0 || result.rawCells() == null
            || result.rawCells().length == 0) {
          throw new IllegalStateException("system-table inventory row is incomplete");
        }
        if (previousRow != null && Arrays.compareUnsigned(previousRow, encodedRow) >= 0
            || after.isPresent() && after.orElseThrow().compareTo(ByteKey.copyOf(encodedRow)) >= 0) {
          throw new IllegalStateException("system-table inventory cursor did not advance");
        }
        previousRow = encodedRow.clone();
        if (acceptedRows == BACKUP_INVENTORY_ROWS) {
          more = true;
          return false;
        }
        long rowBytes = inventory.inventoryResultBytes(result);
        if (rowBytes > BACKUP_INVENTORY_PAGE_BYTES) {
          throw new CompletionException(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
        }
        if (pageBytes + rowBytes > BACKUP_INVENTORY_PAGE_BYTES) {
          if (acceptedRows == 0) {
            throw new CompletionException(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
          }
          more = true;
          return false;
        }
        inventory.accept(result, encodedRow, rowBytes);
        acceptedRows++;
        pageBytes += rowBytes;
        lastRow = ByteKey.copyOf(encodedRow);
        return true;
      }

      @Override
      public InventoryPage complete() {
        return new InventoryPage(more, Optional.ofNullable(lastRow));
      }
    }
  }

  private record InventoryPage(boolean more, Optional<ByteKey> lastRow) {}

  private static void updateInventoryBytes(MessageDigest digest, byte[] value) {
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
    digest.update(value);
  }

  /** Installs the authoritative control row used to admit every subsequent direct record mutation. */
  public void installBackupWriterControl(CommitControlStore control) {
    Objects.requireNonNull(control, "control");
    CommitControlStore previous = backupWriterControl;
    if (previous != null && previous != control) {
      throw new IllegalStateException("system record store already uses another writer control row");
    }
    backupWriterControl = control;
  }

  public boolean supportsCompaction() { return compactionSupported; }

  /** Rejects GC activation on an older table without modifying its descriptor or records. */
  public void requireGcFencing() {
    if (!gcFencingSupported) throw new IllegalStateException("system table requires isolated GC fence capability");
  }

  public void requireDeploymentBindings() {
    if (!deploymentBindingsSupported) {
      throw new IllegalStateException(
          "system table does not declare J54.3 deployment binding capability");
    }
  }

  public void requireMemberDirectory() {
    if (!memberDirectorySupported) {
      throw new IllegalStateException(
          "system table does not declare J54 member directory capability");
    }
  }

  /** Re-reads mutable administrative metadata before starting GC work in this scope. */
  CompletableFuture<Void> requireCurrentGcFencing(RequestScope scope) {
    requireGcFencing();
    return HBaseRequestCompletion.startRequest(scope, binding.table().getName().length,
        () -> connection.getAdmin().getDescriptor(binding.table())).thenAccept(descriptor -> {
          if (!binding.supportsGcFencing(descriptor)) {
            throw new IllegalStateException("current system descriptor does not authorize GC fencing");
          }
        }).exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  @Override
  public int bucket(SystemRecordType type, ByteKey identity) {
    requireTypeSupported(type);
    return binding.keyCodec().bucket(type, identity);
  }

  public static CompletableFuture<HBaseSystemRecordStore> open(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      SystemTableBinding binding,
      RequestScope scope) {
    var context = new HBaseRequestContext(scope);
    return context.borrowConnection(factory, identity).thenCompose(connection ->
        HBaseRequestCompletion.startRequest(scope,
            () -> connection.getAdmin().getDescriptor(binding.table()))
            .thenApply(descriptor -> {
              boolean supportsResults = binding.supportsResults(descriptor);
              boolean supportsAuxiliary = binding.supportsAuxiliary(descriptor);
              boolean supportsLeaseBindings = binding.supportsLeaseBindings(descriptor);
              boolean supportsLeaseExpiryCheckpoints =
                  binding.supportsLeaseExpiryCheckpoints(descriptor);
              boolean supportsMaintenanceAlarms = binding.supportsMaintenanceAlarms(descriptor);
              boolean supportsDeploymentBindings = binding.supportsDeploymentBindings(descriptor);
              boolean supportsMemberDirectory = binding.supportsMemberDirectory(descriptor);
              return new HBaseSystemRecordStore(connection, binding, supportsResults,
                  supportsAuxiliary, supportsLeaseBindings, supportsLeaseExpiryCheckpoints,
                  binding.supportsEventRevisionIndex(descriptor), binding.supportsCompaction(descriptor),
                  binding.supportsGcFencing(descriptor), supportsMaintenanceAlarms,
                  supportsDeploymentBindings, supportsMemberDirectory);
            })).exceptionallyCompose(failure -> CompletableFuture.failedFuture(
                HBaseFailures.classify(failure)));
  }

  /** Opens a store on a caller-owned connection; the store does not close that connection. */
  public static CompletableFuture<HBaseSystemRecordStore> open(
      AsyncConnection connection, SystemTableBinding binding, RequestScope scope) {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(scope, "scope");
    return HBaseRequestCompletion.startRequest(scope,
        () -> connection.getAdmin().getDescriptor(binding.table())).thenApply(descriptor ->
            new HBaseSystemRecordStore(connection, binding, binding.supportsResults(descriptor),
                binding.supportsAuxiliary(descriptor), binding.supportsLeaseBindings(descriptor),
                binding.supportsLeaseExpiryCheckpoints(descriptor),
                binding.supportsEventRevisionIndex(descriptor), binding.supportsCompaction(descriptor),
                binding.supportsGcFencing(descriptor), binding.supportsMaintenanceAlarms(descriptor),
                binding.supportsDeploymentBindings(descriptor), binding.supportsMemberDirectory(descriptor)))
        .exceptionallyCompose(failure -> CompletableFuture.failedFuture(HBaseFailures.classify(failure)));
  }

  @Override
  public CompletableFuture<Optional<ByteKey>> read(
      SystemRecordType type, ByteKey identity, RequestScope scope) {
    requireTypeSupported(type);
    byte[] row = binding.row(type, identity);
    return execute(scope, logicalReadPayloadBytes(row), table -> table.get(
        new Get(row).setConsistency(Consistency.STRONG).addFamily(binding.family())))
        .thenApply(result -> {
          if (!result.isEmpty() && isRetired(result, binding.family())) {
            validatedTombstoneLength(result, new SystemRecordKeyCodec.DecodedKey(type, identity));
            return Optional.<ByteKey>empty();
          }
          return decode(result, binding.family());
        });
  }

  @Override
  public CompletableFuture<CreateResult> createIfAbsent(
      SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.PRODUCER,
        admitted -> createIfAbsentAdmitted(type, identity, value, admitted));
  }

  private CompletableFuture<CreateResult> createIfAbsentAdmitted(
      SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
    requireTypeSupported(type);
    byte[] row = binding.row(type, identity);
    byte[] bytes = checkedValue(value);
    Put put = put(row, bytes);
    // VALUE remains present as a guard after retirement, so one absence condition covers both
    // live and retired records. A filter-based condition cannot create a completely absent row.
    var mutation = CheckAndMutate.newBuilder(row)
        .ifNotExists(binding.family(), VALUE)
        .build(put);
    return execute(scope, logicalMutationPayloadBytes(row, bytes.length),
        table -> table.checkAndMutate(mutation))
        .thenCompose(result -> result.isSuccess()
            ? CompletableFuture.completedFuture(CreateResult.CREATED)
            : read(type, identity, scope).thenApply(existing -> existing
                .map(found -> Arrays.equals(found.bytes(), bytes)
                    ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT)
                .orElseThrow(() -> new CompletionException(
                    new BackendFailure(BackendFailure.Category.UNKNOWN)))));
  }

  @Override
  public CompletableFuture<Boolean> compareAndSet(
      SystemRecordType type,
      ByteKey identity,
      Optional<ByteKey> expected,
      ByteKey replacement,
      RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.PRODUCER,
        admitted -> compareAndSetAdmitted(type, identity, expected, replacement, admitted));
  }

  private CompletableFuture<Boolean> compareAndSetAdmitted(
      SystemRecordType type, ByteKey identity, Optional<ByteKey> expected,
      ByteKey replacement, RequestScope scope) {
    requireTypeSupported(type);
    byte[] row = binding.row(type, identity);
    byte[] bytes = checkedValue(replacement);
    long payloadBytes = logicalMutationPayloadBytes(row, bytes.length
        + expected.map(ByteKey::length).orElse(0));
    var builder = CheckAndMutate.newBuilder(row);
    if (expected.isPresent()) {
      builder.ifMatches(liveValueCondition(checkedValue(expected.orElseThrow())));
    } else {
      builder.ifNotExists(binding.family(), VALUE);
    }
    return execute(scope, payloadBytes, table -> table.checkAndMutate(builder.build(put(row, bytes))))
        .thenApply(result -> result.isSuccess());
  }

  @Override
  public CompletableFuture<SystemRecordPage> scanBucket(SystemRecordType type, int bucket,
      Optional<ByteKey> afterIdentity, int maximumEntries, long maximumBytes,
      RequestScope scope) {
    requireTypeSupported(type);
    Objects.requireNonNull(afterIdentity, "afterIdentity");
    if (maximumEntries < 1 || maximumEntries > MAX_SCAN_ENTRIES
        || maximumBytes < 1 || maximumBytes > MAX_SCAN_BYTES) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("system-record scan budget is outside its limit"));
    }
    var bounds = binding.keyCodec().bucketBounds(type, bucket, afterIdentity);
    Scan scan = new Scan()
        .withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setLimit(maximumEntries + 1)
        .setCaching(1)
        .setMaxResultSize(maximumBytes)
        .addFamily(binding.family());
    return scan(scan, scope, new PageCollector(type, bucket, maximumEntries, maximumBytes));
  }

  @Override
  public CompletableFuture<SystemRecordPage> scanExpiryWindow(int bucket,
      long startDeadlineInclusive, long stopDeadlineExclusive, Optional<ByteKey> afterIdentity,
      int maximumEntries, long maximumBytes, RequestScope scope) {
    requireTypeSupported(SystemRecordType.EXPIRY_CANDIDATE);
    Objects.requireNonNull(afterIdentity, "afterIdentity");
    if (maximumEntries < 1 || maximumEntries > MAX_SCAN_ENTRIES
        || maximumBytes < 1 || maximumBytes > MAX_SCAN_BYTES) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("expiry scan budget is outside its limit"));
    }
    var bounds = binding.keyCodec().expiryWindowBounds(bucket, startDeadlineInclusive,
        stopDeadlineExclusive, afterIdentity);
    Scan scan = new Scan()
        .withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setLimit(maximumEntries + 1)
        .setCaching(1)
        .setMaxResultSize(maximumBytes)
        .addFamily(binding.family());
    return scan(scan, scope, new PageCollector(SystemRecordType.EXPIRY_CANDIDATE, bucket,
        maximumEntries, maximumBytes));
  }

  @Override
  public CompletableFuture<SystemRecordPage> scanEventRevisions(int bucket, long minimumRevision,
      Optional<ByteKey> afterIdentity, int maximumEntries, long maximumBytes, RequestScope scope) {
    requireTypeSupported(SystemRecordType.EVENT_REVISION_INDEX);
    Objects.requireNonNull(afterIdentity, "afterIdentity");
    if (maximumEntries < 1 || maximumEntries > MAX_SCAN_ENTRIES
        || maximumBytes < 1 || maximumBytes > MAX_SCAN_BYTES) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("event-revision scan budget is outside its limit"));
    }
    var bounds = binding.keyCodec().eventRevisionBounds(bucket, minimumRevision, afterIdentity);
    Scan scan = new Scan()
        .withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setLimit(maximumEntries + 1)
        .setCaching(1)
        .setMaxResultSize(maximumBytes)
        .addFamily(binding.family());
    return scan(scan, scope, new PageCollector(SystemRecordType.EVENT_REVISION_INDEX, bucket,
        maximumEntries, maximumBytes));
  }

  @Override
  public CompletableFuture<SystemRecordPage> scanLeaseBindings(long leaseId, long incarnation,
      Optional<ByteKey> afterIdentity, int maximumEntries, long maximumBytes, RequestScope scope) {
    requireTypeSupported(SystemRecordType.LEASE_BINDING);
    Objects.requireNonNull(afterIdentity, "afterIdentity");
    if (maximumEntries < 1 || maximumEntries > MAX_SCAN_ENTRIES
        || maximumBytes < 1 || maximumBytes > MAX_SCAN_BYTES) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("Lease binding scan budget is outside its limit"));
    }
    var bounds = binding.keyCodec().leaseBindingBounds(leaseId, incarnation, afterIdentity);
    int bucket = binding.keyCodec().leaseBindingBucket(leaseId, incarnation);
    Scan scan = new Scan()
        .withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setLimit(maximumEntries + 1)
        .setCaching(1)
        .setMaxResultSize(maximumBytes)
        .addFamily(binding.family());
    return scan(scan, scope,
        new PageCollector(SystemRecordType.LEASE_BINDING, bucket, maximumEntries, maximumBytes));
  }

  @Override
  public CompletableFuture<Optional<SystemRecordEntry>> latestAtOrBefore(
      SystemRecordType type, ByteKey routePrefix, long sequence, RequestScope scope) {
    requireTypeSupported(type);
    Objects.requireNonNull(routePrefix, "routePrefix");
    Objects.requireNonNull(scope, "scope");
    if (sequence < 0) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("system record sequence fence must be non-negative"));
    }
    if (sequence == 0) return CompletableFuture.completedFuture(Optional.empty());
    var bounds = switch (type) {
      case LEASE_STATE, LEASE_EXPIRY_CHECKPOINT, EVENT_INDEX_BACKFILL_CHECKPOINT ->
          binding.keyCodec().leaseVersionBounds(type, routePrefix, sequence);
      case LEASE_BINDING -> binding.keyCodec().leaseBindingVersionBounds(routePrefix, sequence);
      default -> throw new IllegalArgumentException("system record type has no versioned seek");
    };
    Scan scan = new Scan()
        .withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setReversed(true)
        .setLimit(1)
        .setCaching(1)
        .setMaxResultSize(type == SystemRecordType.LEASE_EXPIRY_CHECKPOINT
            || type == SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT
            ? MAX_EXPIRY_CHECKPOINT_SCAN_BYTES : MAX_RECORD_BYTES)
        .addFamily(binding.family());
    return scan(scan, scope, new LatestVersionCollector(type, routePrefix, sequence));
  }

  private <T> CompletableFuture<T> scan(Scan scan, RequestScope scope,
      ScanCollector<T> collector) {
    return execute(scope, logicalScanPayloadBytes(scan), table -> {
      var completion = new CompletableFuture<T>();
      var stoppedByCollector = new AtomicReference<Throwable>();
      boolean operationGated = scope.hasStorageOperationGate();
      collector.onScanGateEnabled(operationGated);
      if (operationGated) {
        scope.recordScanRpcStarted();
        collector.onScanRpcStarted();
      }
      table.scan(scan, new AdvancedScanResultConsumer() {
        @Override
        public void onNext(Result[] results, ScanController controller) {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            stopForClosedScope(scope, controller);
            return;
          }
          try {
            collector.onBatch(results.length);
            for (Result result : results) {
              if (!collector.onResult(result)) {
                controller.terminate();
                return;
              }
            }
            admitScanContinuation(logicalScanPayloadBytes(scan), scope, collector,
                controller, stoppedByCollector);
          } catch (RuntimeException failure) {
            stopForScanFailure(controller, stoppedByCollector, failure);
          }
        }

        @Override
        public void onHeartbeat(ScanController controller) {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            stopForClosedScope(scope, controller);
            return;
          }
          try {
            collector.onHeartbeat();
            admitScanContinuation(logicalScanPayloadBytes(scan), scope, collector,
                controller, stoppedByCollector);
          } catch (RuntimeException failure) {
            stopForScanFailure(controller, stoppedByCollector, failure);
          }
        }

        @Override
        public void onError(Throwable error) {
          Throwable collectorFailure = stoppedByCollector.get();
          completion.completeExceptionally(collectorFailure == null
              ? HBaseFailures.classify(error) : collectorFailure);
        }

        @Override
        public void onComplete() {
          if (completion.isDone()) return;
          Throwable collectorFailure = stoppedByCollector.get();
          if (collectorFailure != null) {
            completion.completeExceptionally(collectorFailure);
            return;
          }
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            completion.completeExceptionally(scanClosureFailure(scope));
            return;
          }
          try {
            completion.complete(collector.complete());
          } catch (RuntimeException failure) {
            completion.completeExceptionally(failure);
          }
        }
      });
      return completion;
    });
  }

  private static void admitScanContinuation(long requestPayloadBytes, RequestScope scope,
      ScanCollector<?> collector,
      AdvancedScanResultConsumer.ScanController controller,
      AtomicReference<Throwable> stoppedByCollector) {
    if (!scope.hasStorageOperationGate()) return;
    RequestScope.StorageOperationStart admission = scope.startStorageOperationIfOpen(
        requestPayloadBytes, () -> {
          var resumer = controller.suspend();
          scope.recordScanRpcStarted();
          collector.onScanRpcStarted();
          resumer.resume();
        });
    if (admission == RequestScope.StorageOperationStart.STARTED) return;
    if (admission == RequestScope.StorageOperationStart.CLOSED) {
      stopForClosedScope(scope, controller);
      return;
    }
    try {
      collector.onBudgetExhausted();
    } catch (RuntimeException failure) {
      stoppedByCollector.compareAndSet(null, failure);
    }
    controller.terminate();
  }

  private static void stopForScanFailure(
      AdvancedScanResultConsumer.ScanController controller,
      AtomicReference<Throwable> stoppedByCollector, RuntimeException failure) {
    stoppedByCollector.compareAndSet(null, failure);
    try {
      controller.terminate();
    } catch (RuntimeException terminationFailure) {
      failure.addSuppressed(terminationFailure);
    }
  }

  private static void stopForClosedScope(RequestScope scope,
      AdvancedScanResultConsumer.ScanController controller) {
    if (scope.isDeadlineExceeded()) scope.cancel();
    controller.terminate();
  }

  private static BackendFailure scanClosureFailure(RequestScope scope) {
    return new BackendFailure(scope.isDeadlineExceeded()
        ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED);
  }

  private interface ScanCollector<T> {
    /** Returns false when the scan should be stopped after this result. */
    boolean onResult(Result result);

    default void onBatch(int resultCount) { }

    default void onHeartbeat() { }

    default void onScanGateEnabled(boolean enabled) { }

    default void onScanRpcStarted() { }

    default void onBudgetExhausted() {
      throw new HBaseRequestCompletion.StorageOperationBudgetExceeded();
    }

    T complete();
  }

  private final class PageCollector implements ScanCollector<SystemRecordPage> {
    private final SystemRecordType type;
    private final int bucket;
    private final int maximumEntries;
    private final long maximumBytes;
    private final ArrayList<SystemRecordEntry> entries = new ArrayList<>();
    private final ArrayList<ByteKey> inspectedIdentities = new ArrayList<>();
    private long encodedBytes;
    private long physicalRows;
    private long scanRpcCalls;
    private boolean scanOperationsGated;
    private Optional<ByteKey> lastInspected = Optional.empty();
    private byte[] previousRow;
    private boolean hasMore;

    private PageCollector(SystemRecordType type, int bucket, int maximumEntries,
        long maximumBytes) {
      this.type = type;
      this.bucket = bucket;
      this.maximumEntries = maximumEntries;
      this.maximumBytes = maximumBytes;
    }

    @Override
    public boolean onResult(Result result) {
      physicalRows++;
      byte[] row = result.getRow();
      if (previousRow != null && org.apache.hadoop.hbase.util.Bytes.compareTo(previousRow, row) >= 0) {
        throw new IllegalArgumentException("system record scan rows are not strictly ordered");
      }
      previousRow = row;
      SystemRecordKeyCodec.DecodedKey decoded = binding.keyCodec().decode(row);
      if (decoded.type() != type || binding.keyCodec().bucket(type, decoded.identity()) != bucket) {
        throw new IllegalArgumentException("system-record scan escaped its type or salt bucket");
      }
      if (type == SystemRecordType.EVENT_REVISION_INDEX
          && (decoded.identity().length() != Long.BYTES
              || java.nio.ByteBuffer.wrap(decoded.identity().bytes()).getLong() <= 0)) {
        throw new IllegalArgumentException("event-index row has an invalid revision");
      }
      if (physicalRows > maximumEntries) {
        hasMore = true;
        return false;
      }
      boolean retired = isRetired(result, binding.family());
      int valueLength = retired ? validatedTombstoneLength(result, decoded) : validatedValueLength(result, binding.family());
      long nextBytes = Math.addExact(encodedBytes,
          Math.addExact(decoded.identity().length(), valueLength));
      if (nextBytes > maximumBytes) {
        if (lastInspected.isEmpty()) {
          throw new CompletionException(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
        }
        hasMore = true;
        return false;
      }
      if (!retired) {
        ByteKey value = decode(result, binding.family()).orElseThrow();
        entries.add(new SystemRecordEntry(decoded.identity(), value));
      }
      inspectedIdentities.add(decoded.identity());
      lastInspected = Optional.of(decoded.identity());
      encodedBytes = nextBytes;
      return true;
    }

    @Override
    public void onBatch(int resultCount) {
      if (resultCount < 1) throw new IllegalArgumentException("empty HBase scan batch");
      if (!scanOperationsGated) scanRpcCalls++;
    }

    @Override
    public void onHeartbeat() {
      if (!scanOperationsGated) scanRpcCalls++;
    }

    @Override
    public void onScanGateEnabled(boolean enabled) {
      scanOperationsGated = enabled;
    }

    @Override
    public void onScanRpcStarted() {
      if (scanOperationsGated) scanRpcCalls++;
    }

    @Override
    public void onBudgetExhausted() {
      hasMore = true;
    }

    @Override
    public SystemRecordPage complete() {
      return new SystemRecordPage(entries, lastInspected, !hasMore, encodedBytes,
          physicalRows, Math.max(1, scanRpcCalls), inspectedIdentities);
    }
  }

  private final class LatestVersionCollector
      implements ScanCollector<Optional<SystemRecordEntry>> {
    private final SystemRecordType type;
    private final ByteKey routePrefix;
    private final long sequence;
    private Optional<SystemRecordEntry> latest = Optional.empty();

    private LatestVersionCollector(SystemRecordType type, ByteKey routePrefix, long sequence) {
      this.type = type;
      this.routePrefix = routePrefix;
      this.sequence = sequence;
    }

    @Override
    public boolean onResult(Result row) {
      if (latest.isPresent()) {
        throw new IllegalStateException("version seek returned more than one system record");
      }
      SystemRecordKeyCodec.DecodedKey decoded = binding.keyCodec().decode(row.getRow());
      if (decoded.type() != type || !startsWith(decoded.identity(), routePrefix)) {
        throw new IllegalArgumentException("version seek escaped its logical route");
      }
      long actualSequence = switch (type) {
        case LEASE_STATE -> io.etcdhbase.core.lease.LeaseRecordIdentity.sequence(decoded.identity());
        case LEASE_BINDING -> io.etcdhbase.core.lease.LeaseBindingIdentity.sequence(decoded.identity());
        case LEASE_EXPIRY_CHECKPOINT ->
            io.etcdhbase.core.lease.LeaseExpiryCheckpoint.sequence(decoded.identity());
        case EVENT_INDEX_BACKFILL_CHECKPOINT -> EventIndexBackfillCheckpoint.sequence(decoded.identity());
        default -> throw new IllegalArgumentException("system record type has no versioned sequence");
      };
      if (actualSequence > sequence) {
        throw new IllegalArgumentException("version seek returned a future record version");
      }
      if (type == SystemRecordType.LEASE_EXPIRY_CHECKPOINT
          && validatedValueLength(row, binding.family()) > LeaseExpiryCheckpoint.MAX_ENCODED_BYTES) {
        throw new IllegalArgumentException("Lease expiry checkpoint exceeds its encoded size limit");
      }
      if (type == SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT
          && !EventIndexBackfillCheckpoint.supportsEncodedLength(validatedValueLength(row, binding.family()))) {
        throw new IllegalArgumentException("event backfill checkpoint has an invalid encoded size");
      }
      latest = Optional.of(new SystemRecordEntry(decoded.identity(),
          decode(row, binding.family()).orElseThrow()));
      return false;
    }

    @Override
    public Optional<SystemRecordEntry> complete() {
      return latest;
    }
  }

  private static boolean startsWith(ByteKey value, ByteKey prefix) {
    byte[] bytes = value.bytes();
    byte[] prefixBytes = prefix.bytes();
    return bytes.length >= prefixBytes.length
        && Arrays.equals(bytes, 0, prefixBytes.length, prefixBytes, 0, prefixBytes.length);
  }

  /** Applies the same visible-value and retirement checks to a paged scanner row. */
  static Optional<ByteKey> decodeScanned(SystemRecordType type, ByteKey identity,
      byte[] family, Cell[] cells) {
    Objects.requireNonNull(type, "type");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(family, "family");
    Objects.requireNonNull(cells, "cells");
    if (cells.length == 0) {
      throw new IllegalArgumentException("system-record scan returned an empty row");
    }
    Result result = Result.create(cells);
    Cell marker = retirementMarker(result, family);
    if (marker != null) {
      var tombstone = SystemRecordRetirementMessages.decode(CellUtil.cloneValue(marker));
      if (tombstone.type() != type || !tombstone.identity().equals(identity)) {
        throw new IllegalArgumentException("retirement tombstone does not match its row");
      }
      return Optional.empty();
    }
    return decode(result, family);
  }

  static Optional<ByteKey> decode(Result result, byte[] family) {
    if (result.isEmpty()) return Optional.empty();
    Cell marker = retirementMarker(result, family);
    if (marker != null) {
      SystemRecordRetirementMessages.decode(CellUtil.cloneValue(marker));
      return Optional.empty();
    }
    int expectedLength = validatedValueLength(result, family);
    // Check the already-decoded cell before getValue makes another potentially large copy.
    // This does not impose a bound on the HBase client's incoming RPC frame.
    byte[] bytes = result.getValue(family, VALUE);
    if (bytes == null) throw new IllegalArgumentException("system record is missing its value");
    if (bytes.length != expectedLength) {
      throw new IllegalArgumentException("system record value length changed during decode");
    }
    return Optional.of(ByteKey.copyOf(bytes));
  }

  /** Checks the bounded cell layout before any value copy, including malformed retired rows. */
  private static boolean isRetired(Result result, byte[] family) {
    return retirementMarker(result, family) != null;
  }

  private static Cell retirementMarker(Result result, byte[] family) {
    Cell[] cells = result.rawCells();
    Cell marker = null;
    Cell guard = null;
    if (cells == null) return null;
    for (Cell cell : cells) {
      if (!CellUtil.matchingFamily(cell, family)) throw new IllegalArgumentException("foreign system-record family");
      if (CellUtil.matchingQualifier(cell, TOMBSTONE) && marker == null) marker = cell;
      else if (CellUtil.matchingQualifier(cell, VALUE) && guard == null) guard = cell;
      else throw new IllegalArgumentException("unexpected or duplicate system-record column");
    }
    if (marker == null) return null;
    if (cells.length != 2 || guard == null
        || !CellUtil.matchingValue(guard, RETIRED_VALUE_GUARD)
        || guard.getTimestamp() != RETIREMENT_TIMESTAMP || marker.getTimestamp() != RETIREMENT_TIMESTAMP
        || marker.getValueLength() < 1 || marker.getValueLength() > SystemRecordRetirementMessages.MAX_BYTES) {
      throw new IllegalArgumentException("invalid system-record retirement layout");
    }
    return marker;
  }

  private int validatedTombstoneLength(Result result, SystemRecordKeyCodec.DecodedKey identity) {
    Cell cell = retirementMarker(result, binding.family());
    var tombstone = SystemRecordRetirementMessages.decode(CellUtil.cloneValue(cell));
    if (tombstone.type() != identity.type() || !tombstone.identity().equals(identity.identity())) {
      throw new IllegalArgumentException("retirement tombstone does not match its row");
    }
    return Math.addExact(cell.getValueLength(), RETIRED_VALUE_GUARD.length);
  }

  private static int validatedValueLength(Result result, byte[] family) {
    Cell[] cells = result.rawCells();
    Cell value = null;
    if (cells != null) for (Cell cell : cells) {
      if (!CellUtil.matchingFamily(cell, family)) throw new IllegalArgumentException("foreign system-record family");
      if (CellUtil.matchingQualifier(cell, VALUE) && value == null) value = cell;
      else throw new IllegalArgumentException("unexpected or duplicate live system-record column");
    }
    if (value == null || cells.length != 1) {
      throw new IllegalArgumentException("system record is missing its value");
    }
    int length = value.getValueLength();
    validateValueLength(length);
    return length;
  }

  HBaseCommitControlStore controlStore() {
    return new HBaseCommitControlStore(connection, binding, auxiliarySupported, leaseBindingsSupported,
        leaseExpiryCheckpointsSupported, eventRevisionIndexSupported, compactionSupported);
  }

  /** The profile this store's table group is bound to; a permit must match it exactly. */
  public ByteKey profileFingerprint() {
    return binding.profileFingerprint();
  }

  public CompletableFuture<Optional<RetirementTombstone>> readTombstone(
      SystemRecordType type, ByteKey identity, RequestScope scope) {
    requireTypeSupported(type);
    byte[] row = binding.row(type, identity);
    return execute(scope, logicalReadPayloadBytes(row), table -> table.get(
            new Get(row).setConsistency(Consistency.STRONG).addFamily(binding.family())))
        .thenApply(result -> {
          if (result.isEmpty()) return Optional.<RetirementTombstone>empty();
          Cell marker = retirementMarker(result, binding.family());
          if (marker == null) {
            validatedValueLength(result, binding.family());
            return Optional.<RetirementTombstone>empty();
          }
          RetirementTombstone tombstone = SystemRecordRetirementMessages.decode(CellUtil.cloneValue(marker));
          if (tombstone.type() != type || !tombstone.identity().equals(identity)) {
            throw new IllegalArgumentException("retirement tombstone does not match its row");
          }
          return Optional.of(tombstone);
        });
  }

  /**
   * Verifies one sealed invocation's complete candidate/event/result/auxiliary graph using the
   * read-only half of J52's bounded preparation-closure proof. Continuations come from scanned
   * rows and are never accepted from a caller.
   */
  public CompletableFuture<ByteKey> verifyPreparationClosure(
      InvocationBinding binding, RequestScope scope) {
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(scope, "scope");
    if (binding.manifestRoot().isEmpty()) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("invocation has no sealed preparation root"));
    }
    var entry = new SystemRecordEntry(ByteKey.copyOf(binding.invocationId().bytes()),
        ByteKey.copyOf(io.etcdhbase.hbase.codec.InvocationMessages.encode(binding)));
    return verifyPreparationClosure(entry, binding, Optional.empty(), scope, 0);
  }

  /** Revalidates a J52 retirement receipt before accepting an invocation whose root was retired. */
  public CompletableFuture<Boolean> verifyInvocationClosureEvidence(
      InvocationBinding binding, RequestScope scope) {
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(scope, "scope");
    if (binding.manifestRoot().isEmpty()) return CompletableFuture.completedFuture(false);
    ByteKey identity = ByteKey.copyOf(binding.invocationId().bytes());
    return readInvocationClosureEvidence(identity, scope).thenCompose(receipt -> receipt.isEmpty()
        ? CompletableFuture.completedFuture(false)
        : PreparationClosureProof.receiptMatchesBinding(receipt.orElseThrow(), binding, this, this, scope));
  }

  private CompletableFuture<ByteKey> verifyPreparationClosure(SystemRecordEntry entry,
      InvocationBinding binding, Optional<Proof> continuation, RequestScope scope, int pages) {
    if (pages >= 1_000_000 || scope.isClosed() || scope.isDeadlineExceeded()) {
      return CompletableFuture.failedFuture(new BackendFailure(scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.RESOURCE_LIMIT));
    }
    return new PreparationClosureProof(this).verify(entry, binding, continuation, scope)
        .thenCompose(result -> {
          if (result.complete()) {
            return CompletableFuture.completedFuture(result.receipt().orElseThrow(() ->
                new IllegalStateException("complete preparation proof has no receipt")));
          }
          Proof next = result.continuation().orElseThrow(() ->
              new IllegalStateException("incomplete preparation proof has no continuation"));
          if (continuation.filter(next::equals).isPresent()) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                "preparation closure verifier did not advance its page"));
          }
          return verifyPreparationClosure(entry, binding, Optional.of(next), scope, pages + 1);
        });
  }

  CompletableFuture<Outcome> retire(SystemRecordType type, ByteKey identity, ByteKey expected,
      Permit permit, Reason reason, RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.GC,
        admitted -> retireAdmitted(type, identity, expected, permit, reason, admitted));
  }

  private CompletableFuture<Outcome> retireAdmitted(SystemRecordType type, ByteKey identity,
      ByteKey expected, Permit permit, Reason reason, RequestScope scope) {
    requireTypeSupported(type);
    requireGcFencing();
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(expected, "expected");
    Objects.requireNonNull(permit, "permit");
    Objects.requireNonNull(reason, "reason");
    validateValueLength(expected.length());
    return new HBaseSystemRecordGcMutations(this, binding).retire(type, identity, expected, permit, reason, scope);
  }

  CompletableFuture<Void> fenceForGc(SystemRecordType type, ByteKey identity, Permit permit, RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.GC,
        admitted -> fenceForGcAdmitted(type, identity, permit, admitted));
  }

  private CompletableFuture<Void> fenceForGcAdmitted(SystemRecordType type, ByteKey identity,
      Permit permit, RequestScope scope) {
    requireTypeSupported(type);
    requireGcFencing();
    return requireCurrentGcFencing(scope).thenCompose(ignored ->
        new HBaseSystemRecordGcMutations(this, binding).prepareFence(type, identity, permit, scope));
  }

  CompletableFuture<Optional<ByteKey>> readInvocationWindowEvidence(ByteKey identity, RequestScope scope) {
    byte[] row = binding.row(SystemRecordType.INVOCATION, identity);
    return execute(scope, logicalReadPayloadBytes(row), table -> table.get(new Get(row)
        .setConsistency(Consistency.STRONG)
        .addColumn(SystemTableBinding.GC_FENCE_FAMILY, InvocationWindowEvidence.COLUMN)))
        .thenApply(result -> Optional.ofNullable(result.getValue(
            SystemTableBinding.GC_FENCE_FAMILY, InvocationWindowEvidence.COLUMN)).map(ByteKey::copyOf));
  }

  CompletableFuture<Optional<ByteKey>> readInvocationClosureEvidence(ByteKey identity, RequestScope scope) {
    byte[] row = binding.row(SystemRecordType.INVOCATION, identity);
    return execute(scope, logicalReadPayloadBytes(row), table -> table.get(new Get(row)
        .setConsistency(Consistency.STRONG)
        .addColumn(SystemTableBinding.GC_FENCE_FAMILY, InvocationClosureEvidence.COLUMN)))
        .thenApply(result -> Optional.ofNullable(result.getValue(
            SystemTableBinding.GC_FENCE_FAMILY, InvocationClosureEvidence.COLUMN)).map(ByteKey::copyOf)
            .map(InvocationClosureEvidence::checked));
  }

  CompletableFuture<Boolean> persistInvocationWindowEvidence(ByteKey identity, ByteKey expected,
      Optional<ByteKey> previousEvidence, ByteKey evidence, Permit permit, RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.GC,
        admitted -> persistInvocationWindowEvidenceAdmitted(identity, expected,
            previousEvidence, evidence, permit, admitted));
  }

  private CompletableFuture<Boolean> persistInvocationWindowEvidenceAdmitted(ByteKey identity,
      ByteKey expected, Optional<ByteKey> previousEvidence, ByteKey evidence,
      Permit permit, RequestScope scope) {
    requireGcFencing();
    return requireCurrentGcFencing(scope).thenCompose(ignored ->
        new HBaseSystemRecordGcMutations(this, binding).persistInvocationWindowEvidence(
            identity, expected, previousEvidence, evidence, permit, scope));
  }

  CompletableFuture<Boolean> transitionInvocationWindow(ByteKey identity, ByteKey expected,
      ByteKey replacement, ByteKey evidence, Permit permit, RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.GC,
        admitted -> transitionInvocationWindowAdmitted(identity, expected, replacement, evidence,
            permit, admitted));
  }

  private CompletableFuture<Boolean> transitionInvocationWindowAdmitted(ByteKey identity,
      ByteKey expected, ByteKey replacement, ByteKey evidence, Permit permit, RequestScope scope) {
    requireGcFencing();
    return requireCurrentGcFencing(scope).thenCompose(ignored ->
        new HBaseSystemRecordGcMutations(this, binding).transitionInvocationWindow(
            identity, expected, replacement, evidence, permit, scope));
  }

  CompletableFuture<Boolean> transitionProvenInvocationWindow(ByteKey identity, ByteKey expected,
      ByteKey replacement, ByteKey evidence, ByteKey proof, boolean install, Permit permit, RequestScope scope) {
    return withWriterTicket(scope, BackupWriterTicket.Kind.GC,
        admitted -> transitionProvenInvocationWindowAdmitted(identity, expected, replacement,
            evidence, proof, install, permit, admitted));
  }

  private CompletableFuture<Boolean> transitionProvenInvocationWindowAdmitted(ByteKey identity,
      ByteKey expected, ByteKey replacement, ByteKey evidence, ByteKey proof, boolean install,
      Permit permit, RequestScope scope) {
    requireGcFencing();
    return requireCurrentGcFencing(scope).thenCompose(ignored ->
        new HBaseSystemRecordGcMutations(this, binding).transitionProvenInvocationWindow(
            identity, expected, replacement, evidence, proof, install, permit, scope));
  }

  Filter liveValueCondition(byte[] expected) {
    var value = new SingleColumnValueFilter(binding.family(), VALUE,
        CompareOperator.EQUAL, new BinaryComparator(expected));
    value.setFilterIfMissing(true);
    var notRetired = new SingleColumnValueFilter(binding.family(), TOMBSTONE,
        CompareOperator.EQUAL, new NullComparator());
    notRetired.setFilterIfMissing(false);
    return new FilterList(FilterList.Operator.MUST_PASS_ALL, value, notRetired);
  }

  private Put put(byte[] row, byte[] value) {
    return new Put(row).setDurability(Durability.SYNC_WAL)
        .addColumn(binding.family(), VALUE, value);
  }

  private <T> CompletableFuture<T> withWriterTicket(RequestScope scope, BackupWriterTicket.Kind kind,
      java.util.function.Function<RequestScope, CompletableFuture<T>> operation) {
    CommitControlStore control = backupWriterControl;
    return control == null ? operation.apply(scope)
        : BackupWriterTicketWork.runForCurrentOwner(control, binding.tableGroupId(), kind, scope, operation);
  }

  private <T> CompletableFuture<T> execute(
      RequestScope scope,
      Function<AsyncTable<AdvancedScanResultConsumer>, CompletableFuture<T>> operation) {
    return execute(scope, 0, operation);
  }

  <T> CompletableFuture<T> execute(
      RequestScope scope, long logicalRequestPayloadBytes,
      Function<AsyncTable<AdvancedScanResultConsumer>, CompletableFuture<T>> operation) {
    return HBaseRequestCompletion.startRequest(scope, logicalRequestPayloadBytes, () -> {
      long timeout = Math.max(1, Math.min(TimeUnit.SECONDS.toNanos(30), scope.remainingDeadlineNanos()));
      AsyncTable<AdvancedScanResultConsumer> table = connection.getTableBuilder(binding.table())
          .setOperationTimeout(timeout, TimeUnit.NANOSECONDS)
          .setRpcTimeout(timeout, TimeUnit.NANOSECONDS)
          .setReadRpcTimeout(timeout, TimeUnit.NANOSECONDS)
          .setScanTimeout(timeout, TimeUnit.NANOSECONDS)
          .build();
      return operation.apply(table);
    });
  }

  long logicalReadPayloadBytes(byte[] row) {
    return (long) row.length + binding.family().length;
  }

  long logicalMutationPayloadBytes(byte[] row, long valueBytes) {
    return (long) row.length + binding.family().length + VALUE.length + valueBytes;
  }

  private long logicalScanPayloadBytes(Scan scan) {
    return (long) scan.getStartRow().length + scan.getStopRow().length
        + binding.family().length + (gcFencingSupported ? SystemTableBinding.GC_FENCE_FAMILY.length : 0)
        + VALUE.length;
  }

  private static byte[] checkedValue(ByteKey value) {
    validateValueLength(value.length());
    return value.bytes();
  }

  private void requireTypeSupported(SystemRecordType type) {
    Objects.requireNonNull(type, "type");
    if (type == SystemRecordType.COMPACTION && !compactionSupported) {
      throw new IllegalStateException("system table does not declare J52 Compact capability");
    }
    // RESULT marks the M3 system-record capability, including its private workset pages.
    if ((type == SystemRecordType.RESULT || type == SystemRecordType.TABLE_GROUP_IDENTITY
        || type == SystemRecordType.WORKSET)
        && !resultsSupported) {
      throw new IllegalStateException("system table does not declare M3 record capability");
    }
    if ((type == SystemRecordType.LEASE_STATE || type == SystemRecordType.LEASE_ENUMERATION
        || type == SystemRecordType.EXPIRY_CANDIDATE || type == SystemRecordType.AUXILIARY
        || type == SystemRecordType.LEASE_RESULT || type == SystemRecordType.LEASE_BINDING
        || type == SystemRecordType.LEASE_EXPIRY_CHECKPOINT)
        && !auxiliarySupported) {
      throw new IllegalStateException("system table does not declare M4 auxiliary capability");
    }
    if (type == SystemRecordType.LEASE_BINDING && !leaseBindingsSupported) {
      throw new IllegalStateException("system table does not declare J41 Lease binding capability");
    }
    if (type == SystemRecordType.LEASE_EXPIRY_CHECKPOINT && !leaseExpiryCheckpointsSupported) {
      throw new IllegalStateException("system table does not declare J43 Lease expiry capability");
    }
    if ((type == SystemRecordType.EVENT_REVISION_INDEX
        || type == SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT) && !eventRevisionIndexSupported) {
      throw new IllegalStateException("system table does not declare J44 event index capability");
    }
    if (type == SystemRecordType.MAINTENANCE_ALARM && !maintenanceAlarmsSupported) {
      throw new IllegalStateException(
          "system table does not declare J54.5a maintenance alarm capability");
    }
    if (type == SystemRecordType.DEPLOYMENT_BINDING && !deploymentBindingsSupported) {
      throw new IllegalStateException(
          "system table does not declare J54.3 deployment binding capability");
    }
    if ((type == SystemRecordType.MEMBER_DIRECTORY_ROOT
        || type == SystemRecordType.MEMBER_DIRECTORY_PAGE) && !memberDirectorySupported) {
      throw new IllegalStateException(
          "system table does not declare J54 member directory capability");
    }
  }

  private static void validateValueLength(int length) {
    if (length == 0 || length > MAX_RECORD_BYTES) {
      throw new IllegalArgumentException("system record value exceeds its storage budget");
    }
  }
}
