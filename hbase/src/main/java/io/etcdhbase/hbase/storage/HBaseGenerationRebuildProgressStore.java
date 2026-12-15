package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.GenerationRebuildProgress;
import io.etcdhbase.core.maintenance.GenerationRebuildProgressCodec;
import io.etcdhbase.core.maintenance.GenerationRebuildProgressStore;
import io.etcdhbase.core.maintenance.RestoreRoot;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;

/** HBase single-row CAS store for generation-rebuild import progress. */
public final class HBaseGenerationRebuildProgressStore implements GenerationRebuildProgressStore {
  /** Capability for a durable receipt; it does not revalidate mutable target contents. */
  public static final class VerifiedTarget {
    private final GenerationRebuildPlan plan;
    private final RestoreRoot root;

    private VerifiedTarget(GenerationRebuildPlan plan, RestoreRoot root) {
      this.plan = plan;
      this.root = root;
    }

    void requireMatches(SystemTableBinding binding, io.etcdhbase.core.commit.CommitState baseline) {
      var mapping = plan.systemTableMapping();
      var cut = root.sourceCut();
      if (!mapping.targetPhysicalTable().equals(ByteKey.copyOf(binding.table().getName()))
          || !mapping.targetBindingFingerprint().equals(binding.profileFingerprint())
          || !plan.tableGroupIdentity().equals(ByteKey.copyOf(
              binding.tableGroupId().getBytes(java.nio.charset.StandardCharsets.UTF_8)))
          || baseline.publishedSequence() != cut.publishedSequence()
          || baseline.publishedRevision() != cut.publishedRevision()
          || baseline.compactRevision() != cut.compactRevision()) {
        throw new IllegalArgumentException("restored control baseline differs from its verified target or cut");
      }
    }
  }

  /**
   * Strongly reads the exact verified root and its receipt. The caller must independently
   * revalidate target contents and exclude concurrent direct target writers before activation.
   */
  public VerifiedTarget verifyTarget(GenerationRebuildPlan plan, RestoreRoot root) throws IOException {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(root, "root");
    root.verify(plan, root.sourceCut());
    validateTableBindings(plan);
    var progress = load(plan, root.sourceCut()).orElseThrow(
        () -> new IllegalStateException("restore progress is missing"));
    if (progress.completedStage().orElse(null) != GenerationRebuildProgress.Stage.TARGET_VERIFIED) {
      throw new IllegalStateException("restore target is not verified");
    }
    var durableRoot = loadRoot(plan, root.sourceCut()).orElseThrow(
        () -> new IllegalStateException("verified restore root is missing"));
    if (!Arrays.equals(root.encode(), durableRoot.encode())) {
      throw new IllegalStateException("restore root differs from durable verification");
    }
    return new VerifiedTarget(plan, durableRoot);
  }
  private static final byte[] ROW_DOMAIN = {'E', 'H', 'J', '5', '3', 'R', 1};
  private static final byte[] FAMILY = {'p'};
  private static final byte[] STATE = {'s'};
  private static final byte[] ROOT = {'r'};
  private static final String FORMAT_ATTRIBUTE = "etcdhbase.m5.j53.progress.format";
  private static final String FORMAT_VALUE = Integer.toString(
      GenerationRebuildProgressCodec.FORMAT_VERSION);
  private static final int MAX_VALUE_BYTES = GenerationRebuildProgressCodec.MAX_ENCODED_BYTES;
  private static final int MAX_ROOT_BYTES = 1 << 20;

  private final AsyncConnection connection;
  private final TableName progressTable;
  private final Duration operationTimeout;

  public HBaseGenerationRebuildProgressStore(AsyncConnection connection, TableName progressTable,
      Duration operationTimeout) {
    this.connection = Objects.requireNonNull(connection, "connection");
    this.progressTable = Objects.requireNonNull(progressTable, "progressTable");
    this.operationTimeout = Objects.requireNonNull(operationTimeout, "operationTimeout");
    if (operationTimeout.isNegative() || operationTimeout.isZero()
        || operationTimeout.toMillis() <= 0) {
      throw new IllegalArgumentException("operation timeout must be positive");
    }
  }

  /** Descriptor for a dedicated, non-expiring progress table provisioned by the admin caller. */
  public static TableDescriptor descriptor(TableName table) {
    Objects.requireNonNull(table, "table");
    return TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
            .setMaxVersions(1)
            .setTimeToLive(HConstants.FOREVER)
            .build())
        .setDurability(Durability.SYNC_WAL)
        .setValue(FORMAT_ATTRIBUTE, FORMAT_VALUE)
        .build();
  }

  @Override
  public Optional<GenerationRebuildProgress> load(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) throws IOException {
    validateTable(plan);
    Objects.requireNonNull(sourceCut, "sourceCut");
    byte[] row = rowKey(plan.operationId());
    Optional<byte[]> encoded = readEncodedValue(row, STATE, "read rebuild progress");
    if (encoded.isEmpty()) return Optional.empty();
    return Optional.of(GenerationRebuildProgressCodec.decode(
        encoded.orElseThrow(), plan, sourceCut));
  }

  /** Reads the separately durable restore root after checking its operation and cut binding. */
  @Override
  public Optional<RestoreRoot> loadRoot(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) throws IOException {
    validateTable(plan);
    Objects.requireNonNull(sourceCut, "sourceCut");
    byte[] row = rowKey(plan.operationId());
    Optional<byte[]> encoded = readEncodedValue(row, ROOT, "read restore root");
    if (encoded.isEmpty()) return Optional.empty();

    GenerationRebuildProgress progress = load(plan, sourceCut)
        .orElseThrow(() -> new IllegalStateException("restore root exists without rebuild progress"));
    RestoreRoot root = RestoreRoot.decode(encoded.orElseThrow(), plan);
    root.verify(plan, sourceCut);
    if (!root.pageCheckpoints().equals(progress.pageCheckpoints())
        || progress.completedStage().orElse(null) == GenerationRebuildProgress.Stage.TARGET_VALIDATED_EMPTY) {
      throw new IllegalStateException("restore root differs from durable import progress");
    }
    progress.resultDigest(GenerationRebuildProgress.Stage.DATA_IMPORTED).ifPresent(digest -> {
      if (!root.targetPhysicalContentDigest().equals(digest)) {
        throw new IllegalStateException("restore root differs from the data-import receipt");
      }
    });
    progress.resultDigest(GenerationRebuildProgress.Stage.TARGET_VERIFIED).ifPresent(digest -> {
      if (!root.digest().equals(digest)) {
        throw new IllegalStateException("restore root differs from the target-verification receipt");
      }
    });
    return Optional.of(root);
  }

  /** Persists one canonical restore root after every planned import stream reached EOF. */
  @Override
  public boolean createRootIfAbsent(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut, RestoreRoot root) throws IOException {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(sourceCut, "sourceCut");
    Objects.requireNonNull(root, "root");
    validateTable(plan);
    root.verify(plan, sourceCut);
    byte[] row = rowKey(plan.operationId());
    byte[] desired = encodeRoot(root);

    Optional<RestoreRoot> existing = loadRoot(plan, sourceCut);
    if (existing.isPresent()) {
      return Arrays.equals(existing.orElseThrow().encode(), desired);
    }
    GenerationRebuildProgress progress = load(plan, sourceCut)
        .orElseThrow(() -> new IllegalStateException("cannot persist a root without rebuild progress"));
    if (progress.completedStage().orElse(null) != GenerationRebuildProgress.Stage.IMPORT_STARTED
        || !allImportStreamsComplete(plan, progress)) {
      throw new IllegalStateException("restore root requires complete import page receipts");
    }
    if (!root.pageCheckpoints().equals(progress.pageCheckpoints())) {
      throw new IllegalArgumentException(
          "restore root page receipts differ from durable import progress");
    }

    var request = CheckAndMutate.newBuilder(row).ifNotExists(FAMILY, ROOT)
        .build(progressPut(row, ROOT, desired));
    return mutateAndConfirm(request, row, ROOT, desired, "persist restore root");
  }

  @Override
  public boolean createIfAbsent(GenerationRebuildProgress initial) throws IOException {
    Objects.requireNonNull(initial, "initial");
    if (initial.completedStage().isPresent()) {
      throw new IllegalArgumentException("initial rebuild progress must not contain stage receipts");
    }
    validateTable(initial.plan());
    byte[] row = rowKey(initial.plan().operationId());
    byte[] desired = encode(initial);
    Optional<byte[]> observed = readEncodedValue(row, STATE, "read rebuild progress");
    if (observed.isPresent()) {
      GenerationRebuildProgress existing = GenerationRebuildProgressCodec.decode(
          observed.orElseThrow(), initial.plan(), initial.sourceCut());
      return existing.sameState(initial);
    }

    var request = CheckAndMutate.newBuilder(row).ifNotExists(FAMILY, STATE)
        .build(progressPut(row, STATE, desired));
    return mutateAndConfirm(request, row, STATE, desired, "create rebuild progress");
  }

  @Override
  public boolean compareAndSet(GenerationRebuildProgress expected,
      GenerationRebuildProgress replacement) throws IOException {
    Objects.requireNonNull(expected, "expected");
    Objects.requireNonNull(replacement, "replacement");
    if (!replacement.isDirectSuccessorOf(expected)) {
      throw new IllegalArgumentException("progress replacement must be the direct successor");
    }
    validateTable(expected.plan());
    validateTableBindings(expected.plan());
    byte[] row = rowKey(expected.plan().operationId());
    byte[] expectedBytes = encode(expected);
    byte[] desired = encode(replacement);

    Optional<byte[]> observed = readEncodedValue(row, STATE, "read rebuild progress");
    if (observed.isEmpty()) return false;
    byte[] current = observed.orElseThrow();
    if (Arrays.equals(current, desired)) {
      requireDurableRootForCompletion(replacement);
      return true;
    }
    if (!Arrays.equals(current, expectedBytes)) return false;
    requireDurableRootForCompletion(replacement);

    var request = CheckAndMutate.newBuilder(row).ifEquals(FAMILY, STATE, expectedBytes)
        .build(progressPut(row, STATE, desired));
    return mutateAndConfirm(request, row, STATE, desired,
        "advance rebuild progress");
  }

  private void validateTable(GenerationRebuildPlan plan) throws IOException {
    Objects.requireNonNull(plan, "plan");
    validateTableBindings(plan);
    TableDescriptor descriptor = await(connection.getAdmin().getDescriptor(progressTable),
        "read progress table descriptor");
    if (!descriptor.getTableName().equals(progressTable)
        || descriptor.getColumnFamilyCount() != 1
        || !descriptor.hasColumnFamily(FAMILY)
        || descriptor.getColumnFamily(FAMILY).getMaxVersions() != 1
        || descriptor.getColumnFamily(FAMILY).getTimeToLive() != HConstants.FOREVER
        || descriptor.getDurability() != Durability.SYNC_WAL
        || !FORMAT_VALUE.equals(descriptor.getValue(FORMAT_ATTRIBUTE))) {
      throw new IllegalArgumentException("progress table does not match the J53 record format");
    }
    if (!await(connection.getAdmin().isTableEnabled(progressTable),
        "check progress table state")) {
      throw new IllegalStateException("progress table must remain enabled");
    }
  }

  private void validateTableBindings(GenerationRebuildPlan plan) {
    ByteKey progressIdentity = ByteKey.copyOf(progressTable.getName());
    if (plan.source().physicalTables().contains(progressIdentity)
        || plan.target().physicalTables().contains(progressIdentity)) {
      throw new IllegalArgumentException("progress table must be separate from source and target");
    }
  }

  private Optional<byte[]> readEncodedValue(byte[] row, byte[] requestedQualifier,
      String operation) throws IOException {
    Result result = await(table().get(new Get(row).setConsistency(Consistency.STRONG)
        .addFamily(FAMILY).readVersions(1)), operation);
    return selectEncodedValue(result, row, requestedQualifier, operation);
  }

  static Optional<byte[]> selectEncodedValue(Result result, byte[] row, byte[] requestedQualifier,
      String operation) {
    if (result.isEmpty()) return Optional.empty();
    Cell[] cells = result.rawCells();
    if (cells == null || cells.length == 0 || cells.length > 2) {
      throw new IllegalArgumentException("progress row contains an unexpected cell layout");
    }
    Cell state = null;
    Cell root = null;
    for (Cell cell : cells) {
      if (!Arrays.equals(CellUtil.cloneRow(cell), row)
          || !Arrays.equals(CellUtil.cloneFamily(cell), FAMILY)
          || cell.getType() != Cell.Type.Put) {
        throw new IllegalArgumentException("progress row contains an unexpected cell layout");
      }
      if (Arrays.equals(CellUtil.cloneQualifier(cell), STATE) && state == null) {
        state = cell;
      } else if (Arrays.equals(CellUtil.cloneQualifier(cell), ROOT) && root == null) {
        root = cell;
      } else {
        throw new IllegalArgumentException("progress row contains an unknown or duplicate qualifier");
      }
      int maximum = cell == root ? MAX_ROOT_BYTES : MAX_VALUE_BYTES;
      int valueLength = cell.getValueLength();
      if (valueLength <= 0 || valueLength > maximum) {
        throw new IllegalArgumentException(operation + " value is outside its size limit");
      }
    }
    if (state == null && root != null) {
      throw new IllegalArgumentException("restore root exists without its progress state");
    }
    Cell requested = Arrays.equals(requestedQualifier, STATE) ? state : root;
    return requested == null ? Optional.empty()
        : Optional.of(CellUtil.cloneValue(requested));
  }

  private boolean mutateAndConfirm(CheckAndMutate request, byte[] row, byte[] qualifier,
      byte[] desired, String operation) throws IOException {
    try {
      CheckAndMutateResult result = await(table().checkAndMutate(request), operation);
      if (result.isSuccess()) return true;
      Optional<byte[]> observed = readEncodedValue(row, qualifier, operation);
      return observed.map(value -> Arrays.equals(value, desired)).orElse(false);
    } catch (IOException uncertain) {
      if (Thread.currentThread().isInterrupted()) throw uncertain;
      try {
        Optional<byte[]> observed = readEncodedValue(row, qualifier, operation);
        if (observed.map(value -> Arrays.equals(value, desired)).orElse(false)) return true;
      } catch (IOException readFailure) {
        uncertain.addSuppressed(readFailure);
      }
      throw new IOException(operation + " acknowledgement is unknown; desired state was not confirmed",
          uncertain);
    }
  }

  private AsyncTable<?> table() {
    return connection.getTableBuilder(progressTable)
        .setOperationTimeout(operationTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .build();
  }

  private Put progressPut(byte[] row, byte[] qualifier, byte[] value) {
    return new Put(row).setDurability(Durability.SYNC_WAL).addColumn(FAMILY, qualifier, value);
  }

  private static byte[] encode(GenerationRebuildProgress progress) {
    byte[] encoded = GenerationRebuildProgressCodec.encode(progress);
    if (encoded.length > MAX_VALUE_BYTES) {
      throw new IllegalArgumentException("progress value is outside its size limit");
    }
    return encoded;
  }

  private static byte[] encodeRoot(RestoreRoot root) {
    byte[] encoded = root.encode();
    if (encoded.length > MAX_ROOT_BYTES) {
      throw new IllegalArgumentException("restore root is outside its size limit");
    }
    return encoded;
  }

  private static boolean allImportStreamsComplete(GenerationRebuildPlan plan,
      GenerationRebuildProgress progress) {
    var checkpoints = progress.pageCheckpoints();
    var expected = plan.importStreamIds();
    if (checkpoints.size() != expected.size()) return false;
    for (int index = 0; index < expected.size(); index++) {
      var checkpoint = checkpoints.get(index);
      if (!checkpoint.streamId().equals(expected.get(index)) || !checkpoint.complete()) return false;
    }
    return true;
  }

  private void requireDurableRootForCompletion(GenerationRebuildProgress progress)
      throws IOException {
    GenerationRebuildProgress.Stage stage = progress.completedStage().orElse(null);
    if (stage != GenerationRebuildProgress.Stage.DATA_IMPORTED
        && stage != GenerationRebuildProgress.Stage.TARGET_VERIFIED) return;
    RestoreRoot root = loadRoot(progress.plan(), progress.sourceCut())
        .orElseThrow(() -> new IllegalStateException(
            "completed import progress requires a durable restore root"));
    if (stage == GenerationRebuildProgress.Stage.DATA_IMPORTED) {
      progress.dataImported(root);
    } else {
      progress.targetVerified(root);
    }
  }

  private static byte[] rowKey(UUID operationId) {
    ByteBuffer row = ByteBuffer.allocate(ROW_DOMAIN.length + Long.BYTES * 2);
    row.put(ROW_DOMAIN)
        .putLong(operationId.getMostSignificantBits())
        .putLong(operationId.getLeastSignificantBits());
    return row.array();
  }

  private <T> T await(java.util.concurrent.CompletableFuture<T> future, String operation)
      throws IOException {
    try {
      return future.get(operationTimeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(operation + " was interrupted", interrupted);
    } catch (ExecutionException | TimeoutException failure) {
      throw new IOException(operation + " was not confirmed", failure);
    }
  }
}
