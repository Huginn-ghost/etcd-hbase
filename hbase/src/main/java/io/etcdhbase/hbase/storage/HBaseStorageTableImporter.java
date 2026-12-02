package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.GenerationRebuildProgress;
import io.etcdhbase.core.maintenance.GenerationRebuildProgressStore;
import io.etcdhbase.core.maintenance.RestoreRoot;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.codec.RevisionTimestamp;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.hbase.codec.StorageMessages;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Bounded, same-layout storage-table import with raw-cell and logical strong-readback proofs. */
public final class HBaseStorageTableImporter {
  private static final byte[] PHYSICAL_DOMAIN = {'E', 'H', 'J', '5', '3', 'P', 1};
  private static final byte[] DERIVED_DOMAIN = {'E', 'H', 'J', '5', '3', 'D', 1};
  private static final byte[] LOGICAL_DOMAIN = {'E', 'H', 'J', '5', '3', 'L', 1};
  private static final int MAX_ROW_KEY_BYTES = GenerationRebuildProgress.MAX_CURSOR_BYTES;

  /** Explicit work bounds; a row larger than either row limit is rejected without a root. */
  public record Limits(int pageRows, long pageBytes, int maxRowCells, long maxRowBytes,
      long maxTableRows, long maxTableBytes, Duration operationTimeout) {
    public Limits {
      Objects.requireNonNull(operationTimeout, "operationTimeout");
      if (pageRows <= 0 || pageBytes <= 0 || maxRowCells <= 0 || maxRowBytes <= 0
          || maxTableRows <= 0 || maxTableBytes <= 0 || pageBytes < maxRowBytes
          || maxTableBytes < maxRowBytes || operationTimeout.isNegative()
          || operationTimeout.isZero() || operationTimeout.toMillis() <= 0) {
        throw new IllegalArgumentException("invalid storage import limits");
      }
    }
  }

  /** Strongly verified table proof and the last durable page receipt after resumable import. */
  public record ResumableImport(RestoreRoot.TableProof proof,
      GenerationRebuildProgress progress) {
    public ResumableImport {
      Objects.requireNonNull(proof, "proof");
      Objects.requireNonNull(progress, "progress");
    }
  }

  private HBaseStorageTableImporter() {}

  /** Validates the only conversion supported by this slice before any table is written. */
  public static void validateMapping(GenerationRebuildPlan.TableMapping mapping,
      StorageTableBinding source, StorageTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor) {
    Objects.requireNonNull(mapping, "mapping");
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(sourceDescriptor, "sourceDescriptor");
    Objects.requireNonNull(targetDescriptor, "targetDescriptor");
    if (!mapping.sourcePhysicalTable().equals(physicalTable(source.table()))
        || !mapping.targetPhysicalTable().equals(physicalTable(target.table()))) {
      throw new IllegalArgumentException("table mapping differs from its HBase bindings");
    }
    if (source.layout() != target.layout()) {
      throw new IllegalArgumentException("only same-layout table imports are supported");
    }
    RestoreRoot.DerivedDomain expectedDomain = guardDomain(source.layout());
    if (!mapping.requiredDerivedDomains().equals(List.of(expectedDomain))) {
      throw new IllegalArgumentException(
          "storage import requires exactly its layout guard proof; other derived domains are unsupported");
    }
    source.validate(sourceDescriptor);
    target.validate(targetDescriptor);
    int sourceVersions = sourceDescriptor.getColumnFamily(source.family()).getMaxVersions();
    int targetVersions = targetDescriptor.getColumnFamily(target.family()).getMaxVersions();
    if (sourceVersions != targetVersions) {
      throw new IllegalArgumentException("source and target version retention must match");
    }
  }

  /** Rejects even a tombstone-only destination before an import can issue its first mutation. */
  public static void requireRawEmpty(AsyncConnection connection, StorageTableBinding target,
      Limits limits) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(limits, "limits");
    AsyncTable<?> table = table(connection, target.table(), limits.operationTimeout());
    Scan scan = rawScan(target, limits).setLimit(1);
    try (ResultScanner scanner = table.getScanner(scan)) {
      Result result = scanner.next();
      if (result != null && result.rawCells() != null && result.rawCells().length > 0) {
        throw new IllegalStateException("generation rebuild target table is not raw-empty");
      }
    }
  }

  /** Reconstructs the import proof without mutating a previously started target. */
  public static RestoreRoot.TableProof verifyImportedTable(AsyncConnection connection,
      GenerationRebuildPlan.TableMapping mapping, StorageTableBinding source,
      StorageTableBinding target, TableDescriptor sourceDescriptor,
      TableDescriptor targetDescriptor, Limits limits) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(limits, "limits");
    validateMapping(mapping, source, target, sourceDescriptor, targetDescriptor);
    return buildImportedProof(connection, mapping, source, target, sourceDescriptor,
        targetDescriptor, limits);
  }

  /**
   * Imports one bounded page at a time and advances the durable source cursor only after every
   * destination row in that page has an exact strong raw readback. Replaying an uncheckpointed
   * page accepts an already exact row and rejects any conflicting target content.
   */
  public static ResumableImport importTableResumable(AsyncConnection connection,
      GenerationRebuildPlan.TableMapping mapping, StorageTableBinding source,
      StorageTableBinding target, TableDescriptor sourceDescriptor,
      TableDescriptor targetDescriptor, Limits limits, GenerationRebuildProgress progress,
      GenerationRebuildProgressStore progressStore) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(progress, "progress");
    Objects.requireNonNull(progressStore, "progressStore");
    validateMapping(mapping, source, target, sourceDescriptor, targetDescriptor);
    GenerationRebuildPlan plan = progress.plan();
    RestoreRoot.SourceCut sourceCut = progress.sourceCut();
    if (progress.completedStage().orElse(null) != GenerationRebuildProgress.Stage.IMPORT_STARTED
        || !plan.tableMappings().contains(mapping)) {
      throw new IllegalArgumentException("storage import is not bound to a started generation rebuild");
    }

    String streamId = "storage:" + mapping.tableId();
    GenerationRebuildProgress current = progressStore.load(plan, sourceCut)
        .orElseThrow(() -> new IOException("started generation rebuild progress is not durable"));
    if (!current.isBoundTo(plan, sourceCut)
        || current.completedStage().orElse(null) != GenerationRebuildProgress.Stage.IMPORT_STARTED) {
      throw new IOException("durable generation rebuild progress is not at the storage import stage");
    }
    Optional<GenerationRebuildProgress.PageCheckpoint> checkpoint =
        current.pageCheckpoint(streamId);
    AsyncTable<?> sourceTable = table(connection, source.table(), limits.operationTimeout());
    AsyncTable<?> targetTable = table(connection, target.table(), limits.operationTimeout());
    while (checkpoint.isEmpty() || !checkpoint.orElseThrow().complete()) {
      Optional<ByteKey> cursor = checkpoint.flatMap(
          GenerationRebuildProgress.PageCheckpoint::lastSourceRow);
      long rowsBefore = checkpoint.map(
          GenerationRebuildProgress.PageCheckpoint::sourceRows).orElse(0L);
      long bytesBefore = checkpoint.map(
          GenerationRebuildProgress.PageCheckpoint::sourceBytes).orElse(0L);
      HBaseRawTableScanner.Page page = HBaseRawTableScanner.readPage(sourceTable,
          source.family(), cursor, limits, rowsBefore, bytesBefore);
      for (HBaseRawTableScanner.Row row : page.rows()) {
        DecodedPhysicalRow decoded = decodePhysicalRow(source, row.key(), target);
        validateRecordCells(source, decoded.key(), decoded.sourceRevision(), row.cells());
        List<KeyValue> targetCells = row.cells().stream()
            .map(cell -> transformCell(cell, source, target, decoded)).toList();
        ensureExactTargetRow(targetTable, target.family(), decoded.targetRow(), targetCells, limits);
      }

      GenerationRebuildProgress replacement = current.pageImported(streamId,
          page.lastSourceRow(), page.rows().size(), page.sourceCells(), page.sourceBytes(),
          page.digest(), page.complete());
      if (!progressStore.compareAndSet(current, replacement)) {
        throw new IOException("storage import progress changed concurrently; resume from durable state");
      }
      current = replacement;
      checkpoint = current.pageCheckpoint(streamId);
    }

    RestoreRoot.TableProof proof = verifyImportedTable(connection, mapping, source, target,
        sourceDescriptor, targetDescriptor, limits);
    return new ResumableImport(proof, current);
  }

  private static void ensureExactTargetRow(AsyncTable<?> targetTable, byte[] targetFamily,
      byte[] targetRow, List<KeyValue> expectedCells, Limits limits) throws IOException {
    Optional<HBaseRawTableScanner.Row> observed = HBaseRawTableScanner.readExactRow(
        targetTable, targetFamily, targetRow, limits);
    if (observed.isPresent()) {
      requireExactTargetRow(observed.orElseThrow(), targetFamily, targetRow, expectedCells);
      return;
    }

    try {
      awaitWrite(targetTable.mutateRow(mutation(targetRow, expectedCells)),
          limits.operationTimeout());
    } catch (IOException uncertainWrite) {
      if (Thread.currentThread().isInterrupted()) throw uncertainWrite;
      try {
        Optional<HBaseRawTableScanner.Row> afterUncertainWrite =
            HBaseRawTableScanner.readExactRow(targetTable, targetFamily, targetRow, limits);
        if (afterUncertainWrite.isPresent()) {
          requireExactTargetRow(afterUncertainWrite.orElseThrow(), targetFamily,
              targetRow, expectedCells);
          return;
        }
      } catch (IOException | RuntimeException readFailure) {
        uncertainWrite.addSuppressed(readFailure);
      }
      throw uncertainWrite;
    }

    HBaseRawTableScanner.Row readback = HBaseRawTableScanner.readExactRow(
        targetTable, targetFamily, targetRow, limits)
        .orElseThrow(() -> new IllegalStateException(
            "target row is missing after a successful storage import write"));
    requireExactTargetRow(readback, targetFamily, targetRow, expectedCells);
  }

  private static void requireExactTargetRow(HBaseRawTableScanner.Row observed,
      byte[] targetFamily, byte[] targetRow, List<KeyValue> expectedCells) {
    if (!HBaseRawTableScanner.matchesCells(observed, targetRow, targetFamily, expectedCells)) {
      throw new IllegalStateException("target storage row conflicts with the planned imported content");
    }
  }

  private static RestoreRoot.TableProof buildImportedProof(AsyncConnection connection,
      GenerationRebuildPlan.TableMapping mapping, StorageTableBinding source,
      StorageTableBinding target, TableDescriptor sourceDescriptor,
      TableDescriptor targetDescriptor, Limits limits) throws IOException {
    SourceExpectedEvidence expected = collectSourceExpectedEvidence(connection, source, target,
        limits);
    TargetObservedEvidence observed = collectTargetObservedEvidence(connection, target, limits);
    requireTargetEvidenceMatches(expected, observed);

    LogicalEvidence sourceLogical = logicalEvidence(connection, source, sourceDescriptor, limits);
    LogicalEvidence targetLogical = logicalEvidence(connection, target, targetDescriptor, limits);
    requireLogicalEvidenceMatches(sourceLogical, targetLogical);

    RestoreRoot.DerivedProof derived = new RestoreRoot.DerivedProof(guardDomain(target.layout()),
        expected.targetGuards().rows(), observed.guards().rows(),
        expected.targetGuards().cells(), observed.guards().cells(),
        expected.targetGuards().encodedBytes(), observed.guards().encodedBytes(),
        expected.targetGuards().digest(), observed.guards().digest());
    RestoreRoot.LogicalProof logical = new RestoreRoot.LogicalProof(
        RestoreRoot.LOGICAL_NORMALIZATION_VERSION, sourceLogical.recordCount(),
        targetLogical.recordCount(), sourceLogical.digest(), targetLogical.digest());
    return new RestoreRoot.TableProof(mapping.tableId(), mapping.sourcePhysicalTable(),
        mapping.targetPhysicalTable(), expected.sourcePhysical().physicalProof(),
        observed.physical().physicalProof(), logical, List.of(derived));
  }

  private static SourceExpectedEvidence collectSourceExpectedEvidence(AsyncConnection connection,
      StorageTableBinding source, StorageTableBinding target, Limits limits) throws IOException {
    var sourcePhysical = new EvidenceAccumulator(PHYSICAL_DOMAIN);
    var expectedTarget = new EvidenceAccumulator(PHYSICAL_DOMAIN);
    var expectedDerived = new EvidenceAccumulator(derivedDomain(source.layout()));
    SourceEvidenceAccumulators evidence = new SourceEvidenceAccumulators(sourcePhysical,
        expectedTarget, expectedDerived);
    AsyncTable<?> sourceTable = table(connection, source.table(), limits.operationTimeout());
    scanRows(sourceTable, source, true, 1, limits,
        row -> addSourceRowExpectedEvidence(source, target, limits, row, evidence));
    return new SourceExpectedEvidence(sourcePhysical.finish(), expectedTarget.finish(),
        expectedDerived.finish());
  }

  private static void addSourceRowExpectedEvidence(StorageTableBinding source,
      StorageTableBinding target, Limits limits, RowBuffer row,
      SourceEvidenceAccumulators evidence) {
    DecodedPhysicalRow decoded = decodePhysicalRow(source, row.row(), target);
    var targetCellSet = new MultisetAccumulator();
    var targetGuardSet = new MultisetAccumulator();
    long targetBytes = 0;
    long targetGuardBytes = 0;
    long guardCellCount = 0;
    for (KeyValue cell : row.cells()) {
      KeyValue transformed = transformCell(cell, source, target, decoded);
      byte[] canonical = canonicalCell(transformed, decoded.targetRow(), target.family());
      targetCellSet.addCanonical(canonical);
      targetBytes = Math.addExact(targetBytes, canonical.length);
      if (isGuardPut(transformed, target)) {
        targetGuardSet.addCanonical(canonical);
        targetGuardBytes = Math.addExact(targetGuardBytes, canonical.length);
        guardCellCount++;
      }
    }
    validateRecordCells(source, decoded.key(), decoded.sourceRevision(), row.cells());
    if (targetBytes > limits.maxRowBytes()) {
      throw new IllegalArgumentException("re-encoded HBase row exceeds the configured byte bound");
    }
    if (Math.addExact(evidence.targetPhysical().encodedBytes(), targetBytes)
        > limits.maxTableBytes()) {
      throw new IllegalArgumentException("re-encoded HBase table exceeds the configured byte bound");
    }

    evidence.sourcePhysical().addRow(row.row(), row.cellCount(), row.encodedBytes(),
        row.cellSet().finish(new byte[] {'S'}));
    evidence.targetPhysical().addRow(decoded.targetRow(), row.cellCount(), targetBytes,
        targetCellSet.finish(new byte[] {'T'}));
    if (guardCellCount > 0) {
      evidence.targetGuards().addRow(decoded.targetRow(), guardCellCount, targetGuardBytes,
          targetGuardSet.finish(new byte[] {'G'}));
    }
  }

  private static TargetObservedEvidence collectTargetObservedEvidence(AsyncConnection connection,
      StorageTableBinding target, Limits limits) throws IOException {
    EvidenceAccumulator observedTarget = new EvidenceAccumulator(PHYSICAL_DOMAIN);
    EvidenceAccumulator observedDerived = new EvidenceAccumulator(derivedDomain(target.layout()));
    AsyncTable<?> targetTable = table(connection, target.table(), limits.operationTimeout());
    scanRows(targetTable, target, true, 1, limits, row -> {
      DecodedPhysicalRow decoded = decodePhysicalRow(target, row.row(), target);
      validateRecordCells(target, decoded.key(), decoded.sourceRevision(), row.cells());
      observedTarget.addRow(row.row(), row.cellCount(), row.encodedBytes(),
          row.cellSet().finish(new byte[] {'T'}));
      var guards = guardEvidence(row, target);
      if (guards.cellCount() > 0) {
        observedDerived.addRow(row.row(), guards.cellCount(), guards.encodedBytes(),
            guards.cellSet().finish(new byte[] {'G'}));
      }
    });
    return new TargetObservedEvidence(observedTarget.finish(), observedDerived.finish());
  }

  private static void requireTargetEvidenceMatches(SourceExpectedEvidence expected,
      TargetObservedEvidence observed) {
    if (!sameEvidence(expected.targetPhysical(), observed.physical())) {
      throw new IllegalStateException("target raw strong readback differs from imported cells");
    }
    if (!sameEvidence(expected.targetGuards(), observed.guards())) {
      throw new IllegalStateException("target guard strong readback differs from rebuilt guards");
    }
  }

  private static void requireLogicalEvidenceMatches(LogicalEvidence sourceLogical,
      LogicalEvidence targetLogical) {
    if (sourceLogical.recordCount() != targetLogical.recordCount()
        || !sourceLogical.digest().equals(targetLogical.digest())) {
      throw new IllegalStateException("source and target normalized logical records differ");
    }
  }

  private static LogicalEvidence logicalEvidence(AsyncConnection connection,
      StorageTableBinding binding, TableDescriptor descriptor, Limits limits) throws IOException {
    int versions = binding.layout() == StorageTableBinding.Layout.NATIVE
        ? descriptor.getColumnFamily(binding.family()).getMaxVersions() : 1;
    var evidence = new LogicalAccumulator();
    AsyncTable<?> table = table(connection, binding.table(), limits.operationTimeout());
    scanRows(table, binding, false, versions, limits, row -> {
      DecodedPhysicalRow decoded = decodePhysicalRow(binding, row.row(), binding);
      List<StoredRecordProof> records = validateRecordCells(
          binding, decoded.key(), decoded.sourceRevision(), row.cells());
      for (StoredRecordProof record : records) {
        evidence.add(record);
      }
    });
    return evidence.finish();
  }

  private static void scanRows(AsyncTable<?> table, StorageTableBinding binding, boolean raw,
      int visibleVersions, Limits limits, RowConsumer consumer) throws IOException {
    byte[] cursor = null;
    long totalRows = 0;
    long totalBytes = 0;
    while (true) {
      Scan scan = raw ? rawScan(binding, limits) : visibleScan(binding, visibleVersions, limits);
      if (cursor != null) {
        scan.withStartRow(cursor, false);
      }
      long pageRows = 0;
      long pageBytes = 0;
      boolean paused = false;
      RowBuffer row = null;
      try (ResultScanner scanner = table.getScanner(scan)) {
        for (Result result; (result = scanner.next()) != null;) {
          byte[] resultRow = result.getRow();
          if (resultRow == null || resultRow.length == 0
              || resultRow.length > MAX_ROW_KEY_BYTES) {
            throw new IllegalArgumentException("raw scan returned an invalid HBase row key");
          }
          if (row == null) {
            row = new RowBuffer(resultRow);
          } else if (!Arrays.equals(row.row(), resultRow)) {
            throw new IllegalStateException("HBase scanner split a row without a final fragment");
          }
          row.add(result, limits);
          if (result.mayHaveMoreCellsInRow()) {
            continue;
          }
          if (pageRows > 0
              && Math.addExact(pageBytes, row.encodedBytes()) > limits.pageBytes()) {
            row = null;
            paused = true;
            break;
          }
          if (totalRows >= limits.maxTableRows()
              || Math.addExact(totalBytes, row.encodedBytes()) > limits.maxTableBytes()) {
            throw new IllegalArgumentException("source table exceeds the configured import bounds");
          }
          consumer.accept(row);
          cursor = row.row();
          pageRows++;
          totalRows++;
          pageBytes = Math.addExact(pageBytes, row.encodedBytes());
          totalBytes = Math.addExact(totalBytes, row.encodedBytes());
          row = null;
          if (pageRows >= limits.pageRows() || pageBytes >= limits.pageBytes()) {
            paused = true;
            break;
          }
        }
      }
      if (row != null) {
        throw new IllegalStateException("HBase scanner ended with an incomplete row");
      }
      if (!paused) {
        return;
      }
      if (pageRows == 0 && cursor == null) {
        throw new IllegalArgumentException("one HBase row exceeds the configured page byte bound");
      }
    }
  }

  private static Scan rawScan(StorageTableBinding binding, Limits limits) {
    return new Scan().setRaw(true).readAllVersions().addFamily(binding.family())
        .setBatch(limits.maxRowCells()).setAllowPartialResults(true).setCaching(1)
        .setMaxResultSize(limits.pageBytes()).setConsistency(Consistency.STRONG);
  }

  private static Scan visibleScan(StorageTableBinding binding, int versions, Limits limits) {
    return new Scan().readVersions(versions).addFamily(binding.family())
        .setBatch(limits.maxRowCells()).setAllowPartialResults(true).setCaching(1)
        .setMaxResultSize(limits.pageBytes()).setConsistency(Consistency.STRONG);
  }

  private static AsyncTable<?> table(AsyncConnection connection,
      org.apache.hadoop.hbase.TableName name, Duration timeout) {
    long millis = timeout.toMillis();
    return connection.getTableBuilder(name)
        .setOperationTimeout(millis, TimeUnit.MILLISECONDS)
        .setScanTimeout(millis, TimeUnit.MILLISECONDS)
        .build();
  }

  private static DecodedPhysicalRow decodePhysicalRow(StorageTableBinding binding, byte[] row,
      StorageTableBinding targetBinding) {
    RowKeyCodecAccess.Decoded decoded = RowKeyCodecAccess.decode(binding, row);
    byte[] canonical = RowKeyCodecAccess.encode(binding, decoded.key(), decoded.revision());
    if (!Arrays.equals(row, canonical)) {
      throw new IllegalArgumentException("row key is not a canonical storage binding encoding");
    }
    byte[] targetRow = RowKeyCodecAccess.encode(targetBinding, decoded.key(), decoded.revision());
    return new DecodedPhysicalRow(decoded.key(), decoded.revision(), targetRow);
  }

  private static KeyValue transformCell(KeyValue sourceCell, StorageTableBinding source,
      StorageTableBinding target, DecodedPhysicalRow decoded) {
    requireKnownCell(source, sourceCell, true);
    KeyValue.Type type = cellType(sourceCell);
    byte[] qualifier = CellUtil.cloneQualifier(sourceCell);
    byte[] value = CellUtil.cloneValue(sourceCell);
    if (type == KeyValue.Type.Put && isGuardQualifier(source, qualifier)) {
      RowFenceMessages.Fence fence = RowFenceMessages.decode(value);
      validateFenceCoordinate(source, decoded, sourceCell.getTimestamp(), fence);
      value = RowFenceMessages.encode(fence);
    }
    return new KeyValue(decoded.targetRow(), target.family(), qualifier,
        sourceCell.getTimestamp(), type, value, CellUtil.cloneTags(sourceCell));
  }

  private static List<StoredRecordProof> validateRecordCells(StorageTableBinding binding,
      ByteKey logicalKey, Optional<Long> rowRevision, List<KeyValue> cells) {
    Map<Long, TimestampCells> byTimestamp = groupPutCellsByTimestamp(binding, cells);
    long currentTombstoneTimestamp = latestCurrentTombstoneTimestamp(binding, byTimestamp);
    List<StoredRecordProof> records = new ArrayList<>();
    for (Map.Entry<Long, TimestampCells> entry : byTimestamp.entrySet()) {
      validateTimestampGroup(binding, logicalKey, rowRevision, currentTombstoneTimestamp,
          entry.getKey(), entry.getValue()).ifPresent(records::add);
    }
    return List.copyOf(records);
  }

  private static Map<Long, TimestampCells> groupPutCellsByTimestamp(
      StorageTableBinding binding, List<KeyValue> cells) {
    Map<Long, TimestampCells> byTimestamp = new HashMap<>();
    for (KeyValue cell : cells) {
      requireKnownCell(binding, cell, true);
      if (cellType(cell) != KeyValue.Type.Put) {
        continue;
      }
      TimestampCells group = byTimestamp.computeIfAbsent(cell.getTimestamp(),
          ignored -> new TimestampCells());
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      if (matches(qualifier, HBaseMaterializationStore.METADATA)) {
        group.metadata.add(cell);
      } else if (matches(qualifier, HBaseMaterializationStore.VALUE)) {
        group.value.add(cell);
      } else {
        group.guards.add(cell);
      }
    }
    return byTimestamp;
  }

  private static long latestCurrentTombstoneTimestamp(StorageTableBinding binding,
      Map<Long, TimestampCells> byTimestamp) {
    if (binding.layout() != StorageTableBinding.Layout.CURRENT) return -1;
    long latestTombstone = -1;
    for (Map.Entry<Long, TimestampCells> entry : byTimestamp.entrySet()) {
      if (entry.getValue().metadata.size() != 1) continue;
      StorageMetadata metadata = StorageMessages.decodeMetadata(
          CellUtil.cloneValue(entry.getValue().metadata.getFirst()));
      if (metadata.state() == StorageMetadata.State.TOMBSTONE) {
        latestTombstone = Math.max(latestTombstone, entry.getKey());
      }
    }
    return latestTombstone;
  }

  private static Optional<StoredRecordProof> validateTimestampGroup(StorageTableBinding binding,
      ByteKey logicalKey, Optional<Long> rowRevision, long currentTombstoneTimestamp,
      long timestamp, TimestampCells group) {
    requireUniqueRecordCells(group);
    if (isSupersededCurrentValue(binding, timestamp, currentTombstoneTimestamp, group)) {
      return Optional.empty();
    }
    if (hasNoRecordData(group)) {
      requireNoPresentFenceWithoutMetadata(group);
      return Optional.empty();
    }
    requireMaterializedMetadataAndGuard(binding, timestamp, group);
    StoredRecord record = decodeAndValidateRecord(logicalKey, rowRevision, timestamp, group);
    if (!guardsContainPresentRecord(binding, logicalKey, rowRevision, timestamp, record, group)) {
      return Optional.empty();
    }
    RowFenceMessages.Fence firstFence = decodeFence(group.guards.getFirst());
    return Optional.of(new StoredRecordProof(logicalKey, firstFence.revision(), record));
  }

  private static void requireUniqueRecordCells(TimestampCells group) {
    if (group.metadata.size() > 1 || group.value.size() > 1) {
      throw new IllegalArgumentException("duplicate storage cells share a revision timestamp");
    }
  }

  private static boolean isSupersededCurrentValue(StorageTableBinding binding, long timestamp,
      long currentTombstoneTimestamp, TimestampCells group) {
    // A CURRENT tombstone supersedes its prior live value. VALUE is not deleted on every
    // materialization, so its old timestamp can remain after the newer metadata and fence.
    return binding.layout() == StorageTableBinding.Layout.CURRENT
        && group.metadata.isEmpty() && group.value.size() == 1 && group.guards.isEmpty()
        && timestamp < currentTombstoneTimestamp;
  }

  private static boolean hasNoRecordData(TimestampCells group) {
    return group.metadata.isEmpty() && group.value.isEmpty();
  }

  private static void requireNoPresentFenceWithoutMetadata(TimestampCells group) {
    if (group.guards.stream().map(HBaseStorageTableImporter::decodeFence)
        .anyMatch(fence -> fence.state() == RowFenceMessages.State.PRESENT)) {
      throw new IllegalArgumentException("present row fence has no metadata cell");
    }
  }

  private static void requireMaterializedMetadataAndGuard(StorageTableBinding binding,
      long timestamp, TimestampCells group) {
    if (group.metadata.isEmpty() || group.guards.isEmpty()) {
      throw new IllegalArgumentException("materialized " + binding.layout()
          + " row data is missing its metadata or guard at timestamp " + timestamp
          + " (metadata=" + group.metadata.size() + ", guards=" + group.guards.size() + ")");
    }
  }

  private static StoredRecord decodeAndValidateRecord(ByteKey logicalKey,
      Optional<Long> rowRevision, long timestamp, TimestampCells group) {
    byte[] metadataBytes = CellUtil.cloneValue(group.metadata.getFirst());
    StorageMetadata metadata = StorageMessages.decodeMetadata(metadataBytes);
    long revision = RevisionTimestamp.revision(timestamp);
    if (metadata.modificationRevision() != revision
        || rowRevision.filter(value -> value != revision).isPresent()) {
      throw new IllegalArgumentException("storage metadata revision differs from its physical row");
    }
    Optional<byte[]> valueBytes = group.value.isEmpty()
        ? Optional.empty() : Optional.of(CellUtil.cloneValue(group.value.getFirst()));
    if ((metadata.state() == StorageMetadata.State.LIVE) != valueBytes.isPresent()) {
      throw new IllegalArgumentException("storage value presence differs from record metadata");
    }
    StoredRecord record = StorageMessages.decode(logicalKey, metadataBytes, valueBytes);
    if (!Arrays.equals(metadataBytes, StorageMessages.metadata(record.metadata()))) {
      throw new IllegalArgumentException("storage metadata encoding is not canonical");
    }
    if (record.hasValue()
        && !Arrays.equals(valueBytes.orElseThrow(), StorageMessages.value(record))) {
      throw new IllegalArgumentException("storage value encoding is not canonical");
    }
    return record;
  }

  private static boolean guardsContainPresentRecord(StorageTableBinding binding,
      ByteKey logicalKey, Optional<Long> rowRevision, long timestamp, StoredRecord record,
      TimestampCells group) {
    boolean present = false;
    for (KeyValue guard : group.guards) {
      RowFenceMessages.Fence fence = decodeFence(guard);
      DecodedPhysicalRow decoded = new DecodedPhysicalRow(logicalKey, rowRevision,
          new byte[0]);
      validateFenceCoordinate(binding, decoded, timestamp, fence);
      PreparedCandidate reconstructed = new PreparedCandidate(fence.transactionId(),
          fence.ownerEpoch(), fence.baseSequence(), fence.revision() - 1, record);
      if (!reconstructed.contentDigest().equals(fence.contentDigest())) {
        throw new IllegalArgumentException("row fence content digest differs from stored data");
      }
      present |= fence.state() == RowFenceMessages.State.PRESENT;
    }
    return present;
  }

  private static void validateFenceCoordinate(StorageTableBinding binding,
      DecodedPhysicalRow decoded, long timestamp, RowFenceMessages.Fence fence) {
    RowFenceMessages.RowKind expected = rowKind(binding.layout());
    if (fence.rowKind() != expected || fence.revision() != RevisionTimestamp.revision(timestamp)
        || decoded.sourceRevision().filter(value -> value != fence.revision()).isPresent()) {
      throw new IllegalArgumentException("row fence kind or revision differs from its table binding");
    }
  }

  private static RowFenceMessages.Fence decodeFence(Cell cell) {
    RowFenceMessages.requireEncodedLength(cell.getValueLength());
    return RowFenceMessages.decode(CellUtil.cloneValue(cell));
  }

  private static void requireKnownCell(StorageTableBinding binding, Cell cell, boolean allowDelete) {
    if (!CellUtil.matchingFamily(cell, binding.family())) {
      throw new IllegalArgumentException("storage row contains an unexpected column family");
    }
    KeyValue.Type type = cellType(cell);
    byte[] qualifier = CellUtil.cloneQualifier(cell);
    if (type == KeyValue.Type.Put) {
      if (matches(qualifier, HBaseMaterializationStore.METADATA)) {
        StorageMessages.requireMetadataLength(cell.getValueLength());
        StorageMessages.decodeMetadata(CellUtil.cloneValue(cell));
      } else if (matches(qualifier, HBaseMaterializationStore.VALUE)) {
        StorageMessages.requireValuePayloadLength(cell.getValueLength());
      } else if (isGuardQualifier(binding, qualifier)) {
        decodeFence(cell);
      } else {
        throw new IllegalArgumentException("storage row contains an unknown qualifier");
      }
      return;
    }
    if (!allowDelete || !isDeleteType(type)) {
      throw new IllegalArgumentException("storage row contains an unsupported HBase cell type");
    }
    if (type == KeyValue.Type.DeleteFamily || type == KeyValue.Type.DeleteFamilyVersion) {
      if (qualifier.length != 0) {
        throw new IllegalArgumentException("family delete marker has a nonempty qualifier");
      }
    } else if (!matches(qualifier, HBaseMaterializationStore.METADATA)
        && !matches(qualifier, HBaseMaterializationStore.VALUE)
        && !isGuardQualifier(binding, qualifier)) {
      throw new IllegalArgumentException("delete marker targets an unknown storage qualifier");
    }
  }

  private static RowMutations mutation(byte[] targetRow, List<KeyValue> cells) throws IOException {
    Put put = new Put(targetRow).setDurability(Durability.SYNC_WAL);
    Delete delete = new Delete(targetRow).setDurability(Durability.SYNC_WAL);
    boolean hasPut = false;
    boolean hasDelete = false;
    for (KeyValue cell : cells) {
      if (cellType(cell) == KeyValue.Type.Put) {
        put.add(cell);
        hasPut = true;
      } else {
        delete.add(cell);
        hasDelete = true;
      }
    }
    RowMutations mutations = new RowMutations(targetRow);
    if (hasPut) {
      mutations.add((Mutation) put);
    }
    if (hasDelete) {
      mutations.add((Mutation) delete);
    }
    return mutations;
  }

  private static GuardEvidence guardEvidence(RowBuffer row, StorageTableBinding binding) {
    var guardSet = new MultisetAccumulator();
    long guardCells = 0;
    long guardBytes = 0;
    for (KeyValue cell : row.cells()) {
      if (isGuardPut(cell, binding)) {
        byte[] canonical = canonicalCell(cell, row.row(), binding.family());
        guardSet.addCanonical(canonical);
        guardCells++;
        guardBytes = Math.addExact(guardBytes, canonical.length);
      }
    }
    return new GuardEvidence(guardSet, guardCells, guardBytes);
  }

  private static boolean isGuardPut(Cell cell, StorageTableBinding binding) {
    return cellType(cell) == KeyValue.Type.Put
        && isGuardQualifier(binding, CellUtil.cloneQualifier(cell));
  }

  private static boolean isGuardQualifier(StorageTableBinding binding, byte[] qualifier) {
    return matches(qualifier, guardQualifier(binding.layout()));
  }

  private static byte[] guardQualifier(StorageTableBinding.Layout layout) {
    return layout == StorageTableBinding.Layout.HISTORY
        ? HBaseMaterializationStore.HISTORY_GUARD : HBaseMaterializationStore.CURRENT_FENCE;
  }

  private static RestoreRoot.DerivedDomain guardDomain(StorageTableBinding.Layout layout) {
    return switch (layout) {
      case CURRENT -> RestoreRoot.DerivedDomain.CURRENT_ROW_GUARD;
      case HISTORY -> RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD;
      case NATIVE -> RestoreRoot.DerivedDomain.NATIVE_ROW_GUARD;
    };
  }

  private static RowFenceMessages.RowKind rowKind(StorageTableBinding.Layout layout) {
    return switch (layout) {
      case CURRENT -> RowFenceMessages.RowKind.CURRENT;
      case HISTORY -> RowFenceMessages.RowKind.HISTORY;
      case NATIVE -> RowFenceMessages.RowKind.NATIVE;
    };
  }

  private static byte[] derivedDomain(StorageTableBinding.Layout layout) {
    byte[] domain = Arrays.copyOf(DERIVED_DOMAIN, DERIVED_DOMAIN.length + 1);
    domain[domain.length - 1] = (byte) layout.ordinal();
    return domain;
  }

  private static KeyValue.Type cellType(Cell cell) {
    return KeyValue.Type.codeToType(cell.getType().getCode());
  }

  private static boolean isDeleteType(KeyValue.Type type) {
    return type == KeyValue.Type.Delete || type == KeyValue.Type.DeleteColumn
        || type == KeyValue.Type.DeleteFamily || type == KeyValue.Type.DeleteFamilyVersion;
  }

  private static boolean matches(byte[] left, byte[] right) {
    return Arrays.equals(left, right);
  }

  private static byte[] canonicalCell(Cell cell, byte[] row, byte[] family) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.writeByte(1);
        writeBytes(output, row);
        writeBytes(output, family);
        writeBytes(output, CellUtil.cloneQualifier(cell));
        output.writeLong(cell.getTimestamp());
        output.writeByte(cell.getType().getCode());
        writeBytes(output, CellUtil.cloneValue(cell));
        writeBytes(output, CellUtil.cloneTags(cell));
      }
      return bytes.toByteArray();
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode an in-memory raw HBase cell", impossible);
    }
  }

  private static byte[] normalizedRecord(StoredRecordProof proof) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(LOGICAL_DOMAIN);
        writeBytes(output, proof.key().bytes());
        output.writeLong(proof.revision());
        StorageMetadata metadata = proof.record().metadata();
        output.writeLong(metadata.createRevision());
        output.writeLong(metadata.modificationRevision());
        output.writeLong(metadata.version());
        output.writeLong(metadata.leaseId());
        output.writeInt(metadata.state().ordinal());
        output.writeInt(metadata.valueLength());
        output.writeBoolean(proof.record().hasValue());
        if (proof.record().hasValue()) {
          writeBytes(output, proof.record().value().orElseThrow());
        }
      }
      return bytes.toByteArray();
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode a normalized storage record", impossible);
    }
  }

  private static void writeBytes(DataOutputStream output, byte[] value) throws IOException {
    output.writeInt(value.length);
    output.write(value);
  }

  private static ByteKey physicalTable(org.apache.hadoop.hbase.TableName table) {
    return ByteKey.copyOf(table.getName());
  }

  private static boolean sameEvidence(Evidence left, Evidence right) {
    return left.rows() == right.rows() && left.cells() == right.cells()
        && left.encodedBytes() == right.encodedBytes() && left.digest().equals(right.digest());
  }

  private static <T> T awaitWrite(CompletableFuture<T> future, Duration timeout)
      throws IOException {
    try {
      return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("HBase import was interrupted; no restore root was produced", interrupted);
    } catch (ExecutionException | TimeoutException failure) {
      throw new IOException("HBase import write result was not confirmed; no restore root was produced",
          failure);
    }
  }

  private static ByteKey sha256(byte[] value) {
    try {
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(value));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void addModulo256(byte[] target, byte[] value) {
    int carry = 0;
    for (int index = target.length - 1; index >= 0; index--) {
      int sum = Byte.toUnsignedInt(target[index]) + Byte.toUnsignedInt(value[index]) + carry;
      target[index] = (byte) sum;
      carry = sum >>> Byte.SIZE;
    }
  }

  private interface RowConsumer {
    void accept(RowBuffer row) throws IOException;
  }

  private record DecodedPhysicalRow(ByteKey key, Optional<Long> sourceRevision, byte[] targetRow) {}

  private record GuardEvidence(MultisetAccumulator cellSet, long cellCount, long encodedBytes) {}

  private record StoredRecordProof(ByteKey key, long revision, StoredRecord record) {}

  private record LogicalEvidence(long recordCount, ByteKey digest) {}

  private record Evidence(long rows, long cells, long encodedBytes, ByteKey digest) {
    private RestoreRoot.PhysicalProof physicalProof() {
      return new RestoreRoot.PhysicalProof(rows, cells, encodedBytes, digest);
    }
  }

  private record SourceExpectedEvidence(Evidence sourcePhysical, Evidence targetPhysical,
      Evidence targetGuards) {}

  private record SourceEvidenceAccumulators(EvidenceAccumulator sourcePhysical,
      EvidenceAccumulator targetPhysical, EvidenceAccumulator targetGuards) {}

  private record TargetObservedEvidence(Evidence physical, Evidence guards) {}

  private static final class RowBuffer {
    private final byte[] row;
    private final List<KeyValue> cells = new ArrayList<>();
    private final MultisetAccumulator cellSet = new MultisetAccumulator();
    private long encodedBytes;

    private RowBuffer(byte[] row) {
      this.row = row.clone();
    }

    private void add(Result result, Limits limits) {
      Cell[] fragment = result.rawCells();
      if (fragment == null || fragment.length == 0) {
        throw new IllegalArgumentException("HBase scanner returned an empty row fragment");
      }
      for (Cell observed : fragment) {
        if (!Arrays.equals(CellUtil.cloneRow(observed), row)) {
          throw new IllegalStateException("HBase result contains a cell from another row");
        }
        if (cells.size() >= limits.maxRowCells()) {
          throw new IllegalArgumentException("HBase row exceeds the configured cell bound");
        }
        KeyValue cell = new KeyValue(observed);
        byte[] canonical = canonicalCell(cell, row, CellUtil.cloneFamily(cell));
        encodedBytes = Math.addExact(encodedBytes, canonical.length);
        if (encodedBytes > limits.maxRowBytes()) {
          throw new IllegalArgumentException("HBase row exceeds the configured byte bound");
        }
        cellSet.addCanonical(canonical);
        cells.add(cell);
      }
    }

    private byte[] row() { return row.clone(); }
    private List<KeyValue> cells() { return List.copyOf(cells); }
    private MultisetAccumulator cellSet() { return cellSet; }
    private long cellCount() { return cells.size(); }
    private long encodedBytes() { return encodedBytes; }
  }

  private static final class TimestampCells {
    private final List<KeyValue> metadata = new ArrayList<>(1);
    private final List<KeyValue> value = new ArrayList<>(1);
    private final List<KeyValue> guards = new ArrayList<>(1);
  }

  private static final class MultisetAccumulator {
    private final byte[] sum = new byte[32];
    private final byte[] xor = new byte[32];
    private long count;

    private void addCanonical(byte[] value) {
      addHash(sha256(value).bytes());
    }

    private void addHash(byte[] value) {
      if (value.length != sum.length) {
        throw new IllegalArgumentException("multiset digest item must be a SHA-256 digest");
      }
      addModulo256(sum, value);
      for (int index = 0; index < xor.length; index++) {
        xor[index] ^= value[index];
      }
      count = Math.addExact(count, 1);
    }

    private ByteKey finish(byte[] domain) {
      try {
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
          writeBytes(output, domain);
          output.writeLong(count);
          writeBytes(output, sum);
          writeBytes(output, xor);
        }
        return sha256(bytes.toByteArray());
      } catch (IOException impossible) {
        throw new IllegalStateException("cannot encode a multiset digest", impossible);
      }
    }
  }

  private static final class EvidenceAccumulator {
    private final byte[] domain;
    private final MultisetAccumulator rowsSet = new MultisetAccumulator();
    private long rows;
    private long cells;
    private long encodedBytes;

    private EvidenceAccumulator(byte[] domain) {
      this.domain = domain.clone();
    }

    private void addRow(byte[] row, long rowCells, long rowBytes, ByteKey cellSet) {
      if (rowCells <= 0 || rowBytes < 0) {
        throw new IllegalArgumentException("invalid raw HBase row evidence");
      }
      try {
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
          writeBytes(output, domain);
          writeBytes(output, row);
          output.writeLong(rowCells);
          output.writeLong(rowBytes);
          writeBytes(output, cellSet.bytes());
        }
        rowsSet.addHash(sha256(bytes.toByteArray()).bytes());
        rows = Math.addExact(rows, 1);
        cells = Math.addExact(cells, rowCells);
        encodedBytes = Math.addExact(encodedBytes, rowBytes);
      } catch (IOException impossible) {
        throw new IllegalStateException("cannot encode HBase row evidence", impossible);
      }
    }

    private long encodedBytes() { return encodedBytes; }

    private Evidence finish() {
      try {
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
          writeBytes(output, domain);
          output.writeLong(rows);
          output.writeLong(cells);
          output.writeLong(encodedBytes);
          writeBytes(output, rowsSet.finish(new byte[] {'R'}).bytes());
        }
        return new Evidence(rows, cells, encodedBytes, sha256(bytes.toByteArray()));
      } catch (IOException impossible) {
        throw new IllegalStateException("cannot encode HBase table evidence", impossible);
      }
    }
  }

  private static final class LogicalAccumulator {
    private final MultisetAccumulator records = new MultisetAccumulator();
    private long count;

    private void add(StoredRecordProof record) {
      records.addCanonical(normalizedRecord(record));
      count = Math.addExact(count, 1);
    }

    private LogicalEvidence finish() {
      try {
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
          writeBytes(output, LOGICAL_DOMAIN);
          output.writeLong(count);
          writeBytes(output, records.finish(LOGICAL_DOMAIN).bytes());
        }
        return new LogicalEvidence(count, sha256(bytes.toByteArray()));
      } catch (IOException impossible) {
        throw new IllegalStateException("cannot encode logical import evidence", impossible);
      }
    }
  }

  private static final class RowKeyCodecAccess {
    private static Decoded decode(StorageTableBinding binding, byte[] row) {
      var value = binding.codec().decode(row);
      Optional<Long> revision = value.revision().isPresent()
          ? Optional.of(value.revision().getAsLong()) : Optional.empty();
      return new Decoded(value.key(), revision);
    }

    private static byte[] encode(StorageTableBinding binding, ByteKey key,
        Optional<Long> revision) {
      return binding.codec().encode(key, revision.orElse(1L));
    }

    private record Decoded(ByteKey key, Optional<Long> revision) {}
  }
}
