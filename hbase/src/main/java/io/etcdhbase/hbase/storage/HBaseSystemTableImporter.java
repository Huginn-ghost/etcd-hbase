package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.GenerationRebuildProgress;
import io.etcdhbase.core.maintenance.GenerationRebuildProgressStore;
import io.etcdhbase.core.maintenance.RestoreRoot;
import io.etcdhbase.hbase.codec.SystemRecordKeyCodec;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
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
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Bounded, resumable import of retained system-record rows with strong target readback. */
public final class HBaseSystemTableImporter {
  private static final byte[] TYPE_DIGEST_DOMAIN = {'E', 'H', 'J', '5', '3', 'S', 'T', 1};
  private static final byte[] PHYSICAL_DIGEST_DOMAIN = {'E', 'H', 'J', '5', '3', 'S', 'P', 1};
  private static final byte[] NORMALIZED_ROW_DOMAIN = {'E', 'H', 'J', '5', '3', 'S', 'R', 1};
  private static final ByteKey CLUSTER_ID_ROW = ByteKey.copyOf(new byte[] {'c'});
  private static final byte[] VALUE = {'r'};

  /** System-table proof and the durable progress value observed after the last page. */
  public record ResumableImport(RestoreRoot.SystemTableProof proof,
      GenerationRebuildProgress progress) {
    public ResumableImport {
      Objects.requireNonNull(proof, "proof");
      Objects.requireNonNull(progress, "progress");
    }
  }

  private HBaseSystemTableImporter() {}

  /** Validates the exact physical bindings, codec versions, descriptor capabilities and policy. */
  public static void validateMapping(GenerationRebuildPlan.SystemTableMapping mapping,
      SystemTableBinding source, SystemTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor) {
    Objects.requireNonNull(mapping, "mapping");
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(sourceDescriptor, "sourceDescriptor");
    Objects.requireNonNull(targetDescriptor, "targetDescriptor");
    if (!mapping.sourcePhysicalTable().equals(physicalTable(source.table()))
        || !mapping.targetPhysicalTable().equals(physicalTable(target.table()))
        || !mapping.sourceBindingFingerprint().equals(source.profileFingerprint())
        || !mapping.targetBindingFingerprint().equals(target.profileFingerprint())
        || mapping.sourceKeyCodecFormat() != source.keyCodec().formatVersion()
        || mapping.targetKeyCodecFormat() != target.keyCodec().formatVersion()
        || !source.tableGroupId().equals(target.tableGroupId())) {
      throw new IllegalArgumentException("system table mapping differs from its HBase bindings");
    }
    if (!mapping.retainedRecordTypes().equals(GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES)
        && !mapping.retainedRecordTypes().equals(
            GenerationRebuildPlan.SystemTableMapping.RESTORE_RETAINED_RECORD_TYPES)) {
      throw new IllegalArgumentException("system import policy differs from its versioned contract");
    }
    source.validate(sourceDescriptor);
    target.validate(targetDescriptor);
    if (!source.supportsResults(sourceDescriptor) || !target.supportsResults(targetDescriptor)
        || !source.supportsAuxiliary(sourceDescriptor) || !target.supportsAuxiliary(targetDescriptor)
        || !source.supportsLeaseBindings(sourceDescriptor) || !target.supportsLeaseBindings(targetDescriptor)
        || !source.supportsEventRevisionIndex(sourceDescriptor)
        || !target.supportsEventRevisionIndex(targetDescriptor)) {
      throw new IllegalArgumentException(
          "system descriptors do not support the complete retained-record policy");
    }
  }

  /** Strongly reads the source identity before the admin caller starts any target mutation. */
  public static void validateSourceIdentity(AsyncConnection connection,
      SystemTableBinding source, long expectedClusterId, Duration timeout) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(source, "source");
    requireTimeout(timeout);
    if (expectedClusterId == 0) throw new IllegalArgumentException("source cluster ID must not be zero");
    AsyncTable<?> table = table(connection, source.table(), timeout);
    byte[] row = source.row(SystemRecordType.TABLE_GROUP_IDENTITY, CLUSTER_ID_ROW);
    Result result = await(table.get(new Get(row).setConsistency(Consistency.STRONG)
        .addFamily(source.family())), timeout, "read source table-group identity");
    Optional<ByteKey> value = HBaseSystemRecordStore.decodeScanned(
        SystemRecordType.TABLE_GROUP_IDENTITY, CLUSTER_ID_ROW, source.family(), result.rawCells());
    if (value.isEmpty() || decodeClusterId(value.orElseThrow()) != expectedClusterId) {
      throw new IllegalArgumentException("source system identity differs from the rebuild plan");
    }
  }

  /** Rejects any retained version, delete marker, or cell in any destination family. */
  public static void requireRawEmpty(AsyncConnection connection, SystemTableBinding target,
      HBaseStorageTableImporter.Limits limits) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(limits, "limits");
    AsyncTable<?> table = table(connection, target.table(), limits.operationTimeout());
    Scan scan = new Scan().setRaw(true).readAllVersions().setLimit(1).setCaching(1)
        .setMaxResultSize(limits.pageBytes()).setConsistency(Consistency.STRONG);
    try (ResultScanner scanner = table.getScanner(scan)) {
      Result result = scanner.next();
      if (result != null && result.rawCells() != null && result.rawCells().length > 0) {
        throw new IllegalStateException("generation rebuild system target is not raw-empty");
      }
    }
  }

  /**
   * Imports one system table stream. The caller must keep source writers fenced and own the
   * destination exclusively; this method does not authenticate the supplied source cut or fence
   * another process using the same operation ID.
   */
  public static ResumableImport importTableResumable(AsyncConnection connection,
      GenerationRebuildPlan.SystemTableMapping mapping, SystemTableBinding source,
      SystemTableBinding target, TableDescriptor sourceDescriptor,
      TableDescriptor targetDescriptor, HBaseStorageTableImporter.Limits limits,
      GenerationRebuildProgress progress, GenerationRebuildProgressStore progressStore)
      throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(limits, "limits");
    Objects.requireNonNull(progress, "progress");
    Objects.requireNonNull(progressStore, "progressStore");
    validateMapping(mapping, source, target, sourceDescriptor, targetDescriptor);
    GenerationRebuildPlan plan = progress.plan();
    RestoreRoot.SourceCut sourceCut = progress.sourceCut();
    if (!plan.systemTableMapping().equals(mapping)
        || progress.completedStage().orElse(null) != GenerationRebuildProgress.Stage.IMPORT_STARTED) {
      throw new IllegalArgumentException("system import is not bound to a started generation rebuild");
    }

    String streamId = "system:" + mapping.tableId();
    GenerationRebuildProgress current = progressStore.load(plan, sourceCut)
        .orElseThrow(() -> new IOException("started generation rebuild progress is not durable"));
    if (!current.isBoundTo(plan, sourceCut)
        || current.completedStage().orElse(null) != GenerationRebuildProgress.Stage.IMPORT_STARTED) {
      throw new IOException("durable generation rebuild progress is not at the system import stage");
    }

    AsyncTable<?> sourceTable = table(connection, source.table(), limits.operationTimeout());
    AsyncTable<?> targetTable = table(connection, target.table(), limits.operationTimeout());
    Optional<GenerationRebuildProgress.PageCheckpoint> checkpoint = current.pageCheckpoint(streamId);
    while (checkpoint.isEmpty() || !checkpoint.orElseThrow().complete()) {
      Optional<ByteKey> cursor = checkpoint.flatMap(
          GenerationRebuildProgress.PageCheckpoint::lastSourceRow);
      long rowsBefore = checkpoint.map(
          GenerationRebuildProgress.PageCheckpoint::sourceRows).orElse(0L);
      long bytesBefore = checkpoint.map(
          GenerationRebuildProgress.PageCheckpoint::sourceBytes).orElse(0L);
      HBaseRawTableScanner.Page page = HBaseRawTableScanner.readVisiblePage(sourceTable,
          source.family(), cursor, limits, rowsBefore, bytesBefore);
      for (HBaseRawTableScanner.Row row : page.rows()) {
        DecodedRecord decoded = decodeRow(source, row, plan.source().clusterId());
        if (mapping.retainedRecordTypes().contains(decoded.type())) {
          byte[] targetRow = target.keyCodec().encode(decoded.type(), decoded.identity());
          List<KeyValue> targetCells = transformCells(row, decoded, source, target,
              plan.source().clusterId(), plan.target().clusterId(), targetRow);
          ensureExactTargetRow(targetTable, target.family(), targetRow, targetCells, limits);
        }
      }

      GenerationRebuildProgress replacement = current.pageImported(streamId,
          page.lastSourceRow(), page.rows().size(), page.sourceCells(), page.sourceBytes(),
          page.digest(), page.complete());
      if (!progressStore.compareAndSet(current, replacement)) {
        throw new IOException("system import progress changed concurrently; resume from durable state");
      }
      current = replacement;
      checkpoint = current.pageCheckpoint(streamId);
    }

    RestoreRoot.SystemTableProof proof = proveImportedTable(connection, mapping, source,
        target, plan, limits);
    return new ResumableImport(proof, current);
  }

  /**
   * Reconstructs the complete system-table proof without mutating either table. The source
   * identity is strongly checked against the plan before its records are compared with the target.
   */
  public static RestoreRoot.SystemTableProof verifyImportedTable(AsyncConnection connection,
      GenerationRebuildPlan plan, SystemTableBinding source, SystemTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor,
      HBaseStorageTableImporter.Limits limits) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(limits, "limits");
    GenerationRebuildPlan.SystemTableMapping mapping = plan.systemTableMapping();
    validateMapping(mapping, source, target, sourceDescriptor, targetDescriptor);
    validateSourceIdentity(connection, source, plan.source().clusterId(), limits.operationTimeout());
    return proveImportedTable(connection, mapping, source, target, plan, limits);
  }

  /** Reconstructs a historical proof, rejecting records outside its persisted domain. */
  public static RestoreRoot.SystemTableProof verifyImportedTable(AsyncConnection connection,
      GenerationRebuildPlan plan, SystemTableBinding source, SystemTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor,
      HBaseStorageTableImporter.Limits limits, List<SystemRecordType> proofTypes) throws IOException {
    return verifyImportedTable(connection, plan, source, target, sourceDescriptor,
        targetDescriptor, limits, proofTypes, Optional.empty());
  }

  /**
   * Reconstructs a restore proof while allowing only the exact control baseline derived from its
   * verified source cut. That row is runtime metadata and remains outside the immutable root.
   */
  public static RestoreRoot.SystemTableProof verifyImportedTable(AsyncConnection connection,
      GenerationRebuildPlan plan, SystemTableBinding source, SystemTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor,
      HBaseStorageTableImporter.Limits limits, List<SystemRecordType> proofTypes,
      Optional<ByteKey> expectedRestoreControlState) throws IOException {
    return verifyImportedTable(connection, plan, source, target, sourceDescriptor, targetDescriptor,
        limits, proofTypes, expectedRestoreControlState, Optional.empty());
  }

  /** Also validates fresh pin rows created after the immutable target proof was selected. */
  public static RestoreRoot.SystemTableProof verifyImportedTable(AsyncConnection connection,
      GenerationRebuildPlan plan, SystemTableBinding source, SystemTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor,
      HBaseStorageTableImporter.Limits limits, List<SystemRecordType> proofTypes,
      Optional<ByteKey> expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(limits, "limits");
    List<SystemRecordType> types = List.copyOf(proofTypes);
    Set<SystemRecordType> domain = EnumSet.noneOf(SystemRecordType.class);
    if (!domain.addAll(types) || domain.size() != types.size()) {
      throw new IllegalArgumentException("system proof domain is empty or contains duplicates");
    }
    GenerationRebuildPlan.SystemTableMapping mapping = plan.systemTableMapping();
    validateMapping(mapping, source, target, sourceDescriptor, targetDescriptor);
    validateSourceIdentity(connection, source, plan.source().clusterId(), limits.operationTimeout());
    return proveImportedTable(connection, mapping, source, target, plan, limits, types,
        Objects.requireNonNull(expectedRestoreControlState, "expectedRestoreControlState"),
        Objects.requireNonNull(restoredPinValidator, "restoredPinValidator"));
  }

  private static RestoreRoot.SystemTableProof proveImportedTable(AsyncConnection connection,
      GenerationRebuildPlan.SystemTableMapping mapping, SystemTableBinding source,
      SystemTableBinding target, GenerationRebuildPlan plan,
      HBaseStorageTableImporter.Limits limits) throws IOException {
    return proveImportedTable(connection, mapping, source, target, plan, limits,
        List.of(SystemRecordType.values()), Optional.empty(), Optional.empty());
  }

  private static RestoreRoot.SystemTableProof proveImportedTable(AsyncConnection connection,
      GenerationRebuildPlan.SystemTableMapping mapping, SystemTableBinding source,
      SystemTableBinding target, GenerationRebuildPlan plan,
      HBaseStorageTableImporter.Limits limits, List<SystemRecordType> proofTypes) throws IOException {
    return proveImportedTable(connection, mapping, source, target, plan, limits, proofTypes,
        Optional.empty(), Optional.empty());
  }

  private static RestoreRoot.SystemTableProof proveImportedTable(AsyncConnection connection,
      GenerationRebuildPlan.SystemTableMapping mapping, SystemTableBinding source,
      SystemTableBinding target, GenerationRebuildPlan plan,
      HBaseStorageTableImporter.Limits limits, List<SystemRecordType> proofTypes,
      Optional<ByteKey> expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator) throws IOException {
    Set<SystemRecordType> domain = EnumSet.copyOf(proofTypes);
    Objects.requireNonNull(expectedRestoreControlState, "expectedRestoreControlState");
    var sourcePhysical = new PhysicalEvidence();
    var targetPhysical = new PhysicalEvidence();
    Map<SystemRecordType, TypeEvidence> sourceTypes = typeEvidence();
    Map<SystemRecordType, TypeEvidence> targetTypes = typeEvidence();
    boolean[] restoreControlObserved = {false};
    AsyncTable<?> sourceTable = table(connection, source.table(), limits.operationTimeout());
    AsyncTable<?> targetTable = table(connection, target.table(), limits.operationTimeout());

    scanVisibleTable(sourceTable, source, limits, row -> {
      DecodedRecord decoded = decodeRow(source, row, plan.source().clusterId());
      if (!domain.contains(decoded.type())) {
        throw new IllegalStateException("source system record is outside the restore-root domain: "
            + decoded.type());
      }
      sourcePhysical.add(row);
      TypeEvidence evidence = sourceTypes.get(decoded.type());
      evidence.addSource(row, decoded, source.family());
    });
    scanVisibleTable(targetTable, target, limits, row -> {
      DecodedRecord decoded = decodeRow(target, row, plan.target().clusterId());
      if (!domain.contains(decoded.type())) {
        throw new IllegalStateException("target system record is outside the restore-root domain: "
            + decoded.type());
      }
      if (decoded.type() == SystemRecordType.CONTROL) {
        boolean expectedControl = expectedRestoreControlState
            .filter(decoded.value().orElseThrow()::equals).isPresent();
        if (expectedRestoreControlState.isEmpty() || restoreControlObserved[0]
            || !Arrays.equals(row.key(), target.controlRow()) || !expectedControl) {
          throw new IllegalArgumentException(
              "target CONTROL row differs from the expected restore baseline");
        }
        restoreControlObserved[0] = true;
        return;
      }
      if (decoded.type() == SystemRecordType.SNAPSHOT_PIN && restoredPinValidator.isPresent()) {
        if (!mapping.retainedRecordTypes().equals(
            GenerationRebuildPlan.SystemTableMapping.RESTORE_RETAINED_RECORD_TYPES)
            || decoded.value().isEmpty()
            || !restoredPinValidator.orElseThrow().test(decoded.identity(), decoded.value().orElseThrow())) {
          throw new IllegalArgumentException("target restore pin registry is not pristine");
        }
        return;
      }
      if (!mapping.retainedRecordTypes().contains(decoded.type())) {
        throw new IllegalArgumentException("excluded system record reached the rebuild target");
      }
      if (!Arrays.equals(target.keyCodec().encode(decoded.type(), decoded.identity()), row.key())) {
        throw new IllegalArgumentException("target system row is not canonically encoded");
      }
      targetPhysical.add(row);
      targetTypes.get(decoded.type()).addTarget(row, decoded, target.family(),
          plan.source().clusterId());
    });

    List<RestoreRoot.SystemRecordTypeProof> proofs = new ArrayList<>(proofTypes.size());
    for (SystemRecordType type : proofTypes) {
      TypeEvidence sourceEvidence = sourceTypes.get(type);
      TypeEvidence targetEvidence = targetTypes.get(type);
      boolean retained = mapping.retainedRecordTypes().contains(type);
      if (retained && (sourceEvidence.rows != targetEvidence.rows
          || sourceEvidence.retiredRows != targetEvidence.retiredRows)) {
        throw new IllegalStateException("retained system-record counts differ after import: " + type);
      }
      if (retained && !sourceEvidence.comparableDigest()
          .equals(targetEvidence.comparableDigest())) {
        throw new IllegalStateException("retained system-record content differs after import: " + type);
      }
      if (!retained && targetEvidence.rows != 0) {
        throw new IllegalStateException("excluded system-record count is nonzero: " + type);
      }
      proofs.add(new RestoreRoot.SystemRecordTypeProof(type, sourceEvidence.rows,
          targetEvidence.rows, sourceEvidence.retiredRows, targetEvidence.retiredRows,
          sourceEvidence.digest(), targetEvidence.digest()));
    }

    TypeEvidence identitySource = sourceTypes.get(SystemRecordType.TABLE_GROUP_IDENTITY);
    TypeEvidence identityTarget = targetTypes.get(SystemRecordType.TABLE_GROUP_IDENTITY);
    if (identitySource.rows != 1 || identitySource.retiredRows != 0
        || identityTarget.rows != 1 || identityTarget.retiredRows != 0) {
      throw new IllegalStateException("system closure must contain one live source and target identity");
    }
    return new RestoreRoot.SystemTableProof(mapping.tableId(), mapping.sourcePhysicalTable(),
        mapping.targetPhysicalTable(), mapping.sourceBindingFingerprint(),
        mapping.targetBindingFingerprint(), mapping.sourceKeyCodecFormat(),
        mapping.targetKeyCodecFormat(), sourcePhysical.proof(), targetPhysical.proof(), proofs);
  }

  private static void scanVisibleTable(AsyncTable<?> table, SystemTableBinding binding,
      HBaseStorageTableImporter.Limits limits, RowConsumer consumer) throws IOException {
    Optional<ByteKey> cursor = Optional.empty();
    long rows = 0;
    long bytes = 0;
    while (true) {
      HBaseRawTableScanner.Page page = HBaseRawTableScanner.readVisiblePage(table,
          binding.family(), cursor, limits, rows, bytes);
      for (HBaseRawTableScanner.Row row : page.rows()) consumer.accept(row);
      rows = Math.addExact(rows, page.rows().size());
      bytes = Math.addExact(bytes, page.sourceBytes());
      if (page.complete()) return;
      cursor = page.lastSourceRow();
    }
  }

  private static DecodedRecord decodeRow(SystemTableBinding binding,
      HBaseRawTableScanner.Row row, long expectedClusterId) {
    SystemRecordKeyCodec.DecodedKey decoded = binding.keyCodec().decode(row.key());
    if (!Arrays.equals(binding.keyCodec().encode(decoded.type(), decoded.identity()), row.key())) {
      throw new IllegalArgumentException("system row is not canonically encoded for its binding");
    }
    Optional<ByteKey> value = decoded.type() == SystemRecordType.CONTROL
        ? Optional.of(decodeControlState(binding, row))
        : HBaseSystemRecordStore.decodeScanned(decoded.type(), decoded.identity(),
            binding.family(), row.cells().toArray(Cell[]::new));
    validateIdentity(decoded.type(), decoded.identity(), value, expectedClusterId);
    return new DecodedRecord(decoded.type(), decoded.identity(), value);
  }

  private static ByteKey decodeControlState(SystemTableBinding binding,
      HBaseRawTableScanner.Row row) {
    if (row.cells().size() != 1) {
      throw new IllegalArgumentException("control row has an unsupported physical cell layout");
    }
    KeyValue cell = row.cells().getFirst();
    if (!CellUtil.matchingFamily(cell, binding.family())
        || !CellUtil.matchingQualifier(cell, HBaseCommitControlStore.STATE)
        || cell.getType() != Cell.Type.Put) {
      throw new IllegalArgumentException("control row is missing its current state cell");
    }
    return ByteKey.copyOf(CellUtil.cloneValue(cell));
  }

  private static void validateIdentity(SystemRecordType type, ByteKey identity,
      Optional<ByteKey> value, long expectedClusterId) {
    if (type != SystemRecordType.TABLE_GROUP_IDENTITY) return;
    if (!CLUSTER_ID_ROW.equals(identity) || value.isEmpty()
        || decodeClusterId(value.orElseThrow()) != expectedClusterId) {
      throw new IllegalArgumentException("system table contains an invalid cluster identity record");
    }
  }

  private static List<KeyValue> transformCells(HBaseRawTableScanner.Row sourceRow,
      DecodedRecord decoded, SystemTableBinding source, SystemTableBinding target,
      long sourceClusterId, long targetClusterId, byte[] targetRow) {
    List<KeyValue> cells = new ArrayList<>(sourceRow.cells().size());
    for (KeyValue cell : sourceRow.cells()) {
      if (!CellUtil.matchingFamily(cell, source.family())
          || cell.getType() != Cell.Type.Put) {
        throw new IllegalArgumentException("system record contains an unsupported physical cell");
      }
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      byte[] value = CellUtil.cloneValue(cell);
      if (decoded.type() == SystemRecordType.TABLE_GROUP_IDENTITY
          && Arrays.equals(qualifier, VALUE)) {
        if (decodeClusterId(ByteKey.copyOf(value)) != sourceClusterId) {
          throw new IllegalArgumentException("source cluster identity changed during import");
        }
        value = encodeClusterId(targetClusterId);
      }
      cells.add(new KeyValue(targetRow, target.family(), qualifier, cell.getTimestamp(),
          KeyValue.Type.Put, value, CellUtil.cloneTags(cell)));
    }
    return List.copyOf(cells);
  }

  private static void ensureExactTargetRow(AsyncTable<?> targetTable, byte[] targetFamily,
      byte[] targetRow, List<KeyValue> expectedCells,
      HBaseStorageTableImporter.Limits limits) throws IOException {
    Optional<HBaseRawTableScanner.Row> observed = HBaseRawTableScanner.readExactRow(
        targetTable, targetFamily, targetRow, limits);
    if (observed.isPresent()) {
      requireExactTargetRow(observed.orElseThrow(), targetFamily, targetRow, expectedCells);
      return;
    }
    Put put = new Put(targetRow).setDurability(Durability.SYNC_WAL);
    for (KeyValue cell : expectedCells) put.add(cell);
    try {
      await(targetTable.put(put), limits.operationTimeout(), "write target system row");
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
      throw new IOException("system import write acknowledgement is unknown; no page was checkpointed",
          uncertainWrite);
    }
    HBaseRawTableScanner.Row readback = HBaseRawTableScanner.readExactRow(
        targetTable, targetFamily, targetRow, limits)
        .orElseThrow(() -> new IllegalStateException(
            "target system row is missing after a successful import write"));
    requireExactTargetRow(readback, targetFamily, targetRow, expectedCells);
  }

  private static void requireExactTargetRow(HBaseRawTableScanner.Row observed,
      byte[] targetFamily, byte[] targetRow, List<KeyValue> expectedCells) {
    if (!HBaseRawTableScanner.matchesCells(observed, targetRow, targetFamily, expectedCells)) {
      throw new IllegalStateException("target system row conflicts with imported content");
    }
  }

  private static Map<SystemRecordType, TypeEvidence> typeEvidence() {
    Map<SystemRecordType, TypeEvidence> evidence = new EnumMap<>(SystemRecordType.class);
    for (SystemRecordType type : SystemRecordType.values()) evidence.put(type, new TypeEvidence(type));
    return evidence;
  }

  private static byte[] normalizedRecord(HBaseRawTableScanner.Row row,
      DecodedRecord decoded, byte[] family) {
    return normalizedRecord(row, decoded, family, OptionalLong.empty());
  }

  private static byte[] normalizedRecord(HBaseRawTableScanner.Row row,
      DecodedRecord decoded, byte[] family, OptionalLong normalizedClusterId) {
    try {
      List<ByteKey> cells = row.cells().stream().map(cell -> {
        if (normalizedClusterId.isPresent()
            && decoded.type() == SystemRecordType.TABLE_GROUP_IDENTITY
            && Arrays.equals(CellUtil.cloneQualifier(cell), VALUE)) {
          // Cluster ID is the only intentional cross-cluster transformation. Preserve the
          // timestamp, cell type and tags while comparing every other identity-cell property.
          return normalizedCell(cell, family,
              encodeClusterId(normalizedClusterId.getAsLong()));
        }
        return normalizedCell(cell, family);
      }).sorted().toList();
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(NORMALIZED_ROW_DOMAIN);
        output.writeInt(decoded.type().id());
        writeBytes(output, decoded.identity().bytes());
        output.writeBoolean(decoded.value().isEmpty());
        output.writeInt(cells.size());
        for (ByteKey cell : cells) writeBytes(output, cell.bytes());
      }
      return bytes.toByteArray();
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode normalized system-record evidence", impossible);
    }
  }

  private static ByteKey normalizedCell(Cell cell, byte[] family) {
    return normalizedCell(cell, family, CellUtil.cloneValue(cell));
  }

  private static ByteKey normalizedCell(Cell cell, byte[] family, byte[] normalizedValue) {
    if (!CellUtil.matchingFamily(cell, family)) {
      throw new IllegalArgumentException("system record contains an unexpected column family");
    }
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.writeByte(1);
        writeBytes(output, CellUtil.cloneQualifier(cell));
        output.writeLong(cell.getTimestamp());
        output.writeByte(cell.getType().getCode());
        writeBytes(output, normalizedValue);
        writeBytes(output, CellUtil.cloneTags(cell));
      }
      return ByteKey.copyOf(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode a normalized system-record cell", impossible);
    }
  }

  /** Decodes the retained table-group identity value embedded in a J57 logical artifact. */
  public static long decodeClusterId(ByteKey encoded) {
    byte[] bytes = encoded.bytes();
    if (bytes.length != 1 + Long.BYTES || Byte.toUnsignedInt(bytes[0]) != 1) {
      throw new IllegalArgumentException("invalid table-group cluster identity record");
    }
    long clusterId = ByteBuffer.wrap(bytes, 1, Long.BYTES).getLong();
    if (clusterId == 0) throw new IllegalArgumentException("table-group cluster ID is zero");
    return clusterId;
  }

  private static byte[] encodeClusterId(long clusterId) {
    if (clusterId == 0) throw new IllegalArgumentException("target cluster ID must not be zero");
    return ByteBuffer.allocate(1 + Long.BYTES).put((byte) 1).putLong(clusterId).array();
  }

  private static ByteKey physicalTable(org.apache.hadoop.hbase.TableName table) {
    return ByteKey.copyOf(table.getName());
  }

  private static AsyncTable<?> table(AsyncConnection connection,
      org.apache.hadoop.hbase.TableName name, Duration timeout) {
    long millis = timeout.toMillis();
    return connection.getTableBuilder(name)
        .setOperationTimeout(millis, TimeUnit.MILLISECONDS)
        .setScanTimeout(millis, TimeUnit.MILLISECONDS)
        .build();
  }

  private static void requireTimeout(Duration timeout) {
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isNegative() || timeout.isZero() || timeout.toMillis() <= 0) {
      throw new IllegalArgumentException("operation timeout must be positive");
    }
  }

  private static <T> T await(CompletableFuture<T> future, Duration timeout, String operation)
      throws IOException {
    try {
      return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(operation + " was interrupted", interrupted);
    } catch (ExecutionException | TimeoutException failure) {
      throw new IOException(operation + " was not confirmed", failure);
    }
  }

  private static void writeBytes(DataOutputStream output, byte[] value) throws IOException {
    output.writeInt(value.length);
    output.write(value);
  }

  private static ByteKey sha256(byte[] value) {
    try {
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(value));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  @FunctionalInterface
  private interface RowConsumer {
    void accept(HBaseRawTableScanner.Row row) throws IOException;
  }

  private record DecodedRecord(SystemRecordType type, ByteKey identity,
      Optional<ByteKey> value) {}

  private static final class TypeEvidence {
    private final SystemRecordType type;
    private final MultisetAccumulator records = new MultisetAccumulator();
    private final MultisetAccumulator comparableRecords = new MultisetAccumulator();
    private long rows;
    private long retiredRows;

    private TypeEvidence(SystemRecordType type) {
      this.type = type;
    }

    private void addSource(HBaseRawTableScanner.Row row, DecodedRecord decoded, byte[] family) {
      rows = Math.addExact(rows, 1);
      if (decoded.value().isEmpty()) retiredRows = Math.addExact(retiredRows, 1);
      byte[] sourceRecord = normalizedRecord(row, decoded, family);
      records.add(sourceRecord);
      comparableRecords.add(sourceRecord);
    }

    private void addTarget(HBaseRawTableScanner.Row row, DecodedRecord decoded, byte[] family,
        long sourceClusterId) {
      rows = Math.addExact(rows, 1);
      if (decoded.value().isEmpty()) retiredRows = Math.addExact(retiredRows, 1);
      records.add(normalizedRecord(row, decoded, family));
      comparableRecords.add(normalizedRecord(row, decoded, family,
          OptionalLong.of(sourceClusterId)));
    }

    private ByteKey digest() {
      return digest(records);
    }

    private ByteKey comparableDigest() {
      return digest(comparableRecords);
    }

    private ByteKey digest(MultisetAccumulator evidence) {
      byte[] domain = Arrays.copyOf(TYPE_DIGEST_DOMAIN, TYPE_DIGEST_DOMAIN.length + 1);
      domain[domain.length - 1] = (byte) type.id();
      return evidence.finish(domain);
    }
  }

  private static final class PhysicalEvidence {
    private final MultisetAccumulator rowsEvidence = new MultisetAccumulator();
    private long rows;
    private long cells;
    private long bytes;

    private void add(HBaseRawTableScanner.Row row) {
      rows = Math.addExact(rows, 1);
      cells = Math.addExact(cells, row.cellCount());
      bytes = Math.addExact(bytes, row.encodedBytes());
      try {
        var encoded = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(encoded)) {
          writeBytes(output, row.key());
          output.writeLong(row.cellCount());
          output.writeLong(row.encodedBytes());
          writeBytes(output, row.cellDigest().bytes());
        }
        rowsEvidence.add(encoded.toByteArray());
      } catch (IOException impossible) {
        throw new IllegalStateException("cannot encode physical system-row evidence", impossible);
      }
    }

    private RestoreRoot.PhysicalProof proof() {
      return new RestoreRoot.PhysicalProof(rows, cells, bytes,
          rowsEvidence.finish(PHYSICAL_DIGEST_DOMAIN));
    }
  }

  private static final class MultisetAccumulator {
    private final byte[] sum = new byte[32];
    private final byte[] xor = new byte[32];
    private long count;

    private void add(byte[] value) {
      byte[] hash = sha256(value).bytes();
      int carry = 0;
      for (int index = sum.length - 1; index >= 0; index--) {
        int next = Byte.toUnsignedInt(sum[index]) + Byte.toUnsignedInt(hash[index]) + carry;
        sum[index] = (byte) next;
        carry = next >>> Byte.SIZE;
        xor[index] ^= hash[index];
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
        throw new IllegalStateException("cannot encode a system-record digest", impossible);
      }
    }
  }
}
