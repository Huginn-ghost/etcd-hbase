package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.codec.EventRevisionIndexMessages;
import io.etcdhbase.hbase.codec.SystemRecordKeyCodec;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableSnapshotScanner;
import org.apache.hadoop.hbase.security.User;

/** Writes recoverable, versioned logical records from the immutable HBase snapshot images. */
final class SnapshotRecordArtifactWriter {
  static final int FORMAT_VERSION = 3;
  static final int LEGACY_FORMAT_VERSION = 2;
  private static final byte[] MAGIC = "EHJ57A03".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] LEGACY_MAGIC = "EHJ57A02".getBytes(StandardCharsets.US_ASCII);
  private static final int END_MARKER = -1;
  private static final int MAX_FIELD_BYTES = 64 * 1024 * 1024;
  private static final int MAX_EVENT_INDEXES = 2_000_000;
  private static final long MAX_ARTIFACT_BYTES = 1L << 40;
  private static final short RESTORE_DIRECTORY_MODE = 0700;
  private static final HexFormat HEX = HexFormat.of();
  private static final List<SystemRecordType> RETAINED_SYSTEM_RECORD_TYPE_LIST =
      GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES;
  private static final List<Integer> RETAINED_SYSTEM_RECORD_TYPE_IDS =
      RETAINED_SYSTEM_RECORD_TYPE_LIST.stream().map(SystemRecordType::id).toList();
  private static final Set<SystemRecordType> RETAINED_SYSTEM_RECORD_TYPES =
      Set.copyOf(RETAINED_SYSTEM_RECORD_TYPE_LIST);

  record ArtifactFile(String artifactId, Path path, long byteCount, String sha256,
      long recordCount, long cellCount) {
    ArtifactFile {
      Objects.requireNonNull(artifactId, "artifactId");
      Objects.requireNonNull(path, "path");
      if (byteCount <= 0 || recordCount < 0 || cellCount < 0
          || !sha256.matches("[0-9a-f]{64}")) {
        throw new IllegalArgumentException("invalid snapshot artifact summary");
      }
    }
  }

  record DomainFiles(ArtifactFile auxiliary, ArtifactFile events, ArtifactFile closure) {}

  private record Row(byte[] key, List<CellValue> cells) {}

  private record CellValue(byte[] family, byte[] qualifier, long timestamp, byte type,
      byte[] value, byte[] tags) {}

  record RestoredCell(byte[] family, byte[] qualifier, long timestamp, byte type,
      byte[] value, byte[] tags) {}

  @FunctionalInterface
  interface RowConsumer {
    void accept(byte[] row, List<RestoredCell> cells) throws IOException;
  }

  private SnapshotRecordArtifactWriter() {}

  static ArtifactFile writeTable(User user, Configuration configuration, String rootDirectory,
      BackupManifest plan, HBaseBackupCutReader.PersistedCut cut,
      TableSnapshotProof tableProof, boolean systemTable, SystemTableBinding systemBinding,
      Path output) throws IOException, InterruptedException {
    return doAs(user, () -> writeTableAsUser(configuration, rootDirectory,
        plan, cut, tableProof, systemTable, systemBinding, output));
  }

  private static ArtifactFile writeTableAsUser(Configuration configuration, String rootDirectory,
      BackupManifest plan, HBaseBackupCutReader.PersistedCut cut,
      TableSnapshotProof tableProof, boolean systemTable, SystemTableBinding systemBinding,
      Path output) throws IOException {
    Objects.requireNonNull(tableProof, "tableProof");
    var path = new org.apache.hadoop.fs.Path(rootDirectory);
    Path parent = output.toAbsolutePath().normalize().getParent();
    if (parent == null) throw new IOException("snapshot artifact path has no parent");
    Files.createDirectories(parent);
    Counts counts = new Counts();
    try (RestoreScratch restore = createRestoreScratch(configuration, path);
        var file = Files.newOutputStream(output);
        var bounded = new BoundedOutputStream(file, MAX_ARTIFACT_BYTES);
        var data = new DataOutputStream(new BufferedOutputStream(bounded));
        var scanner = new TableSnapshotScanner(configuration, path,
            restore.directory(), tableProof.snapshotName(),
            snapshotScan(systemTable))) {
      writeHeader(data, plan, cut, ArtifactKind.TABLE_DATA, tableProof.tableArtifactId(),
          List.of(tableProof), false);
      Result result;
      while ((result = scanner.next()) != null) {
        Row row = logicalRow(result, systemTable, systemBinding, cut);
        if (systemTable && !isRetainedSystemRecord(row, systemBinding)) continue;
        writeRow(data, row);
        counts.records = Math.addExact(counts.records, 1);
        counts.cells = Math.addExact(counts.cells, row.cells().size());
      }
      writeFooter(data, counts);
    } catch (ArithmeticException overflow) {
      deleteQuietly(output);
      throw new IOException("snapshot artifact record count exceeds its limit", overflow);
    } catch (IOException | RuntimeException failure) {
      deleteQuietly(output);
      throw failure;
    }
    return summarize(tableProof.tableArtifactId(), output, counts);
  }

  static DomainFiles writeSystemDomains(User user, Configuration configuration,
      String rootDirectory,
      BackupManifest plan, HBaseBackupCutReader.PersistedCut cut,
      TableSnapshotProof systemProof, List<TableSnapshotProof> allTables,
      SystemTableBinding systemBinding, Map<ArtifactKind, String> artifactIds,
      Map<ArtifactKind, Path> outputs) throws IOException, InterruptedException {
    return doAs(user, () -> writeSystemDomainsAsUser(configuration, rootDirectory,
        plan, cut, systemProof, allTables, systemBinding, artifactIds, outputs));
  }

  private static DomainFiles writeSystemDomainsAsUser(Configuration configuration,
      String rootDirectory, BackupManifest plan,
      HBaseBackupCutReader.PersistedCut cut, TableSnapshotProof systemProof,
      List<TableSnapshotProof> allTables, SystemTableBinding systemBinding,
      Map<ArtifactKind, String> artifactIds, Map<ArtifactKind, Path> outputs) throws IOException {
    var root = new org.apache.hadoop.fs.Path(rootDirectory);
    ArtifactKind[] kinds = {ArtifactKind.AUXILIARY_DATA, ArtifactKind.EVENT_DATA,
        ArtifactKind.REFERENCE_CLOSURE};
    Counts[] counts = {new Counts(), new Counts(), new Counts()};
    EventRevisionCoverage retainedEventRevisions = new EventRevisionCoverage(
        cut.revision(), cut.compactRevision());
    try (ArtifactOutput auxiliary = openOutput(outputs.get(kinds[0]), artifactIds.get(kinds[0]),
             plan, cut, kinds[0], allTables, true);
        ArtifactOutput events = openOutput(outputs.get(kinds[1]), artifactIds.get(kinds[1]),
            plan, cut, kinds[1], allTables, true);
        ArtifactOutput closure = openOutput(outputs.get(kinds[2]), artifactIds.get(kinds[2]),
            plan, cut, kinds[2], allTables, true);
        RestoreScratch restore = createRestoreScratch(configuration, root)) {
      try (var scanner = new TableSnapshotScanner(configuration, root, restore.directory(),
          systemProof.snapshotName(),
          snapshotScan(true))) {
        Result result;
        while ((result = scanner.next()) != null) {
          Row row = logicalRow(result, true, systemBinding, cut);
          SystemRecordKeyCodec.DecodedKey decoded = systemBinding.keyCodec().decode(row.key());
          if (!RETAINED_SYSTEM_RECORD_TYPES.contains(decoded.type())) continue;
          writeDomainRecord(closure.data(), decoded, row);
          counts[2].records = Math.addExact(counts[2].records, 1);
          counts[2].cells = Math.addExact(counts[2].cells, row.cells().size());
          if (isAuxiliary(decoded.type())) {
            writeDomainRecord(auxiliary.data(), decoded, row);
            counts[0].records = Math.addExact(counts[0].records, 1);
            counts[0].cells = Math.addExact(counts[0].cells, row.cells().size());
          }
          if (isEventOrDecision(decoded.type(), decoded.identity().bytes())) {
            writeDomainRecord(events.data(), decoded, row);
            counts[1].records = Math.addExact(counts[1].records, 1);
            counts[1].cells = Math.addExact(counts[1].cells, row.cells().size());
          }
          if (decoded.type() == SystemRecordType.EVENT_REVISION_INDEX) {
            verifyEventIndex(row, decoded.identity().bytes(), cut.sequence(), cut.revision(),
                cut.compactRevision(), retainedEventRevisions,
                systemBinding);
          }
        }
      }
      verifyRetainedEventCoverage(cut.revision(), cut.compactRevision(), retainedEventRevisions);
      writeFooter(auxiliary.data(), counts[0]);
      writeFooter(events.data(), counts[1]);
      writeFooter(closure.data(), counts[2]);
    } catch (ArithmeticException overflow) {
      outputs.values().forEach(SnapshotRecordArtifactWriter::deleteQuietly);
      throw new IOException("snapshot domain record count exceeds its limit", overflow);
    } catch (IOException | RuntimeException failure) {
      outputs.values().forEach(SnapshotRecordArtifactWriter::deleteQuietly);
      throw failure;
    }
    return new DomainFiles(
        summarize(artifactIds.get(kinds[0]), outputs.get(kinds[0]), counts[0]),
        summarize(artifactIds.get(kinds[1]), outputs.get(kinds[1]), counts[1]),
        summarize(artifactIds.get(kinds[2]), outputs.get(kinds[2]), counts[2]));
  }

  static void verifySystemDomainBindings(BackupManifest manifest,
      Map<String, Path> artifactPaths, SystemTableBinding binding) throws IOException {
    SnapshotProof proof = Objects.requireNonNull(manifest.snapshotProof(), "snapshot proof");
    Artifact closure = findArtifact(manifest, proof.closureArtifactId(), ArtifactKind.REFERENCE_CLOSURE);
    Artifact auxiliary = findArtifact(manifest, proof.auxiliaryArtifactId(), ArtifactKind.AUXILIARY_DATA);
    Artifact events = findArtifact(manifest, proof.eventArtifactId(), ArtifactKind.EVENT_DATA);
    Path closurePath = requireArtifactPath(artifactPaths, closure.artifactId());
    Path auxPath = requireArtifactPath(artifactPaths, auxiliary.artifactId());
    Path eventPath = requireArtifactPath(artifactPaths, events.artifactId());
    Path systemPath = null;
    for (TableSnapshotProof table : proof.tables()) {
      Path tablePath = requireArtifactPath(artifactPaths, table.tableArtifactId());
      if (table.physicalName().equals(binding.table().getNameAsString())) systemPath = tablePath;
      else verifyTableArtifact(manifest, proof, table, tablePath, binding);
    }
    if (systemPath == null) throw invalidArtifact();
    try (var table = openRows(systemPath, ArtifactKind.TABLE_DATA, manifest,
             proof.tables().stream().filter(item -> item.physicalName().equals(
                 binding.table().getNameAsString())).findFirst().orElseThrow(), proof, binding);
        var closureReader = openDomainRows(closurePath, ArtifactKind.REFERENCE_CLOSURE,
            manifest, proof, binding);
        var auxReader = openDomainRows(auxPath, ArtifactKind.AUXILIARY_DATA,
            manifest, proof, binding);
        var eventReader = openDomainRows(eventPath, ArtifactKind.EVENT_DATA,
            manifest, proof, binding)) {
      long closureCount = 0;
      long auxCount = 0;
      long eventCount = 0;
      ArtifactCut artifactCut = cutFromManifest(manifest, proof);
      EventRevisionCoverage eventRevisions = new EventRevisionCoverage(
          artifactCut.revision(), artifactCut.compactRevision());
      Row physical;
      while ((physical = table.next()) != null) {
        SystemRecordKeyCodec.DecodedKey decoded = binding.keyCodec().decode(physical.key());
        if (!RETAINED_SYSTEM_RECORD_TYPES.contains(decoded.type())) throw invalidArtifact();
        DomainRecord closureRecord = closureReader.next();
        if (closureRecord == null || !sameRow(physical, closureRecord.row())
            || !decoded.equals(closureRecord.decoded())) throw invalidArtifact();
        closureCount++;
        DomainRecord expectedAuxiliary = isAuxiliary(decoded.type())
            ? new DomainRecord(decoded, physical) : null;
        if (expectedAuxiliary != null) {
          DomainRecord actual = auxReader.next();
          if (actual == null || !sameRow(physical, actual.row())
              || !decoded.equals(actual.decoded())) throw invalidArtifact();
          auxCount++;
        }
        if (isEventOrDecision(decoded.type(), decoded.identity().bytes())) {
          DomainRecord actual = eventReader.next();
          if (actual == null || !sameRow(physical, actual.row())
              || !decoded.equals(actual.decoded())) throw invalidArtifact();
          eventCount++;
        }
        if (decoded.type() == SystemRecordType.EVENT_REVISION_INDEX) {
          verifyEventIndex(physical, decoded.identity().bytes(), artifactCut.sequence(),
              artifactCut.revision(), artifactCut.compactRevision(), eventRevisions, binding);
        }
      }
      if (closureReader.next() != null || auxReader.next() != null || eventReader.next() != null
          || closureCount != proof.closureRecordCount()
          || closureCount != manifest.referenceClosure().referenceCount()
          || auxCount != proof.auxiliaryRecordCount() || eventCount != proof.eventRecordCount()) {
        throw invalidArtifact();
      }
      verifyRetainedEventCoverage(artifactCut.revision(), artifactCut.compactRevision(),
          eventRevisions);
    } catch (IllegalArgumentException | EOFException malformed) {
      throw invalidArtifact();
    }
  }

  /** Rechecks every logical domain and extracts the original cluster identity from its row. */
  static long verifiedSourceClusterId(BackupManifest manifest, Map<String, Path> artifactPaths,
      SystemTableBinding binding) throws IOException {
    verifySystemDomainBindings(manifest, artifactPaths, binding);
    SnapshotProof proof = Objects.requireNonNull(manifest.snapshotProof(), "snapshot proof");
    TableSnapshotProof system = proof.tables().stream()
        .filter(item -> item.physicalName().equals(binding.table().getNameAsString()))
        .findFirst().orElseThrow(SnapshotRecordArtifactWriter::invalidArtifact);
    Path path = requireArtifactPath(artifactPaths, system.tableArtifactId());
    long[] clusterId = {0};
    readTableArtifact(manifest, system, path, binding, (rowKey, cells) -> {
      SystemRecordKeyCodec.DecodedKey decoded = binding.keyCodec().decode(rowKey);
      if (decoded.type() != SystemRecordType.TABLE_GROUP_IDENTITY
          || !Arrays.equals(decoded.identity().bytes(), new byte[] {'c'})) return;
      if (clusterId[0] != 0 || cells.size() != 1) throw invalidArtifact();
      RestoredCell cell = cells.getFirst();
      if (!Arrays.equals(cell.family(), binding.family())
          || !Arrays.equals(cell.qualifier(), new byte[] {'r'})
          || KeyValue.Type.codeToType(cell.type()) != KeyValue.Type.Put) {
        throw invalidArtifact();
      }
      clusterId[0] = io.etcdhbase.hbase.storage.HBaseSystemTableImporter
          .decodeClusterId(ByteKey.copyOf(cell.value()));
    });
    if (clusterId[0] == 0) throw invalidArtifact();
    return clusterId[0];
  }

  /** Replays one verified logical table stream to an idempotent destination writer. */
  static void readTableArtifact(BackupManifest manifest, TableSnapshotProof table, Path path,
      SystemTableBinding binding, RowConsumer consumer) throws IOException {
    Objects.requireNonNull(consumer, "consumer");
    try (TableReader reader = openRows(path, ArtifactKind.TABLE_DATA, manifest, table,
        Objects.requireNonNull(manifest.snapshotProof(), "snapshot proof"), binding)) {
      Row row;
      while ((row = reader.next()) != null) {
        List<RestoredCell> cells = row.cells().stream().map(cell -> new RestoredCell(
            cell.family().clone(), cell.qualifier().clone(), cell.timestamp(), cell.type(),
            cell.value().clone(), cell.tags().clone())).toList();
        consumer.accept(row.key().clone(), cells);
      }
    } catch (ArithmeticException | IllegalArgumentException malformed) {
      throw invalidArtifact();
    }
  }

  private static void verifyTableArtifact(BackupManifest manifest, SnapshotProof proof,
      TableSnapshotProof table, Path path, SystemTableBinding binding) throws IOException {
    try (var reader = openRows(path, ArtifactKind.TABLE_DATA, manifest, table, proof, binding)) {
      byte[] previous = null;
      Row row;
      while ((row = reader.next()) != null) {
        if (previous != null && org.apache.hadoop.hbase.util.Bytes.compareTo(previous, row.key()) >= 0) {
          throw invalidArtifact();
        }
        previous = row.key();
      }
    } catch (ArithmeticException | IllegalArgumentException malformed) {
      throw invalidArtifact();
    }
  }

  private static boolean isRetainedSystemRecord(Row row, SystemTableBinding binding)
      throws IOException {
    try {
      return RETAINED_SYSTEM_RECORD_TYPES.contains(binding.keyCodec().decode(row.key()).type());
    } catch (RuntimeException invalid) {
      throw new IOException("snapshot contains an unsupported system record key", invalid);
    }
  }

  private static Scan snapshotScan(boolean systemTable) {
    Scan scan = new Scan();
    // System records are versioned logical values. Their closure must represent the visible
    // record state, while user tables retain all raw cells and tombstones for exact recovery.
    return systemTable ? scan : scan.setRaw(true).readAllVersions();
  }

  private static TableReader openRows(Path path, ArtifactKind kind, BackupManifest manifest,
      TableSnapshotProof table, SnapshotProof proof, SystemTableBinding binding) throws IOException {
    Artifact artifact = findArtifact(manifest, table.tableArtifactId(), kind);
    DataInputStream input = input(path, artifact);
    try {
      readHeader(input, manifest, proof, kind, table.tableArtifactId(), List.of(table), false,
          binding);
      return new TableReader(input, table.recordCount(), table.cellCount());
    } catch (IOException | RuntimeException failure) {
      input.close();
      throw failure;
    }
  }

  private static DomainReader openDomainRows(Path path, ArtifactKind kind,
      BackupManifest manifest, SnapshotProof proof, SystemTableBinding binding) throws IOException {
    Artifact artifact = manifest.artifacts().stream()
        .filter(item -> item.kind() == kind).findFirst()
        .orElseThrow(SnapshotRecordArtifactWriter::invalidArtifact);
    DataInputStream input = input(path, artifact);
    try {
      readHeader(input, manifest, proof, kind, artifact.artifactId(), proof.tables(), true, binding);
      return new DomainReader(input, binding.keyCodec(), expectedRecords(proof, kind));
    } catch (IOException | RuntimeException failure) {
      input.close();
      throw failure;
    }
  }

  private static DataInputStream input(Path path, Artifact artifact) throws IOException {
    if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
      throw invalidArtifact();
    }
    return new DataInputStream(new BufferedInputStream(new ArtifactDigestInputStream(
        Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS), artifact)));
  }

  private static void readHeader(DataInputStream input, BackupManifest manifest,
      SnapshotProof proof, ArtifactKind kind, String artifactId,
      List<TableSnapshotProof> tables, boolean includeTableDigests,
      SystemTableBinding binding) throws IOException {
    byte[] magic = input.readNBytes(MAGIC.length);
    int artifactFormat = input.readInt();
    boolean currentFormat = artifactFormat == FORMAT_VERSION
        && proof.logicalFormatVersion() == FORMAT_VERSION
        && Arrays.equals(magic, MAGIC)
        && proof.proofVersion() == 2 && proof.ownerEpoch() != null
        && proof.stateVersion() != null;
    boolean legacyFormat = artifactFormat == LEGACY_FORMAT_VERSION
        && proof.logicalFormatVersion() == LEGACY_FORMAT_VERSION
        && Arrays.equals(magic, LEGACY_MAGIC)
        && proof.proofVersion() == 1 && proof.ownerEpoch() == null
        && proof.stateVersion() == null;
    if ((!currentFormat && !legacyFormat)
        || input.readInt() != kind.ordinal() || !readString(input).equals(artifactId)) {
      throw invalidArtifact();
    }
    UUID operation = new UUID(input.readLong(), input.readLong());
    if (!operation.equals(manifest.operationId()) || input.readLong() != manifest.generation()) {
      throw invalidArtifact();
    }
    if (currentFormat && (input.readLong() != proof.ownerEpoch()
        || input.readLong() != proof.stateVersion())) {
      throw invalidArtifact();
    }
    if (input.readLong() != proof.sequence() || input.readLong() != proof.revision()
        || input.readLong() != proof.compactRevision()) throw invalidArtifact();
    if (!readString(input).equals(manifest.source().trustDomainId())
        || !readString(input).equals(manifest.source().clusterId())
        || !readString(input).equals(manifest.source().tableGroupId())
        || !readString(input).equals(proof.closureDigestSha256())
        || !readString(input).equals(proof.sanitizedControlStateSha256())) throw invalidArtifact();
    int retainedTypeCount = input.readInt();
    if (retainedTypeCount != RETAINED_SYSTEM_RECORD_TYPE_IDS.size()
        || !proof.retainedSystemRecordTypeIds().equals(RETAINED_SYSTEM_RECORD_TYPE_IDS)) {
      throw invalidArtifact();
    }
    for (int expectedTypeId : RETAINED_SYSTEM_RECORD_TYPE_IDS) {
      if (input.readInt() != expectedTypeId) throw invalidArtifact();
    }
    int tableCount = input.readInt();
    if (tableCount != tables.size()) throw invalidArtifact();
    for (int index = 0; index < tableCount; index++) {
      TableSnapshotProof expected = tables.get(index);
      if (!sameSnapshotIdentity(readTableProof(input), expected)) throw invalidArtifact();
      if (includeTableDigests) {
        if (!readString(input).equals(expected.tableArtifactSha256())
            || input.readLong() != expected.recordCount()
            || input.readLong() != expected.cellCount()) throw invalidArtifact();
      }
    }
    if (!binding.tableGroupId().equals(manifest.source().tableGroupId())) throw invalidArtifact();
  }

  private static void writeHeader(DataOutputStream output, BackupManifest manifest,
      HBaseBackupCutReader.PersistedCut cut, ArtifactKind kind, String artifactId,
      List<TableSnapshotProof> tables, boolean includeTableDigests) throws IOException {
    output.write(MAGIC);
    output.writeInt(FORMAT_VERSION);
    output.writeInt(kind.ordinal());
    writeString(output, artifactId);
    output.writeLong(manifest.operationId().getMostSignificantBits());
    output.writeLong(manifest.operationId().getLeastSignificantBits());
    output.writeLong(manifest.generation());
    output.writeLong(cut.ownerEpoch());
    output.writeLong(cut.stateVersion());
    output.writeLong(cut.sequence());
    output.writeLong(cut.revision());
    output.writeLong(cut.compactRevision());
    writeString(output, manifest.source().trustDomainId());
    writeString(output, manifest.source().clusterId());
    writeString(output, manifest.source().tableGroupId());
    writeString(output, HEX.formatHex(cut.closureDigest().bytes()));
    writeString(output, HEX.formatHex(cut.sanitizedControlStateDigest().bytes()));
    output.writeInt(RETAINED_SYSTEM_RECORD_TYPE_IDS.size());
    for (int typeId : RETAINED_SYSTEM_RECORD_TYPE_IDS) output.writeInt(typeId);
    output.writeInt(tables.size());
    for (TableSnapshotProof table : tables) {
      writeTableProof(output, table, false);
      if (includeTableDigests) {
        writeString(output, table.tableArtifactSha256());
        output.writeLong(table.recordCount());
        output.writeLong(table.cellCount());
      }
    }
  }

  private static void writeTableProof(DataOutputStream output, TableSnapshotProof table,
      boolean includeArtifactDigest) throws IOException {
    writeString(output, table.tableId());
    writeString(output, table.physicalName());
    writeString(output, table.descriptorSha256());
    writeString(output, table.snapshotName());
    writeString(output, table.exportTreeSha256());
    writeString(output, table.tableArtifactId());
    output.writeLong(table.exportByteCount());
    output.writeInt(table.exportFileCount());
    if (includeArtifactDigest) writeString(output, table.tableArtifactSha256());
  }

  private static TableSnapshotProof readTableProof(DataInputStream input) throws IOException {
    String id = readString(input);
    String physical = readString(input);
    String descriptor = readString(input);
    String snapshot = readString(input);
    String exportHash = readString(input);
    String artifactId = readString(input);
    long exportBytes = input.readLong();
    int exportFiles = input.readInt();
    return new TableSnapshotProof(id, physical, descriptor, snapshot, exportHash, artifactId,
        "", 0, 0, exportBytes, exportFiles);
  }

  private static boolean sameSnapshotIdentity(TableSnapshotProof actual,
      TableSnapshotProof expected) {
    return actual.tableId().equals(expected.tableId())
        && actual.physicalName().equals(expected.physicalName())
        && actual.descriptorSha256().equals(expected.descriptorSha256())
        && actual.snapshotName().equals(expected.snapshotName())
        && actual.exportTreeSha256().equals(expected.exportTreeSha256())
        && actual.tableArtifactId().equals(expected.tableArtifactId())
        && actual.exportByteCount() == expected.exportByteCount()
        && actual.exportFileCount() == expected.exportFileCount();
  }

  private static long expectedRecords(SnapshotProof proof, ArtifactKind kind) {
    return switch (kind) {
      case AUXILIARY_DATA -> proof.auxiliaryRecordCount();
      case EVENT_DATA -> proof.eventRecordCount();
      case REFERENCE_CLOSURE -> proof.closureRecordCount();
      case TABLE_DATA -> throw new IllegalArgumentException("table record count needs table identity");
    };
  }

  private static ArtifactOutput openOutput(Path destination, String artifactId,
      BackupManifest plan, HBaseBackupCutReader.PersistedCut cut, ArtifactKind kind,
      List<TableSnapshotProof> tables, boolean includeTableDigests) throws IOException {
    if (destination == null || artifactId == null) {
      throw new IOException("snapshot domain artifact declaration is incomplete");
    }
    Path parent = destination.toAbsolutePath().normalize().getParent();
    if (parent == null) throw new IOException("snapshot artifact path has no parent");
    Files.createDirectories(parent);
    var data = new DataOutputStream(new BufferedOutputStream(new BoundedOutputStream(
        Files.newOutputStream(destination), MAX_ARTIFACT_BYTES)));
    try {
      writeHeader(data, plan, cut, kind, artifactId, tables, includeTableDigests);
      return new ArtifactOutput(data);
    } catch (IOException | RuntimeException failure) {
      try { data.close(); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
      throw failure;
    }
  }

  private static Row logicalRow(Result result, boolean systemTable,
      SystemTableBinding binding, HBaseBackupCutReader.PersistedCut cut) throws IOException {
    byte[] rowKey = result.getRow();
    Cell[] rawCells = result.rawCells();
    if (rowKey == null || rowKey.length == 0 || rawCells == null || rawCells.length == 0) {
      throw new IOException("snapshot contains an empty HBase row");
    }
    byte[] sanitizedControl = null;
    if (systemTable && Arrays.equals(rowKey, binding.controlRow())) {
      Cell[] stateCells = Arrays.stream(rawCells)
          .filter(cell -> CellUtil.matchingFamily(cell, binding.family())
              && CellUtil.matchingQualifier(cell, new byte[] {'s'}))
          .toArray(Cell[]::new);
      if (stateCells.length != 1) throw new IOException("snapshot control row layout is invalid");
      CommitState state;
      try {
        state = CommitControlMessages.decode(CellUtil.cloneValue(stateCells[0]));
        sanitizedControl = HBaseBackupCutReader.sanitizedState(state);
      } catch (IllegalArgumentException malformed) {
        throw new IOException("snapshot control state is invalid", malformed);
      }
      if (!MessageDigest.isEqual(sha256(sanitizedControl), cut.sanitizedControlStateDigest().bytes())) {
        throw new IOException("snapshot control row differs from the frozen cut");
      }
    }
    List<CellValue> cells = new ArrayList<>(rawCells.length);
    for (Cell cell : rawCells) {
      byte[] family = CellUtil.cloneFamily(cell);
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      byte[] value = CellUtil.cloneValue(cell);
      if (sanitizedControl != null && CellUtil.matchingFamily(cell, binding.family())
          && CellUtil.matchingQualifier(cell, new byte[] {'s'})) {
        value = sanitizedControl;
      }
      CellValue encoded = new CellValue(family, qualifier, cell.getTimestamp(), cell.getTypeByte(),
          value, CellUtil.cloneTags(cell));
      requireFieldSizes(encoded);
      cells.add(encoded);
    }
    return new Row(rowKey.clone(), List.copyOf(cells));
  }

  private static void writeRow(DataOutputStream output, Row row) throws IOException {
    writeBytes(output, row.key());
    output.writeInt(row.cells().size());
    for (CellValue cell : row.cells()) {
      writeBytes(output, cell.family());
      writeBytes(output, cell.qualifier());
      output.writeLong(cell.timestamp());
      output.writeByte(cell.type());
      writeBytes(output, cell.value());
      writeBytes(output, cell.tags());
    }
  }

  private static Row readRow(DataInputStream input) throws IOException {
    byte[] key = readBytes(input);
    int count = input.readInt();
    if (key.length == 0 || count <= 0 || count > 1_000_000) throw invalidArtifact();
    List<CellValue> cells = new ArrayList<>(count);
    CellValue previous = null;
    for (int index = 0; index < count; index++) {
      byte[] family = readBytes(input);
      byte[] qualifier = readBytes(input);
      long timestamp = input.readLong();
      byte type = input.readByte();
      byte[] value = readBytes(input);
      byte[] tags = readBytes(input);
      CellValue current = new CellValue(family, qualifier, timestamp, type, value, tags);
      requireFieldSizes(current);
      if (previous != null && compareCells(previous, current) >= 0) throw invalidArtifact();
      cells.add(current);
      previous = current;
    }
    return new Row(key, List.copyOf(cells));
  }

  private static int compareCells(CellValue left, CellValue right) {
    int comparison = org.apache.hadoop.hbase.util.Bytes.compareTo(left.family(), right.family());
    if (comparison != 0) return comparison;
    comparison = org.apache.hadoop.hbase.util.Bytes.compareTo(left.qualifier(), right.qualifier());
    if (comparison != 0) return comparison;
    comparison = Long.compare(right.timestamp(), left.timestamp());
    if (comparison != 0) return comparison;
    return Integer.compare(Byte.toUnsignedInt(right.type()), Byte.toUnsignedInt(left.type()));
  }

  private static void writeDomainRecord(DataOutputStream output,
      SystemRecordKeyCodec.DecodedKey decoded, Row row) throws IOException {
    output.writeInt(decoded.type().id());
    writeBytes(output, decoded.identity().bytes());
    writeRow(output, row);
  }

  private static DomainRecord readDomainRecord(DataInputStream input,
      SystemRecordKeyCodec codec) throws IOException {
    int typeId;
    try {
      typeId = input.readInt();
    } catch (EOFException end) {
      return null;
    }
    byte[] identity = readBytes(input);
    Row row = readRow(input);
    SystemRecordKeyCodec.DecodedKey decoded = codec.decode(row.key());
    if (decoded.type().id() != typeId || !Arrays.equals(decoded.identity().bytes(), identity)) {
      throw invalidArtifact();
    }
    return new DomainRecord(decoded, row);
  }

  private static boolean sameRow(Row left, Row right) throws IOException {
    return Arrays.equals(encodeRow(left), encodeRow(right));
  }

  private static byte[] encodeRow(Row row) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      writeRow(output, row);
    }
    return bytes.toByteArray();
  }

  private static boolean isAuxiliary(SystemRecordType type) {
    return switch (type) {
      case AUXILIARY, LEASE_STATE, LEASE_ENUMERATION, EXPIRY_CANDIDATE, LEASE_RESULT,
          LEASE_BINDING, LEASE_EXPIRY_CHECKPOINT -> true;
      default -> false;
    };
  }

  private static boolean isEventOrDecision(SystemRecordType type, byte[] identity) {
    if (type == SystemRecordType.EVENT || type == SystemRecordType.EVENT_REVISION_INDEX
        || type == SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT
        || type == SystemRecordType.DECISION || type == SystemRecordType.MANIFEST) return true;
    return false;
  }

  private static void verifyEventIndex(Row row, byte[] identity,
      long sequence, long revisionBoundary, long compactRevision,
      EventRevisionCoverage revisions,
      SystemTableBinding binding) throws IOException {
    if (identity.length != Long.BYTES) throw new IOException("event index identity is invalid");
    long revision = ByteBuffer.wrap(identity).getLong();
    if (revision < Math.max(1, compactRevision) || revision > revisionBoundary) return;
    if (!revisions.contains(revision)) throw new IOException("event index is outside retained coverage");
    byte[] payload = null;
    for (CellValue cell : row.cells()) {
      if (Arrays.equals(cell.family(), binding.family())
          && Arrays.equals(cell.qualifier(), new byte[] {'r'})) {
        if (payload != null) throw new IOException("event index row has duplicate payload cells");
        payload = cell.value();
      }
    }
    if (payload == null) throw new IOException("event index row has no payload");
    var index = EventRevisionIndexMessages.decode(payload);
    if (index.decision().revision() != revision || index.decision().sequence() > sequence
        || !revisions.add(revision)) throw new IOException("event index differs from its frozen revision");
  }

  private static void verifyRetainedEventCoverage(long revisionBoundary, long compactRevision,
      EventRevisionCoverage revisions) throws IOException {
    long start = Math.max(1, compactRevision);
    long expected;
    try {
      expected = Math.addExact(Math.subtractExact(revisionBoundary, start), 1);
    } catch (ArithmeticException overflow) {
      throw new IOException("retained event coverage overflows its limit", overflow);
    }
    if (expected < 0 || expected > MAX_EVENT_INDEXES || revisions.size() != expected
        || !revisions.complete()) {
      throw new IOException("retained event revision index is incomplete");
    }
  }

  private static ArtifactCut cutFromManifest(BackupManifest manifest, SnapshotProof proof)
      throws IOException {
    try {
      if (proof.sequence() < 0 || proof.revision() <= 0 || proof.compactRevision() < 0
          || proof.compactRevision() > proof.revision()) throw invalidArtifact();
      HEX.parseHex(proof.closureDigestSha256());
      HEX.parseHex(proof.sanitizedControlStateSha256());
      return new ArtifactCut(proof.sequence(), proof.revision(), proof.compactRevision());
    } catch (RuntimeException invalid) {
      throw invalidArtifact();
    }
  }

  private static Artifact findArtifact(BackupManifest manifest, String id, ArtifactKind kind)
      throws IOException {
    return manifest.artifacts().stream().filter(artifact -> artifact.artifactId().equals(id)
        && artifact.kind() == kind).findFirst().orElseThrow(SnapshotRecordArtifactWriter::invalidArtifact);
  }

  private static Path requireArtifactPath(Map<String, Path> artifactPaths, String id)
      throws IOException {
    Path path = artifactPaths.get(id);
    if (path == null || Files.isSymbolicLink(path) || !Files.isRegularFile(path)) throw invalidArtifact();
    return path;
  }

  private static void writeFooter(DataOutputStream output, Counts counts) throws IOException {
    output.writeInt(END_MARKER);
    output.writeLong(counts.records);
    output.writeLong(counts.cells);
  }

  private static ArtifactFile summarize(String artifactId, Path path, Counts counts)
      throws IOException {
    long size = Files.size(path);
    if (size <= 0 || size > MAX_ARTIFACT_BYTES) throw new IOException("snapshot artifact is empty or too large");
    return new ArtifactFile(artifactId, path, size, digest(path), counts.records, counts.cells);
  }

  private static String digest(Path path) throws IOException {
    MessageDigest digest = newDigest();
    try (InputStream input = new DigestInputStream(Files.newInputStream(path), digest)) {
      input.transferTo(OutputStream.nullOutputStream());
    }
    return HEX.formatHex(digest.digest());
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    writeBytes(output, value.getBytes(StandardCharsets.UTF_8));
  }

  private static String readString(DataInputStream input) throws IOException {
    byte[] encoded = readBytes(input);
    String value = new String(encoded, StandardCharsets.UTF_8);
    if (!Arrays.equals(value.getBytes(StandardCharsets.UTF_8), encoded)) throw invalidArtifact();
    return value;
  }

  private static void writeBytes(DataOutputStream output, byte[] value) throws IOException {
    if (value.length > MAX_FIELD_BYTES) throw new IOException("snapshot artifact field is too large");
    output.writeInt(value.length);
    output.write(value);
  }

  private static byte[] readBytes(DataInputStream input) throws IOException {
    int length = input.readInt();
    if (length < 0 || length > MAX_FIELD_BYTES) throw invalidArtifact();
    byte[] value = input.readNBytes(length);
    if (value.length != length) throw new EOFException();
    return value;
  }

  private static void requireFieldSizes(CellValue cell) throws IOException {
    if (cell.family().length == 0 || cell.family().length > MAX_FIELD_BYTES
        || cell.qualifier().length > MAX_FIELD_BYTES || cell.value().length > MAX_FIELD_BYTES
        || cell.tags().length > MAX_FIELD_BYTES) throw new IOException("snapshot cell field is too large");
  }

  private static void deleteQuietly(Path path) {
    if (path == null) return;
    try { Files.deleteIfExists(path); } catch (IOException ignored) { /* retain original failure */ }
  }

  private static MessageDigest newDigest() {
    try { return MessageDigest.getInstance("SHA-256"); }
    catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException("SHA-256 unavailable", impossible); }
  }

  private static MessageDigest sha256Digest() { return newDigest(); }

  private static byte[] sha256(byte[] content) { return newDigest().digest(content); }

  private static RestoreScratch createRestoreScratch(Configuration configuration,
      org.apache.hadoop.fs.Path root) throws IOException {
    FileSystem fileSystem = root.getFileSystem(configuration);
    // HBase 2.6 RestoreSnapshotHelper requires the same filesystem but rejects root descendants.
    org.apache.hadoop.fs.Path parent = root.getParent();
    if (parent == null) {
      throw new IOException("HBase root directory has no parent for snapshot restore scratch");
    }
    org.apache.hadoop.fs.Path directory = new org.apache.hadoop.fs.Path(parent,
        ".j57-restore-" + UUID.randomUUID().toString().replace("-", ""));
    if (!directory.getFileSystem(configuration).getUri().equals(fileSystem.getUri())
        || directory.toUri().getPath().startsWith(root.toUri().getPath() + "/")) {
      throw new IOException("snapshot restore directory violates HBase path constraints");
    }
    if (!fileSystem.mkdirs(directory)) {
      throw new IOException("snapshot restore directory could not be created");
    }
    try {
      fileSystem.setPermission(directory, new FsPermission(RESTORE_DIRECTORY_MODE));
    } catch (IOException | RuntimeException failure) {
      try { fileSystem.delete(directory, true); }
      catch (IOException cleanup) { failure.addSuppressed(cleanup); }
      if (failure instanceof IOException io) throw io;
      throw new IOException("snapshot restore directory could not be secured", failure);
    }
    return new RestoreScratch(fileSystem, directory);
  }

  private record RestoreScratch(FileSystem fileSystem, org.apache.hadoop.fs.Path directory)
      implements AutoCloseable {
    @Override
    public void close() throws IOException {
      if (!fileSystem.delete(directory, true) && fileSystem.exists(directory)) {
        throw new IOException("snapshot restore directory could not be removed");
      }
    }
  }

  private static <T> T doAs(User user,
      java.security.PrivilegedExceptionAction<T> operation)
      throws IOException, InterruptedException {
    Objects.requireNonNull(user, "user");
    try {
      return user.getUGI().doAs(operation);
    } catch (InterruptedException interrupted) {
      throw interrupted;
    } catch (IOException failure) {
      throw failure;
    } catch (Exception failure) {
      throw new IOException("snapshot scan with the management identity failed", failure);
    }
  }

  private static IOException invalidArtifact() { return new IOException("snapshot artifacts do not match their manifest"); }

  private static final class Counts { long records; long cells; }

  /** Fixed-size coverage bitmap avoids retaining boxed revision numbers for a large event range. */
  private static final class EventRevisionCoverage {
    private final long firstRevision;
    private final long lastRevision;
    private final int expectedCount;
    private final BitSet seen;
    private long count;

    private EventRevisionCoverage(long revision, long compactRevision) {
      firstRevision = Math.max(1, compactRevision);
      lastRevision = revision;
      long length;
      try {
        length = lastRevision < firstRevision ? 0
            : Math.addExact(Math.subtractExact(lastRevision, firstRevision), 1);
      } catch (ArithmeticException overflow) {
        throw new IllegalArgumentException("retained event index range overflows", overflow);
      }
      if (length > MAX_EVENT_INDEXES) {
        throw new IllegalArgumentException("retained event index count exceeds the backup verification limit");
      }
      expectedCount = (int) length;
      seen = new BitSet((int) length);
    }

    private boolean contains(long revision) {
      return revision >= firstRevision && revision <= lastRevision;
    }

    private boolean add(long revision) {
      if (!contains(revision)) return false;
      int offset = Math.toIntExact(revision - firstRevision);
      if (seen.get(offset)) return false;
      seen.set(offset);
      count++;
      return true;
    }

    private long size() { return count; }

    private boolean complete() {
      return count == expectedCount && seen.nextClearBit(0) >= expectedCount;
    }
  }

  private record ArtifactOutput(DataOutputStream data) implements AutoCloseable {
    @Override public void close() throws IOException { data.close(); }
  }

  private record DomainRecord(SystemRecordKeyCodec.DecodedKey decoded, Row row) {}

  private record ArtifactCut(long sequence, long revision, long compactRevision) {}

  private static final class ArtifactDigestInputStream extends FilterInputStream {
    private final Artifact artifact;
    private final MessageDigest digest = sha256Digest();
    private long byteCount;
    private boolean verified;

    private ArtifactDigestInputStream(InputStream input, Artifact artifact) {
      super(input);
      this.artifact = Objects.requireNonNull(artifact, "artifact");
    }

    @Override
    public int read() throws IOException {
      int value = super.read();
      if (value < 0) verifyEnd();
      else {
        digest.update((byte) value);
        byteCount = Math.addExact(byteCount, 1);
      }
      return value;
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      int count = super.read(bytes, offset, length);
      if (count < 0) verifyEnd();
      else if (count > 0) {
        digest.update(bytes, offset, count);
        byteCount = Math.addExact(byteCount, count);
      }
      return count;
    }

    private void verifyEnd() throws IOException {
      if (verified) return;
      verified = true;
      byte[] expected;
      try {
        expected = HEX.parseHex(artifact.sha256());
      } catch (IllegalArgumentException malformed) {
        throw invalidArtifact();
      }
      if (byteCount != artifact.byteCount()
          || !MessageDigest.isEqual(expected, digest.digest())) throw invalidArtifact();
    }
  }

  private static final class TableReader implements AutoCloseable {
    private final DataInputStream input;
    private final long expectedRecords;
    private final long expectedCells;
    private boolean ended;
    private long records;
    private long cells;
    private byte[] previousRow;
    private TableReader(DataInputStream input, long expectedRecords, long expectedCells) {
      this.input = input;
      this.expectedRecords = expectedRecords;
      this.expectedCells = expectedCells;
    }
    Row next() throws IOException {
      if (ended) return null;
      input.mark(4);
      int marker;
      try { marker = input.readInt(); }
      catch (EOFException end) { throw invalidArtifact(); }
      if (marker == END_MARKER) {
        long footerRecords = input.readLong();
        long footerCells = input.readLong();
        if (footerRecords != records || footerRecords != expectedRecords
            || footerCells != cells || footerCells != expectedCells || input.read() != -1) {
          throw invalidArtifact();
        }
        ended = true;
        return null;
      }
      input.reset();
      Row row = readRow(input);
      if (previousRow != null
          && org.apache.hadoop.hbase.util.Bytes.compareTo(previousRow, row.key()) >= 0) {
        throw invalidArtifact();
      }
      previousRow = row.key();
      records = Math.addExact(records, 1);
      cells = Math.addExact(cells, row.cells().size());
      return row;
    }
    @Override public void close() throws IOException { input.close(); }
  }

  private static final class DomainReader implements AutoCloseable {
    private final DataInputStream input;
    private final SystemRecordKeyCodec codec;
    private final long expectedRecords;
    private boolean ended;
    private long records;
    private long cells;
    private byte[] previousRow;
    private DomainReader(DataInputStream input, SystemRecordKeyCodec codec, long expectedRecords) {
      this.input = input;
      this.codec = codec;
      this.expectedRecords = expectedRecords;
    }
    DomainRecord next() throws IOException {
      if (ended) return null;
      input.mark(4);
      int marker;
      try { marker = input.readInt(); }
      catch (EOFException end) { throw invalidArtifact(); }
      if (marker == END_MARKER) {
        long footerRecords = input.readLong();
        long footerCells = input.readLong();
        if (footerRecords != records || footerRecords != expectedRecords
            || footerCells != cells || input.read() != -1) throw invalidArtifact();
        ended = true;
        return null;
      }
      input.reset();
      DomainRecord record = readDomainRecord(input, codec);
      if (record == null) throw invalidArtifact();
      if (previousRow != null
          && org.apache.hadoop.hbase.util.Bytes.compareTo(previousRow, record.row().key()) >= 0) {
        throw invalidArtifact();
      }
      previousRow = record.row().key();
      records = Math.addExact(records, 1);
      cells = Math.addExact(cells, record.row().cells().size());
      return record;
    }
    @Override public void close() throws IOException { input.close(); }
  }

  private static final class BoundedOutputStream extends OutputStream {
    private final OutputStream delegate;
    private final long limit;
    private long written;
    private BoundedOutputStream(OutputStream delegate, long limit) {
      this.delegate = delegate; this.limit = limit;
    }
    @Override public void write(int value) throws IOException {
      requireCapacity(1); delegate.write(value); written++;
    }
    @Override public void write(byte[] value, int offset, int length) throws IOException {
      requireCapacity(length); delegate.write(value, offset, length); written += length;
    }
    @Override public void flush() throws IOException { delegate.flush(); }
    @Override public void close() throws IOException { delegate.close(); }
    private void requireCapacity(int requested) throws IOException {
      if (requested < 0 || written > limit - requested) throw new IOException("snapshot artifact exceeds its byte limit");
    }
  }

}
