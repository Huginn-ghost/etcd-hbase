package io.etcdhbase.admin.backup;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Durable per-table progress used to resume one backup without changing its cut. */
final class BackupSnapshotExportJournal {
  private static final int MAX_BYTES = 4 * 1024 * 1024;
  private static final HexFormat HEX = HexFormat.of();
  private static final ObjectMapper JSON = JsonMapper.builder(
      JsonFactory.builder()
          .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
          .build())
      .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
      .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
      .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
      .build();

  private BackupSnapshotExportJournal() {}

  record Journal(int formatVersion, UUID operationId, long generation, long sequence,
      long revision, long compactRevision, String closureDigestSha256,
      String sanitizedControlStateSha256, String planSha256, List<TableProgress> tables) {
    Journal {
      Objects.requireNonNull(operationId, "operationId");
      requireDigest(closureDigestSha256, "closureDigestSha256");
      requireDigest(sanitizedControlStateSha256, "sanitizedControlStateSha256");
      requireDigest(planSha256, "planSha256");
      tables = List.copyOf(Objects.requireNonNull(tables, "tables"));
      if (formatVersion != 2 || generation <= 0 || sequence < 0 || revision <= 0
          || compactRevision < 0 || compactRevision > revision || tables.isEmpty()) {
        throw new IllegalArgumentException("invalid backup journal identity");
      }
    }
  }

  record TableProgress(String tableId, String snapshotName, String descriptorSha256,
      String exportTreeSha256, long exportBytes, int exportFiles) {
    TableProgress {
      if (tableId == null || tableId.isBlank() || snapshotName == null || snapshotName.isBlank()
          || descriptorSha256 == null || !descriptorSha256.matches("[0-9a-f]{64}")
          || exportTreeSha256 != null && !exportTreeSha256.matches("[0-9a-f]{64}")
          || exportBytes < 0 || exportFiles < 0
          || (exportTreeSha256 == null
              ? exportBytes != 0 || exportFiles != 0
              : exportBytes <= 0 || exportFiles <= 0)) {
        throw new IllegalArgumentException("invalid table snapshot progress");
      }
    }
  }

  /** Reads the original operation record or creates it before any table snapshot is requested. */
  static Journal startOrRead(Path path, BackupManifest plan,
      HBaseBackupCutReader.PersistedCut cut) throws IOException {
    Objects.requireNonNull(path, "path");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(cut, "cut");
    if (!plan.operationId().equals(cut.operationId()) || plan.generation() != cut.generation()
        || !plan.source().tableGroupId().equals(cut.tableGroupId())) {
      throw new IOException("backup journal request differs from the persisted operation");
    }
    String closureDigest = HEX.formatHex(cut.closureDigest().bytes());
    String stateDigest = HEX.formatHex(cut.sanitizedControlStateDigest().bytes());
    String planDigest = planDigest(plan);
    Map<String, BackupManifest.TableSummary> expectedTables = new HashMap<>();
    for (BackupManifest.TableSummary table : plan.tables()) {
      if (expectedTables.putIfAbsent(table.tableId(), table) != null) {
        throw new IOException("backup plan contains duplicate table identities");
      }
    }
    if (expectedTables.isEmpty()) throw new IOException("backup plan has no table inventory");
    if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
      if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
          || Files.size(path) > MAX_BYTES) {
        throw new IOException("backup journal is invalid");
      }
      Journal journal;
      try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
        journal = JSON.readValue(input, Journal.class);
      }
      if (!journal.operationId().equals(plan.operationId())
          || journal.generation() != plan.generation() || journal.sequence() != cut.sequence()
          || journal.revision() != cut.revision()
          || journal.compactRevision() != cut.compactRevision()
          || !journal.closureDigestSha256().equals(closureDigest)
          || !journal.sanitizedControlStateSha256().equals(stateDigest)
          || !journal.planSha256().equals(planDigest)) {
        throw new IOException("backup journal belongs to a different frozen cut");
      }
      if (journal.tables().size() != expectedTables.size()) {
        throw new IOException("backup journal table inventory differs from this operation");
      }
      for (TableProgress progress : journal.tables()) {
        BackupManifest.TableSummary expected = expectedTables.get(progress.tableId());
        if (expected == null
            || !progress.snapshotName().equals(HBaseSnapshotExporter.snapshotName(
                plan.operationId(), plan.generation(), expected.tableId()))
            || !progress.descriptorSha256().equals(expected.descriptorSha256())) {
          throw new IOException("backup journal snapshot identity differs from the frozen plan");
        }
      }
      return journal;
    }

    List<TableProgress> tables = plan.tables().stream()
        .map(table -> new TableProgress(table.tableId(),
            HBaseSnapshotExporter.snapshotName(plan.operationId(), plan.generation(), table.tableId()),
            table.descriptorSha256(), null, 0, 0))
        .toList();
    Journal journal = new Journal(2, plan.operationId(), plan.generation(), cut.sequence(),
        cut.revision(), cut.compactRevision(), closureDigest, stateDigest, planDigest, tables);
    persist(path, journal);
    return journal;
  }

  static Journal recordSnapshot(Path path, Journal journal, TableSnapshotProof proof,
      long byteCount, int fileCount) throws IOException {
    List<TableProgress> updated = new ArrayList<>(journal.tables().size());
    boolean found = false;
    for (TableProgress table : journal.tables()) {
      if (!table.tableId().equals(proof.tableId())) {
        updated.add(table);
        continue;
      }
      found = true;
      if (!table.snapshotName().equals(proof.snapshotName())
          || !table.descriptorSha256().equals(proof.descriptorSha256())
          || table.exportTreeSha256() != null
              && (!table.exportTreeSha256().equals(proof.exportTreeSha256())
                  || table.exportBytes() != byteCount || table.exportFiles() != fileCount)) {
        throw new IOException("snapshot export proof changed while resuming the same generation");
      }
      updated.add(new TableProgress(table.tableId(), table.snapshotName(), table.descriptorSha256(),
          proof.exportTreeSha256(), byteCount, fileCount));
    }
    if (!found) throw new IOException("snapshot export table is absent from the durable journal");
    Journal replacement = new Journal(journal.formatVersion(), journal.operationId(),
        journal.generation(), journal.sequence(), journal.revision(), journal.compactRevision(),
        journal.closureDigestSha256(), journal.sanitizedControlStateSha256(), journal.planSha256(),
        updated);
    persist(path, replacement);
    return replacement;
  }

  private static String planDigest(BackupManifest plan) throws IOException {
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
        BackupManifestLimits.defaults()).write(plan, encoded);
    try {
      return HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(encoded.toByteArray()));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void persist(Path path, Journal journal) throws IOException {
    byte[] bytes;
    try {
      bytes = JSON.writeValueAsBytes(journal);
    } catch (IOException invalid) {
      throw new IOException("backup journal could not be encoded", invalid);
    }
    if (bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("backup journal exceeds its resource limit");
    }
    Path partial = path.resolveSibling(path.getFileName() + ".partial");
    if (Files.isSymbolicLink(partial) || Files.isSymbolicLink(path)) {
      throw new IOException("backup journal path contains a symbolic link");
    }
    Files.deleteIfExists(partial);
    try (OutputStream output = Files.newOutputStream(partial, StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE)) {
      output.write(bytes);
    }
    try (FileChannel channel = FileChannel.open(partial, StandardOpenOption.WRITE)) {
      channel.force(true);
    }
    try {
      Files.move(partial, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (AtomicMoveNotSupportedException unsupported) {
      throw new IOException("backup journal storage does not support atomic publication", unsupported);
    }
  }

  private static void requireDigest(String value, String name) {
    if (value == null || !value.matches("[0-9a-f]{64}")) {
      throw new IllegalArgumentException("invalid " + name);
    }
  }
}
