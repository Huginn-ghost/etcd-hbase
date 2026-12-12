package io.etcdhbase.admin.backup;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.snapshot.ExportSnapshot;
import org.apache.hadoop.hbase.snapshot.SnapshotManifest;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.util.ToolRunner;

/** Runs one idempotent, ACL-checked HBase snapshot export for a frozen table-group cut. */
public final class HBaseSnapshotExporter {
  private static final HexFormat HEX = HexFormat.of();
  private static final byte[] DESCRIPTOR_DOMAIN =
      "etcd-hbase/hbase-table-schema/v1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final long MAX_EXPORT_BYTES = 1L << 40;
  private static final int MAX_EXPORT_FILES = 1_000_000;
  private static final int BUFFER_SIZE = 64 * 1024;
  private static final PathFilter ALL_PATHS = ignored -> true;
  static final String EXPORT_SCRATCH_PREFIX = ".j57-export-";

  @FunctionalInterface
  interface SnapshotLookup {
    /** Returns the table recorded under the requested deterministic snapshot name, or null. */
    TableName find(String snapshotName) throws IOException;
  }

  @FunctionalInterface
  interface SnapshotRequest {
    void create(String snapshotName, TableName table) throws IOException;
  }

  public record SnapshotArtifact(
      String snapshotName,
      TableName table,
      String descriptorSha256,
      String exportTreeSha256,
      long byteCount,
      int fileCount) {
    public SnapshotArtifact {
      Objects.requireNonNull(snapshotName, "snapshotName");
      Objects.requireNonNull(table, "table");
      Objects.requireNonNull(descriptorSha256, "descriptorSha256");
      Objects.requireNonNull(exportTreeSha256, "exportTreeSha256");
      if (byteCount <= 0 || fileCount <= 0) {
        throw new IllegalArgumentException("snapshot export verification is empty");
      }
    }
  }

  /**
   * Takes or resumes the deterministic snapshot and executes HBase's real ExportSnapshot tool in
   * a private scratch directory on the source filesystem, keeping HBase's native checksum
   * verification enabled. The exported HFiles are verified and then removed because HBase's
   * physical system-table image contains the private cut token; durable artifacts are emitted from
   * the same immutable snapshot by the versioned logical record writer.
   */
  public SnapshotArtifact export(
      Connection connection,
      User user,
      Configuration configuration,
      UUID operationId,
      long generation,
      String tableId,
      TableName table,
      String expectedDescriptorSha256) throws IOException, InterruptedException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(user, "user");
    Objects.requireNonNull(configuration, "configuration");
    Objects.requireNonNull(operationId, "operationId");
    Objects.requireNonNull(tableId, "tableId");
    Objects.requireNonNull(table, "table");
    Objects.requireNonNull(expectedDescriptorSha256, "expectedDescriptorSha256");
    if (generation <= 0 || !expectedDescriptorSha256.matches("[0-9a-f]{64}")) {
      throw new IllegalArgumentException("invalid snapshot export identity");
    }

    String snapshotName = snapshotName(operationId, generation, tableId);
    try (Admin admin = connection.getAdmin()) {
      requireAdminPermission(admin, table);
      String actualDescriptor = descriptorSha256(admin.getDescriptor(table));
      if (!expectedDescriptorSha256.equals(actualDescriptor)) {
        throw new IOException("source table descriptor differs from the persisted manifest");
      }
      ensureSnapshot(admin, snapshotName, table);
      String snapshotDescriptor = descriptorSha256AsUser(user, configuration, hbaseRoot(configuration),
          snapshotName, table);
      if (!expectedDescriptorSha256.equals(snapshotDescriptor)) {
        throw new IOException("snapshot table descriptor differs from the persisted manifest");
      }
      try (ExportScratch scratch = createExportScratch(user, configuration, operationId,
          generation, tableId)) {
        org.apache.hadoop.fs.Path exportRoot = new org.apache.hadoop.fs.Path(scratch.directory(),
            "hbase-export");
        int status;
        try {
          status = user.getUGI().doAs((java.security.PrivilegedExceptionAction<Integer>) () ->
              ToolRunner.run(new Configuration(configuration), new ExportSnapshot(), new String[] {
                  "-snapshot", snapshotName,
                  "-copy-to", exportRoot.toString(),
                  "-mappers", "1",
                  "-overwrite"
              }));
        } catch (InterruptedException interrupted) {
          throw interrupted;
        } catch (Exception failure) {
          throw new IOException("HBase snapshot export failed", failure);
        }
        if (status != 0) {
          throw new IOException("HBase snapshot export returned a nonzero status");
        }
        verifySnapshot(admin, snapshotName, table);
        ExportTreeSummary summary = verifyExportTree(user, configuration, exportRoot,
            snapshotName, table, expectedDescriptorSha256);
        return new SnapshotArtifact(snapshotName, table, snapshotDescriptor, summary.sha256(),
            summary.byteCount(), summary.fileCount());
      }
    }
  }

  /** A snapshot name is stable across a retry and cannot be reused for another table identity. */
  public static String snapshotName(UUID operationId, long generation, String tableId) {
    Objects.requireNonNull(operationId, "operationId");
    Objects.requireNonNull(tableId, "tableId");
    if (generation <= 0 || tableId.isBlank()) {
      throw new IllegalArgumentException("invalid deterministic snapshot name input");
    }
    return "j57-" + operationId.toString().replace("-", "") + "-g" + generation + "-t"
        + sha256(tableId.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  /** SHA-256 of HBase's canonical TableSchema protobuf, not HBase's short CRC descriptor hash. */
  public static String descriptorSha256(TableDescriptor descriptor) {
    Objects.requireNonNull(descriptor, "descriptor");
    MessageDigest digest = newDigest();
    digest.update(DESCRIPTOR_DOMAIN);
    digest.update(ProtobufUtil.toTableSchema(descriptor).toByteArray());
    return HEX.formatHex(digest.digest());
  }

  private static void requireAdminPermission(Admin admin, TableName table) throws IOException {
    Permission permission = Permission.newBuilder(table)
        .withActions(Permission.Action.ADMIN).build();
    List<Boolean> result = admin.hasUserPermissions(List.of(permission));
    if (result.size() != 1 || !Boolean.TRUE.equals(result.getFirst())) {
      throw new IOException("HBase identity lacks ADMIN permission on a source table");
    }
  }

  private static void ensureSnapshot(Admin admin, String snapshotName, TableName table)
      throws IOException {
    ensureSnapshot(name -> findSnapshotTable(admin, name),
        (name, requestedTable) -> admin.snapshot(name, requestedTable), snapshotName, table);
  }

  /**
   * Applies the snapshot create/read-back protocol. The lookup always addresses the original
   * operation/generation-derived name; a caller must never supply a replacement name on retry.
   */
  static void ensureSnapshot(SnapshotLookup lookup, SnapshotRequest request, String snapshotName,
      TableName table) throws IOException {
    Objects.requireNonNull(lookup, "lookup");
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(snapshotName, "snapshotName");
    Objects.requireNonNull(table, "table");
    TableName existing = lookup.find(snapshotName);
    if (existing != null) {
      requireSnapshotTable(existing, table);
      return;
    }
    try {
      request.create(snapshotName, table);
    } catch (IOException | RuntimeException snapshotFailure) {
      // The RPC may have committed while its acknowledgement was lost. Accept only the same
      // deterministic name bound to the same source table; never create a new generation here.
      TableName observed;
      try {
        observed = lookup.find(snapshotName);
      } catch (IOException readbackFailure) {
        snapshotFailure.addSuppressed(readbackFailure);
        if (snapshotFailure instanceof IOException io) throw io;
        throw new IOException("snapshot outcome is unknown", snapshotFailure);
      }
      if (observed == null) {
        if (snapshotFailure instanceof IOException io) throw io;
        throw new IOException("snapshot creation failed", snapshotFailure);
      }
      requireSnapshotTable(observed, table);
    }
    TableName verified = lookup.find(snapshotName);
    if (verified == null) throw new IOException("deterministic HBase snapshot is unavailable");
    requireSnapshotTable(verified, table);
  }

  private static void verifySnapshot(Admin admin, String snapshotName, TableName table)
      throws IOException {
    TableName existing = findSnapshotTable(admin, snapshotName);
    if (existing == null) throw new IOException("deterministic HBase snapshot is unavailable");
    requireSnapshotTable(existing, table);
  }

  private static TableName findSnapshotTable(Admin admin, String snapshotName)
      throws IOException {
    Pattern exactName = Pattern.compile("^" + Pattern.quote(snapshotName) + "$");
    List<SnapshotDescription> matches = admin.listSnapshots(exactName);
    if (matches.size() > 1) throw new IOException("snapshot name is not unique");
    return matches.isEmpty() ? null : matches.getFirst().getTableName();
  }

  private static void requireSnapshotTable(TableName recordedTable, TableName table)
      throws IOException {
    if (recordedTable == null || !table.equals(recordedTable)) {
      throw new IOException("deterministic snapshot name is bound to a different source table");
    }
  }

  private static ExportTreeSummary verifyExportTree(User user, Configuration configuration,
      org.apache.hadoop.fs.Path exportRoot,
      String snapshotName, TableName table, String expectedDescriptorSha256)
      throws IOException, InterruptedException {
    return doAs(user, () -> verifyExportTreeAsUser(configuration, exportRoot, snapshotName,
        table, expectedDescriptorSha256, user));
  }

  private static ExportTreeSummary verifyExportTreeAsUser(Configuration configuration,
      org.apache.hadoop.fs.Path exportRoot, String snapshotName, TableName table,
      String expectedDescriptorSha256, User user) throws IOException, InterruptedException {
    org.apache.hadoop.fs.Path root = exportRoot;
    FileSystem fileSystem = root.getFileSystem(configuration);
    if (!fileSystem.exists(root) || !fileSystem.getFileStatus(root).isDirectory()) {
      throw new IOException("ExportSnapshot destination is missing");
    }
    List<org.apache.hadoop.fs.Path> files = new ArrayList<>();
    collectFiles(fileSystem, root, files);
    files.sort(Comparator.comparing(path -> relative(root, path)));
    if (files.isEmpty() || files.size() > MAX_EXPORT_FILES) {
      throw new IOException("ExportSnapshot destination has an invalid file inventory");
    }
    boolean hasSnapshotInfo = false;
    long totalBytes = 0;
    MessageDigest digest = newDigest();
    for (org.apache.hadoop.fs.Path file : files) {
      FileStatus status = fileSystem.getFileStatus(file);
      if (!status.isFile() || status.isSymlink()) {
        throw new IOException("ExportSnapshot destination contains an unsupported file type");
      }
      try {
        totalBytes = Math.addExact(totalBytes, status.getLen());
      } catch (ArithmeticException overflow) {
        throw new IOException("ExportSnapshot destination size overflows its limit", overflow);
      }
      if (totalBytes > MAX_EXPORT_BYTES) {
        throw new IOException("ExportSnapshot destination exceeds the verification byte limit");
      }
      String relative = relative(root, file);
      if (relative.equals(HConstants.SNAPSHOT_DIR_NAME + "/" + snapshotName + "/.snapshotinfo")
          || relative.equals(HConstants.OLD_SNAPSHOT_DIR_NAME + "/" + snapshotName
              + "/.snapshotinfo")) {
        hasSnapshotInfo = true;
      }
      digestField(digest, relative.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      digest.update(java.nio.ByteBuffer.allocate(Long.BYTES).putLong(status.getLen()).array());
      try (InputStream input = fileSystem.open(file)) {
        byte[] buffer = new byte[BUFFER_SIZE];
        int count;
        while ((count = input.read(buffer)) != -1) digest.update(buffer, 0, count);
      }
    }
    if (!hasSnapshotInfo) {
      throw new IOException("ExportSnapshot output has no metadata for the requested snapshot");
    }
    String exportedDescriptor = descriptorSha256AsUser(user, configuration, root, snapshotName, table);
    if (!expectedDescriptorSha256.equals(exportedDescriptor)) {
      throw new IOException("ExportSnapshot output has a different table descriptor");
    }
    return new ExportTreeSummary(HEX.formatHex(digest.digest()), totalBytes, files.size());
  }

  private static String hbaseRoot(Configuration configuration) throws IOException {
    String configured = configuration.get(HConstants.HBASE_DIR);
    if (configured == null || configured.isBlank()) {
      throw new IOException("HBase root directory is not configured");
    }
    return configured;
  }

  private static ExportScratch createExportScratch(User user, Configuration configuration,
      UUID operationId, long generation, String tableId)
      throws IOException, InterruptedException {
    return doAs(user, () -> createExportScratchAsUser(user, configuration, operationId,
        generation, tableId));
  }

  private static ExportScratch createExportScratchAsUser(User user, Configuration configuration,
      UUID operationId, long generation, String tableId) throws IOException {
    org.apache.hadoop.fs.Path hbaseRoot = new org.apache.hadoop.fs.Path(
        hbaseRoot(configuration));
    FileSystem fileSystem = hbaseRoot.getFileSystem(configuration);
    String name = EXPORT_SCRATCH_PREFIX + operationId.toString().replace("-", "") + "-g"
        + generation + "-t" + safeTableId(tableId) + "-" + UUID.randomUUID();
    org.apache.hadoop.fs.Path directory = new org.apache.hadoop.fs.Path(hbaseRoot, name);
    if (!fileSystem.mkdirs(directory)) {
      throw new IOException("private ExportSnapshot scratch directory could not be created");
    }
    try {
      fileSystem.setPermission(directory, new FsPermission((short) 0700));
    } catch (IOException | RuntimeException failure) {
      try { fileSystem.delete(directory, true); }
      catch (IOException cleanup) { failure.addSuppressed(cleanup); }
      if (failure instanceof IOException io) throw io;
      throw new IOException("private ExportSnapshot scratch directory could not be secured", failure);
    }
    return new ExportScratch(user, fileSystem, directory);
  }

  private static <T> T doAs(User user,
      java.security.PrivilegedExceptionAction<T> operation)
      throws IOException, InterruptedException {
    try {
      return user.getUGI().doAs(operation);
    } catch (InterruptedException interrupted) {
      throw interrupted;
    } catch (IOException failure) {
      throw failure;
    } catch (Exception failure) {
      throw new IOException("HBase management identity file operation failed", failure);
    }
  }

  private static String descriptorSha256AsUser(User user, Configuration configuration,
      String rootDirectory, String snapshotName, TableName expectedTable)
      throws IOException, InterruptedException {
    org.apache.hadoop.fs.Path root = new org.apache.hadoop.fs.Path(rootDirectory);
    return descriptorSha256AsUser(user, configuration, root, snapshotName, expectedTable);
  }

  private static String descriptorSha256AsUser(User user, Configuration configuration,
      org.apache.hadoop.fs.Path root, String snapshotName, TableName expectedTable)
      throws IOException, InterruptedException {
    try {
      return user.getUGI().doAs((java.security.PrivilegedExceptionAction<String>) () -> {
        FileSystem fileSystem = root.getFileSystem(configuration);
        org.apache.hadoop.fs.Path snapshotDirectory =
            SnapshotDescriptionUtils.getCompletedSnapshotDir(snapshotName, root);
        var description = SnapshotDescriptionUtils.readSnapshotInfo(fileSystem, snapshotDirectory);
        if (!snapshotName.equals(description.getName())
            || !expectedTable.getNameAsString().equals(description.getTable())) {
          throw new IOException("snapshot metadata differs from the planned source table");
        }
        SnapshotManifest manifest = SnapshotManifest.open(configuration, fileSystem,
            snapshotDirectory, description);
        TableDescriptor descriptor = manifest.getTableDescriptor();
        if (descriptor == null || !expectedTable.equals(descriptor.getTableName())) {
          throw new IOException("snapshot descriptor is missing or belongs to another table");
        }
        return descriptorSha256(descriptor);
      });
    } catch (InterruptedException interrupted) {
      throw interrupted;
    } catch (IOException failure) {
      throw failure;
    } catch (Exception failure) {
      throw new IOException("snapshot descriptor verification failed", failure);
    }
  }

  private static void collectFiles(FileSystem fileSystem, org.apache.hadoop.fs.Path directory,
      List<org.apache.hadoop.fs.Path> output) throws IOException {
    for (FileStatus child : fileSystem.listStatus(directory, ALL_PATHS)) {
      if (child.isSymlink()) throw new IOException("ExportSnapshot destination contains a symlink");
      if (child.isDirectory()) collectFiles(fileSystem, child.getPath(), output);
      else if (child.isFile()) output.add(child.getPath());
      else throw new IOException("ExportSnapshot destination contains an unsupported entry");
      if (output.size() > MAX_EXPORT_FILES) {
        throw new IOException("ExportSnapshot destination exceeds the file-count limit");
      }
    }
  }

  private static String relative(org.apache.hadoop.fs.Path root, org.apache.hadoop.fs.Path file) {
    String rootPath = root.toUri().getPath();
    String filePath = file.toUri().getPath();
    if (rootPath == null || filePath == null || !filePath.startsWith(rootPath + "/")) {
      throw new IllegalArgumentException("exported file is outside its root");
    }
    return filePath.substring(rootPath.length() + 1);
  }

  private static String safeTableId(String tableId) {
    return sha256(tableId.getBytes(java.nio.charset.StandardCharsets.UTF_8)).substring(0, 24);
  }

  private static void digestField(MessageDigest digest, byte[] value) {
    digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
    digest.update(value);
  }

  private record ExportScratch(User user, FileSystem fileSystem,
      org.apache.hadoop.fs.Path directory) implements AutoCloseable {
    @Override public void close() throws IOException {
      try {
        user.getUGI().doAs((java.security.PrivilegedExceptionAction<Void>) () -> {
          if (!fileSystem.delete(directory, true) && fileSystem.exists(directory)) {
            throw new IOException("ExportSnapshot scratch directory could not be removed");
          }
          return null;
        });
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IOException("ExportSnapshot scratch cleanup was interrupted", interrupted);
      } catch (IOException failure) {
        throw failure;
      } catch (Exception failure) {
        throw new IOException("ExportSnapshot scratch cleanup failed", failure);
      }
    }
  }

  private record ExportTreeSummary(String sha256, long byteCount, int fileCount) {}

  private static String sha256(byte[] value) {
    return HEX.formatHex(newDigest().digest(value));
  }

  private static MessageDigest newDigest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }
}
