package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.hbase.backup.TemporaryExportHBaseClusterProcess;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableSnapshotScanner;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises the real HBase Admin snapshot, ExportSnapshot tool, and table ACL boundary. */
final class BackupSnapshotExportIT {
  private static final byte[] FAMILY = Bytes.toBytes("cf");
  private static final byte[] QUALIFIER = Bytes.toBytes("value");

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void executesExportSnapshotAndRejectsAnIdentityWithoutTableAdminPermission() throws Exception {
    try (MiniDfsAuthorizationCluster cluster =
        MiniDfsAuthorizationCluster.start(
            UserGroupInformation.getCurrentUser().getShortUserName())) {
      Configuration configuration = cluster.clientConfiguration();
      org.apache.hadoop.fs.Path hbaseRoot = new org.apache.hadoop.fs.Path(
          required(configuration, "hbase.rootdir"));
      assertEquals("hdfs", hbaseRoot.toUri().getScheme(),
          "ExportSnapshot checksum verification requires a checksum-capable MiniDFS source");
      User administrator = User.create(UserGroupInformation.getCurrentUser());
      User reader = User.create(UserGroupInformation.createRemoteUser("reader"));
      TableName tableName = TableName.valueOf("j57export" + UUID.randomUUID()
          .toString().replace("-", ""));
      UUID operation = UUID.randomUUID();
      String descriptorSha256;

      try (Connection connection = ConnectionFactory.createConnection(configuration, administrator);
           Admin admin = connection.getAdmin()) {
        admin.createTable(TableDescriptorBuilder.newBuilder(tableName)
            .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
                .setMaxVersions(3).build())
            .build());
        try (var table = connection.getTable(tableName)) {
          table.put(List.of(
              new Put(Bytes.toBytes("row-1")).addColumn(FAMILY, QUALIFIER, 10L,
                  Bytes.toBytes("first")),
              new Put(Bytes.toBytes("row-1")).addColumn(FAMILY, QUALIFIER, 20L,
                  Bytes.toBytes("second"))));
        }
        descriptorSha256 = HBaseSnapshotExporter.descriptorSha256(admin.getDescriptor(tableName));

        HBaseSnapshotExporter exporter = new HBaseSnapshotExporter();
        HBaseSnapshotExporter.SnapshotArtifact exported = exporter.export(connection,
            administrator, configuration, operation, 3, "primary", tableName,
            descriptorSha256);

        assertEquals(tableName, exported.table());
        assertEquals(descriptorSha256, exported.descriptorSha256());
        assertTrue(exported.exportTreeSha256().matches("[0-9a-f]{64}"));
        assertTrue(exported.byteCount() > 0);
        assertTrue(exported.fileCount() > 0);
        FileSystem exportFileSystem = hbaseRoot.getFileSystem(configuration);
        assertTrue(Arrays.stream(exportFileSystem.listStatus(hbaseRoot))
            .noneMatch(status -> status.getPath().getName()
                .startsWith(HBaseSnapshotExporter.EXPORT_SCRATCH_PREFIX)),
            "temporary ExportSnapshot files must be removed");
        assertEquals(1, admin.listSnapshots(Pattern.compile("^"
            + Pattern.quote(exported.snapshotName()) + "$")).size());

        assertNotNull(hbaseRoot.getParent(), "MiniDFS HBase root must have a parent directory");
        org.apache.hadoop.fs.Path restoreDirectory = new org.apache.hadoop.fs.Path(
            hbaseRoot.getParent(),
            ".j57-it-restore-" + UUID.randomUUID().toString().replace("-", ""));
        FileSystem restoreFileSystem = restoreDirectory.getFileSystem(configuration);
        assertFalse(restoreFileSystem.exists(restoreDirectory));
        assertTrue(restoreFileSystem.mkdirs(restoreDirectory));
        try {
          restoreFileSystem.setPermission(restoreDirectory, new FsPermission((short) 0700));
          try (TableSnapshotScanner scanner = new TableSnapshotScanner(configuration, hbaseRoot,
              restoreDirectory, exported.snapshotName(), new Scan().readAllVersions())) {
            var row = scanner.next();
            assertNotNull(row);
            assertTrue(Arrays.equals(Bytes.toBytes("row-1"), row.getRow()));
            assertEquals(2, row.rawCells().length);
            List<String> values = Arrays.stream(row.rawCells())
                .map(cell -> Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneValue(cell)))
                .sorted().toList();
            assertEquals(List.of("first", "second"), values);
            assertNull(scanner.next());
          }
        } finally {
          boolean deleted = restoreFileSystem.delete(restoreDirectory, true);
          assertTrue(deleted || !restoreFileSystem.exists(restoreDirectory),
              "temporary same-filesystem restore directory must be removed");
        }
      }

      UUID deniedOperation = UUID.randomUUID();
      String deniedSnapshot = HBaseSnapshotExporter.snapshotName(deniedOperation, 1, "primary");
      IOException denied;
      try (Connection connection = ConnectionFactory.createConnection(configuration, reader)) {
        denied = assertThrows(IOException.class, () -> new HBaseSnapshotExporter()
            .export(connection, reader, configuration, deniedOperation, 1, "primary",
                tableName, descriptorSha256));
        assertNotNull(denied.getMessage());
      }
      try (Connection connection = ConnectionFactory.createConnection(configuration, administrator);
           Admin admin = connection.getAdmin()) {
        assertTrue(admin.listSnapshots(Pattern.compile("^" + Pattern.quote(deniedSnapshot)
            + "$")).isEmpty(), "denied snapshot requests must not create a snapshot");
      }
    }
  }

  private static String required(Configuration configuration, String name) {
    String value = configuration.get(name);
    if (value == null || value.isBlank()) throw new IllegalStateException("fixture is incomplete");
    return value;
  }

  private static final class MiniDfsAuthorizationCluster implements AutoCloseable {
    private final TemporaryExportHBaseClusterProcess process;

    private MiniDfsAuthorizationCluster(TemporaryExportHBaseClusterProcess process) {
      this.process = process;
    }

    private static MiniDfsAuthorizationCluster start(String authorizationSuperuser)
        throws Exception {
      return new MiniDfsAuthorizationCluster(
          TemporaryExportHBaseClusterProcess.start(authorizationSuperuser));
    }

    private Configuration clientConfiguration() throws IOException {
      return process.clientConfiguration();
    }

    @Override
    public void close() throws IOException {
      process.close();
    }
  }
}
