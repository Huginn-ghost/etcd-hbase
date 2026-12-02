package io.etcdhbase.admin.bootstrap.registry;

import io.etcdhbase.admin.BootstrapReadOnlyPermissionVerifier;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;

/** Reads one bound J55 registry row with a separately supplied read-only HBase identity. */
public final class HBaseBootstrapRegistryReadOnlyReader {
  private static final byte[] FAMILY =
      Bytes.toBytes(BootstrapRegistryTableContract.REQUIRED_FAMILY);
  private static final byte[] QUALIFIER =
      Bytes.toBytes(BootstrapRegistryTableContract.REQUIRED_QUALIFIER);

  private final TableName tableName;
  private final Connection readOnlyConnection;
  private final BootstrapRegistryConfiguration configuration;
  private final BootstrapTargetBinding targetBinding;
  private final BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();

  private HBaseBootstrapRegistryReadOnlyReader(
      TableName tableName,
      Connection readOnlyConnection,
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding targetBinding) {
    this.tableName = tableName;
    this.readOnlyConnection = readOnlyConnection;
    this.configuration = configuration;
    this.targetBinding = targetBinding;
  }

  /**
   * Validates the pre-provisioned table and the identity's exact read scope. The descriptor and
   * ACL reader is separate from the connection that will read registry data.
   */
  public static HBaseBootstrapRegistryReadOnlyReader open(
      Admin descriptorAndPermissionReader,
      Connection registryReadOnlyConnection,
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding target)
      throws IOException {
    Objects.requireNonNull(descriptorAndPermissionReader, "descriptorAndPermissionReader");
    Objects.requireNonNull(registryReadOnlyConnection, "registryReadOnlyConnection");
    Objects.requireNonNull(configuration, "configuration");
    Objects.requireNonNull(target, "target");
    configuration.requireDedicatedFrom(target);

    TableName tableName = TableName.valueOf(configuration.registryTableName());
    requireExistingDescriptor(descriptorAndPermissionReader, tableName);
    BootstrapReadOnlyPermissionVerifier.requireReadOnlyScope(
        descriptorAndPermissionReader,
        registryReadOnlyConnection,
        tableName,
        FAMILY,
        QUALIFIER);
    return new HBaseBootstrapRegistryReadOnlyReader(
        tableName, registryReadOnlyConnection, configuration, target);
  }

  /**
   * Strongly reads the exact target row. Corrupt or differently bound bytes are reported as
   * unverifiable evidence, not as an absent operation.
   */
  public ReadResult read(Admin descriptorAndPermissionReader, BootstrapRegistryKey key)
      throws IOException {
    Objects.requireNonNull(descriptorAndPermissionReader, "descriptorAndPermissionReader");
    Objects.requireNonNull(key, "key");
    configuration.requireDedicatedFrom(targetBinding);
    if (!BootstrapRegistryKey.forTarget(targetBinding).equals(key)) {
      throw new IllegalArgumentException("bootstrap registry key is outside the reader binding");
    }
    requireExistingDescriptor(descriptorAndPermissionReader, tableName);
    BootstrapReadOnlyPermissionVerifier.requireReadOnlyScope(
        descriptorAndPermissionReader,
        readOnlyConnection,
        tableName,
        FAMILY,
        QUALIFIER);

    Get get =
        new Get(key.rowKeyBytes())
            .addColumn(FAMILY, QUALIFIER)
            .setConsistency(Consistency.STRONG);
    try (Table table = readOnlyConnection.getTable(tableName)) {
      Result result = table.get(get);
      byte[] encoded = result.getValue(FAMILY, QUALIFIER);
      if (encoded == null) {
        return ReadResult.absent();
      }

      BootstrapRegistryRecord operation;
      try {
        operation = codec.decode(encoded);
      } catch (IllegalArgumentException invalidRecord) {
        return ReadResult.unverifiable();
      }
      if (!operation.key().equals(key) || !operation.targetBinding().equals(targetBinding)) {
        return ReadResult.unverifiable();
      }
      return ReadResult.present(operation);
    }
  }

  public record ReadResult(Status status, Optional<BootstrapRegistryRecord> operation) {
    public ReadResult {
      Objects.requireNonNull(status, "status");
      Objects.requireNonNull(operation, "operation");
      if ((status == Status.PRESENT) != operation.isPresent()) {
        throw new IllegalArgumentException("registry read status and value do not agree");
      }
    }

    static ReadResult present(BootstrapRegistryRecord operation) {
      return new ReadResult(Status.PRESENT, Optional.of(Objects.requireNonNull(operation)));
    }

    static ReadResult absent() {
      return new ReadResult(Status.ABSENT, Optional.empty());
    }

    static ReadResult unverifiable() {
      return new ReadResult(Status.UNVERIFIABLE, Optional.empty());
    }

    static ReadResult notRead() {
      return new ReadResult(Status.NOT_READ, Optional.empty());
    }
  }

  public enum Status {
    PRESENT,
    ABSENT,
    UNVERIFIABLE,
    NOT_READ
  }

  private static void requireExistingDescriptor(Admin descriptorReader, TableName tableName)
      throws IOException {
    if (!descriptorReader.tableExists(tableName)) {
      throw new RegistryReadException(
          RegistryReadException.Reason.TABLE_MISSING,
          "pre-provisioned bootstrap registry table is missing");
    }

    TableDescriptor descriptor = descriptorReader.getDescriptor(tableName);
    var family = descriptor.getColumnFamily(FAMILY);
    if (descriptor.getDurability() != Durability.SYNC_WAL
        || descriptor.getColumnFamilyCount() != 1
        || family == null
        || family.getMaxVersions() != BootstrapRegistryTableContract.REQUIRED_MAX_VERSIONS
        || family.getTimeToLive() != HConstants.FOREVER) {
      throw new RegistryReadException(
          RegistryReadException.Reason.DESCRIPTOR_MISMATCH,
          "pre-provisioned bootstrap registry table descriptor is incompatible");
    }
  }

  public static final class RegistryReadException extends IOException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
      TABLE_MISSING,
      DESCRIPTOR_MISMATCH
    }

    private final Reason reason;

    private RegistryReadException(Reason reason, String message) {
      super(message);
      this.reason = reason;
    }

    public Reason reason() {
      return reason;
    }
  }
}
