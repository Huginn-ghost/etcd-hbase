package io.etcdhbase.admin.bootstrap.registry;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.security.access.GetUserPermissionsRequest;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.TablePermission;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.hbase.util.Bytes;

/** Persistent J55.1b2 claims against an externally provisioned HBase registry table. */
public final class HBaseBootstrapRegistryStore {
  private static final byte[] FAMILY =
      Bytes.toBytes(BootstrapRegistryTableContract.REQUIRED_FAMILY);
  private static final byte[] QUALIFIER =
      Bytes.toBytes(BootstrapRegistryTableContract.REQUIRED_QUALIFIER);

  private final TableName tableName;
  private final TableProvider tableProvider;
  private final BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();

  private HBaseBootstrapRegistryStore(TableName tableName, TableProvider tableProvider) {
    this.tableName = tableName;
    this.tableProvider = tableProvider;
  }

  /**
   * Validates the pre-provisioned descriptor and ACL entries with a metadata reader, checks the
   * writer's effective scope, then binds its connection. The caller owns both resources.
   */
  public static HBaseBootstrapRegistryStore open(
      Admin descriptorReader,
      Connection registryWriterConnection,
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding target)
      throws IOException {
    Objects.requireNonNull(registryWriterConnection, "registryWriterConnection");
    return open(
        descriptorReader,
        registryWriterConnection,
        configuration,
        target,
        registryWriterConnection::getTable);
  }

  static HBaseBootstrapRegistryStore open(
      Admin descriptorReader,
      Connection registryWriterConnection,
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding target,
      TableProvider tableProvider)
      throws IOException {
    Objects.requireNonNull(descriptorReader, "descriptorReader");
    Objects.requireNonNull(registryWriterConnection, "registryWriterConnection");
    Objects.requireNonNull(configuration, "configuration");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(tableProvider, "tableProvider");
    configuration.requireDedicatedFrom(target);

    TableName tableName = TableName.valueOf(configuration.registryTableName());
    requireExistingDescriptor(descriptorReader, tableName);
    requireRegistryWriterPermissions(descriptorReader, registryWriterConnection, tableName);
    return new HBaseBootstrapRegistryStore(tableName, tableProvider);
  }

  /**
   * Atomically claims an absent cell. After a definite CAS rejection, a compatible same-plan
   * row is returned with its persisted operation ID; an unknown write outcome requires the
   * exact record written by this attempt.
   */
  public Claim claim(BootstrapRegistryRecord requested) throws IOException {
    Objects.requireNonNull(requested, "requested");
    BootstrapRegistryKey key = requested.key();
    byte[] row = key.rowKeyBytes();
    byte[] encoded = codec.encode(requested);
    Put put =
        new Put(row)
            .addColumn(FAMILY, QUALIFIER, encoded)
            .setDurability(Durability.SYNC_WAL);
    CheckAndMutate compareAndSet =
        CheckAndMutate.newBuilder(row).ifNotExists(FAMILY, QUALIFIER).build(put);

    try (Table table = tableProvider.open(tableName)) {
      try {
        if (table.checkAndMutate(compareAndSet).isSuccess()) {
          return new Claim(BootstrapRegistryDecision.NEW, requested);
        }
      } catch (IOException unknownMutationResult) {
        // HBase may have committed the conditionally accepted Put before the client sees an error.
        return resolveExisting(table, key, requested, encoded, unknownMutationResult);
      }
      return resolveExisting(table, key, requested, encoded, null);
    }
  }

  /** Reads one registry row with HBase's strong consistency guarantee. */
  public Optional<BootstrapRegistryRecord> read(BootstrapRegistryKey key) throws IOException {
    Objects.requireNonNull(key, "key");
    try (Table table = tableProvider.open(tableName)) {
      return readRecord(table, key);
    }
  }

  private static void requireExistingDescriptor(Admin descriptorReader, TableName tableName)
      throws IOException {
    if (!descriptorReader.tableExists(tableName)) {
      throw new RegistryException(
          RegistryException.Reason.TABLE_MISSING,
          "pre-provisioned bootstrap registry table is missing");
    }

    TableDescriptor descriptor = descriptorReader.getDescriptor(tableName);
    var family = descriptor.getColumnFamily(FAMILY);
    if (descriptor.getDurability() != Durability.SYNC_WAL
        || descriptor.getColumnFamilyCount() != 1
        || family == null
        || family.getMaxVersions() != BootstrapRegistryTableContract.REQUIRED_MAX_VERSIONS
        || family.getTimeToLive() != HConstants.FOREVER) {
      throw new RegistryException(
          RegistryException.Reason.DESCRIPTOR_MISMATCH,
          "pre-provisioned bootstrap registry table descriptor is incompatible");
    }
  }

  private static void requireRegistryWriterPermissions(
      Admin permissionReader, Connection registryWriterConnection, TableName tableName)
      throws IOException {
    List<Permission> requiredCellPermissions =
        List.of(
            cellPermission(tableName, Permission.Action.READ),
            cellPermission(tableName, Permission.Action.WRITE));
    List<Permission> forbiddenBroaderPermissions =
        List.of(
            tablePermission(tableName, Permission.Action.READ),
            tablePermission(tableName, Permission.Action.WRITE),
            familyPermission(tableName, Permission.Action.READ),
            familyPermission(tableName, Permission.Action.WRITE),
            tablePermission(tableName, Permission.Action.ADMIN),
            tablePermission(tableName, Permission.Action.CREATE),
            tablePermission(tableName, Permission.Action.EXEC));
    List<Permission> checkedPermissions =
        new ArrayList<>(requiredCellPermissions.size() + forbiddenBroaderPermissions.size());
    checkedPermissions.addAll(requiredCellPermissions);
    checkedPermissions.addAll(forbiddenBroaderPermissions);

    try (Admin writerAdmin = registryWriterConnection.getAdmin()) {
      List<Boolean> granted = writerAdmin.hasUserPermissions(checkedPermissions);
      if (granted == null
          || granted.size() != checkedPermissions.size()
          || granted
              .subList(0, requiredCellPermissions.size())
              .stream()
              .anyMatch(value -> !Boolean.TRUE.equals(value))) {
        throw new RegistryException(
            RegistryException.Reason.INSUFFICIENT_WRITER_PERMISSION,
            "registry writer lacks read/write permission for the registry cell");
      }
      if (granted
          .subList(requiredCellPermissions.size(), granted.size())
          .stream()
          .anyMatch(value -> !Boolean.FALSE.equals(value))) {
        throw new RegistryException(
            RegistryException.Reason.INVALID_WRITER_SCOPE,
            "registry writer has broader registry access than the required cell permissions");
      }
      requireNoOtherEffectiveTablePermissions(permissionReader, writerAdmin, tableName);
    }
  }

  private static void requireNoOtherEffectiveTablePermissions(
      Admin permissionReader, Admin writerAdmin, TableName tableName) throws IOException {
    List<PermissionCandidate> candidates =
        readTablePermissionCandidates(permissionReader, tableName);
    if (candidates.isEmpty()) {
      return;
    }

    List<Permission> permissionsToCheck =
        candidates.stream().map(PermissionCandidate::permission).toList();
    List<Boolean> effectivePermissions = writerAdmin.hasUserPermissions(permissionsToCheck);
    if (effectivePermissions == null || effectivePermissions.size() != candidates.size()) {
      throw invalidWriterScope();
    }
    for (int index = 0; index < candidates.size(); index++) {
      PermissionCandidate candidate = candidates.get(index);
      if (!Boolean.FALSE.equals(effectivePermissions.get(index)) && !candidate.requiredCell()) {
        throw invalidWriterScope();
      }
    }
  }

  private static List<PermissionCandidate> readTablePermissionCandidates(
      Admin permissionReader, TableName tableName) throws IOException {
    // The ACL list includes unrelated principals; evaluate each grant as the writer identity.
    List<UserPermission> tablePermissions =
        permissionReader.getUserPermissions(
            GetUserPermissionsRequest.newBuilder(tableName).build());
    if (tablePermissions == null) {
      throw invalidWriterScope();
    }

    List<PermissionCandidate> candidates = new ArrayList<>();
    for (UserPermission userPermission : tablePermissions) {
      if (userPermission == null
          || !(userPermission.getPermission() instanceof TablePermission permission)
          || !tableName.equals(permission.getTableName())) {
        throw invalidWriterScope();
      }
      for (Permission.Action action : permission.getActions()) {
        candidates.add(
            new PermissionCandidate(
                permissionAtSameScope(permission, action),
                isRequiredCellPermission(permission, action, tableName)));
      }
    }
    return candidates;
  }

  private static Permission permissionAtSameScope(
      TablePermission permission, Permission.Action action) {
    Permission.Builder builder = Permission.newBuilder(permission.getTableName());
    if (permission.hasFamily()) {
      builder.withFamily(permission.getFamily());
    }
    if (permission.hasQualifier()) {
      builder.withQualifier(permission.getQualifier());
    }
    return builder.withActions(action).build();
  }

  private static boolean isRequiredCellPermission(
      TablePermission permission, Permission.Action action, TableName tableName) {
    return tableName.equals(permission.getTableName())
        && Arrays.equals(FAMILY, permission.getFamily())
        && Arrays.equals(QUALIFIER, permission.getQualifier())
        && (action == Permission.Action.READ || action == Permission.Action.WRITE);
  }

  private static RegistryException invalidWriterScope() {
    return new RegistryException(
        RegistryException.Reason.INVALID_WRITER_SCOPE,
        "registry writer has broader registry access than the required cell permissions");
  }

  private static Permission cellPermission(TableName tableName, Permission.Action action) {
    return Permission.newBuilder(tableName)
        .withFamily(FAMILY)
        .withQualifier(QUALIFIER)
        .withActions(action)
        .build();
  }

  private static Permission tablePermission(TableName tableName, Permission.Action action) {
    return Permission.newBuilder(tableName).withActions(action).build();
  }

  private static Permission familyPermission(TableName tableName, Permission.Action action) {
    return Permission.newBuilder(tableName).withFamily(FAMILY).withActions(action).build();
  }

  private record PermissionCandidate(Permission permission, boolean requiredCell) {}

  private Claim resolveExisting(
      Table table,
      BootstrapRegistryKey key,
      BootstrapRegistryRecord requested,
      byte[] expectedBytes,
      IOException unknownMutationResult)
      throws IOException {
    Optional<BootstrapRegistryRecord> existing;
    try {
      existing = readRecord(table, key);
    } catch (RegistryException invalidStoredRecord) {
      addSuppressed(invalidStoredRecord, unknownMutationResult);
      throw invalidStoredRecord;
    } catch (IOException readFailure) {
      if (unknownMutationResult == null) {
        throw readFailure;
      }
      addSuppressed(unknownMutationResult, readFailure);
      throw unknownMutationResult;
    }

    if (existing.isEmpty()) {
      if (unknownMutationResult != null) {
        throw unknownMutationResult;
      }
      throw new RegistryException(
          RegistryException.Reason.CONFLICT,
          "registry claim was rejected but no compatible record is present");
    }

    BootstrapRegistryRecord stored = existing.orElseThrow();
    boolean compatibleReuse =
        BootstrapRegistryDecision.classify(existing, requested)
                == BootstrapRegistryDecision.REUSE_EXISTING
            && (unknownMutationResult == null
                || Arrays.equals(codec.encode(stored), expectedBytes));
    if (!compatibleReuse) {
      RegistryException conflict =
          new RegistryException(
              RegistryException.Reason.CONFLICT,
              "bootstrap registry row does not match the claim");
      addSuppressed(conflict, unknownMutationResult);
      throw conflict;
    }
    return new Claim(BootstrapRegistryDecision.REUSE_EXISTING, stored);
  }

  private Optional<BootstrapRegistryRecord> readRecord(Table table, BootstrapRegistryKey key)
      throws IOException {
    Get get =
        new Get(key.rowKeyBytes())
            .addColumn(FAMILY, QUALIFIER)
            .setConsistency(Consistency.STRONG);
    Result result = table.get(get);
    byte[] encoded = result.getValue(FAMILY, QUALIFIER);
    if (encoded == null) {
      return Optional.empty();
    }

    BootstrapRegistryRecord record;
    try {
      record = codec.decode(encoded);
    } catch (IllegalArgumentException invalidRecord) {
      throw new RegistryException(
          RegistryException.Reason.INVALID_RECORD,
          "bootstrap registry row does not satisfy the record contract",
          invalidRecord);
    }
    if (!record.key().equals(key)) {
      throw new RegistryException(
          RegistryException.Reason.CONFLICT,
          "bootstrap registry row does not match its target key");
    }
    return Optional.of(record);
  }

  private static void addSuppressed(Throwable target, Throwable suppressed) {
    if (suppressed != null && target != suppressed) {
      target.addSuppressed(suppressed);
    }
  }

  @FunctionalInterface
  interface TableProvider {
    Table open(TableName tableName) throws IOException;
  }

  public record Claim(
      BootstrapRegistryDecision decision, BootstrapRegistryRecord storedRecord) {
    public Claim {
      if (decision != BootstrapRegistryDecision.NEW
          && decision != BootstrapRegistryDecision.REUSE_EXISTING) {
        throw new IllegalArgumentException("a registry claim must be new or exactly reused");
      }
      Objects.requireNonNull(storedRecord, "storedRecord");
    }
  }

  public static final class RegistryException extends IOException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
      TABLE_MISSING,
      DESCRIPTOR_MISMATCH,
      INSUFFICIENT_WRITER_PERMISSION,
      INVALID_WRITER_SCOPE,
      INVALID_RECORD,
      CONFLICT
    }

    private final Reason reason;

    private RegistryException(Reason reason, String message) {
      super(message);
      this.reason = reason;
    }

    private RegistryException(Reason reason, String message, Throwable cause) {
      super(message, cause);
      this.reason = reason;
    }

    public Reason reason() {
      return reason;
    }
  }
}
