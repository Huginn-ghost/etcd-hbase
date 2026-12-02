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

/** Persistent bootstrap operations in an externally provisioned HBase registry table. */
public final class HBaseBootstrapRegistryStore {
  private static final byte[] FAMILY =
      Bytes.toBytes(BootstrapRegistryTableContract.REQUIRED_FAMILY);
  private static final byte[] QUALIFIER =
      Bytes.toBytes(BootstrapRegistryTableContract.REQUIRED_QUALIFIER);

  private final TableName tableName;
  private final TableProvider tableProvider;
  private final BootstrapRegistryConfiguration configuration;
  private final BootstrapTargetBinding targetBinding;
  private final BootstrapRegistryRecordCodec codec = new BootstrapRegistryRecordCodec();

  private HBaseBootstrapRegistryStore(
      TableName tableName,
      TableProvider tableProvider,
      BootstrapRegistryConfiguration configuration,
      BootstrapTargetBinding targetBinding) {
    this.tableName = tableName;
    this.tableProvider = tableProvider;
    this.configuration = configuration;
    this.targetBinding = targetBinding;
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
    return new HBaseBootstrapRegistryStore(tableName, tableProvider, configuration, target);
  }

  /**
   * Atomically claims an absent cell. After a definite CAS rejection, a compatible same-plan
   * row is returned with its persisted operation ID; an unknown write outcome requires the
   * exact record written by this attempt.
   */
  public Claim claim(BootstrapRegistryRecord requested) throws IOException {
    Objects.requireNonNull(requested, "requested");
    if (requested.phase() != BootstrapRegistryPhase.NEW) {
      throw new IllegalArgumentException("a bootstrap registry claim must start in NEW");
    }
    requireBoundTo(requested.targetBinding());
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
    if (!BootstrapRegistryKey.forTarget(targetBinding).equals(key)) {
      throw new IllegalArgumentException("bootstrap registry key is outside the bound target");
    }
    try (Table table = tableProvider.open(tableName)) {
      return readRecord(table, key);
    }
  }

  /**
   * Advances the exact claimed operation to TABLES_CREATED with a cell-value compare-and-set.
   * An ambiguous acknowledgement is accepted only after a strong read of the same row returns
   * the exact next record.
   */
  public BootstrapRegistryRecord markTablesCreated(BootstrapRegistryRecord expected)
      throws IOException {
    Objects.requireNonNull(expected, "expected");
    requireBoundTo(expected.targetBinding());
    BootstrapRegistryKey key = expected.key();
    byte[] row = key.rowKeyBytes();
    byte[] expectedBytes = codec.encode(expected);
    BootstrapRegistryRecord advanced = expected.markTablesCreated();
    byte[] advancedBytes = codec.encode(advanced);

    try (Table table = tableProvider.open(tableName)) {
      if (expected.phase() == BootstrapRegistryPhase.TABLES_CREATED
          || expected.phase() == BootstrapRegistryPhase.METADATA_READY
          || expected.phase() == BootstrapRegistryPhase.ACTIVE) {
        return resolvePhaseTransition(
            table, key, expected, advanced, expectedBytes, advancedBytes, null);
      }
      if (expected.phase() != BootstrapRegistryPhase.NEW) {
        throw new IllegalArgumentException("only a NEW bootstrap operation can create tables");
      }

      Put put =
          new Put(row)
              .addColumn(FAMILY, QUALIFIER, advancedBytes)
              .setDurability(Durability.SYNC_WAL);
      CheckAndMutate compareAndSet =
          CheckAndMutate.newBuilder(row).ifEquals(FAMILY, QUALIFIER, expectedBytes).build(put);
      try {
        if (table.checkAndMutate(compareAndSet).isSuccess()) {
          return advanced;
        }
      } catch (IOException unknownMutationResult) {
        return resolvePhaseTransition(
            table,
            key,
            expected,
            advanced,
            expectedBytes,
            advancedBytes,
            unknownMutationResult);
      }
      return resolvePhaseTransition(
          table, key, expected, advanced, expectedBytes, advancedBytes, null);
    }
  }

  /**
   * Advances the exact v1 TABLES_CREATED row to v2 METADATA_READY. An ambiguous acknowledgement
   * is accepted only when a strong read returns the exact v2 record, including its auth binding.
   */
  public BootstrapRegistryRecord markMetadataReady(
      BootstrapRegistryRecord expected, String authControlBindingFingerprint)
      throws IOException {
    Objects.requireNonNull(expected, "expected");
    requireBoundTo(expected.targetBinding());
    BootstrapRegistryKey key = expected.key();
    byte[] row = key.rowKeyBytes();
    BootstrapRegistryRecord advanced =
        expected.markMetadataReady(authControlBindingFingerprint);
    byte[] expectedBytes = codec.encode(expected);
    byte[] advancedBytes = codec.encode(advanced);

    try (Table table = tableProvider.open(tableName)) {
      if (expected.phase() == BootstrapRegistryPhase.METADATA_READY
          || expected.phase() == BootstrapRegistryPhase.ACTIVE) {
        return resolvePhaseTransition(
            table, key, expected, advanced, expectedBytes, advancedBytes, null);
      }
      if (expected.recordVersion() != BootstrapRegistryRecord.INITIAL_RECORD_VERSION
          || expected.phase() != BootstrapRegistryPhase.TABLES_CREATED) {
        throw new IllegalArgumentException(
            "only a TABLES_CREATED bootstrap operation can become METADATA_READY");
      }

      Put put =
          new Put(row)
              .addColumn(FAMILY, QUALIFIER, advancedBytes)
              .setDurability(Durability.SYNC_WAL);
      CheckAndMutate compareAndSet =
          CheckAndMutate.newBuilder(row).ifEquals(FAMILY, QUALIFIER, expectedBytes).build(put);
      try {
        if (table.checkAndMutate(compareAndSet).isSuccess()) {
          return advanced;
        }
      } catch (IOException unknownMutationResult) {
        return resolvePhaseTransition(
            table,
            key,
            expected,
            advanced,
            expectedBytes,
            advancedBytes,
            unknownMutationResult);
      }
      return resolvePhaseTransition(
          table, key, expected, advanced, expectedBytes, advancedBytes, null);
    }
  }

  /**
   * Advances the exact v2 METADATA_READY row to v3 ACTIVE. An ambiguous acknowledgement is
   * accepted only after a strong read returns the exact active record.
   */
  public BootstrapRegistryRecord markActive(BootstrapRegistryRecord expected)
      throws IOException {
    Objects.requireNonNull(expected, "expected");
    requireBoundTo(expected.targetBinding());
    BootstrapRegistryKey key = expected.key();
    byte[] row = key.rowKeyBytes();
    BootstrapRegistryRecord advanced = expected.markActive();
    byte[] expectedBytes = codec.encode(expected);
    byte[] advancedBytes = codec.encode(advanced);

    try (Table table = tableProvider.open(tableName)) {
      if (expected.phase() == BootstrapRegistryPhase.ACTIVE) {
        return resolvePhaseTransition(
            table, key, expected, advanced, expectedBytes, advancedBytes, null);
      }
      if (expected.recordVersion() != BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION
          || expected.phase() != BootstrapRegistryPhase.METADATA_READY) {
        throw new IllegalArgumentException(
            "only a METADATA_READY bootstrap operation can become ACTIVE");
      }

      Put put =
          new Put(row)
              .addColumn(FAMILY, QUALIFIER, advancedBytes)
              .setDurability(Durability.SYNC_WAL);
      CheckAndMutate compareAndSet =
          CheckAndMutate.newBuilder(row).ifEquals(FAMILY, QUALIFIER, expectedBytes).build(put);
      try {
        if (table.checkAndMutate(compareAndSet).isSuccess()) {
          return advanced;
        }
      } catch (IOException unknownMutationResult) {
        return resolvePhaseTransition(
            table, key, expected, advanced, expectedBytes, advancedBytes, unknownMutationResult);
      }
      return resolvePhaseTransition(
          table, key, expected, advanced, expectedBytes, advancedBytes, null);
    }
  }

  /** Verifies that the writer was opened for this exact registry and target binding. */
  public void requireBoundTo(
      BootstrapRegistryConfiguration requestedConfiguration,
      BootstrapTargetBinding requestedTarget) {
    Objects.requireNonNull(requestedConfiguration, "requestedConfiguration");
    Objects.requireNonNull(requestedTarget, "requestedTarget");
    if (!configuration.equals(requestedConfiguration) || !targetBinding.equals(requestedTarget)) {
      throw new IllegalArgumentException(
          "bootstrap registry writer is not bound to the requested configuration and target");
    }
  }

  private void requireBoundTo(BootstrapTargetBinding requestedTarget) {
    if (!targetBinding.equals(requestedTarget)) {
      throw new IllegalArgumentException("bootstrap registry target does not match its binding");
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
    if (!DescriptorContract.matches(descriptor)) {
      throw new RegistryException(
          RegistryException.Reason.DESCRIPTOR_MISMATCH,
          "pre-provisioned bootstrap registry table descriptor is incompatible");
    }
  }

  /** Shared descriptor validation for the registry writer and read-only admission reader. */
  static final class DescriptorContract {
    private DescriptorContract() {}

    static boolean matches(TableDescriptor descriptor) {
      var family = descriptor.getColumnFamily(FAMILY);
      return descriptor.getDurability() == Durability.SYNC_WAL
          && descriptor.getColumnFamilyCount() == 1
          && family != null
          && family.getMaxVersions() == BootstrapRegistryTableContract.REQUIRED_MAX_VERSIONS
          && family.getTimeToLive() == HConstants.FOREVER;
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
                || Arrays.equals(codec.encode(stored), expectedBytes)
                || isExactAdvancedClaimOutcome(stored, requested));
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

  private boolean isExactAdvancedClaimOutcome(
      BootstrapRegistryRecord stored, BootstrapRegistryRecord requested) {
    return requested.phase() == BootstrapRegistryPhase.NEW
        && (stored.phase() == BootstrapRegistryPhase.TABLES_CREATED
            || stored.phase() == BootstrapRegistryPhase.METADATA_READY
            || stored.phase() == BootstrapRegistryPhase.ACTIVE)
        && stored.operationId().equals(requested.operationId());
  }

  private BootstrapRegistryRecord resolvePhaseTransition(
      Table table,
      BootstrapRegistryKey key,
      BootstrapRegistryRecord expected,
      BootstrapRegistryRecord advanced,
      byte[] expectedBytes,
      byte[] advancedBytes,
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

    if (existing.isPresent()) {
      byte[] observedBytes = codec.encode(existing.orElseThrow());
      if (Arrays.equals(observedBytes, advancedBytes)) {
        return advanced;
      }
      if (unknownMutationResult != null && !Arrays.equals(observedBytes, expectedBytes)) {
        RegistryException conflict =
            new RegistryException(
                RegistryException.Reason.CONFLICT,
                "bootstrap registry phase does not match the attempted operation");
        addSuppressed(conflict, unknownMutationResult);
        throw conflict;
      }
    }

    if (unknownMutationResult != null) {
      throw unknownMutationResult;
    }
    throw new RegistryException(
        RegistryException.Reason.CONFLICT,
        "bootstrap registry phase was not advanced for the expected operation");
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
