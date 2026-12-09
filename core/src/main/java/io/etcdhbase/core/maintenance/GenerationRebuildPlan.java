package io.etcdhbase.core.maintenance;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** Immutable identity of a planned table-group generation rebuild. */
public record GenerationRebuildPlan(UUID operationId, ByteKey tableGroupIdentity,
    Generation source, Generation target, List<TableMapping> tableMappings,
    SystemTableMapping systemTableMapping) {
  private static final byte[] DIGEST_DOMAIN = {'G', 'R', 'P', 4};
  private static final int MAX_TABLES = 64;
  private static final int MAX_IDENTITY_BYTES = 256;
  private static final int DIGEST_BYTES = 32;
  private static final Pattern TABLE_ID = Pattern.compile("[A-Za-z][A-Za-z0-9_.-]{0,127}");

  /** A generation's immutable identity, binding and planned physical table set. */
  public record Generation(long generationId, long clusterId, ByteKey profileFingerprint,
      ByteKey descriptorDigest, List<ByteKey> physicalTables) {
    public Generation {
      if (generationId <= 0 || clusterId == 0) {
        throw new IllegalArgumentException("generation ID and cluster ID must be valid");
      }
      requireDigest(profileFingerprint, "profileFingerprint");
      requireDigest(descriptorDigest, "descriptorDigest");
      Objects.requireNonNull(physicalTables, "physicalTables");
      if (physicalTables.isEmpty() || physicalTables.size() > MAX_TABLES) {
        throw new IllegalArgumentException("invalid generation table count");
      }
      for (ByteKey table : physicalTables) requireIdentity(table, "physical table");
      if (new HashSet<>(physicalTables).size() != physicalTables.size()) {
        throw new IllegalArgumentException("duplicate generation table");
      }
      physicalTables = physicalTables.stream().sorted().toList();
    }
  }

  /** Stable logical role paired to exactly one source and target physical table. */
  public record TableMapping(String tableId, ByteKey sourcePhysicalTable,
      ByteKey targetPhysicalTable, List<RestoreRoot.DerivedDomain> requiredDerivedDomains) {
    public TableMapping {
      Objects.requireNonNull(tableId, "tableId");
      if (!TABLE_ID.matcher(tableId).matches()) throw new IllegalArgumentException("invalid table ID");
      requireIdentity(sourcePhysicalTable, "source physical table");
      requireIdentity(targetPhysicalTable, "target physical table");
      if (sourcePhysicalTable.equals(targetPhysicalTable)) {
        throw new IllegalArgumentException("table mapping must use a fresh target table name");
      }
      Objects.requireNonNull(requiredDerivedDomains, "requiredDerivedDomains");
      requiredDerivedDomains = requiredDerivedDomains.stream()
          .map(domain -> Objects.requireNonNull(domain, "required derived domain"))
          .sorted().toList();
      if (new HashSet<>(requiredDerivedDomains).size() != requiredDerivedDomains.size()) {
        throw new IllegalArgumentException("duplicate required derived domain");
      }
    }
  }

  /** Explicit system-record table contract; CONTROL and maintenance records are not retained. */
  public record SystemTableMapping(String tableId, ByteKey sourcePhysicalTable,
      ByteKey targetPhysicalTable, ByteKey sourceBindingFingerprint,
      ByteKey targetBindingFingerprint, int sourceKeyCodecFormat, int targetKeyCodecFormat,
      List<SystemRecordType> retainedRecordTypes) {
    public static final List<SystemRecordType> RETAINED_RECORD_TYPES = List.of(
        SystemRecordType.INVOCATION,
        SystemRecordType.MANIFEST,
        SystemRecordType.CANDIDATE,
        SystemRecordType.EVENT,
        SystemRecordType.DECISION,
        SystemRecordType.MATERIALIZATION,
        SystemRecordType.ROW_FENCE,
        SystemRecordType.SNAPSHOT_PIN,
        SystemRecordType.RESULT,
        SystemRecordType.TABLE_GROUP_IDENTITY,
        SystemRecordType.WORKSET,
        SystemRecordType.LEASE_STATE,
        SystemRecordType.LEASE_ENUMERATION,
        SystemRecordType.EXPIRY_CANDIDATE,
        SystemRecordType.AUXILIARY,
        SystemRecordType.LEASE_RESULT,
        SystemRecordType.LEASE_BINDING,
        SystemRecordType.EVENT_REVISION_INDEX);
    /** J57 restore preserves data closure but deliberately does not replay old invocations/results. */
    public static final List<SystemRecordType> RESTORE_RETAINED_RECORD_TYPES =
        RETAINED_RECORD_TYPES.stream().filter(type -> type != SystemRecordType.INVOCATION
            && type != SystemRecordType.RESULT).toList();

    /** A restored generation cannot inherit source invocations, results, or pin incarnations. */
    public static final List<SystemRecordType> RESTORE_RETAINED_RECORD_TYPES =
        RETAINED_RECORD_TYPES.stream().filter(type -> type != SystemRecordType.INVOCATION
            && type != SystemRecordType.RESULT && type != SystemRecordType.SNAPSHOT_PIN).toList();

    public SystemTableMapping {
      Objects.requireNonNull(tableId, "tableId");
      if (!TABLE_ID.matcher(tableId).matches()) {
        throw new IllegalArgumentException("invalid system table ID");
      }
      requireIdentity(sourcePhysicalTable, "source system physical table");
      requireIdentity(targetPhysicalTable, "target system physical table");
      if (sourcePhysicalTable.equals(targetPhysicalTable)) {
        throw new IllegalArgumentException("system table mapping must use a fresh target table name");
      }
      requireDigest(sourceBindingFingerprint, "source system binding fingerprint");
      requireDigest(targetBindingFingerprint, "target system binding fingerprint");
      if (sourceKeyCodecFormat <= 0 || targetKeyCodecFormat <= 0) {
        throw new IllegalArgumentException("system key codec formats must be positive");
      }
      Objects.requireNonNull(retainedRecordTypes, "retainedRecordTypes");
      retainedRecordTypes = List.copyOf(retainedRecordTypes);
      if (!isSupportedRetainedRecordPolicy(retainedRecordTypes)) {
        throw new IllegalArgumentException(
            "system import must use the versioned retained-record type policy");
      }
    }

    public static boolean isSupportedRetainedRecordPolicy(List<SystemRecordType> types) {
      return RETAINED_RECORD_TYPES.equals(types) || RESTORE_RETAINED_RECORD_TYPES.equals(types);
    }
  }

  public GenerationRebuildPlan {
    Objects.requireNonNull(operationId, "operationId");
    requireIdentity(tableGroupIdentity, "tableGroupIdentity");
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(tableMappings, "tableMappings");
    Objects.requireNonNull(systemTableMapping, "systemTableMapping");
    if (source.generationId() == target.generationId()
        || source.profileFingerprint().equals(target.profileFingerprint())) {
      throw new IllegalArgumentException("rebuild must use a distinct target generation and profile");
    }
    var sourceTables = new HashSet<>(source.physicalTables());
    if (target.physicalTables().stream().anyMatch(sourceTables::contains)) {
      throw new IllegalArgumentException("target tables must not reuse source table names");
    }
    if (tableMappings.isEmpty() || tableMappings.size() + 1 > MAX_TABLES) {
      throw new IllegalArgumentException("invalid generation table mapping count");
    }
    var mappings = tableMappings.stream()
        .map(mapping -> Objects.requireNonNull(mapping, "tableMapping"))
        .sorted(java.util.Comparator.comparing(TableMapping::tableId)).toList();
    Set<String> tableIds = new HashSet<>();
    Set<ByteKey> mappedSources = new HashSet<>();
    Set<ByteKey> mappedTargets = new HashSet<>();
    for (TableMapping mapping : mappings) {
      if (!tableIds.add(mapping.tableId())
          || !mappedSources.add(mapping.sourcePhysicalTable())
          || !mappedTargets.add(mapping.targetPhysicalTable())) {
        throw new IllegalArgumentException("duplicate generation table mapping");
      }
    }
    if (!tableIds.add(systemTableMapping.tableId())
        || !mappedSources.add(systemTableMapping.sourcePhysicalTable())
        || !mappedTargets.add(systemTableMapping.targetPhysicalTable())) {
      throw new IllegalArgumentException("duplicate system generation table mapping");
    }
    if (!mappedSources.equals(new HashSet<>(source.physicalTables()))
        || !mappedTargets.equals(new HashSet<>(target.physicalTables()))) {
      throw new IllegalArgumentException(
          "storage and system mappings must cover the exact source and target table sets");
    }
    tableMappings = mappings;
  }

  /** Stream identities persisted by the importer, in canonical lexical order. */
  public List<String> importStreamIds() {
    var streams = new java.util.ArrayList<String>(tableMappings.size() + 1);
    tableMappings.forEach(mapping -> streams.add("storage:" + mapping.tableId()));
    streams.add("system:" + systemTableMapping.tableId());
    streams.sort(String::compareTo);
    return List.copyOf(streams);
  }

  /** Stable digest binding receipts to this operation and each exact table pairing. */
  public ByteKey digest() {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(DIGEST_DOMAIN);
        writeUuid(output, operationId);
        writeBytes(output, tableGroupIdentity);
        writeGeneration(output, source);
        writeGeneration(output, target);
        output.writeInt(tableMappings.size());
        for (TableMapping mapping : tableMappings) {
          writeString(output, mapping.tableId());
          writeBytes(output, mapping.sourcePhysicalTable());
          writeBytes(output, mapping.targetPhysicalTable());
          output.writeInt(mapping.requiredDerivedDomains().size());
          for (RestoreRoot.DerivedDomain domain : mapping.requiredDerivedDomains()) {
            output.writeInt(domain.ordinal());
          }
        }
        writeString(output, systemTableMapping.tableId());
        writeBytes(output, systemTableMapping.sourcePhysicalTable());
        writeBytes(output, systemTableMapping.targetPhysicalTable());
        writeBytes(output, systemTableMapping.sourceBindingFingerprint());
        writeBytes(output, systemTableMapping.targetBindingFingerprint());
        output.writeInt(systemTableMapping.sourceKeyCodecFormat());
        output.writeInt(systemTableMapping.targetKeyCodecFormat());
        output.writeInt(systemTableMapping.retainedRecordTypes().size());
        for (SystemRecordType type : systemTableMapping.retainedRecordTypes()) {
          // Keep the GRP4 digest byte-for-byte compatible with persisted progress checkpoints.
          output.writeInt(RestoreRoot.legacyV4Ordinal(type));
        }
      }
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
    } catch (IOException | NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("cannot encode generation rebuild plan digest", impossible);
    }
  }

  private static void writeGeneration(DataOutputStream output, Generation generation)
      throws IOException {
    output.writeLong(generation.generationId());
    output.writeLong(generation.clusterId());
    writeBytes(output, generation.profileFingerprint());
    writeBytes(output, generation.descriptorDigest());
    output.writeInt(generation.physicalTables().size());
    for (ByteKey table : generation.physicalTables()) writeBytes(output, table);
  }

  private static void writeUuid(DataOutputStream output, UUID value) throws IOException {
    output.writeLong(value.getMostSignificantBits());
    output.writeLong(value.getLeastSignificantBits());
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    writeBytes(output, ByteKey.copyOf(value.getBytes(StandardCharsets.UTF_8)));
  }

  private static void writeBytes(DataOutputStream output, ByteKey value) throws IOException {
    output.writeInt(value.length());
    output.write(value.bytes());
  }

  private static void requireIdentity(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() == 0 || value.length() > MAX_IDENTITY_BYTES) {
      throw new IllegalArgumentException("invalid " + name);
    }
  }

  private static void requireDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != DIGEST_BYTES) {
      throw new IllegalArgumentException(name + " must be a SHA-256 digest");
    }
  }
}
