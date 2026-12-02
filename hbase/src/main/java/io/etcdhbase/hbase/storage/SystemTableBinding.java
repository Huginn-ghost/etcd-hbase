package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.codec.SystemRecordKeyCodec;
import io.etcdhbase.spi.salt.SaltProfile;
import io.etcdhbase.spi.salt.SaltStrategy;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;

/** Validated binding to the pre-provisioned system table; it never creates or adopts a table. */
public final class SystemTableBinding {
  static final byte[] GC_FENCE_FAMILY = {'g', 'c'};
  private static final String RECORD_CATEGORIES = "etcdhbase.m0.record-categories";
  private static final String SYSTEM_RECORD_CAPABILITY_PREFIX = "system.record.";
  private static final int SYSTEM_RECORD_CAPABILITY_VERSION = 1;
  private static final String GC_FENCE_FORMAT = "etcdhbase.m5.gc-fence-format";
  private static final String GC_FENCE_FORMAT_VALUE = "1";
  private static final String AUXILIARY_FORMAT_VALUE = "1";
  private static final String LEASE_BINDING_FORMAT_VALUE = "2";
  private static final String LEASE_EXPIRY_FORMAT_VALUE = "3";
  private static final String EVENT_INDEX_FORMAT_VALUE = "1";
  private static final String MAINTENANCE_ALARM_FORMAT_VALUE = "1";
  private static final String MAINTENANCE_ALARM_FORMAT_KEY =
      "etcdhbase.m5.maintenance-alarm-format";
  private static final String DEPLOYMENT_BINDING_FORMAT_VALUE = "1";
  private static final String DEPLOYMENT_BINDING_FORMAT_KEY =
      "etcdhbase.m5.deployment-binding-format";
  private static final String MEMBER_DIRECTORY_FORMAT_KEY =
      "etcdhbase.m5.member-directory-format";
  private static final String MEMBER_DIRECTORY_FORMAT_VALUE = "1";
  private static final Set<String> REQUIRED_RECORD_CATEGORIES =
      Set.of("CONTROL", "INVOCATION", "CANDIDATE", "MANIFEST", "DECISION", "SNAPSHOT_PIN");
  private static final Set<String> AUXILIARY_RECORD_CATEGORIES = Set.of(
      "AUXILIARY", "LEASE_STATE", "LEASE_ENUMERATION", "EXPIRY_CANDIDATE",
      "LEASE_RESULT", "LEASE_BINDING");
  private static final Set<String> LEASE_EXPIRY_RECORD_CATEGORIES =
      Set.of("LEASE_EXPIRY_CHECKPOINT");
  private static final Set<String> EVENT_INDEX_RECORD_CATEGORIES =
      Set.of("EVENT_REVISION_INDEX", "EVENT_INDEX_BACKFILL_CHECKPOINT");
  private static final Set<String> MAINTENANCE_ALARM_RECORD_CATEGORIES =
      Set.of("MAINTENANCE_ALARM");
  private static final Set<String> DEPLOYMENT_BINDING_RECORD_CATEGORIES =
      Set.of("DEPLOYMENT_BINDING");
  private static final Set<String> MEMBER_DIRECTORY_RECORD_CATEGORIES =
      Set.of("MEMBER_DIRECTORY_ROOT", "MEMBER_DIRECTORY_PAGE");
  private final TableName table;
  private final byte[] family;
  private final String tableGroupId;
  private final String saltProfileId;
  private final SaltProfile saltProfile;
  private final SystemRecordKeyCodec keyCodec;
  private final ByteKey profileFingerprint;

  public SystemTableBinding(TableName table, byte[] family, String tableGroupId,
      String saltProfileId, SaltStrategy salt) {
    this.table = Objects.requireNonNull(table, "table");
    this.family = Objects.requireNonNull(family, "family").clone();
    this.tableGroupId = requireIdentifier(tableGroupId, "tableGroupId");
    this.saltProfileId = requireIdentifier(saltProfileId, "saltProfileId");
    SaltStrategy checkedSalt = Objects.requireNonNull(salt, "salt");
    this.saltProfile = Objects.requireNonNull(checkedSalt.profile(), "salt profile");
    if (!checkedSalt.id().equals(saltProfile.strategyId())) {
      throw new IllegalArgumentException("salt strategy ID does not match its profile");
    }
    this.keyCodec = new SystemRecordKeyCodec(checkedSalt);
    this.profileFingerprint = ByteKey.copyOf(fingerprint(table, this.family, this.tableGroupId,
        this.saltProfileId, saltProfile, keyCodec.formatVersion()));
    if (this.family.length == 0) throw new IllegalArgumentException("system family must not be empty");
  }

  public TableName table() { return table; }
  public byte[] family() { return family.clone(); }
  public String tableGroupId() { return tableGroupId; }
  public SaltProfile saltProfile() { return saltProfile; }
  public SystemRecordKeyCodec keyCodec() { return keyCodec; }
  public ByteKey profileFingerprint() { return profileFingerprint; }

  public byte[] controlRow() {
    return keyCodec.encode(SystemRecordType.CONTROL,
        ByteKey.copyOf(tableGroupId.getBytes(StandardCharsets.UTF_8)));
  }

  public byte[] row(SystemRecordType type, ByteKey identity) {
    return keyCodec.encode(type, identity);
  }

  /** Requires the exact pre-provisioned M0 table identity and a durable, non-expiring family. */
  public void validate(TableDescriptor descriptor) {
    Objects.requireNonNull(descriptor, "descriptor");
    if (!descriptor.getTableName().equals(table)
        || !hasValidFamilies(descriptor)
        || !descriptor.hasColumnFamily(family)
        || descriptor.getDurability() != Durability.SYNC_WAL
        || !tableGroupId.equals(descriptor.getValue("etcdhbase.m0.table-group-id"))
        || !saltProfileId.equals(descriptor.getValue("etcdhbase.m0.salt-profile-id"))
        || !saltProfile.strategyId().equals(
            descriptor.getValue("etcdhbase.m0.salt-strategy-id"))
        || !Integer.toString(saltProfile.encodingVersion()).equals(
            descriptor.getValue("etcdhbase.m0.salt-encoding-version"))
        || !Integer.toString(saltProfile.bucketCount()).equals(
            descriptor.getValue("etcdhbase.m0.salt-bucket-count"))
        || !Integer.toString(saltProfile.saltWidthBytes()).equals(
            descriptor.getValue("etcdhbase.m0.salt-width-bytes"))
        || !containsRequiredCategories(descriptor.getValue(RECORD_CATEGORIES))) {
      throw new IllegalArgumentException("table does not match its M2 system binding");
    }
    var columnFamily = descriptor.getColumnFamily(family);
    if (columnFamily.getTimeToLive() != HConstants.FOREVER || columnFamily.getMaxVersions() != 1) {
      throw new IllegalArgumentException(
          "system records require a non-expiring single-version column family");
    }
  }

  /**
   * Adds producer-owned schema declarations and matching record categories to a descriptor.
   * Existing declarations are retained; redefining an identifier with different version bounds
   * is rejected. To initialize a manifest on an older descriptor, provide declarations for every
   * existing record category. Callers upgrading a manifest-free legacy table retain that legacy
   * descriptor behavior through the existing capability methods.
   */
  public TableDescriptor withSchemaCapabilities(
      TableDescriptor descriptor, Collection<SchemaCapability> capabilities) {
    validateCapabilityUpdate(descriptor);
    List<SchemaCapability> additions =
        List.copyOf(Objects.requireNonNull(capabilities, "capabilities"));
    if (additions.isEmpty()) return descriptor;

    Map<String, SchemaCapability> mergedById = new LinkedHashMap<>();
    String encodedManifest = descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE);
    if (encodedManifest != null) {
      for (SchemaCapability existing :
          SchemaCapabilityManifest.parse(encodedManifest).capabilities()) {
        mergedById.put(existing.id(), existing);
      }
    }

    Set<String> additionIds = new HashSet<>();
    Set<String> recordCategories = readRecordCategories(descriptor.getValue(RECORD_CATEGORIES));
    for (SchemaCapability addition : additions) {
      if (!additionIds.add(addition.id())) {
        throw new IllegalArgumentException(
            "schema capability updates contain duplicate identifiers");
      }
      SchemaCapability existing = mergedById.putIfAbsent(addition.id(), addition);
      if (existing != null && !existing.equals(addition)) {
        throw new IllegalStateException(
            "schema capability declaration conflicts with the existing manifest");
      }
      String category = recordCategory(addition.id());
      if (category != null) recordCategories.add(category);
    }

    String encodedCategories = String.join(",", recordCategories);
    String mergedManifest = SchemaCapabilityManifest.of(mergedById.values()).encode();
    TableDescriptor upgraded =
        TableDescriptorBuilder.newBuilder(descriptor)
            .setValue(RECORD_CATEGORIES, encodedCategories)
            .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE, mergedManifest)
            .build();
    validateCapabilityUpdate(upgraded);
    return upgraded;
  }

  private boolean hasValidFamilies(TableDescriptor descriptor) {
    String format = descriptor.getValue(GC_FENCE_FORMAT);
    if (format == null) return descriptor.getColumnFamilyCount() == 1;
    if (!GC_FENCE_FORMAT_VALUE.equals(format) || descriptor.getColumnFamilyCount() != 2
        || Arrays.equals(family, GC_FENCE_FAMILY)) return false;
    var maintenance = descriptor.getColumnFamily(GC_FENCE_FAMILY);
    return maintenance != null && maintenance.getTimeToLive() == HConstants.FOREVER
        && maintenance.getMaxVersions() == 1;
  }

  /** Maintenance metadata is isolated from the payload family read by earlier binaries. */
  public boolean supportsGcFencing(TableDescriptor descriptor) {
    return supportsCompaction(descriptor) && GC_FENCE_FORMAT_VALUE.equals(descriptor.getValue(GC_FENCE_FORMAT));
  }

  /** Builds an explicit provisioning descriptor; this method never alters an existing table. */
  public TableDescriptor withGcFencingCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (!supportsCompaction(descriptor)) throw new IllegalStateException("GC fencing requires Compact capability");
    if (supportsGcFencing(descriptor)) return descriptor;
    if (Arrays.equals(family, GC_FENCE_FAMILY)) throw new IllegalStateException("payload family conflicts with GC family");
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setColumnFamily(org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder.newBuilder(GC_FENCE_FAMILY)
            .setMaxVersions(1).setTimeToLive(HConstants.FOREVER).build())
        .setValue(GC_FENCE_FORMAT, GC_FENCE_FORMAT_VALUE).build();
  }

  /** M3 result, identity and workset records require this capability; older M2 tables remain readable. */
  public boolean supportsResults(TableDescriptor descriptor) {
    validate(descriptor);
    String categories = descriptor.getValue("etcdhbase.m0.record-categories");
    return Arrays.asList(categories.split(",", -1)).contains("RESULT");
  }

  /** Descriptor capability only; safe activation also requires the control-row upgrade fence. */
  public boolean supportsAuxiliary(TableDescriptor descriptor) {
    String format = descriptor.getValue("etcdhbase.m4.auxiliary-format");
    return supportsResults(descriptor)
        && (AUXILIARY_FORMAT_VALUE.equals(format) || LEASE_BINDING_FORMAT_VALUE.equals(format)
            || LEASE_EXPIRY_FORMAT_VALUE.equals(format))
        && containsAllCategories(descriptor.getValue("etcdhbase.m0.record-categories"),
            AUXILIARY_RECORD_CATEGORIES);
  }

  /** J41 writers require this descriptor marker in addition to the control-row epoch fence. */
  public boolean supportsLeaseBindings(TableDescriptor descriptor) {
    String format = descriptor.getValue("etcdhbase.m4.auxiliary-format");
    return supportsAuxiliary(descriptor)
        && (LEASE_BINDING_FORMAT_VALUE.equals(format) || LEASE_EXPIRY_FORMAT_VALUE.equals(format));
  }

  /** J43 checkpoint records require their descriptor declaration and the control-row epoch fence. */
  public boolean supportsLeaseExpiryCheckpoints(TableDescriptor descriptor) {
    return supportsLeaseBindings(descriptor)
        && LEASE_EXPIRY_FORMAT_VALUE.equals(descriptor.getValue("etcdhbase.m4.auxiliary-format"))
        && containsAllCategories(descriptor.getValue("etcdhbase.m0.record-categories"),
            LEASE_EXPIRY_RECORD_CATEGORIES);
  }

  /** Descriptor capability only; writers must also acquire the upgraded control-row fence. */
  public boolean supportsEventRevisionIndex(TableDescriptor descriptor) {
    return supportsLeaseExpiryCheckpoints(descriptor)
        && EVENT_INDEX_FORMAT_VALUE.equals(descriptor.getValue("etcdhbase.m4.event-index-format"))
        && containsAllCategories(descriptor.getValue("etcdhbase.m0.record-categories"),
            EVENT_INDEX_RECORD_CATEGORIES);
  }

  /** Descriptor capability only; older system tables remain readable without alarm access. */
  public boolean supportsMaintenanceAlarms(TableDescriptor descriptor) {
    validate(descriptor);
    return MAINTENANCE_ALARM_FORMAT_VALUE.equals(descriptor.getValue(MAINTENANCE_ALARM_FORMAT_KEY))
        && containsAllCategories(descriptor.getValue("etcdhbase.m0.record-categories"),
            MAINTENANCE_ALARM_RECORD_CATEGORIES);
  }

  /** Older system tables remain readable but cannot access deployment-binding records. */
  public boolean supportsDeploymentBindings(TableDescriptor descriptor) {
    validate(descriptor);
    return DEPLOYMENT_BINDING_FORMAT_VALUE.equals(descriptor.getValue(DEPLOYMENT_BINDING_FORMAT_KEY))
        && containsAllCategories(descriptor.getValue("etcdhbase.m0.record-categories"),
            DEPLOYMENT_BINDING_RECORD_CATEGORIES);
  }

  /** Older system tables remain readable but cannot access member-directory records. */
  public boolean supportsMemberDirectory(TableDescriptor descriptor) {
    validate(descriptor);
    return MEMBER_DIRECTORY_FORMAT_VALUE.equals(descriptor.getValue(MEMBER_DIRECTORY_FORMAT_KEY))
        && containsAllCategoriesStrict(descriptor.getValue("etcdhbase.m0.record-categories"),
            MEMBER_DIRECTORY_RECORD_CATEGORIES);
  }

  /** Declares the root and immutable-page record domains without changing existing rows. */
  public TableDescriptor withMemberDirectoryCapability(TableDescriptor descriptor) {
    validate(descriptor);
    if (supportsMemberDirectory(descriptor)) return descriptor;
    String format = descriptor.getValue(MEMBER_DIRECTORY_FORMAT_KEY);
    if (format != null && !MEMBER_DIRECTORY_FORMAT_VALUE.equals(format)) {
      throw new IllegalStateException("system table declares an unsupported member directory format");
    }
    var categories = new LinkedHashSet<>(Arrays.asList(
        descriptor.getValue("etcdhbase.m0.record-categories").split(",", -1)));
    categories.addAll(MEMBER_DIRECTORY_RECORD_CATEGORIES);
    TableDescriptor upgraded = TableDescriptorBuilder.newBuilder(descriptor)
        .setValue("etcdhbase.m0.record-categories", String.join(",", categories))
        .setValue(MEMBER_DIRECTORY_FORMAT_KEY, MEMBER_DIRECTORY_FORMAT_VALUE)
        .build();
    if (!supportsMemberDirectory(upgraded)) {
      throw new IllegalStateException("member directory descriptor capability could not be constructed");
    }
    return upgraded;
  }

  /** Declares type 36 without changing existing rows or family policy. */
  public TableDescriptor withDeploymentBindingCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (supportsDeploymentBindings(descriptor)) return descriptor;
    String format = descriptor.getValue(DEPLOYMENT_BINDING_FORMAT_KEY);
    if (format != null && !DEPLOYMENT_BINDING_FORMAT_VALUE.equals(format)) {
      throw new IllegalStateException(
          "system table declares an unsupported deployment binding format");
    }
    TableDescriptor upgraded =
        TableDescriptorBuilder.newBuilder(
                addRecordCategoryCapabilities(descriptor, DEPLOYMENT_BINDING_RECORD_CATEGORIES))
            .setValue(DEPLOYMENT_BINDING_FORMAT_KEY, DEPLOYMENT_BINDING_FORMAT_VALUE)
            .build();
    if (!supportsDeploymentBindings(upgraded)) {
      throw new IllegalStateException(
          "deployment binding descriptor capability could not be constructed");
    }
    return upgraded;
  }

  /** Adds the J54.5a category and format without changing data rows or family policy. */
  public TableDescriptor withMaintenanceAlarmCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (supportsMaintenanceAlarms(descriptor)) return descriptor;
    String format = descriptor.getValue(MAINTENANCE_ALARM_FORMAT_KEY);
    if (format != null && !MAINTENANCE_ALARM_FORMAT_VALUE.equals(format)) {
      throw new IllegalStateException(
          "system table declares an unsupported maintenance alarm format");
    }
    TableDescriptor upgraded =
        TableDescriptorBuilder.newBuilder(
                addRecordCategoryCapabilities(descriptor, MAINTENANCE_ALARM_RECORD_CATEGORIES))
            .setValue(MAINTENANCE_ALARM_FORMAT_KEY, MAINTENANCE_ALARM_FORMAT_VALUE)
            .build();
    if (!supportsMaintenanceAlarms(upgraded)) {
      throw new IllegalStateException(
          "maintenance alarm descriptor capability could not be constructed");
    }
    return upgraded;
  }

  /** Declares event-index storage independently from Lease expiry support. */
  public TableDescriptor withEventRevisionIndexCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (supportsEventRevisionIndex(descriptor)) return descriptor;
    if (!supportsLeaseExpiryCheckpoints(descriptor)) {
      throw new IllegalStateException("event indexes require Lease expiry checkpoint capability");
    }
    String format = descriptor.getValue("etcdhbase.m4.event-index-format");
    if (format != null && !EVENT_INDEX_FORMAT_VALUE.equals(format)) {
      throw new IllegalStateException("system table declares an unsupported event index format");
    }
    TableDescriptor upgraded =
        TableDescriptorBuilder.newBuilder(
                addRecordCategoryCapabilities(descriptor, EVENT_INDEX_RECORD_CATEGORIES))
            .setValue("etcdhbase.m4.event-index-format", EVENT_INDEX_FORMAT_VALUE)
            .build();
    if (!supportsEventRevisionIndex(upgraded)) {
      throw new IllegalStateException("event index descriptor capability could not be constructed");
    }
    return upgraded;
  }

  /** A capability gate for Compact operation identities and exact KV version retirement. */
  public boolean supportsCompaction(TableDescriptor descriptor) {
    validate(descriptor);
    return "1".equals(descriptor.getValue("etcdhbase.m5.compaction-format"))
        && containsAllCategories(descriptor.getValue("etcdhbase.m0.record-categories"),
            Set.of("COMPACTION"));
  }

  /** Declares storage support; activation and RPC assembly remain separate responsibilities. */
  public TableDescriptor withCompactionCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    String format = descriptor.getValue("etcdhbase.m5.compaction-format");
    if (format != null && !"1".equals(format)) {
      throw new IllegalStateException("system table declares an unsupported Compact format");
    }
    return TableDescriptorBuilder.newBuilder(
        addRecordCategoryCapabilities(descriptor, Set.of("COMPACTION")))
        .setValue("etcdhbase.m5.compaction-format", "1").build();
  }

  /** Returns an additive record-category declaration for the fenced M4 capability upgrade. */
  public String auxiliaryRecordCategories(TableDescriptor descriptor) {
    validate(descriptor);
    if (!supportsResults(descriptor)) {
      throw new IllegalStateException("M4 auxiliary records require the M3 result capability");
    }
    Set<String> categories = readRecordCategories(descriptor.getValue(RECORD_CATEGORIES));
    categories.addAll(AUXILIARY_RECORD_CATEGORIES);
    return String.join(",", categories);
  }

  /** Adds the M4 record capability without changing the table's rows or family policy. */
  public TableDescriptor withAuxiliaryCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (supportsAuxiliary(descriptor)) return descriptor;
    requireKnownAuxiliaryFormat(descriptor);
    TableDescriptor upgraded =
        TableDescriptorBuilder.newBuilder(
                addRecordCategoryCapabilities(descriptor, AUXILIARY_RECORD_CATEGORIES))
            .setValue("etcdhbase.m4.auxiliary-format", AUXILIARY_FORMAT_VALUE)
            .build();
    if (!supportsAuxiliary(upgraded)) {
      throw new IllegalStateException("M4 auxiliary descriptor capability could not be constructed");
    }
    return upgraded;
  }

  /** Adds the J41 binding capability without changing table rows or family policy. */
  public TableDescriptor withLeaseBindingCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (supportsLeaseBindings(descriptor)) return descriptor;
    requireKnownAuxiliaryFormat(descriptor);
    if (!supportsAuxiliary(descriptor)) {
      throw new IllegalStateException("J41 binding capability requires M4 auxiliary records");
    }
    TableDescriptor upgraded = TableDescriptorBuilder.newBuilder(descriptor)
        .setValue("etcdhbase.m4.auxiliary-format", LEASE_BINDING_FORMAT_VALUE)
        .build();
    if (!supportsLeaseBindings(upgraded)) {
      throw new IllegalStateException("J41 binding descriptor capability could not be constructed");
    }
    return upgraded;
  }

  /** Adds the J43 checkpoint record category and format without changing table rows or family policy. */
  public TableDescriptor withLeaseExpiryCheckpointCapability(TableDescriptor descriptor) {
    validateCapabilityUpdate(descriptor);
    if (supportsLeaseExpiryCheckpoints(descriptor)) return descriptor;
    requireKnownAuxiliaryFormat(descriptor);
    if (!supportsLeaseBindings(descriptor)) {
      throw new IllegalStateException("J43 expiry checkpoints require J41 Lease binding capability");
    }
    TableDescriptor upgraded =
        TableDescriptorBuilder.newBuilder(
                addRecordCategoryCapabilities(descriptor, LEASE_EXPIRY_RECORD_CATEGORIES))
            .setValue("etcdhbase.m4.auxiliary-format", LEASE_EXPIRY_FORMAT_VALUE)
            .build();
    if (!supportsLeaseExpiryCheckpoints(upgraded)) {
      throw new IllegalStateException("J43 expiry descriptor capability could not be constructed");
    }
    return upgraded;
  }

  private static void requireKnownAuxiliaryFormat(TableDescriptor descriptor) {
    String format = descriptor.getValue("etcdhbase.m4.auxiliary-format");
    if (format != null && !AUXILIARY_FORMAT_VALUE.equals(format)
        && !LEASE_BINDING_FORMAT_VALUE.equals(format)
        && !LEASE_EXPIRY_FORMAT_VALUE.equals(format)) {
      throw new IllegalStateException("system table declares an unsupported M4 format");
    }
  }

  private TableDescriptor addRecordCategoryCapabilities(
      TableDescriptor descriptor, Collection<String> categories) {
    if (descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE) == null) {
      Set<String> recordCategories = readRecordCategories(descriptor.getValue(RECORD_CATEGORIES));
      recordCategories.addAll(categories);
      TableDescriptor upgraded =
          TableDescriptorBuilder.newBuilder(descriptor)
              .setValue(RECORD_CATEGORIES, String.join(",", recordCategories))
              .build();
      validate(upgraded);
      return upgraded;
    }

    List<SchemaCapability> capabilities =
        categories.stream().map(SystemTableBinding::recordCapability).toList();
    return withSchemaCapabilities(descriptor, capabilities);
  }

  private static SchemaCapability recordCapability(String category) {
    return new SchemaCapability(
        SYSTEM_RECORD_CAPABILITY_PREFIX + category,
        SYSTEM_RECORD_CAPABILITY_VERSION,
        OptionalInt.of(SYSTEM_RECORD_CAPABILITY_VERSION));
  }

  private static String recordCategory(String capabilityId) {
    if (!capabilityId.startsWith(SYSTEM_RECORD_CAPABILITY_PREFIX)) return null;
    String category = capabilityId.substring(SYSTEM_RECORD_CAPABILITY_PREFIX.length());
    if (category.isBlank()) {
      throw new IllegalArgumentException("record capability identifier has no category");
    }
    return category;
  }

  private static Set<String> readRecordCategories(String encodedCategories) {
    if (encodedCategories == null || encodedCategories.isBlank()) {
      throw new IllegalArgumentException("system table record categories are missing");
    }
    Set<String> categories = new LinkedHashSet<>();
    for (String category : encodedCategories.split(",", -1)) {
      if (category.isBlank() || !categories.add(category)) {
        throw new IllegalArgumentException("system table record categories are invalid");
      }
    }
    return categories;
  }

  private static void validateSchemaCapabilityManifest(TableDescriptor descriptor) {
    String encodedManifest = descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE);
    if (encodedManifest == null) return;

    Set<String> manifestRecordCategories = new HashSet<>();
    for (SchemaCapability capability :
        SchemaCapabilityManifest.parse(encodedManifest).capabilities()) {
      String category = recordCategory(capability.id());
      if (category != null && !manifestRecordCategories.add(category)) {
        throw new IllegalArgumentException(
            "schema capability manifest has duplicate record categories");
      }
    }
    if (!manifestRecordCategories.equals(
        readRecordCategories(descriptor.getValue(RECORD_CATEGORIES)))) {
      throw new IllegalArgumentException(
          "schema capability manifest does not match the system table record categories");
    }
  }

  private void validateCapabilityUpdate(TableDescriptor descriptor) {
    validate(descriptor);
    validateSchemaCapabilityManifest(descriptor);
  }

  private static boolean containsRequiredCategories(String categories) {
    return containsAllCategories(categories, REQUIRED_RECORD_CATEGORIES);
  }

  private static boolean containsAllCategories(String categories, Set<String> required) {
    if (categories == null || categories.isBlank()) return false;
    String[] items = categories.split(",", -1);
    if (Arrays.stream(items).anyMatch(String::isBlank)) return false;
    Set<String> declared = Set.copyOf(Arrays.asList(items));
    return declared.containsAll(required);
  }

  private static boolean containsAllCategoriesStrict(String categories, Set<String> required) {
    if (categories == null || categories.isBlank()) return false;
    Set<String> declared = new LinkedHashSet<>();
    for (String category : categories.split(",", -1)) {
      if (category.isBlank() || !declared.add(category)) return false;
    }
    return declared.containsAll(required);
  }

  private static String requireIdentifier(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
      throw new IllegalArgumentException("invalid " + name);
    }
    return value;
  }

  private static byte[] fingerprint(TableName table, byte[] family, String group,
      String saltProfileId, SaltProfile profile, int keyFormatVersion) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.writeInt(2);
        write(output, table.getName());
        write(output, family);
        write(output, group.getBytes(StandardCharsets.UTF_8));
        write(output, saltProfileId.getBytes(StandardCharsets.UTF_8));
        write(output, profile.strategyId().getBytes(StandardCharsets.UTF_8));
        output.writeInt(profile.encodingVersion());
        output.writeInt(profile.bucketCount());
        output.writeInt(profile.saltWidthBytes());
        output.writeInt(keyFormatVersion);
      }
      return MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("in-memory system binding fingerprint failed", impossible);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void write(DataOutputStream output, byte[] value) throws IOException {
    output.writeInt(value.length);
    output.write(value);
  }
}
