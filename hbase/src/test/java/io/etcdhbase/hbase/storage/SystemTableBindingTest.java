package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

class SystemTableBindingTest {
  private static final TableName TABLE = TableName.valueOf("m2", "system");
  private static final byte[] FAMILY = {'s'};
  private static final String TABLE_GROUP = "system-group";
  private static final String SALT_PROFILE = "system-salt";
  private static final String REQUIRED_CATEGORIES =
      "CONTROL,INVOCATION,CANDIDATE,MANIFEST,DECISION,SNAPSHOT_PIN";
  private static final HashSaltStrategy SALT = new HashSaltStrategy();
  private static final SystemTableBinding BINDING =
      new SystemTableBinding(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, SALT);

  @Test
  void acceptsTheExactDurableSingleVersionSystemTable() {
    BINDING.validate(descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1));
  }

  @Test
  void resultCapabilityIsExplicitAndDoesNotChangeLegacyValidation() {
    var legacy = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    var withResult = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES + ",RESULT",
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    assertFalse(BINDING.supportsResults(legacy));
    assertTrue(BINDING.supportsResults(withResult));
    assertFalse(BINDING.supportsAuxiliary(withResult));
    var withAuxiliary = TableDescriptorBuilder.newBuilder(withResult)
        .setValue("etcdhbase.m0.record-categories", BINDING.auxiliaryRecordCategories(withResult))
        .setValue("etcdhbase.m4.auxiliary-format", "1").build();
    assertTrue(BINDING.supportsAuxiliary(withAuxiliary));
    assertFalse(BINDING.supportsLeaseBindings(withAuxiliary));
    var withLeaseBindings = BINDING.withLeaseBindingCapability(withAuxiliary);
    assertTrue(BINDING.supportsAuxiliary(withLeaseBindings));
    assertTrue(BINDING.supportsLeaseBindings(withLeaseBindings));
    assertFalse(BINDING.supportsLeaseExpiryCheckpoints(withLeaseBindings));
    var withExpiry = BINDING.withLeaseExpiryCheckpointCapability(withLeaseBindings);
    assertTrue(BINDING.supportsAuxiliary(withExpiry));
    assertTrue(BINDING.supportsLeaseBindings(withExpiry));
    assertTrue(BINDING.supportsLeaseExpiryCheckpoints(withExpiry));
    assertFalse(BINDING.supportsEventRevisionIndex(withExpiry));
    var withEventIndex = BINDING.withEventRevisionIndexCapability(withExpiry);
    assertTrue(BINDING.supportsEventRevisionIndex(withEventIndex));
    assertTrue(BINDING.supportsLeaseExpiryCheckpoints(withEventIndex));
    assertThrows(IllegalStateException.class,
        () -> BINDING.withEventRevisionIndexCapability(withLeaseBindings));
    var unknownEventIndex = TableDescriptorBuilder.newBuilder(withExpiry)
        .setValue("etcdhbase.m4.event-index-format", "2").build();
    assertFalse(BINDING.supportsEventRevisionIndex(unknownEventIndex));
    assertThrows(IllegalStateException.class,
        () -> BINDING.withEventRevisionIndexCapability(unknownEventIndex));
    var unknownAuxiliary = TableDescriptorBuilder.newBuilder(withResult)
        .setValue("etcdhbase.m4.auxiliary-format", "4").build();
    assertFalse(BINDING.supportsAuxiliary(unknownAuxiliary));
    assertThrows(IllegalStateException.class,
        () -> BINDING.withAuxiliaryCapability(unknownAuxiliary));
  }

  @Test
  void schemaCapabilityUpdatesPreserveDeclarationsAndProducerVersionBounds() {
    TableDescriptor legacy = descriptor(
        TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    List<SchemaCapability> initialCapabilities =
        new ArrayList<>(recordCapabilities(REQUIRED_CATEGORIES, 2, OptionalInt.empty()));
    SchemaCapability existingExtension =
        new SchemaCapability("system.auth-control.base", 7, OptionalInt.empty());
    initialCapabilities.add(existingExtension);
    TableDescriptor manifestDescriptor = withManifest(legacy, initialCapabilities);

    SchemaCapability newRecordCapability =
        new SchemaCapability("system.record.FUTURE_RECORD", 3, OptionalInt.of(5));
    SchemaCapability newExtension =
        new SchemaCapability("system.auth-control.session", 6, OptionalInt.of(8));
    TableDescriptor upgraded =
        BINDING.withSchemaCapabilities(
            manifestDescriptor, List.of(newRecordCapability, newExtension));

    assertManifestMatchesCategories(upgraded);
    assertTrue(upgraded.getValue("etcdhbase.m0.record-categories").contains("FUTURE_RECORD"));
    List<SchemaCapability> declarations =
        SchemaCapabilityManifest.parse(
                upgraded.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE))
            .capabilities();
    assertTrue(declarations.contains(existingExtension));
    assertTrue(declarations.contains(newRecordCapability));
    assertTrue(declarations.contains(newExtension));
    assertThrows(
        IllegalStateException.class,
        () ->
            BINDING.withSchemaCapabilities(
                upgraded,
                List.of(new SchemaCapability("system.record.FUTURE_RECORD", 4, OptionalInt.of(5)))));
  }

  @Test
  void existingCapabilityProducersSynchronizeManifestAndLegacyUpgradesRemainManifestFree() {
    String initialCategories = REQUIRED_CATEGORIES + ",RESULT";
    TableDescriptor initial =
        descriptor(
            TABLE,
            FAMILY,
            TABLE_GROUP,
            SALT_PROFILE,
            initialCategories,
            Durability.SYNC_WAL,
            HConstants.FOREVER,
            1);
    TableDescriptor withManifest =
        withManifest(initial, recordCapabilities(initialCategories, 1, OptionalInt.of(1)));

    TableDescriptor withAuxiliary = BINDING.withAuxiliaryCapability(withManifest);
    assertManifestMatchesCategories(withAuxiliary);
    TableDescriptor withLeaseBindings = BINDING.withLeaseBindingCapability(withAuxiliary);
    TableDescriptor withExpiry =
        BINDING.withLeaseExpiryCheckpointCapability(withLeaseBindings);
    assertManifestMatchesCategories(withExpiry);
    TableDescriptor withEventIndex = BINDING.withEventRevisionIndexCapability(withExpiry);
    assertManifestMatchesCategories(withEventIndex);
    TableDescriptor withCompaction = BINDING.withCompactionCapability(withEventIndex);
    assertManifestMatchesCategories(withCompaction);
    TableDescriptor withMaintenanceAlarm =
        BINDING.withMaintenanceAlarmCapability(withCompaction);
    assertManifestMatchesCategories(withMaintenanceAlarm);

    TableDescriptor legacyUpgrade = BINDING.withMaintenanceAlarmCapability(initial);
    assertNull(legacyUpgrade.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));
    assertTrue(BINDING.supportsMaintenanceAlarms(legacyUpgrade));
  }

  @Test
  void rejectsMalformedOrContradictoryCapabilityManifests() {
    TableDescriptor base =
        descriptor(
            TABLE,
            FAMILY,
            TABLE_GROUP,
            SALT_PROFILE,
            REQUIRED_CATEGORIES,
            Durability.SYNC_WAL,
            HConstants.FOREVER,
            1);
    TableDescriptor malformed =
        TableDescriptorBuilder.newBuilder(base)
            .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE, "{invalid")
            .build();
    assertThrows(
        IllegalArgumentException.class,
        () -> BINDING.withMaintenanceAlarmCapability(malformed));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BINDING.withSchemaCapabilities(
                malformed,
                List.of(
                    new SchemaCapability(
                        "system.record.MAINTENANCE_ALARM", 1, OptionalInt.of(1)))));

    List<SchemaCapability> incomplete =
        recordCapabilities(REQUIRED_CATEGORIES, 1, OptionalInt.of(1)).stream()
            .filter(capability -> !capability.id().equals("system.record.DECISION"))
            .toList();
    TableDescriptor contradictory = withManifest(base, incomplete);
    assertThrows(
        IllegalArgumentException.class,
        () -> BINDING.withMaintenanceAlarmCapability(contradictory));
  }

  @Test
  void compactRecordsRequireExplicitDescriptorCapability() {
    var legacy = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    assertFalse(BINDING.supportsCompaction(legacy));
    var declared = BINDING.withCompactionCapability(legacy);
    assertTrue(BINDING.supportsCompaction(declared));
    assertTrue(BINDING.supportsCompaction(BINDING.withCompactionCapability(declared)));
    assertFalse(BINDING.supportsCompaction(TableDescriptorBuilder.newBuilder(declared)
        .setValue("etcdhbase.m0.record-categories", REQUIRED_CATEGORIES).build()));
    var unknown = TableDescriptorBuilder.newBuilder(declared)
        .setValue("etcdhbase.m5.compaction-format", "2").build();
    assertFalse(BINDING.supportsCompaction(unknown));
    assertThrows(IllegalStateException.class, () -> BINDING.withCompactionCapability(unknown));
  }

  @Test
  void maintenanceAlarmCapabilityRequiresItsCategoryAndKnownFormat() {
    var legacy = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    assertFalse(BINDING.supportsMaintenanceAlarms(legacy));

    var compact = BINDING.withCompactionCapability(legacy);
    var enabled = BINDING.withMaintenanceAlarmCapability(compact);
    assertTrue(BINDING.supportsMaintenanceAlarms(enabled));
    assertTrue(enabled.getValue("etcdhbase.m0.record-categories").contains("COMPACTION"));
    assertTrue(enabled.getValue("etcdhbase.m0.record-categories").contains("MAINTENANCE_ALARM"));
    assertEquals("1", enabled.getValue("etcdhbase.m5.maintenance-alarm-format"));

    var missingCategory = TableDescriptorBuilder.newBuilder(legacy)
        .setValue("etcdhbase.m5.maintenance-alarm-format", "1").build();
    assertFalse(BINDING.supportsMaintenanceAlarms(missingCategory));

    var unknownFormat = TableDescriptorBuilder.newBuilder(legacy)
        .setValue("etcdhbase.m5.maintenance-alarm-format", "2").build();
    assertFalse(BINDING.supportsMaintenanceAlarms(unknownFormat));
    assertThrows(IllegalStateException.class,
        () -> BINDING.withMaintenanceAlarmCapability(unknownFormat));
  }

  @Test
  void deploymentBindingCapabilityRequiresItsCategoryAndKnownFormat() {
    var legacy = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    assertFalse(BINDING.supportsDeploymentBindings(legacy));

    var enabled = BINDING.withDeploymentBindingCapability(legacy);
    assertTrue(BINDING.supportsDeploymentBindings(enabled));
    assertTrue(enabled.getValue("etcdhbase.m0.record-categories").contains("DEPLOYMENT_BINDING"));
    assertEquals("1", enabled.getValue("etcdhbase.m5.deployment-binding-format"));
    assertEquals(enabled, BINDING.withDeploymentBindingCapability(enabled));

    var missingCategory = TableDescriptorBuilder.newBuilder(legacy)
        .setValue("etcdhbase.m5.deployment-binding-format", "1").build();
    assertFalse(BINDING.supportsDeploymentBindings(missingCategory));

    var unknownFormat = TableDescriptorBuilder.newBuilder(legacy)
        .setValue("etcdhbase.m5.deployment-binding-format", "2").build();
    assertFalse(BINDING.supportsDeploymentBindings(unknownFormat));
    assertThrows(IllegalStateException.class,
        () -> BINDING.withDeploymentBindingCapability(unknownFormat));

    var manifestLegacy =
        withManifest(legacy, recordCapabilities(REQUIRED_CATEGORIES, 1, OptionalInt.of(1)));
    var manifestEnabled = BINDING.withDeploymentBindingCapability(manifestLegacy);
    assertTrue(BINDING.supportsDeploymentBindings(manifestEnabled));
    assertManifestMatchesCategories(manifestEnabled);
    assertEquals(manifestEnabled, BINDING.withDeploymentBindingCapability(manifestEnabled));

    var manifestFreeUpgrade = BINDING.withDeploymentBindingCapability(legacy);
    assertNull(manifestFreeUpgrade.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));
    assertTrue(BINDING.supportsDeploymentBindings(manifestFreeUpgrade));
  }

  @Test
  void memberDirectoryCapabilityRequiresBothRecordCategoriesAndKnownFormat() {
    String initialCategories = REQUIRED_CATEGORIES + ",RESULT";
    var legacy = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, initialCategories,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    assertFalse(BINDING.supportsMemberDirectory(legacy));

    var enabled = BINDING.withMemberDirectoryCapability(legacy);
    assertTrue(BINDING.supportsMemberDirectory(enabled));
    assertTrue(enabled.getValue("etcdhbase.m0.record-categories")
        .contains("MEMBER_DIRECTORY_ROOT"));
    assertTrue(enabled.getValue("etcdhbase.m0.record-categories")
        .contains("MEMBER_DIRECTORY_PAGE"));
    assertEquals("1", enabled.getValue("etcdhbase.m5.member-directory-format"));
    assertEquals(enabled, BINDING.withMemberDirectoryCapability(enabled));
    assertNull(enabled.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));

    var manifestLegacy =
        withManifest(legacy, recordCapabilities(initialCategories, 1, OptionalInt.of(1)));
    var manifestEnabled = BINDING.withMemberDirectoryCapability(
        BINDING.withDeploymentBindingCapability(manifestLegacy));
    assertManifestMatchesCategories(manifestEnabled);
    assertTrue(BINDING.supportsMemberDirectory(manifestEnabled));
    assertEquals(manifestEnabled, BINDING.withMemberDirectoryCapability(manifestEnabled));
    var auxiliary = BINDING.withAuxiliaryCapability(manifestEnabled);
    assertTrue(BINDING.supportsAuxiliary(auxiliary));
    assertTrue(BINDING.supportsMemberDirectory(auxiliary));
    assertManifestMatchesCategories(auxiliary);

    var contradictoryManifest = TableDescriptorBuilder.newBuilder(manifestEnabled)
        .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE,
            manifestLegacy.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE))
        .build();
    assertThrows(IllegalArgumentException.class,
        () -> BINDING.withMemberDirectoryCapability(contradictoryManifest));

    var missingPage = TableDescriptorBuilder.newBuilder(enabled)
        .setValue("etcdhbase.m0.record-categories", REQUIRED_CATEGORIES + ",MEMBER_DIRECTORY_ROOT")
        .build();
    assertFalse(BINDING.supportsMemberDirectory(missingPage));

    var duplicateCategory = TableDescriptorBuilder.newBuilder(enabled)
        .setValue("etcdhbase.m0.record-categories",
            enabled.getValue("etcdhbase.m0.record-categories") + ",MEMBER_DIRECTORY_ROOT")
        .build();
    assertFalse(BINDING.supportsMemberDirectory(duplicateCategory));

    var unknownFormat = TableDescriptorBuilder.newBuilder(legacy)
        .setValue("etcdhbase.m5.member-directory-format", "2")
        .build();
    assertFalse(BINDING.supportsMemberDirectory(unknownFormat));
    assertThrows(IllegalStateException.class,
        () -> BINDING.withMemberDirectoryCapability(unknownFormat));
  }

  @Test
  void gcFencingRequiresAnExplicitDurableIsolatedFamily() {
    var base = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);
    assertThrows(IllegalStateException.class, () -> BINDING.withGcFencingCapability(base));
    var compact = BINDING.withCompactionCapability(base);
    assertFalse(BINDING.supportsGcFencing(compact));
    assertEquals(1, compact.getColumnFamilyCount());
    var enabled = BINDING.withGcFencingCapability(compact);
    assertTrue(BINDING.supportsGcFencing(enabled));
    assertEquals(2, enabled.getColumnFamilyCount());
    assertEquals(enabled, BINDING.withGcFencingCapability(enabled));
    var missingFamily = TableDescriptorBuilder.newBuilder(compact)
        .setValue("etcdhbase.m5.gc-fence-format", "1").build();
    assertThrows(IllegalArgumentException.class, () -> BINDING.supportsGcFencing(missingFamily));
    var undeclaredFamily = TableDescriptorBuilder.newBuilder(enabled)
        .removeValue("etcdhbase.m5.gc-fence-format").build();
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(undeclaredFamily));
    var unknown = TableDescriptorBuilder.newBuilder(enabled)
        .setValue("etcdhbase.m5.gc-fence-format", "2").build();
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(unknown));
    for (var badPolicy : java.util.List.of(
        ColumnFamilyDescriptorBuilder.newBuilder(SystemTableBinding.GC_FENCE_FAMILY).setTimeToLive(60).build(),
        ColumnFamilyDescriptorBuilder.newBuilder(SystemTableBinding.GC_FENCE_FAMILY).setMaxVersions(2).build())) {
      assertThrows(IllegalArgumentException.class, () -> BINDING.validate(
          TableDescriptorBuilder.newBuilder(enabled).modifyColumnFamily(badPolicy).build()));
    }
  }

  @Test
  void rejectsTableFamilyProfileCategoryAndDurabilityMismatches() {
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TableName.valueOf("m2", "other"), FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1)));
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, new byte[] {'x'}, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1)));
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, FAMILY, "other-group", SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1)));
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, FAMILY, TABLE_GROUP, "other-salt", REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1)));
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, "PREPARATION",
        Durability.SYNC_WAL, HConstants.FOREVER, 1)));
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.ASYNC_WAL, HConstants.FOREVER, 1)));
  }

  @Test
  void rejectsExpiringOrMultiVersionFamilies() {
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, 60, 1)));
    assertThrows(IllegalArgumentException.class, () -> BINDING.validate(descriptor(
        TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 2)));
  }

  @Test
  void rejectsDifferentRoutingParametersWithTheSameProfileId() {
    var differentSalt = new HashSaltStrategy(
        new SaltProfile(HashSaltStrategy.STRATEGY_ID, 1, 32, 2));
    var differentBinding = new SystemTableBinding(
        TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, differentSalt);
    var persistedDescriptor = descriptor(TABLE, FAMILY, TABLE_GROUP, SALT_PROFILE, REQUIRED_CATEGORIES,
        Durability.SYNC_WAL, HConstants.FOREVER, 1);

    assertFalse(Arrays.equals(BINDING.controlRow(), differentBinding.controlRow()));
    assertThrows(IllegalArgumentException.class,
        () -> differentBinding.validate(persistedDescriptor));
  }

  private static TableDescriptor descriptor(TableName table, byte[] family, String tableGroup,
      String saltProfile, String categories, Durability durability, int ttl, int maxVersions) {
    var column = ColumnFamilyDescriptorBuilder.newBuilder(family)
        .setTimeToLive(ttl).setMaxVersions(maxVersions).build();
    return TableDescriptorBuilder.newBuilder(table).setColumnFamily(column)
        .setDurability(durability).setValue("etcdhbase.m0.table-group-id", tableGroup)
        .setValue("etcdhbase.m0.salt-profile-id", saltProfile)
        .setValue("etcdhbase.m0.salt-strategy-id", SALT.profile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version",
            Integer.toString(SALT.profile().encodingVersion()))
        .setValue("etcdhbase.m0.salt-bucket-count",
            Integer.toString(SALT.profile().bucketCount()))
        .setValue("etcdhbase.m0.salt-width-bytes",
            Integer.toString(SALT.profile().saltWidthBytes()))
        .setValue("etcdhbase.m0.record-categories", categories).build();
  }

  private static List<SchemaCapability> recordCapabilities(
      String categories, int readerVersion, OptionalInt writerVersion) {
    return Arrays.stream(categories.split(",", -1))
        .map(
            category ->
                new SchemaCapability(
                    "system.record." + category, readerVersion, writerVersion))
        .toList();
  }

  private static TableDescriptor withManifest(
      TableDescriptor descriptor, List<SchemaCapability> capabilities) {
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setValue(
            SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE,
            SchemaCapabilityManifest.of(capabilities).encode())
        .build();
  }

  private static void assertManifestMatchesCategories(TableDescriptor descriptor) {
    Set<String> descriptorCategories =
        Set.copyOf(Arrays.asList(descriptor.getValue("etcdhbase.m0.record-categories").split(",")));
    Set<String> manifestCategories =
        SchemaCapabilityManifest.parse(
                descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE))
            .capabilities()
            .stream()
            .map(SchemaCapability::id)
            .filter(id -> id.startsWith("system.record."))
            .map(id -> id.substring("system.record.".length()))
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    assertEquals(descriptorCategories, manifestCategories);
  }
}
