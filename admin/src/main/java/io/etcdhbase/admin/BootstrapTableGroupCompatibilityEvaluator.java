package io.etcdhbase.admin;

import io.etcdhbase.admin.bootstrap.registry.BootstrapPlanReference;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.InitializationConfiguration.RecordCategory;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.schema.SchemaCapabilityCompatibility;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;

/** Combines physical M3 comparison with persisted bootstrap and control-row evidence. */
final class BootstrapTableGroupCompatibilityEvaluator {
  private static final String RECORD_CATEGORIES = "etcdhbase.m0.record-categories";
  private static final String SYSTEM_RECORD_CAPABILITY_PREFIX = "system.record.";
  private static final int SYSTEM_RECORD_CAPABILITY_VERSION = 1;
  private static final String AUXILIARY_FORMAT = "etcdhbase.m4.auxiliary-format";
  private static final String EVENT_INDEX_FORMAT = "etcdhbase.m4.event-index-format";
  private static final String COMPACTION_FORMAT = "etcdhbase.m5.compaction-format";
  private static final String MAINTENANCE_ALARM_FORMAT = "etcdhbase.m5.maintenance-alarm-format";
  private static final String DEPLOYMENT_BINDING_FORMAT = "etcdhbase.m5.deployment-binding-format";
  private static final Set<String> CAPABILITY_FORMAT_MARKERS =
      Set.of(
          AUXILIARY_FORMAT,
          EVENT_INDEX_FORMAT,
          COMPACTION_FORMAT,
          MAINTENANCE_ALARM_FORMAT,
          DEPLOYMENT_BINDING_FORMAT);
  private static final Set<String> AUXILIARY_RECORD_CATEGORIES =
      Set.of(
          "AUXILIARY",
          "LEASE_STATE",
          "LEASE_ENUMERATION",
          "EXPIRY_CANDIDATE",
          "LEASE_RESULT",
          "LEASE_BINDING");
  private static final Set<String> LEASE_EXPIRY_RECORD_CATEGORIES =
      Set.of("LEASE_EXPIRY_CHECKPOINT");
  private static final Set<String> EVENT_INDEX_RECORD_CATEGORIES =
      Set.of("EVENT_REVISION_INDEX", "EVENT_INDEX_BACKFILL_CHECKPOINT");
  private static final Set<String> COMPACTION_RECORD_CATEGORIES = Set.of("COMPACTION");
  private static final Set<String> MAINTENANCE_ALARM_RECORD_CATEGORIES =
      Set.of("MAINTENANCE_ALARM");
  private static final Set<String> DEPLOYMENT_BINDING_RECORD_CATEGORIES =
      Set.of("DEPLOYMENT_BINDING");

  private static final Set<String> KNOWN_CAPABILITIES = knownCapabilities();
  private static final List<SchemaCapabilityCompatibility.Support> CAPABILITY_SUPPORT =
      capabilitySupport();

  private BootstrapTableGroupCompatibilityEvaluator() {}

  static Evaluation evaluate(
      M3TableGroupPlan tableGroupPlan,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target,
      Optional<String> backendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      Evidence<BootstrapRegistryRecord> registryOperation,
      Evidence<ControlSnapshot> controlState) {
    Objects.requireNonNull(tableGroupPlan, "tableGroupPlan");
    Objects.requireNonNull(bootstrapPlan, "bootstrapPlan");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(backendClusterId, "backendClusterId");
    Objects.requireNonNull(descriptors, "descriptors");
    Objects.requireNonNull(registryOperation, "registryOperation");
    Objects.requireNonNull(controlState, "controlState");

    var physical =
        BootstrapFormatDescriptorEvaluator.comparePhysical(
            bootstrapPlan, backendClusterId, descriptors);
    var assessment = new Assessment(physical);
    if (!matchesPlanTarget(tableGroupPlan, bootstrapPlan, target)) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_TARGET_MISMATCH);
    }

    boolean hasBootstrapMarkers = hasBootstrapMarkers(tableGroupPlan, descriptors);
    TableDescriptor systemDescriptor = descriptors.get(tableGroupPlan.system().table());
    boolean unknownCapabilityFormat =
        compareCapabilityFormats(tableGroupPlan.system(), systemDescriptor, descriptors, assessment);
    compareCapabilities(
        tableGroupPlan,
        tableGroupPlan.system(),
        systemDescriptor,
        unknownCapabilityFormat,
        hasBootstrapMarkers,
        assessment);
    compareControlState(tableGroupPlan.system(), systemDescriptor, controlState, assessment);

    if (!hasBootstrapMarkers) {
      switch (registryOperation.status()) {
        case PRESENT -> assessment.reject(
            BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE);
        case ABSENT, NOT_READ -> assessment.rejectWrite(
            BootstrapFormatDescriptorEvaluator.Reason.LEGACY_FORMAT_READ_ONLY);
        case UNVERIFIABLE -> {
          assessment.unknown(
              BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_RECORD_UNVERIFIABLE);
          assessment.unknown(
              BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE);
        }
      }
    } else {
      compareRegistryOperation(bootstrapPlan, target, registryOperation, assessment);
      compareBootstrapMarkers(
          tableGroupPlan, bootstrapPlan, target, descriptors, registryOperation, assessment);
    }
    return assessment.result();
  }

  static boolean hasBootstrapMarkers(
      M3TableGroupPlan plan, Map<TableName, TableDescriptor> descriptors) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(descriptors, "descriptors");
    return plannedTableNames(plan).stream()
        .map(descriptors::get)
        .filter(Objects::nonNull)
        .anyMatch(BootstrapDescriptorAttributes::hasAny);
  }

  private static boolean matchesPlanTarget(
      M3TableGroupPlan plan, BootstrapPlan bootstrapPlan, BootstrapTargetBinding target) {
    try {
      BootstrapPlanReference.from(bootstrapPlan).requireMatches(target);
    } catch (IllegalArgumentException mismatch) {
      return false;
    }
    var source = plan.source();
    return target.targetProfileId().equals(source.hbaseProfile().id())
        && target.namespace().equals(source.namespace())
        && target.tableGroupId().equals(source.tableGroupId());
  }

  private static void compareCapabilities(
      M3TableGroupPlan plan,
      SystemTableBinding binding,
      TableDescriptor systemDescriptor,
      boolean unknownCapabilityFormat,
      boolean hasBootstrapMarkers,
      Assessment assessment) {
    if (systemDescriptor == null) {
      assessment.unknown(
          BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE);
      return;
    }
    String encoded = systemDescriptor.getValue(RECORD_CATEGORIES);
    if (encoded == null || encoded.isBlank()) {
      assessment.unknown(
          BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE);
      return;
    }

    Set<String> actual = new HashSet<>();
    for (String capability : encoded.split(",", -1)) {
      if (capability.isBlank() || !actual.add(capability)) {
        assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
        return;
      }
      if (!KNOWN_CAPABILITIES.contains(capability)) {
        assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
        return;
      }
    }

    Set<String> expected = plan.source().tables().getFirst().recordCategories().stream()
        .map(Enum::name)
        .collect(Collectors.toUnmodifiableSet());
    Set<String> supported = new HashSet<>(expected);
    try {
      supported.addAll(supportedExtendedCategories(binding, systemDescriptor));
    } catch (IllegalArgumentException | IllegalStateException invalidBinding) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      return;
    }

    if (!actual.containsAll(supported)) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISSING);
    } else if (!supported.containsAll(actual) && !unknownCapabilityFormat) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
    }

    compareCapabilityManifest(systemDescriptor, expected, actual, hasBootstrapMarkers,
        assessment);
  }

  private static void compareCapabilityManifest(
      TableDescriptor descriptor,
      Set<String> expectedCategories,
      Set<String> actualCategories,
      boolean hasBootstrapMarkers,
      Assessment assessment) {
    String encoded = descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE);
    if (encoded == null) {
      if (hasBootstrapMarkers) {
        assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE);
      }
      return;
    }

    SchemaCapabilityManifest manifest;
    try {
      manifest = SchemaCapabilityManifest.parse(encoded);
    } catch (IllegalArgumentException invalidManifest) {
      assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE);
      return;
    }

    var compatibility =
        SchemaCapabilityCompatibility.evaluate(
            capabilityIds(expectedCategories),
            capabilityIds(actualCategories),
            manifest,
            CAPABILITY_SUPPORT);
    if (compatibility.malformedEvidence()) {
      assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITIES_UNVERIFIABLE);
    }
    if (!compatibility.missingCapabilities().isEmpty()) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISSING);
    }
    if (!compatibility.mismatchedCapabilities().isEmpty()) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
    }
    if (!compatibility.unknownCapabilities().isEmpty()) {
      assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
    }
    if (!compatibility.readerIncompatibleCapabilities().isEmpty()) {
      assessment.rejectRead(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
    }
    if (!compatibility.writerIncompatibleCapabilities().isEmpty()) {
      assessment.rejectWrite(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
    }
  }

  private static List<String> capabilityIds(Set<String> categories) {
    return categories.stream()
        .map(category -> SYSTEM_RECORD_CAPABILITY_PREFIX + category)
        .sorted()
        .toList();
  }

  private static List<SchemaCapabilityCompatibility.Support> capabilitySupport() {
    return KNOWN_CAPABILITIES.stream()
        .map(category ->
            new SchemaCapabilityCompatibility.Support(
                SYSTEM_RECORD_CAPABILITY_PREFIX + category,
                SYSTEM_RECORD_CAPABILITY_VERSION,
                OptionalInt.of(SYSTEM_RECORD_CAPABILITY_VERSION)))
        .toList();
  }

  private static Set<String> supportedExtendedCategories(
      SystemTableBinding binding, TableDescriptor descriptor) {
    Set<String> supported = new HashSet<>();
    if (binding.supportsAuxiliary(descriptor)) {
      supported.addAll(AUXILIARY_RECORD_CATEGORIES);
    }
    if (binding.supportsLeaseExpiryCheckpoints(descriptor)) {
      supported.addAll(LEASE_EXPIRY_RECORD_CATEGORIES);
    }
    if (binding.supportsEventRevisionIndex(descriptor)) {
      supported.addAll(EVENT_INDEX_RECORD_CATEGORIES);
    }
    if (binding.supportsCompaction(descriptor)) {
      supported.addAll(COMPACTION_RECORD_CATEGORIES);
    }
    if (binding.supportsMaintenanceAlarms(descriptor)) {
      supported.addAll(MAINTENANCE_ALARM_RECORD_CATEGORIES);
    }
    if (supportsRecordCapability(
        descriptor, DEPLOYMENT_BINDING_FORMAT, DEPLOYMENT_BINDING_RECORD_CATEGORIES)) {
      supported.addAll(DEPLOYMENT_BINDING_RECORD_CATEGORIES);
    }
    return supported;
  }

  private static Set<String> knownCapabilities() {
    Set<String> known =
        Arrays.stream(RecordCategory.values())
            .map(Enum::name)
            .collect(Collectors.toCollection(HashSet::new));
    known.addAll(AUXILIARY_RECORD_CATEGORIES);
    known.addAll(LEASE_EXPIRY_RECORD_CATEGORIES);
    known.addAll(EVENT_INDEX_RECORD_CATEGORIES);
    known.addAll(COMPACTION_RECORD_CATEGORIES);
    known.addAll(MAINTENANCE_ALARM_RECORD_CATEGORIES);
    known.addAll(DEPLOYMENT_BINDING_RECORD_CATEGORIES);
    return Set.copyOf(known);
  }

  private static boolean supportsRecordCapability(
      TableDescriptor descriptor, String formatMarker, Set<String> requiredCategories) {
    return "1".equals(descriptor.getValue(formatMarker))
        && containsAllRecordCategories(descriptor, requiredCategories);
  }

  private static boolean containsAllRecordCategories(
      TableDescriptor descriptor, Set<String> requiredCategories) {
    String encoded = descriptor.getValue(RECORD_CATEGORIES);
    if (encoded == null || encoded.isBlank()) {
      return false;
    }
    Set<String> categories = Arrays.stream(encoded.split(",", -1))
        .collect(Collectors.toUnmodifiableSet());
    return categories.containsAll(requiredCategories);
  }

  private static void compareControlState(
      SystemTableBinding binding,
      TableDescriptor systemDescriptor,
      Evidence<ControlSnapshot> controlState,
      Assessment assessment) {
    if (controlState.status() == EvidenceStatus.ABSENT) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CONTROL_STATE_MISSING);
      return;
    }
    if (controlState.status() == EvidenceStatus.UNVERIFIABLE
        || controlState.status() == EvidenceStatus.NOT_READ) {
      assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CONTROL_STATE_UNVERIFIABLE);
      return;
    }
    if (systemDescriptor == null) {
      assessment.unknown(
          BootstrapFormatDescriptorEvaluator.Reason.CONTROL_STATE_UNVERIFIABLE);
      return;
    }

    var state = controlState.value().orElseThrow().state();
    if (!state.profileFingerprint().equals(binding.profileFingerprint())) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CONTROL_PROFILE_MISMATCH);
    }
    try {
      binding.validate(systemDescriptor);
      if (state.supportsAuxiliaryRecords() != binding.supportsAuxiliary(systemDescriptor)
          || state.supportsLeaseBindings() != binding.supportsLeaseBindings(systemDescriptor)
          || state.supportsLeaseExpiryCheckpoints()
              != binding.supportsLeaseExpiryCheckpoints(systemDescriptor)
          || state.supportsEventRevisionIndex()
              != binding.supportsEventRevisionIndex(systemDescriptor)) {
        assessment.reject(
            BootstrapFormatDescriptorEvaluator.Reason.CONTROL_CAPABILITY_MISMATCH);
      }
    } catch (IllegalArgumentException | IllegalStateException invalidBinding) {
      assessment.reject(
          BootstrapFormatDescriptorEvaluator.Reason.CONTROL_CAPABILITY_MISMATCH);
    }
  }

  private static boolean compareCapabilityFormats(
      SystemTableBinding binding,
      TableDescriptor descriptor,
      Map<TableName, TableDescriptor> descriptors,
      Assessment assessment) {
    for (Map.Entry<TableName, TableDescriptor> entry : descriptors.entrySet()) {
      if (!binding.table().equals(entry.getKey())
          && entry.getValue() != null
          && hasCapabilityFormatMarker(entry.getValue())) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      }
    }

    if (descriptor == null) {
      return false;
    }

    boolean unknownFormat = false;
    try {
      String auxiliaryFormat = descriptor.getValue(AUXILIARY_FORMAT);
      if (auxiliaryFormat == null
          && binding.supportsAuxiliary(
              withCapabilityFormat(descriptor, AUXILIARY_FORMAT, "1"))) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      } else if (auxiliaryFormat != null) {
        switch (auxiliaryFormat) {
          case "1" -> requireCapability(binding.supportsAuxiliary(descriptor), assessment);
          case "2" -> requireCapability(binding.supportsLeaseBindings(descriptor), assessment);
          case "3" ->
              requireCapability(binding.supportsLeaseExpiryCheckpoints(descriptor), assessment);
          default -> {
            assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
            unknownFormat = true;
          }
        }
      }

      String eventIndexFormat = descriptor.getValue(EVENT_INDEX_FORMAT);
      if (eventIndexFormat == null
          && binding.supportsEventRevisionIndex(
              withCapabilityFormat(descriptor, EVENT_INDEX_FORMAT, "1"))) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      } else if (eventIndexFormat != null) {
        if ("1".equals(eventIndexFormat)) {
          requireCapability(binding.supportsEventRevisionIndex(descriptor), assessment);
        } else {
          assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
          unknownFormat = true;
        }
      }

      String compactionFormat = descriptor.getValue(COMPACTION_FORMAT);
      if (compactionFormat == null
          && binding.supportsCompaction(
              withCapabilityFormat(descriptor, COMPACTION_FORMAT, "1"))) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      } else if (compactionFormat != null) {
        if ("1".equals(compactionFormat)) {
          requireCapability(binding.supportsCompaction(descriptor), assessment);
        } else {
          assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
          unknownFormat = true;
        }
      }

      String maintenanceAlarmFormat = descriptor.getValue(MAINTENANCE_ALARM_FORMAT);
      if (maintenanceAlarmFormat == null
          && binding.supportsMaintenanceAlarms(
              withCapabilityFormat(descriptor, MAINTENANCE_ALARM_FORMAT, "1"))) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      } else if (maintenanceAlarmFormat != null) {
        if ("1".equals(maintenanceAlarmFormat)) {
          requireCapability(binding.supportsMaintenanceAlarms(descriptor), assessment);
        } else {
          assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
          unknownFormat = true;
        }
      }

      String deploymentBindingFormat = descriptor.getValue(DEPLOYMENT_BINDING_FORMAT);
      if (deploymentBindingFormat == null
          && supportsRecordCapability(
              withCapabilityFormat(descriptor, DEPLOYMENT_BINDING_FORMAT, "1"),
              DEPLOYMENT_BINDING_FORMAT,
              DEPLOYMENT_BINDING_RECORD_CATEGORIES)) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
      } else if (deploymentBindingFormat != null) {
        if ("1".equals(deploymentBindingFormat)) {
          requireCapability(
              supportsRecordCapability(
                  descriptor,
                  DEPLOYMENT_BINDING_FORMAT,
                  DEPLOYMENT_BINDING_RECORD_CATEGORIES),
              assessment);
        } else {
          assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN);
          unknownFormat = true;
        }
      }
    } catch (IllegalArgumentException | IllegalStateException invalidBinding) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
    }
    return unknownFormat;
  }

  private static boolean hasCapabilityFormatMarker(TableDescriptor descriptor) {
    return CAPABILITY_FORMAT_MARKERS.stream()
        .anyMatch(marker -> descriptor.getValue(marker) != null);
  }

  private static TableDescriptor withCapabilityFormat(
      TableDescriptor descriptor, String marker, String format) {
    return TableDescriptorBuilder.newBuilder(descriptor).setValue(marker, format).build();
  }

  private static void requireCapability(boolean supported, Assessment assessment) {
    if (!supported) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH);
    }
  }

  private static void compareRegistryOperation(
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target,
      Evidence<BootstrapRegistryRecord> registryOperation,
      Assessment assessment) {
    if (registryOperation.status() == EvidenceStatus.ABSENT) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISSING);
      return;
    }
    if (registryOperation.status() != EvidenceStatus.PRESENT) {
      assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_RECORD_UNVERIFIABLE);
      return;
    }
    BootstrapRegistryRecord operation = registryOperation.value().orElseThrow();
    if (!operation.targetBinding().equals(target)
        || !operation.plan().equals(BootstrapPlanReference.from(bootstrapPlan))) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISMATCH);
    }
    if (operation.phase() != BootstrapRegistryPhase.TABLES_CREATED) {
      assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_PHASE_UNREADY);
    }
  }

  private static void compareBootstrapMarkers(
      M3TableGroupPlan tableGroupPlan,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target,
      Map<TableName, TableDescriptor> descriptors,
      Evidence<BootstrapRegistryRecord> registryOperation,
      Assessment assessment) {
    for (var table : plannedTableNames(tableGroupPlan)) {
      TableDescriptor descriptor = descriptors.get(table);
      if (descriptor == null) {
        assessment.unknown(
            BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE);
        continue;
      }
      String formatVersion = descriptor.getValue(BootstrapDescriptorAttributes.FORMAT_VERSION);
      String profileId = descriptor.getValue(BootstrapDescriptorAttributes.TARGET_PROFILE_ID);
      String generation = descriptor.getValue(BootstrapDescriptorAttributes.GENERATION);
      String planDigest = descriptor.getValue(BootstrapDescriptorAttributes.PLAN_DIGEST);
      String operationId = descriptor.getValue(BootstrapDescriptorAttributes.OPERATION_ID);
      if (isBlank(formatVersion) || isBlank(profileId) || isBlank(generation)
          || isBlank(planDigest) || isBlank(operationId)) {
        assessment.unknown(
            BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE);
        continue;
      }
      if (!BootstrapDescriptorAttributes.CURRENT_FORMAT_VERSION.equals(formatVersion)) {
        assessment.unknown(BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_FORMAT_UNKNOWN);
        continue;
      }
      if (!target.targetProfileId().equals(profileId)) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_PROFILE_MISMATCH);
      }
      try {
        if (Long.parseLong(generation) != target.generation()) {
          assessment.reject(
              BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_GENERATION_MISMATCH);
        }
      } catch (NumberFormatException invalidGeneration) {
        assessment.unknown(
            BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_DESCRIPTOR_UNVERIFIABLE);
      }
      if (!bootstrapPlan.digest().equals(planDigest)) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_PLAN_MISMATCH);
      }
      if (registryOperation.status() == EvidenceStatus.ABSENT) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_OPERATION_MISSING);
      } else if (registryOperation.status() == EvidenceStatus.PRESENT
          && !registryOperation.value().orElseThrow().operationId().equals(operationId)) {
        assessment.reject(BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_OPERATION_MISMATCH);
      }
    }
  }

  private static List<TableName> plannedTableNames(M3TableGroupPlan plan) {
    return plan.source().tables().stream()
        .map(table -> TableName.valueOf(plan.source().namespace(), table.tableName()))
        .sorted()
        .toList();
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  record Evaluation(
      BootstrapFormatDescriptorEvaluator.Compatibility readCompatibility,
      BootstrapFormatDescriptorEvaluator.Compatibility writeCompatibility,
      List<BootstrapFormatDescriptorEvaluator.Reason> reasons) {
    Evaluation {
      Objects.requireNonNull(readCompatibility, "readCompatibility");
      Objects.requireNonNull(writeCompatibility, "writeCompatibility");
      reasons = List.copyOf(reasons);
    }
  }

  enum EvidenceStatus {
    PRESENT,
    ABSENT,
    UNVERIFIABLE,
    NOT_READ
  }

  record Evidence<T>(EvidenceStatus status, Optional<T> value) {
    Evidence {
      Objects.requireNonNull(status, "status");
      Objects.requireNonNull(value, "value");
      if ((status == EvidenceStatus.PRESENT) != value.isPresent()) {
        throw new IllegalArgumentException("evidence status and value do not agree");
      }
    }

    static <T> Evidence<T> present(T value) {
      return new Evidence<>(EvidenceStatus.PRESENT, Optional.of(Objects.requireNonNull(value)));
    }

    static <T> Evidence<T> absent() {
      return new Evidence<>(EvidenceStatus.ABSENT, Optional.empty());
    }

    static <T> Evidence<T> unverifiable() {
      return new Evidence<>(EvidenceStatus.UNVERIFIABLE, Optional.empty());
    }

    static <T> Evidence<T> notRead() {
      return new Evidence<>(EvidenceStatus.NOT_READ, Optional.empty());
    }
  }

  private static final class Assessment {
    private BootstrapFormatDescriptorEvaluator.Compatibility read;
    private BootstrapFormatDescriptorEvaluator.Compatibility write;
    private final EnumSet<BootstrapFormatDescriptorEvaluator.Reason> reasons =
        EnumSet.noneOf(BootstrapFormatDescriptorEvaluator.Reason.class);

    private Assessment(BootstrapFormatDescriptorEvaluator.Evaluation physical) {
      read = physical.readCompatibility();
      write = physical.writeCompatibility();
      reasons.addAll(physical.reasons());
    }

    private void reject(BootstrapFormatDescriptorEvaluator.Reason reason) {
      reasons.add(reason);
      read = BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE;
      write = BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE;
    }

    private void rejectWrite(BootstrapFormatDescriptorEvaluator.Reason reason) {
      reasons.add(reason);
      write = BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE;
    }

    private void rejectRead(BootstrapFormatDescriptorEvaluator.Reason reason) {
      reasons.add(reason);
      read = BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE;
    }

    private void unknown(BootstrapFormatDescriptorEvaluator.Reason reason) {
      reasons.add(reason);
      if (read != BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE) {
        read = BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN;
      }
      if (write != BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE) {
        write = BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN;
      }
    }

    private Evaluation result() {
      return new Evaluation(read, write, List.copyOf(reasons));
    }
  }
}
