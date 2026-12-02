package io.etcdhbase.admin;

import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryKey;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryReadOnlyReader;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;

/**
 * Collects target descriptors and applicable registry/control evidence through read-only paths.
 * The result reports format compatibility only; it is not an ACTIVE or runtime write grant.
 */
final class HBaseBootstrapTableGroupAdmissionReader {
  private static final byte[] CONTROL_STATE_QUALIFIER = Bytes.toBytes("s");

  private final Admin targetDescriptorAndPermissionReader;
  private final Admin registryDescriptorAndPermissionReader;
  private final Connection targetReadOnlyConnection;
  private final HBaseBootstrapRegistryReadOnlyReader registryReader;

  HBaseBootstrapTableGroupAdmissionReader(
      Admin targetDescriptorAndPermissionReader,
      Admin registryDescriptorAndPermissionReader,
      Connection targetReadOnlyConnection,
      HBaseBootstrapRegistryReadOnlyReader registryReader) {
    this.targetDescriptorAndPermissionReader =
        Objects.requireNonNull(
            targetDescriptorAndPermissionReader, "targetDescriptorAndPermissionReader");
    this.registryDescriptorAndPermissionReader =
        Objects.requireNonNull(
            registryDescriptorAndPermissionReader, "registryDescriptorAndPermissionReader");
    this.targetReadOnlyConnection =
        Objects.requireNonNull(targetReadOnlyConnection, "targetReadOnlyConnection");
    this.registryReader = Objects.requireNonNull(registryReader, "registryReader");
  }

  ReadOnlyResult read(
      M3TableGroupPlan tableGroupPlan,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target)
      throws IOException {
    Objects.requireNonNull(tableGroupPlan, "tableGroupPlan");
    Objects.requireNonNull(bootstrapPlan, "bootstrapPlan");
    Objects.requireNonNull(target, "target");

    Map<TableName, TableDescriptor> descriptors = readDescriptors(tableGroupPlan);
    Optional<String> backendClusterId =
        Optional.ofNullable(targetDescriptorAndPermissionReader.getClusterMetrics().getClusterId());
    // Descriptor markers establish whether a bootstrap registry row applies to this table group.
    boolean hasBootstrapMarkers =
        BootstrapTableGroupCompatibilityEvaluator.hasBootstrapMarkers(tableGroupPlan, descriptors);
    HBaseBootstrapRegistryReadOnlyReader.ReadResult registryRead =
        hasBootstrapMarkers
            ? registryReader.read(
                registryDescriptorAndPermissionReader, BootstrapRegistryKey.forTarget(target))
            : new HBaseBootstrapRegistryReadOnlyReader.ReadResult(
                HBaseBootstrapRegistryReadOnlyReader.Status.NOT_READ, Optional.empty());
    BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registryEvidence =
        registryEvidence(registryRead);
    boolean registryConfirmsBootstrap =
        registryRead.status() == HBaseBootstrapRegistryReadOnlyReader.Status.PRESENT;
    // A marked group without a readable registry operation cannot pass, so control I/O can stop.
    BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> controlEvidence =
        hasBootstrapMarkers && !registryConfirmsBootstrap
            ? BootstrapTableGroupCompatibilityEvaluator.Evidence.notRead()
            : readControlState(tableGroupPlan.system(), descriptors);
    var compatibility =
        BootstrapTableGroupCompatibilityEvaluator.evaluate(
            tableGroupPlan,
            bootstrapPlan,
            target,
            backendClusterId,
            descriptors,
            registryEvidence,
            controlEvidence);
    return new ReadOnlyResult(
        compatibility,
        backendClusterId,
        descriptors,
        registryRead,
        controlEvidence);
  }

  private Map<TableName, TableDescriptor> readDescriptors(M3TableGroupPlan plan)
      throws IOException {
    Map<TableName, TableDescriptor> descriptors = new LinkedHashMap<>();
    for (var table : plan.source().tables()) {
      TableName tableName = TableName.valueOf(plan.source().namespace(), table.tableName());
      if (!targetDescriptorAndPermissionReader.tableExists(tableName)) {
        continue;
      }
      TableDescriptor descriptor = targetDescriptorAndPermissionReader.getDescriptor(tableName);
      byte[] allowedFamily =
          plan.system().table().equals(tableName) ? plan.system().family() : null;
      byte[] allowedQualifier =
          plan.system().table().equals(tableName) ? CONTROL_STATE_QUALIFIER : null;
      BootstrapReadOnlyPermissionVerifier.requireReadOnlyScope(
          targetDescriptorAndPermissionReader,
          targetReadOnlyConnection,
          tableName,
          allowedFamily,
          allowedQualifier);
      descriptors.put(tableName, descriptor);
    }
    return Map.copyOf(descriptors);
  }

  private BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> readControlState(
      SystemTableBinding binding, Map<TableName, TableDescriptor> descriptors) throws IOException {
    if (!descriptors.containsKey(binding.table())) {
      return BootstrapTableGroupCompatibilityEvaluator.Evidence.absent();
    }

    Get get =
        new Get(binding.controlRow())
            .addColumn(binding.family(), CONTROL_STATE_QUALIFIER)
            .setConsistency(Consistency.STRONG);
    try (Table table = targetReadOnlyConnection.getTable(binding.table())) {
      Result row = table.get(get);
      if (row.isEmpty()) {
        return BootstrapTableGroupCompatibilityEvaluator.Evidence.absent();
      }
      var cells = row.rawCells();
      if (cells == null
          || cells.length != 1
          || !Bytes.equals(binding.family(), CellUtil.cloneFamily(cells[0]))
          || !Bytes.equals(CONTROL_STATE_QUALIFIER, CellUtil.cloneQualifier(cells[0]))) {
        return BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable();
      }
      byte[] encoded = row.getValue(binding.family(), CONTROL_STATE_QUALIFIER);
      if (encoded == null || encoded.length == 0) {
        return BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable();
      }
      try {
        ControlSnapshot snapshot =
            new ControlSnapshot(CommitControlMessages.decode(encoded), encoded);
        return BootstrapTableGroupCompatibilityEvaluator.Evidence.present(snapshot);
      } catch (IllegalArgumentException | IllegalStateException invalidState) {
        return BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable();
      }
    }
  }

  private static BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord>
      registryEvidence(HBaseBootstrapRegistryReadOnlyReader.ReadResult result) {
    return switch (result.status()) {
      case PRESENT ->
          BootstrapTableGroupCompatibilityEvaluator.Evidence.present(
              result.operation().orElseThrow());
      case ABSENT -> BootstrapTableGroupCompatibilityEvaluator.Evidence.absent();
      case UNVERIFIABLE -> BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable();
      case NOT_READ -> BootstrapTableGroupCompatibilityEvaluator.Evidence.notRead();
    };
  }

  record ReadOnlyResult(
      BootstrapTableGroupCompatibilityEvaluator.Evaluation compatibility,
      Optional<String> backendClusterId,
      Map<TableName, TableDescriptor> descriptors,
      HBaseBootstrapRegistryReadOnlyReader.ReadResult registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control) {
    ReadOnlyResult {
      Objects.requireNonNull(compatibility, "compatibility");
      Objects.requireNonNull(backendClusterId, "backendClusterId");
      descriptors = Map.copyOf(descriptors);
      Objects.requireNonNull(registry, "registry");
      Objects.requireNonNull(control, "control");
    }
  }
}
