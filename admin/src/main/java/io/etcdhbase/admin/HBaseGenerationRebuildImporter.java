package io.etcdhbase.admin;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.GenerationRebuildProgress;
import io.etcdhbase.core.maintenance.GenerationRebuildProgressStore;
import io.etcdhbase.core.maintenance.RestoreRoot;
import io.etcdhbase.hbase.storage.HBaseStorageTableImporter;
import io.etcdhbase.hbase.storage.HBaseSystemTableImporter;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;

/**
 * Bounded J53.4 import and readback orchestration for a caller-supplied isolated source cut.
 * The caller must keep source writers fenced and own the target exclusively. This class does not
 * authenticate the source cut, fence writers, coordinate concurrent importer processes, or switch
 * the active generation binding.
 */
public final class HBaseGenerationRebuildImporter {
  private static final byte[] DESCRIPTOR_DIGEST_DOMAIN = {'E', 'H', 'J', '5', '3', 'D', 1};

  /** One logical storage-table mapping and its old/new physical bindings. */
  public record StorageTablePair(String tableId, StorageTableBinding source,
      StorageTableBinding target) {
    public StorageTablePair {
      Objects.requireNonNull(tableId, "tableId");
      Objects.requireNonNull(source, "source");
      Objects.requireNonNull(target, "target");
    }
  }

  private record ResolvedTable(GenerationRebuildPlan.TableMapping mapping,
      StorageTableBinding source, StorageTableBinding target,
      TableDescriptor sourceDescriptor, TableDescriptor targetDescriptor) {}

  private record DescriptorSnapshot(List<ResolvedTable> storageTables,
      TableDescriptor sourceSystemDescriptor, TableDescriptor targetSystemDescriptor) {}

  private record DescriptorPair(TableDescriptor source, TableDescriptor target,
      PlannedHBaseTable plannedSource, PlannedHBaseTable plannedTarget) {}

  private record SystemDescriptors(TableDescriptor source, TableDescriptor target) {}

  private static final class DescriptorDigests {
    private final List<DescriptorPair> pairs = new ArrayList<>();

    private void add(TableDescriptor source, TableDescriptor target,
        PlannedHBaseTable plannedSource, PlannedHBaseTable plannedTarget) {
      pairs.add(new DescriptorPair(source, target, plannedSource, plannedTarget));
    }

    private void verify(GenerationRebuildPlan plan, boolean usePlannedDescriptors) {
      List<TableDescriptor> source = pairs.stream().map(pair -> usePlannedDescriptors
          ? pair.plannedSource().descriptor() : pair.source()).toList();
      List<TableDescriptor> target = pairs.stream().map(pair -> usePlannedDescriptors
          ? pair.plannedTarget().descriptor() : pair.target()).toList();
      ByteKey expectedSource = plan.source().descriptorDigest();
      ByteKey expectedTarget = plan.target().descriptorDigest();
      if (descriptorDigest(source).equals(expectedSource)
          && descriptorDigest(target).equals(expectedTarget)) return;
      String message = usePlannedDescriptors
          ? "planned HBase descriptors differ from the generation rebuild plan"
          : "actual HBase descriptors differ from the generation rebuild plan";
      throw new IllegalArgumentException(message);
    }
  }

  private record DescriptorExpectations(Map<TableName, PlannedHBaseTable> sourceTables,
      Map<TableName, PlannedHBaseTable> targetTables) {
    private DescriptorExpectations {
      sourceTables = Map.copyOf(sourceTables);
      targetTables = Map.copyOf(targetTables);
    }
  }

  private record ImportContext(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      List<GenerationRebuildPlan.TableMapping> mappings, List<StorageTablePair> orderedPairs,
      SystemTableBinding sourceSystem, SystemTableBinding targetSystem,
      DescriptorExpectations descriptorExpectations, DescriptorSnapshot descriptors,
      Optional<ByteKey> expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator) {}

  private record ImportedStreams(GenerationRebuildProgress progress,
      List<RestoreRoot.TableProof> tableProofs, RestoreRoot.SystemTableProof systemProof) {}

  private final AsyncConnection connection;
  private final GenerationRebuildProgressStore progressStore;
  private final HBaseStorageTableImporter.Limits limits;

  public HBaseGenerationRebuildImporter(AsyncConnection connection,
      GenerationRebuildProgressStore progressStore, HBaseStorageTableImporter.Limits limits) {
    this.connection = Objects.requireNonNull(connection, "connection");
    this.progressStore = Objects.requireNonNull(progressStore, "progressStore");
    this.limits = Objects.requireNonNull(limits, "limits");
  }

  /**
   * Imports every planned storage and retained system stream, persists the immutable restore root,
   * then strongly re-reads the root and all imported tables before recording TARGET_VERIFIED.
   */
  public RestoreRoot importAndVerify(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      List<StorageTablePair> storagePairs, SystemTableBinding sourceSystem,
      SystemTableBinding targetSystem) throws IOException {
    return importAndVerify(plan, sourceCut, storagePairs, sourceSystem, targetSystem, null,
        Optional.empty(), Optional.empty());
  }

  /** Applies a J57 caller's exact descriptor plan to live HBase descriptor readback. */
  RestoreRoot importAndVerifyPlanned(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      List<StorageTablePair> storagePairs, SystemTableBinding sourceSystem,
      SystemTableBinding targetSystem, Map<TableName, PlannedHBaseTable> plannedSourceTables,
      Map<TableName, PlannedHBaseTable> plannedTargetTables,
      ByteKey expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator)
      throws IOException {
    Objects.requireNonNull(plannedSourceTables, "plannedSourceTables");
    Objects.requireNonNull(plannedTargetTables, "plannedTargetTables");
    Objects.requireNonNull(expectedRestoreControlState, "expectedRestoreControlState");
    return importAndVerify(plan, sourceCut, storagePairs, sourceSystem, targetSystem,
        new DescriptorExpectations(plannedSourceTables, plannedTargetTables),
        Optional.of(expectedRestoreControlState), restoredPinValidator);
  }

  /**
   * Verifies an already restored target without changing progress, rows, or descriptors. The
   * durable receipts must already reach TARGET_VERIFIED; this is an operator read-only check,
   * not a way to finish or resume an incomplete restore. Fresh target pin rows are checked by the
   * supplied validator.
   */
  RestoreRoot verifyImportedPlanned(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      List<StorageTablePair> storagePairs, SystemTableBinding sourceSystem,
      SystemTableBinding targetSystem, Map<TableName, PlannedHBaseTable> plannedSourceTables,
      Map<TableName, PlannedHBaseTable> plannedTargetTables,
      ByteKey expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator)
      throws IOException {
    Objects.requireNonNull(plannedSourceTables, "plannedSourceTables");
    Objects.requireNonNull(plannedTargetTables, "plannedTargetTables");
    Objects.requireNonNull(expectedRestoreControlState, "expectedRestoreControlState");
    Objects.requireNonNull(restoredPinValidator, "restoredPinValidator");
    ImportContext context = prepareImportContext(plan, sourceCut, storagePairs, sourceSystem,
        targetSystem, new DescriptorExpectations(plannedSourceTables, plannedTargetTables),
        Optional.of(expectedRestoreControlState), restoredPinValidator);
    GenerationRebuildProgress progress = progressStore.load(plan, sourceCut)
        .orElseThrow(() -> new IOException("verified restore progress is missing"));
    if (!progress.isBoundTo(plan, sourceCut)
        || progress.completedStage().orElse(null)
            != GenerationRebuildProgress.Stage.TARGET_VERIFIED) {
      throw new IOException("restore progress has not reached TARGET_VERIFIED");
    }
    RestoreRoot root = progressStore.loadRoot(plan, sourceCut)
        .orElseThrow(() -> new IOException("verified restore root is missing"));
    root.verify(plan, sourceCut);
    if (!progress.targetVerified(root).sameState(progress)) {
      throw new IOException("restore progress receipts do not match the durable restore root");
    }
    requireImportedProofsMatchRoot(context, root);
    readAndValidateDescriptors(plan, context.mappings(), context.orderedPairs(),
        context.sourceSystem(), context.targetSystem(), context.descriptorExpectations());
    return root;
  }

  private RestoreRoot importAndVerify(GenerationRebuildPlan plan, RestoreRoot.SourceCut sourceCut,
      List<StorageTablePair> storagePairs, SystemTableBinding sourceSystem,
      SystemTableBinding targetSystem, DescriptorExpectations descriptorExpectations,
      Optional<ByteKey> expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator)
      throws IOException {
    ImportContext context = prepareImportContext(plan, sourceCut, storagePairs,
        sourceSystem, targetSystem, descriptorExpectations, expectedRestoreControlState,
        restoredPinValidator);
    GenerationRebuildProgress progress = loadOrStartImport(context);
    RestoreRoot root;
    if (progress.completedStage().orElse(null) == GenerationRebuildProgress.Stage.IMPORT_STARTED) {
      Optional<RestoreRoot> existing = progressStore.loadRoot(plan, sourceCut);
      if (existing.isPresent()) {
        root = existing.orElseThrow();
        root.verify(plan, sourceCut);
        requireImportedProofsMatchRoot(context, root);
        readAndValidateDescriptors(plan, context.mappings(), context.orderedPairs(),
            context.sourceSystem(), context.targetSystem(), context.descriptorExpectations());
        advance(progress, progress.dataImported(root), plan, sourceCut);
      } else {
        ImportedStreams imported = importStreams(context, progress);
        root = persistRestoreRoot(context, imported);
      }
    } else {
      root = loadRootForResume(context, progress);
    }
    return verifyReadbackAndConfirm(context, root);
  }

  private ImportContext prepareImportContext(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut, List<StorageTablePair> storagePairs,
      SystemTableBinding sourceSystem, SystemTableBinding targetSystem,
      DescriptorExpectations descriptorExpectations,
      Optional<ByteKey> expectedRestoreControlState,
      Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> restoredPinValidator)
      throws IOException {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(sourceCut, "sourceCut");
    Objects.requireNonNull(storagePairs, "storagePairs");
    Objects.requireNonNull(sourceSystem, "sourceSystem");
    Objects.requireNonNull(targetSystem, "targetSystem");
    Objects.requireNonNull(expectedRestoreControlState, "expectedRestoreControlState");
    Objects.requireNonNull(restoredPinValidator, "restoredPinValidator");
    if (sourceCut.clusterId() != plan.source().clusterId()) {
      throw new IllegalArgumentException("source cut belongs to another source cluster");
    }
    validateSystemBindings(plan, sourceSystem, targetSystem);
    List<GenerationRebuildPlan.TableMapping> mappings = plan.tableMappings();
    List<StorageTablePair> orderedPairs = orderPairs(mappings, storagePairs);

    DescriptorSnapshot descriptors = readAndValidateDescriptors(plan, mappings, orderedPairs,
        sourceSystem, targetSystem, descriptorExpectations);
    // This strong read happens before progress creation or any write to the target generation.
    HBaseSystemTableImporter.validateSourceIdentity(connection, sourceSystem,
        plan.source().clusterId(), limits.operationTimeout());
    return new ImportContext(plan, sourceCut, mappings, orderedPairs, sourceSystem,
        targetSystem, descriptorExpectations, descriptors, expectedRestoreControlState,
        restoredPinValidator);
  }

  private GenerationRebuildProgress loadOrStartImport(ImportContext context) throws IOException {
    GenerationRebuildPlan plan = context.plan();
    RestoreRoot.SourceCut sourceCut = context.sourceCut();
    Optional<GenerationRebuildProgress> loaded = progressStore.load(plan, sourceCut);
    GenerationRebuildProgress progress;
    boolean targetEmptyChecked = false;
    if (loaded.isEmpty()) {
      requireAllTargetsRawEmpty(context);
      targetEmptyChecked = true;
      GenerationRebuildProgress initial = GenerationRebuildProgress.begin(plan, sourceCut);
      if (!progressStore.createIfAbsent(initial)) {
        throw new IOException("generation rebuild operation ID is already bound to other progress");
      }
      progress = progressStore.load(plan, sourceCut)
          .orElseThrow(() -> new IOException("initial generation rebuild progress is not durable"));
      if (!progress.sameState(initial)) {
        throw new IOException("initial generation rebuild progress differs after strong readback");
      }
    } else {
      progress = loaded.orElseThrow();
    }

    GenerationRebuildProgress.Stage stage = progress.completedStage().orElse(null);
    if (stage == null) {
      if (!targetEmptyChecked) requireAllTargetsRawEmpty(context);
      progress = advance(progress, progress.targetValidatedEmpty(), plan, sourceCut);
      targetEmptyChecked = true;
      stage = progress.completedStage().orElseThrow();
    }
    if (stage == GenerationRebuildProgress.Stage.TARGET_VALIDATED_EMPTY) {
      if (!targetEmptyChecked) requireAllTargetsRawEmpty(context);
      progress = advance(progress, progress.importStarted(), plan, sourceCut);
    }
    return progress;
  }

  private ImportedStreams importStreams(ImportContext context,
      GenerationRebuildProgress progress) throws IOException {
    List<RestoreRoot.TableProof> tableProofs = new ArrayList<>(context.orderedPairs().size());
    for (int index = 0; index < context.orderedPairs().size(); index++) {
      StorageTablePair pair = context.orderedPairs().get(index);
      ResolvedTable resolved = context.descriptors().storageTables().get(index);
      HBaseStorageTableImporter.ResumableImport imported =
          HBaseStorageTableImporter.importTableResumable(connection, resolved.mapping(),
              pair.source(), pair.target(), resolved.sourceDescriptor(),
              resolved.targetDescriptor(), limits, progress, progressStore);
      progress = imported.progress();
      tableProofs.add(imported.proof());
    }

    HBaseSystemTableImporter.ResumableImport systemImport =
        HBaseSystemTableImporter.importTableResumable(connection,
            context.plan().systemTableMapping(), context.sourceSystem(), context.targetSystem(),
            context.descriptors().sourceSystemDescriptor(),
            context.descriptors().targetSystemDescriptor(), limits, progress, progressStore);
    progress = progressStore.load(context.plan(), context.sourceCut())
        .orElseThrow(() -> new IOException("generation rebuild progress disappeared after import"));
    if (progress.completedStage().orElse(null) != GenerationRebuildProgress.Stage.IMPORT_STARTED) {
      throw new IOException("generation rebuild progress advanced outside this importer");
    }
    return new ImportedStreams(progress, List.copyOf(tableProofs), systemImport.proof());
  }

  private RestoreRoot persistRestoreRoot(ImportContext context,
      ImportedStreams imported) throws IOException {
    readAndValidateDescriptors(context.plan(), context.mappings(), context.orderedPairs(),
        context.sourceSystem(), context.targetSystem(), context.descriptorExpectations());
    RestoreRoot candidate = RestoreRoot.create(context.plan(), context.sourceCut(),
        imported.tableProofs(), imported.systemProof(), imported.progress().pageCheckpoints());
    if (!progressStore.createRootIfAbsent(context.plan(), context.sourceCut(), candidate)) {
      throw new IOException("another restore root already owns this generation rebuild operation");
    }
    RestoreRoot root = progressStore.loadRoot(context.plan(), context.sourceCut())
        .orElseThrow(() -> new IOException("restore root is not durable after creation"));
    if (!Arrays.equals(candidate.encode(), root.encode())) {
      throw new IOException("restore root differs from the imported closure proof");
    }
    GenerationRebuildProgress progress = progressStore.load(context.plan(), context.sourceCut())
        .orElseThrow(() -> new IOException("generation rebuild progress disappeared after root creation"));
    GenerationRebuildProgress.Stage stage = progress.completedStage().orElse(null);
    if (stage == GenerationRebuildProgress.Stage.IMPORT_STARTED) {
      advance(progress, progress.dataImported(root), context.plan(), context.sourceCut());
    } else if (stage != GenerationRebuildProgress.Stage.DATA_IMPORTED
        && stage != GenerationRebuildProgress.Stage.TARGET_VERIFIED) {
      throw new IOException("generation rebuild progress has an unexpected stage after root creation");
    }
    return root;
  }

  private RestoreRoot loadRootForResume(ImportContext context,
      GenerationRebuildProgress progress) throws IOException {
    GenerationRebuildProgress.Stage stage = progress.completedStage().orElse(null);
    if (stage != GenerationRebuildProgress.Stage.DATA_IMPORTED
        && stage != GenerationRebuildProgress.Stage.TARGET_VERIFIED) {
      throw new IOException("generation rebuild progress has an unsupported stage");
    }
    return progressStore.loadRoot(context.plan(), context.sourceCut())
        .orElseThrow(() -> new IOException("completed import stage has no durable restore root"));
  }

  private RestoreRoot verifyReadbackAndConfirm(ImportContext context, RestoreRoot root)
      throws IOException {
    root.verify(context.plan(), context.sourceCut());
    requireImportedProofsMatchRoot(context, root);
    // Re-read descriptor state after the content scans and before publishing verification.
    readAndValidateDescriptors(context.plan(), context.mappings(), context.orderedPairs(),
        context.sourceSystem(), context.targetSystem(), context.descriptorExpectations());

    GenerationRebuildProgress progress = progressStore.load(context.plan(), context.sourceCut())
        .orElseThrow(() -> new IOException("generation rebuild progress disappeared after readback"));
    GenerationRebuildProgress.Stage stage = progress.completedStage().orElse(null);
    if (stage == GenerationRebuildProgress.Stage.DATA_IMPORTED) {
      advance(progress, progress.targetVerified(root), context.plan(), context.sourceCut());
    } else if (stage == GenerationRebuildProgress.Stage.TARGET_VERIFIED) {
      // Recheck both durable root receipts when resuming an already verified operation.
      progress = progress.targetVerified(root);
    } else {
      throw new IOException("generation rebuild progress is not ready for target verification");
    }
    RestoreRoot durableRoot = progressStore.loadRoot(context.plan(), context.sourceCut())
        .orElseThrow(() -> new IOException("verified generation rebuild has no durable restore root"));
    if (!Arrays.equals(root.encode(), durableRoot.encode())) {
      throw new IOException("durable restore root changed after target verification");
    }
    return durableRoot;
  }

  /**
   * Computes the version-1 digest for an unordered set of HBase table descriptors. Each descriptor
   * uses HBase's canonical protobuf representation, and tables are sorted by their raw name bytes.
   */
  public static ByteKey descriptorDigest(List<TableDescriptor> descriptors) {
    Objects.requireNonNull(descriptors, "descriptors");
    if (descriptors.isEmpty()) throw new IllegalArgumentException("descriptor set must not be empty");
    List<TableDescriptor> ordered = descriptors.stream()
        .map(descriptor -> Objects.requireNonNull(descriptor, "descriptor"))
        .sorted((left, right) -> Arrays.compareUnsigned(left.getTableName().getName(),
            right.getTableName().getName()))
        .toList();
    try {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (DataOutputStream output = new DataOutputStream(bytes)) {
        output.write(DESCRIPTOR_DIGEST_DOMAIN);
        output.writeInt(ordered.size());
        byte[] previousName = null;
        for (TableDescriptor descriptor : ordered) {
          byte[] tableName = descriptor.getTableName().getName();
          if (previousName != null && Arrays.equals(previousName, tableName)) {
            throw new IllegalArgumentException("descriptor set contains a duplicate table name");
          }
          writeBytes(output, tableName);
          writeBytes(output, TableDescriptorBuilder.toByteArray(descriptor));
          previousName = tableName;
        }
      }
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
    } catch (IOException | NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("cannot encode HBase descriptor digest", impossible);
    }
  }

  private static void validateSystemBindings(GenerationRebuildPlan plan,
      SystemTableBinding sourceSystem, SystemTableBinding targetSystem) {
    if (!sourceSystem.tableGroupId().equals(targetSystem.tableGroupId())
        || !ByteKey.copyOf(sourceSystem.tableGroupId().getBytes(StandardCharsets.UTF_8))
            .equals(plan.tableGroupIdentity())
        || !sourceSystem.profileFingerprint().equals(plan.source().profileFingerprint())
        || !targetSystem.profileFingerprint().equals(plan.target().profileFingerprint())
        || !sourceSystem.profileFingerprint().equals(
            plan.systemTableMapping().sourceBindingFingerprint())
        || !targetSystem.profileFingerprint().equals(
            plan.systemTableMapping().targetBindingFingerprint())) {
      throw new IllegalArgumentException("system bindings differ from the generation rebuild plan");
    }
  }

  private List<StorageTablePair> orderPairs(List<GenerationRebuildPlan.TableMapping> mappings,
      List<StorageTablePair> storagePairs) {
    Map<String, StorageTablePair> supplied = new HashMap<>();
    for (StorageTablePair pair : storagePairs) {
      Objects.requireNonNull(pair, "storagePair");
      if (supplied.putIfAbsent(pair.tableId(), pair) != null) {
        throw new IllegalArgumentException("duplicate storage table pair: " + pair.tableId());
      }
    }
    List<StorageTablePair> ordered = new ArrayList<>(mappings.size());
    for (GenerationRebuildPlan.TableMapping mapping : mappings) {
      StorageTablePair pair = supplied.remove(mapping.tableId());
      if (pair == null) {
        throw new IllegalArgumentException("missing storage table pair: " + mapping.tableId());
      }
      ordered.add(pair);
    }
    if (!supplied.isEmpty()) {
      throw new IllegalArgumentException("storage table pair is not present in the plan: "
          + supplied.keySet().iterator().next());
    }
    return List.copyOf(ordered);
  }

  private DescriptorSnapshot readAndValidateDescriptors(GenerationRebuildPlan plan,
      List<GenerationRebuildPlan.TableMapping> mappings, List<StorageTablePair> pairs,
      SystemTableBinding sourceSystem, SystemTableBinding targetSystem,
      DescriptorExpectations expectations) throws IOException {
    if (expectations != null) {
      validateDescriptorExpectationCoverage(pairs, sourceSystem, targetSystem, expectations);
    }
    List<ResolvedTable> resolved = new ArrayList<>(pairs.size());
    DescriptorDigests digests = new DescriptorDigests();
    for (int index = 0; index < pairs.size(); index++) {
      GenerationRebuildPlan.TableMapping mapping = mappings.get(index);
      StorageTablePair pair = pairs.get(index);
      resolved.add(readAndValidateStorageTable(mapping, pair, expectations, digests));
    }
    SystemDescriptors system = readAndValidateSystemTables(plan, sourceSystem, targetSystem,
        expectations, digests);
    digests.verify(plan, expectations != null);
    return new DescriptorSnapshot(List.copyOf(resolved), system.source(), system.target());
  }

  private ResolvedTable readAndValidateStorageTable(GenerationRebuildPlan.TableMapping mapping,
      StorageTablePair pair, DescriptorExpectations expectations, DescriptorDigests digests)
      throws IOException {
    if (!mapping.tableId().equals(pair.tableId())) {
      throw new IllegalArgumentException("storage table pair order differs from the plan");
    }
    TableDescriptor source = readDescriptor(pair.source().table());
    TableDescriptor target = readDescriptor(pair.target().table());
    PlannedHBaseTable plannedSource = plannedDescriptor(expectations, pair.source().table(), true);
    PlannedHBaseTable plannedTarget = plannedDescriptor(expectations, pair.target().table(), false);
    validateExpectedDescriptors(plannedSource, plannedTarget, source, target);
    HBaseStorageTableImporter.validateMapping(mapping, pair.source(), pair.target(), source, target);
    digests.add(source, target, plannedSource, plannedTarget);
    return new ResolvedTable(mapping, pair.source(), pair.target(), source, target);
  }

  private SystemDescriptors readAndValidateSystemTables(GenerationRebuildPlan plan,
      SystemTableBinding sourceSystem, SystemTableBinding targetSystem,
      DescriptorExpectations expectations, DescriptorDigests digests) throws IOException {
    TableDescriptor source = readDescriptor(sourceSystem.table());
    TableDescriptor target = readDescriptor(targetSystem.table());
    PlannedHBaseTable plannedSource = plannedDescriptor(expectations, sourceSystem.table(), true);
    PlannedHBaseTable plannedTarget = plannedDescriptor(expectations, targetSystem.table(), false);
    validateExpectedDescriptors(plannedSource, plannedTarget, source, target);
    HBaseSystemTableImporter.validateMapping(plan.systemTableMapping(), sourceSystem, targetSystem,
        source, target);
    digests.add(source, target, plannedSource, plannedTarget);
    return new SystemDescriptors(source, target);
  }

  private static PlannedHBaseTable plannedDescriptor(DescriptorExpectations expectations,
      TableName table, boolean source) {
    if (expectations == null) return null;
    return (source ? expectations.sourceTables() : expectations.targetTables()).get(table);
  }

  private static void validateExpectedDescriptors(PlannedHBaseTable plannedSource,
      PlannedHBaseTable plannedTarget, TableDescriptor source, TableDescriptor target) {
    if (plannedSource == null && plannedTarget == null) return;
    validatePlannedDescriptor(plannedSource, source);
    validatePlannedDescriptor(plannedTarget, target);
  }

  private static void validateDescriptorExpectationCoverage(List<StorageTablePair> pairs,
      SystemTableBinding sourceSystem, SystemTableBinding targetSystem,
      DescriptorExpectations expectations) {
    Set<TableName> sourceTables = new HashSet<>();
    Set<TableName> targetTables = new HashSet<>();
    for (StorageTablePair pair : pairs) {
      sourceTables.add(pair.source().table());
      targetTables.add(pair.target().table());
    }
    sourceTables.add(sourceSystem.table());
    targetTables.add(targetSystem.table());
    if (!sourceTables.equals(expectations.sourceTables().keySet())
        || !targetTables.equals(expectations.targetTables().keySet())) {
      throw new IllegalArgumentException(
          "planned HBase descriptors do not cover the generation rebuild table sets");
    }
  }

  private static void validatePlannedDescriptor(PlannedHBaseTable planned,
      TableDescriptor actual) {
    if (planned == null || !planned.matches(actual)) {
      throw new IllegalArgumentException("actual HBase descriptor differs from its planned table");
    }
  }

  private TableDescriptor readDescriptor(TableName table) throws IOException {
    CompletableFuture<TableDescriptor> future = connection.getAdmin().getDescriptor(table);
    try {
      TableDescriptor descriptor = HBaseOperationAwaiter.await(future, limits.operationTimeout());
      if (descriptor == null || !descriptor.getTableName().equals(table)) {
        throw new IOException("HBase returned a descriptor for a different table: " + table);
      }
      return descriptor;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("interrupted while reading HBase table descriptor: " + table, interrupted);
    } catch (TimeoutException timeout) {
      throw new IOException("timed out while reading HBase table descriptor: " + table, timeout);
    } catch (IOException failure) {
      throw failure;
    } catch (Exception failure) {
      throw new IOException("cannot read HBase table descriptor: " + table, failure);
    }
  }

  private void requireAllTargetsRawEmpty(ImportContext context) throws IOException {
    for (ResolvedTable table : context.descriptors().storageTables()) {
      HBaseStorageTableImporter.requireRawEmpty(connection, table.target(), limits);
    }
    HBaseSystemTableImporter.requireRawEmpty(connection, context.targetSystem(), limits);
  }

  private void requireImportedProofsMatchRoot(ImportContext context, RestoreRoot root)
      throws IOException {
    Map<String, RestoreRoot.TableProof> expected = new HashMap<>();
    for (RestoreRoot.TableProof proof : root.tableProofs()) {
      expected.put(proof.tableId(), proof);
    }
    for (int index = 0; index < context.orderedPairs().size(); index++) {
      ResolvedTable table = context.descriptors().storageTables().get(index);
      RestoreRoot.TableProof actual = HBaseStorageTableImporter.verifyImportedTable(connection,
          table.mapping(), table.source(), table.target(), table.sourceDescriptor(),
          table.targetDescriptor(), limits);
      if (!actual.equals(expected.remove(table.mapping().tableId()))) {
        throw new IllegalStateException("storage readback differs from the restore root: "
            + table.mapping().tableId());
      }
    }
    if (!expected.isEmpty()) {
      throw new IllegalStateException("restore root contains an unplanned storage proof");
    }
    RestoreRoot.SystemTableProof systemProof = HBaseSystemTableImporter.verifyImportedTable(
        connection, context.plan(), context.sourceSystem(), context.targetSystem(),
        context.descriptors().sourceSystemDescriptor(),
        context.descriptors().targetSystemDescriptor(), limits,
        root.systemTableProof().recordTypeProofs().stream()
            .map(RestoreRoot.SystemRecordTypeProof::type).toList(),
        context.expectedRestoreControlState(), context.restoredPinValidator());
    if (!systemProof.equals(root.systemTableProof())) {
      throw new IllegalStateException("system-table readback differs from the restore root");
    }
  }

  private GenerationRebuildProgress advance(GenerationRebuildProgress expected,
      GenerationRebuildProgress replacement, GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) throws IOException {
    if (!progressStore.compareAndSet(expected, replacement)) {
      throw new IOException("generation rebuild progress changed concurrently; resume from durable state");
    }
    return progressStore.load(plan, sourceCut)
        .filter(replacement::sameState)
        .orElseThrow(() -> new IOException("generation rebuild progress differs after strong readback"));
  }

  private static void writeBytes(DataOutputStream output, byte[] value) throws IOException {
    output.writeInt(value.length);
    output.write(value);
  }
}
