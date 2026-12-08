package io.etcdhbase.admin.backup;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hbase.TableName;

/** Validates an incomplete manifest plan without creating an operation checkpoint. */
public final class BackupPlanCommand {
  private BackupPlanCommand() {}

  public static void main(String[] args) {
    int status = run(args, System.out, System.err);
    if (status != 0) {
      System.exit(status);
    }
  }

  static int run(String[] args, PrintStream output, PrintStream error) {
    return run(args, output, error,
        new BackupManifestFileReader(BackupManifestLimits.defaults()));
  }

  static int run(
      String[] args,
      PrintStream output,
      PrintStream error,
      BackupManifestFileReader manifestFileReader) {
    if (args == null || args.length != 3 || !"plan".equals(args[0])
        || !"--manifest".equals(args[1]) || args[2] == null || args[2].isBlank()) {
      error.println("usage: plan --manifest PATH");
      return 2;
    }

    BackupManifest manifest;
    try {
      manifest = manifestFileReader.read(Path.of(args[2]));
      validatePlan(manifest);
    } catch (NoSuchFileException absent) {
      error.println("backup plan: manifest is not available");
      return 2;
    } catch (BackupManifestFileReader.InvalidManifestFileException
        | IllegalArgumentException invalid) {
      error.println("backup plan: manifest or plan is invalid");
      return 2;
    } catch (IOException unavailable) {
      error.println("backup plan: manifest is unavailable");
      return 1;
    }

    output.println("plan_state: VALID");
    output.println("manifest_format_version: " + manifest.formatVersion());
    output.println("operation_id: " + manifest.operationId());
    output.println("generation: " + manifest.generation());
    output.println("table_count: " + manifest.tables().size());
    output.println("artifact_count: " + manifest.artifacts().size());
    output.println("checkpoint_state: NOT_CREATED");
    output.println("consistent_cut: NOT_ESTABLISHED");
    output.println("immutable_artifact_binding: NOT_ESTABLISHED");
    output.println("recovery_readiness: NOT_ESTABLISHED");
    return 0;
  }

  static void validatePlan(BackupManifest manifest) {
    BackupManifestLimits limits = BackupManifestLimits.defaults();
    if (manifest.formatVersion() != BackupManifest.CURRENT_FORMAT_VERSION
        || manifest.tables().size() > limits.maxTables()
        || manifest.artifacts().size() > limits.maxArtifacts()) {
      throw invalidPlan();
    }
    var common = BackupManifestValidator.validateCommonModel(manifest, limits);
    var violations = new ArrayList<>(common.violations());
    validateIncompletePlanState(manifest, violations);
    BackupManifestValidator.validatePlanCoverage(manifest, violations);
    validatePhysicalTableNames(manifest, violations);
    validatePlanArtifactKinds(common.artifactIndex(), violations);
    validateClosureDeclaration(manifest, common.artifactIndex().closureArtifact(), violations);
    if (!violations.isEmpty()) {
      throw invalidPlan();
    }
  }

  private static void validatePlanArtifactKinds(
      BackupManifestValidator.ArtifactIndex artifactIndex, List<String> violations) {
    if (artifactIndex.otherArtifactCounts().values().stream().anyMatch(count -> count > 1)) {
      violations.add("artifacts:duplicate-kind");
    }
  }

  private static void validateIncompletePlanState(
      BackupManifest manifest, List<String> violations) {
    if (manifest.completion() != BackupManifest.Completion.INCOMPLETE
        || manifest.tables().isEmpty()) {
      violations.add("plan:unsupported-state");
    }
  }

  private static void validatePhysicalTableNames(
      BackupManifest manifest, List<String> violations) {
    for (BackupManifest.TableSummary table : manifest.tables()) {
      if (table.physicalName() == null) {
        continue;
      }
      try {
        TableName.valueOf(table.physicalName());
      } catch (IllegalArgumentException invalidName) {
        violations.add("tables:invalid-physical-name");
      }
    }
  }

  private static void validateClosureDeclaration(
      BackupManifest manifest,
      BackupManifest.Artifact closureArtifact,
      List<String> violations) {
    if (manifest.referenceClosure().complete()
        && (closureArtifact == null
            || closureArtifact.state() != BackupManifest.ArtifactState.SEALED
            || closureArtifact.sha256() == null)) {
      violations.add("referenceClosure:incomplete");
    }
  }

  private static IllegalArgumentException invalidPlan() {
    return new IllegalArgumentException("backup plan is invalid");
  }
}
