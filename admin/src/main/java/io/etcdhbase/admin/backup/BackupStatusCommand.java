package io.etcdhbase.admin.backup;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.UUID;

/** Reads one existing manifest record; it does not read or create checkpoint state. */
public final class BackupStatusCommand {
  private BackupStatusCommand() {}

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
    if (args == null || args.length != 5 || !"status".equals(args[0])
        || !"--manifest".equals(args[1]) || args[2] == null || args[2].isBlank()
        || !"--operation-id".equals(args[3]) || args[4] == null || args[4].isBlank()) {
      error.println("usage: status --manifest PATH --operation-id UUID");
      return 2;
    }

    Path manifestPath;
    UUID operationId;
    try {
      manifestPath = Path.of(args[2]);
      operationId = UUID.fromString(args[4]);
      if (!operationId.toString().equalsIgnoreCase(args[4])) {
        throw new IllegalArgumentException("operation ID must be a canonical UUID");
      }
    } catch (IllegalArgumentException invalid) {
      error.println("backup status: invalid input");
      return 2;
    }

    BackupManifest manifest;
    try {
      manifest = manifestFileReader.read(manifestPath);
      validateManifest(manifest);
      if (!operationId.equals(manifest.operationId())) {
        throw new IllegalArgumentException("operation identity mismatch");
      }
    } catch (NoSuchFileException absent) {
      printStatus(output, operationId, "NOT_FOUND", null);
      return 0;
    } catch (BackupManifestFileReader.InvalidManifestFileException
        | IllegalArgumentException invalid) {
      printStatus(output, operationId, "CORRUPTED", null);
      error.println("backup status: manifest is corrupt or does not match the operation");
      return 1;
    } catch (IOException unavailable) {
      printStatus(output, operationId, "UNAVAILABLE", null);
      error.println("backup status: manifest storage is unavailable");
      return 1;
    }

    printStatus(output, operationId, "PRESENT", manifest);
    return 0;
  }

  private static void validateManifest(BackupManifest manifest) {
    var violations = new ArrayList<>(BackupManifestValidator.validateCommonModel(
        manifest, BackupManifestLimits.defaults()).violations());
    BackupManifestValidator.validateSerializedCompletion(manifest, violations);
    if (!violations.isEmpty()) {
      throw new IllegalArgumentException("invalid backup manifest model");
    }
  }

  private static void printStatus(
      PrintStream output, UUID operationId, String state, BackupManifest manifest) {
    output.println("manifest_state: " + state);
    output.println("status_scope: LOCAL_MANIFEST_ONLY");
    output.println("operation_id: " + operationId);
    output.println("checkpoint_state: NOT_READ");
    if (manifest == null) {
      output.println("manifest_claimed_completion: UNKNOWN");
    } else {
      output.println("manifest_format_version: " + manifest.formatVersion());
      output.println("generation: " + manifest.generation());
      output.println("table_count: " + manifest.tables().size());
      output.println("artifact_count: " + manifest.artifacts().size());
      output.println("manifest_claimed_completion: " + manifest.completion());
    }
    output.println("artifact_contents: NOT_VERIFIED");
    output.println("consistent_cut: NOT_ESTABLISHED");
    output.println("immutable_artifact_binding: NOT_ESTABLISHED");
    output.println("recovery_readiness: NOT_ESTABLISHED");
  }
}
