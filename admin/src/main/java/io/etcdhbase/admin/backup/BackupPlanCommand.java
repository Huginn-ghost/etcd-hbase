package io.etcdhbase.admin.backup;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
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
    if (args == null || args.length != 3 || !"plan".equals(args[0])
        || !"--manifest".equals(args[1]) || args[2] == null || args[2].isBlank()) {
      error.println("usage: plan --manifest PATH");
      return 2;
    }

    BackupManifest manifest;
    try {
      manifest = new BackupManifestFileReader(BackupManifestLimits.defaults()).read(
          Path.of(args[2]));
      new BackupManifestJsonWriter(
          BackupManifestJsonReader.MAX_INPUT_BYTES, BackupManifestLimits.defaults())
          .write(manifest, OutputStream.nullOutputStream());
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

  private static void validatePlan(BackupManifest manifest) {
    if (manifest.formatVersion() != BackupManifest.CURRENT_FORMAT_VERSION
        || manifest.generation() <= 0
        || manifest.completion() != BackupManifest.Completion.INCOMPLETE
        || manifest.tables().isEmpty()) {
      throw invalidPlan();
    }

    BackupManifest.FormatProfile profile = manifest.formatProfile();
    int saltWidthBytes = profile.saltWidthBytes();
    if (profile.schemaVersion() <= 0 || profile.saltEncodingVersion() <= 0
        || profile.saltBucketCount() <= 0 || saltWidthBytes <= 0
        || saltWidthBytes > Integer.BYTES
        || profile.saltBucketCount() > (1L << (Byte.SIZE * saltWidthBytes))
        || !profile.saltStrategyId().matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw invalidPlan();
    }
    BackupManifest.Boundary boundary = manifest.boundary();
    if (boundary.sequenceS() < 0 || boundary.revisionR() < 0 || boundary.compactRevision() < 0
        || boundary.compactRevision() > boundary.revisionR()) {
      throw invalidPlan();
    }
    BackupManifest.Coverage coverage = manifest.coverage();
    if (coverage.auxiliaryThroughSequence() < 0
        || coverage.auxiliaryThroughSequence() > boundary.sequenceS()
        || (coverage.auxiliaryComplete()
            && coverage.auxiliaryThroughSequence() != boundary.sequenceS())
        || coverage.eventFromRevisionExclusive() < 0
        || coverage.eventFromRevisionExclusive() > coverage.eventThroughRevisionInclusive()
        || coverage.eventThroughRevisionInclusive() > boundary.revisionR()
        || coverage.eventThroughSequence() < 0
        || coverage.eventThroughSequence() > boundary.sequenceS()
        || (coverage.eventsContiguous()
            && (coverage.eventFromRevisionExclusive() != boundary.compactRevision()
                || coverage.eventThroughRevisionInclusive() != boundary.revisionR()
                || coverage.eventThroughSequence() != boundary.sequenceS()))
        || manifest.referenceClosure().referenceCount() < 0) {
      throw invalidPlan();
    }

    Set<String> tableIds = new HashSet<>();
    Set<String> physicalNames = new HashSet<>();
    for (BackupManifest.TableSummary table : manifest.tables()) {
      if (table.schemaVersion() <= 0 || table.profileVersion() <= 0
          || !tableIds.add(table.tableId()) || !physicalNames.add(table.physicalName())) {
        throw invalidPlan();
      }
      try {
        TableName.valueOf(table.physicalName());
      } catch (IllegalArgumentException invalidName) {
        throw invalidPlan();
      }
    }

    Set<String> artifactIds = new HashSet<>();
    Set<BackupManifest.ArtifactKind> nonTableKinds = new HashSet<>();
    BackupManifest.Artifact closureArtifact = null;
    for (BackupManifest.Artifact artifact : manifest.artifacts()) {
      if (!artifactIds.add(artifact.artifactId())
          || (artifact.kind() != BackupManifest.ArtifactKind.TABLE_DATA
              && !nonTableKinds.add(artifact.kind()))
          || (artifact.kind() == BackupManifest.ArtifactKind.TABLE_DATA
              && !tableIds.contains(artifact.tableId()))) {
        throw invalidPlan();
      }
      if (artifact.kind() == BackupManifest.ArtifactKind.REFERENCE_CLOSURE) {
        if (!artifact.artifactId().equals(manifest.referenceClosure().artifactId())) {
          throw invalidPlan();
        }
        closureArtifact = artifact;
      }
    }
    if (manifest.referenceClosure().complete()
        && (closureArtifact == null
            || closureArtifact.state() != BackupManifest.ArtifactState.SEALED
            || closureArtifact.sha256() == null)) {
      throw invalidPlan();
    }
  }

  private static IllegalArgumentException invalidPlan() {
    return new IllegalArgumentException("backup plan is invalid");
  }
}
