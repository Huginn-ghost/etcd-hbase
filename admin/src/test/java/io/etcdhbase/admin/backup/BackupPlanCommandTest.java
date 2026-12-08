package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class BackupPlanCommandTest {
  private static final String DIGEST = "a".repeat(64);
  private static final UUID OPERATION_ID =
      UUID.fromString("544f881f-592d-430e-8cf4-436a4564a11f");

  @TempDir
  Path temporaryDirectory;

  @Test
  void acceptsAValidIncompleteManifestWithoutCreatingCheckpointState() throws IOException {
    Path manifestPath = writeManifest(validPlan());

    Result result = execute("plan", "--manifest", manifestPath.toString());

    assertEquals(0, result.exitCode());
    assertTrue(result.output().contains("plan_state: VALID"));
    assertTrue(result.output().contains("manifest_format_version: 1"));
    assertTrue(result.output().contains("operation_id: " + OPERATION_ID));
    assertTrue(result.output().contains("checkpoint_state: NOT_CREATED"));
    assertTrue(result.output().contains("consistent_cut: NOT_ESTABLISHED"));
    assertTrue(result.output().contains("immutable_artifact_binding: NOT_ESTABLISHED"));
    assertTrue(result.output().contains("recovery_readiness: NOT_ESTABLISHED"));
    assertEquals("", result.error());
    try (Stream<Path> paths = Files.list(temporaryDirectory)) {
      assertEquals(List.of(manifestPath), paths.toList());
    }
  }

  @Test
  void rejectsACompleteManifestBecausePlanMustRemainIncomplete() throws IOException {
    BackupManifest plan = validPlan();
    BackupManifest completeClaim = copy(
        plan,
        plan.formatProfile(),
        plan.boundary(),
        plan.coverage(),
        plan.referenceClosure(),
        plan.tables(),
        List.of(new BackupManifest.Artifact(
            "data-kv", BackupManifest.ArtifactKind.TABLE_DATA, "kv", 3, DIGEST,
            BackupManifest.ArtifactState.SEALED)),
        BackupManifest.Completion.COMPLETE);
    Path manifestPath = writeManifest(completeClaim);

    Result result = execute("plan", "--manifest", manifestPath.toString());

    assertInvalidPlan(result);
  }

  @Test
  void rejectsInvalidBoundariesCoverageAndSaltParameters() throws IOException {
    BackupManifest plan = validPlan();
    List<BackupManifest> invalidPlans = List.of(
        copy(plan, plan.formatProfile(), new BackupManifest.Boundary(7, 20, 21),
            plan.coverage(), plan.referenceClosure(), plan.tables(), plan.artifacts(),
            plan.completion()),
        copy(plan, plan.formatProfile(), plan.boundary(),
            new BackupManifest.Coverage(false, 8, false, 10, 10, 0),
            plan.referenceClosure(), plan.tables(), plan.artifacts(), plan.completion()),
        copy(plan,
            new BackupManifest.FormatProfile(1, "salt", "crc32", 1, 257, 1, "history"),
            plan.boundary(), plan.coverage(), plan.referenceClosure(), plan.tables(),
            plan.artifacts(), plan.completion()),
        copy(plan,
            new BackupManifest.FormatProfile(1, "salt", "crc32", 1, 16, 5, "history"),
            plan.boundary(), plan.coverage(), plan.referenceClosure(), plan.tables(),
            plan.artifacts(), plan.completion()),
        copy(plan, plan.formatProfile(), plan.boundary(),
            new BackupManifest.Coverage(false, 0, true, 10, 19, 7),
            plan.referenceClosure(), plan.tables(), plan.artifacts(), plan.completion()));

    for (int index = 0; index < invalidPlans.size(); index++) {
      Path manifestPath = writeManifest("invalid-" + index + ".json", invalidPlans.get(index));
      assertInvalidPlan(execute("plan", "--manifest", manifestPath.toString()));
    }
  }

  @Test
  void contiguousPlanCoverageIncludesTheCompactBoundaryEvent() throws IOException {
    BackupManifest plan = validPlan();
    BackupManifest includesBoundary = copy(plan, plan.formatProfile(), plan.boundary(),
        new BackupManifest.Coverage(false, 0, true, 9, 20, 7), plan.referenceClosure(),
        plan.tables(), plan.artifacts(), plan.completion());
    Path includedPath = writeManifest("compact-boundary-included.json", includesBoundary);

    Result included = execute("plan", "--manifest", includedPath.toString());

    assertEquals(0, included.exitCode());
    assertEquals("", included.error());

    BackupManifest excludesBoundary = copy(plan, plan.formatProfile(), plan.boundary(),
        new BackupManifest.Coverage(false, 0, true, 10, 20, 7), plan.referenceClosure(),
        plan.tables(), plan.artifacts(), plan.completion());
    Path excludedPath = writeManifest("compact-boundary-excluded.json", excludesBoundary);

    assertInvalidPlan(execute("plan", "--manifest", excludedPath.toString()));
  }

  @Test
  void rejectsDuplicateTableAndArtifactIdsAndMismatchedClosureReference() throws IOException {
    BackupManifest plan = validPlan();
    List<BackupManifest> invalidPlans = List.of(
        copy(plan, plan.formatProfile(), plan.boundary(), plan.coverage(),
            plan.referenceClosure(), List.of(plan.tables().getFirst(), plan.tables().getFirst()),
            plan.artifacts(), plan.completion()),
        copy(plan, plan.formatProfile(), plan.boundary(), plan.coverage(),
            plan.referenceClosure(), plan.tables(),
            List.of(plan.artifacts().getFirst(), plan.artifacts().getFirst()),
            plan.completion()),
        copy(plan, plan.formatProfile(), plan.boundary(), plan.coverage(),
            new BackupManifest.ReferenceClosure("other-closure", 0, false), plan.tables(),
            List.of(
                plan.artifacts().getFirst(),
                new BackupManifest.Artifact(
                    "closure", BackupManifest.ArtifactKind.REFERENCE_CLOSURE, null, 0, null,
                    BackupManifest.ArtifactState.PARTIAL)),
            plan.completion()));

    for (int index = 0; index < invalidPlans.size(); index++) {
      Path manifestPath = writeManifest("invalid-ids-" + index + ".json", invalidPlans.get(index));
      assertInvalidPlan(execute("plan", "--manifest", manifestPath.toString()));
    }
  }

  @Test
  void rejectsMissingManifestAndInvalidArgumentsWithoutCreatingDirectories() {
    Path absentDirectory = temporaryDirectory.resolve("not-created");
    Path manifestPath = absentDirectory.resolve("manifest.json");

    Result missing = execute("plan", "--manifest", manifestPath.toString());
    Result invalidArguments = execute("plan", manifestPath.toString());

    assertEquals(2, missing.exitCode());
    assertTrue(missing.error().contains("manifest is not available"));
    assertEquals(2, invalidArguments.exitCode());
    assertTrue(invalidArguments.error().contains("usage: plan"));
    assertFalse(Files.exists(absentDirectory));
  }

  @Test
  void reportsManifestReadFailureAsUnavailable() throws IOException {
    Path manifestPath = temporaryDirectory.resolve("unreadable.json");
    Files.writeString(manifestPath, "{}");
    BackupManifestFileReader failingReader = new BackupManifestFileReader(
        BackupManifestLimits.defaults()) {
      @Override
      BackupManifest read(Path ignored) throws IOException {
        throw new IOException("private backend detail");
      }
    };

    Result result = execute(failingReader, "plan", "--manifest", manifestPath.toString());

    assertEquals(1, result.exitCode());
    assertEquals("backup plan: manifest is unavailable\n", result.error());
  }

  @Test
  void reportsMalformedManifestAsInvalidPlan() throws IOException {
    Path manifestPath = temporaryDirectory.resolve("malformed.json");
    Files.writeString(manifestPath, "{");

    Result result = execute("plan", "--manifest", manifestPath.toString());

    assertInvalidPlan(result);
  }

  private Path writeManifest(BackupManifest manifest) throws IOException {
    return writeManifest("manifest.json", manifest);
  }

  private Path writeManifest(String name, BackupManifest manifest) throws IOException {
    Path path = temporaryDirectory.resolve(name);
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(
        BackupManifestJsonReader.MAX_INPUT_BYTES, BackupManifestLimits.defaults())
        .write(manifest, encoded);
    return Files.write(path, encoded.toByteArray());
  }

  private static Result execute(String... arguments) {
    return execute(null, arguments);
  }

  private static Result execute(BackupManifestFileReader reader, String... arguments) {
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    ByteArrayOutputStream error = new ByteArrayOutputStream();
    PrintStream outputStream = new PrintStream(output, true, StandardCharsets.UTF_8);
    PrintStream errorStream = new PrintStream(error, true, StandardCharsets.UTF_8);
    int exitCode = reader == null
        ? BackupPlanCommand.run(arguments, outputStream, errorStream)
        : BackupPlanCommand.run(arguments, outputStream, errorStream, reader);
    return new Result(
        exitCode,
        output.toString(StandardCharsets.UTF_8),
        error.toString(StandardCharsets.UTF_8));
  }

  private static void assertInvalidPlan(Result result) {
    assertEquals(2, result.exitCode());
    assertTrue(result.error().contains("manifest or plan is invalid"));
  }

  private static BackupManifest validPlan() {
    return new BackupManifest(
        BackupManifest.CURRENT_FORMAT_VERSION,
        OPERATION_ID,
        new BackupManifest.SourceIdentity("trust", "cluster", "group"),
        3,
        new BackupManifest.FormatProfile(1, "salt", "crc32", 1, 16, 1, "history"),
        new BackupManifest.Boundary(7, 20, 10),
        new BackupManifest.Coverage(false, 0, false, 10, 10, 0),
        new BackupManifest.ReferenceClosure("closure", 0, false),
        List.of(new BackupManifest.TableSummary("kv", "src:kv", 1, 1, DIGEST)),
        List.of(new BackupManifest.Artifact(
            "data-kv", BackupManifest.ArtifactKind.TABLE_DATA, "kv", 0, null,
            BackupManifest.ArtifactState.PARTIAL)),
        BackupManifest.Completion.INCOMPLETE);
  }

  private static BackupManifest copy(
      BackupManifest original,
      BackupManifest.FormatProfile profile,
      BackupManifest.Boundary boundary,
      BackupManifest.Coverage coverage,
      BackupManifest.ReferenceClosure closure,
      List<BackupManifest.TableSummary> tables,
      List<BackupManifest.Artifact> artifacts,
      BackupManifest.Completion completion) {
    return new BackupManifest(
        original.formatVersion(),
        original.operationId(),
        original.source(),
        original.generation(),
        profile,
        boundary,
        coverage,
        closure,
        tables,
        artifacts,
        completion);
  }

  private record Result(int exitCode, String output, String error) {}
}
