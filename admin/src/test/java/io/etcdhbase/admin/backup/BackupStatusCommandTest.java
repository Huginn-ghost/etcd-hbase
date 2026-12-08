package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class BackupStatusCommandTest {
  private static final String DIGEST = "a".repeat(64);
  private static final UUID OPERATION_ID =
      UUID.fromString("544f881f-592d-430e-8cf4-436a4564a11f");

  @TempDir
  Path temporaryDirectory;

  @Test
  void reportsOnlyTheMatchingManifestClaimWithoutReadingCheckpointOrArtifacts() throws IOException {
    Path manifestPath = writeManifest(completeClaim());
    byte[] original = Files.readAllBytes(manifestPath);

    Result result = execute(manifestPath, OPERATION_ID);

    assertEquals(0, result.exitCode());
    assertTrue(result.output().contains("manifest_state: PRESENT"));
    assertTrue(result.output().contains("status_scope: LOCAL_MANIFEST_ONLY"));
    assertTrue(result.output().contains("operation_id: " + OPERATION_ID));
    assertTrue(result.output().contains("checkpoint_state: NOT_READ"));
    assertTrue(result.output().contains("manifest_claimed_completion: COMPLETE"));
    assertTrue(result.output().contains("artifact_contents: NOT_VERIFIED"));
    assertTrue(result.output().contains("consistent_cut: NOT_ESTABLISHED"));
    assertTrue(result.output().contains("immutable_artifact_binding: NOT_ESTABLISHED"));
    assertTrue(result.output().contains("recovery_readiness: NOT_ESTABLISHED"));
    assertEquals("", result.error());
    assertArrayEquals(original, Files.readAllBytes(manifestPath));
  }

  @Test
  void reportsMissingManifestWithoutCreatingItsParentDirectory() {
    Path absentDirectory = temporaryDirectory.resolve("not-created");
    Path manifestPath = absentDirectory.resolve("manifest.json");

    Result result = execute(manifestPath, OPERATION_ID);

    assertEquals(0, result.exitCode());
    assertTrue(result.output().contains("manifest_state: NOT_FOUND"));
    assertTrue(result.output().contains("checkpoint_state: NOT_READ"));
    assertTrue(result.output().contains("manifest_claimed_completion: UNKNOWN"));
    assertTrue(result.output().contains("consistent_cut: NOT_ESTABLISHED"));
    assertEquals("", result.error());
    assertFalse(Files.exists(absentDirectory));
  }

  @Test
  void rejectsAnOperationIdThatDoesNotMatchTheManifest() throws IOException {
    Path manifestPath = writeManifest(completeClaim());
    UUID differentOperation = UUID.fromString("f65073b8-583b-4af2-a65c-1d51f1dd7595");

    Result result = execute(manifestPath, differentOperation);

    assertEquals(1, result.exitCode());
    assertTrue(result.output().contains("manifest_state: CORRUPTED"));
    assertTrue(result.output().contains("operation_id: " + differentOperation));
    assertFalse(result.output().contains("manifest_claimed_completion: COMPLETE"));
    assertTrue(result.error().contains("manifest is corrupt or does not match"));
  }

  @Test
  void rejectsUnsupportedAndMalformedManifestFiles() throws IOException {
    Path unsupported = temporaryDirectory.resolve("unsupported.json");
    byte[] encoded = encode(completeClaim());
    Files.writeString(unsupported,
        new String(encoded, StandardCharsets.UTF_8).replace(
            "\"format_version\":1", "\"format_version\":2"),
        StandardCharsets.UTF_8);

    Result unsupportedResult = execute(unsupported, OPERATION_ID);
    Path malformed = temporaryDirectory.resolve("malformed.json");
    Files.writeString(malformed, "{", StandardCharsets.UTF_8);
    Result malformedResult = execute(malformed, OPERATION_ID);

    assertEquals(1, unsupportedResult.exitCode());
    assertTrue(unsupportedResult.output().contains("manifest_state: CORRUPTED"));
    assertEquals(1, malformedResult.exitCode());
    assertTrue(malformedResult.output().contains("manifest_state: CORRUPTED"));
    assertFalse(malformedResult.output().contains("manifest_state: UNAVAILABLE"));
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

    Result result = execute(failingReader, manifestPath, OPERATION_ID);

    assertEquals(1, result.exitCode());
    assertTrue(result.output().contains("manifest_state: UNAVAILABLE"));
    assertEquals("backup status: manifest storage is unavailable\n", result.error());
  }

  @Test
  void rejectsSymbolicLinksAndInvalidOperationIds() throws IOException {
    Path manifestPath = writeManifest(completeClaim());
    Path symbolicLink = temporaryDirectory.resolve("manifest-link.json");
    Files.createSymbolicLink(symbolicLink, manifestPath.getFileName());

    Result linked = execute(symbolicLink, OPERATION_ID);
    Result invalidId = execute(
        "status", "--manifest", temporaryDirectory.resolve("not-created/manifest.json").toString(),
        "--operation-id", "not-a-uuid");

    assertEquals(1, linked.exitCode());
    assertTrue(linked.output().contains("manifest_state: CORRUPTED"));
    assertEquals(2, invalidId.exitCode());
    assertTrue(invalidId.error().contains("invalid input"));
    assertFalse(Files.exists(temporaryDirectory.resolve("not-created")));
  }

  private Path writeManifest(BackupManifest manifest) throws IOException {
    Path path = temporaryDirectory.resolve("manifest.json");
    return Files.write(path, encode(manifest));
  }

  private static byte[] encode(BackupManifest manifest) throws IOException {
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(
        BackupManifestJsonReader.MAX_INPUT_BYTES, BackupManifestLimits.defaults())
        .write(manifest, encoded);
    return encoded.toByteArray();
  }

  private static Result execute(Path manifestPath, UUID operationId) {
    return execute("status", "--manifest", manifestPath.toString(),
        "--operation-id", operationId.toString());
  }

  private static Result execute(
      BackupManifestFileReader reader, Path manifestPath, UUID operationId) {
    return execute(reader, "status", "--manifest", manifestPath.toString(),
        "--operation-id", operationId.toString());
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
        ? BackupStatusCommand.run(arguments, outputStream, errorStream)
        : BackupStatusCommand.run(arguments, outputStream, errorStream, reader);
    return new Result(
        exitCode,
        output.toString(StandardCharsets.UTF_8),
        error.toString(StandardCharsets.UTF_8));
  }

  private static BackupManifest completeClaim() {
    return new BackupManifest(
        BackupManifest.CURRENT_FORMAT_VERSION,
        OPERATION_ID,
        new BackupManifest.SourceIdentity("trust", "cluster", "group"),
        3,
        new BackupManifest.FormatProfile(1, "salt", "crc32", 1, 16, 1, "history"),
        new BackupManifest.Boundary(7, 20, 10),
        new BackupManifest.Coverage(true, 7, true, 10, 20, 7),
        new BackupManifest.ReferenceClosure("closure", 1, true),
        List.of(new BackupManifest.TableSummary("kv", "src:kv", 1, 1, DIGEST)),
        List.of(
            artifact("data", BackupManifest.ArtifactKind.TABLE_DATA, "kv"),
            artifact("aux", BackupManifest.ArtifactKind.AUXILIARY_DATA, null),
            artifact("events", BackupManifest.ArtifactKind.EVENT_DATA, null),
            artifact("closure", BackupManifest.ArtifactKind.REFERENCE_CLOSURE, null)),
        BackupManifest.Completion.COMPLETE);
  }

  private static BackupManifest.Artifact artifact(
      String id, BackupManifest.ArtifactKind kind, String tableId) {
    return new BackupManifest.Artifact(
        id, kind, tableId, 3, DIGEST, BackupManifest.ArtifactState.SEALED);
  }

  private record Result(int exitCode, String output, String error) {}
}
