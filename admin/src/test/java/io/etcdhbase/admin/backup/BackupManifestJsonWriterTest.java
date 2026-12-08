package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class BackupManifestJsonWriterTest {
  private static final BackupManifestLimits LIMITS =
      new BackupManifestLimits(2, 4, 32, 1024, 4096);
  private static final String DIGEST = "a".repeat(64);

  @Test
  void roundTripsEveryFieldThroughTheBoundedReader() throws IOException {
    BackupManifest manifest = manifest();
    byte[] encoded = encode(manifest, 4096, LIMITS);

    BackupManifest parsed = new BackupManifestJsonReader(encoded.length, LIMITS)
        .read(new ByteArrayInputStream(encoded));

    assertEquals(manifest, parsed);
  }

  @Test
  void emitsStableCanonicalV1Bytes() throws IOException {
    BackupManifest manifest = manifest();
    byte[] first = encode(manifest, 4096, LIMITS);
    byte[] second = encode(manifest, 4096, LIMITS);
    String expected = """
        {"artifacts":[
          {"artifact_id":"data","byte_count":3,"kind":"TABLE_DATA",
           "sha256":"%s","state":"SEALED","table_id":"kv"},
          {"artifact_id":"aux","byte_count":3,"kind":"AUXILIARY_DATA",
           "sha256":"%s","state":"SEALED","table_id":null},
          {"artifact_id":"events","byte_count":3,"kind":"EVENT_DATA",
           "sha256":"%s","state":"SEALED","table_id":null},
          {"artifact_id":"closure","byte_count":3,"kind":"REFERENCE_CLOSURE",
           "sha256":"%s","state":"SEALED","table_id":null}],
         "boundary":{"compact_revision":10,"revision_r":20,"sequence_s":7},
         "completion":"COMPLETE",
         "coverage":{"auxiliary_complete":true,"auxiliary_through_sequence":7,
           "event_from_revision_exclusive":10,"event_through_revision_inclusive":20,
           "event_through_sequence":7,"events_contiguous":true},
         "format_profile":{"history_layout_id":"history","salt_bucket_count":16,
           "salt_encoding_version":1,"salt_profile_id":"salt",
           "salt_strategy_id":"crc32","salt_width_bytes":1,"schema_version":1},
         "format_version":1,"generation":3,
         "operation_id":"544f881f-592d-430e-8cf4-436a4564a11f",
         "reference_closure":{"artifact_id":"closure","complete":true,"reference_count":1},
         "source":{"cluster_id":"集群","table_group_id":"group","trust_domain_id":"trust"},
         "tables":[{"descriptor_sha256":"%s","physical_name":"src:kv",
           "profile_version":1,"schema_version":1,"table_id":"kv"}]}
        """.formatted(DIGEST, DIGEST, DIGEST, DIGEST, DIGEST).replace("\n", "").replace(" ", "");

    assertArrayEquals(first, second);
    assertArrayEquals(expected.getBytes(StandardCharsets.UTF_8), first);
  }

  @Test
  void acceptsTheExactEncodedByteLimitAndRejectsOneByteLessBeforeWriting() throws IOException {
    BackupManifest manifest = manifest();
    byte[] encoded = encode(manifest, 4096, LIMITS);

    assertArrayEquals(encoded, encode(manifest, encoded.length, LIMITS));
    TrackingOutputStream rejected = new TrackingOutputStream();
    assertThrows(IllegalArgumentException.class,
        () -> new BackupManifestJsonWriter(encoded.length - 1, LIMITS).write(manifest, rejected));
    assertEquals(0, rejected.size());
    assertFalse(rejected.closed);
    assertFalse(rejected.flushed);
    assertThrows(IllegalArgumentException.class,
        () -> new BackupManifestJsonReader(encoded.length - 1, LIMITS)
            .read(new ByteArrayInputStream(encoded)));
  }

  @Test
  void enforcesCollectionAndUtf8IdentifierLimitsBeforeWriting() throws IOException {
    BackupManifest manifest = manifest();
    BackupManifestLimits oneTable = new BackupManifestLimits(1, 4, 32, 1024, 4096);
    assertEquals(manifest, read(encode(manifest, 4096, oneTable), oneTable));
    var twoTables = List.of(manifest.tables().getFirst(), manifest.tables().getFirst());
    assertRejected(copy(manifest, 1, manifest.source(), twoTables, manifest.artifacts(),
        manifest.completion()), oneTable);
    assertRejected(manifest, new BackupManifestLimits(2, 3, 32, 1024, 4096));

    BackupManifestLimits sevenBytes = new BackupManifestLimits(2, 4, 7, 1024, 4096);
    BackupManifest exactlySeven = withCluster(manifest, "😀éa");
    assertEquals(exactlySeven, read(encode(exactlySeven, 4096, sevenBytes), sevenBytes));
    assertRejected(withCluster(manifest, "😀😀"), sevenBytes);
    assertRejected(withCluster(manifest, "x".repeat(1_000_000)), sevenBytes);
    assertRejected(withCluster(manifest, String.valueOf((char) 0xd800)), sevenBytes);
  }

  @Test
  void escapesStringsAndPreservesUnicode() throws IOException {
    BackupManifest manifest = withCluster(manifest(), "a\"\\\n😀b");
    byte[] encoded = encode(manifest, 4096, LIMITS);
    String json = new String(encoded, StandardCharsets.UTF_8);

    assertTrue(json.contains("a\\\"\\\\\\n😀b"));
    assertEquals(manifest, read(encoded, LIMITS));
  }

  @Test
  void emitsTheV1ControlCharacterEscapesAndLeavesSlashUnescaped() throws IOException {
    String cluster = "a" + (char) 1 + (char) 11 + "/z";
    BackupManifest manifest = withCluster(manifest(), cluster);
    byte[] encoded = encode(manifest, 4096, LIMITS);
    String json = new String(encoded, StandardCharsets.UTF_8);

    assertTrue(json.contains("a\\u0001\\u000B/z"));
    assertEquals(manifest, read(encoded, LIMITS));
  }

  @Test
  void rejectsInvalidVersionIdentifiersAndDigestsWithoutLeakingInput() {
    BackupManifest valid = manifest();
    assertRejected(copy(valid, 2, valid.source(), valid.tables(), valid.artifacts(),
        valid.completion()), LIMITS);
    assertRejected(withCluster(valid, ""), LIMITS);
    assertRejected(withCluster(valid, " private secret "), LIMITS);
    var badTable = new BackupManifest.TableSummary("kv", "src:kv", 1, 1, "not-a-sha256");
    assertRejected(copy(valid, 1, valid.source(), List.of(badTable), valid.artifacts(),
        valid.completion()), LIMITS);
  }

  @Test
  void enforcesIndividualAndAggregateDeclaredArtifactByteLimitsWithoutOverflow() {
    BackupManifest valid = manifest();
    assertRejected(valid, new BackupManifestLimits(2, 4, 32, 2, 4096));
    assertRejected(valid, new BackupManifestLimits(2, 4, 32, 5, 10));
    var huge = new BackupManifest.Artifact("data", BackupManifest.ArtifactKind.TABLE_DATA,
        "kv", Long.MAX_VALUE, DIGEST, BackupManifest.ArtifactState.SEALED);
    var next = new BackupManifest.Artifact("aux", BackupManifest.ArtifactKind.AUXILIARY_DATA,
        null, 1, DIGEST, BackupManifest.ArtifactState.SEALED);
    BackupManifest overflow = copy(valid, 1, valid.source(), valid.tables(), List.of(huge, next),
        BackupManifest.Completion.INCOMPLETE);
    assertRejected(overflow, new BackupManifestLimits(2, 4, 32, Long.MAX_VALUE, Long.MAX_VALUE));
  }

  @Test
  void retainsIncompleteAndPartialMarkersWithoutCreatingAVerifiedManifest() throws IOException {
    BackupManifest valid = manifest();
    var partial = new BackupManifest.Artifact("data", BackupManifest.ArtifactKind.TABLE_DATA,
        "kv", 3, null, BackupManifest.ArtifactState.PARTIAL);
    List<BackupManifest.Artifact> artifacts = new ArrayList<>(valid.artifacts());
    artifacts.set(0, partial);
    BackupManifest incomplete = copy(valid, 1, valid.source(), valid.tables(), artifacts,
        BackupManifest.Completion.INCOMPLETE);
    BackupManifest parsed = read(encode(incomplete, 4096, LIMITS), LIMITS);

    assertEquals(incomplete, parsed);
    BackupManifestValidationException failure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(parsed, unopenedSource(), LIMITS));
    assertTrue(failure.violations().contains("completion:incomplete"));
    assertTrue(failure.violations().contains("artifacts:partial"));
    assertRejected(copy(valid, 1, valid.source(), valid.tables(), artifacts,
        BackupManifest.Completion.COMPLETE), LIMITS);
  }

  @Test
  void completeMarkerAloneDoesNotVerifyArtifactContents() throws IOException {
    BackupManifest parsed = read(encode(manifest(), 4096, LIMITS), LIMITS);
    var source = new VerifiedBackupManifest.ArtifactContentSource() {
      @Override
      public Set<String> artifactIds() {
        return Set.of("data", "aux", "events", "closure");
      }

      @Override
      public InputStream open(String id) {
        return new ByteArrayInputStream(new byte[] {1, 2, 3});
      }
    };
    BackupManifestValidationException failure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(parsed, source, LIMITS));
    assertTrue(failure.violations().contains("artifacts:digest-mismatch"));
  }

  @Test
  void leavesTheDestinationOpenAndUnflushedAndPropagatesDestinationFailure() throws IOException {
    TrackingOutputStream output = new TrackingOutputStream();
    new BackupManifestJsonWriter(4096, LIMITS).write(manifest(), output);
    assertFalse(output.closed);
    assertFalse(output.flushed);
    output.write(42);

    IOException expected = new IOException("destination failure");
    FailingOutputStream failing = new FailingOutputStream(expected);
    IOException actual = assertThrows(IOException.class,
        () -> new BackupManifestJsonWriter(4096, LIMITS).write(manifest(), failing));
    assertSame(expected, actual);
    assertEquals(1, failing.bytesWritten);
    assertFalse(failing.closed);
    assertFalse(failing.flushed);
  }

  private static BackupManifest read(byte[] bytes, BackupManifestLimits limits) throws IOException {
    return new BackupManifestJsonReader(bytes.length, limits).read(new ByteArrayInputStream(bytes));
  }

  private static void assertRejected(BackupManifest manifest, BackupManifestLimits limits) {
    TrackingOutputStream output = new TrackingOutputStream();
    IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
        () -> new BackupManifestJsonWriter(4096, limits).write(manifest, output));
    assertFalse(failure.getMessage().contains("private secret"));
    assertEquals(0, output.size());
    assertFalse(output.closed);
    assertFalse(output.flushed);
  }

  private static BackupManifest withCluster(BackupManifest manifest, String cluster) {
    return copy(manifest, manifest.formatVersion(),
        new BackupManifest.SourceIdentity(manifest.source().trustDomainId(), cluster,
            manifest.source().tableGroupId()),
        manifest.tables(), manifest.artifacts(), manifest.completion());
  }

  private static BackupManifest copy(BackupManifest original, int version,
      BackupManifest.SourceIdentity source, List<BackupManifest.TableSummary> tables,
      List<BackupManifest.Artifact> artifacts, BackupManifest.Completion completion) {
    return new BackupManifest(version, original.operationId(), source, original.generation(),
        original.formatProfile(), original.boundary(), original.coverage(),
        original.referenceClosure(), tables, artifacts, completion);
  }

  private static VerifiedBackupManifest.ArtifactContentSource unopenedSource() {
    return new VerifiedBackupManifest.ArtifactContentSource() {
      @Override
      public Set<String> artifactIds() {
        throw new AssertionError("incomplete manifest must not enumerate artifact contents");
      }

      @Override
      public InputStream open(String id) {
        throw new AssertionError("incomplete manifest must not open artifact contents");
      }
    };
  }

  private static final class TrackingOutputStream extends ByteArrayOutputStream {
    private boolean closed;
    private boolean flushed;

    @Override
    public void close() {
      closed = true;
    }

    @Override
    public void flush() {
      flushed = true;
    }
  }

  private static final class FailingOutputStream extends OutputStream {
    private final IOException failure;
    private int bytesWritten;
    private boolean closed;
    private boolean flushed;

    private FailingOutputStream(IOException failure) {
      this.failure = failure;
    }

    @Override
    public void write(int value) throws IOException {
      if (bytesWritten == 1) {
        throw failure;
      }
      bytesWritten++;
    }

    @Override
    public void close() {
      closed = true;
    }

    @Override
    public void flush() {
      flushed = true;
    }
  }

  private static byte[] encode(BackupManifest manifest, int maxBytes, BackupManifestLimits limits)
      throws IOException {
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(maxBytes, limits).write(manifest, output);
    return output.toByteArray();
  }

  private static BackupManifest manifest() {
    return new BackupManifest(
        1, UUID.fromString("544f881f-592d-430e-8cf4-436a4564a11f"),
        new BackupManifest.SourceIdentity("trust", "集群", "group"), 3,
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
}
