package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SourceIdentity;
import io.etcdhbase.admin.backup.BackupManifest.TableSummary;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class VerifiedBackupManifestTest {
  private static final BackupManifestLimits TEST_LIMITS =
      new BackupManifestLimits(8, 16, 128, 1024, 4096);

  @Test
  void verifiesAllRequiredArtifactsAndClosesEachStream() {
    BackupManifest manifest = completeManifest();
    Map<String, byte[]> content = content();
    StreamCounters streams = new StreamCounters();

    VerifiedBackupManifest verified =
        VerifiedBackupManifest.verifyComplete(manifest, source(content, streams), TEST_LIMITS);

    assertEquals(manifest, verified.manifest());
    assertEquals(content.size(), streams.opened.get());
    assertEquals(content.size(), streams.closed.get());
  }

  @Test
  void acceptsZeroProgressReadAndStillClosesEveryArtifactStream() {
    BackupManifest manifest = completeManifest();
    Map<String, byte[]> content = content();
    StreamCounters streams = new StreamCounters();
    VerifiedBackupManifest.ArtifactContentSource source =
        new VerifiedBackupManifest.ArtifactContentSource() {
          @Override
          public Set<String> artifactIds() {
            return content.keySet();
          }

          @Override
          public InputStream open(String artifactId) {
            streams.opened.incrementAndGet();
            return new FilterInputStream(new ByteArrayInputStream(content.get(artifactId))) {
              private boolean firstBulkRead = true;

              @Override
              public int read(byte[] buffer, int offset, int length) throws IOException {
                if (firstBulkRead) {
                  firstBulkRead = false;
                  return 0;
                }
                return super.read(buffer, offset, length);
              }

              @Override
              public void close() throws IOException {
                streams.closed.incrementAndGet();
                super.close();
              }
            };
          }
        };

    VerifiedBackupManifest verified =
        VerifiedBackupManifest.verifyComplete(manifest, source, TEST_LIMITS);

    assertEquals(manifest, verified.manifest());
    assertEquals(content.size(), streams.opened.get());
    assertEquals(content.size(), streams.closed.get());
  }

  @Test
  void rejectsIncompleteManifestEvenWhenAllArtifactsArePresentAndValid() {
    BackupManifest incomplete = withCompletion(completeManifest(), Completion.INCOMPLETE);
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(incomplete, source(content(), streams),
            TEST_LIMITS));

    assertTrue(failure.violations().contains("completion:incomplete"));
    assertEquals(0, streams.opened.get());
    assertEquals(0, streams.closed.get());
  }

  @Test
  void rejectsUnsupportedVersionBeforeReadingArtifacts() {
    BackupManifest unsupported =
        copy(completeManifest(), Integer.MAX_VALUE, null, null, null, null, null);
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                unsupported, source(content(), streams), TEST_LIMITS));

    assertTrue(failure.violations().contains("formatVersion:unsupported"));
    assertEquals(0, streams.opened.get());
  }

  @Test
  void rejectsMissingIdentityFieldsWithoutEchoingInputValues() {
    BackupManifest valid = completeManifest();
    BackupManifest invalid =
        copy(
            valid,
            null,
            new SourceIdentity("", valid.source().clusterId(), valid.source().tableGroupId()),
            null,
            null,
            null,
            null);

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                invalid, source(content(), null), TEST_LIMITS));

    assertTrue(failure.violations().contains("source.trustDomainId:missing-or-invalid"));
    assertFalse(failure.getMessage().contains(valid.source().clusterId()));
  }

  @Test
  void rejectsPartialArtifactsEvenWhenManifestClaimsComplete() {
    BackupManifest valid = completeManifest();
    List<Artifact> artifacts = new ArrayList<>(valid.artifacts());
    Artifact first = artifacts.getFirst();
    artifacts.set(
        0,
        new Artifact(
            first.artifactId(), first.kind(), first.tableId(), first.byteCount(),
            first.sha256(), ArtifactState.PARTIAL));
    BackupManifest partial = copy(valid, null, null, null, null, artifacts, null);
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                partial, source(content(), streams), TEST_LIMITS));

    assertTrue(failure.violations().contains("artifacts:partial"));
    assertEquals(0, streams.opened.get());
  }

  @Test
  void rejectsMissingDeclaredArtifactAndUnexpectedArtifact() {
    BackupManifest manifest = completeManifest();
    Map<String, byte[]> missing = content();
    missing.remove("events");

    BackupManifestValidationException missingFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(missing, null), TEST_LIMITS));
    assertTrue(missingFailure.violations().contains("artifacts:content-set-mismatch"));

    Map<String, byte[]> extra = content();
    extra.put("unreferenced", bytes("orphan"));
    BackupManifestValidationException extraFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(extra, null), TEST_LIMITS));
    assertTrue(extraFailure.violations().contains("artifacts:content-set-mismatch"));
  }

  @Test
  void rejectsSizeOrDigestMismatchAndClosesStream() {
    BackupManifest manifest = completeManifest();
    Map<String, byte[]> badDigest = content();
    badDigest.put("events", bytes("other data"));
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(badDigest, streams), TEST_LIMITS));

    assertTrue(failure.violations().contains("artifacts:digest-mismatch"));
    assertEquals(4, streams.opened.get());
    assertEquals(4, streams.closed.get());
  }

  @Test
  void rejectsTruncatedOrOverlongArtifactStreams() {
    BackupManifest manifest = completeManifest();
    Map<String, byte[]> truncated = content();
    truncated.put("events", bytes("event"));

    BackupManifestValidationException truncatedFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(truncated, null), TEST_LIMITS));
    assertTrue(truncatedFailure.violations().contains("artifacts:content-size-mismatch"));

    Map<String, byte[]> overlong = content();
    overlong.put("events", bytes("event data plus trailing bytes"));
    BackupManifestValidationException overlongFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(overlong, null), TEST_LIMITS));
    assertTrue(overlongFailure.violations()
        .contains("artifacts:content-byte-limit-or-size-mismatch"));
  }

  @Test
  void rejectsInvalidCutCompactAndCoverageBoundaries() {
    BackupManifest valid = completeManifest();
    BackupManifest invalid =
        new BackupManifest(
            valid.formatVersion(), valid.operationId(), valid.source(), valid.generation(),
            valid.formatProfile(), new BackupManifest.Boundary(7, 10, 11), valid.coverage(),
            valid.referenceClosure(), valid.tables(), valid.artifacts(), Completion.COMPLETE);

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                invalid, source(content(), null), TEST_LIMITS));

    assertTrue(failure.violations().contains("boundary:out-of-range"));
  }

  @Test
  void completeCoverageIncludesCompactBoundaryAndSupportsInitialAndBoundaryOnlyCuts() {
    BackupManifest valid = completeManifest();
    BackupManifest missingCompactBoundary = withBoundaryAndCoverage(valid,
        new BackupManifest.Boundary(7, 20, 10),
        new BackupManifest.Coverage(true, 7, true, 10, 20, 7));
    BackupManifestValidationException missingBoundaryFailure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(
            missingCompactBoundary, source(content(), null), TEST_LIMITS));
    assertTrue(missingBoundaryFailure.violations()
        .contains("coverage:incomplete-or-out-of-boundary"));

    assertCompleteCoverage(new BackupManifest.Boundary(0, 1, 0),
        new BackupManifest.Coverage(true, 0, true, 0, 1, 0));
    assertCompleteCoverage(new BackupManifest.Boundary(0, 1, 1),
        new BackupManifest.Coverage(true, 0, true, 0, 1, 0));
  }

  @Test
  void rejectsCompleteManifestWithZeroRevisionR() {
    BackupManifest valid = completeManifest();
    BackupManifest zeroRevision = withBoundaryAndCoverage(valid,
        new BackupManifest.Boundary(7, 0, 0),
        new BackupManifest.Coverage(true, 7, true, 0, 0, 7));

    BackupManifestValidationException failure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(
            zeroRevision, source(content(), null), TEST_LIMITS));

    assertTrue(failure.violations().contains("coverage:incomplete-or-out-of-boundary"));
  }

  @Test
  void rejectsSaltProfileThatCannotEncodeItsBucketCount() {
    BackupManifest valid = completeManifest();
    BackupManifest.FormatProfile invalidProfile =
        new BackupManifest.FormatProfile(
            valid.formatProfile().schemaVersion(),
            valid.formatProfile().saltProfileId(),
            valid.formatProfile().saltStrategyId(),
            valid.formatProfile().saltEncodingVersion(),
            valid.formatProfile().saltBucketCount(),
            5,
            valid.formatProfile().historyLayoutId());
    BackupManifest invalid =
        new BackupManifest(
            valid.formatVersion(), valid.operationId(), valid.source(), valid.generation(),
            invalidProfile, valid.boundary(), valid.coverage(), valid.referenceClosure(),
            valid.tables(), valid.artifacts(), Completion.COMPLETE);

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                invalid, source(content(), null), TEST_LIMITS));

    assertTrue(failure.violations().contains("formatProfile:salt-profile-invalid"));
  }

  @Test
  void rejectsMissingTableArtifactAndMismatchedClosureReference() {
    BackupManifest valid = completeManifest();
    List<Artifact> withoutTable =
        valid.artifacts().stream()
            .filter(artifact -> artifact.kind() != ArtifactKind.TABLE_DATA)
            .toList();
    BackupManifest missingTable = copy(valid, null, null, null, null, withoutTable, null);
    BackupManifestValidationException missingFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                missingTable, source(content(), null), TEST_LIMITS));
    assertTrue(missingFailure.violations().contains("artifacts:missing-table-data"));

    BackupManifest badClosure =
        copy(
            valid,
            null,
            null,
            null,
            new BackupManifest.ReferenceClosure("aux", 1, true),
            null,
            null);
    BackupManifestValidationException closureFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                badClosure, source(content(), null), TEST_LIMITS));
    assertTrue(closureFailure.violations().contains("referenceClosure:artifact-mismatch"));
  }

  @Test
  void rejectsTableDataArtifactForUnknownTable() {
    BackupManifest valid = completeManifest();
    Map<String, byte[]> content = content();
    byte[] orphanBytes = bytes("unreferenced table data");
    content.put("orphan-table", orphanBytes);
    List<Artifact> artifacts = new ArrayList<>(valid.artifacts());
    artifacts.add(artifact("orphan-table", ArtifactKind.TABLE_DATA, "removed-table", orphanBytes));
    BackupManifest invalid = copy(valid, null, null, null, null, artifacts, null);
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                invalid, source(content, streams), TEST_LIMITS));

    assertTrue(failure.violations().contains("artifacts:unknown-table-id"));
    assertEquals(0, streams.opened.get());
  }

  @Test
  void appliesPerArtifactAndAggregateResourceLimitsBeforeOpeningStreams() {
    BackupManifest manifest = completeManifest();
    BackupManifestLimits smallerArtifactLimit = new BackupManifestLimits(8, 16, 128, 3, 4096);
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(content(), streams), smallerArtifactLimit));

    assertTrue(failure.violations().contains("artifacts:byte-count-out-of-range"));
    assertEquals(0, streams.opened.get());

    BackupManifestLimits smallerTotalLimit = new BackupManifestLimits(8, 16, 128, 20, 40);
    BackupManifestValidationException totalFailure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(content(), streams), smallerTotalLimit));
    assertTrue(totalFailure.violations().contains("artifacts:total-byte-limit"));
  }

  @Test
  void rejectsOversizedManifestBeforeInspectingItsEntries() {
    BackupManifest valid = completeManifest();
    List<TableSummary> tooManyTables = new ArrayList<>(valid.tables());
    for (int index = 0; index < TEST_LIMITS.maxTables(); index++) {
      tooManyTables.add(valid.tables().getFirst());
    }
    BackupManifest oversized = new BackupManifest(
        valid.formatVersion(), valid.operationId(), valid.source(), valid.generation(),
        valid.formatProfile(), valid.boundary(), valid.coverage(), valid.referenceClosure(),
        tooManyTables, valid.artifacts(), valid.completion());

    BackupManifestValidationException failure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(oversized, source(content(), null), TEST_LIMITS));

    assertTrue(failure.violations().contains("tables:resource-limit"));
    assertFalse(failure.violations().contains("tables:duplicate-id"));

    List<Artifact> tooManyArtifacts = new ArrayList<>(valid.artifacts());
    while (tooManyArtifacts.size() <= TEST_LIMITS.maxArtifacts()) {
      tooManyArtifacts.add(valid.artifacts().getFirst());
    }
    BackupManifest oversizedArtifacts = copy(valid, null, null, null, null, tooManyArtifacts, null);
    BackupManifestValidationException artifactFailure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(
            oversizedArtifacts, source(content(), null), TEST_LIMITS));
    assertTrue(artifactFailure.violations().contains("artifacts:resource-limit"));
    assertFalse(artifactFailure.violations().contains("artifacts:duplicate-id"));
  }

  @Test
  void boundsEnumerationOfInvalidArtifactIds() {
    Set<String> invalidIds = new LinkedHashSet<>();
    for (int index = 0; index < 100; index++) {
      invalidIds.add("x".repeat(129) + index);
    }
    VerifiedBackupManifest.ArtifactContentSource source =
        new VerifiedBackupManifest.ArtifactContentSource() {
          @Override
          public Set<String> artifactIds() {
            return invalidIds;
          }

          @Override
          public InputStream open(String artifactId) {
            throw new AssertionError("invalid content set must not be opened");
          }
        };

    BackupManifestValidationException failure = assertThrows(
        BackupManifestValidationException.class,
        () -> VerifiedBackupManifest.verifyComplete(completeManifest(), source, TEST_LIMITS));

    assertTrue(failure.violations().contains("artifacts:content-set-resource-limit"));
    assertTrue(failure.violations().size() <= TEST_LIMITS.maxArtifacts() + 2);
  }

  @Test
  void boundsArtifactIdsReturnedByContentSource() {
    BackupManifest manifest = completeManifest();
    Map<String, byte[]> content = content();
    content.put("x".repeat(129), bytes("unbounded id"));
    StreamCounters streams = new StreamCounters();

    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest, source(content, streams), TEST_LIMITS));

    assertTrue(failure.violations().contains("artifacts:content-set-id-resource-limit"));
    assertEquals(0, streams.opened.get());
  }

  @Test
  void rejectsArtifactStreamReadFailureWithoutExposingBackendMessage() {
    BackupManifest manifest = completeManifest();
    BackupManifestValidationException failure =
        assertThrows(
            BackupManifestValidationException.class,
            () -> VerifiedBackupManifest.verifyComplete(
                manifest,
                new VerifiedBackupManifest.ArtifactContentSource() {
                  @Override
                  public Set<String> artifactIds() {
                    return content().keySet();
                  }

                  @Override
                  public InputStream open(String artifactId) throws IOException {
                    throw new IOException("private path and secret");
                  }
                },
                TEST_LIMITS));

    assertTrue(failure.violations().contains("artifacts:content-read-failed"));
    assertFalse(failure.getMessage().contains("private path"));
    assertFalse(failure.getMessage().contains("secret"));
  }

  @Test
  void manifestDefensivelyCopiesItsCollections() {
    BackupManifest valid = completeManifest();
    List<TableSummary> mutableTables = new ArrayList<>(valid.tables());
    List<Artifact> mutableArtifacts = new ArrayList<>(valid.artifacts());
    BackupManifest copied =
        new BackupManifest(
            valid.formatVersion(), valid.operationId(), valid.source(), valid.generation(),
            valid.formatProfile(), valid.boundary(), valid.coverage(), valid.referenceClosure(),
            mutableTables, mutableArtifacts, valid.completion());

    mutableTables.clear();
    mutableArtifacts.clear();

    assertEquals(1, copied.tables().size());
    assertEquals(4, copied.artifacts().size());
    assertThrows(UnsupportedOperationException.class, () -> copied.tables().clear());
  }

  private static BackupManifest completeManifest() {
    Map<String, byte[]> content = content();
    List<Artifact> artifacts =
        List.of(
            artifact("table-kv", ArtifactKind.TABLE_DATA, "kv", content.get("table-kv")),
            artifact("auxiliary", ArtifactKind.AUXILIARY_DATA, null, content.get("auxiliary")),
            artifact("events", ArtifactKind.EVENT_DATA, null, content.get("events")),
            artifact("closure", ArtifactKind.REFERENCE_CLOSURE, null, content.get("closure")));
    return new BackupManifest(
        BackupManifest.CURRENT_FORMAT_VERSION,
        UUID.fromString("544f881f-592d-430e-8cf4-436a4564a11f"),
        new SourceIdentity("trust-prod", "cluster-1", "group-1"),
        3,
        new BackupManifest.FormatProfile(
            1, "salt-profile-1", "crc32-bucket-v1", 1, 16, 1, "SEPARATE_HISTORY_TABLE"),
        new BackupManifest.Boundary(7, 20, 10),
        new BackupManifest.Coverage(true, 7, true, 9, 20, 7),
        new BackupManifest.ReferenceClosure("closure", 4, true),
        List.of(new TableSummary("kv", "source:kv_3", 1, 1, sha256("descriptor"))),
        artifacts,
        Completion.COMPLETE);
  }

  private static void assertCompleteCoverage(
      BackupManifest.Boundary boundary, BackupManifest.Coverage coverage) {
    BackupManifest manifest = withBoundaryAndCoverage(completeManifest(), boundary, coverage);
    List<String> violations = new ArrayList<>();

    BackupManifestValidator.validateCompleteCoverage(manifest, violations);

    assertTrue(violations.isEmpty(), violations.toString());
  }

  private static BackupManifest withBoundaryAndCoverage(
      BackupManifest value,
      BackupManifest.Boundary boundary,
      BackupManifest.Coverage coverage) {
    return new BackupManifest(
        value.formatVersion(), value.operationId(), value.source(), value.generation(),
        value.formatProfile(), boundary, coverage, value.referenceClosure(), value.tables(),
        value.artifacts(), value.completion());
  }

  private static Artifact artifact(String id, ArtifactKind kind, String tableId, byte[] value) {
    return new Artifact(id, kind, tableId, value.length, sha256(value), ArtifactState.SEALED);
  }

  private static Map<String, byte[]> content() {
    Map<String, byte[]> content = new LinkedHashMap<>();
    content.put("table-kv", bytes("table data"));
    content.put("auxiliary", bytes("auxiliary data"));
    content.put("events", bytes("event data"));
    content.put("closure", bytes("reference closure"));
    return content;
  }

  private static VerifiedBackupManifest.ArtifactContentSource source(
      Map<String, byte[]> content, StreamCounters streams) {
    return new VerifiedBackupManifest.ArtifactContentSource() {
      @Override
      public Set<String> artifactIds() {
        return content.keySet();
      }

      @Override
      public InputStream open(String artifactId) {
        if (streams != null) {
          streams.opened.incrementAndGet();
        }
        byte[] value = content.get(artifactId);
        if (value == null) {
          return null;
        }
        return new FilterInputStream(new ByteArrayInputStream(value)) {
          @Override
          public void close() throws IOException {
            if (streams != null) {
              streams.closed.incrementAndGet();
            }
            super.close();
          }
        };
      }
    };
  }

  private static final class StreamCounters {
    private final AtomicInteger opened = new AtomicInteger();
    private final AtomicInteger closed = new AtomicInteger();
  }

  private static BackupManifest withCompletion(BackupManifest value, Completion completion) {
    return copy(value, null, null, null, null, null, completion);
  }

  private static BackupManifest copy(
      BackupManifest value,
      Integer formatVersion,
      SourceIdentity source,
      Long generation,
      BackupManifest.ReferenceClosure closure,
      List<Artifact> artifacts,
      Completion completion) {
    return new BackupManifest(
        formatVersion == null ? value.formatVersion() : formatVersion,
        value.operationId(),
        source == null ? value.source() : source,
        generation == null ? value.generation() : generation,
        value.formatProfile(),
        value.boundary(),
        value.coverage(),
        closure == null ? value.referenceClosure() : closure,
        value.tables(),
        artifacts == null ? value.artifacts() : artifacts,
        completion == null ? value.completion() : completion);
  }

  private static byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }

  private static String sha256(String value) {
    return sha256(bytes(value));
  }

  private static String sha256(byte[] value) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }
}
