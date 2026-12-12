package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class SnapshotRecordArtifactWriterTest {
  @Test
  void initialRevisionDoesNotRequireAnEventIndex() throws IOException {
    var cut = cut(1, 0);
    var coverage = new SnapshotRecordArtifactWriter.EventRevisionCoverage(cut);

    assertFalse(coverage.contains(1));
    assertTrue(coverage.complete());
    SnapshotRecordArtifactWriter.verifyRetainedEventCoverage(cut, coverage);
  }

  @Test
  void firstPutRequiresTheFirstIndexAtRevisionTwo() throws IOException {
    var cut = cut(2, 0);
    var coverage = new SnapshotRecordArtifactWriter.EventRevisionCoverage(cut);

    assertFalse(coverage.contains(1));
    assertTrue(coverage.add(2));
    assertFalse(coverage.add(2));
    SnapshotRecordArtifactWriter.verifyRetainedEventCoverage(cut, coverage);
  }

  @Test
  void compactRevisionOneStartsAtTheFirstPossibleIndexAndRejectsLaterGaps() throws IOException {
    var compactBoundary = cut(2, 1);
    var boundaryCoverage = new SnapshotRecordArtifactWriter.EventRevisionCoverage(compactBoundary);

    assertFalse(boundaryCoverage.add(1));
    assertTrue(boundaryCoverage.add(2));
    SnapshotRecordArtifactWriter.verifyRetainedEventCoverage(compactBoundary, boundaryCoverage);

    var laterCut = cut(3, 1);
    var incompleteCoverage = new SnapshotRecordArtifactWriter.EventRevisionCoverage(laterCut);
    assertTrue(incompleteCoverage.add(2));
    assertThrows(IOException.class,
        () -> SnapshotRecordArtifactWriter.verifyRetainedEventCoverage(laterCut, incompleteCoverage));
  }

  @Test
  void compactBoundaryIsIncludedAndMissingRetainedIndexesAreRejected() throws IOException {
    var cut = cut(3, 2);
    var complete = new SnapshotRecordArtifactWriter.EventRevisionCoverage(cut);

    assertTrue(complete.contains(2));
    assertTrue(complete.add(2));
    assertTrue(complete.add(3));
    SnapshotRecordArtifactWriter.verifyRetainedEventCoverage(cut, complete);

    var incomplete = new SnapshotRecordArtifactWriter.EventRevisionCoverage(cut);
    assertTrue(incomplete.add(2));
    assertThrows(IOException.class,
        () -> SnapshotRecordArtifactWriter.verifyRetainedEventCoverage(cut, incomplete));
  }

  @Test
  void deletesThePartialArtifactWhenCleanupSucceeds(@TempDir Path directory) throws IOException {
    Path partialArtifact = Files.writeString(directory.resolve("partial-artifact"), "partial");

    SnapshotRecordArtifactWriter.deleteOutputOnFailure(partialArtifact,
        new IOException("artifact write failed"));

    assertFalse(Files.exists(partialArtifact));
  }

  @Test
  void preservesTheWriteFailureWhenPartialArtifactCleanupAlsoFails(@TempDir Path directory)
      throws IOException {
    Path partialArtifact = Files.createDirectory(directory.resolve("partial-artifact"));
    Files.writeString(partialArtifact.resolve("remaining-data"), "data");
    IOException writeFailure = new IOException("artifact write failed");

    SnapshotRecordArtifactWriter.deleteOutputOnFailure(partialArtifact, writeFailure);

    assertEquals(1, writeFailure.getSuppressed().length);
    assertInstanceOf(java.nio.file.DirectoryNotEmptyException.class,
        writeFailure.getSuppressed()[0]);
    assertTrue(Files.exists(partialArtifact.resolve("remaining-data")));
  }

  private static HBaseBackupCutReader.PersistedCut cut(long revision, long compactRevision) {
    ByteKey digest = ByteKey.copyOf(new byte[32]);
    UUID operation = UUID.fromString("00000000-0000-0000-0000-000000000001");
    return new HBaseBackupCutReader.PersistedCut(operation, 1, "table-group", digest, 0, 1,
        0, revision, compactRevision, digest, digest);
  }
}
