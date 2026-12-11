package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class SnapshotRecordArtifactWriterTest {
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
}
