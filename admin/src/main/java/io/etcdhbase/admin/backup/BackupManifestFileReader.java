package io.etcdhbase.admin.backup;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;

/** Reads one existing, bounded manifest file without following a final symbolic link. */
final class BackupManifestFileReader {
  private final BackupManifestLimits limits;

  BackupManifestFileReader(BackupManifestLimits limits) {
    this.limits = Objects.requireNonNull(limits, "limits");
  }

  BackupManifest read(Path path) throws IOException {
    Objects.requireNonNull(path, "path");
    BasicFileAttributes attributes = Files.readAttributes(
        path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    if (!attributes.isRegularFile()) {
      throw new InvalidManifestFileException();
    }
    try (InputStream input = Files.newInputStream(
        path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
      return new BackupManifestJsonReader(
          BackupManifestJsonReader.MAX_INPUT_BYTES, limits).read(input);
    }
  }

  static final class InvalidManifestFileException extends IOException {
    InvalidManifestFileException() {
      super("backup manifest is not a regular file");
    }
  }
}
