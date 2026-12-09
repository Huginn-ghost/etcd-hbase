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
public class BackupManifestFileReader {
  private final BackupManifestLimits limits;

  public BackupManifestFileReader(BackupManifestLimits limits) {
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

  /** Cross-package entry point that preserves the package-local reader override contract. */
  public static BackupManifest readFrom(Path path, BackupManifestLimits limits) throws IOException {
    return new BackupManifestFileReader(limits).read(path);
  }

  static final class InvalidManifestFileException extends IOException {
    InvalidManifestFileException() {
      super("backup manifest is not a regular file");
    }
  }
}
