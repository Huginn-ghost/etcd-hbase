package io.etcdhbase.admin.backup;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Writes the external v1 manifest as compact UTF-8 JSON without a trailing newline. JSON property
 * names are ordered lexicographically, arrays retain model order, nullable fields are emitted,
 * and valid non-ASCII characters are encoded as UTF-8. String controls and JSON syntax characters
 * are escaped by the pinned JSON serializer. The checks here do not verify artifact contents or
 * prove that a consistent backup cut was established.
 */
final class BackupManifestJsonWriter {
  private static final ObjectMapper MAPPER = JsonMapper.builder()
      .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
      .build();

  private final int maxOutputBytes;
  private final BackupManifestLimits limits;
  private final BackupManifestJsonReader reader;

  BackupManifestJsonWriter(int maxOutputBytes, BackupManifestLimits limits) {
    // Constructing the reader also enforces the shared hard byte ceiling and non-null limits.
    reader = new BackupManifestJsonReader(maxOutputBytes, limits);
    this.maxOutputBytes = maxOutputBytes;
    this.limits = limits;
  }

  /**
   * Serializes before touching the destination, leaving it open and unflushed. Invalid models and
   * size limits fail before writing; destination I/O failures may leave partial output.
   */
  void write(BackupManifest manifest, OutputStream output) throws IOException {
    Objects.requireNonNull(manifest, "manifest");
    Objects.requireNonNull(output, "output");
    checkModel(manifest);

    BoundedBuffer buffer = new BoundedBuffer(maxOutputBytes);
    try {
      MAPPER.writeValue(new OutputStreamWriter(buffer, StandardCharsets.UTF_8), manifest);
    } catch (IOException failure) {
      throw invalidInput();
    }
    byte[] encoded = buffer.toByteArray();
    // Keep the emitted format within all reader limits and fail if a field is not round-trippable.
    if (!manifest.equals(reader.read(new ByteArrayInputStream(encoded)))) {
      throw invalidInput();
    }
    output.write(encoded);
  }

  private void checkModel(BackupManifest manifest) {
    if (manifest.formatVersion() != BackupManifest.CURRENT_FORMAT_VERSION
        || manifest.generation() <= 0
        || manifest.tables().size() > limits.maxTables()
        || manifest.artifacts().size() > limits.maxArtifacts()
        || manifest.tables().size() > maxOutputBytes
        || manifest.artifacts().size() > maxOutputBytes) {
      throw invalidInput();
    }
    var source = manifest.source();
    checkIdentifier(source.trustDomainId());
    checkIdentifier(source.clusterId());
    checkIdentifier(source.tableGroupId());
    var profile = manifest.formatProfile();
    checkIdentifier(profile.saltProfileId());
    checkIdentifier(profile.saltStrategyId());
    checkIdentifier(profile.historyLayoutId());
    checkIdentifier(manifest.referenceClosure().artifactId());
    for (var table : manifest.tables()) {
      checkIdentifier(table.tableId());
      checkIdentifier(table.physicalName());
      checkDigest(table.descriptorSha256());
    }
    long totalBytes = 0;
    for (var artifact : manifest.artifacts()) {
      checkIdentifier(artifact.artifactId());
      if (artifact.kind() == null || artifact.state() == null
          || artifact.byteCount() < 0 || artifact.byteCount() > limits.maxArtifactBytes()
          || artifact.byteCount() > limits.maxTotalArtifactBytes() - totalBytes
          || (manifest.completion() == BackupManifest.Completion.COMPLETE
              && artifact.state() == BackupManifest.ArtifactState.PARTIAL)) {
        throw invalidInput();
      }
      totalBytes += artifact.byteCount();
      if (artifact.kind() == BackupManifest.ArtifactKind.TABLE_DATA) {
        checkIdentifier(artifact.tableId());
      } else if (artifact.tableId() != null) {
        throw invalidInput();
      }
      if (artifact.sha256() != null) {
        checkDigest(artifact.sha256());
      } else if (artifact.state() == BackupManifest.ArtifactState.SEALED) {
        throw invalidInput();
      }
    }
  }

  private void checkIdentifier(String value) {
    int maxBytes = Math.min(maxOutputBytes, limits.maxIdentifierBytes());
    if (value == null || value.length() > maxBytes || value.isBlank()
        || !value.equals(value.trim())) {
      throw invalidInput();
    }
    int bytes = 0;
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      int count;
      if (c < 0x80) {
        count = 1;
      } else if (c < 0x800) {
        count = 2;
      } else if (Character.isHighSurrogate(c)) {
        if (++i >= value.length() || !Character.isLowSurrogate(value.charAt(i))) {
          throw invalidInput();
        }
        count = 4;
      } else if (Character.isLowSurrogate(c)) {
        throw invalidInput();
      } else {
        count = 3;
      }
      if (count > maxBytes - bytes) {
        throw invalidInput();
      }
      bytes += count;
    }
  }

  private static void checkDigest(String value) {
    if (value == null || value.length() != 64) {
      throw invalidInput();
    }
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
        throw invalidInput();
      }
    }
  }

  private static IllegalArgumentException invalidInput() {
    return new IllegalArgumentException("backup manifest input is invalid or exceeds its limits");
  }

  private static final class BoundedBuffer extends OutputStream {
    private final int limit;
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    private BoundedBuffer(int limit) {
      this.limit = limit;
    }

    @Override
    public void write(int value) throws IOException {
      if (bytes.size() == limit) {
        throw new IOException("manifest output exceeds its limit");
      }
      bytes.write(value);
    }

    @Override
    public void write(byte[] source, int offset, int length) throws IOException {
      if (length > limit - bytes.size()) {
        throw new IOException("manifest output exceeds its limit");
      }
      bytes.write(source, offset, length);
    }

    private byte[] toByteArray() {
      return bytes.toByteArray();
    }
  }
}
