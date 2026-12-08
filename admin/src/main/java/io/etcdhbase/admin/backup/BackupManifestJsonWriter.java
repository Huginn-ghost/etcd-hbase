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
    if (manifest.tables().size() > maxOutputBytes
        || manifest.artifacts().size() > maxOutputBytes) {
      throw invalidInput();
    }
    if (!BackupManifestValidator.validateForEncoding(manifest, limits).isEmpty()) {
      throw invalidInput();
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
