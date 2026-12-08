package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

final class BackupManifestJsonReaderTest {
  private static final BackupManifestLimits LIMITS =
      new BackupManifestLimits(1, 1, 8, 1024, 4096);
  private static final String DIGEST = "a".repeat(64);
  private static final String TABLE = """
      {"table_id":"kv","physical_name":"src:kv","schema_version":1,
       "profile_version":1,"descriptor_sha256":"%s"}
      """.formatted(DIGEST);
  private static final String ARTIFACT = """
      {"artifact_id":"data","kind":"TABLE_DATA","table_id":"kv",
       "byte_count":3,"sha256":"%s","state":"SEALED"}
      """.formatted(DIGEST);

  @Test
  void readsAnObjectAtTheExactByteAndCollectionLimitsWithoutClosingInput() throws IOException {
    byte[] bytes = bytes(manifest(TABLE, ARTIFACT));
    TrackingInputStream input = new TrackingInputStream(bytes);

    BackupManifest parsed = new BackupManifestJsonReader(bytes.length, LIMITS).read(input);

    assertEquals(1, parsed.formatVersion());
    assertNull(parsed.snapshotProof());
    assertEquals("trust", parsed.source().trustDomainId());
    assertEquals(1, parsed.tables().size());
    assertEquals(1, parsed.artifacts().size());
    assertEquals(BackupManifest.Completion.COMPLETE, parsed.completion());
    assertFalse(input.closed);
  }

  @Test
  void rejectsOneByteAboveLimitAndDoesNotReadPastTheLimitProbe() {
    String json = manifest(TABLE, ARTIFACT);
    int limit = bytes(json).length - 1;
    TrackingInputStream input = new TrackingInputStream(bytes(json + "x".repeat(100_000)));
    BackupManifestJsonReader reader = new BackupManifestJsonReader(limit, LIMITS);

    assertThrows(IllegalArgumentException.class, () -> reader.read(input));
    assertEquals(limit + 1, input.bytesRead);
    assertFalse(input.closed);
  }

  @Test
  void rejectsOneExtraTableOrArtifactBeforeBindingCollections() {
    assertRejected(manifest(TABLE + "," + TABLE, ARTIFACT));
    assertRejected(manifest(TABLE, ARTIFACT + "," + ARTIFACT));
  }

  @Test
  void rejectsOversizedIdentifiersInUtf8BytesAndOversizedStringTokens() {
    String utf8OverLimit = manifest(TABLE, ARTIFACT).replace("\"trust\"", "\"信信信\"");
    assertRejected(utf8OverLimit);
    String unpairedSurrogate = manifest(TABLE, ARTIFACT).replace("\"trust\"", "\"\\uD800\"");
    assertRejected(unpairedSurrogate);
    String hugeString = manifest(TABLE, ARTIFACT).replace("\"trust\"", "\"" + "x".repeat(100_000) + "\"");
    assertRejected(hugeString);
  }

  @Test
  void rejectsTruncationNumericOverflowDuplicateFieldsAndTrailingValues() {
    String json = manifest(TABLE, ARTIFACT);
    assertRejected(json.substring(0, json.lastIndexOf('}')));
    assertRejected(json.replace("\"generation\":3", "\"generation\":9223372036854775808"));
    assertRejected(json.replace("\"generation\":3", "\"generation\":3,\"generation\":3"));
    assertRejected(json + " {}");
  }

  @Test
  void rejectsUnknownFieldsNullPrimitiveAndUnsupportedArrayLocations() {
    String json = manifest(TABLE, ARTIFACT);
    assertRejected(json.replace("\"generation\":3", "\"generation\":3,\"extra\":1"));
    assertRejected(json.replace("\"generation\":3", "\"generation\":null"));
    assertRejected(json.replace("\"generation\":3", "\"generation\":[1]"));
    assertRejected("null");
  }

  @Test
  void rejectsMalformedUtf8() {
    byte[] invalidUtf8 = bytes(manifest(TABLE, ARTIFACT));
    invalidUtf8[0] = (byte) 0xff;
    assertThrows(IllegalArgumentException.class,
        () -> new BackupManifestJsonReader(invalidUtf8.length, LIMITS)
            .read(new ByteArrayInputStream(invalidUtf8)));
  }

  @Test
  void rejectsImpossibleLimitsBeforeAddingTheByteProbe() {
    assertThrows(IllegalArgumentException.class,
        () -> new BackupManifestJsonReader(Integer.MAX_VALUE, LIMITS));
    assertThrows(IllegalArgumentException.class, () -> new BackupManifestJsonReader(0, LIMITS));
  }

  @Test
  void preservesSourceReadFailureWithoutExposingBackendErrors() {
    InputStream failing = new InputStream() {
      @Override
      public int read() throws IOException {
        throw new IOException("private backend detail");
      }
    };
    BackupManifestJsonReader.SourceReadException failure = assertThrows(
        BackupManifestJsonReader.SourceReadException.class,
        () -> new BackupManifestJsonReader(1024, LIMITS).read(failing));
    assertEquals("backup manifest input is unavailable", failure.getMessage());
    assertNull(failure.getCause());
  }

  private static void assertRejected(String json) {
    byte[] bytes = bytes(json);
    BackupManifestJsonReader reader = new BackupManifestJsonReader(bytes.length, LIMITS);
    assertThrows(IllegalArgumentException.class, () -> reader.read(new ByteArrayInputStream(bytes)));
  }

  private static byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }

  private static String manifest(String tables, String artifacts) {
    return """
        {"format_version":1,"operation_id":"544f881f-592d-430e-8cf4-436a4564a11f",
         "source":{"trust_domain_id":"trust","cluster_id":"cluster","table_group_id":"group"},
         "generation":3,"format_profile":{"schema_version":1,"salt_profile_id":"salt",
           "salt_strategy_id":"crc32","salt_encoding_version":1,"salt_bucket_count":16,
           "salt_width_bytes":1,"history_layout_id":"history"},
         "boundary":{"sequence_s":7,"revision_r":20,"compact_revision":10},
         "coverage":{"auxiliary_complete":true,"auxiliary_through_sequence":7,
           "events_contiguous":true,"event_from_revision_exclusive":9,
           "event_through_revision_inclusive":20,"event_through_sequence":7},
         "reference_closure":{"artifact_id":"closure","reference_count":1,"complete":true},
         "tables":[%s],"artifacts":[%s],"completion":"COMPLETE"}
        """.formatted(tables, artifacts);
  }

  private static final class TrackingInputStream extends ByteArrayInputStream {
    private int bytesRead;
    private boolean closed;

    private TrackingInputStream(byte[] bytes) {
      super(bytes);
    }

    @Override
    public synchronized int read(byte[] buffer, int offset, int length) {
      int count = super.read(buffer, offset, length);
      if (count > 0) bytesRead += count;
      return count;
    }

    @Override
    public void close() {
      closed = true;
    }
  }
}
