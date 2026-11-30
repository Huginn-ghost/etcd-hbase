package io.etcdhbase.core.maintenance;

import io.etcdhbase.core.bytes.ByteKey;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Canonical, checksummed encoding for the durable J53 import progress row. */
public final class GenerationRebuildProgressCodec {
  public static final int FORMAT_VERSION = 2;
  private static final byte[] MAGIC = {'E', 'H', 'G', 'P'};
  private static final int DIGEST_BYTES = 32;
  public static final int MAX_ENCODED_BYTES = 4 * 1024 * 1024;
  private static final int MAX_STREAM_ID_BYTES = 160;

  private GenerationRebuildProgressCodec() {}

  public static byte[] encode(GenerationRebuildProgress progress) {
    Objects.requireNonNull(progress, "progress");
    try {
      var payload = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(payload)) {
        output.write(MAGIC);
        output.writeInt(FORMAT_VERSION);
        writeUuid(output, progress.plan().operationId());
        writeDigest(output, progress.plan().digest());
        GenerationRebuildPlan.Generation target = progress.plan().target();
        output.writeLong(target.generationId());
        output.writeLong(target.clusterId());
        writeDigest(output, target.profileFingerprint());
        writeDigest(output, target.descriptorDigest());
        GenerationRebuildProgress.writeSourceCut(output, progress.sourceCut());
        output.writeInt(progress.receipts().size());
        for (GenerationRebuildProgress.Receipt receipt : progress.receipts()) {
          output.writeInt(receipt.stage().ordinal());
          writeDigest(output, receipt.resultDigest());
        }
        output.writeInt(progress.pageCheckpoints().size());
        for (GenerationRebuildProgress.PageCheckpoint checkpoint : progress.pageCheckpoints()) {
          writeString(output, checkpoint.streamId());
          output.writeBoolean(checkpoint.lastSourceRow().isPresent());
          if (checkpoint.lastSourceRow().isPresent()) {
            writeBytes(output, checkpoint.lastSourceRow().orElseThrow());
          }
          output.writeLong(checkpoint.pageCount());
          output.writeLong(checkpoint.sourceRows());
          output.writeLong(checkpoint.sourceCells());
          output.writeLong(checkpoint.sourceBytes());
          writeDigest(output, checkpoint.rollingDigest());
          output.writeBoolean(checkpoint.complete());
        }
      }
      byte[] body = payload.toByteArray();
      byte[] checksum = GenerationRebuildProgress.sha256(body).bytes();
      if (body.length + checksum.length > MAX_ENCODED_BYTES) {
        throw new IllegalArgumentException("generation rebuild progress exceeds its size limit");
      }
      byte[] encoded = Arrays.copyOf(body, body.length + checksum.length);
      System.arraycopy(checksum, 0, encoded, body.length, checksum.length);
      return encoded;
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode generation rebuild progress", impossible);
    }
  }

  public static GenerationRebuildProgress decode(byte[] encoded,
      GenerationRebuildPlan expectedPlan, RestoreRoot.SourceCut expectedSourceCut) {
    Objects.requireNonNull(encoded, "encoded");
    Objects.requireNonNull(expectedPlan, "expectedPlan");
    Objects.requireNonNull(expectedSourceCut, "expectedSourceCut");
    if (encoded.length < MAGIC.length + Integer.BYTES + 16 + DIGEST_BYTES * 3
        + Long.BYTES * 10 + Integer.BYTES * 2 + DIGEST_BYTES
        || encoded.length > MAX_ENCODED_BYTES) {
      throw new IllegalArgumentException("invalid generation rebuild progress size");
    }

    int payloadLength = encoded.length - DIGEST_BYTES;
    byte[] payload = Arrays.copyOf(encoded, payloadLength);
    byte[] checksum = Arrays.copyOfRange(encoded, payloadLength, encoded.length);
    if (!Arrays.equals(GenerationRebuildProgress.sha256(payload).bytes(), checksum)) {
      throw new IllegalArgumentException("generation rebuild progress checksum mismatch");
    }

    try (var input = new DataInputStream(new ByteArrayInputStream(payload))) {
      byte[] magic = input.readNBytes(MAGIC.length);
      if (!Arrays.equals(magic, MAGIC) || input.readInt() != FORMAT_VERSION) {
        throw new IllegalArgumentException("unsupported generation rebuild progress format");
      }
      UUID operationId = readUuid(input);
      ByteKey planDigest = readDigest(input);
      long targetGenerationId = input.readLong();
      long targetClusterId = input.readLong();
      ByteKey targetProfileFingerprint = readDigest(input);
      ByteKey targetDescriptorDigest = readDigest(input);
      RestoreRoot.SourceCut sourceCut = readSourceCut(input);
      int receiptCount = input.readInt();
      if (receiptCount < 0 || receiptCount > GenerationRebuildProgress.Stage.values().length) {
        throw new IllegalArgumentException("invalid generation rebuild progress receipt count");
      }

      List<GenerationRebuildProgress.EncodedReceipt> receipts = new ArrayList<>(receiptCount);
      for (int index = 0; index < receiptCount; index++) {
        int stageId = input.readInt();
        if (stageId < 0 || stageId >= GenerationRebuildProgress.Stage.values().length) {
          throw new IllegalArgumentException("unknown generation rebuild progress stage");
        }
        receipts.add(new GenerationRebuildProgress.EncodedReceipt(
            GenerationRebuildProgress.Stage.values()[stageId], readDigest(input)));
      }
      int pageCheckpointCount = input.readInt();
      if (pageCheckpointCount < 0
          || pageCheckpointCount > GenerationRebuildProgress.MAX_PAGE_STREAMS) {
        throw new IllegalArgumentException("invalid generation rebuild page checkpoint count");
      }
      List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints =
          new ArrayList<>(pageCheckpointCount);
      for (int index = 0; index < pageCheckpointCount; index++) {
        String streamId = readString(input);
        Optional<ByteKey> lastSourceRow = input.readBoolean()
            ? Optional.of(readBytes(input, GenerationRebuildProgress.MAX_CURSOR_BYTES))
            : Optional.empty();
        pageCheckpoints.add(new GenerationRebuildProgress.PageCheckpoint(streamId, lastSourceRow,
            input.readLong(), input.readLong(), input.readLong(), input.readLong(),
            readDigest(input), input.readBoolean()));
      }
      if (input.available() != 0) {
        throw new IllegalArgumentException("trailing generation rebuild progress bytes");
      }

      GenerationRebuildPlan.Generation target = expectedPlan.target();
      if (!operationId.equals(expectedPlan.operationId())
          || !planDigest.equals(expectedPlan.digest())
          || targetGenerationId != target.generationId()
          || targetClusterId != target.clusterId()
          || !targetProfileFingerprint.equals(target.profileFingerprint())
          || !targetDescriptorDigest.equals(target.descriptorDigest())
          || !sourceCut.equals(expectedSourceCut)) {
        throw new IllegalArgumentException(
            "generation rebuild progress belongs to another plan, source cut, or target");
      }

      GenerationRebuildProgress progress = GenerationRebuildProgress.replay(
          expectedPlan, expectedSourceCut, receipts, pageCheckpoints);
      if (!Arrays.equals(encode(progress), encoded)) {
        throw new IllegalArgumentException("generation rebuild progress encoding is not canonical");
      }
      return progress;
    } catch (IOException malformed) {
      throw new IllegalArgumentException("invalid generation rebuild progress encoding", malformed);
    }
  }

  private static void writeUuid(DataOutputStream output, UUID value) throws IOException {
    output.writeLong(value.getMostSignificantBits());
    output.writeLong(value.getLeastSignificantBits());
  }

  private static UUID readUuid(DataInputStream input) throws IOException {
    return new UUID(input.readLong(), input.readLong());
  }

  private static void writeDigest(DataOutputStream output, ByteKey digest) throws IOException {
    if (digest.length() != DIGEST_BYTES) {
      throw new IllegalArgumentException("progress identity must be a SHA-256 digest");
    }
    output.write(digest.bytes());
  }

  private static ByteKey readDigest(DataInputStream input) throws IOException {
    byte[] digest = input.readNBytes(DIGEST_BYTES);
    if (digest.length != DIGEST_BYTES) {
      throw new IllegalArgumentException("truncated generation rebuild progress digest");
    }
    return ByteKey.copyOf(digest);
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    if (bytes.length == 0 || bytes.length > MAX_STREAM_ID_BYTES) {
      throw new IllegalArgumentException("page stream ID exceeds its size limit");
    }
    output.writeInt(bytes.length);
    output.write(bytes);
  }

  private static String readString(DataInputStream input) throws IOException {
    int length = input.readInt();
    if (length < 1 || length > MAX_STREAM_ID_BYTES) {
      throw new IllegalArgumentException("invalid page stream ID length");
    }
    byte[] bytes = input.readNBytes(length);
    if (bytes.length != length) {
      throw new IllegalArgumentException("truncated page stream ID");
    }
    return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
  }

  private static void writeBytes(DataOutputStream output, ByteKey value) throws IOException {
    if (value.length() > GenerationRebuildProgress.MAX_CURSOR_BYTES) {
      throw new IllegalArgumentException("page cursor exceeds its size limit");
    }
    output.writeInt(value.length());
    output.write(value.bytes());
  }

  private static ByteKey readBytes(DataInputStream input, int maximumLength) throws IOException {
    int length = input.readInt();
    if (length < 1 || length > maximumLength) {
      throw new IllegalArgumentException("invalid page cursor length");
    }
    byte[] bytes = input.readNBytes(length);
    if (bytes.length != length) {
      throw new IllegalArgumentException("truncated page cursor");
    }
    return ByteKey.copyOf(bytes);
  }

  private static RestoreRoot.SourceCut readSourceCut(DataInputStream input) throws IOException {
    return new RestoreRoot.SourceCut(input.readLong(), input.readLong(), input.readLong(),
        input.readLong(), input.readLong(), input.readLong(), input.readLong(), input.readLong());
  }
}
