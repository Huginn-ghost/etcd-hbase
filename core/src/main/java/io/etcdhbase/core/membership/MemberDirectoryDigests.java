package io.etcdhbase.core.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import java.time.Instant;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;

/** Canonical semantic digest for a directory root and every immutable page it publishes. */
public final class MemberDirectoryDigests {
  private static final int DIGEST_FORMAT = 1;

  private MemberDirectoryDigests() {}

  /** Computes the canonical root digest for validators outside the membership package. */
  public static ByteKey compute(Root root, List<Page> pages) {
    if (root == null) throw new NullPointerException("root");
    return compute(root.tableGroupId(), root.generation(), root.generationId(), root.pageCount(),
        root.memberCount(), root.expiresAt(), pages);
  }

  static ByteKey compute(String tableGroupId, long generation, ByteKey generationId,
      int pageCount, int memberCount, Instant expiresAt, List<Page> pages) {
    if (tableGroupId == null) throw new NullPointerException("tableGroupId");
    if (generationId == null) throw new NullPointerException("generationId");
    if (expiresAt == null) throw new NullPointerException("expiresAt");
    if (pages == null) throw new NullPointerException("pages");
    if (pages.size() != pageCount) {
      throw new IllegalArgumentException("member directory digest page count is invalid");
    }
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.writeInt(DIGEST_FORMAT);
        writeString(output, tableGroupId);
        output.writeLong(generation);
        output.write(generationId.bytes());
        output.writeInt(pageCount);
        output.writeInt(memberCount);
        output.writeLong(expiresAt.getEpochSecond());
        output.writeInt(expiresAt.getNano());
        output.writeInt(pages.size());
        for (Page page : pages) writePage(output, page);
      }
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
    } catch (IOException impossible) {
      throw new IllegalStateException("in-memory member directory digest failed", impossible);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void writePage(DataOutputStream output, Page page) throws IOException {
    writeString(output, page.tableGroupId());
    output.writeLong(page.generation());
    output.write(page.generationId().bytes());
    output.writeInt(page.pageIndex());
    output.writeInt(page.pageCount());
    output.writeInt(page.bindings().size());
    for (DeploymentBindingFence fence : page.bindings()) {
      writeString(output, fence.key().trustDomain());
      output.writeLong(fence.key().memberId());
      output.writeLong(fence.incarnation());
      output.writeLong(fence.version());
    }
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    byte[] encoded = value.getBytes(StandardCharsets.US_ASCII);
    if (encoded.length < 1 || encoded.length > 64) {
      throw new IllegalArgumentException("member directory identifier exceeds its bound");
    }
    output.writeShort(encoded.length);
    output.write(encoded);
  }
}
