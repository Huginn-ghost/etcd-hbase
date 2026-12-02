package io.etcdhbase.hbase.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.hbase.membership.proto.MemberDirectoryProtos;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;

/** Canonical, checksummed encoding for bounded durable member-directory records. */
public final class MemberDirectoryMessages {
  public static final int MAX_RECORD_BYTES = 16 * 1024;
  private static final int FORMAT_VERSION = 1;
  private static final int SHA256_BYTES = 32;

  private MemberDirectoryMessages() {}

  public static byte[] encodeRoot(Root root) {
    Objects.requireNonNull(root, "root");
    byte[] content = MemberDirectoryProtos.MemberDirectoryRootRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setTableGroupId(root.tableGroupId())
        .setGeneration(root.generation())
        .setGenerationId(ByteString.copyFrom(root.generationId().bytes()))
        .setPageCount(root.pageCount())
        .setMemberCount(root.memberCount())
        .setExpiresAtEpochSecond(root.expiresAt().getEpochSecond())
        .setExpiresAtNano(root.expiresAt().getNano())
        .setDigest(ByteString.copyFrom(root.digest().bytes()))
        .build().toByteArray();
    return envelope(content);
  }

  public static Root decodeRoot(byte[] encoded) {
    byte[] content = content(encoded);
    try {
      var record = MemberDirectoryProtos.MemberDirectoryRootRecord.parseFrom(content);
      if (!record.getUnknownFields().asMap().isEmpty()
          || !Arrays.equals(content, record.toByteArray())
          || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
          || !record.hasTableGroupId() || !record.hasGeneration()
          || !record.hasGenerationId() || !record.hasPageCount() || !record.hasMemberCount()
          || !record.hasExpiresAtEpochSecond() || !record.hasExpiresAtNano()
          || !record.hasDigest()) {
        throw invalid();
      }
      Root root = new Root(record.getTableGroupId(), record.getGeneration(),
          ByteKey.copyOf(record.getGenerationId().toByteArray()), record.getPageCount(),
          record.getMemberCount(), Instant.ofEpochSecond(record.getExpiresAtEpochSecond(),
              Integer.toUnsignedLong(record.getExpiresAtNano())),
          ByteKey.copyOf(record.getDigest().toByteArray()));
      if (!Arrays.equals(encoded, encodeRoot(root))) throw invalid();
      return root;
    } catch (InvalidProtocolBufferException | IllegalArgumentException | DateTimeException failure) {
      throw invalid();
    }
  }

  public static byte[] encodePage(Page page) {
    Objects.requireNonNull(page, "page");
    var record = MemberDirectoryProtos.MemberDirectoryPageRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setTableGroupId(page.tableGroupId())
        .setGeneration(page.generation())
        .setGenerationId(ByteString.copyFrom(page.generationId().bytes()))
        .setPageIndex(page.pageIndex())
        .setPageCount(page.pageCount());
    for (DeploymentBindingFence fence : page.bindings()) {
      record.addBindings(MemberDirectoryProtos.MemberDirectoryBindingFence.newBuilder()
          .setTrustDomain(fence.key().trustDomain())
          .setMemberId(fence.key().memberId())
          .setIncarnation(fence.incarnation())
          .setVersion(fence.version()));
    }
    return envelope(record.build().toByteArray());
  }

  public static Page decodePage(byte[] encoded) {
    byte[] content = content(encoded);
    try {
      var record = MemberDirectoryProtos.MemberDirectoryPageRecord.parseFrom(content);
      if (!record.getUnknownFields().asMap().isEmpty()
          || !Arrays.equals(content, record.toByteArray())
          || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
          || !record.hasTableGroupId() || !record.hasGeneration()
          || !record.hasGenerationId() || !record.hasPageIndex() || !record.hasPageCount()
          || record.getBindingsCount() < 1
          || record.getBindingsCount() > MemberDirectoryStore.MAX_PAGE_MEMBERS) {
        throw invalid();
      }
      var bindings = new ArrayList<DeploymentBindingFence>(record.getBindingsCount());
      for (var storedFence : record.getBindingsList()) {
        if (!storedFence.getUnknownFields().asMap().isEmpty()
            || !storedFence.hasTrustDomain() || !storedFence.hasMemberId()
            || !storedFence.hasIncarnation() || !storedFence.hasVersion()) {
          throw invalid();
        }
        bindings.add(new DeploymentBindingFence(
            new DeploymentBinding.Key(storedFence.getTrustDomain(), record.getTableGroupId(),
                storedFence.getMemberId()),
            storedFence.getIncarnation(), storedFence.getVersion()));
      }
      Page page = new Page(record.getTableGroupId(), record.getGeneration(),
          ByteKey.copyOf(record.getGenerationId().toByteArray()), record.getPageIndex(),
          record.getPageCount(), bindings);
      if (!Arrays.equals(encoded, encodePage(page))) throw invalid();
      return page;
    } catch (InvalidProtocolBufferException | IllegalArgumentException failure) {
      throw invalid();
    }
  }

  private static byte[] envelope(byte[] content) {
    if (content.length == 0 || content.length > MAX_RECORD_BYTES) throw invalid();
    byte[] encoded = MemberDirectoryProtos.MemberDirectoryEnvelope.newBuilder()
        .setContent(ByteString.copyFrom(content))
        .setSha256(ByteString.copyFrom(sha256(content)))
        .build().toByteArray();
    if (encoded.length > MAX_RECORD_BYTES) throw invalid();
    return encoded;
  }

  private static byte[] content(byte[] encoded) {
    Objects.requireNonNull(encoded, "encoded");
    if (encoded.length == 0 || encoded.length > MAX_RECORD_BYTES) throw invalid();
    try {
      var envelope = MemberDirectoryProtos.MemberDirectoryEnvelope.parseFrom(encoded);
      if (!envelope.getUnknownFields().asMap().isEmpty() || !envelope.hasContent()
          || !envelope.hasSha256() || envelope.getSha256().size() != SHA256_BYTES
          || !Arrays.equals(encoded, envelope.toByteArray())) {
        throw invalid();
      }
      byte[] content = envelope.getContent().toByteArray();
      if (content.length == 0 || content.length > MAX_RECORD_BYTES
          || !MessageDigest.isEqual(sha256(content), envelope.getSha256().toByteArray())) {
        throw invalid();
      }
      return content;
    } catch (InvalidProtocolBufferException | IllegalArgumentException failure) {
      throw invalid();
    }
  }

  private static byte[] sha256(byte[] value) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(value);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("member directory record violates its format");
  }
}
