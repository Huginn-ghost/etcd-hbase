package io.etcdhbase.hbase.codec;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.hbase.membership.proto.MemberDirectoryProtos;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class MemberDirectoryMessagesTest {
  private static final ByteKey GENERATION_ID = key(16, 9);
  private static final Instant EXPIRY = Instant.parse("2026-12-03T01:02:03.123456789Z");

  @Test
  void rootAndPageRoundTripWithCanonicalUnsignedMemberOrder() {
    Root root = new Root("group-a", 3, GENERATION_ID, 1, 2, EXPIRY, key(32, 7));
    Page page = new Page("group-a", 3, GENERATION_ID, 0, 1,
        List.of(fence(Long.MAX_VALUE), fence(Long.MIN_VALUE)));

    byte[] encodedRoot = MemberDirectoryMessages.encodeRoot(root);
    byte[] encodedPage = MemberDirectoryMessages.encodePage(page);

    assertEquals(root, MemberDirectoryMessages.decodeRoot(encodedRoot));
    assertArrayEquals(encodedRoot,
        MemberDirectoryMessages.encodeRoot(MemberDirectoryMessages.decodeRoot(encodedRoot)));
    assertEquals(page, MemberDirectoryMessages.decodePage(encodedPage));
    assertArrayEquals(encodedPage,
        MemberDirectoryMessages.encodePage(MemberDirectoryMessages.decodePage(encodedPage)));
  }

  @Test
  void rejectsOversizeEmptyAndChecksumDamagedRecords() throws Exception {
    byte[] encoded = MemberDirectoryMessages.encodeRoot(root());
    var envelope = MemberDirectoryProtos.MemberDirectoryEnvelope.parseFrom(encoded);
    byte[] changedContent = envelope.getContent().toByteArray();
    changedContent[changedContent.length - 1] ^= 1;
    byte[] damaged = MemberDirectoryProtos.MemberDirectoryEnvelope.newBuilder()
        .setContent(ByteString.copyFrom(changedContent))
        .setSha256(envelope.getSha256())
        .build().toByteArray();

    assertThrows(IllegalArgumentException.class,
        () -> MemberDirectoryMessages.decodeRoot(new byte[0]));
    assertThrows(IllegalArgumentException.class,
        () -> MemberDirectoryMessages.decodeRoot(
            new byte[MemberDirectoryMessages.MAX_RECORD_BYTES + 1]));
    assertThrows(IllegalArgumentException.class, () -> MemberDirectoryMessages.decodeRoot(damaged));
  }

  @Test
  void rejectsUnknownEnvelopeFieldsAndUnsupportedRecordFormats() throws Exception {
    byte[] encoded = MemberDirectoryMessages.encodeRoot(root());
    var envelope = MemberDirectoryProtos.MemberDirectoryEnvelope.parseFrom(encoded);
    var unknownField = UnknownFieldSet.Field.newBuilder().addVarint(1).build();
    var unknownEnvelope = envelope.toBuilder().setUnknownFields(
        UnknownFieldSet.newBuilder().addField(3, unknownField).build()).build().toByteArray();
    var unsupportedRoot = MemberDirectoryProtos.MemberDirectoryRootRecord.parseFrom(
        envelope.getContent()).toBuilder().setFormatVersion(2).build();
    byte[] unsupportedFormat = envelope(unsupportedRoot.toByteArray());

    assertThrows(IllegalArgumentException.class,
        () -> MemberDirectoryMessages.decodeRoot(unknownEnvelope));
    assertThrows(IllegalArgumentException.class,
        () -> MemberDirectoryMessages.decodeRoot(unsupportedFormat));
  }

  @Test
  void rejectsUnknownFenceFieldsAndUnorderedPages() throws Exception {
    var unknownField = UnknownFieldSet.Field.newBuilder().addVarint(1).build();
    var unknownFence = MemberDirectoryProtos.MemberDirectoryBindingFence.newBuilder()
        .setTrustDomain("trust-a").setMemberId(1).setIncarnation(1).setVersion(1)
        .setUnknownFields(UnknownFieldSet.newBuilder().addField(5, unknownField).build()).build();
    var unknownFencePage = pageRecord().addBindings(unknownFence).build();

    var unorderedPage = pageRecord()
        .addBindings(encodedFence(Long.MIN_VALUE))
        .addBindings(encodedFence(Long.MAX_VALUE))
        .build();

    assertThrows(IllegalArgumentException.class,
        () -> MemberDirectoryMessages.decodePage(envelope(unknownFencePage.toByteArray())));
    assertThrows(IllegalArgumentException.class,
        () -> MemberDirectoryMessages.decodePage(envelope(unorderedPage.toByteArray())));
  }

  private static Root root() {
    return new Root("group-a", 1, GENERATION_ID, 1, 1, EXPIRY, key(32, 5));
  }

  private static MemberDirectoryProtos.MemberDirectoryPageRecord.Builder pageRecord() {
    return MemberDirectoryProtos.MemberDirectoryPageRecord.newBuilder()
        .setFormatVersion(1).setTableGroupId("group-a").setGeneration(3)
        .setGenerationId(ByteString.copyFrom(GENERATION_ID.bytes()))
        .setPageIndex(0).setPageCount(1);
  }

  private static MemberDirectoryProtos.MemberDirectoryBindingFence encodedFence(long memberId) {
    return MemberDirectoryProtos.MemberDirectoryBindingFence.newBuilder()
        .setTrustDomain("trust-a").setMemberId(memberId).setIncarnation(1).setVersion(1).build();
  }

  private static byte[] envelope(byte[] content) {
    try {
      var digest = java.security.MessageDigest.getInstance("SHA-256").digest(content);
      return MemberDirectoryProtos.MemberDirectoryEnvelope.newBuilder()
          .setContent(ByteString.copyFrom(content))
          .setSha256(ByteString.copyFrom(digest)).build().toByteArray();
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  private static DeploymentBindingFence fence(long memberId) {
    return new DeploymentBindingFence(
        new DeploymentBinding.Key("trust-a", "group-a", memberId), 1, 1);
  }

  private static ByteKey key(int length, int value) {
    byte[] bytes = new byte[length];
    bytes[length - 1] = (byte) value;
    return ByteKey.copyOf(bytes);
  }
}
