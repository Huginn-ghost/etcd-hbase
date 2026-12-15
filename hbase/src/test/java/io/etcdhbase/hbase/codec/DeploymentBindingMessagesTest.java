package io.etcdhbase.hbase.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.hbase.membership.proto.DeploymentBindingProtos;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DeploymentBindingMessagesTest {
  private static final long EXPIRES_AT = 1_900_000_000_000L;

  @Test
  void roundTripsEveryLifecyclePhaseWithCanonicalBoundedEncoding() {
    DeploymentBinding active = activeBinding();
    DeploymentBinding revoking = active.beginRevocation();
    DeploymentBinding revoked = revoking.completeRevocation();

    for (DeploymentBinding binding : List.of(active, revoking, revoked)) {
      byte[] encoded = DeploymentBindingMessages.encode(binding);

      assertTrue(encoded.length <= DeploymentBindingMessages.MAX_RECORD_BYTES);
      assertEquals(binding, DeploymentBindingMessages.decode(encoded));
      assertTrue(Arrays.equals(encoded, DeploymentBindingMessages.encode(
          DeploymentBindingMessages.decode(encoded))));
    }
  }

  @Test
  void rejectsChecksumTamperingUnknownFieldsTruncationAndOversizedRecords() throws Exception {
    byte[] encoded = DeploymentBindingMessages.encode(activeBinding());
    var envelope = DeploymentBindingProtos.DeploymentBindingEnvelope.parseFrom(encoded);
    byte[] damagedHash = envelope.getSha256().toByteArray();
    damagedHash[0] ^= 1;
    byte[] tampered = envelope.toBuilder()
        .setSha256(ByteString.copyFrom(damagedHash)).build().toByteArray();
    assertInvalid(tampered);

    byte[] withUnknownField = Arrays.copyOf(encoded, encoded.length + 2);
    withUnknownField[encoded.length] = 24;
    withUnknownField[encoded.length + 1] = 1;
    assertInvalid(withUnknownField);

    assertInvalid(Arrays.copyOf(encoded, encoded.length - 1));
    assertInvalid(new byte[DeploymentBindingMessages.MAX_RECORD_BYTES + 1]);
  }

  @Test
  void enforcesTheEncodedByteBudgetWithoutAddingCollectionCapsToTheValueModel() {
    URI longUrl = URI.create("https://member.example/" + "x".repeat(
        DeploymentBindingMessages.MAX_RECORD_BYTES - 128));
    DeploymentBinding binding = new DeploymentBinding("trust-a", "group-a", 42, 3,
        digest(1), digest(2), digest(3), Set.of("read"), List.of(longUrl), EXPIRES_AT, 1,
        DeploymentBinding.Phase.ACTIVE);

    assertEquals(longUrl, binding.clientUrls().getFirst());
    assertThrows(IllegalArgumentException.class, () -> DeploymentBindingMessages.encode(binding));
  }

  @Test
  void roundTripsVersionedOwnerRouteAndPreservesItAcrossRevocation() throws Exception {
    DeploymentBinding.OwnerRoute route = new DeploymentBinding.OwnerRoute(
        URI.create("grpc://10.2.3.4:2380"), "pod-7.etcd-hbase-peer.ns.svc.cluster.local",
        "~AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "pod-uid-7", digest(4));
    DeploymentBinding binding = new DeploymentBinding("trust-a", "group-a", 42, 3,
        digest(1), digest(2), digest(3), Set.of("read", "write"),
        List.of(URI.create("https://member.example:2379")), Optional.of(route), EXPIRES_AT,
        1, DeploymentBinding.Phase.ACTIVE);

    for (DeploymentBinding candidate : List.of(binding, binding.beginRevocation(),
        binding.beginRevocation().completeRevocation())) {
      byte[] encoded = DeploymentBindingMessages.encode(candidate);
      var envelope = DeploymentBindingProtos.DeploymentBindingEnvelope.parseFrom(encoded);
      var record = DeploymentBindingProtos.DeploymentBindingRecord.parseFrom(
          envelope.getContent());

      assertEquals(2, record.getFormatVersion());
      assertEquals(candidate, DeploymentBindingMessages.decode(encoded));
    }
  }

  @Test
  void rejectsOwnerRoutesThatCannotNameOneExactPeer() {
    assertThrows(IllegalArgumentException.class, () -> new DeploymentBinding.OwnerRoute(
        URI.create("https://owner.example:2380"), "owner.example",
        "~AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "pod-uid-7", digest(4)));
    assertThrows(IllegalArgumentException.class, () -> new DeploymentBinding.OwnerRoute(
        URI.create("grpc://owner.example:2380"), "*.example",
        "~AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "pod-uid-7", digest(4)));
    assertThrows(IllegalArgumentException.class, () -> new DeploymentBinding.OwnerRoute(
        URI.create("grpc://owner.example:2380"), "owner.example",
        "legacy-peer-id", "pod-uid-7", digest(4)));
  }

  private static void assertInvalid(byte[] encoded) {
    IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
        () -> DeploymentBindingMessages.decode(encoded));
    assertEquals("deployment binding record violates its format", failure.getMessage());
  }

  private static DeploymentBinding activeBinding() {
    return new DeploymentBinding("trust-a", "group-a", 42, 3, digest(1), digest(2), digest(3),
        Set.of("read", "write"),
        List.of(URI.create("https://member.example:2379"), URI.create("http://backup.example")),
        EXPIRES_AT, 1, DeploymentBinding.Phase.ACTIVE);
  }

  private static ByteKey digest(int fill) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }
}
