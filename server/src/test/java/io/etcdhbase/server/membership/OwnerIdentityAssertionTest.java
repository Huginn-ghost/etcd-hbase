package io.etcdhbase.server.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.server.TestTlsCertificate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag("owner-forwarding")
class OwnerIdentityAssertionTest {
  private static final long NOW = System.currentTimeMillis() + 60_000;

  @TempDir Path temporaryDirectory;

  @Test
  void verifiesSignedPodEndpointAndExactTlsIdentity() throws Exception {
    try (TestTlsCertificate certificate = TestTlsCertificate.createWithDnsSans(
        temporaryDirectory, "pod-7", java.util.List.of("m7.pod-7.owner.ns.svc.cluster.local"))) {
      X509Certificate leaf = readCertificate(certificate.certificate());
      KeyPair issuer = issuerKey();
      var claims = claims(leaf, NOW - 1_000, NOW + 60_000);
      byte[] encoded = OwnerIdentityAssertion.issue(claims, issuer.getPrivate());

      assertEquals(claims, OwnerIdentityAssertion.verify(encoded, issuer.getPublic(),
          "pod-uid-7", "10.0.0.7", leaf, clock()));
    }
  }

  @Test
  void rejectsWrongPodExpiredOrModifiedAssertionsAndWrongCertificate() throws Exception {
    try (TestTlsCertificate certificate = TestTlsCertificate.createWithDnsSans(
        temporaryDirectory, "pod-7", java.util.List.of("m7.pod-7.owner.ns.svc.cluster.local"));
         TestTlsCertificate otherCertificate = TestTlsCertificate.createWithDnsSans(
             temporaryDirectory, "pod-8", java.util.List.of("m7.pod-7.owner.ns.svc.cluster.local"))) {
      X509Certificate leaf = readCertificate(certificate.certificate());
      KeyPair issuer = issuerKey();
      byte[] valid = OwnerIdentityAssertion.issue(
          claims(leaf, NOW - 1_000, NOW + 60_000), issuer.getPrivate());

      assertThrows(IllegalArgumentException.class, () -> OwnerIdentityAssertion.verify(
          valid, issuer.getPublic(), "another-pod", "10.0.0.7", leaf, clock()));
      assertThrows(IllegalArgumentException.class, () -> OwnerIdentityAssertion.verify(
          valid, issuer.getPublic(), "pod-uid-7", "10.0.0.7",
          readCertificate(otherCertificate.certificate()), clock()));
      assertThrows(IllegalArgumentException.class, () -> OwnerIdentityAssertion.verify(
          OwnerIdentityAssertion.issue(claims(leaf, NOW - 60_000, NOW - 1), issuer.getPrivate()),
          issuer.getPublic(), "pod-uid-7", "10.0.0.7", leaf, clock()));
      byte[] modified = valid.clone();
      modified[modified.length - 1] ^= 1;
      assertThrows(IllegalArgumentException.class, () -> OwnerIdentityAssertion.verify(
          modified, issuer.getPublic(), "pod-uid-7", "10.0.0.7", leaf, clock()));
    }
  }

  @Test
  void rejectsMultipleSansWrongAuthorityAndRouteKeyMismatch() throws Exception {
    try (TestTlsCertificate certificate = TestTlsCertificate.createWithDnsSans(
        temporaryDirectory, "pod-7", java.util.List.of(
            "m7.pod-7.owner.ns.svc.cluster.local", "alternate.owner.ns.svc.cluster.local"))) {
      X509Certificate leaf = readCertificate(certificate.certificate());
      KeyPair issuer = issuerKey();
      byte[] valid = OwnerIdentityAssertion.issue(
          claims(leaf, NOW - 1_000, NOW + 60_000), issuer.getPrivate());

      assertThrows(IllegalArgumentException.class, () -> OwnerIdentityAssertion.verify(
          valid, issuerKey().getPublic(), "pod-uid-7", "10.0.0.7", leaf, clock()));
      assertThrows(IllegalArgumentException.class, () -> new OwnerIdentityAssertion.Claims(
          "trust-a", "group-a", 7, 1, "pod-instance-7", "~bad",
          java.net.URI.create("grpc://10.0.0.7:2380"),
          "m7.pod-7.owner.ns.svc.cluster.local", "pod-uid-7", NOW - 1_000, NOW + 60_000,
          certificateDigest(leaf)));
      assertThrows(IllegalArgumentException.class, () -> OwnerIdentityAssertion.verify(
          valid, issuer.getPublic(), "pod-uid-7", "10.0.0.8", leaf, clock()));
    }
  }

  private static OwnerIdentityAssertion.Claims claims(X509Certificate certificate,
      long notBefore, long expires) throws Exception {
    String instanceId = "pod-instance-7";
    byte[] digest = MessageDigest.getInstance("SHA-256").digest(
        instanceId.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    return new OwnerIdentityAssertion.Claims("trust-a", "group-a", 7, 1, instanceId,
        "~" + Base64.getUrlEncoder().withoutPadding().encodeToString(digest),
        java.net.URI.create("grpc://10.0.0.7:2380"),
        "m7.pod-7.owner.ns.svc.cluster.local", "pod-uid-7", notBefore, expires,
        certificateDigest(certificate));
  }

  private static KeyPair issuerKey() throws Exception {
    return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
  }

  private static ByteKey certificateDigest(X509Certificate certificate) throws Exception {
    return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
  }

  private static X509Certificate readCertificate(Path path) throws Exception {
    try (var input = Files.newInputStream(path)) {
      return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
    }
  }

  private static Clock clock() {
    return Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);
  }
}
