package io.etcdhbase.server.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.KeyFactory;
import java.security.spec.X509EncodedKeySpec;
import java.security.Signature;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.util.Date;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/** Verifies an administrator-issued, per-Pod owner identity assertion. */
public final class OwnerIdentityAssertion {
  private static final byte[] MAGIC = "EHBOWNER1".getBytes(StandardCharsets.US_ASCII);
  private static final int MAX_ASSERTION_BYTES = 8 * 1024;
  private static final int MAX_STRING_BYTES = 1_024;
  private static final long MAX_VALIDITY_MILLIS = 30L * 24 * 60 * 60 * 1_000;
  private static final Pattern ROUTE_KEY = Pattern.compile("~[A-Za-z0-9_-]{43}");

  private OwnerIdentityAssertion() {}

  /** Issues bytes for a workload credential provider that keeps the private key out of Pods. */
  public static byte[] issue(Claims claims, PrivateKey issuerKey) {
    Objects.requireNonNull(claims, "claims");
    Objects.requireNonNull(issuerKey, "issuerKey");
    try {
      byte[] payload = encodeClaims(claims);
      Signature signature = Signature.getInstance("Ed25519");
      signature.initSign(issuerKey);
      signature.update(payload);
      byte[] signed = signature.sign();
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(MAGIC);
        output.writeInt(payload.length);
        output.write(payload);
        output.writeShort(signed.length);
        output.write(signed);
      }
      byte[] result = bytes.toByteArray();
      if (result.length > MAX_ASSERTION_BYTES) throw invalid();
      return result;
    } catch (IOException | GeneralSecurityException failure) {
      throw new IllegalArgumentException("owner identity assertion could not be issued", failure);
    }
  }

  /** Verifies issuer signature, Pod UID, validity, exact certificate SAN and leaf fingerprint. */
  public static Claims verify(byte[] encoded, PublicKey issuerKey, String actualPodUid,
      String actualPodAddress, X509Certificate localCertificate, Clock clock) {
    Objects.requireNonNull(encoded, "encoded");
    Objects.requireNonNull(issuerKey, "issuerKey");
    Objects.requireNonNull(actualPodUid, "actualPodUid");
    Objects.requireNonNull(actualPodAddress, "actualPodAddress");
    Objects.requireNonNull(localCertificate, "localCertificate");
    Objects.requireNonNull(clock, "clock");
    if (encoded.length == 0 || encoded.length > MAX_ASSERTION_BYTES) throw invalid();
    try (var input = new DataInputStream(new ByteArrayInputStream(encoded))) {
      requireMagic(input);
      byte[] payload = readBoundedBytes(input, MAX_ASSERTION_BYTES);
      byte[] signed = readBoundedShortBytes(input, 128);
      if (input.available() != 0) throw invalid();
      requireSignature(payload, signed, issuerKey);
      Claims claims = decodeClaims(payload);
      requirePodIdentity(claims, actualPodUid, actualPodAddress, localCertificate, clock);
      return claims;
    } catch (IOException | GeneralSecurityException failure) {
      throw new IllegalArgumentException("owner identity assertion is invalid", failure);
    }
  }

  /** Loads one Pod assertion and public issuer key from the administrator's mounted inputs. */
  public static Claims load(Path assertionFile, Path issuerPublicKeyFile, String actualPodUid,
      String actualPodAddress, Path certificateFile) {
    Objects.requireNonNull(assertionFile, "assertionFile");
    Objects.requireNonNull(issuerPublicKeyFile, "issuerPublicKeyFile");
    Objects.requireNonNull(certificateFile, "certificateFile");
    try {
      requireFileSize(assertionFile, MAX_ASSERTION_BYTES);
      requireFileSize(certificateFile, 1024 * 1024);
      byte[] assertion = Files.readAllBytes(assertionFile);
      byte[] encodedKey = readPublicKeyBytes(issuerPublicKeyFile);
      X509Certificate certificate;
      try (var input = Files.newInputStream(certificateFile)) {
        certificate = (X509Certificate) java.security.cert.CertificateFactory
            .getInstance("X.509").generateCertificate(input);
      }
      return verify(assertion, readIssuerKey(encodedKey), actualPodUid, actualPodAddress, certificate,
          Clock.systemUTC());
    } catch (IOException | GeneralSecurityException failure) {
      throw new IllegalStateException("signed owner identity material is missing or invalid", failure);
    }
  }

  private static byte[] readPublicKeyBytes(Path path) throws IOException {
    requireFileSize(path, 4 * 1024);
    String encoded = Files.readString(path, StandardCharsets.US_ASCII)
        .replace("-----BEGIN PUBLIC KEY-----", "")
        .replace("-----END PUBLIC KEY-----", "");
    try {
      return Base64.getMimeDecoder().decode(encoded);
    } catch (IllegalArgumentException malformed) {
      throw invalid();
    }
  }

  private static void requireFileSize(Path path, long maximum) throws IOException {
    long size = Files.size(path);
    if (size < 1 || size > maximum) throw invalid();
  }

  private static PublicKey readIssuerKey(byte[] encoded) throws GeneralSecurityException {
    return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(encoded));
  }

  private static void requireMagic(DataInputStream input) throws IOException {
    byte[] magic = input.readNBytes(MAGIC.length);
    if (!MessageDigest.isEqual(MAGIC, magic)) throw invalid();
  }

  private static void requireSignature(byte[] payload, byte[] signed, PublicKey issuerKey)
      throws GeneralSecurityException {
    Signature verifier = Signature.getInstance("Ed25519");
    verifier.initVerify(issuerKey);
    verifier.update(payload);
    if (!verifier.verify(signed)) throw invalid();
  }

  private static void requirePodIdentity(Claims claims, String actualPodUid,
      String actualPodAddress, X509Certificate certificate, Clock clock) throws CertificateParsingException,
      GeneralSecurityException {
    if (!claims.podUid().equals(actualPodUid) || actualPodUid.isBlank()) throw invalid();
    long now = clock.millis();
    if (claims.notBeforeEpochMillis() > now || claims.expiresAtEpochMillis() <= now
        || claims.expiresAtEpochMillis() - claims.notBeforeEpochMillis() > MAX_VALIDITY_MILLIS) {
      throw invalid();
    }
    certificate.checkValidity(Date.from(clock.instant()));
    if (certificate.getNotBefore().getTime() > claims.notBeforeEpochMillis()
        || certificate.getNotAfter().getTime() < claims.expiresAtEpochMillis()) {
      throw invalid();
    }
    if (!claims.endpoint().getHost().replace("[", "").replace("]", "")
        .equals(actualPodAddress)) throw invalid();
    if (!claims.certificateDigest().equals(certificateDigest(certificate))) throw invalid();
    if (!claims.tlsSan().equals(exactDnsSan(certificate))) throw invalid();
  }

  private static String exactDnsSan(X509Certificate certificate)
      throws CertificateParsingException {
    Collection<List<?>> names = certificate.getSubjectAlternativeNames();
    if (names == null) throw invalid();
    String found = null;
    for (List<?> name : names) {
      if (name.size() < 2 || !Integer.valueOf(2).equals(name.getFirst())) continue;
      if (!(name.get(1) instanceof String dnsName) || found != null) throw invalid();
      found = dnsName;
    }
    if (found == null) throw invalid();
    return found;
  }

  private static ByteKey certificateDigest(X509Certificate certificate)
      throws GeneralSecurityException {
    return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
  }

  private static byte[] encodeClaims(Claims claims) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (var output = new DataOutputStream(bytes)) {
      writeString(output, claims.trustDomain());
      writeString(output, claims.tableGroupId());
      output.writeLong(claims.memberId());
      output.writeLong(claims.incarnation());
      writeString(output, claims.instanceId());
      writeString(output, claims.ownerRouteKey());
      writeString(output, claims.endpoint().toString());
      writeString(output, claims.tlsSan());
      writeString(output, claims.podUid());
      output.writeLong(claims.notBeforeEpochMillis());
      output.writeLong(claims.expiresAtEpochMillis());
      output.write(claims.certificateDigest().bytes());
    }
    return bytes.toByteArray();
  }

  private static Claims decodeClaims(byte[] payload) throws IOException {
    try (var input = new DataInputStream(new ByteArrayInputStream(payload))) {
      Claims claims = new Claims(readString(input), readString(input), input.readLong(),
          input.readLong(), readString(input), readString(input), URI.create(readString(input)),
          readString(input), readString(input), input.readLong(), input.readLong(),
          ByteKey.copyOf(input.readNBytes(32)));
      if (input.available() != 0 || !MessageDigest.isEqual(payload, encodeClaims(claims))) {
        throw invalid();
      }
      return claims;
    }
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    if (bytes.length == 0 || bytes.length > MAX_STRING_BYTES) throw invalid();
    output.writeShort(bytes.length);
    output.write(bytes);
  }

  private static String readString(DataInputStream input) throws IOException {
    int size = input.readUnsignedShort();
    if (size == 0 || size > MAX_STRING_BYTES) throw invalid();
    byte[] bytes = input.readNBytes(size);
    if (bytes.length != size) throw invalid();
    String decoded = new String(bytes, StandardCharsets.UTF_8);
    if (!java.util.Arrays.equals(bytes, decoded.getBytes(StandardCharsets.UTF_8))) throw invalid();
    return decoded;
  }

  private static byte[] readBoundedBytes(DataInputStream input, int maximum) throws IOException {
    int size = input.readInt();
    if (size < 1 || size > maximum || size > input.available()) throw invalid();
    byte[] bytes = input.readNBytes(size);
    if (bytes.length != size) throw invalid();
    return bytes;
  }

  private static byte[] readBoundedShortBytes(DataInputStream input, int maximum) throws IOException {
    int size = input.readUnsignedShort();
    if (size < 1 || size > maximum || size > input.available()) throw invalid();
    byte[] bytes = input.readNBytes(size);
    if (bytes.length != size) throw invalid();
    return bytes;
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("owner identity assertion violates its trust contract");
  }

  /** The signed DNS name carries the binding member key for an exact strong read. */
  public static long memberIdFromTlsSan(String tlsSan) {
    Objects.requireNonNull(tlsSan, "tlsSan");
    int separator = tlsSan.indexOf('.');
    if (separator < 2 || tlsSan.charAt(0) != 'm') throw invalid();
    String encodedMemberId = tlsSan.substring(1, separator);
    try {
      long memberId = Long.parseUnsignedLong(encodedMemberId);
      if (memberId == 0 || !Long.toUnsignedString(memberId).equals(encodedMemberId)) throw invalid();
      return memberId;
    } catch (NumberFormatException malformed) {
      throw invalid();
    }
  }

  public record Claims(String trustDomain, String tableGroupId, long memberId, long incarnation,
      String instanceId, String ownerRouteKey, URI endpoint, String tlsSan, String podUid,
      long notBeforeEpochMillis, long expiresAtEpochMillis, ByteKey certificateDigest) {
    public Claims {
      new DeploymentBinding.Key(trustDomain, tableGroupId, memberId);
      if (incarnation < 1 || memberId == 0 || instanceId == null || instanceId.isBlank()
          || ownerRouteKey == null || !ROUTE_KEY.matcher(ownerRouteKey).matches()
          || endpoint == null || tlsSan == null || podUid == null || podUid.isBlank()
          || notBeforeEpochMillis < 1 || expiresAtEpochMillis <= notBeforeEpochMillis) {
        throw invalid();
      }
      DeploymentBinding.OwnerRoute route = new DeploymentBinding.OwnerRoute(endpoint, tlsSan,
          ownerRouteKey, podUid, certificateDigest);
      if (!route.ownerRouteKey().equals(routeKey(instanceId))) throw invalid();
      if (memberIdFromTlsSan(tlsSan) != memberId) throw invalid();
      certificateDigest = ByteKey.copyOf(certificateDigest.bytes());
    }

    private static String routeKey(String instanceId) {
      try {
        byte[] digest = MessageDigest.getInstance("SHA-256")
            .digest(instanceId.getBytes(StandardCharsets.UTF_8));
        return "~" + Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
      } catch (GeneralSecurityException impossible) {
        throw new IllegalStateException("SHA-256 is unavailable", impossible);
      }
    }

    public DeploymentBinding.OwnerRoute ownerRoute() {
      return new DeploymentBinding.OwnerRoute(endpoint, tlsSan, ownerRouteKey, podUid,
          certificateDigest);
    }
  }
}
