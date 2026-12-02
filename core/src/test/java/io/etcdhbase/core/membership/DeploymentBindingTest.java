package io.etcdhbase.core.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DeploymentBindingTest {
  private static final long EXPIRY = 1_700_000_000_000L;
  private static final URI CLIENT_URL = URI.create("https://member.example");

  @Test
  void requires32ByteDigestsForAllIdentityFields() {
    ByteKey digest = digest(1, 32);
    assertThrows(IllegalArgumentException.class,
        () -> withDigests(digest(1, 31), digest, digest));
    assertThrows(IllegalArgumentException.class,
        () -> withDigests(digest, digest(2, 33), digest));
    assertThrows(IllegalArgumentException.class,
        () -> withDigests(digest, digest, digest(3, 0)));
    assertEquals(32, activeBinding().datasetDigest().length());
  }

  @Test
  void validatesConfiguredIdentifiersAndNonBlankPermissions() {
    DeploymentBinding valid = activeBinding();
    assertThrows(IllegalArgumentException.class,
        () -> create("1trust", "group-a", 42, 3, valid.datasetDigest(),
            valid.backendIdentityDigest(), valid.instanceDigest(), valid.permissions(),
            valid.clientUrls(), EXPIRY, 1, DeploymentBinding.Phase.ACTIVE));
    assertThrows(IllegalArgumentException.class,
        () -> create("trust-a", "g".repeat(65), 42, 3, valid.datasetDigest(),
            valid.backendIdentityDigest(), valid.instanceDigest(), valid.permissions(),
            valid.clientUrls(), EXPIRY, 1, DeploymentBinding.Phase.ACTIVE));
    assertThrows(IllegalArgumentException.class, () -> withPermissions(Set.of(" \t\n")));

    String scopedPermission = "permission/with:a-scope-" + "x".repeat(80);
    assertEquals(Set.of(scopedPermission), withPermissions(Set.of(scopedPermission)).permissions());
  }

  @Test
  void copiesCollectionsAndExposesOnlyUnmodifiableViews() {
    Set<String> sourcePermissions = new HashSet<>(Set.of("read"));
    List<URI> sourceUrls = new ArrayList<>(List.of(CLIENT_URL));
    DeploymentBinding binding = withCollections(sourcePermissions, sourceUrls);

    sourcePermissions.add("write");
    sourceUrls.add(URI.create("https://second.example"));

    assertEquals(Set.of("read"), binding.permissions());
    assertEquals(List.of(CLIENT_URL), binding.clientUrls());
    assertThrows(UnsupportedOperationException.class, () -> binding.permissions().add("write"));
    assertThrows(UnsupportedOperationException.class,
        () -> binding.clientUrls().add(URI.create("https://third.example")));
  }

  @Test
  void acceptsOnlyAbsoluteHttpEndpointsWithoutCredentialsQueryOrFragment() {
    assertEquals(List.of(URI.create("http://member-a.example"), CLIENT_URL),
        withClientUrls(List.of(URI.create("http://member-a.example"), CLIENT_URL)).clientUrls());

    List<URI> invalidUrls = List.of(
        URI.create("/member"),
        URI.create("ftp://member.example"),
        URI.create("file:///tmp/member"),
        URI.create("http:member.example"),
        URI.create("https://user:secret@member.example"),
        URI.create("https://member.example?token=secret"),
        URI.create("https://member.example/#private"));
    for (URI invalidUrl : invalidUrls) {
      assertThrows(IllegalArgumentException.class, () -> withClientUrls(List.of(invalidUrl)),
          invalidUrl.toString());
    }
    assertThrows(IllegalArgumentException.class, () -> withClientUrls(List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> withClientUrls(List.of(CLIENT_URL, CLIENT_URL)));
  }

  @Test
  void doesNotImposeUnspecifiedPermissionUrlCountOrUrlLengthCaps() {
    Set<String> permissions = new HashSet<>();
    for (int index = 0; index < 40; index++) {
      permissions.add("scope:" + index);
    }

    List<URI> clientUrls = new ArrayList<>();
    for (int index = 0; index < 20; index++) {
      clientUrls.add(URI.create("https://member" + index + ".example"));
    }
    URI longUrl = URI.create("https://member.example/" + "p".repeat(4096));
    clientUrls.add(longUrl);

    DeploymentBinding binding = withCollections(permissions, clientUrls);

    assertEquals(40, binding.permissions().size());
    assertEquals(21, binding.clientUrls().size());
    assertEquals(longUrl, binding.clientUrls().get(20));
  }

  @Test
  void treatsTheExpiryInstantAsExpiredAndNotAcceptingNewOperations() {
    DeploymentBinding binding = activeBinding();
    long expiry = binding.expiresAtEpochMillis();

    assertFalse(binding.isExpiredAt(expiry - 1));
    assertTrue(binding.acceptsNewOperationsAt(expiry - 1));
    assertTrue(binding.isExpiredAt(expiry));
    assertFalse(binding.acceptsNewOperationsAt(expiry));
    assertTrue(binding.isExpiredAt(expiry + 1));
  }

  @Test
  void renewalExtendsExpiryAndPreservesIdentityAndPermissions() {
    DeploymentBinding original = activeBinding();
    DeploymentBinding renewed = original.renew(EXPIRY + 1_000);

    assertEquals(original.trustDomain(), renewed.trustDomain());
    assertEquals(original.tableGroupId(), renewed.tableGroupId());
    assertEquals(original.memberId(), renewed.memberId());
    assertEquals(original.incarnation(), renewed.incarnation());
    assertEquals(original.datasetDigest(), renewed.datasetDigest());
    assertEquals(original.backendIdentityDigest(), renewed.backendIdentityDigest());
    assertEquals(original.instanceDigest(), renewed.instanceDigest());
    assertEquals(original.permissions(), renewed.permissions());
    assertEquals(original.clientUrls(), renewed.clientUrls());
    assertEquals(EXPIRY + 1_000, renewed.expiresAtEpochMillis());
    assertEquals(original.version() + 1, renewed.version());
    assertEquals(DeploymentBinding.Phase.ACTIVE, renewed.phase());

    assertThrows(IllegalArgumentException.class, () -> original.renew(EXPIRY));
    assertThrows(IllegalArgumentException.class, () -> original.renew(EXPIRY - 1));
  }

  @Test
  void permitsOnlyMonotoneRevocationTransitionsAndNeverRevives() {
    DeploymentBinding active = activeBinding();
    DeploymentBinding revoking = active.beginRevocation();
    assertEquals(DeploymentBinding.Phase.REVOKING, revoking.phase());
    assertEquals(active.version() + 1, revoking.version());
    assertFalse(revoking.acceptsNewOperationsAt(EXPIRY - 1));

    DeploymentBinding revoked = revoking.completeRevocation();
    assertEquals(DeploymentBinding.Phase.REVOKED, revoked.phase());
    assertEquals(revoking.version() + 1, revoked.version());
    assertFalse(revoked.acceptsNewOperationsAt(EXPIRY - 1));

    assertThrows(IllegalStateException.class, active::completeRevocation);
    assertThrows(IllegalStateException.class, revoking::beginRevocation);
    assertThrows(IllegalStateException.class, () -> revoking.renew(EXPIRY + 1));
    assertThrows(IllegalStateException.class, revoked::beginRevocation);
    assertThrows(IllegalStateException.class, revoked::completeRevocation);
    assertThrows(IllegalStateException.class, () -> revoked.renew(EXPIRY + 1));
  }

  @Test
  void rejectsVersionOverflowInsteadOfWrapping() {
    DeploymentBinding activeAtMaxVersion = withVersion(Long.MAX_VALUE, DeploymentBinding.Phase.ACTIVE);
    assertThrows(IllegalStateException.class, activeAtMaxVersion::beginRevocation);
    assertThrows(IllegalStateException.class, () -> activeAtMaxVersion.renew(EXPIRY + 1));

    DeploymentBinding revokingAtMaxVersion =
        withVersion(Long.MAX_VALUE, DeploymentBinding.Phase.REVOKING);
    assertThrows(IllegalStateException.class, revokingAtMaxVersion::completeRevocation);
  }

  @Test
  void redactsIdentityPermissionsUrlsAndDigestsFromToString() {
    DeploymentBinding binding = create("trust-secret", "group-secret", 42, 3,
        digest(0x11, 32), digest(0x22, 32), digest(0x33, 32), Set.of("permission-secret"),
        List.of(URI.create("https://private.example")), EXPIRY, 1,
        DeploymentBinding.Phase.ACTIVE);

    String rendered = binding.toString();

    assertFalse(rendered.contains("trust-secret"));
    assertFalse(rendered.contains("group-secret"));
    assertFalse(rendered.contains("permission-secret"));
    assertFalse(rendered.contains("private.example"));
    assertTrue(rendered.contains("<redacted>"));
  }

  private static DeploymentBinding activeBinding() {
    return create("trust-a", "group-a", 42, 3, digest(1, 32), digest(2, 32), digest(3, 32),
        Set.of("read"), List.of(CLIENT_URL), EXPIRY, 1, DeploymentBinding.Phase.ACTIVE);
  }

  private static DeploymentBinding withDigests(
      ByteKey datasetDigest, ByteKey backendDigest, ByteKey instanceDigest) {
    return create("trust-a", "group-a", 42, 3, datasetDigest, backendDigest, instanceDigest,
        Set.of("read"), List.of(CLIENT_URL), EXPIRY, 1, DeploymentBinding.Phase.ACTIVE);
  }

  private static DeploymentBinding withPermissions(Set<String> permissions) {
    return withCollections(permissions, List.of(CLIENT_URL));
  }

  private static DeploymentBinding withClientUrls(List<URI> clientUrls) {
    return withCollections(Set.of("read"), clientUrls);
  }

  private static DeploymentBinding withCollections(Set<String> permissions, List<URI> clientUrls) {
    return create("trust-a", "group-a", 42, 3, digest(1, 32), digest(2, 32), digest(3, 32),
        permissions, clientUrls, EXPIRY, 1, DeploymentBinding.Phase.ACTIVE);
  }

  private static DeploymentBinding withVersion(long version, DeploymentBinding.Phase phase) {
    return create("trust-a", "group-a", 42, 3, digest(1, 32), digest(2, 32), digest(3, 32),
        Set.of("read"), List.of(CLIENT_URL), EXPIRY, version, phase);
  }

  private static DeploymentBinding create(
      String trustDomain,
      String tableGroupId,
      long memberId,
      long incarnation,
      ByteKey datasetDigest,
      ByteKey backendIdentityDigest,
      ByteKey instanceDigest,
      Set<String> permissions,
      List<URI> clientUrls,
      long expiresAtEpochMillis,
      long version,
      DeploymentBinding.Phase phase) {
    return new DeploymentBinding(trustDomain, tableGroupId, memberId, incarnation, datasetDigest,
        backendIdentityDigest, instanceDigest, permissions, clientUrls, expiresAtEpochMillis,
        version, phase);
  }

  private static ByteKey digest(int fill, int length) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }
}
