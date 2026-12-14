package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.TestTlsCertificate;
import io.etcdhbase.server.membership.DeploymentBindingAuthorizer;
import io.etcdhbase.server.membership.DeploymentBindingLifecycle;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.server.membership.MemberDirectoryService;
import io.etcdhbase.server.membership.OwnerIdentityAssertion;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.net.URI;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DynamicOwnerForwardingTest {
  private static final String GROUP = "group-a";
  private static final String TRUST = "trust-a";

  @TempDir Path temporaryDirectory;

  @Test
  void resolvesPublishedPodRouteAndAuthenticatesExactPeerCertificate() throws Exception {
    try (TestTlsCertificate oldReplicaCertificate = certificate("old-replica", 1);
         TestTlsCertificate newOwnerCertificate = certificate("new-owner", 2)) {
      var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
      Fixture fixture = new Fixture();
      MemberIdentity oldReplica = fixture.register(1, 1, 23_801, "old-pod-uid",
          oldReplicaCertificate, issuer);
      MemberIdentity newOwner = fixture.register(2, 2, 23_802, "new-pod-uid",
          newOwnerCertificate, issuer);
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(10))) {
        String newOwnerInstance = OwnerIncarnation.newIdForRouteKey(
            newOwner.claims().ownerRouteKey(), newOwner.claims().memberId(),
            newOwner.claims().incarnation());
        DeploymentBinding binding = newOwner.service().resolveOwnerBinding(
            newOwner.claims().memberId(), newOwner.claims().ownerRouteKey(), scope).join()
            .orElseThrow();
        DeploymentBinding.OwnerRoute ownerRoute = binding.ownerRoute().orElseThrow();
        OwnerForwarding.Route route = new OwnerForwarding.Route(newOwnerInstance, 7,
            ownerRoute.endpoint().toASCIIString(), ownerRoute.tlsSan(), Optional.of(ownerRoute),
            Optional.of(DeploymentBindingFence.from(binding)));

        assertEquals("127.0.0.1", ownerRoute.endpoint().getHost());
        assertEquals(newOwner.claims().tlsSan(), route.peerIdentity());
        assertEquals(newOwner.claims().certificateDigest(), ownerRoute.certificateDigest());
        assertEquals(newOwner.claims().podUid(), ownerRoute.podUid());
        assertEquals(newOwner.claims().memberId(),
            OwnerIncarnation.memberIdFromInstance(newOwnerInstance).orElseThrow());
        assertEquals(newOwner.claims().incarnation(),
            OwnerIncarnation.incarnationFromInstance(newOwnerInstance).orElseThrow());
        assertEquals(newOwner.claims().ownerRouteKey(),
            OwnerIncarnation.routeKeyFromInstance(newOwnerInstance));

        DeploymentBinding authenticatedOldReplica = newOwner.service().resolvePeerBinding(
            oldReplica.claims().tlsSan(), oldReplica.claims().certificateDigest(), scope).join()
            .orElseThrow();
        assertEquals(oldReplica.claims().memberId(), authenticatedOldReplica.memberId());
        assertFalse(newOwner.service().resolvePeerBinding(oldReplica.claims().tlsSan(),
            digest(99), scope).join().isPresent());
        assertThrows(IllegalArgumentException.class, () -> new DeploymentBinding.OwnerRoute(
            URI.create("grpc://shared.owner.ns.svc.cluster.local:2380"),
            newOwner.claims().tlsSan(), newOwner.claims().ownerRouteKey(),
            newOwner.claims().podUid(), newOwner.claims().certificateDigest()));
        assertEquals(ownerRoute, route.ownerRoute().orElseThrow());
      }
    }
  }

  @Test
  void stopsResolvingRevokedOwnerForOutboundAndInboundIdentity() throws Exception {
    try (TestTlsCertificate oldReplicaCertificate = certificate("old-replica", 1);
         TestTlsCertificate newOwnerCertificate = certificate("new-owner", 2)) {
      var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
      Fixture fixture = new Fixture();
      fixture.register(1, 1, 23_811, "old-pod-uid",
          oldReplicaCertificate, issuer);
      MemberIdentity newOwner = fixture.register(2, 2, 23_812, "new-pod-uid",
          newOwnerCertificate, issuer);
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(10))) {
        assertTrue(newOwner.service().resolveOwnerBinding(newOwner.claims().memberId(),
            newOwner.claims().ownerRouteKey(), scope).join().isPresent());
        assertTrue(newOwner.service().resolvePeerBinding(newOwner.claims().tlsSan(),
            newOwner.claims().certificateDigest(), scope).join().isPresent());

        newOwner.service().revokeAndWithdraw(newOwner.authorizedIdentity(), scope)
            .toCompletableFuture().join();

        assertFalse(newOwner.service().resolveOwnerBinding(newOwner.claims().memberId(),
            newOwner.claims().ownerRouteKey(), scope).join().isPresent());
        assertFalse(newOwner.service().resolvePeerBinding(newOwner.claims().tlsSan(),
            newOwner.claims().certificateDigest(), scope).join().isPresent());
      }
    }
  }

  private TestTlsCertificate certificate(String commonName, int memberId) throws Exception {
    return TestTlsCertificate.createWithDnsSans(temporaryDirectory, commonName,
        List.of("m" + memberId + "." + commonName + ".owner.ns.svc.cluster.local"));
  }

  private static ByteKey digest(int seed) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) seed);
    return ByteKey.copyOf(bytes);
  }

  private static ByteKey sha256(byte[] value) throws Exception {
    return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(value));
  }

  private record MemberIdentity(OwnerIdentityAssertion.Claims claims,
      MemberDirectoryService service, AuthorizedBackendIdentity authorizedIdentity) {}

  private static final class Fixture {
    private final MemoryBindings bindings = new MemoryBindings();
    private final MemoryDirectories directories = new MemoryDirectories();
    private final MemberDirectoryLifecycle lifecycle = new MemberDirectoryLifecycle(
        directories, bindings, Clock.systemUTC());
    private MemberIdentity register(int memberId, long incarnation, int port, String podUid,
        TestTlsCertificate certificate, KeyPair signingKey) throws Exception {
      String instanceId = "deployment-instance-" + memberId;
      String san = "m" + memberId + "." + (memberId == 1 ? "old-replica" : "new-owner")
          + ".owner.ns.svc.cluster.local";
      long now = System.currentTimeMillis();
      java.security.cert.X509Certificate leaf = certificate(certificate);
      var claims = new OwnerIdentityAssertion.Claims(TRUST, GROUP, memberId, incarnation,
          instanceId, routeKey(instanceId), URI.create("grpc://127.0.0.1:" + port), san,
          podUid, leaf.getNotBefore().getTime(),
          Math.min(now + 120_000, leaf.getNotAfter().getTime()), certificateDigest(leaf));
      byte[] signed = OwnerIdentityAssertion.issue(claims, signingKey.getPrivate());
      var verified = OwnerIdentityAssertion.verify(signed, signingKey.getPublic(), podUid,
          "127.0.0.1", certificate(certificate), Clock.systemUTC());
      var route = verified.ownerRoute();
      var configuration = new DeploymentMemberConfiguration(TRUST, GROUP, memberId, incarnation,
          "provider-" + memberId, "realm-a", "profile-a", digest(3),
          sha256(instanceId.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
          Set.of("read", "write"), List.of(URI.create("https://member-" + memberId
              + ".example:2379")), Optional.of(route), 60_000, verified.expiresAtEpochMillis());
      DeploymentBindingAuthorizer authorizer = (identity, member, scope) ->
          CompletableFuture.completedFuture(digest((int) member.memberId()));
      var bindingLifecycle = new DeploymentBindingLifecycle(bindings, authorizer, configuration);
      var service = new MemberDirectoryService(configuration, bindingLifecycle, lifecycle);
      var identity = new AuthorizedBackendIdentity("provider-" + memberId, "service",
          "context-" + memberId, configuration.authenticationScope(), Set.of(GROUP), 1);
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
        service.registerAndPublish(identity, scope).toCompletableFuture().join();
      }
      return new MemberIdentity(verified, service, identity);
    }

    private static String routeKey(String instanceId) throws Exception {
      ByteKey digest = sha256(instanceId.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      return "~" + java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(digest.bytes());
    }

    private static ByteKey certificateDigest(TestTlsCertificate certificate) throws Exception {
      return certificateDigest(certificate(certificate));
    }

    private static ByteKey certificateDigest(java.security.cert.X509Certificate certificate)
        throws Exception {
      return sha256(certificate.getEncoded());
    }

    private static java.security.cert.X509Certificate certificate(TestTlsCertificate certificate)
        throws Exception {
      try (var input = java.nio.file.Files.newInputStream(certificate.certificate())) {
        return (java.security.cert.X509Certificate) java.security.cert.CertificateFactory
            .getInstance("X.509").generateCertificate(input);
      }
    }
  }

  private static final class MemoryBindings implements DeploymentBindingStore {
    private final Map<DeploymentBinding.Key, DeploymentBinding> values = new HashMap<>();

    @Override
    public synchronized CompletionStage<Optional<DeploymentBinding>> read(
        DeploymentBinding.Key key, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(values.get(key)));
    }

    @Override
    public synchronized CompletionStage<Boolean> compareAndSet(DeploymentBinding.Key key,
        Optional<DeploymentBinding> expected, DeploymentBinding replacement, RequestScope scope) {
      if (!expected.equals(Optional.ofNullable(values.get(key)))) {
        return CompletableFuture.completedFuture(false);
      }
      values.put(key, replacement);
      return CompletableFuture.completedFuture(true);
    }
  }

  private static final class MemoryDirectories implements MemberDirectoryStore {
    private final Map<String, Root> roots = new HashMap<>();
    private final Map<PageKey, Page> pages = new HashMap<>();

    @Override
    public synchronized CompletableFuture<Optional<Root>> readRoot(String group, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(roots.get(group)));
    }

    @Override
    public synchronized CompletableFuture<CreateResult> createPageIfAbsent(Page page,
        RequestScope scope) {
      PageKey key = PageKey.from(page);
      Page current = pages.putIfAbsent(key, page);
      return CompletableFuture.completedFuture(current == null ? CreateResult.CREATED
          : current.equals(page) ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public synchronized CompletableFuture<Optional<Page>> readPage(String group, long generation,
        ByteKey generationId, int pageIndex, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(
          pages.get(new PageKey(group, generation, generationId, pageIndex))));
    }

    @Override
    public synchronized CompletableFuture<Boolean> compareAndSetRoot(String group,
        Optional<Root> expected, Root replacement, RequestScope scope) {
      if (!expected.equals(Optional.ofNullable(roots.get(group)))) {
        return CompletableFuture.completedFuture(false);
      }
      roots.put(group, replacement);
      return CompletableFuture.completedFuture(true);
    }

    private record PageKey(String tableGroupId, long generation, ByteKey generationId, int index) {
      private static PageKey from(Page page) {
        return new PageKey(page.tableGroupId(), page.generation(), page.generationId(), page.pageIndex());
      }
    }
  }
}
