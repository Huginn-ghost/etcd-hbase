package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.internal.v1.ForwardMutationRequest;
import io.etcdhbase.grpc.internal.v1.ForwardMutationResponse;
import io.etcdhbase.grpc.internal.v1.InternalOwnerServiceGrpc;
import io.etcdhbase.server.TestTlsCertificate;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.membership.DeploymentBindingAuthorizer;
import io.etcdhbase.server.membership.DeploymentBindingLifecycle;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.server.membership.MemberDirectoryService;
import io.etcdhbase.server.membership.OwnerIdentityAssertion;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.grpc.Attributes;
import io.grpc.Server;
import io.grpc.ServerTransportFilter;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DynamicOwnerForwardingTest {
  private static final String GROUP = "group-a";
  private static final String TRUST = "trust-a";

  @TempDir Path temporaryDirectory;

  @Test
  void reproducesStatusDigestMissWhileTheCurrentOwnerBindingIsReadable() throws Exception {
    try (TestTlsCertificate ownerCertificate = certificate("new-owner", 2)) {
      var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
      Fixture fixture = new Fixture();
      MemberIdentity owner = fixture.register(2, 2, 23_802, "new-pod-uid",
          ownerCertificate, issuer);
      String ownerInstance = OwnerIncarnation.newIdForRouteKey(
          owner.claims().ownerRouteKey(), owner.claims().memberId(), owner.claims().incarnation());

      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
        OptionalLong oldStatusLookup = fixture.lifecycle.memberIdForInstanceDigest(GROUP,
            OwnerIncarnation.digestFromInstance(ownerInstance).orElseThrow(), scope).join();
        DeploymentBinding currentBinding = owner.service().resolveOwnerBinding(
            owner.claims().memberId(), owner.claims().ownerRouteKey(), scope).join().orElseThrow();

        assertFalse(oldStatusLookup.isPresent());
        assertEquals(owner.claims().memberId(), currentBinding.memberId());
      }
    }
  }

  @Test
  void resolvesOnlyTheCurrentDynamicOwnerIncarnationForStatus() throws Exception {
    try (TestTlsCertificate replicaCertificate = certificate("old-replica", 1);
         TestTlsCertificate ownerCertificate = certificate("new-owner", 2)) {
      var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
      Fixture fixture = new Fixture();
      MemberIdentity owner = fixture.register(2, 2, 23_802, "new-pod-uid",
          ownerCertificate, issuer);
      Path trustedCa = writeTrustedCertificate(ownerCertificate);
      try (OwnerForwardingRuntime forwarding = dynamicStatusForwardingRuntime(
          replicaCertificate, trustedCa)) {
        forwarding.register(GROUP, (peer, request, scope) -> CompletableFuture.completedFuture(
            new OwnerForwarding.Unknown(io.etcdhbase.core.error.BackendFailure.Category.UNAVAILABLE)),
            owner.service());
        String current = OwnerIncarnation.newIdForRouteKey(owner.claims().ownerRouteKey(),
            owner.claims().memberId(), owner.claims().incarnation());
        String staleIncarnation = OwnerIncarnation.newIdForRouteKey(owner.claims().ownerRouteKey(),
            owner.claims().memberId(), owner.claims().incarnation() + 1);
        String mismatchedMember = OwnerIncarnation.newIdForRouteKey(owner.claims().ownerRouteKey(),
            owner.claims().memberId() + 1, owner.claims().incarnation());

        try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
          assertEquals(OptionalLong.of(owner.claims().memberId()), forwarding
              .resolveStatusOwnerMemberId(GROUP, current, scope).join());
          assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP, staleIncarnation, scope)
              .join().isPresent());
          assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP, mismatchedMember, scope)
              .join().isPresent());
        }

        try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
          owner.service().revokeAndWithdraw(owner.authorizedIdentity(), scope)
              .toCompletableFuture().join();
        }
        try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
          CompletionException failure = assertThrows(CompletionException.class,
              () -> forwarding.resolveStatusOwnerMemberId(GROUP, current, scope).join());
          assertInstanceOf(MemberDirectoryLifecycle.DirectoryFailure.class, failure.getCause());
        }
      }
    }
  }

  @Test
  void resolvesStaticStatusMembersFromExplicitIdsOrLegacySanMappings() throws Exception {
    try (TestTlsCertificate localCertificate = certificate("local-owner", 1)) {
      Path trustedCa = writeTrustedCertificate(localCertificate);
      var knownPeers = List.of(
          new M3RuntimeConfiguration.OwnerPeer("local", "127.0.0.1", 23_801,
              "m1.local-owner.owner.ns.svc.cluster.local"),
          new M3RuntimeConfiguration.OwnerPeer("remote", "127.0.0.1", 23_802,
              "m2.remote-owner.owner.ns.svc.cluster.local"),
          new M3RuntimeConfiguration.OwnerPeer("explicit", "127.0.0.1", 23_804,
              "replica-without-member-san.example", "4"),
          new M3RuntimeConfiguration.OwnerPeer("unmapped", "127.0.0.1", 23_807,
              "unmapped-owner.example"),
          new M3RuntimeConfiguration.OwnerPeer("malformed", "127.0.0.1", 23_806,
              "m3.bad-.example"));
      try (OwnerForwardingRuntime forwarding = staticForwardingRuntime(
          localCertificate, trustedCa, knownPeers);
           var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
        assertEquals(OptionalLong.of(1), forwarding.resolveStatusOwnerMemberId(
            GROUP, OwnerIncarnation.newId("local"), scope).join());
        assertEquals(OptionalLong.of(2), forwarding.resolveStatusOwnerMemberId(
            GROUP, OwnerIncarnation.newId("remote"), scope).join());
        assertEquals(OptionalLong.of(4), forwarding.resolveStatusOwnerMemberId(
            GROUP, OwnerIncarnation.newId("explicit"), scope).join());
        assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP,
            OwnerIncarnation.newId("unmapped"), scope).join().isPresent());
        assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP,
            OwnerIncarnation.newId("malformed"), scope).join().isPresent());
        assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP,
            OwnerIncarnation.newId("removed-peer"), scope).join().isPresent());
        String mismatched = OwnerIncarnation.newIdForRouteKey(
            OwnerIncarnation.routeKey("remote"), 3, 1);
        assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP, mismatched, scope)
            .join().isPresent());
      }
      List<M3RuntimeConfiguration.OwnerPeer> ambiguousPeers = new ArrayList<>(knownPeers);
      ambiguousPeers.add(new M3RuntimeConfiguration.OwnerPeer("other-remote", "127.0.0.1",
          23_805, "m2.other-owner.owner.ns.svc.cluster.local"));
      try (OwnerForwardingRuntime forwarding = staticForwardingRuntime(
          localCertificate, trustedCa, ambiguousPeers);
           var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
        assertFalse(forwarding.resolveStatusOwnerMemberId(GROUP,
            OwnerIncarnation.newId("remote"), scope).join().isPresent());
      }
    }
  }

  private OwnerForwardingRuntime staticForwardingRuntime(TestTlsCertificate localCertificate,
      Path trustedCa, List<M3RuntimeConfiguration.OwnerPeer> peers) throws IOException {
    var settings = new M3RuntimeConfiguration.OwnerForwardingSettings("127.0.0.1", 23_890,
        localCertificate.certificate().toString(), localCertificate.privateKey().toString(),
        trustedCa.toString(), peers);
    return new OwnerForwardingRuntime("local", settings,
        new OwnerForwardingRuntime.RequestLimits(65_536, 1, 262_144), 5_000, 5_000);
  }

  private OwnerForwardingRuntime dynamicStatusForwardingRuntime(
      TestTlsCertificate localCertificate, Path trustedCa) throws IOException {
    var identity = new M3RuntimeConfiguration.OwnerIdentitySettings(
        temporaryDirectory.resolve("assertions").toString(),
        temporaryDirectory.resolve("issuer-public.pem").toString(), "POD_UID", "POD_IP");
    var settings = new M3RuntimeConfiguration.OwnerForwardingSettings("127.0.0.1", 23_891,
        localCertificate.certificate().toString(), localCertificate.privateKey().toString(),
        trustedCa.toString(), List.of(), identity);
    return new OwnerForwardingRuntime("replica", settings,
        new OwnerForwardingRuntime.RequestLimits(65_536, 1, 262_144), 5_000, 5_000);
  }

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

  @Test
  void reusesStableRouteAndReconnectsForEndpointOrCertificateChanges() throws Exception {
    String ownerSan = "m2.new-owner.owner.ns.svc.cluster.local";
    try (TestTlsCertificate oldReplicaCertificate = certificate("old-replica", 1);
         TestTlsCertificate ownerCertificate = TestTlsCertificate.createWithDnsSans(
             temporaryDirectory, "new-owner", List.of(ownerSan));
         TestTlsCertificate rotatedOwnerCertificate = TestTlsCertificate.createWithDnsSans(
             temporaryDirectory, "new-owner-rotated", List.of(ownerSan));
         var endpoints = new OwnerEndpoints(oldReplicaCertificate)) {
      KeyPair issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
      Fixture fixture = new Fixture();
      MemberIdentity oldReplica = fixture.register(1, 1, freePort(), "old-pod-uid",
          oldReplicaCertificate, issuer);
      TargetEndpoint endpointA = endpoints.start(ownerCertificate, 0, "endpoint-a");
      TargetEndpoint endpointB = endpoints.start(ownerCertificate, 0, "endpoint-b");
      MemberIdentity ownerA = fixture.register(2, 2, endpointA.port(), "new-pod-uid",
          ownerCertificate, issuer);
      Path trustedCa = writeTrustedCertificate(ownerCertificate);

      try (OwnerForwardingRuntime forwarding = dynamicForwardingRuntime(
          oldReplicaCertificate, trustedCa)) {
        forwarding.register(GROUP, (peer, request, scope) ->
            CompletableFuture.completedFuture(new OwnerForwarding.Unknown(
                io.etcdhbase.core.error.BackendFailure.Category.UNAVAILABLE)), oldReplica.service());
        forwarding.start();
        MemberIdentity ownerB = verifyEndpointChange(fixture, forwarding, ownerA,
            ownerCertificate, issuer, endpointA, endpointB);
        verifyCertificateChange(fixture, forwarding, ownerB, rotatedOwnerCertificate,
            issuer, trustedCa, endpoints, endpointB);
      }
    }
  }

  private static MemberIdentity verifyEndpointChange(Fixture fixture,
      OwnerForwardingRuntime forwarding, MemberIdentity ownerA,
      TestTlsCertificate ownerCertificate, KeyPair issuer,
      TargetEndpoint endpointA, TargetEndpoint endpointB) throws Exception {
    OwnerForwarding.Route routeA = routeFor(ownerA, 7);
    assertEquals("endpoint-a", send(forwarding, routeA));
    renewOwner(ownerA);
    OwnerForwarding.Route renewedRouteA = routeFor(ownerA, 7);
    assertSameRouteIdentity(routeA, renewedRouteA);
    assertNotEquals(routeA.bindingFence().orElseThrow().version(),
        renewedRouteA.bindingFence().orElseThrow().version());
    assertEquals("endpoint-a", send(forwarding, renewedRouteA));
    assertEquals(2, endpointA.calls().get());
    assertEquals(1, endpointA.connections().get(), "binding renewal should reuse the channel");
    assertEquals(0, endpointB.calls().get());

    MemberIdentity ownerB = replaceOwner(fixture, ownerA, 3, endpointB.port(),
        ownerCertificate, issuer);
    OwnerForwarding.Route routeB = routeFor(ownerB, 7);
    assertSameRouteIdentity(routeA, routeB);
    assertNotEquals(routeA.ownerInstance(), routeB.ownerInstance());
    assertNotEquals(routeA.endpointId(), routeB.endpointId());
    assertEquals("endpoint-b", send(forwarding, routeB));
    assertTrue(endpointA.awaitTransportTermination(), "the old route channel should be closed");
    assertEquals(2, endpointA.calls().get(), "the stale endpoint must not receive the new route");
    assertEquals(1, endpointA.connections().get());
    assertEquals(1, endpointB.calls().get());
    assertEquals(1, endpointB.connections().get());
    return ownerB;
  }

  private static void verifyCertificateChange(Fixture fixture,
      OwnerForwardingRuntime forwarding, MemberIdentity ownerB,
      TestTlsCertificate rotatedCertificate, KeyPair issuer, Path trustedCa,
      OwnerEndpoints endpoints, TargetEndpoint endpointB) throws Exception {
    OwnerForwarding.Route routeB = routeFor(ownerB, 7);
    endpointB.close();
    TargetEndpoint endpointC = endpoints.start(rotatedCertificate, endpointB.port(),
        "rotated-certificate");
    MemberIdentity ownerC = replaceOwner(fixture, ownerB, 4, endpointC.port(),
        rotatedCertificate, issuer);
    Files.copy(rotatedCertificate.certificate(), trustedCa, StandardCopyOption.REPLACE_EXISTING);

    OwnerForwarding.Route routeC = routeFor(ownerC, 7);
    assertEquals(routeB.ownerRoute().orElseThrow().ownerRouteKey(),
        routeC.ownerRoute().orElseThrow().ownerRouteKey());
    assertEquals(routeB.ownerRoute().orElseThrow().endpoint(),
        routeC.ownerRoute().orElseThrow().endpoint());
    assertNotEquals(routeB.ownerInstance(), routeC.ownerInstance());
    assertNotEquals(routeB.ownerRoute().orElseThrow().certificateDigest(),
        routeC.ownerRoute().orElseThrow().certificateDigest());
    assertEquals("rotated-certificate", send(forwarding, routeC));
    assertEquals(1, endpointC.calls().get());
  }

  private Path writeTrustedCertificate(TestTlsCertificate certificate) throws IOException {
    Path trustedCa = temporaryDirectory.resolve("dynamic-owner-trusted-ca.pem");
    Files.copy(certificate.certificate(), trustedCa, StandardCopyOption.REPLACE_EXISTING);
    return trustedCa;
  }

  private OwnerForwardingRuntime dynamicForwardingRuntime(
      TestTlsCertificate localCertificate, Path trustedCa) throws IOException {
    Path assertions = temporaryDirectory.resolve("assertions");
    Path issuerKey = temporaryDirectory.resolve("issuer-public.pem");
    var identity = new M3RuntimeConfiguration.OwnerIdentitySettings(
        assertions.toString(), issuerKey.toString(), "POD_UID", "POD_IP");
    var settings = new M3RuntimeConfiguration.OwnerForwardingSettings("127.0.0.1", freePort(),
        localCertificate.certificate().toString(), localCertificate.privateKey().toString(),
        trustedCa.toString(), List.of(), identity);
    return new OwnerForwardingRuntime("old-replica", settings,
        new OwnerForwardingRuntime.RequestLimits(65_536, 1, 262_144), 5_000, 5_000);
  }

  private static MemberIdentity replaceOwner(Fixture fixture, MemberIdentity current,
      long incarnation, int port, TestTlsCertificate certificate, KeyPair issuer) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      current.service().revokeAndWithdraw(current.authorizedIdentity(), scope)
          .toCompletableFuture().join();
    }
    return fixture.register(Math.toIntExact(current.claims().memberId()), incarnation, port,
        current.claims().podUid(), certificate, issuer);
  }

  private static void renewOwner(MemberIdentity owner) {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      owner.service().renewAndPublish(owner.authorizedIdentity(), scope)
          .toCompletableFuture().join();
    }
  }

  private static OwnerForwarding.Route routeFor(MemberIdentity identity, long ownerEpoch) {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      var claims = identity.claims();
      DeploymentBinding binding = identity.service().resolveOwnerBinding(
          claims.memberId(), claims.ownerRouteKey(), scope).join().orElseThrow();
      DeploymentBinding.OwnerRoute ownerRoute = binding.ownerRoute().orElseThrow();
      String ownerInstance = OwnerIncarnation.newIdForRouteKey(
          claims.ownerRouteKey(), claims.memberId(), claims.incarnation());
      return new OwnerForwarding.Route(ownerInstance, ownerEpoch,
          ownerRoute.endpoint().toASCIIString(), ownerRoute.tlsSan(), Optional.of(ownerRoute),
          Optional.of(DeploymentBindingFence.from(binding)));
    }
  }

  private static String send(OwnerForwardingRuntime forwarding, OwnerForwarding.Route route) {
    ByteKey operation = ByteKey.copyOf(new byte[] {0x21, 0x03});
    long timeoutNanos = TimeUnit.SECONDS.toNanos(10);
    MutationForwardRequest request = new MutationForwardRequest(GROUP, InvocationId.create(),
        MutationForwardRequest.digest(GROUP, operation), digest(4), ByteKey.copyOf(new byte[] {5}),
        route.ownerEpoch(), timeoutNanos, 0, operation);
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      OwnerForwarding.Reply reply = forwarding.sendOnce(
          route, request.forwardedOnce(route.ownerEpoch(), timeoutNanos), scope).join();
      OwnerForwarding.Completed completed = assertInstanceOf(OwnerForwarding.Completed.class, reply);
      return new String(completed.operationResult(), StandardCharsets.UTF_8);
    }
  }

  private static void assertSameRouteIdentity(
      OwnerForwarding.Route first, OwnerForwarding.Route second) {
    assertEquals(first.ownerRoute().orElseThrow().ownerRouteKey(),
        second.ownerRoute().orElseThrow().ownerRouteKey());
    assertEquals(first.ownerRoute().orElseThrow().certificateDigest(),
        second.ownerRoute().orElseThrow().certificateDigest());
    assertEquals(first.peerIdentity(), second.peerIdentity());
  }

  private static int freePort() throws IOException {
    try (var socket = new ServerSocket(0)) {
      return socket.getLocalPort();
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

  private static ByteKey deploymentInstanceDigest(String instanceId) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    digest.update("etcd-hbase/m5/deployment-instance/v1".getBytes(StandardCharsets.US_ASCII));
    byte[] instance = instanceId.getBytes(StandardCharsets.UTF_8);
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(instance.length).array());
    digest.update(instance);
    return ByteKey.copyOf(digest.digest());
  }

  private record MemberIdentity(OwnerIdentityAssertion.Claims claims,
      MemberDirectoryService service, AuthorizedBackendIdentity authorizedIdentity) {}

  private static final class OwnerEndpoints implements AutoCloseable {
    private final TestTlsCertificate trustedClient;
    private final List<TargetEndpoint> endpoints = new ArrayList<>();

    private OwnerEndpoints(TestTlsCertificate trustedClient) {
      this.trustedClient = trustedClient;
    }

    private TargetEndpoint start(TestTlsCertificate certificate, int requestedPort,
        String result) throws Exception {
      int port = requestedPort == 0 ? freePort() : requestedPort;
      AtomicInteger connections = new AtomicInteger();
      CountDownLatch transportTerminated = new CountDownLatch(1);
      var tls = GrpcSslContexts.configure(SslContextBuilder.forServer(
              certificate.certificate().toFile(), certificate.privateKey().toFile())
          .trustManager(trustedClient.certificate().toFile())
          .clientAuth(ClientAuth.REQUIRE)).build();
      AtomicInteger calls = new AtomicInteger();
      var service = new InternalOwnerServiceGrpc.InternalOwnerServiceImplBase() {
        @Override
        public void forwardMutation(ForwardMutationRequest request,
            StreamObserver<ForwardMutationResponse> responseObserver) {
          calls.incrementAndGet();
          responseObserver.onNext(ForwardMutationResponse.newBuilder()
              .setOutcome(ForwardMutationResponse.Outcome.COMPLETED)
              .setOperationResult(ByteString.copyFromUtf8(result)).build());
          responseObserver.onCompleted();
        }
      };
      var transportFilter = new ServerTransportFilter() {
        @Override
        public Attributes transportReady(Attributes transportAttributes) {
          connections.incrementAndGet();
          return transportAttributes;
        }

        @Override
        public void transportTerminated(Attributes transportAttributes) {
          transportTerminated.countDown();
        }
      };
      Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
          .sslContext(tls).addTransportFilter(transportFilter).addService(service).build().start();
      TargetEndpoint endpoint = new TargetEndpoint(server, port, calls, connections,
          transportTerminated);
      endpoints.add(endpoint);
      return endpoint;
    }

    @Override
    public void close() throws Exception {
      Exception failure = null;
      for (int index = endpoints.size() - 1; index >= 0; index--) {
        try {
          endpoints.get(index).close();
        } catch (Exception cleanupFailure) {
          if (failure == null) failure = cleanupFailure;
          else failure.addSuppressed(cleanupFailure);
        }
      }
      if (failure != null) throw failure;
    }
  }

  private static final class TargetEndpoint implements AutoCloseable {
    private final Server server;
    private final int port;
    private final AtomicInteger calls;
    private final AtomicInteger connections;
    private final CountDownLatch transportTerminated;
    private boolean closed;

    private TargetEndpoint(Server server, int port, AtomicInteger calls,
        AtomicInteger connections, CountDownLatch transportTerminated) {
      this.server = server;
      this.port = port;
      this.calls = calls;
      this.connections = connections;
      this.transportTerminated = transportTerminated;
    }

    private int port() { return port; }
    private AtomicInteger calls() { return calls; }
    private AtomicInteger connections() { return connections; }
    private boolean awaitTransportTermination() throws InterruptedException {
      return transportTerminated.await(5, TimeUnit.SECONDS);
    }

    @Override
    public synchronized void close() throws InterruptedException {
      if (closed) return;
      closed = true;
      server.shutdown();
      try {
        if (server.awaitTermination(5, TimeUnit.SECONDS)) return;
        server.shutdownNow();
        if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
          throw new IllegalStateException("owner target server did not stop");
        }
      } catch (InterruptedException interrupted) {
        server.shutdownNow();
        Thread.currentThread().interrupt();
        throw interrupted;
      }
    }
  }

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
          deploymentInstanceDigest(instanceId),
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
