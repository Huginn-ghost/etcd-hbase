package io.etcdhbase.server.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.membership.MemberDirectoryStore.CreateResult;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.storage.HBaseDeploymentBindingStore;
import io.etcdhbase.hbase.storage.HBaseMemberDirectoryStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.M3TestEnvironment;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.server.auth.J50DeploymentBindingAuthorizer;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Real HBase proof that a stale root published after durable revocation is never served. */
@Timeout(600)
class J54MemberDirectoryRevocationIT {
  private static final Duration REQUEST_TIMEOUT = Duration.ofMinutes(5);
  private static final long BINDING_TTL_MILLIS = Duration.ofMinutes(30).toMillis();

  @Test
  void durableRevocationBetweenFenceReadAndRootCasMakesStalePublicationUnreadable()
      throws Exception {
    try (var environment = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY);
        var scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      RevocationRaceFixture fixture = prepareRevocationRace(environment, scope);
      try {
        awaitPausedRootCasAndVerifyPending(fixture);
        revokeMemberAndVerifyDurableFence(fixture, environment, scope);
        rejectStalePublicationAndDirectoryRead(fixture, scope);
        publishReplacementAndVerifyRecovery(fixture, environment, scope);
      } finally {
        resumeRootCasAndDrainPublication(fixture);
      }
    }
  }

  private static RevocationRaceFixture prepareRevocationRace(
      M3TestEnvironment environment, RequestScope scope) throws Exception {
    HBaseBackendIdentityProvider identities = assertInstanceOf(
        HBaseBackendIdentityProvider.class, environment.factory());
    AsyncConnection connection = await(environment.factory().connectionFor(environment.identity()));
    TableDescriptor descriptor = await(
        connection.getAdmin().getDescriptor(environment.system().table()));
    TableDescriptor withBinding = environment.system()
        .withDeploymentBindingCapability(descriptor);
    TableDescriptor enabled = environment.system().withMemberDirectoryCapability(withBinding);
    await(connection.getAdmin().modifyTable(enabled));

    HBaseSystemRecordStore records = await(HBaseSystemRecordStore.open(
        environment.factory(), environment.identity(), environment.system(), scope));
    var bindings = new HBaseDeploymentBindingStore(records);
    var durableDirectory = new HBaseMemberDirectoryStore(records);
    var pausedDirectory = new PausingRootCasStore(durableDirectory);
    var configuration = configuration(17, 2);
    var authorizer = new J50DeploymentBindingAuthorizer(identities);
    var bindingLifecycle = new DeploymentBindingLifecycle(bindings, authorizer, configuration);
    var directoryLifecycle = new MemberDirectoryLifecycle(
        pausedDirectory, bindings, Clock.systemUTC());
    var members = new MemberDirectoryService(
        configuration, bindingLifecycle, directoryLifecycle);
    CompletableFuture<DeploymentBindingFence> publication = members
        .registerAndPublish(environment.identity(), scope).toCompletableFuture();
    return new RevocationRaceFixture(identities, bindings, durableDirectory, pausedDirectory,
        configuration, directoryLifecycle, members, publication);
  }

  private static void awaitPausedRootCasAndVerifyPending(RevocationRaceFixture fixture)
      throws Exception {
    fixture.pausedDirectory().awaitRootCas();
    assertFalse(fixture.publication().isDone());
  }

  private static void revokeMemberAndVerifyDurableFence(RevocationRaceFixture fixture,
      M3TestEnvironment environment, RequestScope scope) throws Exception {
    fixture.members().revokeAndWithdraw(environment.identity(), scope)
        .toCompletableFuture().get(60, TimeUnit.SECONDS);
    assertEquals(DeploymentBinding.Phase.REVOKED,
        fixture.bindings().read(fixture.configuration().key(), scope).join()
            .orElseThrow().phase());
  }

  private static void rejectStalePublicationAndDirectoryRead(
      RevocationRaceFixture fixture, RequestScope scope) {
    fixture.pausedDirectory().resumeRootCas();
    CompletionException publicationFailure = assertThrows(CompletionException.class,
        fixture.publication()::join);
    MemberDirectoryLifecycle.DirectoryFailure publishUnavailable = assertInstanceOf(
        MemberDirectoryLifecycle.DirectoryFailure.class, publicationFailure.getCause());
    assertEquals(MemberDirectoryLifecycle.Reason.UNAVAILABLE, publishUnavailable.reason());

    assertEquals(1, fixture.durableDirectory().readRoot("m1", scope).join()
        .orElseThrow().memberCount());
    CompletionException readFailure = assertThrows(CompletionException.class,
        () -> fixture.directoryLifecycle().readWithRevision("m1", scope,
            () -> CompletableFuture.completedFuture(1L)).join());
    MemberDirectoryLifecycle.DirectoryFailure unavailable = assertInstanceOf(
        MemberDirectoryLifecycle.DirectoryFailure.class, readFailure.getCause());
    assertEquals(MemberDirectoryLifecycle.Reason.UNAVAILABLE, unavailable.reason());
    assertEquals(DeploymentBinding.Phase.REVOKED,
        fixture.bindings().read(fixture.configuration().key(), scope).join()
            .orElseThrow().phase());
  }

  private static void publishReplacementAndVerifyRecovery(RevocationRaceFixture fixture,
      M3TestEnvironment environment, RequestScope scope) {
    DeploymentMemberConfiguration replacementConfiguration = configuration(18, 2);
    var replacementBindingLifecycle = new DeploymentBindingLifecycle(fixture.bindings(),
        new J50DeploymentBindingAuthorizer(fixture.identities()), replacementConfiguration);
    var replacementMembers = new MemberDirectoryService(replacementConfiguration,
        replacementBindingLifecycle, fixture.directoryLifecycle());
    replacementMembers.registerAndPublish(environment.identity(), scope)
        .toCompletableFuture().join();
    var recovered = fixture.directoryLifecycle().readWithRevision("m1", scope,
        () -> CompletableFuture.completedFuture(2L)).join();
    assertEquals(List.of(18L), recovered.directory().members().stream()
        .map(MemberDirectoryLifecycle.Member::memberId).toList());
  }

  private static void resumeRootCasAndDrainPublication(RevocationRaceFixture fixture)
      throws Exception {
    fixture.pausedDirectory().resumeRootCas();
    fixture.publication().handle((ignored, failure) -> null).get(60, TimeUnit.SECONDS);
  }

  @Test
  void activeMemberRenewalRemovesAnExpiredMemberFromThePersistedDirectory() throws Exception {
    try (var environment = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY);
        var scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      ExpiryFixture fixture = prepareExpiryScenario(environment, scope);
      verifyMemberIsVisibleThenUnavailableAfterExpiry(fixture, environment, scope);
      renewMemberAndVerifyExpiredMemberRemoval(fixture, environment, scope);
    }
  }

  private static ExpiryFixture prepareExpiryScenario(
      M3TestEnvironment environment, RequestScope scope) throws Exception {
    HBaseBackendIdentityProvider identities = assertInstanceOf(
        HBaseBackendIdentityProvider.class, environment.factory());
    AsyncConnection connection = await(environment.factory().connectionFor(environment.identity()));
    TableDescriptor descriptor = await(
        connection.getAdmin().getDescriptor(environment.system().table()));
    TableDescriptor withBinding = environment.system()
        .withDeploymentBindingCapability(descriptor);
    TableDescriptor enabled = environment.system().withMemberDirectoryCapability(withBinding);
    await(connection.getAdmin().modifyTable(enabled));

    HBaseSystemRecordStore records = await(HBaseSystemRecordStore.open(
        environment.factory(), environment.identity(), environment.system(), scope));
    var bindingStore = new HBaseDeploymentBindingStore(records);
    var directoryStore = new HBaseMemberDirectoryStore(records);
    var clock = new MutableClock(System.currentTimeMillis());
    var directory = new MemberDirectoryLifecycle(directoryStore, bindingStore, clock);
    var authorizer = new J50DeploymentBindingAuthorizer(identities);
    var longLivedConfiguration = configuration(17, 1, Duration.ofMinutes(30).toMillis());
    var expiringConfiguration = configuration(18, 1, Duration.ofMinutes(1).toMillis());
    var longLived = new MemberDirectoryService(longLivedConfiguration,
        new DeploymentBindingLifecycle(bindingStore, authorizer, longLivedConfiguration,
            clock::millis), directory);
    var expiring = new MemberDirectoryService(expiringConfiguration,
        new DeploymentBindingLifecycle(bindingStore, authorizer, expiringConfiguration,
            clock::millis), directory);
    return new ExpiryFixture(bindingStore, directoryStore, directory, clock,
        expiringConfiguration, longLived, expiring);
  }

  private static void verifyMemberIsVisibleThenUnavailableAfterExpiry(ExpiryFixture fixture,
      M3TestEnvironment environment, RequestScope scope) throws Exception {
    await(fixture.longLived().registerAndPublish(environment.identity(), scope));
    await(fixture.expiring().registerAndPublish(environment.identity(), scope));
    var beforeExpiry = fixture.directory().readWithRevision("m1", scope,
        () -> CompletableFuture.completedFuture(7L)).join();
    assertEquals(List.of(17L, 18L), beforeExpiry.directory().members().stream()
        .map(MemberDirectoryLifecycle.Member::memberId).toList());
    long expiringBindingExpiry = fixture.bindingStore()
        .read(fixture.expiringConfiguration().key(), scope).join()
        .orElseThrow().expiresAtEpochMillis();

    fixture.clock().setMillis(expiringBindingExpiry + 1);
    CompletionException expiredRead = assertThrows(CompletionException.class,
        () -> fixture.directory().readWithRevision("m1", scope,
            () -> CompletableFuture.completedFuture(8L)).join());
    MemberDirectoryLifecycle.DirectoryFailure expiredFailure = assertInstanceOf(
        MemberDirectoryLifecycle.DirectoryFailure.class, expiredRead.getCause());
    assertEquals(MemberDirectoryLifecycle.Reason.UNAVAILABLE, expiredFailure.reason());
  }

  private static void renewMemberAndVerifyExpiredMemberRemoval(ExpiryFixture fixture,
      M3TestEnvironment environment, RequestScope scope) throws Exception {
    await(fixture.longLived().renewAndPublish(environment.identity(), scope));
    var afterRenewal = fixture.directory().readWithRevision("m1", scope,
        () -> CompletableFuture.completedFuture(9L)).join();
    assertEquals(List.of(17L), afterRenewal.directory().members().stream()
        .map(MemberDirectoryLifecycle.Member::memberId).toList());
    assertEquals(1, fixture.directoryStore().readRoot("m1", scope).join()
        .orElseThrow().memberCount());
    assertTrue(afterRenewal.directory().expiresAt().isAfter(fixture.clock().instant()));
  }

  private record RevocationRaceFixture(HBaseBackendIdentityProvider identities,
      HBaseDeploymentBindingStore bindings, HBaseMemberDirectoryStore durableDirectory,
      PausingRootCasStore pausedDirectory, DeploymentMemberConfiguration configuration,
      MemberDirectoryLifecycle directoryLifecycle, MemberDirectoryService members,
      CompletableFuture<DeploymentBindingFence> publication) { }

  private record ExpiryFixture(HBaseDeploymentBindingStore bindingStore,
      HBaseMemberDirectoryStore directoryStore, MemberDirectoryLifecycle directory,
      MutableClock clock, DeploymentMemberConfiguration expiringConfiguration,
      MemberDirectoryService longLived, MemberDirectoryService expiring) { }

  private static DeploymentMemberConfiguration configuration(long memberId, long incarnation) {
    return configuration(memberId, incarnation, BINDING_TTL_MILLIS);
  }

  private static DeploymentMemberConfiguration configuration(long memberId, long incarnation,
      long bindingTtlMillis) {
    return new DeploymentMemberConfiguration("trust-a", "m1", memberId, incarnation,
        "m1-fixture", "fixture-realm", "public", digest(1), digest(2),
        Set.of("read", "write"), List.of(URI.create("https://member-" + memberId
            + ".example:2379")),
        bindingTtlMillis);
  }

  private static ByteKey digest(int fill) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(60, TimeUnit.SECONDS);
  }

  private static final class MutableClock extends Clock {
    private final AtomicLong epochMillis;
    private final ZoneId zone;

    private MutableClock(long epochMillis) {
      this(new AtomicLong(epochMillis), ZoneOffset.UTC);
    }

    @Override
    public ZoneId getZone() {
      return zone;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return new MutableClock(epochMillis, zone);
    }

    @Override
    public Instant instant() {
      return Instant.ofEpochMilli(epochMillis.get());
    }

    @Override
    public long millis() {
      return epochMillis.get();
    }

    private void setMillis(long value) {
      epochMillis.set(value);
    }

    private MutableClock(AtomicLong epochMillis, ZoneId zone) {
      this.epochMillis = epochMillis;
      this.zone = Objects.requireNonNull(zone, "zone");
    }
  }

  private static final class PausingRootCasStore implements MemberDirectoryStore {
    private final MemberDirectoryStore delegate;
    private final AtomicBoolean pauseNextRootCas = new AtomicBoolean(true);
    private final CompletableFuture<Void> rootCasReached = new CompletableFuture<>();
    private final CompletableFuture<Void> rootCasRelease = new CompletableFuture<>();

    private PausingRootCasStore(MemberDirectoryStore delegate) {
      this.delegate = delegate;
    }

    @Override
    public CompletableFuture<Optional<Root>> readRoot(String tableGroupId, RequestScope scope) {
      return delegate.readRoot(tableGroupId, scope);
    }

    @Override
    public CompletableFuture<CreateResult> createPageIfAbsent(Page page, RequestScope scope) {
      return delegate.createPageIfAbsent(page, scope);
    }

    @Override
    public CompletableFuture<Optional<Page>> readPage(String tableGroupId, long generation,
        ByteKey generationId, int pageIndex, RequestScope scope) {
      return delegate.readPage(tableGroupId, generation, generationId, pageIndex, scope);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSetRoot(String tableGroupId,
        Optional<Root> expected, Root replacement, RequestScope scope) {
      if (!pauseNextRootCas.compareAndSet(true, false)) {
        return delegate.compareAndSetRoot(tableGroupId, expected, replacement, scope);
      }
      rootCasReached.complete(null);
      return rootCasRelease.thenCompose(ignored ->
          delegate.compareAndSetRoot(tableGroupId, expected, replacement, scope));
    }

    private void awaitRootCas() throws Exception {
      rootCasReached.get(60, TimeUnit.SECONDS);
    }

    private void resumeRootCas() {
      rootCasRelease.complete(null);
    }
  }
}
