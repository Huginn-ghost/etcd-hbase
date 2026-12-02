package io.etcdhbase.server.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.storage.HBaseDeploymentBindingStore;
import io.etcdhbase.hbase.storage.M3TestEnvironment;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.server.auth.J50DeploymentBindingAuthorizer;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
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

/** MiniCluster evidence for J54.3 descriptor gating, deployment identity, CAS, and recovery. */
@Timeout(600)
class DeploymentBindingLifecycleIT {
  private static final Duration REQUEST_TIMEOUT = Duration.ofMinutes(2);
  private static final long TTL_MILLIS = 60_000;

  @Test
  void gatesByDescriptorAndRecoversTheWinningMutationAfterUnknownAcknowledgement() throws Exception {
    try (var fixture = M3TestEnvironment.start(StorageTableBinding.Layout.NATIVE);
        var scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      var identityProvider = assertInstanceOf(
          HBaseBackendIdentityProvider.class, fixture.factory());
      var authorizer = new J50DeploymentBindingAuthorizer(identityProvider);
      AsyncConnection connection = await(
          fixture.factory().connectionFor(fixture.identity()));
      HBaseDeploymentBindingStore store = enableBindingStore(fixture, connection, scope);
      var now = new AtomicLong(System.currentTimeMillis());
      DeploymentMemberConfiguration configuration = configuration(2);
      DeploymentBinding active = registerAndRejectStaleIncarnation(
          fixture, store, authorizer, configuration, now, scope);
      DeploymentBinding winner = raceRenewalAgainstRevocation(store, configuration, active, scope);
      recoverCommittedMutationAfterUnknownAcknowledgement(
          fixture, store, authorizer, configuration, now, winner, scope);
    }
  }

  private static HBaseDeploymentBindingStore enableBindingStore(M3TestEnvironment fixture,
      AsyncConnection connection, RequestScope scope) throws Exception {
    TableDescriptor before = await(connection.getAdmin().getDescriptor(fixture.system().table()));
    assertFalse(fixture.system().supportsDeploymentBindings(before));
    CompletionException disabled = assertThrows(CompletionException.class,
        () -> HBaseDeploymentBindingStore.open(fixture.factory(), fixture.identity(),
            fixture.system(), scope).join());
    assertInstanceOf(IllegalStateException.class, disabled.getCause());

    TableDescriptor enabled = fixture.system().withDeploymentBindingCapability(before);
    await(connection.getAdmin().modifyTable(enabled));
    TableDescriptor persistedDescriptor = await(
        connection.getAdmin().getDescriptor(fixture.system().table()));
    assertTrue(fixture.system().supportsDeploymentBindings(persistedDescriptor));
    return HBaseDeploymentBindingStore.open(
        fixture.factory(), fixture.identity(), fixture.system(), scope).join();
  }

  private static DeploymentBinding registerAndRejectStaleIncarnation(
      M3TestEnvironment fixture, DeploymentBindingStore store,
      DeploymentBindingAuthorizer authorizer, DeploymentMemberConfiguration configuration,
      AtomicLong now, RequestScope scope) {
    DeploymentBindingLifecycle lifecycle = lifecycle(store, authorizer, configuration, now);
    DeploymentBindingFence registered = lifecycle.register(fixture.identity(), scope)
        .toCompletableFuture().join();
    DeploymentBinding active = store.read(configuration.key(), scope)
        .toCompletableFuture().join().orElseThrow();
    assertEquals(DeploymentBinding.Phase.ACTIVE, active.phase());
    assertEquals(registered, DeploymentBindingFence.from(active));

    var staleLifecycle = lifecycle(store, authorizer, configuration(1), now);
    CompletionException stale = assertThrows(CompletionException.class,
        () -> staleLifecycle.renew(fixture.identity(), scope).toCompletableFuture().join());
    DeploymentBindingLifecycleException failure = assertInstanceOf(
        DeploymentBindingLifecycleException.class, stale.getCause());
    assertEquals(DeploymentBindingLifecycleException.Reason.STALE_INCARNATION, failure.reason());
    return active;
  }

  private static DeploymentBinding raceRenewalAgainstRevocation(DeploymentBindingStore store,
      DeploymentMemberConfiguration configuration, DeploymentBinding active, RequestScope scope) {
    DeploymentBinding renewed = active.renew(active.expiresAtEpochMillis() + 5_000);
    DeploymentBinding revoking = active.beginRevocation();
    CompletableFuture<Boolean> renewalCas = store.compareAndSet(configuration.key(),
        Optional.of(active), renewed, scope).toCompletableFuture();
    CompletableFuture<Boolean> revocationCas = store.compareAndSet(configuration.key(),
        Optional.of(active), revoking, scope).toCompletableFuture();
    CompletableFuture.allOf(renewalCas, revocationCas).join();
    assertNotEquals(renewalCas.join(), revocationCas.join());

    DeploymentBinding winner = store.read(configuration.key(), scope)
        .toCompletableFuture().join().orElseThrow();
    assertTrue(winner.equals(renewed) || winner.equals(revoking));
    return winner;
  }

  private static void recoverCommittedMutationAfterUnknownAcknowledgement(
      M3TestEnvironment fixture, DeploymentBindingStore store,
      DeploymentBindingAuthorizer authorizer, DeploymentMemberConfiguration configuration,
      AtomicLong now, DeploymentBinding winner, RequestScope scope) {
    var unknownResponseStore = new CommitThenUnknownBindingStore(store);
    var recoveryLifecycle = lifecycle(unknownResponseStore, authorizer, configuration, now);
    DeploymentBindingFence recovered;
    if (winner.phase() == DeploymentBinding.Phase.ACTIVE) {
      recovered = recoveryLifecycle.beginRevocation(fixture.identity(), scope)
          .toCompletableFuture().join();
    } else {
      recovered = recoveryLifecycle.completeRevocation(fixture.identity(),
          DeploymentBindingFence.from(winner), scope).toCompletableFuture().join();
    }
    DeploymentBinding durable = store.read(configuration.key(), scope)
        .toCompletableFuture().join().orElseThrow();
    assertEquals(1, unknownResponseStore.lostAcknowledgements());
    assertEquals(recovered, DeploymentBindingFence.from(durable));
    assertEquals(winner.phase() == DeploymentBinding.Phase.ACTIVE
        ? DeploymentBinding.Phase.REVOKING : DeploymentBinding.Phase.REVOKED, durable.phase());
  }

  private static DeploymentBindingLifecycle lifecycle(DeploymentBindingStore store,
      DeploymentBindingAuthorizer authorizer, DeploymentMemberConfiguration configuration,
      AtomicLong now) {
    return new DeploymentBindingLifecycle(store, authorizer, configuration, now::get);
  }

  private static DeploymentMemberConfiguration configuration(long incarnation) {
    return new DeploymentMemberConfiguration("trust-a", "m1", 17, incarnation,
        "m1-fixture", "fixture-realm", "public", digest(1), digest((int) incarnation),
        Set.of("read", "write"), List.of(URI.create("https://member.example:2379")),
        TTL_MILLIS);
  }

  private static ByteKey digest(int fill) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(60, TimeUnit.SECONDS);
  }

  private static final class CommitThenUnknownBindingStore implements DeploymentBindingStore {
    private final DeploymentBindingStore delegate;
    private final AtomicBoolean loseNextAcknowledgement = new AtomicBoolean(true);
    private final AtomicLong lostAcknowledgements = new AtomicLong();

    private CommitThenUnknownBindingStore(DeploymentBindingStore delegate) {
      this.delegate = delegate;
    }

    @Override
    public CompletionStage<Optional<DeploymentBinding>> read(
        DeploymentBinding.Key key, RequestScope scope) {
      return delegate.read(key, scope);
    }

    @Override
    public CompletionStage<Boolean> compareAndSet(DeploymentBinding.Key key,
        Optional<DeploymentBinding> expected, DeploymentBinding replacement, RequestScope scope) {
      return delegate.compareAndSet(key, expected, replacement, scope).thenCompose(applied -> {
        if (applied && loseNextAcknowledgement.compareAndSet(true, false)) {
          lostAcknowledgements.incrementAndGet();
          return CompletableFuture.failedFuture(new BackendFailure(
              BackendFailure.Category.UNAVAILABLE,
              new IOException("simulated lost CAS response")));
        }
        return CompletableFuture.completedFuture(applied);
      });
    }

    long lostAcknowledgements() { return lostAcknowledgements.get(); }
  }
}
