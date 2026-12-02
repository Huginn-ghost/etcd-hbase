package io.etcdhbase.server.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class DeploymentBindingLifecycleTest {
  private static final long START = 1_000_000;
  private static final long TTL_MILLIS = 60_000;
  private static final ByteKey BACKEND_DIGEST = digest(7);
  private static final AuthorizedBackendIdentity IDENTITY = new AuthorizedBackendIdentity(
      "provider-a", "service", "context", new AuthenticationScope("group-a", "profile-a"),
      Set.of("group-a"), 1);

  @Test
  void registersIdempotentlyRenewsAndCompletesOnlyTheFencedRevocation() {
    var store = new MemoryStore();
    var now = new AtomicLong(START);
    var lifecycle = lifecycle(store, configuration(2), now);

    try (var scope = RequestScope.withoutDeadline()) {
      DeploymentBindingFence registered = lifecycle.register(IDENTITY, scope).toCompletableFuture().join();
      assertEquals(new DeploymentBindingFence(configuration(2).key(), 2, 1), registered);
      assertEquals(registered, lifecycle.register(IDENTITY, scope).toCompletableFuture().join());
      assertEquals(1, store.casCount());

      now.addAndGet(10_000);
      DeploymentBindingFence renewed = lifecycle.renew(IDENTITY, scope).toCompletableFuture().join();
      assertEquals(2, renewed.version());
      DeploymentBinding active = store.value(configuration(2).key()).orElseThrow();
      assertEquals(START + 10_000 + TTL_MILLIS, active.expiresAtEpochMillis());
      assertEquals(DeploymentBinding.Phase.ACTIVE, active.phase());

      DeploymentBindingFence revoking = lifecycle.beginRevocation(IDENTITY, scope)
          .toCompletableFuture().join();
      assertEquals(3, revoking.version());
      assertEquals(DeploymentBinding.Phase.REVOKING,
          store.value(configuration(2).key()).orElseThrow().phase());
      assertReason(DeploymentBindingLifecycleException.Reason.REVOCATION_IN_PROGRESS,
          lifecycle.renew(IDENTITY, scope));

      DeploymentBindingFence revoked = lifecycle.completeRevocation(IDENTITY, revoking, scope)
          .toCompletableFuture().join();
      assertEquals(4, revoked.version());
      assertEquals(DeploymentBinding.Phase.REVOKED,
          store.value(configuration(2).key()).orElseThrow().phase());
      assertEquals(revoked, lifecycle.completeRevocation(IDENTITY, revoking, scope)
          .toCompletableFuture().join());
      assertReason(DeploymentBindingLifecycleException.Reason.REVOKED,
          lifecycle.register(IDENTITY, scope));
    }
  }

  @Test
  void refusesExpiredRenewalAndSameIncarnationReactivationButAllowsANewerIncarnation() {
    var store = new MemoryStore();
    var now = new AtomicLong(START);
    var first = lifecycle(store, configuration(2), now);

    try (var scope = RequestScope.withoutDeadline()) {
      first.register(IDENTITY, scope).toCompletableFuture().join();
      now.set(START + TTL_MILLIS);
      assertReason(DeploymentBindingLifecycleException.Reason.EXPIRED, first.renew(IDENTITY, scope));
      assertReason(DeploymentBindingLifecycleException.Reason.EXPIRED, first.register(IDENTITY, scope));
      assertEquals(1, store.casCount());

      var replacement = lifecycle(store, configuration(3), now);
      DeploymentBindingFence newFence = replacement.register(IDENTITY, scope).toCompletableFuture().join();
      DeploymentBinding current = store.value(configuration(3).key()).orElseThrow();
      assertEquals(3, current.incarnation());
      assertEquals(2, current.version());
      assertEquals(newFence, DeploymentBindingFence.from(current));
    }
  }

  @Test
  void rejectsOldIncarnationWithoutChangingTheCurrentBinding() {
    var store = new MemoryStore();
    var now = new AtomicLong(START);
    var current = lifecycle(store, configuration(3), now);
    var old = lifecycle(store, configuration(2), now);

    try (var scope = RequestScope.withoutDeadline()) {
      current.register(IDENTITY, scope).toCompletableFuture().join();
      DeploymentBinding before = store.value(configuration(3).key()).orElseThrow();
      assertReason(DeploymentBindingLifecycleException.Reason.STALE_INCARNATION,
          old.register(IDENTITY, scope));
      assertReason(DeploymentBindingLifecycleException.Reason.STALE_INCARNATION,
          old.renew(IDENTITY, scope));
      assertEquals(before, store.value(configuration(3).key()).orElseThrow());
      assertEquals(1, store.casCount());
    }
  }

  @Test
  void competingRevocationFencesAnInFlightRenewal() {
    var store = new MemoryStore();
    var now = new AtomicLong(START);
    var lifecycle = lifecycle(store, configuration(2), now);

    try (var scope = RequestScope.withoutDeadline()) {
      lifecycle.register(IDENTITY, scope).toCompletableFuture().join();
      now.addAndGet(10_000);
      store.interceptNextCas(request -> {
        DeploymentBinding revoking = request.expected().orElseThrow().beginRevocation();
        store.force(request.key(), revoking);
        return CompletableFuture.completedFuture(false);
      });

      assertReason(DeploymentBindingLifecycleException.Reason.REVOCATION_IN_PROGRESS,
          lifecycle.renew(IDENTITY, scope));
      assertEquals(DeploymentBinding.Phase.REVOKING,
          store.value(configuration(2).key()).orElseThrow().phase());
    }
  }

  @Test
  void readsBackTheExactReplacementAfterAnUnknownCasResponse() {
    var store = new MemoryStore();
    var now = new AtomicLong(START);
    var lifecycle = lifecycle(store, configuration(2), now);
    store.interceptNextCas(request -> {
      store.force(request.key(), request.replacement());
      return CompletableFuture.failedFuture(new BackendFailure(
          BackendFailure.Category.UNAVAILABLE, new IOException("simulated lost response")));
    });

    try (var scope = RequestScope.withoutDeadline()) {
      DeploymentBindingFence fence = lifecycle.register(IDENTITY, scope).toCompletableFuture().join();
      assertEquals(1, fence.version());
      assertEquals(1, store.casCount());
      assertEquals(fence, DeploymentBindingFence.from(store.value(configuration(2).key()).orElseThrow()));
    }
  }

  @Test
  void preservesSynchronousStoreValidationFailureWithoutAnUnknownOutcomeReadback() {
    var store = new MemoryStore();
    var lifecycle = lifecycle(store, configuration(2), new AtomicLong(START));
    store.interceptNextCas(request -> {
      throw new IllegalArgumentException("deployment binding record exceeds its storage budget");
    });

    try (var scope = RequestScope.withoutDeadline()) {
      CompletionException failure = assertThrows(CompletionException.class,
          () -> lifecycle.register(IDENTITY, scope).toCompletableFuture().join());

      assertEquals(IllegalArgumentException.class, failure.getCause().getClass());
      assertEquals(1, store.readCount());
      assertEquals(1, store.casCount());
      assertEquals(Optional.empty(), store.value(configuration(2).key()));
    }
  }

  @Test
  void doesNotRetryOrReadBackADefinitiveBackendPermissionFailure() {
    var store = new MemoryStore();
    var lifecycle = lifecycle(store, configuration(2), new AtomicLong(START));
    store.interceptNextCas(request -> CompletableFuture.failedFuture(
        new BackendFailure(BackendFailure.Category.PERMISSION)));

    try (var scope = RequestScope.withoutDeadline()) {
      CompletionException failure = assertThrows(CompletionException.class,
          () -> lifecycle.register(IDENTITY, scope).toCompletableFuture().join());

      assertEquals(BackendFailure.class, failure.getCause().getClass());
      assertEquals(BackendFailure.Category.PERMISSION,
          ((BackendFailure) failure.getCause()).category());
      assertEquals(1, store.readCount());
      assertEquals(1, store.casCount());
      assertEquals(Optional.empty(), store.value(configuration(2).key()));
    }
  }

  @Test
  void retriesAnUnknownCasOnlyAfterStrongReadConfirmsTheExpectedValueRemains() {
    var store = new MemoryStore();
    var now = new AtomicLong(START);
    var lifecycle = lifecycle(store, configuration(2), now);
    store.interceptNextCas(request ->
        CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE,
            new IOException("simulated lost response before commit"))));

    try (var scope = RequestScope.withoutDeadline()) {
      DeploymentBindingFence fence = lifecycle.register(IDENTITY, scope).toCompletableFuture().join();
      assertEquals(1, fence.version());
      assertEquals(2, store.casCount());
      assertEquals(fence, DeploymentBindingFence.from(store.value(configuration(2).key()).orElseThrow()));
    }
  }

  @Test
  void authorizationFailureDoesNotReadOrWriteStorage() {
    var store = new MemoryStore();
    var denied = new DeploymentBindingLifecycle(store,
        (identity, configuration, scope) -> CompletableFuture.failedFuture(
            new SecurityException("deployment binding authorization failed")),
        configuration(2), () -> START);

    try (var scope = RequestScope.withoutDeadline()) {
      CompletionException failure = assertThrows(CompletionException.class,
          () -> denied.register(IDENTITY, scope).toCompletableFuture().join());
      assertEquals(SecurityException.class, failure.getCause().getClass());
      assertEquals(0, store.readCount());
      assertEquals(0, store.casCount());
    }
  }

  @Test
  void malformedClientUrlCannotBeLoadedIntoTrustedMemberConfiguration() {
    assertThrows(IllegalArgumentException.class, () -> new DeploymentMemberConfiguration(
        "trust-a", "group-a", 17, 2, "provider-a", "realm-a", "profile-a",
        digest(1), digest(2), Set.of("read"),
        List.of(URI.create("https://user:secret@member.example:2379")), TTL_MILLIS));
  }

  private static DeploymentBindingLifecycle lifecycle(MemoryStore store,
      DeploymentMemberConfiguration configuration, AtomicLong now) {
    return new DeploymentBindingLifecycle(store,
        (identity, ignored, scope) -> CompletableFuture.completedFuture(BACKEND_DIGEST),
        configuration, now::get);
  }

  private static DeploymentMemberConfiguration configuration(long incarnation) {
    return new DeploymentMemberConfiguration("trust-a", "group-a", 17, incarnation,
        "provider-a", "realm-a", "profile-a", digest(1), digest((int) incarnation),
        Set.of("read", "write"), List.of(URI.create("https://member.example:2379")), TTL_MILLIS);
  }

  private static void assertReason(DeploymentBindingLifecycleException.Reason expected,
      CompletionStage<?> operation) {
    CompletionException failure = assertThrows(CompletionException.class,
        () -> operation.toCompletableFuture().join());
    assertEquals(expected, ((DeploymentBindingLifecycleException) failure.getCause()).reason());
  }

  private static ByteKey digest(int fill) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }

  private static final class MemoryStore implements DeploymentBindingStore {
    private final Map<DeploymentBinding.Key, DeploymentBinding> values = new ConcurrentHashMap<>();
    private int readCount;
    private int casCount;
    private Function<CasRequest, CompletionStage<Boolean>> nextCas;

    @Override
    public synchronized CompletionStage<Optional<DeploymentBinding>> read(
        DeploymentBinding.Key key, RequestScope scope) {
      readCount++;
      return CompletableFuture.completedFuture(Optional.ofNullable(values.get(key)));
    }

    @Override
    public synchronized CompletionStage<Boolean> compareAndSet(DeploymentBinding.Key key,
        Optional<DeploymentBinding> expected, DeploymentBinding replacement, RequestScope scope) {
      casCount++;
      if (!Objects.equals(expected.orElse(null), values.get(key))) {
        return CompletableFuture.completedFuture(false);
      }
      if (nextCas != null) {
        Function<CasRequest, CompletionStage<Boolean>> behavior = nextCas;
        nextCas = null;
        return behavior.apply(new CasRequest(key, expected, replacement));
      }
      values.put(key, replacement);
      return CompletableFuture.completedFuture(true);
    }

    synchronized void interceptNextCas(Function<CasRequest, CompletionStage<Boolean>> behavior) {
      nextCas = behavior;
    }

    synchronized void force(DeploymentBinding.Key key, DeploymentBinding value) {
      values.put(key, value);
    }

    synchronized Optional<DeploymentBinding> value(DeploymentBinding.Key key) {
      return Optional.ofNullable(values.get(key));
    }

    synchronized int readCount() { return readCount; }
    synchronized int casCount() { return casCount; }
  }

  private record CasRequest(DeploymentBinding.Key key, Optional<DeploymentBinding> expected,
      DeploymentBinding replacement) {}
}
