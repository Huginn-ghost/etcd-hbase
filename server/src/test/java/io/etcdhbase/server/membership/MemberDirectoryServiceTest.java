package io.etcdhbase.server.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class MemberDirectoryServiceTest {
  private static final long START = 1_000_000;
  private static final long TTL_MILLIS = 60_000;
  private static final DeploymentMemberConfiguration LOCAL = configuration(17, 1);
  private static final AuthorizedBackendIdentity IDENTITY = new AuthorizedBackendIdentity(
      "provider-a", "service", "opaque-context", LOCAL.authenticationScope(),
      Set.of("group-a"), 1);

  @Test
  void publishesRenewedFenceAndWithdrawsItBeforeCompletingRevocation() {
    Fixture fixture = new Fixture((identity, configuration, scope) ->
        CompletableFuture.completedFuture(digest(7)));
    try (var scope = RequestScope.withoutDeadline()) {
      fixture.seed(configuration(18, 1), scope);

      DeploymentBindingFence registered = fixture.service.registerAndPublish(IDENTITY, scope)
          .toCompletableFuture().join();
      assertEquals(1, registered.version());
      assertEquals(Set.of(17L, 18L), fixture.directory.read("group-a", scope).join()
          .members().stream().map(MemberDirectoryLifecycle.Member::memberId)
          .collect(java.util.stream.Collectors.toSet()));

      fixture.now.addAndGet(5_000);
      DeploymentBindingFence renewed = fixture.service.renewAndPublish(IDENTITY, scope)
          .toCompletableFuture().join();
      assertEquals(2, renewed.version());
      assertEquals(2, fixture.bindingStore.value(LOCAL.key()).orElseThrow().version());
      assertTrue(fixture.directory.read("group-a", scope).join().members().stream()
          .anyMatch(member -> member.memberId() == 17));

      DeploymentBindingFence revoked = fixture.service.revokeAndWithdraw(IDENTITY, scope)
          .toCompletableFuture().join();
      assertEquals(4, revoked.version());
      assertEquals(DeploymentBinding.Phase.REVOKED,
          fixture.bindingStore.value(LOCAL.key()).orElseThrow().phase());
      assertEquals(List.of("binding-REVOKING", "directory-withdraw", "binding-REVOKED"),
          fixture.events.subList(fixture.events.size() - 3, fixture.events.size()));
      assertEquals(List.of(18L), fixture.directory.read("group-a", scope).join().members().stream()
          .map(MemberDirectoryLifecycle.Member::memberId).toList());
    }
  }

  @Test
  void failedWithdrawalLeavesTheBindingRevokingAndAdvertisedRootUnavailable() {
    Fixture fixture = new Fixture((identity, configuration, scope) ->
        CompletableFuture.completedFuture(digest(7)));
    try (var scope = RequestScope.withoutDeadline()) {
      fixture.seed(configuration(18, 1), scope);
      fixture.service.registerAndPublish(IDENTITY, scope).toCompletableFuture().join();
      fixture.directoryStore.failNextRootWrite = true;

      CompletionException failure = assertThrows(CompletionException.class,
          () -> fixture.service.revokeAndWithdraw(IDENTITY, scope).toCompletableFuture().join());

      assertEquals(BackendFailure.Category.PERMISSION,
          ((BackendFailure) failure.getCause()).category());
      assertEquals(DeploymentBinding.Phase.REVOKING,
          fixture.bindingStore.value(LOCAL.key()).orElseThrow().phase());
      assertFalse(fixture.events.contains("binding-REVOKED"));
      CompletionException unavailable = assertThrows(CompletionException.class,
          () -> fixture.directory.read("group-a", scope).join());
      assertEquals(MemberDirectoryLifecycle.Reason.UNAVAILABLE,
          ((MemberDirectoryLifecycle.DirectoryFailure) unavailable.getCause()).reason());
    }
  }

  @Test
  void newerIncarnationReplacesInterruptedWithdrawalAndRejectsLateCompletion() {
    DeploymentBindingAuthorizer authorizer = (identity, configuration, scope) ->
        CompletableFuture.completedFuture(digest(7));
    var fixture = new Fixture(authorizer);
    try (var scope = RequestScope.withoutDeadline()) {
      fixture.seed(configuration(18, 1), scope);
      fixture.service.registerAndPublish(IDENTITY, scope).toCompletableFuture().join();
      var revoking = fixture.bindingLifecycle.beginRevocation(IDENTITY, scope)
          .toCompletableFuture().join();
      var rejected = assertThrows(CompletionException.class,
          () -> fixture.service.registerAndPublish(IDENTITY, scope).toCompletableFuture().join());
      assertEquals(DeploymentBindingLifecycleException.Reason.REVOCATION_IN_PROGRESS,
          ((DeploymentBindingLifecycleException) rejected.getCause()).reason());

      var next = configuration(17, 2);
      var replacement = new DeploymentBindingLifecycle(fixture.bindingStore, authorizer, next,
          fixture.now::get);
      var service = new MemberDirectoryService(next, replacement, fixture.directory);
      var registered = service.registerAndPublish(IDENTITY, scope).toCompletableFuture().join();
      assertEquals(new DeploymentBindingFence(next.key(), 2, revoking.version() + 1), registered);

      fixture.directory.withdrawMember(revoking, scope).join();
      var late = assertThrows(CompletionException.class, () -> fixture.bindingLifecycle
          .completeRevocation(IDENTITY, revoking, scope).toCompletableFuture().join());
      assertEquals(DeploymentBindingLifecycleException.Reason.IDENTITY_MISMATCH,
          ((DeploymentBindingLifecycleException) late.getCause()).reason());
      var members = fixture.directory.read("group-a", scope).join().members();
      assertEquals(List.of(17L, 18L), members.stream()
          .map(MemberDirectoryLifecycle.Member::memberId).toList());
      assertEquals(2, members.getFirst().incarnation());
    }
  }

  @Test
  void deniedDeploymentIdentityDoesNotReadOrWriteTheBindingStore() {
    Fixture fixture = new Fixture((identity, configuration, scope) ->
        CompletableFuture.failedFuture(new SecurityException("deployment identity denied")));
    try (var scope = RequestScope.withoutDeadline()) {
      assertThrows(CompletionException.class,
          () -> fixture.service.registerAndPublish(IDENTITY, scope).toCompletableFuture().join());

      assertEquals(0, fixture.bindingStore.readCount);
      assertEquals(0, fixture.bindingStore.casCount);
      assertEquals(0, fixture.directoryStore.rootReadCount);
    }
  }

  @Test
  void controlRejectsConfigurationThatDiffersFromTheAuthorizedBindingLifecycle() {
    Fixture fixture = new Fixture((identity, configuration, scope) ->
        CompletableFuture.completedFuture(digest(7)));
    DeploymentMemberConfiguration mismatched = configuration(17, 1,
        "https://attacker.example:2379");

    assertThrows(IllegalArgumentException.class,
        () -> new MemberDirectoryService(mismatched, fixture.bindingLifecycle, fixture.directory));
    assertEquals(0, fixture.bindingStore.readCount);
    assertEquals(0, fixture.directoryStore.rootReadCount);
  }

  private static DeploymentMemberConfiguration configuration(long memberId, long incarnation) {
    return configuration(memberId, incarnation,
        "https://member-" + memberId + ".example:2379");
  }

  private static DeploymentMemberConfiguration configuration(
      long memberId, long incarnation, String clientUrl) {
    return new DeploymentMemberConfiguration("trust-a", "group-a", memberId, incarnation,
        "provider-a", "realm-a", "profile-a", digest(1), digest((int) memberId),
        Set.of("read", "write"), List.of(URI.create(clientUrl)), TTL_MILLIS);
  }

  private static ByteKey digest(int fill) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }

  private static final class Fixture {
    private final AtomicLong now = new AtomicLong(START);
    private final List<String> events = new ArrayList<>();
    private final MemoryBindingStore bindingStore = new MemoryBindingStore(events);
    private final MemoryDirectoryStore directoryStore = new MemoryDirectoryStore(events, bindingStore);
    private final MemberDirectoryLifecycle directory = new MemberDirectoryLifecycle(
        directoryStore, bindingStore, Clock.fixed(Instant.ofEpochMilli(START), ZoneOffset.UTC));
    private final DeploymentBindingLifecycle bindingLifecycle;
    private final MemberDirectoryService service;

    private Fixture(DeploymentBindingAuthorizer authorizer) {
      bindingLifecycle = new DeploymentBindingLifecycle(bindingStore, authorizer, LOCAL, now::get);
      service = new MemberDirectoryService(LOCAL, bindingLifecycle, directory);
    }

    private void seed(DeploymentMemberConfiguration configuration, RequestScope scope) {
      DeploymentBinding binding = configuration.binding(digest((int) configuration.memberId()),
          START + TTL_MILLIS, 1, DeploymentBinding.Phase.ACTIVE);
      bindingStore.put(binding);
      directory.publish(List.of(DeploymentBindingFence.from(binding)), scope).join();
    }
  }

  private static final class MemoryBindingStore implements DeploymentBindingStore {
    private final Map<DeploymentBinding.Key, DeploymentBinding> bindings = new HashMap<>();
    private final List<String> events;
    private int readCount;
    private int casCount;

    private MemoryBindingStore(List<String> events) {
      this.events = events;
    }

    private synchronized void put(DeploymentBinding binding) {
      bindings.put(binding.key(), binding);
    }

    @Override
    public synchronized CompletionStage<Optional<DeploymentBinding>> read(
        DeploymentBinding.Key key, RequestScope scope) {
      readCount++;
      return CompletableFuture.completedFuture(Optional.ofNullable(bindings.get(key)));
    }

    @Override
    public synchronized CompletionStage<Boolean> compareAndSet(DeploymentBinding.Key key,
        Optional<DeploymentBinding> expected, DeploymentBinding replacement, RequestScope scope) {
      casCount++;
      if (!expected.equals(Optional.ofNullable(bindings.get(key)))) {
        return CompletableFuture.completedFuture(false);
      }
      bindings.put(key, replacement);
      events.add("binding-" + replacement.phase());
      return CompletableFuture.completedFuture(true);
    }

    private synchronized Optional<DeploymentBinding> value(DeploymentBinding.Key key) {
      return Optional.ofNullable(bindings.get(key));
    }
  }

  private static final class MemoryDirectoryStore implements MemberDirectoryStore {
    private final Map<String, Root> roots = new HashMap<>();
    private final Map<PageIdentity, Page> pages = new HashMap<>();
    private final List<String> events;
    private final MemoryBindingStore bindings;
    private int rootReadCount;
    private boolean failNextRootWrite;

    private MemoryDirectoryStore(List<String> events, MemoryBindingStore bindings) {
      this.events = events;
      this.bindings = bindings;
    }

    @Override
    public synchronized CompletableFuture<Optional<Root>> readRoot(
        String tableGroupId, RequestScope scope) {
      rootReadCount++;
      return CompletableFuture.completedFuture(Optional.ofNullable(roots.get(tableGroupId)));
    }

    @Override
    public synchronized CompletableFuture<CreateResult> createPageIfAbsent(
        Page page, RequestScope scope) {
      PageIdentity identity = PageIdentity.from(page);
      Page current = pages.get(identity);
      if (current == null) {
        pages.put(identity, page);
        return CompletableFuture.completedFuture(CreateResult.CREATED);
      }
      return CompletableFuture.completedFuture(current.equals(page)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public synchronized CompletableFuture<Optional<Page>> readPage(String tableGroupId,
        long generation, ByteKey generationId, int pageIndex, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(
          pages.get(new PageIdentity(tableGroupId, generation, generationId, pageIndex))));
    }

    @Override
    public synchronized CompletableFuture<Boolean> compareAndSetRoot(String tableGroupId,
        Optional<Root> expected, Root replacement, RequestScope scope) {
      Optional<Root> current = Optional.ofNullable(roots.get(tableGroupId));
      if (!current.equals(expected)) return CompletableFuture.completedFuture(false);
      if (failNextRootWrite) {
        failNextRootWrite = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.PERMISSION));
      }
      if (bindings.value(LOCAL.key()).map(binding ->
          binding.phase() == DeploymentBinding.Phase.REVOKING).orElse(false)) {
        events.add("directory-withdraw");
      }
      roots.put(tableGroupId, replacement);
      return CompletableFuture.completedFuture(true);
    }
  }

  private record PageIdentity(String tableGroupId, long generation,
      ByteKey generationId, int pageIndex) {
    private static PageIdentity from(MemberDirectoryStore.Page page) {
      return new PageIdentity(page.tableGroupId(), page.generation(), page.generationId(), page.pageIndex());
    }
  }
}
