package io.etcdhbase.core.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.DeploymentBinding.Phase;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle.DirectoryFailure;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle.Reason;
import io.etcdhbase.core.membership.MemberDirectoryStore.CreateResult;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.core.request.RequestScope;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class MemberDirectoryLifecycleTest {
  private static final Instant START = Instant.parse("2026-12-02T00:00:00Z");
  private static final long DEFAULT_EXPIRY = START.plusSeconds(600).toEpochMilli();

  @Test
  void publishesAndReadsUnsignedOrderedMembersAcrossPages() {
    try (Fixture fixture = new Fixture()) {
      List<DeploymentBinding> bindings = new ArrayList<>();
      for (long memberId = 1; memberId <= MemberDirectoryStore.MAX_PAGE_MEMBERS + 1; memberId++) {
        DeploymentBinding binding = activeBinding(memberId, DEFAULT_EXPIRY);
        fixture.bindingStore.put(binding);
        bindings.add(binding);
      }

      Root root = fixture.lifecycle.publish(fences(bindings), fixture.scope).join();
      MemberDirectoryLifecycle.Snapshot snapshot =
          fixture.lifecycle.read("group-a", fixture.scope).join();

      assertEquals(2, root.pageCount());
      assertEquals(bindings.size(), root.memberCount());
      assertEquals(root.generation(), snapshot.generation());
      assertEquals(root.generationId(), snapshot.generationId());
      assertEquals(START.plusSeconds(600), snapshot.expiresAt());
      assertEquals(bindings.stream().map(DeploymentBinding::memberId).toList(),
          snapshot.members().stream().map(MemberDirectoryLifecycle.Member::memberId).toList());
      assertEquals(64, fixture.directoryStore.readPage(
          "group-a", root.generation(), root.generationId(), 0, fixture.scope).join()
          .orElseThrow().bindings().size());
      assertEquals(1, fixture.directoryStore.readPage(
          "group-a", root.generation(), root.generationId(), 1, fixture.scope).join()
          .orElseThrow().bindings().size());
    }
  }

  @Test
  void publishesMemberDeltasAndRefreshesRenewedFences() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding first = activeBinding(61, DEFAULT_EXPIRY);
      DeploymentBinding second = activeBinding(62, DEFAULT_EXPIRY);
      fixture.bindingStore.put(first);
      fixture.bindingStore.put(second);

      Root firstRoot = fixture.lifecycle.publishMember(fence(first), fixture.scope).join();
      Root secondRoot = fixture.lifecycle.publishMember(fence(second), fixture.scope).join();
      assertEquals(1, firstRoot.memberCount());
      assertEquals(2, secondRoot.memberCount());
      assertEquals(List.of(61L, 62L), fixture.lifecycle.read("group-a", fixture.scope).join()
          .members().stream().map(MemberDirectoryLifecycle.Member::memberId).toList());

      DeploymentBinding renewed = first.renew(DEFAULT_EXPIRY + 5_000);
      fixture.bindingStore.put(renewed);
      Root renewedRoot = fixture.lifecycle.publishMember(fence(renewed), fixture.scope).join();

      assertEquals(3, renewedRoot.generation());
      assertEquals(2, renewedRoot.memberCount());
      assertEquals(Instant.ofEpochMilli(DEFAULT_EXPIRY), renewedRoot.expiresAt());
      assertEquals(List.of(61L, 62L), fixture.lifecycle.read("group-a", fixture.scope).join()
          .members().stream().map(MemberDirectoryLifecycle.Member::memberId).toList());
    }
  }

  @Test
  void withdrawsRevokedMemberAndLeavesEmptyDirectoryUnavailable() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding first = activeBinding(63, DEFAULT_EXPIRY);
      DeploymentBinding second = activeBinding(64, DEFAULT_EXPIRY);
      fixture.bindingStore.put(first);
      fixture.bindingStore.put(second);
      fixture.lifecycle.publishMember(fence(first), fixture.scope).join();
      fixture.lifecycle.publishMember(fence(second), fixture.scope).join();

      DeploymentBinding revokingFirst = first.beginRevocation();
      fixture.bindingStore.put(revokingFirst);
      Root remaining = fixture.lifecycle.withdrawMember(fence(revokingFirst), fixture.scope)
          .join().orElseThrow();
      assertEquals(1, remaining.memberCount());
      assertEquals(List.of(64L), fixture.lifecycle.read("group-a", fixture.scope).join()
          .members().stream().map(MemberDirectoryLifecycle.Member::memberId).toList());

      DeploymentBinding revokingSecond = second.beginRevocation();
      fixture.bindingStore.put(revokingSecond);
      assertTrue(fixture.lifecycle.withdrawMember(fence(revokingSecond), fixture.scope)
          .join().isEmpty());
      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope), Reason.UNAVAILABLE);
    }
  }

  @Test
  void staleWithdrawalCannotRemoveANewerIncarnation() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding original = activeBinding(65, 1, DEFAULT_EXPIRY);
      fixture.bindingStore.put(original);
      fixture.lifecycle.publishMember(fence(original), fixture.scope).join();

      DeploymentBinding revoking = original.beginRevocation();
      fixture.bindingStore.put(revoking);
      DeploymentBinding replacement = activeBinding(65, 2, DEFAULT_EXPIRY + 5_000);
      fixture.bindingStore.put(replacement);
      assertTrue(fixture.lifecycle.withdrawMember(fence(revoking), fixture.scope)
          .join().isEmpty());
      fixture.lifecycle.publishMember(fence(replacement), fixture.scope).join();

      Root current = fixture.lifecycle.withdrawMember(fence(revoking), fixture.scope)
          .join().orElseThrow();
      assertEquals(1, current.memberCount());
      MemberDirectoryLifecycle.Member member = fixture.lifecycle.read("group-a", fixture.scope)
          .join().members().getFirst();
      assertEquals(65, member.memberId());
      assertEquals(2, member.incarnation());
    }
  }

  @Test
  void anotherMemberMutationDoesNotAdvertiseAnUnpublishedIncarnation() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding original = activeBinding(68, 1, DEFAULT_EXPIRY);
      DeploymentBinding other = activeBinding(69, DEFAULT_EXPIRY);
      fixture.bindingStore.put(original);
      fixture.bindingStore.put(other);
      fixture.lifecycle.publishMember(fence(original), fixture.scope).join();

      DeploymentBinding replacement = activeBinding(68, 2, DEFAULT_EXPIRY + 5_000);
      fixture.bindingStore.put(replacement);
      fixture.lifecycle.publishMember(fence(other), fixture.scope).join();

      List<MemberDirectoryLifecycle.Member> members = fixture.lifecycle.read("group-a", fixture.scope)
          .join().members();
      assertEquals(List.of(69L), members.stream()
          .map(MemberDirectoryLifecycle.Member::memberId).toList());
    }
  }

  @Test
  void concurrentMemberPublicationsRetryAgainstTheNewRootWithoutLosingUpdates() {
    RootCasBarrierDirectoryStore directoryStore = new RootCasBarrierDirectoryStore();
    try (Fixture fixture = new Fixture(directoryStore)) {
      DeploymentBinding first = activeBinding(66, DEFAULT_EXPIRY);
      DeploymentBinding second = activeBinding(67, DEFAULT_EXPIRY);
      fixture.bindingStore.put(first);
      fixture.bindingStore.put(second);

      CompletableFuture<Root> firstPublication =
          fixture.lifecycle.publishMember(fence(first), fixture.scope);
      CompletableFuture<Root> secondPublication =
          fixture.lifecycle.publishMember(fence(second), fixture.scope);

      int firstCount = firstPublication.join().memberCount();
      int secondCount = secondPublication.join().memberCount();
      assertEquals(2, Math.max(firstCount, secondCount));
      assertEquals(List.of(66L, 67L), fixture.lifecycle.read("group-a", fixture.scope).join()
          .members().stream().map(MemberDirectoryLifecycle.Member::memberId).toList());
    }
  }

  @Test
  void rejectsEmptyOrCrossDomainPublicationRequests() {
    try (Fixture fixture = new Fixture()) {
      expectFailure(fixture.lifecycle.publish(List.of(), fixture.scope),
          IllegalArgumentException.class);

      DeploymentBindingFence first = fence(activeBinding(1, DEFAULT_EXPIRY));
      DeploymentBindingFence otherGroup = new DeploymentBindingFence(
          new DeploymentBinding.Key("trust-a", "group-b", 2), 1, 1);
      expectFailure(fixture.lifecycle.publish(List.of(first, otherGroup), fixture.scope),
          IllegalArgumentException.class);

      DeploymentBindingFence otherTrustDomain = new DeploymentBindingFence(
          new DeploymentBinding.Key("trust-b", "group-a", 2), 1, 1);
      expectFailure(fixture.lifecycle.publish(List.of(first, otherTrustDomain), fixture.scope),
          IllegalArgumentException.class);
      assertTrue(fixture.directoryStore.roots.isEmpty());
    }
  }

  @Test
  void revocationAfterPublisherValidationCannotReturnThePublishedMember() {
    PausingDirectoryStore directoryStore = new PausingDirectoryStore();
    try (Fixture fixture = new Fixture(directoryStore)) {
      DeploymentBinding active = activeBinding(7, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);

      CompletableFuture<Root> publication = fixture.lifecycle.publish(
          List.of(fence(active)), fixture.scope);
      assertFalse(publication.isDone());

      fixture.bindingStore.put(active.beginRevocation());
      directoryStore.releaseNextPageWrite();

      Root persistedRoot = fixture.directoryStore.root("group-a").orElseThrow();
      assertEquals(1, persistedRoot.memberCount());
      assertDirectoryFailure(publication, Reason.UNAVAILABLE);
      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope),
          Reason.UNAVAILABLE);
    }
  }

  @Test
  void strongReadsRejectRevokedAndRenewedBindingVersions() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(11, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();

      fixture.bindingStore.put(active.beginRevocation());
      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope),
          Reason.UNAVAILABLE);
    }

    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(12, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();

      fixture.bindingStore.put(active.renew(DEFAULT_EXPIRY + 1_000));
      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope),
          Reason.UNAVAILABLE);
    }
  }

  @Test
  void expiredAndMissingDirectoriesFailClosed() {
    try (Fixture fixture = new Fixture()) {
      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope),
          Reason.UNAVAILABLE);

      DeploymentBinding active = activeBinding(13, START.toEpochMilli());
      fixture.bindingStore.put(active);
      assertDirectoryFailure(fixture.lifecycle.publish(List.of(fence(active)), fixture.scope),
          Reason.UNAVAILABLE);
    }

    try (Fixture fixture = new Fixture()) {
      Instant expiry = START.plusSeconds(5);
      DeploymentBinding active = activeBinding(14, expiry.toEpochMilli());
      fixture.bindingStore.put(active);
      fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();

      fixture.clock.set(expiry);
      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope),
          Reason.UNAVAILABLE);
    }
  }

  @Test
  void missingPagesAndDigestMismatchesAreReportedAsCorruption() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(21, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      Root root = fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();
      fixture.directoryStore.removePage(root, 0);

      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope), Reason.CORRUPT);
    }

    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(22, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      Root root = fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();
      Page original = fixture.directoryStore.readPage(
          "group-a", root.generation(), root.generationId(), 0, fixture.scope).join()
          .orElseThrow();
      Page corrupted = new Page(original.tableGroupId(), original.generation(),
          original.generationId(), original.pageIndex(), original.pageCount(),
          List.of(new DeploymentBindingFence(active.key(), active.incarnation(),
              active.version() + 1)));
      fixture.directoryStore.replacePage(corrupted);

      assertDirectoryFailure(fixture.lifecycle.read("group-a", fixture.scope), Reason.CORRUPT);
    }
  }

  @Test
  void concurrentPublishersCannotOverwriteTheSameObservedRoot() {
    PairBarrierDirectoryStore directoryStore = new PairBarrierDirectoryStore();
    try (Fixture fixture = new Fixture(directoryStore)) {
      DeploymentBinding active = activeBinding(31, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      List<DeploymentBindingFence> fences = List.of(fence(active));

      CompletableFuture<Root> first = fixture.lifecycle.publish(fences, fixture.scope);
      CompletableFuture<Root> second = fixture.lifecycle.publish(fences, fixture.scope);

      int successes = (first.isCompletedExceptionally() ? 0 : 1)
          + (second.isCompletedExceptionally() ? 0 : 1);
      assertEquals(1, successes);
      CompletableFuture<Root> failed = first.isCompletedExceptionally() ? first : second;
      assertDirectoryFailure(failed, Reason.CONCURRENT_PUBLICATION);
      assertEquals(1, fixture.directoryStore.root("group-a").orElseThrow().generation());
    }
  }

  @Test
  void unknownRootCasOutcomeIsNotReportedAsSuccess() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(41, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      fixture.directoryStore.failNextCasAfterApply();

      BackendFailure failure = expectFailure(fixture.lifecycle.publish(
          List.of(fence(active)), fixture.scope), BackendFailure.class);
      assertEquals(BackendFailure.Category.UNKNOWN, failure.category());
      assertEquals(List.of(41L), fixture.lifecycle.read("group-a", fixture.scope).join()
          .members().stream().map(MemberDirectoryLifecycle.Member::memberId).toList());
    }
  }

  @Test
  void revisionReadUsesOneRootGenerationAndRejectsPublicationDuringTheRead() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(51, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      List<DeploymentBindingFence> fences = List.of(fence(active));
      fixture.lifecycle.publish(fences, fixture.scope).join();

      MemberDirectoryLifecycle.RevisionedSnapshot stable = fixture.lifecycle.readWithRevision(
          "group-a", fixture.scope, () -> CompletableFuture.completedFuture(73L)).join();
      assertEquals(73L, stable.publishedRevision());
      assertEquals(1, stable.directory().generation());

      CompletableFuture<MemberDirectoryLifecycle.RevisionedSnapshot> changed =
          fixture.lifecycle.readWithRevision("group-a", fixture.scope,
              () -> fixture.lifecycle.publish(fences, fixture.scope).thenApply(ignored -> 74L));
      assertDirectoryFailure(changed, Reason.CONCURRENT_PUBLICATION);
      assertEquals(2, fixture.directoryStore.root("group-a").orElseThrow().generation());
    }
  }

  @Test
  void resolvesOnlyOneActiveMemberForAnInstanceDigest() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(52, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();

      assertEquals(OptionalLong.of(active.memberId()), fixture.lifecycle
          .memberIdForInstanceDigest("group-a", active.instanceDigest(), fixture.scope).join());
      assertEquals(OptionalLong.empty(), fixture.lifecycle
          .memberIdForInstanceDigest("group-a", digest(9), fixture.scope).join());
    }
  }

  @Test
  void rejectsAmbiguousRevokedAndExpiredInstanceDigestMappings() {
    try (Fixture fixture = new Fixture()) {
      DeploymentBinding first = activeBinding(53, DEFAULT_EXPIRY);
      DeploymentBinding second = activeBinding(54, DEFAULT_EXPIRY);
      fixture.bindingStore.put(first);
      fixture.bindingStore.put(second);
      fixture.lifecycle.publish(List.of(fence(first), fence(second)), fixture.scope).join();

      assertDirectoryFailure(fixture.lifecycle.memberIdForInstanceDigest(
          "group-a", first.instanceDigest(), fixture.scope), Reason.CORRUPT);
    }

    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(55, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();
      fixture.bindingStore.put(active.beginRevocation());

      assertDirectoryFailure(fixture.lifecycle.memberIdForInstanceDigest(
          "group-a", active.instanceDigest(), fixture.scope), Reason.UNAVAILABLE);
    }

    try (Fixture fixture = new Fixture()) {
      DeploymentBinding active = activeBinding(56, DEFAULT_EXPIRY);
      fixture.bindingStore.put(active);
      fixture.lifecycle.publish(List.of(fence(active)), fixture.scope).join();
      fixture.clock.set(Instant.ofEpochMilli(DEFAULT_EXPIRY));

      assertDirectoryFailure(fixture.lifecycle.memberIdForInstanceDigest(
          "group-a", active.instanceDigest(), fixture.scope), Reason.UNAVAILABLE);
    }
  }

  @Test
  void scopeTimeoutAndCloseKeepTheirBackendFailureCategories() {
    try (RequestScope timedOut = RequestScope.withTimeoutNanos(0, () -> 0L)) {
      try (Fixture fixture = new Fixture()) {
        BackendFailure failure = expectFailure(
            fixture.lifecycle.read("group-a", timedOut), BackendFailure.class);
        assertEquals(BackendFailure.Category.TIMEOUT, failure.category());
      }
    }

    try (Fixture fixture = new Fixture()) {
      fixture.scope.close();
      BackendFailure failure = expectFailure(
          fixture.lifecycle.read("group-a", fixture.scope), BackendFailure.class);
      assertEquals(BackendFailure.Category.CANCELLED, failure.category());
    }
  }

  private static DeploymentBinding activeBinding(long memberId, long expiresAt) {
    return activeBinding(memberId, 1, expiresAt);
  }

  private static DeploymentBinding activeBinding(long memberId, long incarnation, long expiresAt) {
    return new DeploymentBinding("trust-a", "group-a", memberId, incarnation,
        digest(1), digest(2), digest(3), Set.of("member/read"),
        List.of(URI.create("https://member-" + Long.toUnsignedString(memberId) + ".example:2379")),
        expiresAt, 1, Phase.ACTIVE);
  }

  private static List<DeploymentBindingFence> fences(List<DeploymentBinding> bindings) {
    return bindings.stream().map(DeploymentBindingFence::from).toList();
  }

  private static DeploymentBindingFence fence(DeploymentBinding binding) {
    return DeploymentBindingFence.from(binding);
  }

  private static ByteKey digest(int value) {
    byte[] bytes = new byte[32];
    bytes[0] = (byte) value;
    return ByteKey.copyOf(bytes);
  }

  private static void assertDirectoryFailure(
      CompletableFuture<?> future, Reason expectedReason) {
    DirectoryFailure failure = expectFailure(future, DirectoryFailure.class);
    assertEquals(expectedReason, failure.reason());
  }

  private static <T extends Throwable> T expectFailure(
      CompletableFuture<?> future, Class<T> expectedType) {
    Throwable failure = assertThrows(CompletionException.class, future::join);
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    assertTrue(expectedType.isInstance(failure),
        "expected " + expectedType.getSimpleName() + " but received " + failure);
    return expectedType.cast(failure);
  }

  private static final class Fixture implements AutoCloseable {
    private final MutableClock clock = new MutableClock(START);
    private final InMemoryDirectoryStore directoryStore;
    private final InMemoryBindingStore bindingStore = new InMemoryBindingStore();
    private final RequestScope scope = RequestScope.withoutDeadline();
    private final MemberDirectoryLifecycle lifecycle;

    private Fixture() {
      this(new InMemoryDirectoryStore());
    }

    private Fixture(InMemoryDirectoryStore directoryStore) {
      this.directoryStore = directoryStore;
      this.lifecycle = new MemberDirectoryLifecycle(directoryStore, bindingStore, clock);
    }

    @Override
    public void close() {
      scope.close();
    }
  }

  private static final class InMemoryBindingStore implements DeploymentBindingStore {
    private final Map<DeploymentBinding.Key, DeploymentBinding> bindings = new HashMap<>();

    private synchronized void put(DeploymentBinding binding) {
      bindings.put(binding.key(), binding);
    }

    @Override
    public synchronized CompletionStage<Optional<DeploymentBinding>> read(
        DeploymentBinding.Key key, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(bindings.get(key)));
    }

    @Override
    public CompletionStage<Boolean> compareAndSet(DeploymentBinding.Key key,
        Optional<DeploymentBinding> expected, DeploymentBinding replacement, RequestScope scope) {
      throw new UnsupportedOperationException("directory lifecycle only reads bindings");
    }
  }

  private static class InMemoryDirectoryStore implements MemberDirectoryStore {
    private final Map<String, Root> roots = new HashMap<>();
    private final Map<PageKey, Page> pages = new HashMap<>();
    private boolean unknownAfterNextCas;

    @Override
    public synchronized CompletableFuture<Optional<Root>> readRoot(
        String tableGroupId, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(roots.get(tableGroupId)));
    }

    @Override
    public synchronized CompletableFuture<CreateResult> createPageIfAbsent(
        Page page, RequestScope scope) {
      PageKey key = PageKey.from(page);
      Page current = pages.get(key);
      if (current == null) {
        pages.put(key, page);
        return CompletableFuture.completedFuture(CreateResult.CREATED);
      }
      return CompletableFuture.completedFuture(current.equals(page)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public synchronized CompletableFuture<Optional<Page>> readPage(String tableGroupId,
        long generation, ByteKey generationId, int pageIndex, RequestScope scope) {
      PageKey key = new PageKey(tableGroupId, generation, generationId, pageIndex);
      return CompletableFuture.completedFuture(Optional.ofNullable(pages.get(key)));
    }

    @Override
    public synchronized CompletableFuture<Boolean> compareAndSetRoot(String tableGroupId,
        Optional<Root> expected, Root replacement, RequestScope scope) {
      Optional<Root> current = Optional.ofNullable(roots.get(tableGroupId));
      if (!current.equals(expected)) return CompletableFuture.completedFuture(false);
      roots.put(tableGroupId, replacement);
      if (unknownAfterNextCas) {
        unknownAfterNextCas = false;
        return CompletableFuture.failedFuture(
            new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }

    private synchronized Optional<Root> root(String tableGroupId) {
      return Optional.ofNullable(roots.get(tableGroupId));
    }

    private synchronized void failNextCasAfterApply() {
      unknownAfterNextCas = true;
    }

    private synchronized void removePage(Root root, int pageIndex) {
      pages.remove(new PageKey(root.tableGroupId(), root.generation(),
          root.generationId(), pageIndex));
    }

    private synchronized void replacePage(Page page) {
      pages.put(PageKey.from(page), page);
    }
  }

  private static final class PausingDirectoryStore extends InMemoryDirectoryStore {
    private final CompletableFuture<CreateResult> pageWriteGate = new CompletableFuture<>();
    private boolean pauseNextPageWrite = true;

    @Override
    public synchronized CompletableFuture<CreateResult> createPageIfAbsent(
        Page page, RequestScope scope) {
      CompletableFuture<CreateResult> stored = super.createPageIfAbsent(page, scope);
      if (!pauseNextPageWrite) return stored;
      pauseNextPageWrite = false;
      return pageWriteGate;
    }

    private void releaseNextPageWrite() {
      pageWriteGate.complete(CreateResult.CREATED);
    }
  }

  private static final class PairBarrierDirectoryStore extends InMemoryDirectoryStore {
    private final List<PendingPage> pendingPages = new ArrayList<>();

    @Override
    public CompletableFuture<CreateResult> createPageIfAbsent(Page page, RequestScope scope) {
      CreateResult result = super.createPageIfAbsent(page, scope).join();
      PendingPage pending = new PendingPage(new CompletableFuture<>(), result);
      List<PendingPage> released = List.of();
      synchronized (pendingPages) {
        pendingPages.add(pending);
        if (pendingPages.size() == 2) released = List.copyOf(pendingPages);
      }
      for (PendingPage ready : released) ready.future().complete(ready.result());
      return pending.future();
    }
  }

  private static final class RootCasBarrierDirectoryStore extends InMemoryDirectoryStore {
    private final List<PendingRootCas> pending = new ArrayList<>();
    private boolean firstPair = true;

    @Override
    public CompletableFuture<Boolean> compareAndSetRoot(String tableGroupId,
        Optional<Root> expected, Root replacement, RequestScope scope) {
      CompletableFuture<Boolean> result = new CompletableFuture<>();
      List<PendingRootCas> release = List.of();
      synchronized (pending) {
        if (!firstPair) return super.compareAndSetRoot(tableGroupId, expected, replacement, scope);
        pending.add(new PendingRootCas(tableGroupId, expected, replacement, scope, result));
        if (pending.size() == 2) {
          firstPair = false;
          release = List.copyOf(pending);
          pending.clear();
        }
      }
      for (PendingRootCas operation : release) {
        super.compareAndSetRoot(operation.tableGroupId(), operation.expected(),
            operation.replacement(), operation.scope()).whenComplete((applied, failure) -> {
              if (failure == null) operation.result().complete(applied);
              else operation.result().completeExceptionally(failure);
            });
      }
      return result;
    }
  }

  private record PendingPage(CompletableFuture<CreateResult> future, CreateResult result) {}

  private record PendingRootCas(String tableGroupId, Optional<Root> expected, Root replacement,
      RequestScope scope, CompletableFuture<Boolean> result) {}

  private record PageKey(String tableGroupId, long generation, ByteKey generationId, int pageIndex) {
    private static PageKey from(Page page) {
      return new PageKey(page.tableGroupId(), page.generation(), page.generationId(), page.pageIndex());
    }
  }

  private static final class MutableClock extends Clock {
    private final AtomicReference<Instant> current;
    private final ZoneId zone;

    private MutableClock(Instant current) {
      this(current, ZoneOffset.UTC);
    }

    private MutableClock(Instant current, ZoneId zone) {
      this.current = new AtomicReference<>(current);
      this.zone = zone;
    }

    private void set(Instant value) {
      current.set(value);
    }

    @Override
    public ZoneId getZone() {
      return zone;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return new MutableClock(instant(), zone);
    }

    @Override
    public Instant instant() {
      return current.get();
    }
  }
}
