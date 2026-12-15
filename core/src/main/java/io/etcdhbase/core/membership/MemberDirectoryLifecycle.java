package io.etcdhbase.core.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.membership.DeploymentBinding.Phase;
import io.etcdhbase.core.membership.MemberDirectoryStore.CreateResult;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.core.request.RequestScope;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Publishes bounded immutable member pages and reads one fenced, strongly consistent snapshot. */
public final class MemberDirectoryLifecycle {
  private static final int MAX_BINDING_READS_IN_FLIGHT = 64;
  private static final int MAX_PAGE_WRITES_IN_FLIGHT = 16;
  private static final int MAX_MEMBER_MUTATION_ATTEMPTS = 8;
  private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,63}");

  private final MemberDirectoryStore directories;
  private final DeploymentBindingStore bindings;
  private final Clock clock;

  public MemberDirectoryLifecycle(
      MemberDirectoryStore directories, DeploymentBindingStore bindings, Clock clock) {
    this.directories = Objects.requireNonNull(directories, "directories");
    this.bindings = Objects.requireNonNull(bindings, "bindings");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Publishes only the exact active bindings named by J54.2c fences. One root CAS publishes all
   * pages. A revocation can race after binding validation and before this CAS, so every read also
   * validates the exact fences against the strong binding store. A publisher makes one CAS attempt
   * and never retries an old snapshot over a newer generation. It rechecks every binding after
   * the root CAS before reporting publication success, so a publisher paused across revocation
   * cannot report a revoked generation as active.
   */
  public CompletableFuture<Root> publish(
      List<DeploymentBindingFence> requested, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    final List<DeploymentBindingFence> fences;
    try {
      fences = orderedFences(requested);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);

    String tableGroupId = fences.getFirst().key().tableGroupId();
    CompletableFuture<Optional<Root>> rootRead;
    try {
      rootRead = Objects.requireNonNull(
          directories.readRoot(tableGroupId, scope), "member directory root future");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return rootRead.thenCompose(value -> {
      Optional<Root> expected = Objects.requireNonNull(value, "member directory root result");
      expected.ifPresent(root -> requireRootMatches(tableGroupId, root));
      return readActiveBindings(fences, scope)
          .thenCompose(current -> publishObserved(tableGroupId, expected, fences, current, scope));
    });
  }

  /**
   * Adds or refreshes one member by merging against the current published root. The root remains
   * the sole bounded index of the member set; a competing publication is re-read before retrying.
   */
  public CompletableFuture<Root> publishMember(
      DeploymentBindingFence requested, RequestScope scope) {
    Objects.requireNonNull(requested, "requested");
    return mutateMember(requested, MemberMutation.PUBLISH, scope, 0)
        .thenApply(root -> root.orElseThrow(() ->
            unavailable("member publication produced no active directory")));
  }

  /**
   * Removes one revoked or expired incarnation. An empty active set is represented by no new root;
   * reads of a still-published stale root fail its exact binding fences closed.
   */
  public CompletableFuture<Optional<Root>> withdrawMember(
      DeploymentBindingFence withdrawn, RequestScope scope) {
    Objects.requireNonNull(withdrawn, "withdrawn");
    return mutateMember(withdrawn, MemberMutation.WITHDRAW, scope, 0);
  }

  private CompletableFuture<Optional<Root>> mutateMember(
      DeploymentBindingFence requested, MemberMutation mutation, RequestScope scope, int attempt) {
    Objects.requireNonNull(scope, "scope");
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);
    if (attempt >= MAX_MEMBER_MUTATION_ATTEMPTS) {
      return CompletableFuture.failedFuture(new DirectoryFailure(
          Reason.CONCURRENT_PUBLICATION, "member directory changed concurrently"));
    }

    String tableGroupId = requested.key().tableGroupId();
    CompletableFuture<Optional<Root>> rootRead;
    try {
      rootRead = Objects.requireNonNull(
          directories.readRoot(tableGroupId, scope), "member directory root future");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return rootRead.thenCompose(expected -> {
      Optional<Root> currentRoot = Objects.requireNonNull(expected, "member directory root result");
      currentRoot.ifPresent(root -> requireRootMatches(tableGroupId, root));
      return readPublishedFences(tableGroupId, currentRoot, scope).thenCompose(existing -> {
        if (!existing.isEmpty()
            && !existing.getFirst().key().trustDomain().equals(requested.key().trustDomain())) {
          return CompletableFuture.failedFuture(new IllegalArgumentException(
              "member directory mutation belongs to another trust domain"));
        }
        List<DeploymentBindingFence> reads = new ArrayList<>(existing);
        Set<DeploymentBinding.Key> keys = new HashSet<>();
        existing.forEach(fence -> keys.add(fence.key()));
        if (keys.add(requested.key())) reads.add(requested);
        return readBindingRecords(reads, scope).thenCompose(currentBindings ->
            reconcileMember(tableGroupId, currentRoot, existing, requested, mutation,
                currentBindings, scope));
      });
    }).handle((result, failure) -> {
      if (failure == null) return CompletableFuture.completedFuture(result);
      Throwable cause = CompletionFailures.unwrapCompletion(failure);
      if (cause instanceof DirectoryFailure directoryFailure
          && directoryFailure.reason() == Reason.CONCURRENT_PUBLICATION
          && attempt + 1 < MAX_MEMBER_MUTATION_ATTEMPTS) {
        return mutateMember(requested, mutation, scope, attempt + 1);
      }
      return CompletableFuture.<Optional<Root>>failedFuture(cause);
    }).thenCompose(result -> result);
  }

  private CompletableFuture<List<DeploymentBindingFence>> readPublishedFences(
      String tableGroupId, Optional<Root> root, RequestScope scope) {
    if (root.isEmpty()) return CompletableFuture.completedFuture(List.of());
    Root current = root.orElseThrow();
    requireRootMatches(tableGroupId, current);
    return readPages(current, scope).thenApply(pages -> verifyGeneration(current, pages));
  }

  private CompletableFuture<Map<DeploymentBinding.Key, Optional<DeploymentBinding>>>
      readBindingRecords(List<DeploymentBindingFence> fences, RequestScope scope) {
    return readBindingBatches(fences, 0,
        new java.util.HashMap<DeploymentBinding.Key, Optional<DeploymentBinding>>(), scope,
        (found, batch) -> {
          for (int offset = 0; offset < batch.values().size(); offset++) {
            found.put(fences.get(batch.firstIndex() + offset).key(), batch.values().get(offset));
          }
          return found;
        }).thenApply(Map::copyOf);
  }

  private <T> CompletableFuture<T> readBindingBatches(List<DeploymentBindingFence> fences,
      int first, T found, RequestScope scope,
      BiFunction<T, BindingReadBatch, T> consumeBatch) {
    if (first == fences.size()) return CompletableFuture.completedFuture(found);
    return readBindingBatch(fences, first, scope).thenCompose(batch ->
        readBindingBatches(fences, batch.nextIndex(), consumeBatch.apply(found, batch), scope,
            consumeBatch));
  }

  private CompletableFuture<BindingReadBatch> readBindingBatch(
      List<DeploymentBindingFence> fences, int first, RequestScope scope) {
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);

    int end = Math.min(first + MAX_BINDING_READS_IN_FLIGHT, fences.size());
    List<CompletableFuture<Optional<DeploymentBinding>>> reads = new ArrayList<>(end - first);
    for (int index = first; index < end; index++) {
      try {
        CompletionStage<Optional<DeploymentBinding>> read = Objects.requireNonNull(
            bindings.read(fences.get(index).key(), scope), "binding read future");
        reads.add(Objects.requireNonNull(read.toCompletableFuture(), "binding read future"));
      } catch (RuntimeException failure) {
        reads.add(CompletableFuture.failedFuture(failure));
      }
    }
    return CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)).thenApply(ignored -> {
      List<Optional<DeploymentBinding>> values = new ArrayList<>(reads.size());
      for (CompletableFuture<Optional<DeploymentBinding>> read : reads) {
        values.add(Objects.requireNonNull(read.join(), "binding read result"));
      }
      return new BindingReadBatch(first, values);
    });
  }

  private CompletableFuture<Optional<Root>> reconcileMember(
      String tableGroupId, Optional<Root> expectedRoot, List<DeploymentBindingFence> existing,
      DeploymentBindingFence requested, MemberMutation mutation,
      Map<DeploymentBinding.Key, Optional<DeploymentBinding>> currentBindings,
      RequestScope scope) {
    long observedAt = clock.millis();
    Map<DeploymentBinding.Key, DeploymentBinding> active = new java.util.HashMap<>();
    for (DeploymentBindingFence oldFence : existing) {
      Optional<DeploymentBinding> current = Objects.requireNonNull(
          currentBindings.get(oldFence.key()), "current member binding");
      if (current.isEmpty()) continue;
      DeploymentBinding binding = current.orElseThrow();
      if (!oldFence.key().equals(binding.key())) {
        return CompletableFuture.failedFuture(corrupt("member binding key does not match its fence"));
      }
      if (binding.incarnation() == oldFence.incarnation()
          && binding.acceptsNewOperationsAt(observedAt)) {
        active.put(binding.key(), binding);
      }
    }

    Optional<DeploymentBinding> requestedBinding = Objects.requireNonNull(
        currentBindings.get(requested.key()), "requested member binding");
    if (mutation == MemberMutation.PUBLISH) {
      DeploymentBinding binding = requestedBinding.orElseThrow(() ->
          unavailable("member binding fence is no longer current"));
      if (!requested.matches(binding) || !binding.acceptsNewOperationsAt(observedAt)) {
        return CompletableFuture.failedFuture(
            unavailable("member binding fence is expired or no longer current"));
      }
      active.put(binding.key(), binding);
    } else {
      DirectoryFailure withdrawalFailure = validateWithdrawal(requested, requestedBinding, observedAt);
      if (withdrawalFailure != null) return CompletableFuture.failedFuture(withdrawalFailure);
    }

    List<DeploymentBindingFence> next = active.values().stream()
        .map(DeploymentBindingFence::from).toList();
    if (next.isEmpty()) return CompletableFuture.completedFuture(Optional.empty());
    final List<DeploymentBindingFence> ordered;
    try {
      ordered = orderedFences(next);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }

    Instant expiresAt = active.values().stream()
        .map(binding -> Instant.ofEpochMilli(binding.expiresAtEpochMillis()))
        .min(Comparator.naturalOrder()).orElseThrow();
    if (expectedRoot.isPresent() && ordered.equals(existing)
        && expectedRoot.orElseThrow().expiresAt().equals(expiresAt)
        && expiresAt.isAfter(clock.instant())) {
      return CompletableFuture.completedFuture(expectedRoot);
    }

    return readActiveBindings(ordered, scope)
        .thenCompose(current -> publishObserved(tableGroupId, expectedRoot, ordered, current, scope))
        .thenApply(Optional::of);
  }

  private static DirectoryFailure validateWithdrawal(DeploymentBindingFence withdrawn,
      Optional<DeploymentBinding> current, long observedAt) {
    if (current.isEmpty()) return null;
    DeploymentBinding binding = current.orElseThrow();
    if (binding.incarnation() != withdrawn.incarnation()) return null;
    if ((binding.phase() == Phase.REVOKING || binding.phase() == Phase.REVOKED)
        && (withdrawn.matches(binding)
            || binding.phase() == Phase.REVOKED && withdrawn.version() < Long.MAX_VALUE
                && binding.version() == withdrawn.version() + 1)) {
      return null;
    }
    if (binding.phase() == Phase.ACTIVE && binding.isExpiredAt(observedAt)) return null;
    return unavailable("member withdrawal fence is no longer current");
  }

  /** Strongly reads one root generation, its immutable pages, and their exact live fences. */
  public CompletableFuture<Snapshot> read(String tableGroupId, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    String checkedTableGroup = requireIdentifier(tableGroupId, "tableGroupId");
    return readLiveRoot(checkedTableGroup, scope)
        .thenCompose(root -> readSnapshot(root, scope));
  }

  /**
   * Resolves one active member by the opaque instance digest stored in its durable binding.
   * The root, pages, binding fences, expiry and revocation state are checked on every call.
   */
  public CompletableFuture<OptionalLong> memberIdForInstanceDigest(
      String tableGroupId, ByteKey instanceDigest, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    ByteKey checkedDigest = Objects.requireNonNull(instanceDigest, "instanceDigest");
    if (checkedDigest.length() != 32) {
      throw new IllegalArgumentException("instance digest must contain a 32-byte SHA-256 digest");
    }
    String checkedTableGroup = requireIdentifier(tableGroupId, "tableGroupId");
    return readLiveRoot(checkedTableGroup, scope)
        .thenCompose(root -> readValidatedBindings(root, scope))
        .thenApply(bindings -> findMemberIdForInstanceDigest(bindings, checkedDigest));
  }

  /** Reads one exact binding only when its current fence is present in the published root. */
  public CompletableFuture<Optional<DeploymentBinding>> readPublishedBinding(
      DeploymentBinding.Key key, RequestScope scope) {
    Objects.requireNonNull(key, "key");
    Objects.requireNonNull(scope, "scope");
    return readLiveRoot(key.tableGroupId(), scope).thenCompose(root ->
        readPages(root, scope).thenCompose(pages -> {
          List<DeploymentBindingFence> published = verifyGeneration(root, pages);
          DeploymentBindingFence fence = published.stream()
              .filter(candidate -> candidate.key().equals(key)).findFirst().orElse(null);
          if (fence == null) return CompletableFuture.completedFuture(
              Optional.<DeploymentBinding>empty());
          return readActiveBindings(List.of(fence), scope).thenApply(current -> {
            if (!root.expiresAt().isAfter(Instant.ofEpochMilli(clock.millis()))) {
              throw unavailable("member directory root has expired");
            }
            return current.stream().findFirst();
          });
        }));
  }

  private static OptionalLong findMemberIdForInstanceDigest(
      List<DeploymentBinding> bindings, ByteKey instanceDigest) {
    long foundMemberId = 0;
    for (DeploymentBinding binding : bindings) {
      if (!binding.instanceDigest().equals(instanceDigest)) continue;
      if (foundMemberId != 0) {
        throw corrupt("member directory contains a duplicate instance digest");
      }
      foundMemberId = binding.memberId();
    }
    return foundMemberId == 0 ? OptionalLong.empty() : OptionalLong.of(foundMemberId);
  }

  /**
   * Reads the revision only while the same strong directory root remains current. A concurrent
   * publication makes the header ambiguous, so this call fails closed instead of pairing a
   * revision observed beside one root with members from another generation.
   */
  public CompletableFuture<RevisionedSnapshot> readWithRevision(
      String tableGroupId, RequestScope scope, Supplier<CompletableFuture<Long>> readPublishedRevision) {
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(readPublishedRevision, "readPublishedRevision");
    String checkedTableGroup = requireIdentifier(tableGroupId, "tableGroupId");
    return readLiveRoot(checkedTableGroup, scope).thenCompose(before -> {
      CompletableFuture<Long> revisionRead;
      try {
        revisionRead = Objects.requireNonNull(
            readPublishedRevision.get(), "published revision future");
      } catch (RuntimeException failure) {
        return CompletableFuture.failedFuture(failure);
      }
      return revisionRead.thenCompose(revision -> {
        if (revision == null || revision < 0) {
          return CompletableFuture.failedFuture(corrupt("published revision is invalid"));
        }
        return readLiveRoot(checkedTableGroup, scope).thenCompose(after -> {
          if (!before.equals(after)) {
            return CompletableFuture.failedFuture(new DirectoryFailure(
                Reason.CONCURRENT_PUBLICATION, "member directory changed during revision read"));
          }
          return readSnapshot(after, scope)
              .thenApply(snapshot -> new RevisionedSnapshot(revision, snapshot));
        });
      });
    });
  }

  private CompletableFuture<Root> readLiveRoot(String tableGroupId, RequestScope scope) {
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);
    CompletableFuture<Optional<Root>> rootRead;
    try {
      rootRead = Objects.requireNonNull(
          directories.readRoot(tableGroupId, scope), "member directory root future");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return rootRead.thenApply(value -> {
      Root root = Objects.requireNonNull(value, "member directory root result")
          .orElseThrow(() -> unavailable("member directory has no published root"));
      requireRootMatches(tableGroupId, root);
      if (!root.expiresAt().isAfter(clock.instant())) {
        throw unavailable("member directory root has expired");
      }
      return root;
    });
  }

  private CompletableFuture<Snapshot> readSnapshot(Root root, RequestScope scope) {
    return readValidatedBindings(root, scope).thenApply(current -> {
      List<Member> members = new ArrayList<>(current.size());
      for (DeploymentBinding binding : current) {
        members.add(new Member(binding.memberId(), binding.incarnation(), binding.clientUrls(),
            Instant.ofEpochMilli(binding.expiresAtEpochMillis())));
      }
      return new Snapshot(root.generation(), root.generationId(), root.expiresAt(), members);
    });
  }

  private CompletableFuture<List<DeploymentBinding>> readValidatedBindings(
      Root root, RequestScope scope) {
    if (!root.expiresAt().isAfter(clock.instant())) {
      return CompletableFuture.failedFuture(unavailable("member directory root has expired"));
    }
    return readPages(root, scope).thenCompose(pages -> {
      List<DeploymentBindingFence> fences = verifyGeneration(root, pages);
      return readActiveBindings(fences, scope).thenApply(current -> {
        long completedAt = clock.millis();
        if (!root.expiresAt().isAfter(Instant.ofEpochMilli(completedAt))) {
          throw unavailable("member directory root has expired");
        }
        Instant earliestBindingExpiry = current.stream()
            .map(binding -> Instant.ofEpochMilli(binding.expiresAtEpochMillis()))
            .min(Comparator.naturalOrder()).orElseThrow();
        if (!root.expiresAt().equals(earliestBindingExpiry)) {
          throw corrupt("member directory expiry does not match its bindings");
        }
        for (int index = 0; index < current.size(); index++) {
          DeploymentBinding binding = current.get(index);
          if (!fences.get(index).matches(binding) || binding.phase() != Phase.ACTIVE
              || !binding.acceptsNewOperationsAt(completedAt)) {
            throw unavailable("member binding fence is expired or no longer current");
          }
        }
        return current;
      });
    });
  }

  private CompletableFuture<Root> publishObserved(String tableGroupId, Optional<Root> expected,
      List<DeploymentBindingFence> fences, List<DeploymentBinding> current, RequestScope scope) {
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);

    long publishAt = clock.millis();
    Instant expiresAt = null;
    for (int index = 0; index < fences.size(); index++) {
      DeploymentBinding binding = current.get(index);
      if (!fences.get(index).matches(binding) || binding.phase() != Phase.ACTIVE
          || !binding.acceptsNewOperationsAt(publishAt)) {
        return CompletableFuture.failedFuture(unavailable("member binding is expired or revoked"));
      }
      Instant bindingExpiry = Instant.ofEpochMilli(binding.expiresAtEpochMillis());
      if (expiresAt == null || bindingExpiry.isBefore(expiresAt)) expiresAt = bindingExpiry;
    }
    if (expiresAt == null || !expiresAt.isAfter(clock.instant())) {
      return CompletableFuture.failedFuture(unavailable("member directory has no live binding"));
    }

    long generation;
    try {
      generation = Math.addExact(expected.map(Root::generation).orElse(0L), 1L);
    } catch (ArithmeticException exhausted) {
      return CompletableFuture.failedFuture(corrupt("member directory generation is exhausted"));
    }
    ByteKey generationId = nextGenerationId();
    int pageCount = pageCount(fences.size());
    List<Page> pages = pages(tableGroupId, generation, generationId, pageCount, fences);
    ByteKey digest = MemberDirectoryDigests.compute(tableGroupId, generation, generationId,
        pageCount, fences.size(), expiresAt, pages);
    Root replacement = new Root(
        tableGroupId, generation, generationId, pageCount, fences.size(), expiresAt, digest);

    return createPages(pages, 0, scope).thenCompose(ignored -> {
      BackendFailure latestScopeFailure = scopeFailure(scope);
      if (latestScopeFailure != null) {
        return CompletableFuture.failedFuture(latestScopeFailure);
      }
      if (!replacement.expiresAt().isAfter(clock.instant())) {
        return CompletableFuture.failedFuture(unavailable("member directory expired before publication"));
      }
      CompletableFuture<Boolean> rootCas;
      try {
        rootCas = Objects.requireNonNull(directories.compareAndSetRoot(
            tableGroupId, expected, replacement, scope), "member directory root CAS future");
      } catch (RuntimeException failure) {
        return CompletableFuture.failedFuture(failure);
      }
      return rootCas.thenCompose(applied -> {
        if (!applied) {
          return CompletableFuture.failedFuture(new DirectoryFailure(
              Reason.CONCURRENT_PUBLICATION, "member directory changed concurrently"));
        }
        return readActiveBindings(fences, scope).thenApply(ignoredBindingReads -> replacement);
      });
    });
  }

  private CompletableFuture<List<DeploymentBinding>> readActiveBindings(
      List<DeploymentBindingFence> fences, RequestScope scope) {
    return readBindingBatches(fences, 0, new ArrayList<DeploymentBinding>(fences.size()), scope,
        (found, batch) -> {
          long observedAt = clock.millis();
          for (int offset = 0; offset < batch.values().size(); offset++) {
            Optional<DeploymentBinding> value = batch.values().get(offset);
            DeploymentBinding binding = value.orElseThrow(() ->
                unavailable("member binding fence is no longer current"));
            DeploymentBindingFence fence = fences.get(batch.firstIndex() + offset);
            if (!fence.matches(binding) || binding.phase() != Phase.ACTIVE
                || !binding.acceptsNewOperationsAt(observedAt)) {
              throw unavailable("member binding fence is expired or no longer current");
            }
            found.add(binding);
          }
          return found;
    }).thenApply(List::copyOf);
  }

  private CompletableFuture<Void> createPages(List<Page> pages, int first, RequestScope scope) {
    if (first == pages.size()) return CompletableFuture.completedFuture(null);
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);

    int end = Math.min(first + MAX_PAGE_WRITES_IN_FLIGHT, pages.size());
    List<CompletableFuture<CreateResult>> creates = new ArrayList<>(end - first);
    for (int index = first; index < end; index++) {
      try {
        creates.add(Objects.requireNonNull(
            directories.createPageIfAbsent(pages.get(index), scope), "member directory page future"));
      } catch (RuntimeException failure) {
        creates.add(CompletableFuture.failedFuture(failure));
      }
    }
    CompletableFuture<?>[] pending = creates.toArray(CompletableFuture[]::new);
    return CompletableFuture.allOf(pending).thenCompose(ignored -> {
      for (CompletableFuture<CreateResult> create : creates) {
        CreateResult result = Objects.requireNonNull(create.join(), "member directory page result");
        if (result == CreateResult.CONFLICT) {
          return CompletableFuture.failedFuture(
              corrupt("member directory immutable page identity has different content"));
        }
      }
      return createPages(pages, end, scope);
    });
  }

  private CompletableFuture<List<Page>> readPages(Root root, RequestScope scope) {
    BackendFailure scopeFailure = scopeFailure(scope);
    if (scopeFailure != null) return CompletableFuture.failedFuture(scopeFailure);
    List<CompletableFuture<Optional<Page>>> reads = new ArrayList<>(root.pageCount());
    for (int pageIndex = 0; pageIndex < root.pageCount(); pageIndex++) {
      int expectedIndex = pageIndex;
      try {
        reads.add(Objects.requireNonNull(directories.readPage(root.tableGroupId(), root.generation(),
            root.generationId(), expectedIndex, scope), "member directory page read future"));
      } catch (RuntimeException failure) {
        reads.add(CompletableFuture.failedFuture(failure));
      }
    }
    CompletableFuture<?>[] pending = reads.toArray(CompletableFuture[]::new);
    return CompletableFuture.allOf(pending).thenApply(ignored -> {
      List<Page> pages = new ArrayList<>(reads.size());
      for (int pageIndex = 0; pageIndex < reads.size(); pageIndex++) {
        Optional<Page> value = Objects.requireNonNull(reads.get(pageIndex).join(),
            "member directory page read result");
        Page page = value.orElseThrow(() -> corrupt("member directory page is missing"));
        requirePageMatches(root, pageIndex, page);
        pages.add(page);
      }
      return List.copyOf(pages);
    });
  }

  private List<DeploymentBindingFence> verifyGeneration(Root root, List<Page> pages) {
    int expectedPages = pageCount(root.memberCount());
    if (pages.size() != expectedPages || root.pageCount() != expectedPages) {
      throw corrupt("member directory page count is invalid");
    }
    List<DeploymentBindingFence> fences = new ArrayList<>(root.memberCount());
    Set<DeploymentBinding.Key> seen = new HashSet<>();
    String trustDomain = null;
    long previousMemberId = 0;
    for (int pageIndex = 0; pageIndex < pages.size(); pageIndex++) {
      Page page = pages.get(pageIndex);
      int expectedEntries = Math.min(MemberDirectoryStore.MAX_PAGE_MEMBERS,
          root.memberCount() - pageIndex * MemberDirectoryStore.MAX_PAGE_MEMBERS);
      if (page.bindings().size() != expectedEntries) {
        throw corrupt("member directory page entry count is invalid");
      }
      for (DeploymentBindingFence fence : page.bindings()) {
        if (!root.tableGroupId().equals(fence.key().tableGroupId())
            || !seen.add(fence.key())
            || (trustDomain != null && !trustDomain.equals(fence.key().trustDomain()))
            || (previousMemberId != 0
                && Long.compareUnsigned(fence.key().memberId(), previousMemberId) <= 0)) {
          throw corrupt("member directory binding fences are invalid");
        }
        trustDomain = fence.key().trustDomain();
        previousMemberId = fence.key().memberId();
        fences.add(fence);
      }
    }
    if (fences.size() != root.memberCount()) {
      throw corrupt("member directory member count is invalid");
    }
    ByteKey digest = MemberDirectoryDigests.compute(root.tableGroupId(), root.generation(),
        root.generationId(), root.pageCount(), root.memberCount(), root.expiresAt(), pages);
    if (!digest.equals(root.digest())) throw corrupt("member directory digest does not match");
    return List.copyOf(fences);
  }

  private static List<DeploymentBindingFence> orderedFences(
      List<DeploymentBindingFence> requested) {
    Objects.requireNonNull(requested, "requested");
    if (requested.isEmpty() || requested.size() > MemberDirectoryStore.MAX_DIRECTORY_MEMBERS) {
      throw new IllegalArgumentException("member directory input exceeds its bound");
    }
    List<DeploymentBindingFence> fences = new ArrayList<>(requested.size());
    for (DeploymentBindingFence fence : requested) {
      fences.add(Objects.requireNonNull(fence, "binding fence"));
    }
    fences.sort((left, right) -> Long.compareUnsigned(
        left.key().memberId(), right.key().memberId()));
    String tableGroupId = fences.getFirst().key().tableGroupId();
    String trustDomain = fences.getFirst().key().trustDomain();
    Set<DeploymentBinding.Key> seen = new HashSet<>();
    long previousMemberId = 0;
    for (DeploymentBindingFence fence : fences) {
      if (!tableGroupId.equals(fence.key().tableGroupId())
          || !trustDomain.equals(fence.key().trustDomain())
          || !seen.add(fence.key())
          || (previousMemberId != 0
              && Long.compareUnsigned(fence.key().memberId(), previousMemberId) <= 0)) {
        throw new IllegalArgumentException(
            "member directory fences must be unique and belong to one identity domain");
      }
      previousMemberId = fence.key().memberId();
    }
    return List.copyOf(fences);
  }

  private static List<Page> pages(String tableGroupId, long generation, ByteKey generationId,
      int pageCount, List<DeploymentBindingFence> fences) {
    List<Page> pages = new ArrayList<>(pageCount);
    for (int pageIndex = 0; pageIndex < pageCount; pageIndex++) {
      int start = pageIndex * MemberDirectoryStore.MAX_PAGE_MEMBERS;
      int end = Math.min(start + MemberDirectoryStore.MAX_PAGE_MEMBERS, fences.size());
      pages.add(new Page(tableGroupId, generation, generationId, pageIndex, pageCount,
          fences.subList(start, end)));
    }
    return List.copyOf(pages);
  }

  private static void requireRootMatches(String tableGroupId, Root root) {
    if (!tableGroupId.equals(root.tableGroupId())) {
      throw corrupt("member directory root belongs to another table group");
    }
  }

  private static void requirePageMatches(Root root, int pageIndex, Page page) {
    if (!root.tableGroupId().equals(page.tableGroupId())
        || root.generation() != page.generation()
        || !root.generationId().equals(page.generationId())
        || root.pageCount() != page.pageCount()
        || pageIndex != page.pageIndex()) {
      throw corrupt("member directory page belongs to another generation");
    }
  }

  private static ByteKey nextGenerationId() {
    UUID uuid = UUID.randomUUID();
    ByteBuffer bytes = ByteBuffer.allocate(MemberDirectoryStore.GENERATION_ID_BYTES)
        .putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
    return ByteKey.copyOf(bytes.array());
  }

  private static int pageCount(int memberCount) {
    return (memberCount + MemberDirectoryStore.MAX_PAGE_MEMBERS - 1)
        / MemberDirectoryStore.MAX_PAGE_MEMBERS;
  }

  private static String requireIdentifier(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!IDENTIFIER.matcher(value).matches()) {
      throw new IllegalArgumentException(name + " must be a valid configured identifier");
    }
    return value;
  }

  private static BackendFailure scopeFailure(RequestScope scope) {
    if (scope.isDeadlineExceeded()) return new BackendFailure(BackendFailure.Category.TIMEOUT);
    if (scope.isClosed()) return new BackendFailure(BackendFailure.Category.CANCELLED);
    return null;
  }

  private static DirectoryFailure unavailable(String message) {
    return new DirectoryFailure(Reason.UNAVAILABLE, message);
  }

  private static DirectoryFailure corrupt(String message) {
    return new DirectoryFailure(Reason.CORRUPT, message);
  }

  public record RevisionedSnapshot(long publishedRevision, Snapshot directory) {
    public RevisionedSnapshot {
      if (publishedRevision < 0) {
        throw new IllegalArgumentException("published revision must not be negative");
      }
      Objects.requireNonNull(directory, "directory");
    }
  }

  public record Snapshot(long generation, ByteKey generationId, Instant expiresAt,
      List<Member> members) {
    public Snapshot {
      Objects.requireNonNull(generationId, "generationId");
      Objects.requireNonNull(expiresAt, "expiresAt");
      members = List.copyOf(Objects.requireNonNull(members, "members"));
      if (generation <= 0 || generationId.length() != MemberDirectoryStore.GENERATION_ID_BYTES
          || members.isEmpty() || members.size() > MemberDirectoryStore.MAX_DIRECTORY_MEMBERS) {
        throw new IllegalArgumentException("member directory snapshot is invalid");
      }
    }
  }

  private record BindingReadBatch(int firstIndex, List<Optional<DeploymentBinding>> values) {
    private BindingReadBatch {
      values = List.copyOf(Objects.requireNonNull(values, "values"));
    }

    private int nextIndex() {
      return firstIndex + values.size();
    }
  }

  public record Member(long memberId, long incarnation, List<URI> clientUrls, Instant expiresAt) {
    public Member {
      if (memberId == 0 || incarnation <= 0) {
        throw new IllegalArgumentException("member directory member is invalid");
      }
      clientUrls = DeploymentBinding.immutableClientUrls(clientUrls);
      Objects.requireNonNull(expiresAt, "expiresAt");
    }
  }

  public static final class DirectoryFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final Reason reason;

    private DirectoryFailure(Reason reason, String message) {
      super(message);
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    public Reason reason() { return reason; }
  }

  public enum Reason {
    UNAVAILABLE,
    CORRUPT,
    CONCURRENT_PUBLICATION
  }

  private enum MemberMutation {
    PUBLISH,
    WITHDRAW
  }
}
