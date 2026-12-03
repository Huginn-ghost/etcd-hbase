package io.etcdhbase.core.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;

/**
 * Strongly consistent root and immutable-page access for one table-group member directory.
 * Pages remain append-only within a physical system-table generation. Replacing or expiring a root
 * does not authorize physical page deletion; a reader may still hold that root and a publisher may
 * still be creating an unpublished generation. See
 * {@code docs/maintenance/j54-member-directory.md} for the reclamation boundary.
 */
public interface MemberDirectoryStore {
  int MAX_PAGE_MEMBERS = 64;
  int MAX_DIRECTORY_PAGES = 64;
  int MAX_DIRECTORY_MEMBERS = MAX_PAGE_MEMBERS * MAX_DIRECTORY_PAGES;
  int GENERATION_ID_BYTES = 16;
  int DIGEST_BYTES = 32;

  CompletableFuture<Optional<Root>> readRoot(String tableGroupId, RequestScope scope);

  /** ALREADY_PRESENT means the same immutable page bytes already exist at this page identity. */
  CompletableFuture<CreateResult> createPageIfAbsent(Page page, RequestScope scope);

  CompletableFuture<Optional<Page>> readPage(
      String tableGroupId, long generation, ByteKey generationId, int pageIndex,
      RequestScope scope);

  /** Replaces the root only when its complete current value equals {@code expected}. */
  CompletableFuture<Boolean> compareAndSetRoot(
      String tableGroupId, Optional<Root> expected, Root replacement, RequestScope scope);

  enum CreateResult {
    CREATED,
    ALREADY_PRESENT,
    CONFLICT
  }

  /** Immutable pointer to one complete generation. The root is the sole publication point. */
  record Root(String tableGroupId, long generation, ByteKey generationId, int pageCount,
      int memberCount, Instant expiresAt, ByteKey digest) {
    public Root {
      tableGroupId = requireIdentifier(tableGroupId, "tableGroupId");
      requireGeneration(generation, generationId);
      int expectedPageCount = pageCountFor(memberCount);
      if (pageCount != expectedPageCount) {
        throw new IllegalArgumentException("member directory root has invalid page bounds");
      }
      Objects.requireNonNull(expiresAt, "expiresAt");
      digest = requireDigest(digest);
    }
  }

  /** Immutable page containing only exact deployment-binding fences. */
  record Page(String tableGroupId, long generation, ByteKey generationId, int pageIndex,
      int pageCount, List<DeploymentBindingFence> bindings) {
    public Page {
      tableGroupId = requireIdentifier(tableGroupId, "tableGroupId");
      requireGeneration(generation, generationId);
      if (pageCount < 1 || pageCount > MAX_DIRECTORY_PAGES
          || pageIndex < 0 || pageIndex >= pageCount) {
        throw new IllegalArgumentException("member directory page index is invalid");
      }
      bindings = List.copyOf(Objects.requireNonNull(bindings, "bindings"));
      if (bindings.isEmpty() || bindings.size() > MAX_PAGE_MEMBERS) {
        throw new IllegalArgumentException("member directory page exceeds its entry bound");
      }
      String trustDomain = null;
      long previousMemberId = 0;
      for (DeploymentBindingFence fence : bindings) {
        Objects.requireNonNull(fence, "binding fence");
        if (!tableGroupId.equals(fence.key().tableGroupId())
            || (trustDomain != null && !trustDomain.equals(fence.key().trustDomain()))
            || (previousMemberId != 0
                && Long.compareUnsigned(fence.key().memberId(), previousMemberId) <= 0)) {
          throw new IllegalArgumentException(
              "member directory page bindings must be unique, ordered, and in one identity domain");
        }
        trustDomain = fence.key().trustDomain();
        previousMemberId = fence.key().memberId();
      }
    }
  }

  private static int pageCountFor(int memberCount) {
    if (memberCount < 1 || memberCount > MAX_DIRECTORY_MEMBERS) {
      throw new IllegalArgumentException("member directory exceeds its member bound");
    }
    return (memberCount + MAX_PAGE_MEMBERS - 1) / MAX_PAGE_MEMBERS;
  }

  private static void requireGeneration(long generation, ByteKey generationId) {
    Objects.requireNonNull(generationId, "generationId");
    if (generation <= 0 || generationId.length() != GENERATION_ID_BYTES) {
      throw new IllegalArgumentException("member directory generation is invalid");
    }
    for (byte value : generationId.bytes()) {
      if (value != 0) return;
    }
    throw new IllegalArgumentException("member directory generation is invalid");
  }

  private static ByteKey requireDigest(ByteKey value) {
    Objects.requireNonNull(value, "digest");
    if (value.length() != DIGEST_BYTES) {
      throw new IllegalArgumentException("member directory digest must be SHA-256");
    }
    return ByteKey.copyOf(value.bytes());
  }

  private static String requireIdentifier(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!Pattern.matches("[A-Za-z][A-Za-z0-9._-]{0,63}", value)) {
      throw new IllegalArgumentException(name + " must be a valid configured identifier");
    }
    return value;
  }
}
