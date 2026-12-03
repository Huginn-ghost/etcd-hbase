package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.membership.MemberDirectoryStore.CreateResult;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.MemberDirectoryMessages;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Strong-read and exact-CAS adapter for the descriptor-gated member-directory records. */
public final class HBaseMemberDirectoryStore implements MemberDirectoryStore {
  private static final ByteKey ROOT_IDENTITY = ByteKey.copyOf(new byte[] {'R'});
  private static final byte PAGE_KEY_FORMAT = 1;

  private final SystemRecordStore records;
  private final String tableGroupId;

  public HBaseMemberDirectoryStore(HBaseSystemRecordStore records) {
    HBaseSystemRecordStore checkedRecords = Objects.requireNonNull(records, "records");
    checkedRecords.requireMemberDirectory();
    this.records = checkedRecords;
    this.tableGroupId = checkedRecords.tableGroupId();
  }

  public static CompletableFuture<HBaseMemberDirectoryStore> open(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      SystemTableBinding binding,
      RequestScope scope) {
    return HBaseSystemRecordStore.open(factory, identity, binding, scope)
        .thenApply(HBaseMemberDirectoryStore::new);
  }

  @Override
  public CompletableFuture<Optional<Root>> readRoot(String requestedTableGroupId,
      RequestScope scope) {
    requireTableGroup(requestedTableGroupId);
    Objects.requireNonNull(scope, "scope");
    return records.read(SystemRecordType.MEMBER_DIRECTORY_ROOT, ROOT_IDENTITY, scope)
        .thenApply(encoded -> encoded.map(this::decodeRoot));
  }

  @Override
  public CompletableFuture<CreateResult> createPageIfAbsent(Page page, RequestScope scope) {
    Objects.requireNonNull(page, "page");
    Objects.requireNonNull(scope, "scope");
    requireTableGroup(page.tableGroupId());
    ByteKey identity = pageIdentity(page.generation(), page.generationId(), page.pageIndex());
    ByteKey encoded = ByteKey.copyOf(MemberDirectoryMessages.encodePage(page));
    return records.createIfAbsent(SystemRecordType.MEMBER_DIRECTORY_PAGE,
        identity, encoded, scope).thenApply(HBaseMemberDirectoryStore::mapCreateResult);
  }

  @Override
  public CompletableFuture<Optional<Page>> readPage(String requestedTableGroupId,
      long generation, ByteKey generationId, int pageIndex, RequestScope scope) {
    requireTableGroup(requestedTableGroupId);
    Objects.requireNonNull(scope, "scope");
    ByteKey identity = pageIdentity(generation, generationId, pageIndex);
    return records.read(SystemRecordType.MEMBER_DIRECTORY_PAGE, identity, scope)
        .thenApply(encoded -> encoded.map(value -> decodePage(
            value, generation, generationId, pageIndex)));
  }

  @Override
  public CompletableFuture<Boolean> compareAndSetRoot(String requestedTableGroupId,
      Optional<Root> expected, Root replacement, RequestScope scope) {
    requireTableGroup(requestedTableGroupId);
    Objects.requireNonNull(expected, "expected");
    Objects.requireNonNull(replacement, "replacement");
    Objects.requireNonNull(scope, "scope");
    requireTableGroup(replacement.tableGroupId());
    expected.ifPresent(root -> requireTableGroup(root.tableGroupId()));
    Optional<ByteKey> encodedExpected = expected.map(HBaseMemberDirectoryStore::encodeRoot);
    ByteKey encodedReplacement = encodeRoot(replacement);
    return records.compareAndSet(SystemRecordType.MEMBER_DIRECTORY_ROOT, ROOT_IDENTITY,
        encodedExpected, encodedReplacement, scope);
  }

  private Root decodeRoot(ByteKey encoded) {
    Root root = MemberDirectoryMessages.decodeRoot(encoded.bytes());
    requireStoredTableGroup(root.tableGroupId());
    return root;
  }

  private Page decodePage(ByteKey encoded, long generation, ByteKey generationId, int pageIndex) {
    Page page = MemberDirectoryMessages.decodePage(encoded.bytes());
    requireStoredTableGroup(page.tableGroupId());
    if (page.generation() != generation || !page.generationId().equals(generationId)
        || page.pageIndex() != pageIndex) {
      throw new IllegalArgumentException(
          "stored member directory page does not match its identity");
    }
    return page;
  }

  private void requireTableGroup(String requestedTableGroupId) {
    if (!tableGroupId.equals(requestedTableGroupId)) {
      throw new IllegalArgumentException(
          "member directory belongs to a different table group");
    }
  }

  private void requireStoredTableGroup(String storedTableGroupId) {
    if (!tableGroupId.equals(storedTableGroupId)) {
      throw new IllegalArgumentException(
          "stored member directory record belongs to a different table group");
    }
  }

  private static CreateResult mapCreateResult(SystemRecordStore.CreateResult result) {
    return switch (Objects.requireNonNull(result, "create result")) {
      case CREATED -> CreateResult.CREATED;
      case ALREADY_PRESENT -> CreateResult.ALREADY_PRESENT;
      case CONFLICT -> CreateResult.CONFLICT;
    };
  }

  private static ByteKey encodeRoot(Root root) {
    return ByteKey.copyOf(MemberDirectoryMessages.encodeRoot(root));
  }

  private static ByteKey pageIdentity(long generation, ByteKey generationId, int pageIndex) {
    Objects.requireNonNull(generationId, "generationId");
    byte[] generationBytes = generationId.bytes();
    if (generation <= 0 || generationBytes.length != GENERATION_ID_BYTES
        || pageIndex < 0 || pageIndex >= MAX_DIRECTORY_PAGES || isAllZero(generationBytes)) {
      throw new IllegalArgumentException("member directory page identity is invalid");
    }
    ByteBuffer identity = ByteBuffer.allocate(Byte.BYTES + Long.BYTES
        + GENERATION_ID_BYTES + Integer.BYTES);
    identity.put(PAGE_KEY_FORMAT).putLong(generation).put(generationBytes).putInt(pageIndex);
    return ByteKey.copyOf(identity.array());
  }

  private static boolean isAllZero(byte[] value) {
    for (byte element : value) {
      if (element != 0) return false;
    }
    return true;
  }
}
