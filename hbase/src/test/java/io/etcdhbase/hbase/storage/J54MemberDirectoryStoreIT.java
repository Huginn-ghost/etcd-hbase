package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.membership.MemberDirectoryStore.CreateResult;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.MemberDirectoryMessages;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.junit.jupiter.api.Test;

/** Real HBase descriptor gating, immutable-page writes, root CAS, and durable readback. */
class J54MemberDirectoryStoreIT {
  @Test
  void rejectsStoredRootAndPageIdentityMismatchesAsCorrupt() throws Exception {
    try (var environment = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(2))) {
      AsyncConnection connection = M1TestEnvironment.await(environment.factory()
          .connectionFor(environment.identity()).toCompletableFuture());
      TableDescriptor descriptor = M1TestEnvironment.await(
          connection.getAdmin().getDescriptor(environment.system().table()));
      M1TestEnvironment.await(connection.getAdmin().modifyTable(
          environment.system().withMemberDirectoryCapability(descriptor)));

      HBaseSystemRecordStore records = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), environment.system(), scope));
      Root foreignRoot = new Root("other-group", 1, generationId(7), 1, 1,
          Instant.parse("2030-01-01T00:00:00Z"), ByteKey.copyOf(new byte[32]));
      records.createIfAbsent(SystemRecordType.MEMBER_DIRECTORY_ROOT,
          ByteKey.copyOf(new byte[] {'R'}),
          ByteKey.copyOf(MemberDirectoryMessages.encodeRoot(foreignRoot)), scope).join();

      var store = new HBaseMemberDirectoryStore(records);
      CompletionException failure = assertThrows(CompletionException.class,
          () -> store.readRoot("m1", scope).join());
      assertInstanceOf(IllegalArgumentException.class, failure.getCause());

      ByteKey pageGenerationId = generationId(8);
      Page mismatchedPage = new Page("m1", 2, pageGenerationId, 0, 1,
          List.of(new DeploymentBindingFence(
              new DeploymentBinding.Key("trust-a", "m1", 7), 2, 3)));
      records.createIfAbsent(SystemRecordType.MEMBER_DIRECTORY_PAGE,
          pageIdentity(1, pageGenerationId, 0),
          ByteKey.copyOf(MemberDirectoryMessages.encodePage(mismatchedPage)), scope).join();
      CompletionException pageFailure = assertThrows(CompletionException.class,
          () -> store.readPage("m1", 1, pageGenerationId, 0, scope).join());
      assertInstanceOf(IllegalArgumentException.class, pageFailure.getCause());
    }
  }

  @Test
  void persistsImmutablePagesAndPublishesRootsWithExactCas() throws Exception {
    try (var environment = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(2))) {
      AsyncConnection connection = M1TestEnvironment.await(environment.factory()
          .connectionFor(environment.identity()).toCompletableFuture());
      TableDescriptor before = M1TestEnvironment.await(
          connection.getAdmin().getDescriptor(environment.system().table()));
      assertFalse(environment.system().supportsMemberDirectory(before));

      HBaseSystemRecordStore legacyRecords = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), environment.system(), scope));
      assertFalse(legacyRecords.supportsMemberDirectory());
      assertThrows(IllegalStateException.class, () -> new HBaseMemberDirectoryStore(legacyRecords));

      TableDescriptor enabled = environment.system().withMemberDirectoryCapability(before);
      M1TestEnvironment.await(connection.getAdmin().modifyTable(enabled));
      TableDescriptor persistedDescriptor = M1TestEnvironment.await(
          connection.getAdmin().getDescriptor(environment.system().table()));
      assertTrue(environment.system().supportsMemberDirectory(persistedDescriptor));

      HBaseSystemRecordStore records = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), environment.system(), scope));
      assertTrue(records.supportsMemberDirectory());
      var store = new HBaseMemberDirectoryStore(records);

      assertEquals(Optional.empty(), store.readRoot("m1", scope).join());
      assertThrows(IllegalArgumentException.class, () -> store.readRoot("other", scope));

      var firstFence = new DeploymentBindingFence(
          new DeploymentBinding.Key("trust-a", "m1", 7), 2, 3);
      var conflictingFence = new DeploymentBindingFence(
          new DeploymentBinding.Key("trust-a", "m1", 7), 2, 4);
      ByteKey firstGenerationId = generationId(1);
      Page firstPage = new Page("m1", 1, firstGenerationId, 0, 1, List.of(firstFence));
      Page conflictingPage = new Page(
          "m1", 1, firstGenerationId, 0, 1, List.of(conflictingFence));
      assertEquals(CreateResult.CREATED, store.createPageIfAbsent(firstPage, scope).join());
      assertEquals(CreateResult.ALREADY_PRESENT, store.createPageIfAbsent(firstPage, scope).join());
      assertEquals(CreateResult.CONFLICT,
          store.createPageIfAbsent(conflictingPage, scope).join());
      assertEquals(Optional.of(firstPage), store.readPage(
          "m1", 1, firstGenerationId, 0, scope).join());

      Root firstRoot = root(1, firstGenerationId, 1);
      ByteKey secondGenerationId = generationId(2);
      Page secondPage = new Page("m1", 2, secondGenerationId, 0, 1, List.of(firstFence));
      assertEquals(CreateResult.CREATED, store.createPageIfAbsent(secondPage, scope).join());
      Root secondRoot = root(2, secondGenerationId, 2);
      assertTrue(store.compareAndSetRoot("m1", Optional.empty(), firstRoot, scope).join());
      assertFalse(store.compareAndSetRoot("m1", Optional.empty(), firstRoot, scope).join());
      assertFalse(store.compareAndSetRoot("m1", Optional.of(secondRoot), firstRoot, scope).join());
      assertEquals(Optional.of(firstRoot), store.readRoot("m1", scope).join());

      assertTrue(store.compareAndSetRoot("m1", Optional.of(firstRoot), secondRoot, scope).join());
      var reopenedRecords = M1TestEnvironment.await(HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), environment.system(), scope));
      var reopenedStore = new HBaseMemberDirectoryStore(reopenedRecords);
      assertEquals(Optional.of(secondRoot), reopenedStore.readRoot("m1", scope).join());
      assertEquals(Optional.of(firstPage), reopenedStore.readPage(
          "m1", 1, firstGenerationId, 0, scope).join());
      assertEquals(Optional.of(secondPage), reopenedStore.readPage(
          "m1", 2, secondGenerationId, 0, scope).join());
    }
  }

  private static Root root(long generation, ByteKey generationId, int digestMarker) {
    byte[] digest = new byte[MemberDirectoryStore.DIGEST_BYTES];
    digest[0] = (byte) digestMarker;
    return new Root("m1", generation, generationId, 1, 1,
        Instant.parse("2030-01-01T00:00:00Z"), ByteKey.copyOf(digest));
  }

  private static ByteKey generationId(int marker) {
    byte[] value = new byte[MemberDirectoryStore.GENERATION_ID_BYTES];
    value[0] = (byte) marker;
    return ByteKey.copyOf(value);
  }

  private static ByteKey pageIdentity(long generation, ByteKey generationId, int pageIndex) {
    return ByteKey.copyOf(ByteBuffer.allocate(1 + Long.BYTES
        + MemberDirectoryStore.GENERATION_ID_BYTES + Integer.BYTES)
        .put((byte) 1).putLong(generation).put(generationId.bytes()).putInt(pageIndex).array());
  }
}
