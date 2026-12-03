package io.etcdhbase.core.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.MemberDirectoryStore.Page;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class MemberDirectoryStoreTest {
  private static final ByteKey GENERATION_ID = key(16, 1);
  private static final ByteKey DIGEST = key(32, 2);
  private static final Instant EXPIRY = Instant.parse("2026-12-03T00:00:00Z");

  @Test
  void rootBoundsMemberAndPageCounts() {
    assertThrows(IllegalArgumentException.class,
        () -> new Root("group-a", 1, GENERATION_ID, 0, 1, EXPIRY, DIGEST));
    assertThrows(IllegalArgumentException.class,
        () -> new Root("group-a", 1, GENERATION_ID, 1, 0, EXPIRY, DIGEST));
    assertThrows(IllegalArgumentException.class,
        () -> new Root("group-a", 1, GENERATION_ID, 1,
            MemberDirectoryStore.MAX_DIRECTORY_MEMBERS + 1, EXPIRY, DIGEST));
  }

  @Test
  void rootAndPageRejectInvalidGenerationAndDigest() {
    assertThrows(IllegalArgumentException.class,
        () -> new Root("group-a", 0, GENERATION_ID, 1, 1, EXPIRY, DIGEST));
    assertThrows(IllegalArgumentException.class,
        () -> new Root("group-a", 1, key(16, 0), 1, 1, EXPIRY, DIGEST));
    assertThrows(IllegalArgumentException.class,
        () -> new Root("group-a", 1, GENERATION_ID, 1, 1, EXPIRY, key(31, 2)));
    assertThrows(IllegalArgumentException.class,
        () -> new Page("group-a", 1, key(16, 0), 0, 1, List.of(fence(1))));
  }

  @Test
  void pageRequiresOneTableGroupAndUnsignedMemberOrder() {
    assertThrows(IllegalArgumentException.class,
        () -> new Page("group-a", 1, GENERATION_ID, 0, 1,
            List.of(fence(2), fence(1))));
    assertThrows(IllegalArgumentException.class,
        () -> new Page("group-a", 1, GENERATION_ID, 0, 1,
            List.of(fence(Long.MIN_VALUE), fence(1))));
    assertThrows(IllegalArgumentException.class,
        () -> new Page("group-a", 1, GENERATION_ID, 0, 1,
            List.of(fence(1), otherGroupFence(2))));
    assertThrows(IllegalArgumentException.class,
        () -> new Page("group-a", 1, GENERATION_ID, 0, 1,
            List.of(fence(1), otherDomainFence(2))));
  }

  @Test
  void pageCopiesItsFenceListAndAcceptsUnsignedOrdering() {
    List<DeploymentBindingFence> source = new ArrayList<>(
        List.of(fence(Long.MAX_VALUE), fence(Long.MIN_VALUE)));
    Page page = new Page("group-a", 1, GENERATION_ID, 0, 1, source);
    source.clear();
    assertEquals(2, page.bindings().size());
  }

  private static DeploymentBindingFence fence(long memberId) {
    return new DeploymentBindingFence(
        new DeploymentBinding.Key("trust-a", "group-a", memberId), 1, 1);
  }

  private static DeploymentBindingFence otherGroupFence(long memberId) {
    return new DeploymentBindingFence(
        new DeploymentBinding.Key("trust-a", "group-b", memberId), 1, 1);
  }

  private static DeploymentBindingFence otherDomainFence(long memberId) {
    return new DeploymentBindingFence(
        new DeploymentBinding.Key("trust-b", "group-a", memberId), 1, 1);
  }

  private static ByteKey key(int length, int value) {
    byte[] bytes = new byte[length];
    if (value != 0) bytes[length - 1] = (byte) value;
    return ByteKey.copyOf(bytes);
  }
}
