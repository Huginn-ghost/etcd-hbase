package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import org.junit.jupiter.api.Test;

class OwnerIncarnationTest {
  @Test
  void recoversTheStableOwnerDigestFromAValidIncarnation() throws Exception {
    String instance = OwnerIncarnation.newId("owner-a");
    byte[] expected = MessageDigest.getInstance("SHA-256")
        .digest("owner-a".getBytes(StandardCharsets.UTF_8));

    assertEquals(ByteKey.copyOf(expected),
        OwnerIncarnation.digestFromInstance(instance).orElseThrow());
  }

  @Test
  void rejectsLegacyMalformedAndNonCanonicalOwnerInstances() {
    assertFalse(OwnerIncarnation.digestFromInstance("owner-a").isPresent());
    assertFalse(OwnerIncarnation.digestFromInstance(null).isPresent());
    assertFalse(OwnerIncarnation.digestFromInstance(
        "~not-base64:00000000-0000-0000-0000-000000000000").isPresent());

    String paddedDigest = Base64.getUrlEncoder().encodeToString(new byte[32]);
    assertTrue(paddedDigest.endsWith("="));
    assertFalse(OwnerIncarnation.digestFromInstance(
        "~" + paddedDigest + ":00000000-0000-0000-0000-000000000000").isPresent());
  }
}
