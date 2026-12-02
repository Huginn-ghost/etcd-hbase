package io.etcdhbase.hbase.codec;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Canonical row identity for one trust-domain, table-group, and member ID in type 36. */
public final class DeploymentBindingKeyCodec {
  private static final byte FORMAT_VERSION = 1;

  private DeploymentBindingKeyCodec() {}

  /** Incarnation stays in the value so each new incarnation advances the same durable fence. */
  public static ByteKey encode(DeploymentBinding.Key key) {
    Objects.requireNonNull(key, "key");
    byte[] trustDomain = key.trustDomain().getBytes(StandardCharsets.US_ASCII);
    byte[] tableGroupId = key.tableGroupId().getBytes(StandardCharsets.US_ASCII);
    ByteBuffer identity = ByteBuffer.allocate(1 + 1 + trustDomain.length + 1
        + tableGroupId.length + Long.BYTES);
    identity.put(FORMAT_VERSION).put((byte) trustDomain.length).put(trustDomain)
        .put((byte) tableGroupId.length).put(tableGroupId).putLong(key.memberId());
    return ByteKey.copyOf(identity.array());
  }
}
