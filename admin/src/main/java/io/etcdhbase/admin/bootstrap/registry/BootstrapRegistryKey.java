package io.etcdhbase.admin.bootstrap.registry;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.regex.Pattern;

/** Immutable 32-byte key derived from a domain-separated, unambiguous target encoding. */
public record BootstrapRegistryKey(String sha256Hex) {
  private static final byte[] DOMAIN_SEPARATOR =
      "io.etcdhbase/bootstrap-registry/target-key/v1\0".getBytes(StandardCharsets.US_ASCII);
  private static final Pattern SHA256_HEX = Pattern.compile("[0-9a-f]{64}");

  public BootstrapRegistryKey {
    if (sha256Hex == null || !SHA256_HEX.matcher(sha256Hex).matches()) {
      throw new IllegalArgumentException("bootstrap registry key must be a SHA-256 hex digest");
    }
  }

  public static BootstrapRegistryKey forTarget(BootstrapTargetBinding target) {
    if (target == null) {
      throw new IllegalArgumentException("bootstrap target binding is required");
    }
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(DOMAIN_SEPARATOR);
      updateLengthPrefixed(digest, target.targetProfileId().getBytes(StandardCharsets.UTF_8));
      updateLengthPrefixed(digest, target.namespace().getBytes(StandardCharsets.UTF_8));
      updateLengthPrefixed(digest, target.tableGroupId().getBytes(StandardCharsets.UTF_8));
      digest.update(ByteBuffer.allocate(Long.BYTES).putLong(target.generation()).array());
      return new BootstrapRegistryKey(HexFormat.of().formatHex(digest.digest()));
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("SHA-256 is unavailable", unavailable);
    }
  }

  /** Returns a fresh byte array containing the raw SHA-256 row key. */
  public byte[] rowKeyBytes() {
    return HexFormat.of().parseHex(sha256Hex);
  }

  @Override
  public String toString() {
    return "BootstrapRegistryKey[sha256Hex=<redacted>]";
  }

  private static void updateLengthPrefixed(MessageDigest digest, byte[] value) {
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
    digest.update(value);
  }
}
