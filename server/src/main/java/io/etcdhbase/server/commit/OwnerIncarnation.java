package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitOwnerService;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Optional;

/** Encodes a stable routing identity and a fresh fencing identity within the control-row limit. */
final class OwnerIncarnation {
  private static final String PREFIX = "~";
  private static final String SEPARATOR = ":";

  private OwnerIncarnation() {}

  static String newId(String peerId) {
    return routeKey(peerId) + SEPARATOR + CommitOwnerService.newInstanceId();
  }

  static String newIdForRouteKey(String routeKey, long memberId) {
    return newIdForRouteKey(routeKey, memberId, 1);
  }

  static String newIdForRouteKey(String routeKey, long memberId, long incarnation) {
    if (routeKey == null || !routeKey.matches("~[A-Za-z0-9_-]{43}")) {
      throw new IllegalArgumentException("owner route key is invalid");
    }
    if (memberId == 0 || incarnation < 1) {
      throw new IllegalArgumentException("owner member ID and incarnation must be valid");
    }
    return routeKey + SEPARATOR + Long.toUnsignedString(memberId) + SEPARATOR + incarnation + SEPARATOR
        + CommitOwnerService.newInstanceId();
  }

  static String routeKey(String peerId) {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256")
          .digest(peerId.getBytes(StandardCharsets.UTF_8));
      return PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 unavailable", impossible);
    }
  }

  static String routeKeyFromInstance(String instance) {
    if (instance == null) return null;
    String[] parts = instance.split(SEPARATOR, -1);
    if (!instance.startsWith(PREFIX) || parts.length < 2 || parts.length > 4) return null;
    String key = parts[0];
    String suffix = parts[parts.length - 1];
    if (parts.length >= 3 && unsignedMemberId(parts[1]) == null) return null;
    if (parts.length == 4 && positiveIncarnation(parts[2]) == null) return null;
    try {
      if (!java.util.UUID.fromString(suffix).toString().equals(suffix)) return null;
    } catch (IllegalArgumentException invalid) {
      return null;
    }
    return key;
  }

  static java.util.OptionalLong memberIdFromInstance(String instance) {
    if (routeKeyFromInstance(instance) == null) return java.util.OptionalLong.empty();
    String[] parts = instance.split(SEPARATOR, -1);
    if (parts.length < 3) return java.util.OptionalLong.empty();
    Long memberId = unsignedMemberId(parts[1]);
    return memberId == null ? java.util.OptionalLong.empty()
        : java.util.OptionalLong.of(memberId);
  }

  static java.util.OptionalLong incarnationFromInstance(String instance) {
    if (routeKeyFromInstance(instance) == null) return java.util.OptionalLong.empty();
    String[] parts = instance.split(SEPARATOR, -1);
    if (parts.length != 4) return java.util.OptionalLong.empty();
    Long incarnation = positiveIncarnation(parts[2]);
    return incarnation == null ? java.util.OptionalLong.empty()
        : java.util.OptionalLong.of(incarnation);
  }

  private static Long positiveIncarnation(String value) {
    try {
      long incarnation = Long.parseLong(value);
      return incarnation > 0 && Long.toString(incarnation).equals(value) ? incarnation : null;
    } catch (NumberFormatException invalid) {
      return null;
    }
  }

  private static Long unsignedMemberId(String value) {
    try {
      long memberId = Long.parseUnsignedLong(value);
      return memberId != 0 && Long.toUnsignedString(memberId).equals(value) ? memberId : null;
    } catch (NumberFormatException invalid) {
      return null;
    }
  }

  static Optional<ByteKey> digestFromInstance(String instance) {
    String routeKey = routeKeyFromInstance(instance);
    if (routeKey == null) return Optional.empty();
    String encoded = routeKey.substring(PREFIX.length());
    try {
      byte[] digest = Base64.getUrlDecoder().decode(encoded);
      if (digest.length != 32
          || !Base64.getUrlEncoder().withoutPadding().encodeToString(digest).equals(encoded)) {
        return Optional.empty();
      }
      return Optional.of(ByteKey.copyOf(digest));
    } catch (IllegalArgumentException invalid) {
      return Optional.empty();
    }
  }
}
