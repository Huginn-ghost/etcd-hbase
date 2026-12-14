package io.etcdhbase.core.membership;

import io.etcdhbase.core.bytes.ByteKey;
import java.net.URI;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Immutable, versioned binding between a trusted deployment and one advertised member.
 *
 * <p>This value validates local field and phase invariants. Authentication, configured URL and
 * certificate matching, durable CAS, and directory publication belong to their respective owners.
 */
public record DeploymentBinding(
    String trustDomain,
    String tableGroupId,
    long memberId,
    long incarnation,
    ByteKey datasetDigest,
    ByteKey backendIdentityDigest,
    ByteKey instanceDigest,
    Set<String> permissions,
    List<URI> clientUrls,
    Optional<OwnerRoute> ownerRoute,
    long expiresAtEpochMillis,
    long version,
    Phase phase) {
  private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,63}");

  public DeploymentBinding {
    trustDomain = requireIdentifier(trustDomain, "trustDomain");
    tableGroupId = requireIdentifier(tableGroupId, "tableGroupId");
    if (memberId == 0 || incarnation < 1 || expiresAtEpochMillis < 1 || version < 1) {
      throw new IllegalArgumentException("deployment binding counters are outside their valid range");
    }
    requireDigest(datasetDigest, "datasetDigest");
    requireDigest(backendIdentityDigest, "backendIdentityDigest");
    requireDigest(instanceDigest, "instanceDigest");
    permissions = immutablePermissions(permissions);
    clientUrls = immutableClientUrls(clientUrls);
    ownerRoute = Objects.requireNonNull(ownerRoute, "ownerRoute");
    Objects.requireNonNull(phase, "phase");
  }

  /** Preserves the v1 binding constructor for static-peer deployments. */
  public DeploymentBinding(String trustDomain, String tableGroupId, long memberId,
      long incarnation, ByteKey datasetDigest, ByteKey backendIdentityDigest,
      ByteKey instanceDigest, Set<String> permissions, List<URI> clientUrls,
      long expiresAtEpochMillis, long version, Phase phase) {
    this(trustDomain, tableGroupId, memberId, incarnation, datasetDigest,
        backendIdentityDigest, instanceDigest, permissions, clientUrls, Optional.empty(),
        expiresAtEpochMillis, version, phase);
  }

  public enum Phase {
    ACTIVE,
    REVOKING,
    REVOKED
  }

  /** Per-incarnation route claim, admitted only when its signed deployment assertion verifies. */
  public record OwnerRoute(URI endpoint, String tlsSan, String ownerRouteKey, String podUid,
      ByteKey certificateDigest) {
    private static final Pattern ROUTE_KEY = Pattern.compile("~[A-Za-z0-9_-]{43}");
    private static final Pattern DNS_SAN = Pattern.compile(
        "(?=.{1,253}$)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)(?:\\.(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*");

    public OwnerRoute {
      endpoint = requireOwnerEndpoint(endpoint);
      tlsSan = requireTlsSan(tlsSan);
      Objects.requireNonNull(ownerRouteKey, "ownerRouteKey");
      if (!ROUTE_KEY.matcher(ownerRouteKey).matches()) {
        throw new IllegalArgumentException("owner route key is invalid");
      }
      Objects.requireNonNull(podUid, "podUid");
      if (podUid.isBlank() || podUid.length() > 128
          || podUid.codePoints().anyMatch(Character::isISOControl)) {
        throw new IllegalArgumentException("owner route Pod UID is invalid");
      }
      requireDigest(certificateDigest, "certificateDigest");
      certificateDigest = ByteKey.copyOf(certificateDigest.bytes());
    }

    private static URI requireOwnerEndpoint(URI value) {
      Objects.requireNonNull(value, "endpoint");
      if (!value.isAbsolute() || !"grpc".equalsIgnoreCase(value.getScheme())
          || value.getHost() == null || value.getHost().isBlank()
          || !isIpLiteral(value.getHost())
          || value.getPort() < 1 || value.getPort() > 65_535
          || value.getRawUserInfo() != null || value.getRawQuery() != null
          || value.getRawFragment() != null
          || value.getRawPath() != null && !value.getRawPath().isEmpty()) {
        throw new IllegalArgumentException("owner endpoint must be an absolute grpc host and port");
      }
      return value;
    }

    private static boolean isIpLiteral(String host) {
      String value = host;
      if (value.startsWith("[") && value.endsWith("]")) {
        value = value.substring(1, value.length() - 1);
      }
      if (value.indexOf(':') >= 0) {
        if (!value.matches("[0-9A-Fa-f:.]+")) return false;
        try {
          return java.net.InetAddress.getByName(value).getAddress().length == 16;
        } catch (java.net.UnknownHostException invalid) {
          return false;
        }
      }
      String[] octets = value.split("\\.", -1);
      if (octets.length != 4) return false;
      for (String octet : octets) {
        if (!octet.matches("0|[1-9][0-9]{0,2}")) return false;
        try {
          if (Integer.parseInt(octet) > 255) return false;
        } catch (NumberFormatException invalid) {
          return false;
        }
      }
      return true;
    }

    private static String requireTlsSan(String value) {
      Objects.requireNonNull(value, "tlsSan");
      if (!DNS_SAN.matcher(value).matches()) {
        throw new IllegalArgumentException("owner TLS SAN must be one exact DNS identity");
      }
      return value;
    }
  }

  /** Stable storage and directory identity; incarnation and version live in the value. */
  public record Key(String trustDomain, String tableGroupId, long memberId) {
    public Key {
      trustDomain = requireIdentifier(trustDomain, "trustDomain");
      tableGroupId = requireIdentifier(tableGroupId, "tableGroupId");
      if (memberId == 0) {
        throw new IllegalArgumentException("deployment binding member ID must be non-zero");
      }
    }

    @Override
    public String toString() {
      return "DeploymentBinding.Key[identifiers=<redacted>, memberId=<redacted>]";
    }
  }

  public Key key() {
    return new Key(trustDomain, tableGroupId, memberId);
  }

  public boolean isExpiredAt(long nowEpochMillis) {
    return nowEpochMillis >= expiresAtEpochMillis;
  }

  public boolean acceptsNewOperationsAt(long nowEpochMillis) {
    return phase == Phase.ACTIVE && nowEpochMillis < expiresAtEpochMillis;
  }

  /** Extends this active binding without changing any identity or permission field. */
  public DeploymentBinding renew(long newExpiresAtEpochMillis) {
    if (phase != Phase.ACTIVE) {
      throw new IllegalStateException("only an active deployment binding can be renewed");
    }
    if (newExpiresAtEpochMillis <= expiresAtEpochMillis) {
      throw new IllegalArgumentException("deployment binding renewal must extend its expiry");
    }
    return next(newExpiresAtEpochMillis, phase);
  }

  /** Moves the binding into the phase that rejects new operations. */
  public DeploymentBinding beginRevocation() {
    if (phase != Phase.ACTIVE) {
      throw new IllegalStateException("only an active deployment binding can begin revocation");
    }
    return next(expiresAtEpochMillis, Phase.REVOKING);
  }

  /** Completes revocation after the caller has persisted its durable fence. */
  public DeploymentBinding completeRevocation() {
    if (phase != Phase.REVOKING) {
      throw new IllegalStateException("deployment binding has no pending revocation");
    }
    return next(expiresAtEpochMillis, Phase.REVOKED);
  }

  private DeploymentBinding next(long nextExpiry, Phase nextPhase) {
    return new DeploymentBinding(trustDomain, tableGroupId, memberId, incarnation, datasetDigest,
        backendIdentityDigest, instanceDigest, permissions, clientUrls, ownerRoute, nextExpiry, nextVersion(),
        nextPhase);
  }

  private long nextVersion() {
    if (version == Long.MAX_VALUE) {
      throw new IllegalStateException("deployment binding version is exhausted");
    }
    return version + 1;
  }

  private static Set<String> immutablePermissions(Set<String> values) {
    Objects.requireNonNull(values, "permissions");
    var copy = new TreeSet<String>();
    for (String permission : values) {
      copy.add(requirePermission(permission));
    }
    return Collections.unmodifiableSet(copy);
  }

  private static String requirePermission(String value) {
    Objects.requireNonNull(value, "permission");
    if (value.isBlank()) {
      throw new IllegalArgumentException("permission must not be blank");
    }
    return value;
  }

  /**
   * Validates and snapshots client endpoints shared by trusted deployment configuration and the
   * persisted binding value.
   */
  public static List<URI> immutableClientUrls(List<URI> values) {
    List<URI> copy = List.copyOf(Objects.requireNonNull(values, "clientUrls"));
    if (copy.isEmpty()) {
      throw new IllegalArgumentException("deployment binding must include a client URL");
    }
    Set<URI> distinct = new HashSet<>();
    for (URI clientUrl : copy) {
      requireClientUrl(clientUrl);
      if (!distinct.add(clientUrl)) {
        throw new IllegalArgumentException("deployment binding client URLs must be distinct");
      }
    }
    return copy;
  }

  private static URI requireClientUrl(URI value) {
    Objects.requireNonNull(value, "clientUrl");
    String scheme = value.getScheme();
    if (!value.isAbsolute() || scheme == null
        || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))
        || value.getHost() == null || value.getHost().isBlank()
        || value.getRawUserInfo() != null || value.getRawQuery() != null
        || value.getRawFragment() != null) {
      throw new IllegalArgumentException("client URL must be an absolute HTTP(S) endpoint without credentials");
    }
    return value;
  }

  private static String requireIdentifier(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!IDENTIFIER.matcher(value).matches()) {
      throw new IllegalArgumentException(name + " must be a valid configured identifier");
    }
    return value;
  }

  private static void requireDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != 32) {
      throw new IllegalArgumentException(name + " must contain a 32-byte SHA-256 digest");
    }
  }

  @Override
  public String toString() {
    return "DeploymentBinding[phase=" + phase + ", version=" + version
        + ", expiresAtEpochMillis=" + expiresAtEpochMillis + ", identifiers=<redacted>,"
        + " digests=<redacted>, permissions=<redacted>, clientUrls=<redacted>]";
  }
}
