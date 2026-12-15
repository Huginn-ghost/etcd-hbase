package io.etcdhbase.server.config;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.lease.LeaseCostAdmission;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.server.membership.OwnerIdentityAssertion;
import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.regex.Pattern;

/**
 * Explicit activation settings; member identity and budgets are never invented at startup.
 *
 * <p>When M4 Lease support is enabled, the configured clock uncertainty is an operator-provided
 * absolute UTC error bound for the runtime lifetime. The runtime detects wall-clock discontinuity
 * against its local monotonic clock, but deployment must establish the initial synchronization
 * bound before startup and after restart.
 *
 * @param leaseClockUncertaintyMs absolute wall-clock uncertainty in milliseconds; zero disables
 *     M4 Lease activation
 */
public record M3RuntimeConfiguration(
    String memberId,
    int ownerLeaseMs,
    int heartbeatMs,
    int startupTimeoutMs,
    int shutdownTimeoutMs,
    long memoryBytes,
    int maxEtcdRequestBytes,
    int pinShards,
    int pinSlotsPerShard,
    int pinLeaseMs,
    boolean readCacheEnabled,
    boolean m4LeaseApiEnabled,
    long leaseMinTtlSeconds,
    long leaseClockUncertaintyMs,
    int leaseClockMaxDriftPpm,
    int leaseMaximumBindings,
    long leaseMaximumKeyBytes,
    long leaseMaximumRevokeCostBytes,
    @JsonProperty(required = false) String ownerInstanceId,
    @JsonProperty(required = false) OwnerForwardingSettings ownerForwarding,
    @JsonProperty(value = "activation_profile", required = false) ActivationProfile activationProfile,
    @JsonProperty(value = "result_window_retention_ms", required = false) long resultWindowRetentionMs,
    @JsonProperty(value = "member_advertisements", required = false)
    List<MemberAdvertisement> memberAdvertisements) {
  private static final long MIN_MEMORY = 256L << 20;
  private static final long MAX_MEMORY = 1L << 40;

  public static final class CacheActivationUnavailable extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;
    public CacheActivationUnavailable() {
      super("read cache requires verified identity lifecycle and coverage proofs");
    }
  }

  public enum ActivationProfile { PRODUCTION, PUBLIC_TEST }

  public static final class LeaseActivationUnavailable extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;
    public LeaseActivationUnavailable() {
      super("production Lease requires authenticated identity, authorization and recovery capabilities");
    }
  }

  public record OwnerPeer(String instanceId, String host, int port, String peerIdentity,
      @JsonProperty(value = "member_id", required = false) String memberId) {
    private static final Pattern DNS_NAME = Pattern.compile(
        "(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
            + "(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*");

    public OwnerPeer {
      if (instanceId == null || !instanceId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
          || host == null || host.isBlank() || host.length() > 253
          || port < 1 || port > 65_535 || peerIdentity == null
          || !peerIdentity.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}")) {
        throw new IllegalArgumentException("invalid authenticated owner peer");
      }
      OptionalLong sanMemberId = parseTlsSanMemberId(peerIdentity);
      if (memberId != null) {
        long explicitMemberId = parseExplicitMemberId(memberId);
        if (sanMemberId.isPresent() && sanMemberId.getAsLong() != explicitMemberId) {
          throw new IllegalArgumentException("owner peer member ID conflicts with its TLS SAN");
        }
      }
    }

    public OwnerPeer(String instanceId, String host, int port, String peerIdentity) {
      this(instanceId, host, port, peerIdentity, null);
    }

    /** Resolves the configured member ID, retaining the legacy TLS SAN fallback. */
    public OptionalLong statusMemberId() {
      if (memberId != null) return OptionalLong.of(parseExplicitMemberId(memberId));
      return parseTlsSanMemberId(peerIdentity);
    }

    private static OptionalLong parseTlsSanMemberId(String peerIdentity) {
      if (!DNS_NAME.matcher(peerIdentity).matches()) return OptionalLong.empty();
      try {
        return OptionalLong.of(OwnerIdentityAssertion.memberIdFromTlsSan(peerIdentity));
      } catch (IllegalArgumentException unmappedIdentity) {
        return OptionalLong.empty();
      }
    }

    private static long parseExplicitMemberId(String memberId) {
      if (!memberId.matches("[1-9][0-9]{0,19}")) {
        throw invalidExplicitMemberId();
      }
      try {
        long parsedMemberId = Long.parseUnsignedLong(memberId);
        if (parsedMemberId != 0 && Long.toUnsignedString(parsedMemberId).equals(memberId)) {
          return parsedMemberId;
        }
      } catch (NumberFormatException invalidMemberId) {
        throw invalidExplicitMemberId(invalidMemberId);
      }
      throw invalidExplicitMemberId();
    }

    private static IllegalArgumentException invalidExplicitMemberId() {
      return new IllegalArgumentException("owner peer member ID must be an explicit nonzero uint64");
    }

    private static IllegalArgumentException invalidExplicitMemberId(
        NumberFormatException cause) {
      return new IllegalArgumentException(
          "owner peer member ID must be an explicit nonzero uint64", cause);
    }
  }

  public record OwnerForwardingSettings(String bindHost, int port, String certificateFile,
      String privateKeyFile, String trustedCaFile, List<OwnerPeer> peers,
      @JsonProperty(required = false) OwnerIdentitySettings identity) {
    public OwnerForwardingSettings {
      Objects.requireNonNull(peers, "peers");
      if (bindHost == null || bindHost.isBlank() || bindHost.length() > 253
          || port < 1 || port > 65_535 || certificateFile == null || certificateFile.isBlank()
          || privateKeyFile == null || privateKeyFile.isBlank()
          || trustedCaFile == null || trustedCaFile.isBlank() || peers.size() > 64
          || peers.isEmpty() == (identity == null)) {
        throw new IllegalArgumentException("invalid internal owner forwarding settings");
      }
      peers = List.copyOf(peers);
      var instances = new HashSet<String>();
      var identities = new HashSet<String>();
      var explicitMemberIds = new HashSet<Long>();
      for (OwnerPeer peer : peers) {
        Objects.requireNonNull(peer, "peer");
        if (!instances.add(peer.instanceId())
            || !identities.add(peer.peerIdentity().toLowerCase(Locale.ROOT))) {
          throw new IllegalArgumentException("owner peer identities must be unique");
        }
        if (peer.memberId() == null) continue;
        long memberId = OwnerPeer.parseExplicitMemberId(peer.memberId());
        if (!explicitMemberIds.add(memberId)) {
          throw new IllegalArgumentException("explicit owner peer member IDs must be unique");
        }
        for (OwnerPeer otherPeer : peers) {
          if (otherPeer.instanceId().equals(peer.instanceId())) continue;
          OptionalLong sanMemberId = OwnerPeer.parseTlsSanMemberId(otherPeer.peerIdentity());
          if (sanMemberId.isPresent() && sanMemberId.getAsLong() == memberId) {
            throw new IllegalArgumentException(
                "explicit owner peer member ID conflicts with another TLS SAN");
          }
        }
      }
    }

    public OwnerForwardingSettings(String bindHost, int port, String certificateFile,
        String privateKeyFile, String trustedCaFile, List<OwnerPeer> peers) {
      this(bindHost, port, certificateFile, privateKeyFile, trustedCaFile, peers, null);
    }
  }

  /** Paths to externally issued, signed Pod assertions and their administrator public key. */
  public record OwnerIdentitySettings(String assertionDirectory, String issuerPublicKeyFile,
      String podUidEnvironmentVariable, String podAddressEnvironmentVariable) {
    public OwnerIdentitySettings {
      if (assertionDirectory == null || !assertionDirectory.startsWith("/")
          || issuerPublicKeyFile == null || !issuerPublicKeyFile.startsWith("/")
          || podUidEnvironmentVariable == null
          || !podUidEnvironmentVariable.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")
          || podAddressEnvironmentVariable == null
          || !podAddressEnvironmentVariable.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")) {
        throw new IllegalArgumentException("invalid signed owner identity settings");
      }
    }

    public OwnerIdentitySettings(String assertionDirectory, String issuerPublicKeyFile,
        String podUidEnvironmentVariable) {
      this(assertionDirectory, issuerPublicKeyFile, podUidEnvironmentVariable, "POD_IP");
    }
  }

  /** Explicit per-process advertisement identity, separate from the etcd member ID. */
  public record MemberAdvertisement(String tableGroupId,
      @JsonProperty(required = false) String memberId,
      long incarnation,
      @JsonProperty(required = false) String instanceId,
      List<String> clientUrls, List<String> permissions, long bindingTtlMillis,
      @JsonProperty(value = "identity_from_assertion", required = false)
      boolean identityFromAssertion) {
    public MemberAdvertisement {
      if (tableGroupId == null || !tableGroupId.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
        throw new IllegalArgumentException("invalid trusted member advertisement identity");
      }
      if (!identityFromAssertion) {
        requireStaticMemberIdentity(memberId, incarnation, instanceId);
      } else if (memberId != null || incarnation != 0 || instanceId != null) {
        throw new IllegalArgumentException(
            "assertion-backed advertisements cannot contain self-reported member identity");
      }
      clientUrls = List.copyOf(Objects.requireNonNull(clientUrls, "clientUrls"));
      DeploymentBinding.immutableClientUrls(clientUrls.stream().map(URI::create).toList());
      permissions = List.copyOf(Objects.requireNonNull(permissions, "permissions"));
      if (permissions.isEmpty() || permissions.size() > 32
          || new HashSet<>(permissions).size() != permissions.size()
          || permissions.stream().anyMatch(
          value -> value == null || value.isBlank() || value.length() > 128
              || value.codePoints().anyMatch(Character::isISOControl))
          || bindingTtlMillis < 1_000 || bindingTtlMillis > Duration.ofDays(30).toMillis()) {
        throw new IllegalArgumentException("member advertisement settings are outside their bounds");
      }
    }

    public MemberAdvertisement(String tableGroupId, String memberId, long incarnation,
        String instanceId, List<String> clientUrls, List<String> permissions,
        long bindingTtlMillis) {
      this(tableGroupId, memberId, incarnation, instanceId, clientUrls, permissions,
          bindingTtlMillis, false);
    }

    public long memberIdBits() {
      if (identityFromAssertion) {
        throw new IllegalStateException("member ID is supplied by the signed Pod assertion");
      }
      return Long.parseUnsignedLong(memberId);
    }

    private static void requireStaticMemberIdentity(String memberId, long incarnation,
        String instanceId) {
      if (memberId == null || !memberId.matches("[1-9][0-9]{0,19}")
          || incarnation < 1
          || instanceId == null || !instanceId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")) {
        throw new IllegalArgumentException("invalid trusted member advertisement identity");
      }
      try {
        if (Long.parseUnsignedLong(memberId) != 0) return;
      } catch (NumberFormatException invalidMemberId) {
        throw new IllegalArgumentException("invalid trusted member advertisement identity");
      }
      throw new IllegalArgumentException("invalid trusted member advertisement identity");
    }
  }

  /** Explicit clock-rate bound required for Lease activation. */
  public M3RuntimeConfiguration(String memberId, int ownerLeaseMs, int heartbeatMs,
      int startupTimeoutMs, int shutdownTimeoutMs, long memoryBytes, int maxEtcdRequestBytes,
      int pinShards, int pinSlotsPerShard, int pinLeaseMs, boolean readCacheEnabled,
      boolean m4LeaseApiEnabled, long leaseMinTtlSeconds, long leaseClockUncertaintyMs,
      int leaseClockMaxDriftPpm, int leaseMaximumBindings, long leaseMaximumKeyBytes,
      long leaseMaximumRevokeCostBytes) {
    this(memberId, ownerLeaseMs, heartbeatMs, startupTimeoutMs, shutdownTimeoutMs, memoryBytes,
        maxEtcdRequestBytes, pinShards, pinSlotsPerShard, pinLeaseMs, readCacheEnabled,
        m4LeaseApiEnabled, leaseMinTtlSeconds, leaseClockUncertaintyMs, leaseClockMaxDriftPpm,
        leaseMaximumBindings, leaseMaximumKeyBytes, leaseMaximumRevokeCostBytes, null, null,
        ActivationProfile.PRODUCTION, Duration.ofMinutes(30).toMillis(), List.of());
  }

  /** Preserve the full constructor while keeping its activation profile fail-closed. */
  public M3RuntimeConfiguration(String memberId, int ownerLeaseMs, int heartbeatMs,
      int startupTimeoutMs, int shutdownTimeoutMs, long memoryBytes, int maxEtcdRequestBytes,
      int pinShards, int pinSlotsPerShard, int pinLeaseMs, boolean readCacheEnabled,
      boolean m4LeaseApiEnabled, long leaseMinTtlSeconds, long leaseClockUncertaintyMs,
      int leaseClockMaxDriftPpm, int leaseMaximumBindings, long leaseMaximumKeyBytes,
      long leaseMaximumRevokeCostBytes, String ownerInstanceId,
      OwnerForwardingSettings ownerForwarding) {
    this(memberId, ownerLeaseMs, heartbeatMs, startupTimeoutMs, shutdownTimeoutMs, memoryBytes,
        maxEtcdRequestBytes, pinShards, pinSlotsPerShard, pinLeaseMs, readCacheEnabled,
        m4LeaseApiEnabled, leaseMinTtlSeconds, leaseClockUncertaintyMs, leaseClockMaxDriftPpm,
        leaseMaximumBindings, leaseMaximumKeyBytes, leaseMaximumRevokeCostBytes, ownerInstanceId,
        ownerForwarding, ActivationProfile.PRODUCTION, Duration.ofMinutes(30).toMillis(), List.of());
  }

  /** Preserve the existing constructor while adding optional member advertisements. */
  public M3RuntimeConfiguration(String memberId, int ownerLeaseMs, int heartbeatMs,
      int startupTimeoutMs, int shutdownTimeoutMs, long memoryBytes, int maxEtcdRequestBytes,
      int pinShards, int pinSlotsPerShard, int pinLeaseMs, boolean readCacheEnabled,
      boolean m4LeaseApiEnabled, long leaseMinTtlSeconds, long leaseClockUncertaintyMs,
      int leaseClockMaxDriftPpm, int leaseMaximumBindings, long leaseMaximumKeyBytes,
      long leaseMaximumRevokeCostBytes, String ownerInstanceId,
      OwnerForwardingSettings ownerForwarding, ActivationProfile activationProfile,
      long resultWindowRetentionMs) {
    this(memberId, ownerLeaseMs, heartbeatMs, startupTimeoutMs, shutdownTimeoutMs, memoryBytes,
        maxEtcdRequestBytes, pinShards, pinSlotsPerShard, pinLeaseMs, readCacheEnabled,
        m4LeaseApiEnabled, leaseMinTtlSeconds, leaseClockUncertaintyMs, leaseClockMaxDriftPpm,
        leaseMaximumBindings, leaseMaximumKeyBytes, leaseMaximumRevokeCostBytes, ownerInstanceId,
        ownerForwarding, activationProfile, resultWindowRetentionMs, List.of());
  }

  /** Existing callers retain the disabled-cache behavior. */
  public M3RuntimeConfiguration(String memberId, int ownerLeaseMs, int heartbeatMs,
      int startupTimeoutMs, int shutdownTimeoutMs, long memoryBytes, int maxEtcdRequestBytes,
      int pinShards, int pinSlotsPerShard, int pinLeaseMs) {
    this(memberId, ownerLeaseMs, heartbeatMs, startupTimeoutMs, shutdownTimeoutMs, memoryBytes,
        maxEtcdRequestBytes, pinShards, pinSlotsPerShard, pinLeaseMs, false, false, 1, 1_000,
        0,
        LeaseCostAdmission.DEFAULT_LIMITS.maximumBindings(),
        LeaseCostAdmission.DEFAULT_LIMITS.maximumKeyBytes(),
        LeaseCostAdmission.DEFAULT_LIMITS.maximumRevokeCostBytes(), null, null,
        ActivationProfile.PRODUCTION, Duration.ofMinutes(30).toMillis());
  }

  /** Preserve callers that explicitly set the disabled-cache state. */
  public M3RuntimeConfiguration(String memberId, int ownerLeaseMs, int heartbeatMs,
      int startupTimeoutMs, int shutdownTimeoutMs, long memoryBytes, int maxEtcdRequestBytes,
      int pinShards, int pinSlotsPerShard, int pinLeaseMs, boolean readCacheEnabled) {
    this(memberId, ownerLeaseMs, heartbeatMs, startupTimeoutMs, shutdownTimeoutMs, memoryBytes,
        maxEtcdRequestBytes, pinShards, pinSlotsPerShard, pinLeaseMs, readCacheEnabled,
        false, 1, 1_000, 0, LeaseCostAdmission.DEFAULT_LIMITS.maximumBindings(),
        LeaseCostAdmission.DEFAULT_LIMITS.maximumKeyBytes(),
        LeaseCostAdmission.DEFAULT_LIMITS.maximumRevokeCostBytes(), null, null,
        ActivationProfile.PRODUCTION, Duration.ofMinutes(30).toMillis());
  }

  /** Preserve callers that predate the explicit J41 Lease revocation limits. */
  public M3RuntimeConfiguration(String memberId, int ownerLeaseMs, int heartbeatMs,
      int startupTimeoutMs, int shutdownTimeoutMs, long memoryBytes, int maxEtcdRequestBytes,
      int pinShards, int pinSlotsPerShard, int pinLeaseMs, boolean readCacheEnabled,
      boolean m4LeaseApiEnabled, long leaseMinTtlSeconds, long leaseClockUncertaintyMs) {
    this(memberId, ownerLeaseMs, heartbeatMs, startupTimeoutMs, shutdownTimeoutMs, memoryBytes,
        maxEtcdRequestBytes, pinShards, pinSlotsPerShard, pinLeaseMs, readCacheEnabled,
        m4LeaseApiEnabled, leaseMinTtlSeconds, leaseClockUncertaintyMs, 0,
        LeaseCostAdmission.DEFAULT_LIMITS.maximumBindings(),
        LeaseCostAdmission.DEFAULT_LIMITS.maximumKeyBytes(),
        LeaseCostAdmission.DEFAULT_LIMITS.maximumRevokeCostBytes(), null, null,
        ActivationProfile.PRODUCTION, Duration.ofMinutes(30).toMillis());
  }

  public M3RuntimeConfiguration {
    memberAdvertisements = memberAdvertisements == null ? List.of() : List.copyOf(memberAdvertisements);
    if (memberAdvertisements.size() > 32) {
      throw new IllegalArgumentException("member advertisements exceed their runtime limit");
    }
    var advertisedGroups = new HashSet<String>();
    for (MemberAdvertisement advertisement : memberAdvertisements) {
      Objects.requireNonNull(advertisement, "member advertisement");
      if (!advertisedGroups.add(advertisement.tableGroupId())) {
        throw new IllegalArgumentException("member advertisements must be unique per table group");
      }
    }
    if (resultWindowRetentionMs < 1 || resultWindowRetentionMs > Duration.ofDays(30).toMillis()) {
      throw new IllegalArgumentException("invalid result window retention duration");
    }
    if (readCacheEnabled) {
      throw new CacheActivationUnavailable();
    }
    if (activationProfile == null) activationProfile = ActivationProfile.PRODUCTION;
    if (memberId == null || !memberId.matches("[1-9][0-9]{0,19}")) {
      throw new IllegalArgumentException("member ID must be an explicit nonzero uint64");
    }
    try {
      if (Long.parseUnsignedLong(memberId) == 0) throw new NumberFormatException();
    } catch (NumberFormatException invalid) {
      throw new IllegalArgumentException("member ID must be an explicit nonzero uint64");
    }
    if (ownerLeaseMs < 1_000 || ownerLeaseMs > 600_000 || heartbeatMs < 100
        || heartbeatMs > ownerLeaseMs / 3 || startupTimeoutMs < 100 || startupTimeoutMs > 600_000
        || shutdownTimeoutMs < 1_000 || shutdownTimeoutMs > 600_000
        || memoryBytes < MIN_MEMORY || memoryBytes > MAX_MEMORY
        || maxEtcdRequestBytes < 1 || maxEtcdRequestBytes > MutationForwardRequest.MAX_OPERATION_BYTES
        || leaseMinTtlSeconds < 1 || leaseMinTtlSeconds > 9_000_000_000L
        || leaseClockUncertaintyMs < 0 || leaseClockUncertaintyMs > 60_000
        || leaseClockMaxDriftPpm < 0 || leaseClockMaxDriftPpm > 100_000
        || m4LeaseApiEnabled && (leaseClockUncertaintyMs == 0 || leaseClockMaxDriftPpm == 0)) {
      throw new IllegalArgumentException("invalid M3 runtime limits");
    }
    long minimumLeaseMemory = M3MemoryReservations.minimumLeaseMemory(1, maxEtcdRequestBytes);
    if (m4LeaseApiEnabled && memoryBytes < minimumLeaseMemory) {
      throw new IllegalArgumentException("M4 memory_bytes must be at least " + minimumLeaseMemory
          + " for one group recovery account and one Lease request/owner pair");
    }
    new LeaseCostAdmission.Limits(leaseMaximumBindings, leaseMaximumKeyBytes,
        leaseMaximumRevokeCostBytes);
    new SnapshotPinConfiguration(pinShards, pinSlotsPerShard, Duration.ofMillis(pinLeaseMs));
    boolean assertionAdvertisements = memberAdvertisements.stream()
        .anyMatch(MemberAdvertisement::identityFromAssertion);
    boolean signedOwnerIdentity = ownerForwarding != null && ownerForwarding.identity() != null;
    if (assertionAdvertisements != signedOwnerIdentity) {
      throw new IllegalArgumentException("signed member advertisements require a trusted owner issuer");
    }
    if (ownerForwarding == null) {
      if (ownerInstanceId != null) {
        throw new IllegalArgumentException("owner_instance_id requires owner_forwarding settings");
      }
    } else if (ownerForwarding.identity() != null) {
      if (ownerInstanceId != null || memberAdvertisements.isEmpty()
          || memberAdvertisements.stream().anyMatch(advertisement -> !advertisement.identityFromAssertion())) {
        throw new IllegalArgumentException("signed owner identity requires assertion-backed advertisements");
      }
    } else {
      OwnerPeer localPeer = ownerForwarding.peers().stream()
          .filter(peer -> peer.instanceId().equals(ownerInstanceId)).findFirst().orElse(null);
      if (ownerInstanceId == null || ownerInstanceId.isBlank() || ownerInstanceId.length() > 128
          || localPeer == null || localPeer.port() != ownerForwarding.port()) {
        throw new IllegalArgumentException("local owner instance must match its forwarding listener");
      }
    }
  }

  /** Preserve the raw bits of etcd's uint64, including values above Long.MAX_VALUE. */
  public long memberIdBits() { return Long.parseUnsignedLong(memberId); }

  public SnapshotPinConfiguration pinConfiguration() {
    return new SnapshotPinConfiguration(pinShards, pinSlotsPerShard, Duration.ofMillis(pinLeaseMs));
  }

  public LeaseCostAdmission.Limits leaseCostLimits() {
    return new LeaseCostAdmission.Limits(leaseMaximumBindings, leaseMaximumKeyBytes,
        leaseMaximumRevokeCostBytes);
  }
}
