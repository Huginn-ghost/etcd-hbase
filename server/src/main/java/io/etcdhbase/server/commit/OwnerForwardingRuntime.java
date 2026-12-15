package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.grpc.internal.v1.ForwardMutationRequest;
import io.etcdhbase.grpc.internal.v1.ForwardMutationResponse;
import io.etcdhbase.grpc.internal.v1.InternalOwnerServiceGrpc;
import io.etcdhbase.server.config.ListenerAddress;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.RuntimeShutdownDeadline;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.server.membership.MemberDirectoryService;
import io.etcdhbase.server.membership.OwnerIdentityAssertion;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.MessageDigest;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.SSLException;
import java.security.cert.CertificateException;
import javax.net.ssl.X509TrustManager;

/** Bounded mTLS forwarding with either static peers or strongly resolved owner bindings. */
public final class OwnerForwardingRuntime implements OwnerForwarding.Directory,
    OwnerForwarding.AuthenticatedChannel, AutoCloseable {
  private static final java.util.regex.Pattern STATIC_PEER_DNS_NAME = java.util.regex.Pattern.compile(
      "(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
          + "(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*");
  private static final int MAX_CONCURRENT_INTERNAL_REQUESTS = 1_024;
  private static final int MESSAGE_ALLOWANCE_BYTES = 16 * 1024;
  private static final int MEMORY_BUDGET_DENOMINATOR = 8;
  private static final int REQUEST_MEMORY_MULTIPLIER = 4;
  private static final int MAX_DYNAMIC_CHANNELS = 128;

  /** Per-process owner transport limits derived from the shared memory and request budgets. */
  public record RequestLimits(int maxMessageBytes, int maxConcurrentRequests, long reservedMemoryBytes) {
    public RequestLimits {
      if (maxMessageBytes < 1 || maxConcurrentRequests < 1 || reservedMemoryBytes < 1) {
        throw new IllegalArgumentException("invalid owner request limits");
      }
    }
  }

  public static RequestLimits requestLimits(long memoryBytes, int maxEtcdRequestBytes,
      int configuredConcurrentRequests) {
    if (memoryBytes < 1 || maxEtcdRequestBytes < 1
        || maxEtcdRequestBytes > MutationForwardRequest.MAX_OPERATION_BYTES
        || configuredConcurrentRequests < 1) {
      throw new IllegalArgumentException("invalid owner request budget inputs");
    }
    int maxMessageBytes = Math.addExact(maxEtcdRequestBytes, MESSAGE_ALLOWANCE_BYTES);
    long perRequestMemory = Math.multiplyExact((long) maxMessageBytes, REQUEST_MEMORY_MULTIPLIER);
    long transportMemoryLimit = memoryBytes / MEMORY_BUDGET_DENOMINATOR;
    long memoryRequestLimit = transportMemoryLimit / perRequestMemory;
    if (memoryRequestLimit < 1) {
      throw new IllegalArgumentException("M3 memory budget cannot admit one bounded owner request");
    }
    int concurrency = (int) Math.min(Math.min(configuredConcurrentRequests,
        MAX_CONCURRENT_INTERNAL_REQUESTS), memoryRequestLimit);
    long reservedMemoryBytes = Math.multiplyExact(perRequestMemory, concurrency);
    return new RequestLimits(maxMessageBytes, concurrency, reservedMemoryBytes);
  }

  private final Object lifecycle = new Object();
  private final String localInstanceId;
  private final M3RuntimeConfiguration.OwnerForwardingSettings settings;
  private final Map<String, M3RuntimeConfiguration.OwnerPeer> peersByInstance;
  private final Map<String, M3RuntimeConfiguration.OwnerPeer> peersByRouteKey;
  private final Map<String, String> identitiesByLowercase;
  private final Map<String, Long> staticMemberIdsByInstance;
  private final java.util.Set<Long> ambiguousStaticMemberIds;
  private final Map<String, InternalOwnerGrpcService.Handler> handlers = new ConcurrentHashMap<>();
  private final Map<String, MemberDirectoryService> membersByGroup = new ConcurrentHashMap<>();
  private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
  // Runtime-owned; access and eviction use lifecycle, and close drains cached channels.
  private final java.util.LinkedHashMap<DynamicChannelKey, ManagedChannel> dynamicChannels =
      new java.util.LinkedHashMap<>(16, 0.75f, true);
  private final SslContext clientTls;
  private final boolean dynamicIdentity;
  private final int maxMessageBytes;
  private final int maxConcurrentRequests;
  private final int requestDeadlineMs;
  private final int shutdownTimeoutMs;
  private Server server;
  private ScheduledThreadPoolExecutor deadlines;
  private RequestScopeInterceptor requests;
  private boolean started;
  private boolean closing;

  public OwnerForwardingRuntime(String localInstanceId,
      M3RuntimeConfiguration.OwnerForwardingSettings settings, RequestLimits requestLimits,
      int requestDeadlineMs, int shutdownTimeoutMs) throws IOException {
    this.localInstanceId = Objects.requireNonNull(localInstanceId, "localInstanceId");
    this.settings = Objects.requireNonNull(settings, "settings");
    Objects.requireNonNull(requestLimits, "requestLimits");
    if (localInstanceId.isBlank()
        || requestDeadlineMs < 1 || shutdownTimeoutMs < 1) {
      throw new IllegalArgumentException("invalid owner forwarding runtime limits");
    }
    this.maxConcurrentRequests = requestLimits.maxConcurrentRequests();
    this.requestDeadlineMs = requestDeadlineMs;
    this.shutdownTimeoutMs = shutdownTimeoutMs;
    maxMessageBytes = requestLimits.maxMessageBytes();
    dynamicIdentity = settings.identity() != null;
    var peers = new java.util.HashMap<String, M3RuntimeConfiguration.OwnerPeer>();
    var identities = new java.util.HashMap<String, String>();
    var routes = new java.util.HashMap<String, M3RuntimeConfiguration.OwnerPeer>();
    var memberIds = new java.util.HashMap<String, Long>();
    var memberIdCounts = new java.util.HashMap<Long, Integer>();
    for (var peer : settings.peers()) {
      if (peers.putIfAbsent(peer.instanceId(), peer) != null
          || routes.putIfAbsent(OwnerIncarnation.routeKey(peer.instanceId()), peer) != null
          || identities.putIfAbsent(peer.peerIdentity().toLowerCase(java.util.Locale.ROOT),
              peer.peerIdentity()) != null) {
        throw new IllegalArgumentException("owner peers must have unique instance and certificate identities");
      }
      java.util.OptionalLong memberId = staticPeerMemberId(peer.peerIdentity());
      if (memberId.isPresent()) {
        long identityMemberId = memberId.getAsLong();
        memberIds.put(peer.instanceId(), identityMemberId);
        memberIdCounts.merge(identityMemberId, 1, Integer::sum);
      }
    }
    if (!dynamicIdentity && !peers.containsKey(localInstanceId)) {
      throw new IllegalArgumentException("local owner instance is absent from its trusted peer directory");
    }
    peersByInstance = Map.copyOf(peers);
    peersByRouteKey = Map.copyOf(routes);
    identitiesByLowercase = Map.copyOf(identities);
    staticMemberIdsByInstance = Map.copyOf(memberIds);
    ambiguousStaticMemberIds = memberIdCounts.entrySet().stream()
        .filter(entry -> entry.getValue() != 1).map(Map.Entry::getKey)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
    clientTls = dynamicIdentity ? null : buildClientTls(settings);
  }

  void register(String tableGroupId, MutationOwnerLane lane) {
    Objects.requireNonNull(lane, "lane");
    register(tableGroupId, lane::receive);
  }

  void register(String tableGroupId, InternalOwnerGrpcService.Handler handler) {
    register(tableGroupId, handler, null);
  }

  void register(String tableGroupId, InternalOwnerGrpcService.Handler handler,
      MemberDirectoryService memberDirectory) {
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(handler, "handler");
    if (dynamicIdentity) Objects.requireNonNull(memberDirectory, "memberDirectory");
    synchronized (lifecycle) {
      if (started || closing) throw new IllegalStateException("owner forwarding registration is closed");
      if (tableGroupId.isBlank() || !tableGroupId.equals(
          memberDirectory == null ? tableGroupId : memberDirectory.tableGroupId())
          || handlers.containsKey(tableGroupId)) {
        throw new IllegalArgumentException("owner forwarding table group is blank or already registered");
      }
      handlers.put(tableGroupId, dynamicIdentity
          ? requireBoundPeerHandler(tableGroupId, handler, memberDirectory) : handler);
      if (memberDirectory != null) membersByGroup.put(tableGroupId, memberDirectory);
    }
  }

  private InternalOwnerGrpcService.Handler requireBoundPeerHandler(String tableGroupId,
      InternalOwnerGrpcService.Handler handler, MemberDirectoryService memberDirectory) {
    return (peer, request, scope) -> {
      ByteKey certificateDigest = OwnerPeerIdentityInterceptor.currentPeerCertificateDigest();
      if (certificateDigest == null) {
        return CompletableFuture.completedFuture(
            new OwnerForwarding.Rejected(BackendFailure.Category.PERMISSION));
      }
      return memberDirectory.resolvePeerBinding(peer, certificateDigest, scope)
          .thenCompose(binding -> binding.isPresent()
              ? handler.receive(peer, request, scope)
              : CompletableFuture.completedFuture(
                  new OwnerForwarding.Rejected(BackendFailure.Category.PERMISSION)));
    };
  }

  public void start() throws IOException {
    synchronized (lifecycle) {
      if (started || closing) throw new IllegalStateException("owner forwarding runtime cannot start");
      if (handlers.isEmpty()) throw new IllegalStateException("owner forwarding has no table-group receivers");
      if (dynamicIdentity && !membersByGroup.keySet().equals(handlers.keySet())) {
        throw new IllegalStateException("dynamic owner forwarding requires a binding directory per table group");
      }
      deadlines = new ScheduledThreadPoolExecutor(1,
          Thread.ofPlatform().daemon().name("owner-forward-deadline-", 0).factory());
      deadlines.setRemoveOnCancelPolicy(true);
      deadlines.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
      requests = new RequestScopeInterceptor(deadlines, maxConcurrentRequests,
          Duration.ofMillis(Math.min(requestDeadlineMs, 600_000)), maxMessageBytes, new RequestMetrics());
      try {
        server = NettyServerBuilder.forAddress(bindAddress())
            .sslContext(buildServerTls(settings))
            .maxInboundMessageSize(maxMessageBytes)
            .maxConcurrentCallsPerConnection(maxConcurrentRequests)
            .intercept(new OwnerPeerIdentityInterceptor(
                settings.peers().stream().map(M3RuntimeConfiguration.OwnerPeer::peerIdentity).toList(),
                dynamicIdentity))
            .intercept(requests)
            .addService(new InternalOwnerGrpcService(handlers))
            .build();
        server.start();
        started = true;
      } catch (IOException | RuntimeException | Error failure) {
        closeAfterFailedStart(failure);
        throw failure;
      }
    }
  }

  boolean isTrustedPeerIdentity(String identity) {
    if (identity == null) return false;
    if (!dynamicIdentity) return identitiesByLowercase.containsKey(identity.toLowerCase(java.util.Locale.ROOT));
    try {
      return OwnerIdentityAssertion.memberIdFromTlsSan(identity) != 0;
    } catch (IllegalArgumentException malformed) {
      return false;
    }
  }

  @Override
  public CompletableFuture<OwnerForwarding.Route> resolve(
      String tableGroupId, String ownerInstance, long ownerEpoch) {
    if (dynamicIdentity) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    return resolveStatic(tableGroupId, ownerInstance, ownerEpoch);
  }

  private CompletableFuture<OwnerForwarding.Route> resolveStatic(
      String tableGroupId, String ownerInstance, long ownerEpoch) {
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(ownerInstance, "ownerInstance");
    synchronized (lifecycle) {
      if (!started || closing || !handlers.containsKey(tableGroupId)) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
    }
    M3RuntimeConfiguration.OwnerPeer peer = peerForOwner(ownerInstance);
    if (peer == null || ownerEpoch <= 0) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    return CompletableFuture.completedFuture(new OwnerForwarding.Route(
        ownerInstance, ownerEpoch, peer.instanceId(), peer.peerIdentity()));
  }

  @Override
  public CompletableFuture<OwnerForwarding.Route> resolve(String tableGroupId,
      String ownerInstance, long ownerEpoch, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    if (!dynamicIdentity) return resolveStatic(tableGroupId, ownerInstance, ownerEpoch);
    synchronized (lifecycle) {
      if (!started || closing || !handlers.containsKey(tableGroupId)) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
    }
    if (ownerEpoch <= 0) return CompletableFuture.failedFuture(
        new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    return readCurrentDynamicOwnerBinding(tableGroupId, ownerInstance, scope)
        .thenApply(observed -> {
          DeploymentBinding binding = observed.orElseThrow(OwnerForwardingRuntime::unavailable);
          DeploymentBinding.OwnerRoute ownerRoute = binding.ownerRoute().orElseThrow(
              OwnerForwardingRuntime::unavailable);
          return new OwnerForwarding.Route(ownerInstance, ownerEpoch,
              ownerRoute.endpoint().toASCIIString(), ownerRoute.tlsSan(), Optional.of(ownerRoute),
              Optional.of(DeploymentBindingFence.from(binding)));
        });
  }

  /** Resolves the current owner's member ID through the forwarding route's trust checks. */
  CompletableFuture<java.util.OptionalLong> resolveStatusOwnerMemberId(
      String tableGroupId, String ownerInstance, RequestScope scope) {
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(ownerInstance, "ownerInstance");
    Objects.requireNonNull(scope, "scope");
    if (dynamicIdentity) {
      return readCurrentDynamicOwnerBinding(tableGroupId, ownerInstance, scope)
          .thenApply(binding -> binding.map(value -> java.util.OptionalLong.of(value.memberId()))
              .orElseGet(java.util.OptionalLong::empty));
    }
    M3RuntimeConfiguration.OwnerPeer peer = peerForOwner(ownerInstance);
    if (peer == null) return CompletableFuture.completedFuture(java.util.OptionalLong.empty());
    Long memberId = staticMemberIdsByInstance.get(peer.instanceId());
    if (memberId == null || ambiguousStaticMemberIds.contains(memberId)) {
      return CompletableFuture.completedFuture(java.util.OptionalLong.empty());
    }
    java.util.OptionalLong encodedMemberId = OwnerIncarnation.memberIdFromInstance(ownerInstance);
    if (encodedMemberId.isPresent() && encodedMemberId.getAsLong() != memberId) {
      return CompletableFuture.completedFuture(java.util.OptionalLong.empty());
    }
    return CompletableFuture.completedFuture(java.util.OptionalLong.of(memberId));
  }

  private CompletableFuture<Optional<DeploymentBinding>> readCurrentDynamicOwnerBinding(
      String tableGroupId, String ownerInstance, RequestScope scope) {
    String routeKey = OwnerIncarnation.routeKeyFromInstance(ownerInstance);
    java.util.OptionalLong memberId = OwnerIncarnation.memberIdFromInstance(ownerInstance);
    java.util.OptionalLong incarnation = OwnerIncarnation.incarnationFromInstance(ownerInstance);
    MemberDirectoryService directory = membersByGroup.get(tableGroupId);
    if (routeKey == null || memberId.isEmpty() || incarnation.isEmpty() || directory == null) {
      return CompletableFuture.completedFuture(Optional.empty());
    }
    return directory.resolveOwnerBinding(memberId.getAsLong(), routeKey, scope)
        .thenApply(observed -> observed.filter(binding ->
            binding.incarnation() == incarnation.getAsLong() && binding.ownerRoute().isPresent()));
  }

  private static java.util.concurrent.CompletionException unavailable() {
    return new java.util.concurrent.CompletionException(
        new BackendFailure(BackendFailure.Category.UNAVAILABLE));
  }

  private M3RuntimeConfiguration.OwnerPeer peerForOwner(String ownerInstance) {
    String routeKey = OwnerIncarnation.routeKeyFromInstance(ownerInstance);
    // Existing unexpired control rows may contain the legacy peer ID during rolling upgrades.
    return routeKey == null ? peersByInstance.get(ownerInstance) : peersByRouteKey.get(routeKey);
  }

  private static java.util.OptionalLong staticPeerMemberId(String peerIdentity) {
    if (!STATIC_PEER_DNS_NAME.matcher(peerIdentity).matches()) {
      return java.util.OptionalLong.empty();
    }
    try {
      return java.util.OptionalLong.of(OwnerIdentityAssertion.memberIdFromTlsSan(peerIdentity));
    } catch (IllegalArgumentException missingMemberId) {
      return java.util.OptionalLong.empty();
    }
  }

  @Override
  public CompletableFuture<OwnerForwarding.Reply> sendOnce(
      OwnerForwarding.Route route, MutationForwardRequest request, RequestScope scope) {
    Objects.requireNonNull(route, "route");
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(scope, "scope");
    if (dynamicIdentity) return sendDynamicOnce(route, request, scope);
    M3RuntimeConfiguration.OwnerPeer peer = peerForOwner(route.ownerInstance());
    if (peer == null || !route.endpointId().equals(peer.instanceId())
        || !route.peerIdentity().equals(peer.peerIdentity())
        || request.expectedOwnerEpoch() != route.ownerEpoch()
        || request.hopCount() != MutationForwardRequest.MAX_HOPS) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.PERMISSION));
    }
    ManagedChannel channel;
    synchronized (lifecycle) {
      if (!started || closing) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      try {
        channel = channels.computeIfAbsent(peer.instanceId(), ignored -> buildChannel(peer));
      } catch (RuntimeException failure) {
        return CompletableFuture.failedFuture(
            new BackendFailure(BackendFailure.Category.UNAVAILABLE, failure));
      }
    }
    long remaining = Math.min(request.remainingTimeoutNanos(), scope.remainingDeadlineNanos());
    if (remaining <= 0) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(
          scope.isDeadlineExceeded() ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
    }
    return callOnce(channel, request, scope, remaining);
  }

  private CompletableFuture<OwnerForwarding.Reply> sendDynamicOnce(
      OwnerForwarding.Route route, MutationForwardRequest request, RequestScope scope) {
    Optional<DynamicRouteContext> routeContext = validateDynamicRoute(route, request);
    if (routeContext.isEmpty()) {
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Rejected(BackendFailure.Category.PERMISSION));
    }
    return revalidateDynamicBinding(route, request, scope, routeContext.orElseThrow());
  }

  private Optional<DynamicRouteContext> validateDynamicRoute(
      OwnerForwarding.Route route, MutationForwardRequest request) {
    DeploymentBinding.OwnerRoute ownerRoute = route.ownerRoute().orElse(null);
    DeploymentBindingFence fence = route.bindingFence().orElse(null);
    String routeKey = OwnerIncarnation.routeKeyFromInstance(route.ownerInstance());
    java.util.OptionalLong memberId = OwnerIncarnation.memberIdFromInstance(route.ownerInstance());
    java.util.OptionalLong incarnation = OwnerIncarnation.incarnationFromInstance(route.ownerInstance());
    MemberDirectoryService directory = membersByGroup.get(request.tableGroupId());
    if (ownerRoute == null || fence == null || directory == null || routeKey == null
        || memberId.isEmpty() || incarnation.isEmpty()
        || !request.tableGroupId().equals(directory.tableGroupId())
        || !ownerRoute.ownerRouteKey().equals(routeKey)
        || !ownerRoute.tlsSan().equals(route.peerIdentity())
        || !ownerRoute.endpoint().toASCIIString().equals(route.endpointId())
        || !fence.key().equals(new DeploymentBinding.Key(fence.key().trustDomain(),
            request.tableGroupId(), memberId.orElseThrow()))
        || fence.incarnation() != incarnation.orElseThrow()
        || request.expectedOwnerEpoch() != route.ownerEpoch()
        || request.hopCount() != MutationForwardRequest.MAX_HOPS) {
      return Optional.empty();
    }
    return Optional.of(new DynamicRouteContext(directory, ownerRoute, fence, routeKey,
        memberId.orElseThrow()));
  }

  private CompletableFuture<OwnerForwarding.Reply> revalidateDynamicBinding(
      OwnerForwarding.Route route, MutationForwardRequest request, RequestScope scope,
      DynamicRouteContext routeContext) {
    return routeContext.directory().resolveOwnerBinding(
            routeContext.memberId(), routeContext.routeKey(), scope)
        .thenCompose(observed -> dispatchWithActiveBinding(
            request, scope, routeContext, observed));
  }

  private CompletableFuture<OwnerForwarding.Reply> dispatchWithActiveBinding(
      MutationForwardRequest request, RequestScope scope, DynamicRouteContext routeContext,
      Optional<DeploymentBinding> observed) {
    if (observed.isEmpty()) {
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Rejected(BackendFailure.Category.PERMISSION));
    }
    DeploymentBinding binding = observed.orElseThrow();
    if (!routeContext.fence().matches(binding)
        || !routeContext.ownerRoute().equals(binding.ownerRoute().orElse(null))) {
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Rejected(BackendFailure.Category.PERMISSION));
    }
    return dispatchDynamicOnce(routeContext.ownerRoute(), request, scope);
  }

  private CompletableFuture<OwnerForwarding.Reply> dispatchDynamicOnce(
      DeploymentBinding.OwnerRoute ownerRoute, MutationForwardRequest request, RequestScope scope) {
    Optional<ManagedChannel> activeChannel;
    try {
      activeChannel = activeDynamicChannel(ownerRoute);
    } catch (IOException | RuntimeException failure) {
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Rejected(BackendFailure.Category.UNAVAILABLE));
    }
    if (activeChannel.isEmpty()) {
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Rejected(BackendFailure.Category.UNAVAILABLE));
    }
    return dispatchWithinRemainingDeadline(activeChannel.orElseThrow(), request, scope);
  }

  private CompletableFuture<OwnerForwarding.Reply> dispatchWithinRemainingDeadline(
      ManagedChannel channel, MutationForwardRequest request, RequestScope scope) {
    long remaining = Math.min(request.remainingTimeoutNanos(), scope.remainingDeadlineNanos());
    if (remaining <= 0) {
      return CompletableFuture.completedFuture(new OwnerForwarding.Unknown(
          scope.isDeadlineExceeded() ? BackendFailure.Category.TIMEOUT
              : BackendFailure.Category.CANCELLED));
    }
    return callOnce(channel, request, scope, remaining);
  }

  private Optional<ManagedChannel> activeDynamicChannel(DeploymentBinding.OwnerRoute ownerRoute)
      throws IOException {
    synchronized (lifecycle) {
      if (!started || closing) return Optional.empty();
      return Optional.of(dynamicChannel(ownerRoute));
    }
  }

  private ManagedChannel dynamicChannel(DeploymentBinding.OwnerRoute route) throws IOException {
    DynamicChannelKey key = DynamicChannelKey.from(route);
    ManagedChannel cached = dynamicChannels.get(key);
    if (cached != null) return cached;
    var staleKeys = dynamicChannels.keySet().stream()
        .filter(existing -> existing.ownerRouteKey().equals(route.ownerRouteKey())).toList();
    for (DynamicChannelKey stale : staleKeys) {
      ManagedChannel removed = dynamicChannels.remove(stale);
      if (removed != null) removed.shutdownNow();
    }
    ManagedChannel created = buildDynamicChannel(route);
    dynamicChannels.put(key, created);
    while (dynamicChannels.size() > MAX_DYNAMIC_CHANNELS) {
      DynamicChannelKey oldest = dynamicChannels.keySet().iterator().next();
      ManagedChannel evicted = dynamicChannels.remove(oldest);
      if (evicted != null) evicted.shutdownNow();
    }
    return created;
  }

  private CompletableFuture<OwnerForwarding.Reply> callOnce(
      ManagedChannel channel, MutationForwardRequest request, RequestScope scope, long remainingNanos) {
    var result = new CompletableFuture<OwnerForwarding.Reply>();
    var response = new AtomicReference<ForwardMutationResponse>();
    var clientCall = new AtomicReference<ClientCallStreamObserver<ForwardMutationRequest>>();
    var terminal = new AtomicBoolean();
    RequestScope.ScopedCleanup registration;
    try {
      registration = scope.registerScopedCleanup(() -> {
        ClientCallStreamObserver<ForwardMutationRequest> call = clientCall.get();
        if (call != null && !result.isDone()) call.cancel("owner forwarding scope ended", null);
      }, result.handle((reply, failure) -> (Void) null));
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    ClientResponseObserver<ForwardMutationRequest, ForwardMutationResponse> observer =
        new ClientResponseObserver<>() {
          @Override
          public void beforeStart(ClientCallStreamObserver<ForwardMutationRequest> call) {
            clientCall.set(call);
            if (scope.isClosed() || scope.isDeadlineExceeded()) {
              call.cancel("owner forwarding scope is no longer active", null);
            }
          }

          @Override
          public void onNext(ForwardMutationResponse value) {
            if (!response.compareAndSet(null, value)) {
              ClientCallStreamObserver<ForwardMutationRequest> call = clientCall.get();
              if (call != null) call.cancel("owner returned multiple replies", null);
              finish(registration, result, terminal, null,
                  new IllegalStateException("owner returned multiple replies"));
            }
          }

          @Override
          public void onError(Throwable failure) {
            finish(registration, result, terminal, null, failure);
          }

          @Override
          public void onCompleted() {
            ForwardMutationResponse value = response.get();
            if (value == null) {
              finish(registration, result, terminal, null,
                  new IllegalStateException("owner completed without a reply"));
            } else {
              finish(registration, result, terminal,
                  OwnerForwardingProtocolMapper.fromWire(value), null);
            }
          }
        };
    try {
      InternalOwnerServiceGrpc.newStub(channel).withDeadlineAfter(remainingNanos, TimeUnit.NANOSECONDS)
          .forwardMutation(OwnerForwardingProtocolMapper.toWire(request), observer);
    } catch (RuntimeException failure) {
      finish(registration, result, terminal, null, failure);
    }
    return result;
  }

  private static void finish(RequestScope.ScopedCleanup registration,
      CompletableFuture<OwnerForwarding.Reply> result, AtomicBoolean terminal,
      OwnerForwarding.Reply reply, Throwable failure) {
    if (!terminal.compareAndSet(false, true)) return;
    try {
      registration.close();
    } catch (Exception cleanupFailure) {
      if (failure == null) failure = cleanupFailure;
      else if (failure != cleanupFailure) failure.addSuppressed(cleanupFailure);
    }
    if (failure != null) result.completeExceptionally(failure);
    else result.complete(Objects.requireNonNull(reply, "reply"));
  }

  private ManagedChannel buildChannel(M3RuntimeConfiguration.OwnerPeer peer) {
    return NettyChannelBuilder.forAddress(
            ListenerAddress.parse(peer.host()).connectionName(), peer.port())
        .sslContext(clientTls)
        .overrideAuthority(peer.peerIdentity())
        .maxInboundMessageSize(maxMessageBytes)
        .disableRetry()
        .build();
  }

  private ManagedChannel buildDynamicChannel(DeploymentBinding.OwnerRoute route) throws IOException {
    URI endpoint = route.endpoint();
    try {
      return NettyChannelBuilder.forAddress(
              ListenerAddress.parse(endpoint.getHost()).connectionName(), endpoint.getPort())
          .sslContext(buildPinnedClientTls(settings, route.certificateDigest()))
          .overrideAuthority(route.tlsSan())
          .maxInboundMessageSize(maxMessageBytes)
          .disableRetry()
          .build();
    } catch (RuntimeException failure) {
      throw new IOException("dynamic owner endpoint could not be configured", failure);
    }
  }

  private static SslContext buildClientTls(M3RuntimeConfiguration.OwnerForwardingSettings settings)
      throws IOException {
    try {
      return GrpcSslContexts.configure(SslContextBuilder.forClient()
          .keyManager(new File(settings.certificateFile()), new File(settings.privateKeyFile()))
          .trustManager(new File(settings.trustedCaFile()))).build();
    } catch (javax.net.ssl.SSLException failure) {
      throw new IOException("owner forwarding client TLS configuration is invalid", failure);
    }
  }

  private static SslContext buildPinnedClientTls(
      M3RuntimeConfiguration.OwnerForwardingSettings settings, ByteKey expectedLeafDigest)
      throws IOException {
    try {
      X509TrustManager caTrust = caTrustManager(settings.trustedCaFile());
      X509TrustManager pinnedTrust = new X509TrustManager() {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
            throws CertificateException {
          caTrust.checkClientTrusted(chain, authType);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
            throws CertificateException {
          caTrust.checkServerTrusted(chain, authType);
          if (chain == null || chain.length == 0 || !expectedLeafDigest.equals(certificateDigest(chain[0]))) {
            throw new CertificateException("owner leaf certificate does not match its active binding");
          }
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
          return caTrust.getAcceptedIssuers();
        }
      };
      return GrpcSslContexts.configure(SslContextBuilder.forClient()
          .keyManager(new File(settings.certificateFile()), new File(settings.privateKeyFile()))
          .trustManager(pinnedTrust)).build();
    } catch (SSLException | GeneralSecurityException failure) {
      throw new IOException("dynamic owner peer TLS configuration is invalid", failure);
    }
  }

  private static X509TrustManager caTrustManager(String caFile)
      throws GeneralSecurityException, IOException {
    X509Certificate ca;
    try (var input = new java.io.FileInputStream(caFile)) {
      ca = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
    }
    KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
    trust.load(null);
    trust.setCertificateEntry("owner-ca", ca);
    TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    factory.init(trust);
    for (TrustManager manager : factory.getTrustManagers()) {
      if (manager instanceof X509TrustManager x509) return x509;
    }
    throw new GeneralSecurityException("configured owner CA has no X.509 trust manager");
  }

  private static ByteKey certificateDigest(X509Certificate certificate) throws CertificateException {
    try {
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new CertificateException("SHA-256 is unavailable", impossible);
    }
  }

  private static SslContext buildServerTls(M3RuntimeConfiguration.OwnerForwardingSettings settings)
      throws IOException {
    try {
      return GrpcSslContexts.configure(SslContextBuilder.forServer(
              new File(settings.certificateFile()), new File(settings.privateKeyFile()))
          .trustManager(new File(settings.trustedCaFile()))
          .clientAuth(ClientAuth.REQUIRE)).build();
    } catch (javax.net.ssl.SSLException failure) {
      throw new IOException("owner forwarding server TLS configuration is invalid", failure);
    }
  }

  private InetSocketAddress bindAddress() {
    String host = settings.bindHost();
    if (dynamicIdentity && (host.equals("0.0.0.0") || host.equals("::") || host.equals("[::]"))) {
      return new InetSocketAddress(settings.port());
    }
    return new InetSocketAddress(ListenerAddress.parse(host).connectionName(), settings.port());
  }

  private void closeAfterFailedStart(Throwable original) {
    if (server != null) {
      try {
        server.shutdownNow();
      } catch (RuntimeException | Error cleanup) {
        if (cleanup != original) original.addSuppressed(cleanup);
      }
      server = null;
    }
    if (requests != null) {
      try {
        requests.close();
      } catch (RuntimeException | Error cleanup) {
        if (cleanup != original) original.addSuppressed(cleanup);
      }
      requests = null;
    }
    if (deadlines != null) {
      deadlines.shutdownNow();
      deadlines = null;
    }
  }

  @Override
  public void close() {
    close(RuntimeShutdownDeadline.afterMillis(shutdownTimeoutMs));
  }

  public void close(RuntimeShutdownDeadline deadline) {
    Objects.requireNonNull(deadline, "deadline");
    Throwable failure = null;
    Server activeServer;
    RequestScopeInterceptor activeRequests;
    ScheduledThreadPoolExecutor activeDeadlines;
    synchronized (lifecycle) {
      if (closing) return;
      closing = true;
      activeServer = server;
      activeRequests = requests;
      activeDeadlines = deadlines;
    }
    if (activeRequests != null) {
      activeRequests.drained().whenComplete((ignored, drainFailure) -> {
        if (activeDeadlines != null) activeDeadlines.shutdownNow();
      });
      activeRequests.stopAcceptingRequests();
    }
    if (activeServer != null) {
      activeServer.shutdown();
      try {
        if (!activeServer.awaitTermination(deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
          activeServer.shutdownNow();
          if (!activeServer.awaitTermination(deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
            failure = appendFailure(failure, new IllegalStateException(
                "owner forwarding server did not terminate before the shared shutdown deadline"));
          }
        }
      } catch (InterruptedException interrupted) {
        activeServer.shutdownNow();
        Thread.currentThread().interrupt();
        failure = appendFailure(failure, new IllegalStateException(
            "owner forwarding server shutdown was interrupted", interrupted));
      }
    }
    if (activeRequests != null) {
      try {
        activeRequests.closeUntil(deadline.deadlineNanos());
      } catch (RuntimeException | Error cleanup) {
        failure = appendFailure(failure, cleanup);
      }
    }
    if (activeDeadlines != null
        && (activeRequests == null || activeRequests.drained().toCompletableFuture().isDone())) {
      activeDeadlines.shutdownNow();
      try {
        if (!activeDeadlines.awaitTermination(deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
          failure = appendFailure(failure, new IllegalStateException(
              "owner forwarding deadline scheduler did not terminate before the shared shutdown deadline"));
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        failure = appendFailure(failure, new IllegalStateException(
            "owner forwarding deadline scheduler shutdown was interrupted", interrupted));
      }
    }
    List<ManagedChannel> activeChannels;
    synchronized (lifecycle) {
      var allChannels = new ArrayList<>(channels.values());
      allChannels.addAll(dynamicChannels.values());
      activeChannels = List.copyOf(allChannels);
    }
    for (ManagedChannel channel : activeChannels) {
      channel.shutdown();
    }
    for (ManagedChannel channel : activeChannels) {
      try {
        if (!channel.awaitTermination(deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
          channel.shutdownNow();
          if (!channel.awaitTermination(deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
            failure = appendFailure(failure, new IllegalStateException(
                "owner forwarding channel did not terminate before the shared shutdown deadline"));
          }
        }
      } catch (InterruptedException interrupted) {
        channel.shutdownNow();
        Thread.currentThread().interrupt();
        failure = appendFailure(failure, new IllegalStateException(
            "owner forwarding channel shutdown was interrupted", interrupted));
        break;
      }
    }
    if (failure == null) {
      channels.clear();
      dynamicChannels.clear();
      handlers.clear();
      membersByGroup.clear();
    }
    if (failure instanceof Error fatal) throw fatal;
    if (failure instanceof RuntimeException problem) throw problem;
    if (failure != null) throw new IllegalStateException("owner forwarding runtime cleanup failed", failure);
  }

  private static Throwable appendFailure(Throwable first, Throwable next) {
    if (first == null) return next;
    if (first != next) first.addSuppressed(next);
    return first;
  }

  // Channel target and TLS identity are immutable; binding version intentionally is not a key.
  private record DynamicChannelKey(String ownerRouteKey, String endpoint, String tlsSan,
      ByteKey certificateDigest) {
    private static DynamicChannelKey from(DeploymentBinding.OwnerRoute route) {
      return new DynamicChannelKey(route.ownerRouteKey(), route.endpoint().toASCIIString(),
          route.tlsSan(), route.certificateDigest());
    }
  }

  private record DynamicRouteContext(MemberDirectoryService directory,
      DeploymentBinding.OwnerRoute ownerRoute, DeploymentBindingFence fence,
      String routeKey, long memberId) {}
}
