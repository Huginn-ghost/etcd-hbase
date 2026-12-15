package io.etcdhbase.server.membership;

import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle.RevisionedSnapshot;
import io.etcdhbase.core.membership.MemberDirectoryStore.Root;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** Coordinates J50-authorized binding transitions with the published member directory. */
public final class MemberDirectoryService {
  private final DeploymentMemberConfiguration configuration;
  private final DeploymentBindingLifecycle bindings;
  private final MemberDirectoryLifecycle directory;

  public MemberDirectoryService(DeploymentMemberConfiguration configuration,
      DeploymentBindingLifecycle bindings, MemberDirectoryLifecycle directory) {
    DeploymentMemberConfiguration checkedConfiguration =
        Objects.requireNonNull(configuration, "configuration");
    DeploymentBindingLifecycle checkedBindings = Objects.requireNonNull(bindings, "bindings");
    if (!checkedBindings.usesConfiguration(checkedConfiguration)) {
      throw new IllegalArgumentException(
          "member directory and binding lifecycle must share trusted startup configuration");
    }
    this.configuration = checkedConfiguration;
    this.bindings = checkedBindings;
    this.directory = Objects.requireNonNull(directory, "directory");
  }

  /** Registers the configured deployment and publishes the exact active binding fence. */
  public CompletionStage<DeploymentBindingFence> registerAndPublish(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    return bindings.register(identity, scope).thenCompose(fence -> publish(fence, scope));
  }

  /** Renews the current incarnation and replaces its directory entry with the returned fence. */
  public CompletionStage<DeploymentBindingFence> renewAndPublish(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    return bindings.renew(identity, scope).thenCompose(fence -> publish(fence, scope));
  }

  /**
   * Fences new use, withdraws the advertisement, then completes durable revocation. If withdrawal
   * fails, the binding stays REVOKING and directory reads continue to fail closed.
   */
  public CompletionStage<DeploymentBindingFence> revokeAndWithdraw(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    return bindings.beginRevocation(identity, scope).thenCompose(revokingFence -> {
      requireConfiguredFence(revokingFence);
      return directory.withdrawMember(revokingFence, scope)
          .thenCompose(ignored -> bindings.completeRevocation(identity, revokingFence, scope));
    });
  }

  /** Reads the member snapshot and the caller's linearizable KV revision under one root fence. */
  public CompletableFuture<RevisionedSnapshot> readWithRevision(RequestScope scope,
      Supplier<CompletableFuture<Long>> readPublishedRevision) {
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(readPublishedRevision, "readPublishedRevision");
    return directory.readWithRevision(configuration.tableGroupId(), scope, readPublishedRevision);
  }

  /** Resolves a control-row owner by its route key and member ID from one strong binding read. */
  public CompletableFuture<java.util.Optional<DeploymentBinding>> resolveOwnerBinding(
      long memberId, String ownerRouteKey, RequestScope scope) {
    Objects.requireNonNull(ownerRouteKey, "ownerRouteKey");
    var key = new DeploymentBinding.Key(configuration.trustDomain(),
        configuration.tableGroupId(), memberId);
    return directory.readPublishedBinding(key, scope).thenApply(observed -> observed.filter(binding ->
        binding.ownerRoute().map(route -> route.ownerRouteKey().equals(ownerRouteKey)).orElse(false)));
  }

  /** Resolves an authenticated TLS peer by its SAN-encoded member ID and leaf fingerprint. */
  public CompletableFuture<java.util.Optional<DeploymentBinding>> resolvePeerBinding(
      String tlsSan, ByteKey certificateDigest, RequestScope scope) {
    Objects.requireNonNull(tlsSan, "tlsSan");
    Objects.requireNonNull(certificateDigest, "certificateDigest");
    long memberId = OwnerIdentityAssertion.memberIdFromTlsSan(tlsSan);
    var key = new DeploymentBinding.Key(configuration.trustDomain(),
        configuration.tableGroupId(), memberId);
    return directory.readPublishedBinding(key, scope).thenApply(observed -> observed.filter(binding ->
        binding.ownerRoute().map(route -> route.tlsSan().equals(tlsSan)
            && route.certificateDigest().equals(certificateDigest)).orElse(false)));
  }

  public String tableGroupId() {
    return configuration.tableGroupId();
  }

  public long localMemberId() {
    return configuration.memberId();
  }

  private CompletionStage<DeploymentBindingFence> publish(
      DeploymentBindingFence fence, RequestScope scope) {
    requireConfiguredFence(fence);
    return directory.publishMember(fence, scope).thenApply((Root ignored) -> fence);
  }

  private void requireConfiguredFence(DeploymentBindingFence fence) {
    Objects.requireNonNull(fence, "deployment binding fence");
    if (!configuration.key().equals(fence.key())
        || configuration.incarnation() != fence.incarnation()) {
      throw new IllegalStateException(
          "deployment binding lifecycle returned a fence for another configured member");
    }
  }
}
