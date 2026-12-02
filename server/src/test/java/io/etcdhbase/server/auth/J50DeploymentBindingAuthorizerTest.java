package io.etcdhbase.server.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.etcdhbase.spi.identity.BackendIdentityException.Reason;
import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class J50DeploymentBindingAuthorizerTest {
  private static final DeploymentMemberConfiguration CONFIGURATION = configuration();

  @Test
  void verifiesTheConfiguredJ50IdentityAndReturnsItsFamilyDigest() {
    var provider = mock(HBaseBackendIdentityProvider.class);
    var identity = identity("group-a", Set.of("group-a"));
    when(provider.verifyCurrentAccess(identity)).thenReturn(CompletableFuture.completedFuture(null));
    var authorizer = new J50DeploymentBindingAuthorizer(provider);

    try (var scope = RequestScope.withoutDeadline()) {
      ByteKey digest = authorizer.authorize(identity, CONFIGURATION, scope)
          .toCompletableFuture().join();

      assertEquals(SubjectIdentityDigests.family("trust-a", "realm-a", identity), digest);
      verify(provider).verifyCurrentAccess(identity);
    }
  }

  @Test
  void rejectsWrongProviderScopeOrBroaderGroupBeforeCheckingBackendAccess() {
    var provider = mock(HBaseBackendIdentityProvider.class);
    var authorizer = new J50DeploymentBindingAuthorizer(provider);
    var wrongProvider = new AuthorizedBackendIdentity("provider-b", "service", "context",
        new AuthenticationScope("group-a", "profile-a"), Set.of("group-a"), 1);
    var wrongProfile = new AuthorizedBackendIdentity("provider-a", "service", "context",
        new AuthenticationScope("group-a", "profile-b"), Set.of("group-a"), 1);
    var wrongGroup = identity("group-b", Set.of("group-b"));
    var broadGroups = identity("group-a", Set.of("group-a", "group-b"));

    try (var scope = RequestScope.withoutDeadline()) {
      for (AuthorizedBackendIdentity rejected :
          List.of(wrongProvider, wrongProfile, wrongGroup, broadGroups)) {
        CompletionException failure = assertThrows(CompletionException.class,
            () -> authorizer.authorize(rejected, CONFIGURATION, scope).toCompletableFuture().join());
        assertEquals(SecurityException.class, failure.getCause().getClass());
      }
      verify(provider, never()).verifyCurrentAccess(any());
    }
  }

  @Test
  void propagatesJ50PermissionLossWithoutCreatingAnAuthorizedDigest() {
    var provider = mock(HBaseBackendIdentityProvider.class);
    var identity = identity("group-a", Set.of("group-a"));
    when(provider.verifyCurrentAccess(identity)).thenReturn(CompletableFuture.failedFuture(
        new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION)));
    var authorizer = new J50DeploymentBindingAuthorizer(provider);

    try (var scope = RequestScope.withoutDeadline()) {
      CompletionException failure = assertThrows(CompletionException.class,
          () -> authorizer.authorize(identity, CONFIGURATION, scope).toCompletableFuture().join());

      assertInstanceOf(BackendIdentityException.class, failure.getCause());
      verify(provider).verifyCurrentAccess(identity);
    }
  }

  private static DeploymentMemberConfiguration configuration() {
    return new DeploymentMemberConfiguration("trust-a", "group-a", 17, 2,
        "provider-a", "realm-a", "profile-a", digest(1), digest(2), Set.of("read"),
        List.of(URI.create("https://member.example:2379")), 60_000);
  }

  private static AuthorizedBackendIdentity identity(String group, Set<String> allowedGroups) {
    return new AuthorizedBackendIdentity("provider-a", "service", "context",
        new AuthenticationScope(group, "profile-a"), allowedGroups, 4);
  }

  private static ByteKey digest(int fill) {
    byte[] bytes = new byte[32];
    java.util.Arrays.fill(bytes, (byte) fill);
    return ByteKey.copyOf(bytes);
  }
}
