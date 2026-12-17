package io.etcdhbase.testkit.identity;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityBorrow;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.etcdhbase.spi.identity.BackendIdentityException.Reason;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class IdentityProviderTckTest {
  @Test
  void verifiesTheReusableIdentityProviderContract() throws Exception {
    var fixture = new TestFixture();

    IdentityProviderTck.verify(fixture, Duration.ofSeconds(5));

    assertTrue(fixture.pendingResourceClosed());
  }

  @Test
  void credentialFailuresDoNotDependOnPreviousNotificationCapacity() throws Exception {
    var fixture = new TestFixture();
    fixture.reserveCapacityAfterSuccessfulAuthentication = true;
    fixture.rejectFirstAuthenticationAfterRetirement = true;
    IdentityProviderTck.verify(fixture, Duration.ofSeconds(5));
  }

  @Test
  void rejectsProviderThatInvalidatesAnExistingIdentityOnFailedAuthentication() {
    var fixture = new TestFixture();
    fixture.invalidateExistingIdentityOnRejectedCredentials = true;
    assertThrows(BackendIdentityException.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(5)));
  }

  @Test
  void reportsCredentialCategoriesWithoutAccountDetails() {
    var fixture = new TestFixture();
    fixture.rejectWithWrongReason = true;

    AssertionError failure = assertThrows(AssertionError.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofMillis(500)));
    assertTrue(failure.getMessage().contains("expected=INVALID_CREDENTIALS actual=RESOURCE_LIMIT"));
    assertFalse(failure.getMessage().contains("alice"));
    assertFalse(failure.getMessage().contains("rejected-password"));
  }

  @Test
  void closesCreatedProviderWhenSecondCreationFails() {
    var fixture = new TestFixture();
    fixture.failCreationAt = 2;
    var failure = assertThrows(IllegalStateException.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertSame(fixture.creationFailure, failure);
    assertEquals(1, fixture.createdProviders.size());
    assertTrue(fixture.createdProviders.get(0).closed);
    assertTrue(fixture.createdProviders.get(0).drainCalls > 0);
  }

  @Test
  void cleanupFailureDoesNotHideBodyFailureOrSkipOtherProviders() {
    var fixture = new TestFixture();
    fixture.rejectWithWrongReason = true;
    fixture.failCloseAt = 1;
    var failure = assertThrows(AssertionError.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofMillis(100)));
    assertTrue(failure.getMessage().contains("expected=INVALID_CREDENTIALS"));
    assertEquals(3, fixture.createdProviders.size());
    for (var provider : fixture.createdProviders) {
      assertTrue(provider.closed);
      assertTrue(provider.drainCalls > 0);
    }
    assertEquals(1, failure.getSuppressed().length);
    assertSame(fixture.closeFailure, failure.getSuppressed()[0]);
  }

  @Test
  void drainTimeoutDoesNotHideBodyFailureOrSkipOtherProviders() {
    var fixture = new TestFixture();
    fixture.rejectWithWrongReason = true;
    fixture.hangDrainAt = 1;
    var failure = assertThrows(AssertionError.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofMillis(100)));
    assertTrue(failure.getMessage().contains("expected=INVALID_CREDENTIALS"));
    assertEquals(3, fixture.createdProviders.size());
    for (var provider : fixture.createdProviders) {
      assertTrue(provider.closed);
      assertTrue(provider.drainCalls > 0);
    }
    assertEquals(1, failure.getSuppressed().length);
    assertTrue(failure.getSuppressed()[0] instanceof java.util.concurrent.TimeoutException);
  }

  @Test
  void cleanupFailureFailsAnOtherwiseSuccessfulCase() {
    var fixture = new TestFixture();
    fixture.failCloseAt = 1;
    var failure = assertThrows(IllegalStateException.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertSame(fixture.closeFailure, failure);
    assertEquals(3, fixture.createdProviders.size());
    assertTrue(fixture.createdProviders.stream().allMatch(provider -> provider.closed));
  }

  @Test
  void repeatedCleanupExceptionDoesNotReplaceTheSameBodyFailure() {
    var fixture = new TestFixture();
    fixture.failCloseAt = 3;
    var failure = assertThrows(IllegalStateException.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertSame(fixture.closeFailure, failure);
    assertEquals(3, fixture.createdProviders.size());
    assertTrue(fixture.createdProviders.stream().allMatch(provider -> provider.closed));
    assertTrue(fixture.createdProviders.stream().allMatch(provider -> provider.drainCalls > 0));
  }

  @Test
  void capacityBodyFailureSurvivesCloseFailureAndStillDrains() {
    var fixture = new TestFixture();
    fixture.wrongCapacityAt = 4;
    fixture.failCloseAt = 4;
    var failure = assertThrows(AssertionError.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertTrue(failure.getMessage().contains("expected=RESOURCE_LIMIT"));
    assertSame(fixture.closeFailure, failure.getSuppressed()[0]);
    assertTrue(fixture.createdProviders.get(3).drainCalls > 0);
  }

  @Test
  void cancellationCloseFailureReleasesPendingResourceAndDrains() {
    var fixture = new TestFixture();
    fixture.failCloseAt = 5;
    var failure = assertThrows(IllegalStateException.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertSame(fixture.closeFailure, failure);
    assertTrue(fixture.pendingResourceClosed());
    assertTrue(fixture.createdProviders.get(4).drainCalls > 0);
  }

  @Test
  void pendingReleaseFailureDoesNotSkipProviderCleanup() {
    var fixture = new TestFixture();
    fixture.failCloseAt = 5;
    fixture.failPendingRelease = true;
    var failure = assertThrows(IllegalStateException.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertSame(fixture.closeFailure, failure);
    assertSame(fixture.releaseFailure, failure.getSuppressed()[0]);
    assertTrue(fixture.createdProviders.get(4).drainCalls > 0);
  }

  @Test
  void foreignBorrowWithHangingReleaseFailsWithinBudgetAndCleansProviders() {
    var fixture = new TestFixture();
    fixture.acceptForeignBorrow = true;
    try {
      var failure = assertThrows(AssertionError.class,
          () -> IdentityProviderTck.verify(fixture, Duration.ofMillis(100)));
      assertTrue(failure.getMessage().contains("provider accepted an identity reference"));
      assertTrue(failure.getSuppressed()[0] instanceof java.util.concurrent.TimeoutException);
      assertTrue(fixture.createdProviders.stream().allMatch(provider -> provider.closed));
      assertTrue(fixture.createdProviders.stream().allMatch(provider -> provider.drainCalls > 0));
    } finally {
      fixture.foreignRelease.complete(null);
    }
  }

  @Test
  void prematureRetirementAssertionSurvivesBorrowReleaseFailure() {
    var fixture = new TestFixture();
    fixture.failRetirementAndBorrowRelease = true;
    var failure = assertThrows(AssertionError.class,
        () -> IdentityProviderTck.verify(fixture, Duration.ofSeconds(1)));
    assertTrue(failure.getMessage().contains("retirement must wait"));
    assertSame(fixture.borrowReleaseFailure, failure.getSuppressed()[0]);
    assertTrue(fixture.createdProviders.get(3).closed);
    assertTrue(fixture.createdProviders.get(3).drainCalls > 0);
  }

  private static final class TestFixture implements IdentityProviderTck.Fixture {
    private final AuthenticationScope scope = new AuthenticationScope("group", "profile");
    private final AuthenticationScope otherScope = new AuthenticationScope("other", "profile");
    private final CountDownLatch pendingStarted = new CountDownLatch(1);
    private final AtomicBoolean pendingClosed = new AtomicBoolean();
    private final CopyOnWriteArrayList<char[]> providerSecrets = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<TestProvider> createdProviders = new CopyOnWriteArrayList<>();
    private final IllegalStateException creationFailure = new IllegalStateException("creation failed");
    private final IllegalStateException closeFailure = new IllegalStateException("close failed");
    private final IllegalStateException releaseFailure = new IllegalStateException("release failed");
    private final IllegalStateException borrowReleaseFailure = new IllegalStateException("borrow release failed");
    private volatile TestProvider pendingProvider;
    private boolean rejectWithWrongReason;
    private boolean invalidateExistingIdentityOnRejectedCredentials;
    private boolean reserveCapacityAfterSuccessfulAuthentication;
    private boolean rejectFirstAuthenticationAfterRetirement;
    private int creationAttempts;
    private int failCreationAt;
    private int failCloseAt;
    private int wrongCapacityAt;
    private boolean failPendingRelease;
    private boolean acceptForeignBorrow;
    private boolean failRetirementAndBorrowRelease;
    private final CompletableFuture<Void> foreignRelease = new CompletableFuture<>();
    private int hangDrainAt;

    @Override public String providerId() { return "tck"; }
    @Override public AuthenticationScope scope() { return scope; }
    @Override public AuthenticationScope otherScope() { return otherScope; }

    @Override
    public IdentityProviderTck.Account primaryAccount() {
      return account("alice", "alice-password");
    }

    @Override
    public IdentityProviderTck.Account secondAccount() {
      return account("bob", "bob-password");
    }

    @Override
    public IdentityProviderTck.Account thirdAccount() {
      return account("carol", "carol-password");
    }

    @Override
    public IdentityProviderTck.Account rejectedAccount() {
      return account("alice", "rejected-password");
    }

    @Override
    public IdentityProviderTck.Account deniedAccount() {
      return account("denied", "denied-password");
    }

    @Override
    public IdentityProviderTck.Account pendingAccount() {
      return account("pending", "pending-password");
    }

    private static IdentityProviderTck.Account account(String principal, String secret) {
      char[] secretCopy = secret.toCharArray();
      try {
        return new IdentityProviderTck.Account(principal, principal, secretCopy);
      } finally {
        Arrays.fill(secretCopy, '\0');
      }
    }

    @Override
    public BackendIdentityProvider createProvider(AuthenticationScope requestedScope) {
      int ordinal = ++creationAttempts;
      if (ordinal == failCreationAt) throw creationFailure;
      var provider = new TestProvider(this, requestedScope, ordinal);
      createdProviders.add(provider);
      return provider;
    }

    @Override
    public void awaitPendingResource() throws Exception {
      if (!pendingStarted.await(5, TimeUnit.SECONDS)) {
        throw new AssertionError("pending authentication did not reach its resource gate");
      }
    }

    @Override
    public void releasePendingResource() {
      TestProvider provider = pendingProvider;
      if (provider != null) provider.completePending();
      if (failPendingRelease) throw releaseFailure;
    }

    @Override
    public boolean pendingResourceClosed() {
      return pendingClosed.get();
    }

    @Override
    public boolean providerOwnedCredentialsCleared() {
      return providerSecrets.stream().allMatch(secret -> {
        for (char character : secret) {
          if (character != '\0') return false;
        }
        return true;
      });
    }

    private void markPending(TestProvider provider) {
      pendingProvider = provider;
      pendingStarted.countDown();
    }
  }

  private static final class TestProvider implements BackendIdentityProvider {
    private static final int MAXIMUM_IDENTITIES = 2;
    private final TestFixture fixture;
    private final AuthenticationScope scope;
    private final int ordinal;
    private final Map<String, IdentityEntry> identities = new HashMap<>();
    private final CompletableFuture<Void> drained = new CompletableFuture<>();
    private CompletableFuture<AuthorizedBackendIdentity> pending;
    private char[] pendingSecret;
    private boolean pendingWork;
    private boolean authenticated;
    private final Set<String> transientNegativeRejections = new java.util.HashSet<>();
    private boolean retirementNotificationPending;
    private boolean closed;
    private int drainCalls;

    TestProvider(TestFixture fixture, AuthenticationScope scope, int ordinal) {
      this.fixture = fixture;
      this.scope = scope;
      this.ordinal = ordinal;
    }

    @Override public String providerId() { return "tck"; }

    @Override
    public synchronized CompletionStage<AuthorizedBackendIdentity> authenticate(
        BackendCredentials credentials, AuthenticationScope requestedScope) {
      if (closed) return rejected(Reason.BACKEND_UNAVAILABLE);
      if (!scope.equals(requestedScope)) return rejected(Reason.INSUFFICIENT_PERMISSION);
      if (retirementNotificationPending) {
        retirementNotificationPending = false;
        return rejected(Reason.RESOURCE_LIMIT);
      }
      char[] secret;
      try {
        secret = credentials.copySecret();
      } catch (IllegalStateException failure) {
        return rejected(Reason.INVALID_CREDENTIALS);
      }
      fixture.providerSecrets.add(secret);
      if ("pending".equals(credentials.principal())) {
        pendingSecret = secret;
        pendingWork = true;
        pending = new CompletableFuture<>();
        pending.whenComplete((identity, failure) -> {
          if (pending.isCancelled()) closePendingSecret();
        });
        fixture.markPending(this);
        return pending;
      }
      if (!matches(credentials.principal(), secret)) {
        Arrays.fill(secret, '\0');
        if (fixture.invalidateExistingIdentityOnRejectedCredentials) identities.clear();
        return rejected(fixture.rejectWithWrongReason
            || fixture.reserveCapacityAfterSuccessfulAuthentication && authenticated
                && transientNegativeRejections.add("invalid")
                ? Reason.RESOURCE_LIMIT : Reason.INVALID_CREDENTIALS);
      }
      Arrays.fill(secret, '\0');
      if ("denied".equals(credentials.principal())) {
        return rejected(fixture.reserveCapacityAfterSuccessfulAuthentication && authenticated
            && transientNegativeRejections.add("denied")
                ? Reason.RESOURCE_LIMIT : Reason.INSUFFICIENT_PERMISSION);
      }
      if (identities.size() >= MAXIMUM_IDENTITIES) {
        return rejected(ordinal == fixture.wrongCapacityAt
            ? Reason.INVALID_CREDENTIALS : Reason.RESOURCE_LIMIT);
      }
      AuthorizedBackendIdentity identity = issue(credentials.principal());
      authenticated = true;
      return CompletableFuture.completedFuture(identity);
    }

    private boolean matches(String principal, char[] secret) {
      char[] expected = switch (principal) {
        case "alice" -> "alice-password".toCharArray();
        case "bob" -> "bob-password".toCharArray();
        case "carol" -> "carol-password".toCharArray();
        case "denied" -> "denied-password".toCharArray();
        default -> new char[0];
      };
      try {
        return Arrays.equals(expected, secret);
      } finally {
        Arrays.fill(expected, '\0');
      }
    }

    private AuthorizedBackendIdentity issue(String principal) {
      AuthorizedBackendIdentity identity = new AuthorizedBackendIdentity(
          providerId(), principal, UUID.randomUUID().toString(), scope,
          Set.of(scope.tableGroupId()), 1);
      identities.put(identity.contextRef(), new IdentityEntry(identity));
      return identity;
    }

    private synchronized void completePending() {
      if (pending == null) return;
      if (pendingSecret != null) {
        Arrays.fill(pendingSecret, '\0');
        pendingSecret = null;
      }
      pendingWork = false;
      fixture.pendingClosed.set(true);
      if (!pending.isCancelled()) pending.completeExceptionally(
          new BackendIdentityException(Reason.CANCELLED));
      completeDrainIfReady();
    }

    private synchronized void closePendingSecret() {
      if (pendingSecret != null) {
        Arrays.fill(pendingSecret, '\0');
        pendingSecret = null;
      }
    }

    @Override
    public synchronized BackendIdentityBorrow borrow(AuthorizedBackendIdentity identity)
        throws BackendIdentityException {
      IdentityEntry entry = identities.get(identity.contextRef());
      if (entry == null && ordinal == 2 && fixture.acceptForeignBorrow) {
        return new BackendIdentityBorrow() {
          @Override public AuthorizedBackendIdentity identity() { return identity; }
          @Override public CompletionStage<Void> release() { return fixture.foreignRelease; }
        };
      }
      if (closed || entry == null || entry.identity != identity || entry.retiring) {
        throw new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION);
      }
      entry.borrowers++;
      return new TestBorrow(entry, identity);
    }

    @Override
    public synchronized CompletionStage<Void> retire(AuthorizedBackendIdentity identity) {
      IdentityEntry entry = identities.get(identity.contextRef());
      if (entry == null || entry.identity != identity) {
        return rejectedVoid(Reason.INSUFFICIENT_PERMISSION);
      }
      entry.retiring = true;
      if (fixture.rejectFirstAuthenticationAfterRetirement) retirementNotificationPending = true;
      if (entry.borrowers == 0) remove(entry);
      if (ordinal == 4 && fixture.failRetirementAndBorrowRelease && entry.borrowers > 0) {
        return CompletableFuture.completedFuture(null);
      }
      return entry.retired;
    }

    @Override
    public synchronized CompletionStage<Void> verifyCurrentAccess(
        AuthorizedBackendIdentity identity) {
      IdentityEntry entry = identities.get(identity.contextRef());
      if (entry == null || entry.identity != identity || entry.retiring) {
        return rejectedVoid(Reason.INSUFFICIENT_PERMISSION);
      }
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public synchronized CompletionStage<Void> drained() {
      drainCalls++;
      completeDrainIfReady();
      return ordinal == fixture.hangDrainAt ? new CompletableFuture<>() : drained;
    }

    @Override
    public synchronized void close() {
      closed = true;
      for (IdentityEntry entry : identities.values().toArray(IdentityEntry[]::new)) {
        entry.retiring = true;
        if (entry.borrowers == 0) remove(entry);
      }
      if (pending != null && !pending.isDone()) {
        pending.completeExceptionally(new BackendIdentityException(Reason.CANCELLED));
      }
      completeDrainIfReady();
      if (ordinal == fixture.failCloseAt) throw fixture.closeFailure;
    }

    private synchronized void release(IdentityEntry entry) {
      entry.borrowers--;
      if (entry.retiring && entry.borrowers == 0) remove(entry);
    }

    private void remove(IdentityEntry entry) {
      identities.remove(entry.identity.contextRef(), entry);
      entry.retired.complete(null);
      completeDrainIfReady();
    }

    private void completeDrainIfReady() {
      if (identities.isEmpty() && !pendingWork) drained.complete(null);
    }

    private static <T> CompletionStage<T> rejected(Reason reason) {
      return CompletableFuture.failedFuture(new BackendIdentityException(reason));
    }

    private static CompletionStage<Void> rejectedVoid(Reason reason) {
      return CompletableFuture.failedFuture(new BackendIdentityException(reason));
    }

    private static final class IdentityEntry {
      private final AuthorizedBackendIdentity identity;
      private final CompletableFuture<Void> retired = new CompletableFuture<>();
      private int borrowers;
      private boolean retiring;

      private IdentityEntry(AuthorizedBackendIdentity identity) {
        this.identity = identity;
      }
    }

    private final class TestBorrow implements BackendIdentityBorrow {
      private final IdentityEntry entry;
      private final AuthorizedBackendIdentity identity;
      private final AtomicBoolean released = new AtomicBoolean();

      private TestBorrow(IdentityEntry entry, AuthorizedBackendIdentity identity) {
        this.entry = entry;
        this.identity = identity;
      }

      @Override public AuthorizedBackendIdentity identity() { return identity; }

      @Override
      public CompletionStage<Void> release() {
        if (released.compareAndSet(false, true)) TestProvider.this.release(entry);
        if (ordinal == 4 && fixture.failRetirementAndBorrowRelease) {
          return CompletableFuture.failedFuture(fixture.borrowReleaseFailure);
        }
        return CompletableFuture.completedFuture(null);
      }
    }
  }
}
