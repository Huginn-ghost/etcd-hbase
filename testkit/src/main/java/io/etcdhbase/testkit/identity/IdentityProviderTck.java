package io.etcdhbase.testkit.identity;

import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityBorrow;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.etcdhbase.spi.identity.BackendIdentityException.Reason;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/** Executable, JDK-only behavioral contract for backend identity provider implementations. */
public final class IdentityProviderTck {
  private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

  private IdentityProviderTck() {}

  /** Creates providers through the supported path, configured with exactly two retained identity slots. */
  public interface Fixture {
    String providerId();

    AuthenticationScope scope();

    AuthenticationScope otherScope();

    Account primaryAccount();

    Account secondAccount();

    Account thirdAccount();

    Account rejectedAccount();

    Account deniedAccount();

    Account pendingAccount();

    BackendIdentityProvider createProvider(AuthenticationScope scope);

    /** Blocks until pending-account authentication has opened its late provider-owned resource. */
    void awaitPendingResource() throws Exception;

    /** Allows pending authentication to finish after its caller has cancelled. */
    void releasePendingResource();

    /** True after the resource opened by the pending attempt has been closed. */
    boolean pendingResourceClosed();

    /** True after the provider has cleared copies of caller-owned credential material. */
    boolean providerOwnedCredentialsCleared();
  }

  /** A test account with a secret that remains mutable and is erased when the fixture closes it. */
  public static final class Account implements AutoCloseable {
    private final String principal;
    private final String expectedSubject;
    private final char[] secret;

    public Account(String principal, String expectedSubject, char[] secret) {
      this.principal = requireText(principal, "principal");
      this.expectedSubject = requireText(expectedSubject, "expectedSubject");
      this.secret = Objects.requireNonNull(secret, "secret").clone();
    }

    public String principal() {
      return principal;
    }

    public String expectedSubject() {
      return expectedSubject;
    }

    public BackendCredentials credentials() {
      return new BackendCredentials(principal, secret);
    }

    @Override
    public void close() {
      Arrays.fill(secret, '\0');
    }
  }

  /** Runs all provider-neutral identity, ownership, isolation, and lifecycle checks. */
  public static void verify(Fixture fixture) throws Exception {
    verify(fixture, DEFAULT_TIMEOUT);
  }

  /** Runs the contract with a caller-selected bound for asynchronous provider operations. */
  public static void verify(Fixture fixture, Duration timeout) throws Exception {
    Objects.requireNonNull(fixture, "fixture");
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException("timeout must be positive");
    }
    if (fixture.providerId() == null || fixture.providerId().isBlank()) {
      throw new AssertionError("provider ID must be present");
    }
    verifyCredentialValueSemantics();
    verifyIdentityAndIsolation(fixture, timeout);
    verifyCapacityAndRetirement(fixture, timeout);
    verifyCancellationAndLateResourceCleanup(fixture, timeout);
    verifyProviderClose(fixture, timeout);
    check(fixture.providerOwnedCredentialsCleared(),
        "provider-owned credential copies must be cleared after lifecycle cleanup");
  }

  private static void verifyCredentialValueSemantics() {
    char[] supplied = {'t', 'c', 'k'};
    BackendCredentials credentials = new BackendCredentials("tck-user", supplied);
    try (credentials) {
      Arrays.fill(supplied, '\0');
      char[] copy = credentials.copySecret();
      try {
        check(Arrays.equals(copy, new char[] {'t', 'c', 'k'}),
            "credentials must copy the caller's secret array");
      } finally {
        Arrays.fill(copy, '\0');
      }
      check(!credentials.toString().contains("tck-user"),
          "credential diagnostics must redact the principal");
    }
    check(supplied[0] == '\0', "the caller retains ownership of its original array");
    check(credentials.isClosed(), "the credential owner must be able to clear its secret");
    try {
      credentials.copySecret();
      throw new AssertionError("closed credentials must not expose another secret copy");
    } catch (IllegalStateException expected) {
      // Expected: close revokes future reads of the owned secret.
    }
  }

  private static void verifyIdentityAndIsolation(Fixture fixture, Duration timeout)
      throws Exception {
    AuthenticationScope scope = Objects.requireNonNull(fixture.scope(), "scope");
    var providers = new ProviderResources(timeout);
    Throwable primaryFailure = null;
    try {
      BackendIdentityProvider primary = providers.add(fixture.createProvider(scope));
      BackendIdentityProvider replica = providers.add(fixture.createProvider(scope));
      BackendIdentityProvider isolated = providers.add(fixture.createProvider(fixture.otherScope()));
      verifyIdentityAndIsolation(fixture, timeout, scope, primary, replica, isolated);
    } catch (Exception | Error failure) {
      primaryFailure = failure;
      throw failure;
    } finally {
      providers.close(primaryFailure);
    }
  }

  private static void verifyIdentityAndIsolation(Fixture fixture, Duration timeout,
      AuthenticationScope scope, BackendIdentityProvider primary, BackendIdentityProvider replica,
      BackendIdentityProvider isolated) throws Exception {
    try (Account firstAccount = fixture.primaryAccount();
         Account secondAccount = fixture.secondAccount();
         Account rejectedAccount = fixture.rejectedAccount();
         Account deniedAccount = fixture.deniedAccount();
         BackendCredentials firstCredentials = firstAccount.credentials()) {
      char[] observedSecret = firstCredentials.copySecret();
      check(Arrays.equals(firstAccount.secret, observedSecret), "credentials must own a copy");
      Arrays.fill(observedSecret, '\0');
      AuthorizedBackendIdentity first = await(
          primary.authenticate(firstCredentials, scope), timeout);
      check(!firstCredentials.isClosed(),
          "the provider must leave caller-owned credentials open until the caller closes them");
      verifyIdentity(first, firstAccount, fixture.providerId(), scope);
      AuthorizedBackendIdentity replicaIdentity =
          authenticate(replica, firstAccount, scope, timeout);
      verifyIdentity(replicaIdentity, firstAccount, fixture.providerId(), scope);
      verifyProviderLocalReferences(primary, replica, first, replicaIdentity, timeout);
      verifyScopeIsolation(fixture, primary, isolated, firstCredentials, scope, timeout);

      AuthorizedBackendIdentity second = authenticate(primary, secondAccount, scope, timeout);
      check(fixture.providerOwnedCredentialsCleared(),
          "provider-owned credential copies must be cleared after authentication");
      check(!first.subject().equals(second.subject()),
          "different backend accounts must produce different identities");
      check(!first.contextRef().equals(second.contextRef()),
          "different accounts must not share a provider context reference");
      await(primary.retire(second), timeout);
      // A completed result or retirement need not release an outstanding notification slot.
      // Retry only transient capacity rejections while keeping the original identity active.
      verifyRejectedCredentials(primary, rejectedAccount, deniedAccount, scope, timeout);
      await(replica.retire(replicaIdentity), timeout);
      await(primary.verifyCurrentAccess(first), timeout);
      BackendIdentityBorrow stillActive = primary.borrow(first);
      withBorrow(stillActive, timeout, 1, () -> {
        await(stillActive.release(), timeout);
        return null;
      });
      isolated.close();
      await(isolated.drained(), timeout);
      await(primary.retire(first), timeout);
    }
  }

  private static void verifyProviderLocalReferences(BackendIdentityProvider primary,
      BackendIdentityProvider replica, AuthorizedBackendIdentity first,
      AuthorizedBackendIdentity replicaIdentity, Duration timeout) {
    expectBorrowFailure(replica, first, Reason.INSUFFICIENT_PERMISSION, timeout);
    expectBorrowFailure(replica, copyIdentity(replicaIdentity, first.contextRef()),
        Reason.INSUFFICIENT_PERMISSION, timeout);
    expectForgedIdentityRejected(primary, first, Reason.INSUFFICIENT_PERMISSION, timeout);
  }

  private static void verifyScopeIsolation(Fixture fixture, BackendIdentityProvider primary,
      BackendIdentityProvider isolated, BackendCredentials credentials, AuthenticationScope scope,
      Duration timeout) {
    expectReason(primary.authenticate(credentials, fixture.otherScope()), Reason.INSUFFICIENT_PERMISSION, timeout);
    expectReason(isolated.authenticate(credentials, scope), Reason.INSUFFICIENT_PERMISSION, timeout);
  }

  private static void verifyRejectedCredentials(BackendIdentityProvider provider, Account rejected,
      Account denied, AuthenticationScope scope, Duration timeout) throws Exception {
    expectCredentialFailure(provider, rejected, scope, Reason.INVALID_CREDENTIALS, timeout);
    expectCredentialFailure(provider, denied, scope, Reason.INSUFFICIENT_PERMISSION, timeout);
  }

  /** Owns every provider as soon as creation succeeds, including partial fixture assembly. */
  private static final class ProviderResources {
    private final Duration timeout;
    private final ArrayList<BackendIdentityProvider> providers = new ArrayList<>();

    private ProviderResources(Duration timeout) { this.timeout = timeout; }

    private BackendIdentityProvider add(BackendIdentityProvider provider) {
      providers.add(Objects.requireNonNull(provider, "fixture returned a null provider"));
      return provider;
    }

    private void close(Throwable primaryFailure) throws Exception {
      Throwable failure = null;
      boolean interrupted = false;
      var drains = new ArrayList<CompletionStage<Void>>();
      for (var provider : providers) {
        try { provider.close(); }
        catch (Throwable closeFailure) {
          if (closeFailure instanceof InterruptedException) interrupted = true;
          failure = append(failure, closeFailure, primaryFailure);
        }
        try { drains.add(Objects.requireNonNull(provider.drained(), "provider returned a null drain")); }
        catch (Throwable drainFailure) {
          if (drainFailure instanceof InterruptedException) interrupted = true;
          failure = append(failure, drainFailure, primaryFailure);
        }
      }
      for (var drain : drains) {
        try { await(drain, timeout); }
        catch (Throwable drainFailure) {
          if (drainFailure instanceof InterruptedException) interrupted = true;
          failure = append(failure, drainFailure, primaryFailure);
        }
      }
      if (interrupted) Thread.currentThread().interrupt();
      if (primaryFailure != null) {
        if (failure != null) primaryFailure.addSuppressed(failure);
        return;
      }
      if (failure instanceof Exception exception) throw exception;
      if (failure instanceof Error error) throw error;
      if (failure != null) throw new AssertionError("provider cleanup failed", failure);
    }

    private static Throwable append(Throwable primary, Throwable additional, Throwable bodyFailure) {
      if (additional == bodyFailure) return primary;
      if (primary == null) return additional;
      if (primary != additional) primary.addSuppressed(additional);
      return primary;
    }
  }

  private static void verifyCapacityAndRetirement(Fixture fixture, Duration timeout)
      throws Exception {
    AuthenticationScope scope = fixture.scope();
    withProvider(fixture, scope, timeout, provider -> {
      try (Account firstAccount = fixture.primaryAccount();
           Account secondAccount = fixture.secondAccount();
           Account thirdAccount = fixture.thirdAccount()) {
        AuthorizedBackendIdentity first = authenticate(provider, firstAccount, scope, timeout);
        AuthorizedBackendIdentity second = authenticate(provider, secondAccount, scope, timeout);
        expectCredentialFailure(provider, thirdAccount, scope, Reason.RESOURCE_LIMIT, timeout);

        BackendIdentityBorrow borrow = provider.borrow(first);
        withBorrow(borrow, timeout, 1, () -> {
          CompletionStage<Void> retirement = provider.retire(first);
          check(!retirement.toCompletableFuture().isDone(),
              "retirement must wait for an outstanding identity borrow");
          expectBorrowFailure(provider, first, Reason.INSUFFICIENT_PERMISSION, timeout);
          await(borrow.release(), timeout);
          await(borrow.release(), timeout);
          await(retirement, timeout);
          expectReason(provider.verifyCurrentAccess(first),
              Reason.INSUFFICIENT_PERMISSION, timeout);
          await(provider.verifyCurrentAccess(second), timeout);
          return null;
        });

        AuthorizedBackendIdentity third = authenticateAfterRetirement(provider, thirdAccount, scope, timeout);
        expectBorrowFailure(provider, first, Reason.INSUFFICIENT_PERMISSION, timeout);
        expectReason(provider.verifyCurrentAccess(first), Reason.INSUFFICIENT_PERMISSION, timeout);
        check(!third.contextRef().equals(second.contextRef()),
            "separate active accounts must not share a provider context reference");
        await(provider.retire(second), timeout);
        await(provider.retire(third), timeout);
        await(provider.drained(), timeout);
      }
    });
  }

  private static void verifyCancellationAndLateResourceCleanup(Fixture fixture, Duration timeout)
      throws Exception {
    withProvider(fixture, fixture.scope(), timeout, provider -> {
      Throwable primaryFailure = null;
      try (Account pendingAccount = fixture.pendingAccount();
           BackendCredentials credentials = pendingAccount.credentials()) {
        var pending = provider.authenticate(credentials, fixture.scope()).toCompletableFuture();
        fixture.awaitPendingResource();
        check(pending.cancel(true), "pending authentication must accept cancellation");
        provider.close();
        fixture.releasePendingResource();
        await(provider.drained(), timeout);
        check(pending.isCancelled(), "cancelled authentication must not publish an identity");
        check(fixture.pendingResourceClosed(),
            "a resource arriving after cancellation must be closed before drain completes");
        expectReason(provider.authenticate(credentials, fixture.scope()),
            Reason.BACKEND_UNAVAILABLE, timeout);
      } catch (Exception | Error failure) {
        primaryFailure = failure;
        throw failure;
      } finally {
        try {
          fixture.releasePendingResource();
        } catch (RuntimeException | Error releaseFailure) {
          if (primaryFailure == null) throw releaseFailure;
          if (primaryFailure != releaseFailure) primaryFailure.addSuppressed(releaseFailure);
        }
      }
    });
  }

  private static void verifyProviderClose(Fixture fixture, Duration timeout) throws Exception {
    withProvider(fixture, fixture.scope(), timeout,
        provider -> verifyClosedProviderWithBorrow(provider, fixture, timeout));
  }

  @FunctionalInterface
  private interface ProviderScenario {
    void run(BackendIdentityProvider provider) throws Exception;
  }

  private static void withProvider(Fixture fixture, AuthenticationScope scope, Duration timeout,
      ProviderScenario scenario) throws Exception {
    var providers = new ProviderResources(timeout);
    Throwable primaryFailure = null;
    try {
      scenario.run(providers.add(fixture.createProvider(scope)));
    } catch (Exception | Error failure) {
      primaryFailure = failure;
      throw failure;
    } finally {
      providers.close(primaryFailure);
    }
  }

  private static void verifyClosedProviderWithBorrow(BackendIdentityProvider provider,
      Fixture fixture, Duration timeout) throws Exception {
    try (Account account = fixture.primaryAccount()) {
      AuthorizedBackendIdentity identity =
          authenticate(provider, account, fixture.scope(), timeout);
      BackendIdentityBorrow borrow = provider.borrow(identity);
      CompletionStage<Void> retirement = withBorrow(borrow, timeout, 2, () -> {
        CompletionStage<Void> pendingRetirement = provider.retire(identity);
        provider.close();
        provider.close();
        check(!pendingRetirement.toCompletableFuture().isDone(),
            "provider close must retain identities until outstanding borrows are released");
        expectClosedProviderRejectsAuthentication(provider, account, fixture.scope(), timeout);
        return pendingRetirement;
      });
      await(retirement, timeout);
      await(provider.drained(), timeout);
    }
  }

  @FunctionalInterface
  private interface BorrowScenario<T> {
    T run() throws Exception;
  }

  private static <T> T withBorrow(BackendIdentityBorrow borrow, Duration timeout,
      int cleanupReleases, BorrowScenario<T> scenario) throws Exception {
    Throwable primary = null;
    try {
      return scenario.run();
    } catch (Exception | Error failure) {
      primary = failure;
      throw failure;
    } finally {
      Throwable cleanup = null;
      for (int i = 0; i < cleanupReleases; i++) {
        try {
          await(borrow.release(), timeout);
        } catch (Throwable failure) {
          if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
          cleanup = ProviderResources.append(cleanup, failure, primary);
        }
      }
      if (cleanup != null) {
        if (primary != null) primary.addSuppressed(cleanup);
        else if (cleanup instanceof Exception exception) throw exception;
        else if (cleanup instanceof Error error) throw error;
        else throw new AssertionError("borrow cleanup failed", cleanup);
      }
    }
  }

  private static void expectClosedProviderRejectsAuthentication(BackendIdentityProvider provider,
      Account account, AuthenticationScope scope, Duration timeout) {
    try (BackendCredentials credentials = account.credentials()) {
      expectReason(provider.authenticate(credentials, scope), Reason.BACKEND_UNAVAILABLE, timeout);
    }
  }

  private static AuthorizedBackendIdentity authenticate(BackendIdentityProvider provider,
      Account account, AuthenticationScope scope, Duration timeout) throws Exception {
    try (BackendCredentials credentials = account.credentials()) {
      return await(provider.authenticate(credentials, scope), timeout);
    }
  }

  private static void expectCredentialFailure(BackendIdentityProvider provider, Account account,
      AuthenticationScope scope, Reason reason, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    try (BackendCredentials credentials = account.credentials()) {
      while (true) {
        long remaining = deadline - System.nanoTime();
        if (remaining < TimeUnit.MILLISECONDS.toNanos(1)) {
          throw new AssertionError("provider returned the wrong credential error category: expected="
              + reason.name() + " actual=RESOURCE_LIMIT");
        }
        Throwable failure = failure(provider.authenticate(credentials, scope), Duration.ofNanos(remaining));
        String diagnostic = failure.getMessage();
        check(diagnostic == null || !diagnostic.contains(account.principal()),
            "provider error diagnostics must not expose credential principals");
        check(diagnostic == null || !containsCharacters(diagnostic, account.secret),
            "provider error diagnostics must not expose credential secrets");
        String actualReason = failure instanceof BackendIdentityException identityFailure
            ? identityFailure.reason().name() : "NON_IDENTITY_FAILURE";
        if (reason != Reason.RESOURCE_LIMIT && failure instanceof BackendIdentityException identityFailure
            && identityFailure.reason() == Reason.RESOURCE_LIMIT) {
          TimeUnit.NANOSECONDS.sleep(Math.min(Math.max(0, deadline - System.nanoTime()),
              TimeUnit.MILLISECONDS.toNanos(5)));
          continue;
        }
        check(failure instanceof BackendIdentityException identityFailure
                && identityFailure.reason() == reason,
            "provider returned the wrong credential error category: expected=" + reason.name()
                + " actual=" + actualReason);
        return;
      }
    }
  }

  private static AuthorizedBackendIdentity authenticateAfterRetirement(BackendIdentityProvider provider,
      Account account, AuthenticationScope scope, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (true) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) throw new AssertionError("retired identity capacity did not become available");
      try {
        return authenticate(provider, account, scope, Duration.ofNanos(remaining));
      } catch (BackendIdentityException failure) {
        if (failure.reason() != Reason.RESOURCE_LIMIT) throw failure;
        TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(5)));
      }
    }
  }

  private static void verifyIdentity(AuthorizedBackendIdentity identity, Account account,
      String providerId, AuthenticationScope scope) {
    check(identity != null, "authentication must return an identity");
    check(providerId.equals(identity.providerId()), "identity provider ID must match selection");
    check(account.expectedSubject().equals(identity.subject()),
        "identity subject must be the backend-attested account");
    check(!identity.contextRef().contains(account.principal()),
        "opaque identity references must not contain credential principals");
    check(!containsCharacters(identity.contextRef(), account.secret),
        "opaque identity references must not contain credential secrets");
    check(scope.equals(identity.scope()), "identity must retain the requested scope");
    check(identity.allowedTableGroupIds().contains(scope.tableGroupId()),
        "identity must authorize its requested table group");
    if (identity.hasKnownCredentialGeneration()) {
      check(identity.credentialGeneration() >= 0,
          "known credential generations must not be negative");
    }
  }

  private static void expectForgedIdentityRejected(BackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, Reason expected, Duration timeout) {
    AuthorizedBackendIdentity forged = copyIdentity(identity, identity.contextRef());
    expectBorrowFailure(provider, forged, expected, timeout);
    expectReason(provider.retire(forged), expected, timeout);
  }

  private static AuthorizedBackendIdentity copyIdentity(AuthorizedBackendIdentity identity,
      String contextRef) {
    return identity.hasKnownCredentialGeneration()
        ? new AuthorizedBackendIdentity(identity.providerId(), identity.subject(),
            contextRef, identity.scope(), identity.allowedTableGroupIds(),
            identity.credentialGeneration())
        : AuthorizedBackendIdentity.withUnknownCredentialGeneration(identity.providerId(),
            identity.subject(), contextRef, identity.scope(),
            identity.allowedTableGroupIds());
  }

  private static void expectBorrowFailure(BackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, Reason expected, Duration timeout) {
    BackendIdentityBorrow borrow;
    try {
      borrow = provider.borrow(identity);
    } catch (BackendIdentityException failure) {
      check(failure.reason() == expected, "provider returned the wrong identity error category");
      return;
    }
    var failure = new AssertionError("provider accepted an identity reference it does not own");
    try {
      await(borrow.release(), timeout);
    } catch (Throwable cleanupFailure) {
      if (cleanupFailure instanceof InterruptedException) Thread.currentThread().interrupt();
      if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
    }
    throw failure;
  }

  private static void expectReason(CompletionStage<?> stage, Reason expected, Duration timeout) {
    Throwable failure = failure(stage, timeout);
    if (!(failure instanceof BackendIdentityException identityFailure)
        || identityFailure.reason() != expected) {
      throw new AssertionError("expected provider error category " + expected, failure);
    }
  }

  private static Throwable failure(CompletionStage<?> stage, Duration timeout) {
    try {
      await(stage, timeout);
    } catch (Exception failure) {
      Throwable cause = failure;
      while ((cause instanceof CompletionException || cause instanceof ExecutionException)
          && cause.getCause() != null) {
        cause = cause.getCause();
      }
      return cause;
    }
    throw new AssertionError("provider operation unexpectedly succeeded");
  }

  private static <T> T await(CompletionStage<T> stage, Duration timeout) throws Exception {
    Objects.requireNonNull(stage, "provider returned a null completion stage");
    try {
      return stage.toCompletableFuture().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (ExecutionException failure) {
      Throwable cause = failure.getCause();
      if (cause instanceof Exception exception) throw exception;
      if (cause instanceof Error error) throw error;
      throw failure;
    } catch (CancellationException cancelled) {
      throw cancelled;
    }
  }

  private static void check(boolean condition, String message) {
    if (!condition) throw new AssertionError(message);
  }

  private static String requireText(String value, String name) {
    if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is required");
    return value;
  }

  private static boolean containsCharacters(String text, char[] sought) {
    if (sought.length == 0 || sought.length > text.length()) return false;
    for (int start = 0; start <= text.length() - sought.length; start++) {
      int matched = 0;
      while (matched < sought.length && text.charAt(start + matched) == sought[matched]) {
        matched++;
      }
      if (matched == sought.length) return true;
    }
    return false;
  }
}
