package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.auth.AuthDeploymentRecoveryWorker;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.server.auth.CredentialKeyProvider;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.config.M3RuntimeConfiguration.MemberAdvertisement;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class M3RuntimeGroupsTest {
  @Test
  void rejectedProviderDrainDoesNotBlockClosingExistingGroupResources() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var existing = org.mockito.Mockito.mock(io.etcdhbase.spi.identity.BackendIdentityProvider.class);
    var closed = new CountDownLatch(1);
    org.mockito.Mockito.doAnswer(call -> { closed.countDown(); return null; }).when(existing).close();
    org.mockito.Mockito.when(existing.drained()).thenReturn(CompletableFuture.completedFuture(null));
    setProvider(resources, "backendProvider", existing);
    var rejectedDrain = new CompletableFuture<Void>();
    var cleanup = M3RuntimeGroups.closeAfterRejectedProvider(rejectedDrain, resources,
        CompletableFuture.completedFuture(null));
    assertTrue(closed.await(2, TimeUnit.SECONDS));
    assertFalse(cleanup.isDone(), "overall cleanup still waits for rejected provider drain");
    rejectedDrain.complete(null);
    cleanup.get(2, TimeUnit.SECONDS);
  }

  @Test
  void groupCleanupWaitsForBothProviderDrains() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var background = org.mockito.Mockito.mock(io.etcdhbase.spi.identity.BackendIdentityProvider.class);
    var control = org.mockito.Mockito.mock(io.etcdhbase.spi.identity.BackendIdentityProvider.class);
    var backgroundDrain = new CompletableFuture<Void>();
    var controlDrain = new CompletableFuture<Void>();
    var closed = new CountDownLatch(2);
    for (var provider : List.of(background, control)) {
      org.mockito.Mockito.doAnswer(call -> { closed.countDown(); return null; }).when(provider).close();
    }
    org.mockito.Mockito.when(background.drained()).thenReturn(backgroundDrain);
    org.mockito.Mockito.when(control.drained()).thenReturn(controlDrain);
    setProvider(resources, "backendProvider", background);
    setProvider(resources, "authControlProvider", control);
    var cleanup = M3RuntimeGroups.closeAfter(CompletableFuture.completedFuture(null), resources,
        CompletableFuture.completedFuture(null));
    assertTrue(closed.await(2, TimeUnit.SECONDS));
    assertFalse(cleanup.isDone());
    backgroundDrain.complete(null);
    assertFalse(cleanup.isDone());
    controlDrain.complete(null);
    cleanup.get(2, TimeUnit.SECONDS);
  }

  @Test
  void groupCleanupReportsProviderDrainFailure() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var provider = org.mockito.Mockito.mock(io.etcdhbase.spi.identity.BackendIdentityProvider.class);
    var background = org.mockito.Mockito.mock(io.etcdhbase.spi.identity.BackendIdentityProvider.class);
    var drain = new CompletableFuture<Void>();
    var backgroundDrain = new CompletableFuture<Void>();
    org.mockito.Mockito.when(provider.drained()).thenReturn(drain);
    org.mockito.Mockito.when(background.drained()).thenReturn(backgroundDrain);
    setProvider(resources, "authControlProvider", provider);
    setProvider(resources, "backendProvider", background);
    var cleanup = M3RuntimeGroups.closeAfter(CompletableFuture.completedFuture(null), resources,
        CompletableFuture.completedFuture(null));
    drain.completeExceptionally(new IllegalStateException("provider drain failed"));
    assertFalse(cleanup.isDone(), "one failure must not skip the other provider drain");
    backgroundDrain.complete(null);
    var failure = assertThrows(ExecutionException.class, () -> cleanup.get(2, TimeUnit.SECONDS));
    assertTrue(failure.getCause().getMessage().contains("provider drain failed"));
  }

  private static void setProvider(M3RuntimeGroups.GroupResources resources, String field,
      io.etcdhbase.spi.identity.BackendIdentityProvider provider) throws Exception {
    var slot = M3RuntimeGroups.GroupResources.class.getDeclaredField(field);
    slot.setAccessible(true);
    slot.set(resources, provider);
  }

  @Test
  void runtimeStartupListenerStopsAdmissionOnFailure() {
    var lifecycle = new RuntimeLifecycle(java.util.Set.of("group"));
    lifecycle.authenticationReady("group");
    lifecycle.beginRecovery();

    var listener = RuntimeServer.startupListener(List.of(), lifecycle, (group, snapshot) -> {});
    var requestsDrained = listener.startupFailed(new IllegalStateException("startup failed"),
        RuntimeShutdownDeadline.afterMillis(1_000));

    assertEquals(RuntimeLifecycle.Phase.DRAINING, lifecycle.snapshot().phase());
    assertTrue(requestsDrained.toCompletableFuture().isDone());
  }

  @Test
  void startupRollbackSharesItsDeadlineAndStopsOwnersRegisteredBeforeAndAfterExpiry() {
    var observedDeadline = new AtomicReference<RuntimeShutdownDeadline>();
    var listener = new M3RuntimeGroups.StartupListener() {
      @Override public void servicesReady(String group, M3TableGroupRuntime runtime,
          RuntimeLifecycle.RuntimeHealthSource healthSource) { }
      @Override public void groupReady(String group, M3TableGroupRuntime runtime) { }
      @Override public CompletableFuture<Void> startupFailed(Throwable failure,
          RuntimeShutdownDeadline deadline) {
        observedDeadline.set(deadline);
        return CompletableFuture.completedFuture(null);
      }
    };
    var rollback = new M3RuntimeGroups.StartupRollback(listener, 1_000);
    var primary = new IllegalStateException("startup failed");
    var initialStops = new AtomicInteger();
    rollback.registerOwnerDeadlineStop(initialStops::incrementAndGet);

    var requestDrain = rollback.begin(primary);
    assertSame(observedDeadline.get(), rollback.deadline());
    assertSame(requestDrain, rollback.begin(new IllegalStateException("secondary failure")));

    rollback.stopOwnerRenewalsAfterShutdownDeadline(primary);
    assertEquals(1, initialStops.get());
    var lateStopFailure = new IllegalStateException("late owner stop failed");
    rollback.registerOwnerDeadlineStop(() -> { throw lateStopFailure; });
    rollback.stopOwnerRenewalsAfterShutdownDeadline(primary);

    assertEquals(1, initialStops.get(), "an owner stop callback must run only once");
    assertSame(lateStopFailure, primary.getSuppressed()[0]);
  }

  @Test
  void shutdownDeadlineStopsOwnerRenewalsWhenDrainWaitTimesOut() throws Exception {
    var drained = new CompletableFuture<Void>();
    var ownerStopped = new CountDownLatch(1);
    var stop = new M3RuntimeGroups.ShutdownOwnerDeadlineStop();
    var deadline = RuntimeShutdownDeadline.afterNanos(TimeUnit.MILLISECONDS.toNanos(30),
        System::nanoTime);
    stop.schedule(deadline, ownerStopped::countDown);

    assertThrows(TimeoutException.class,
        () -> drained.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS));
    assertTrue(ownerStopped.await(2, TimeUnit.SECONDS),
        "owner renewal stop must run at the shared deadline");
    assertTrue(deadline.isExpired());
    assertFalse(drained.isDone(), "stopping renewals must not fake a completed drain");

    stop.complete(drained, null);
    drained.get(1, TimeUnit.SECONDS);
  }

  @Test
  void shutdownDeadlineStopsOwnerRenewalsAfterDrainWaitIsInterrupted() throws Exception {
    var drained = new CompletableFuture<Void>();
    var ownerStopped = new CountDownLatch(1);
    var stop = new M3RuntimeGroups.ShutdownOwnerDeadlineStop();
    var deadline = RuntimeShutdownDeadline.afterNanos(TimeUnit.MILLISECONDS.toNanos(30),
        System::nanoTime);
    stop.schedule(deadline, ownerStopped::countDown);

    Thread.currentThread().interrupt();
    assertThrows(InterruptedException.class, () -> {
      try {
        drained.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw interrupted;
      }
    });
    assertTrue(Thread.interrupted(), "the waiter must preserve its interrupt status");
    assertTrue(ownerStopped.await(2, TimeUnit.SECONDS),
        "the deadline action must not depend on the interrupted waiter");
    assertTrue(deadline.isExpired());
    assertFalse(drained.isDone(), "interruption must not fake a completed drain");

    stop.complete(drained, null);
    drained.get(1, TimeUnit.SECONDS);
  }

  @Test
  void failedStartupWaitsForRequestAndRecoveryPhysicalDrainBeforeClosingResources() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var started = new CountDownLatch(1);
    var recoveryLogical = new CompletableFuture<Void>();
    var recoveryPhysical = new CompletableFuture<Void>();
    resources.configureRecovery(scope -> {
      scope.trackPhysicalProducer(recoveryPhysical);
      started.countDown();
      return recoveryLogical;
    });
    resources.startRecovery(5_000);
    assertTrue(started.await(2, TimeUnit.SECONDS));
    resources.stopRecovery();
    var startupCleanup = new CompletableFuture<Void>();
    var requestDrain = new CompletableFuture<Void>();
    var cleanup = M3RuntimeGroups.closeAfter(startupCleanup, resources, requestDrain);
    startupCleanup.complete(null);
    recoveryLogical.complete(null);
    recoveryPhysical.complete(null);
    resources.recoveryDrained().get(2, TimeUnit.SECONDS);
    assertFalse(cleanup.isDone());
    requestDrain.complete(null);
    cleanup.get(2, TimeUnit.SECONDS);
    assertThrows(IllegalStateException.class,
        () -> resources.configureAuthSessionService(null));
  }

  @Test
  void memberAdvertisementShutdownWaitsForServiceScopeAndPhysicalProducer() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var scope = RequestScope.withoutDeadline();
    var operation = new CompletableFuture<Void>();
    var physical = new CompletableFuture<Void>();
    scope.trackPhysicalProducer(physical);
    assertTrue(resources.beginMemberRenewal());
    var drained = resources.trackMemberRenewal(operation, scope);

    operation.complete(null);
    scope.closeAsync(Runnable::run);
    assertFalse(drained.isDone());
    var renewalsStopped = resources.stopMemberRenewals();
    assertFalse(renewalsStopped.isDone());
    assertFalse(resources.beginMemberRenewal());
    assertThrows(IllegalStateException.class, resources::close);

    var deadlineClockReads = new AtomicInteger();
    var withdrawalWaitStarted = new CountDownLatch(1);
    var deadline = RuntimeShutdownDeadline.afterNanos(TimeUnit.SECONDS.toNanos(5), () -> {
      if (deadlineClockReads.incrementAndGet() == 2) withdrawalWaitStarted.countDown();
      return System.nanoTime();
    });
    var revocationStarted = new AtomicInteger();
    var withdrawalWait = CompletableFuture.supplyAsync(
        () -> M3RuntimeGroups.startMemberRevocationsAfterRenewalsStop(
            List.of(renewalsStopped), deadline, () -> {
              revocationStarted.incrementAndGet();
              return null;
            }));
    assertTrue(withdrawalWaitStarted.await(5, TimeUnit.SECONDS));
    assertEquals(0, revocationStarted.get(), "revocation must not overlap an in-flight renewal");
    assertFalse(withdrawalWait.isDone(), "withdrawal must wait for in-flight renewal cleanup");

    physical.complete(null);
    drained.get(2, TimeUnit.SECONDS);
    renewalsStopped.get(2, TimeUnit.SECONDS);
    assertNull(withdrawalWait.get(5, TimeUnit.SECONDS));
    assertEquals(1, revocationStarted.get());
    resources.close();

    var expiredStartCount = new AtomicInteger();
    Throwable expiredFailure = M3RuntimeGroups.startMemberRevocationsAfterRenewalsStop(
        List.of(new CompletableFuture<>()),
        RuntimeShutdownDeadline.afterNanos(0, System::nanoTime), () -> {
          expiredStartCount.incrementAndGet();
          return null;
        });
    assertTrue(expiredFailure instanceof IllegalStateException);
    assertEquals(0, expiredStartCount.get(), "expired shutdown budget must not start revocation");
  }

  @Test
  void memberAdvertisementDrainPreservesCleanupAndProducerFailuresAfterWorkIsRemoved()
      throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var scope = RequestScope.withoutDeadline();
    var cleanupFailure = new IllegalStateException("member scope cleanup failed");
    var producerFailure = new IllegalStateException("member producer failed");
    var operation = new CompletableFuture<Void>();
    var physical = new CompletableFuture<Void>();
    scope.registerScopedCleanup(() -> { throw cleanupFailure; });
    scope.trackPhysicalProducer(physical);

    var tracked = resources.trackMemberLifecycle(operation, scope);
    operation.complete(null);
    scope.closeAsync(Runnable::run);
    assertFalse(tracked.isDone(), "drain must wait for physical producer settlement");
    physical.completeExceptionally(producerFailure);

    ExecutionException failure = assertThrows(ExecutionException.class,
        () -> tracked.get(2, TimeUnit.SECONDS));
    assertSame(cleanupFailure, failure.getCause());
    assertEquals(1, cleanupFailure.getSuppressed().length);
    assertSame(producerFailure, cleanupFailure.getSuppressed()[0]);
    assertThrows(ExecutionException.class,
        () -> resources.memberLifecycleDrained().get(2, TimeUnit.SECONDS),
        "a settled lifecycle failure must remain observable after active tracking is removed");
    resources.close();
    scope.close();
  }

  @Test
  void memberAdvertisementRequiresExplicitIdentityAndUsableClientUrl() {
    var advertisement = new MemberAdvertisement("group-a", "17", 7, "runtime-a",
        List.of("https://runtime.example:2379"), List.of("read", "write"), 60_000);
    assertEquals(17, advertisement.memberIdBits());
    assertEquals(7, advertisement.incarnation());
    assertThrows(IllegalArgumentException.class, () -> new MemberAdvertisement("group-a", "0", 7,
        "runtime-a", List.of("https://runtime.example:2379"), List.of("read"), 60_000));
    assertThrows(IllegalArgumentException.class, () -> new MemberAdvertisement("group-a",
        "18446744073709551616", 7, "runtime-a",
        List.of("https://runtime.example:2379"), List.of("read"), 60_000));
    assertThrows(IllegalArgumentException.class, () -> new MemberAdvertisement("group-a", "17", 7,
        "runtime-a", List.of("https://user:secret@runtime.example:2379"), List.of("read"), 60_000));
  }

  @Test
  void secureGroupWaitsForRecoveryAndDrainsItsProducerBeforeClosing() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var started = new CountDownLatch(1);
    var logical = new CompletableFuture<Void>();
    var physical = new CompletableFuture<Void>();
    resources.configureRecovery(scope -> {
      scope.trackPhysicalProducer(physical);
      started.countDown();
      return logical;
    });
    assertFalse(resources.recoveryReady());
    resources.startRecovery(5_000);
    assertTrue(started.await(2, TimeUnit.SECONDS));
    assertFalse(resources.recoveryReady());
    assertFalse(resources.initialRecoveryReadiness().isDone());
    resources.stopRecovery();
    logical.complete(null);
    assertFalse(resources.recoveryDrained().isDone());
    assertThrows(IllegalStateException.class, resources::close);
    physical.complete(null);
    resources.recoveryDrained().get(2, TimeUnit.SECONDS);
    resources.close();
    assertFalse(resources.recoveryReady());
  }

  @Test
  void startupReadinessDoesNotMissRecoveryBetweenObservationAndWait() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var sessions = org.mockito.Mockito.mock(AuthSessionService.class);
    var cycles = new AtomicInteger();
    var secondStarted = new CountDownLatch(1);
    var second = new CompletableFuture<Void>();
    resources.configureAuthSessionService(sessions);
    resources.configureRecovery(scope -> {
      if (cycles.incrementAndGet() == 2) {
        secondStarted.countDown();
        return second;
      }
      return CompletableFuture.completedFuture(null);
    });
    resources.startRecovery(5_000);
    try {
      resources.initialRecoveryReadiness().get(2, TimeUnit.SECONDS);
      assertTrue(secondStarted.await(2, TimeUnit.SECONDS));
      var secondSettled = recoveryWorker(resources).nextCycleCompletion();
      org.mockito.Mockito.when(sessions.runtimeLeaseUsable()).thenAnswer(ignored -> {
        second.complete(null);
        secondSettled.get(2, TimeUnit.SECONDS);
        return false;
      }).thenReturn(true);

      resources.awaitRecoveryReady(750);

      assertTrue(resources.recoveryReady());
      assertEquals(2, cycles.get(), "readiness must not wait for a later recovery cycle");
    } finally {
      second.complete(null);
      resources.stopRecovery();
      resources.recoveryDrained().get(2, TimeUnit.SECONDS);
      resources.close();
    }
  }

  @Test
  void aggregateStartupWaitsForAnOpenedGroupToRegainReadiness() throws Exception {
    var earlier = new M3RuntimeGroups.GroupResources();
    var later = new M3RuntimeGroups.GroupResources();
    var cycles = new AtomicInteger();
    var secondStarted = new CountDownLatch(1);
    var second = new CompletableFuture<Void>();
    var recovering = new CompletableFuture<Void>();
    earlier.configureRecovery(scope -> switch (cycles.incrementAndGet()) {
      case 1 -> CompletableFuture.completedFuture(null);
      case 2 -> {
        secondStarted.countDown();
        yield second;
      }
      default -> recovering;
    });
    earlier.startRecovery(5_000);
    try {
      earlier.initialRecoveryReadiness().get(2, TimeUnit.SECONDS);
      assertTrue(secondStarted.await(2, TimeUnit.SECONDS));
      var worker = recoveryWorker(earlier);
      var secondSettled = worker.nextCycleCompletion();
      second.completeExceptionally(new IllegalStateException("temporary backend failure"));
      secondSettled.get(2, TimeUnit.SECONDS);
      assertFalse(earlier.recoveryReady());

      CompletionException failure = assertThrows(CompletionException.class,
          () -> M3RuntimeGroups.awaitAllRecoveryReady(List.of(earlier, later), 100));
      assertTrue(failure.getCause() instanceof TimeoutException);
      assertFalse(worker.nextCycleCompletion().isDone());

      recovering.complete(null);
      M3RuntimeGroups.awaitAllRecoveryReady(List.of(earlier, later), 2_000);
      assertTrue(earlier.recoveryReady());
      assertTrue(later.recoveryReady());
    } finally {
      second.complete(null);
      recovering.complete(null);
      earlier.stopRecovery();
      earlier.recoveryDrained().get(2, TimeUnit.SECONDS);
      earlier.close();
      later.close();
    }
  }

  private static AuthDeploymentRecoveryWorker recoveryWorker(M3RuntimeGroups.GroupResources resources)
      throws ReflectiveOperationException {
    var field = M3RuntimeGroups.GroupResources.class.getDeclaredField("recovery");
    field.setAccessible(true);
    return (AuthDeploymentRecoveryWorker) field.get(resources);
  }

  @Test
  void identityProvidersCloseAfterRecoveryDrainFailsAndRepeatedCloseIsIdempotent() throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var recoveryFailure = new IllegalStateException("recovery cleanup failed");
    var providerCloseCount = new AtomicInteger();
    resources.configureCredentialKeyProvider(new CredentialKeyProvider() {
      @Override public String activeKeyId() { return "key"; }
      @Override public byte[] keyBytes(String keyId) { return new byte[0]; }
      @Override public void close() { providerCloseCount.incrementAndGet(); }
    });
    resources.configureRecovery(scope -> {
      scope.registerScopedCleanup(() -> { throw recoveryFailure; });
      return CompletableFuture.completedFuture(null);
    });
    resources.startRecovery(5_000);

    assertThrows(ExecutionException.class,
        () -> resources.recoveryDrained().get(2, TimeUnit.SECONDS));
    RuntimeException reported = assertThrows(RuntimeException.class, resources::close);
    assertSame(recoveryFailure, reported);
    assertEquals(1, providerCloseCount.get());

    resources.close();
    assertEquals(1, providerCloseCount.get());
  }

  @Test
  void halfOpenedResourceRetriesOnlyItsFailedCloseStep() {
    var resources = new M3RuntimeGroups.GroupResources();
    var providerCloseCount = new AtomicInteger();
    var closeFailure = new IllegalStateException("provider close failed once");
    resources.configureCredentialKeyProvider(new CredentialKeyProvider() {
      @Override public String activeKeyId() { return "key"; }
      @Override public byte[] keyBytes(String keyId) { return new byte[0]; }
      @Override public void close() {
        if (providerCloseCount.incrementAndGet() == 1) throw closeFailure;
      }
    });

    RuntimeException reported = assertThrows(RuntimeException.class, resources::close);
    assertSame(closeFailure, reported);
    assertEquals(1, providerCloseCount.get());

    resources.close();
    resources.close();
    assertEquals(2, providerCloseCount.get(),
        "successful teardown is idempotent after the retained component completes its retry");
  }

  @Test
  void backendFactoryClosesAfterAllDrainsSettleAndPreservesFailures() {
    var runtime = new CompletableFuture<Void>();
    var scans = new CompletableFuture<Void>();
    var requests = new CompletableFuture<Void>();
    var closed = new AtomicInteger();
    var runtimeFailure = new IllegalStateException("runtime drain failed");
    var scanFailure = new IllegalStateException("scan cleanup failed");
    var closeFailure = new IllegalStateException("provider close failed");
    var completion = M3RuntimeGroups.closeWhenDrained(runtime, scans, requests, () -> {
      closed.incrementAndGet();
      throw closeFailure;
    });
    runtime.completeExceptionally(runtimeFailure);
    scans.completeExceptionally(scanFailure);
    assertEquals(0, closed.get(), "group resources must wait for public requests to drain");
    requests.complete(null);

    CompletionException reported = assertThrows(CompletionException.class, completion::join);
    assertSame(runtimeFailure, reported.getCause());
    assertEquals(2, runtimeFailure.getSuppressed().length);
    assertSame(scanFailure, runtimeFailure.getSuppressed()[0]);
    assertSame(closeFailure, runtimeFailure.getSuppressed()[1]);
    assertEquals(1, closed.get());
  }

  @Test
  void backendFactoryWaitsForRuntimeScannerAndRequestDrain() throws Exception {
    var runtime = new CompletableFuture<Void>();
    var scans = new CompletableFuture<Void>();
    var requests = new CompletableFuture<Void>();
    var closed = new AtomicInteger();
    var completion = M3RuntimeGroups.closeWhenDrained(
        runtime, scans, requests, closed::incrementAndGet);

    runtime.complete(null);
    assertFalse(completion.isDone());
    assertEquals(0, closed.get());
    scans.complete(null);
    assertFalse(completion.isDone());
    assertEquals(0, closed.get());
    requests.complete(null);
    completion.get(2, TimeUnit.SECONDS);
    assertEquals(1, closed.get());
  }

  @Test
  void startupFailureStopsAuthAdmissionAndWaitsForRequestDrainBeforeClosingGroupResources()
      throws Exception {
    var resources = new M3RuntimeGroups.GroupResources();
    var providerCloseCount = new AtomicInteger();
    resources.configureCredentialKeyProvider(new CredentialKeyProvider() {
      @Override public String activeKeyId() { return "key"; }
      @Override public byte[] keyBytes(String keyId) { return new byte[0]; }
      @Override public void close() { providerCloseCount.incrementAndGet(); }
    });

    var authAvailable = new AtomicBoolean();
    var admissionStopped = new AtomicBoolean();
    var requestCancellationAttempted = new AtomicBoolean();
    var authRequest = new CompletableFuture<Void>();
    var authPhysicalProducer = new CompletableFuture<Void>();
    var requestsDrained = CompletableFuture.allOf(authRequest, authPhysicalProducer);
    M3RuntimeGroups.StartupListener startupListener = new M3RuntimeGroups.StartupListener() {
      @Override public void servicesReady(String group,
          M3TableGroupRuntime runtime,
          RuntimeLifecycle.RuntimeHealthSource healthSource) {
        authAvailable.set(true);
      }

      @Override public void groupReady(String group,
          M3TableGroupRuntime runtime) { }

      @Override public CompletableFuture<Void> startupFailed(Throwable failure,
          RuntimeShutdownDeadline deadline) {
        assertTrue(authAvailable.get(), "Auth may already be reachable before data readiness");
        admissionStopped.set(true);
        authAvailable.set(false);
        assertTrue(admissionStopped.get(), "stop admission before cancelling requests");
        requestCancellationAttempted.set(true);
        return requestsDrained;
      }
    };
    startupListener.servicesReady("group-a", null,
        () -> new RuntimeLifecycle.RuntimeHealth(true, false));
    assertTrue(authAvailable.get());

    var startupCleanup = new CompletableFuture<Void>();
    var startupFailure = new IllegalStateException("initial readiness failed");
    var rollback = new M3RuntimeGroups.StartupRollback(startupListener);
    var deferredClose = M3RuntimeGroups.closeAfter(
        startupCleanup, resources, rollback.begin(startupFailure));

    assertTrue(admissionStopped.get());
    assertFalse(authAvailable.get());
    assertTrue(requestCancellationAttempted.get());
    assertFalse(deferredClose.isDone());
    assertEquals(0, providerCloseCount.get(),
        "auth resources must remain open while Auth is in flight");

    authRequest.complete(null);
    assertEquals(0, providerCloseCount.get(),
        "wait for the request's physical producer too");
    authPhysicalProducer.complete(null);
    assertEquals(0, providerCloseCount.get(), "also wait for M3 startup cleanup");
    startupCleanup.complete(null);

    deferredClose.get(2, TimeUnit.SECONDS);
    assertEquals(1, providerCloseCount.get());
  }

  @Test
  void failedStartupKeepsResourcesOpenWhenAdmissionCannotBeStopped() {
    var resources = new M3RuntimeGroups.GroupResources();
    var providerCloseCount = new AtomicInteger();
    resources.configureCredentialKeyProvider(new CredentialKeyProvider() {
      @Override public String activeKeyId() { return "key"; }
      @Override public byte[] keyBytes(String keyId) { return new byte[0]; }
      @Override public void close() { providerCloseCount.incrementAndGet(); }
    });

    var startupFailure = new IllegalStateException("initial readiness failed");
    M3RuntimeGroups.StartupListener startupListener = new M3RuntimeGroups.StartupListener() {
      @Override public void servicesReady(String group, M3TableGroupRuntime runtime,
          RuntimeLifecycle.RuntimeHealthSource healthSource) { }

      @Override public void groupReady(String group, M3TableGroupRuntime runtime) { }

      @Override public CompletableFuture<Void> startupFailed(Throwable failure,
          RuntimeShutdownDeadline deadline) {
        throw new IllegalStateException("could not stop admission");
      }
    };

    var rollback = new M3RuntimeGroups.StartupRollback(startupListener);
    var deferredClose = M3RuntimeGroups.closeAfter(
        CompletableFuture.completedFuture(null), resources, rollback.begin(startupFailure));

    assertFalse(deferredClose.isDone());
    assertEquals(0, providerCloseCount.get(), "retain resources if requests may still be admitted");
    assertEquals(1, startupFailure.getSuppressed().length);
    resources.close();
    assertEquals(1, providerCloseCount.get());
  }

  @Test
  void failedStartupKeepsResourcesOpenWhenListenerReturnsNullDrain() {
    var resources = new M3RuntimeGroups.GroupResources();
    var providerCloseCount = new AtomicInteger();
    resources.configureCredentialKeyProvider(new CredentialKeyProvider() {
      @Override public String activeKeyId() { return "key"; }
      @Override public byte[] keyBytes(String keyId) { return new byte[0]; }
      @Override public void close() { providerCloseCount.incrementAndGet(); }
    });

    var callbackCount = new AtomicInteger();
    M3RuntimeGroups.StartupListener startupListener = new M3RuntimeGroups.StartupListener() {
      @Override public void servicesReady(String group, M3TableGroupRuntime runtime,
          RuntimeLifecycle.RuntimeHealthSource healthSource) { }

      @Override public void groupReady(String group, M3TableGroupRuntime runtime) { }

      @Override public CompletableFuture<Void> startupFailed(Throwable failure,
          RuntimeShutdownDeadline deadline) {
        callbackCount.incrementAndGet();
        return null;
      }
    };

    var startupFailure = new IllegalStateException("initial readiness failed");
    var rollback = new M3RuntimeGroups.StartupRollback(startupListener, 0);
    var requestsDrained = rollback.begin(startupFailure);
    var deferredClose = M3RuntimeGroups.closeAfter(
        CompletableFuture.completedFuture(null), resources, requestsDrained);

    assertFalse(requestsDrained.toCompletableFuture().isDone());
    assertFalse(deferredClose.isDone());
    assertEquals(1, callbackCount.get());
    assertEquals(1, startupFailure.getSuppressed().length);
    assertTrue(startupFailure.getSuppressed()[0] instanceof NullPointerException);
    assertSame(requestsDrained,
        rollback.begin(new IllegalStateException("secondary startup failure")));
    assertEquals(1, callbackCount.get(), "a null drain must not trigger a retry or fake success");
    assertEquals(0, providerCloseCount.get(), "retain resources while request drain is unknown");

    resources.close();
    assertEquals(1, providerCloseCount.get());
  }
}
