package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.auth.CredentialKeyProvider;
import io.etcdhbase.server.config.M3RuntimeConfiguration.MemberAdvertisement;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class M3RuntimeGroupsTest {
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
}
