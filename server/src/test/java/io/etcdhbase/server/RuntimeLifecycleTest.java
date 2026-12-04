package io.etcdhbase.server;

import static io.etcdhbase.server.RuntimeLifecycle.Capability.HISTORY_WATCH;
import static io.etcdhbase.server.RuntimeLifecycle.Capability.READ;
import static io.etcdhbase.server.RuntimeLifecycle.Capability.WRITE;
import static io.etcdhbase.server.RuntimeLifecycle.Degradation.AUTH_UNAVAILABLE;
import static io.etcdhbase.server.RuntimeLifecycle.Degradation.BACKEND_UNAVAILABLE;
import static io.etcdhbase.server.RuntimeLifecycle.Degradation.PROCESS_UNRESPONSIVE;
import static io.etcdhbase.server.RuntimeLifecycle.Phase.AUTH_READY;
import static io.etcdhbase.server.RuntimeLifecycle.Phase.DRAINING;
import static io.etcdhbase.server.RuntimeLifecycle.Phase.SERVING;
import static io.etcdhbase.server.RuntimeLifecycle.Phase.STOPPED;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.DEGRADED;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.IDENTITY_UNAVAILABLE;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.NOT_REPORTED;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.OWNER_UNAVAILABLE;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.READY;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.RECOVERING;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.SCHEMA_UNAVAILABLE;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.STARTING;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.UNKNOWN_GROUP;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Status;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class RuntimeLifecycleTest {
  @Test
  void followsStartupAndShutdownOrder() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    assertEquals(RuntimeLifecycle.Phase.STARTING, lifecycle.snapshot().phase());
    advance(lifecycle, AUTH_READY);
    advance(lifecycle, RuntimeLifecycle.Phase.RECOVERING);
    advance(lifecycle, SERVING);
    advance(lifecycle, DRAINING);
    advance(lifecycle, STOPPED);
    assertEquals(STOPPED, lifecycle.snapshot().phase());
  }

  @Test
  void rejectsSkippedStepsAndTerminalResurrection() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    var initial = lifecycle.snapshot();
    assertThrows(IllegalStateException.class, () -> advance(lifecycle, SERVING));
    assertEquals(initial, lifecycle.snapshot());

    advance(lifecycle, DRAINING);
    advance(lifecycle, STOPPED);
    assertThrows(IllegalStateException.class, () -> advance(lifecycle, AUTH_READY));
    assertEquals(STOPPED, lifecycle.snapshot().phase());
  }

  @Test
  void refusesServingWithoutConfiguredTableGroups() {
    var lifecycle = new RuntimeLifecycle(Set.of());
    advance(lifecycle, AUTH_READY);
    advance(lifecycle, RuntimeLifecycle.Phase.RECOVERING);
    var recovering = lifecycle.snapshot();

    assertThrows(IllegalStateException.class, () -> advance(lifecycle, SERVING));
    assertEquals(recovering, lifecycle.snapshot());
  }

  @Test
  void rejectsLateStartupCompletionAfterDrain() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    advance(lifecycle, AUTH_READY);
    advance(lifecycle, RuntimeLifecycle.Phase.RECOVERING);
    long oldRevision = lifecycle.snapshot().revision();
    advance(lifecycle, DRAINING);

    assertThrows(IllegalStateException.class,
        () -> lifecycle.transition(oldRevision, SERVING));
    assertEquals(DRAINING, lifecycle.snapshot().phase());
  }

  @Test
  void projectsIndependentGroupCapabilitiesOnlyAfterRecovery() {
    var lifecycle = new RuntimeLifecycle(Set.of("a", "b"));
    var initial = lifecycle.snapshot();
    assertTrue(initial.live());
    assertFalse(initial.authReachable());
    assertEquals(STARTING, initial.readiness("a", READ));

    lifecycle.authenticationReady("a");
    lifecycle.authenticationReady("b");
    assertTrue(lifecycle.snapshot().authReachable());
    lifecycle.beginRecovery();
    report(lifecycle, "a", READ, READY);
    report(lifecycle, "a", WRITE, READY);
    report(lifecycle, "a", WRITE, OWNER_UNAVAILABLE);
    report(lifecycle, "b", HISTORY_WATCH, READY);
    assertEquals(READY, lifecycle.snapshot().readiness("a", READ));
    assertEquals(OWNER_UNAVAILABLE, lifecycle.snapshot().readiness("a", WRITE));
    assertEquals(RECOVERING, lifecycle.snapshot().readiness("a", HISTORY_WATCH));
    assertEquals(READY, lifecycle.snapshot().readiness("b", HISTORY_WATCH));

    advance(lifecycle, SERVING);
    var serving = lifecycle.snapshot();
    assertEquals(READY, serving.readiness("a", READ));
    assertEquals(OWNER_UNAVAILABLE, serving.readiness("a", WRITE));
    assertEquals(NOT_REPORTED, serving.readiness("a", HISTORY_WATCH));
    assertEquals(READY, serving.readiness("b", HISTORY_WATCH));
    assertEquals(UNKNOWN_GROUP, serving.readiness("missing", READ));

    assertEquals(RuntimeLifecycle.Phase.STARTING, initial.phase());
    assertEquals(Set.of(NOT_REPORTED), initial.groups().get("a").get(READ));
    assertThrows(UnsupportedOperationException.class,
        () -> serving.groups().get("a").put(READ, Set.of(READY)));
    assertThrows(UnsupportedOperationException.class,
        () -> serving.groups().get("a").get(READ).add(OWNER_UNAVAILABLE));
  }

  @Test
  void backendDegradationKeepsAuthenticationReachableAndRequiresFreshRecovery() {
    var lifecycle = serving();
    report(lifecycle, "a", READ, READY);
    long oldRevision = lifecycle.snapshot().revision();
    lifecycle.degrade(oldRevision, BACKEND_UNAVAILABLE);

    var degraded = lifecycle.snapshot();
    assertEquals(RuntimeLifecycle.Phase.DEGRADED, degraded.phase());
    assertTrue(degraded.live());
    assertTrue(degraded.authReachable());
    assertEquals(Set.of(BACKEND_UNAVAILABLE), degraded.degradations());
    assertEquals(DEGRADED, degraded.readiness("a", READ));
    assertThrows(IllegalStateException.class, () -> advance(lifecycle, AUTH_READY));

    lifecycle.clearDegradation(degraded.revision(), BACKEND_UNAVAILABLE);
    advance(lifecycle, AUTH_READY);
    advance(lifecycle, RuntimeLifecycle.Phase.RECOVERING);
    assertThrows(IllegalStateException.class,
        () -> lifecycle.report(oldRevision, "a", READ, READY));
    advance(lifecycle, SERVING);
    assertEquals(NOT_REPORTED, lifecycle.snapshot().readiness("a", READ));
  }

  @Test
  void authenticationAndProcessFailuresAffectTheirOwnProjections() {
    var lifecycle = serving();
    lifecycle.degrade(lifecycle.snapshot().revision(), AUTH_UNAVAILABLE);
    lifecycle.degrade(lifecycle.snapshot().revision(), PROCESS_UNRESPONSIVE);
    var failed = lifecycle.snapshot();
    assertFalse(failed.live());
    assertFalse(failed.authReachable());
    assertEquals(Set.of(AUTH_UNAVAILABLE, PROCESS_UNRESPONSIVE), failed.degradations());

    lifecycle.clearDegradation(failed.revision(), AUTH_UNAVAILABLE);
    assertFalse(lifecycle.snapshot().live());
    assertFalse(lifecycle.snapshot().authReachable());
    advance(lifecycle, DRAINING);
    lifecycle.clearDegradation(lifecycle.snapshot().revision(), PROCESS_UNRESPONSIVE);
    assertTrue(lifecycle.snapshot().live());
    assertTrue(lifecycle.snapshot().authReachable());
    assertEquals(RuntimeLifecycle.Readiness.DRAINING, lifecycle.snapshot().readiness("a", READ));

    advance(lifecycle, STOPPED);
    assertFalse(lifecycle.snapshot().live());
    assertFalse(lifecycle.snapshot().authReachable());
    assertEquals(RuntimeLifecycle.Readiness.STOPPED, lifecycle.snapshot().readiness("a", READ));
  }

  @Test
  void drainingBeforeAuthenticationDoesNotInventAuthReachability() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    advance(lifecycle, DRAINING);

    assertTrue(lifecycle.snapshot().live());
    assertFalse(lifecycle.snapshot().authReachable());
    assertEquals(RuntimeLifecycle.Readiness.DRAINING, lifecycle.snapshot().readiness("a", READ));
  }

  @Test
  void startupFailureStopsAdmissionAsItEntersDraining() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));

    lifecycle.beginDrainingAndStopAcceptingRequests();

    assertEquals(DRAINING, lifecycle.snapshot().phase());
    assertFalse(lifecycle.acceptsRequestsDuringDrain());
    var rejection =
        RuntimeRpcAdmission.rejection(lifecycle, "a", "etcdserverpb.KV/Put").orElseThrow();
    assertEquals(Status.Code.UNAVAILABLE, rejection.getCode());
    assertEquals("runtime is draining", rejection.getDescription());
  }

  @Test
  void livenessRemainsUpWhileDataReadinessClosesForDrain() {
    var lifecycle = serving();
    lifecycle.reportGroupReady("a");
    assertTrue(lifecycle.snapshot().live());
    assertTrue(lifecycle.snapshot().allDataReady());

    lifecycle.beginDraining();
    assertTrue(lifecycle.snapshot().live());
    assertFalse(lifecycle.snapshot().allDataReady());
    assertTrue(lifecycle.acceptsRequestsDuringDrain());

    lifecycle.stopAcceptingRequests();
    lifecycle.beginDraining();
    assertFalse(lifecycle.acceptsRequestsDuringDrain());

    lifecycle.stopped();
    assertFalse(lifecycle.snapshot().live());
    assertFalse(lifecycle.snapshot().allDataReady());
  }

  @Test
  void publishesDrainBeforeStoppingHealthPolling() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"), refresh -> () -> {
      throw new IllegalStateException("health polling stop failed");
    });
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    lifecycle.monitorGroupHealth("a",
        () -> new RuntimeLifecycle.RuntimeHealth(true, true));
    lifecycle.refreshGroupHealth("a");
    assertTrue(lifecycle.snapshot().allDataReady());

    assertThrows(IllegalStateException.class, lifecycle::beginDraining);

    assertEquals(DRAINING, lifecycle.snapshot().phase());
    assertEquals(RuntimeLifecycle.Readiness.DRAINING,
        lifecycle.groupSnapshot("a").readiness(READ));
  }

  @Test
  void rejectsUnknownGroupsAndInvalidFactsWithoutMutatingState() {
    var lifecycle = serving();
    long revision = lifecycle.snapshot().revision();

    assertThrows(IllegalArgumentException.class,
        () -> lifecycle.report(revision, "missing", READ, READY));
    assertThrows(IllegalArgumentException.class,
        () -> lifecycle.report(revision, "a", READ, RuntimeLifecycle.Readiness.DRAINING));
    assertEquals(revision, lifecycle.snapshot().revision());
  }

  @Test
  void reportGroupUnavailableRejectsReadyAndLifecyclePhasesWithoutMutation() {
    var lifecycle = serving();
    var before = lifecycle.snapshot();

    assertThrows(IllegalArgumentException.class,
        () -> lifecycle.reportGroupUnavailable("a", READY));
    assertThrows(IllegalArgumentException.class,
        () -> lifecycle.reportGroupUnavailable("a", RuntimeLifecycle.Readiness.STARTING));

    var after = lifecycle.snapshot();
    assertEquals(before.revision(), after.revision());
    assertEquals(before.readinessReasons("a", READ), after.readinessReasons("a", READ));
    assertEquals(before.readinessReasons("a", WRITE), after.readinessReasons("a", WRITE));
    assertEquals(before.readinessReasons("a", HISTORY_WATCH),
        after.readinessReasons("a", HISTORY_WATCH));
  }

  @Test
  void healthMayChangeDuringDrainWithoutReopeningDataReadiness() {
    var lifecycle = serving();
    report(lifecycle, "a", READ, READY);
    advance(lifecycle, DRAINING);
    lifecycle.degrade(lifecycle.snapshot().revision(), AUTH_UNAVAILABLE);

    assertFalse(lifecycle.snapshot().authReachable());
    assertEquals(DRAINING, lifecycle.snapshot().phase());
    lifecycle.clearDegradation(lifecycle.snapshot().revision(), AUTH_UNAVAILABLE);
    assertTrue(lifecycle.snapshot().authReachable());
    assertEquals(RuntimeLifecycle.Readiness.DRAINING, lifecycle.snapshot().readiness("a", READ));
    assertThrows(IllegalStateException.class, () -> report(lifecycle, "a", READ, READY));
  }

  @Test
  void startupFailureCannotPretendAuthenticationWasReady() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    lifecycle.degrade(lifecycle.snapshot().revision(), BACKEND_UNAVAILABLE);
    assertFalse(lifecycle.snapshot().authReachable());

    lifecycle.clearDegradation(lifecycle.snapshot().revision(), BACKEND_UNAVAILABLE);
    assertThrows(IllegalStateException.class, () -> advance(lifecycle, AUTH_READY));
    advance(lifecycle, RuntimeLifecycle.Phase.STARTING);
    assertFalse(lifecycle.snapshot().authReachable());
    advance(lifecycle, AUTH_READY);
    assertFalse(lifecycle.snapshot().authReachable());
    lifecycle.authenticationReady("a");
    assertTrue(lifecycle.snapshot().authReachable());
  }

  @Test
  void independentGroupIssuesCannotBeClearedByAnotherSuccess() {
    var lifecycle = serving();
    report(lifecycle, "a", READ, READY);
    report(lifecycle, "a", READ, SCHEMA_UNAVAILABLE);
    report(lifecycle, "a", READ, IDENTITY_UNAVAILABLE);
    long staleRevision = lifecycle.snapshot().revision();
    report(lifecycle, "a", WRITE, READY);

    report(lifecycle, "a", READ, READY);
    assertEquals(Set.of(SCHEMA_UNAVAILABLE, IDENTITY_UNAVAILABLE),
        lifecycle.snapshot().readinessReasons("a", READ));
    assertEquals(SCHEMA_UNAVAILABLE, lifecycle.snapshot().readiness("a", READ));
    assertThrows(IllegalStateException.class, () ->
        lifecycle.clearGroupIssue(staleRevision, "a", READ, SCHEMA_UNAVAILABLE));

    clearGroupIssue(lifecycle, "a", READ, SCHEMA_UNAVAILABLE);
    assertEquals(IDENTITY_UNAVAILABLE, lifecycle.snapshot().readiness("a", READ));
    clearGroupIssue(lifecycle, "a", READ, IDENTITY_UNAVAILABLE);
    assertEquals(READY, lifecycle.snapshot().readiness("a", READ));
  }

  @Test
  void startupOpensAuthenticationBeforeIndependentGroupDataReadiness() {
    var lifecycle = new RuntimeLifecycle(Set.of("a", "b"));
    assertFalse(lifecycle.snapshot().authReachable());
    lifecycle.authenticationReady("a");
    assertTrue(lifecycle.snapshot().authReachable());
    assertTrue(lifecycle.snapshot().authReachable("a"));
    assertFalse(lifecycle.snapshot().authReachable("b"));
    assertEquals(RuntimeLifecycle.Phase.AUTH_READY, lifecycle.snapshot().phase());
    lifecycle.beginRecovery();
    lifecycle.reportGroupReady("a");

    var recovering = lifecycle.snapshot();
    assertEquals(RuntimeLifecycle.Phase.RECOVERING, recovering.phase());
    assertTrue(recovering.authReachable());
    assertTrue(recovering.authReachable("a"));
    assertFalse(recovering.authReachable("b"));
    assertEquals(READY, recovering.readiness("a", READ));
    assertEquals(READY, recovering.readiness("a", WRITE));
    assertEquals(READY, recovering.readiness("a", HISTORY_WATCH));
    assertEquals(RuntimeLifecycle.Readiness.AUTH_UNAVAILABLE, recovering.readiness("b", READ));
    assertFalse(recovering.allDataReady());

    lifecycle.authenticationReady("b");
    assertTrue(lifecycle.snapshot().authReachable("b"));
    lifecycle.reportGroupReady("b");
    assertEquals(SERVING, lifecycle.snapshot().phase());
    assertTrue(lifecycle.snapshot().allDataReady());
  }

  @Test
  void dataReadinessWaitsForAuthenticationOnEveryTableGroup() {
    var lifecycle = new RuntimeLifecycle(Set.of("a", "b"));
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    lifecycle.reportGroupReady("a");
    lifecycle.reportGroupReady("b");

    var recovering = lifecycle.snapshot();
    assertEquals(RuntimeLifecycle.Phase.RECOVERING, recovering.phase());
    assertEquals(RuntimeLifecycle.Readiness.AUTH_UNAVAILABLE,
        recovering.readiness("b", READ));
    assertFalse(recovering.authReachable("b"));
    assertFalse(recovering.allDataReady());

    lifecycle.authenticationReady("b");
    var serving = lifecycle.snapshot();
    assertEquals(RuntimeLifecycle.Phase.SERVING, serving.phase());
    assertTrue(serving.allDataReady());
  }

  @Test
  void concurrentTransitionsFromOneRevisionHaveOnlyOneWinner() throws Exception {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    long revision = lifecycle.snapshot().revision();
    var start = new CountDownLatch(1);
    try (var executor = Executors.newFixedThreadPool(2)) {
      var authenticate = executor.submit(
          () -> tryTransition(lifecycle, revision, AUTH_READY, start));
      var drain = executor.submit(
          () -> tryTransition(lifecycle, revision, DRAINING, start));
      start.countDown();
      assertTrue(authenticate.get(5, TimeUnit.SECONDS) ^ drain.get(5, TimeUnit.SECONDS));
    }
    assertEquals(1, lifecycle.snapshot().revision());
  }

  private static RuntimeLifecycle serving() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    advance(lifecycle, SERVING);
    return lifecycle;
  }

  private static void advance(RuntimeLifecycle lifecycle, RuntimeLifecycle.Phase next) {
    lifecycle.transition(lifecycle.snapshot().revision(), next);
  }

  private static void report(RuntimeLifecycle lifecycle, String group,
      RuntimeLifecycle.Capability capability, RuntimeLifecycle.Readiness fact) {
    lifecycle.report(lifecycle.snapshot().revision(), group, capability, fact);
  }

  private static void clearGroupIssue(RuntimeLifecycle lifecycle, String group,
      RuntimeLifecycle.Capability capability, RuntimeLifecycle.Readiness issue) {
    lifecycle.clearGroupIssue(lifecycle.snapshot().revision(), group, capability, issue);
  }

  private static boolean tryTransition(RuntimeLifecycle lifecycle, long revision,
      RuntimeLifecycle.Phase next, CountDownLatch start) throws InterruptedException {
    start.await();
    try {
      lifecycle.transition(revision, next);
      return true;
    } catch (IllegalStateException stale) {
      return false;
    }
  }
}
