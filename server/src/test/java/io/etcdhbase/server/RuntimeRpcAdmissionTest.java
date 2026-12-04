package io.etcdhbase.server;

import static io.etcdhbase.server.RuntimeLifecycle.Capability.HISTORY_WATCH;
import static io.etcdhbase.server.RuntimeLifecycle.Capability.READ;
import static io.etcdhbase.server.RuntimeLifecycle.Capability.WRITE;
import static io.etcdhbase.server.RuntimeLifecycle.Readiness.READY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.grpc.service.AuthService;
import io.etcdhbase.grpc.service.ClusterService;
import io.etcdhbase.grpc.service.KvService;
import io.etcdhbase.grpc.service.LeaseService;
import io.etcdhbase.grpc.service.WatchService;
import io.grpc.BindableService;
import io.grpc.Status;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class RuntimeRpcAdmissionTest {
  @Test
  void coversEveryAuthenticationAndDataServiceMethod() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    List<BindableService> dataServices = List.of(
        new ClusterService(), new KvService(), new LeaseService(), new WatchService());

    lifecycle.authenticationReady("a");
    for (var method : new AuthService().bindService().getMethods()) {
      assertAllowed(lifecycle, "a", method.getMethodDescriptor().getFullMethodName());
    }

    lifecycle.beginRecovery();
    for (BindableService service : dataServices) {
      for (var method : service.bindService().getMethods()) {
        assertUnavailable(lifecycle, "a", method.getMethodDescriptor().getFullMethodName());
      }
    }

    lifecycle.reportGroupReady("a");
    for (BindableService service : dataServices) {
      for (var method : service.bindService().getMethods()) {
        assertAllowed(lifecycle, "a", method.getMethodDescriptor().getFullMethodName());
      }
    }
  }

  @Test
  void gatesReadWriteAndHistoryWatchByTableGroupCapability() {
    var lifecycle = new RuntimeLifecycle(Set.of("a", "b"));
    assertUnavailable(lifecycle, "a", "etcdserverpb.Auth/Authenticate");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Cluster/MemberList");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");

    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    assertAllowed(lifecycle, "a", "etcdserverpb.Auth/Authenticate");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Cluster/MemberList");
    assertUnavailable(lifecycle, "b", "etcdserverpb.Auth/Authenticate");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Put");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Lease/LeaseTimeToLive");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Lease/LeaseGrant");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Watch/Watch");

    reportReady(lifecycle, "a", READ);
    assertAllowed(lifecycle, "a", "etcdserverpb.Cluster/MemberList");
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");
    assertAllowed(lifecycle, "a", "etcdserverpb.Lease/LeaseTimeToLive");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Put");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Lease/LeaseGrant");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Watch/Watch");

    reportReady(lifecycle, "a", WRITE);
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Put");
    assertAllowed(lifecycle, "a", "etcdserverpb.Lease/LeaseGrant");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Watch/Watch");

    reportReady(lifecycle, "a", HISTORY_WATCH);
    assertAllowed(lifecycle, "a", "etcdserverpb.Watch/Watch");
    lifecycle.reportGroupReady("a");
    assertFalse(lifecycle.snapshot().allDataReady());

    lifecycle.authenticationReady("b");
    assertAllowed(lifecycle, "b", "etcdserverpb.Auth/Authenticate");
    assertUnavailable(lifecycle, "b", "etcdserverpb.KV/Range");
    reportReady(lifecycle, "b", READ);
    assertAllowed(lifecycle, "b", "etcdserverpb.KV/Range");
    assertUnavailable(lifecycle, "b", "etcdserverpb.KV/Put");
    assertUnavailable(lifecycle, "b", "etcdserverpb.Watch/Watch");

    lifecycle.reportGroupReady("b");
    assertEquals(RuntimeLifecycle.Phase.SERVING, lifecycle.snapshot().phase());
    assertTrue(lifecycle.snapshot().allDataReady());
    assertAllowed(lifecycle, "b", "etcdserverpb.KV/Put");
    assertAllowed(lifecycle, "b", "etcdserverpb.Watch/Watch");
    assertUnavailable(lifecycle, "missing", "etcdserverpb.KV/Range");
  }

  @Test
  void preservesConservativeUnknownMethodFallbacks() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();

    assertTrue(RuntimeRpcAdmission.rejection(
        lifecycle, "a", "etcdserverpb.Other/Unknown").isEmpty());
    assertTrue(RuntimeRpcAdmission.rejection(lifecycle, "a", "malformed").isEmpty());
    assertTrue(RuntimeRpcAdmission.rejection(lifecycle, "a", "etcdserverpb.KV/").isEmpty());
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/NewWriteMethod");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Lease/NewLeaseMethod");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Cluster/NewMemberMethod");
  }

  @Test
  void followsLiveRuntimeHealthAndFailsClosedWhenAuthenticationOrDataReadinessIsLost() {
    var polling = new ManualHealthPolling();
    var lifecycle = new RuntimeLifecycle(Set.of("a"), polling);
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    var health = new AtomicReference<>(new RuntimeLifecycle.RuntimeHealth(true, false));
    var observations = new AtomicInteger();
    lifecycle.monitorGroupHealth("a", () -> {
      observations.incrementAndGet();
      return health.get();
    });
    lifecycle.refreshGroupHealth("a");

    RuntimeLifecycle.GroupSnapshot beforeReady = lifecycle.groupSnapshot("a");
    assertSame(beforeReady, lifecycle.groupSnapshot("a"), "unchanged snapshots should be reused");
    assertAllowed(lifecycle, "a", "etcdserverpb.Auth/Authenticate");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");

    int initialObservations = observations.get();
    health.set(new RuntimeLifecycle.RuntimeHealth(true, true));
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertEquals(initialObservations, observations.get(), "RPC admission must not sample health");
    polling.refresh();
    assertEquals(RuntimeLifecycle.Readiness.RECOVERING, beforeReady.readiness(READ),
        "published snapshots must remain immutable after health changes");
    RuntimeLifecycle.GroupSnapshot readySnapshot = lifecycle.groupSnapshot("a");
    assertEquals(READY, readySnapshot.readiness(READ));
    assertSame(readySnapshot, lifecycle.groupSnapshot("a"));
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");
    assertTrue(lifecycle.snapshot().allDataReady());

    health.set(new RuntimeLifecycle.RuntimeHealth(true, false));
    polling.refresh();
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertFalse(lifecycle.snapshot().allDataReady());
    assertAllowed(lifecycle, "a", "etcdserverpb.Auth/Authenticate");

    health.set(new RuntimeLifecycle.RuntimeHealth(false, false));
    polling.refresh();
    assertUnavailable(lifecycle, "a", "etcdserverpb.Auth/Authenticate");
    health.set(new RuntimeLifecycle.RuntimeHealth(true, true));
    polling.refresh();
    assertAllowed(lifecycle, "a", "etcdserverpb.Auth/Authenticate");
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");

    int observationsBeforeDrain = observations.get();
    lifecycle.beginDraining();
    assertTrue(polling.stopped());
    polling.refresh();
    assertEquals(observationsBeforeDrain, observations.get(), "draining must stop health reads");
  }

  @Test
  void attachingHealthMonitorToReadyGroupRevokesStaleDataReadiness() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"), new ManualHealthPolling());
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    lifecycle.reportGroupReady("a");
    assertTrue(lifecycle.snapshot().allDataReady());

    lifecycle.monitorGroupHealth("a",
        () -> new RuntimeLifecycle.RuntimeHealth(true, false));
    lifecycle.refreshGroupHealth("a");

    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Put");
    assertEquals(RuntimeLifecycle.Readiness.RECOVERY_UNAVAILABLE,
        lifecycle.snapshot().readiness("a", READ));
    assertFalse(lifecycle.snapshot().allDataReady());
  }

  @Test
  void admitsOnlyGroupsWhoseAuthenticationAndDataAreBothReady() {
    var lifecycle = new RuntimeLifecycle(Set.of("a", "b"));
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    lifecycle.reportGroupReady("a");
    lifecycle.reportGroupReady("b");

    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");
    assertUnavailable(lifecycle, "b", "etcdserverpb.Auth/Authenticate");
    Status dataRejection = RuntimeRpcAdmission.rejection(
        lifecycle, "b", "etcdserverpb.KV/Range").orElseThrow();
    assertEquals(Status.Code.UNAVAILABLE, dataRejection.getCode());
    assertTrue(dataRejection.getDescription().contains("AUTH_UNAVAILABLE"));
    assertFalse(lifecycle.snapshot().allDataReady());

    lifecycle.authenticationReady("b");
    assertAllowed(lifecycle, "b", "etcdserverpb.Auth/Authenticate");
    assertAllowed(lifecycle, "b", "etcdserverpb.KV/Range");
    assertTrue(lifecycle.snapshot().allDataReady());
  }

  @Test
  void withdrawsReadinessBeforeClosingAdmissionAfterTheDrainWindow() {
    var lifecycle = new RuntimeLifecycle(Set.of("a"));
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    lifecycle.reportGroupReady("a");
    assertTrue(lifecycle.snapshot().allDataReady());

    lifecycle.beginDraining();
    assertFalse(lifecycle.snapshot().allDataReady());
    assertEquals(RuntimeLifecycle.Readiness.DRAINING,
        lifecycle.snapshot().readiness("a", READ));
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");
    assertAllowed(lifecycle, "a", "etcdserverpb.Watch/Watch");
    assertAllowed(lifecycle, "a", "etcdserverpb.Lease/LeaseKeepAlive");

    lifecycle.stopAcceptingRequests();
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Watch/Watch");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Lease/LeaseKeepAlive");
    assertUnavailable(lifecycle, "a", "etcdserverpb.Auth/Authenticate");
  }

  @Test
  void healthRecoveryClearsItsIssueAndPublishesNewlyReadyCapabilities() {
    var polling = new ManualHealthPolling();
    var lifecycle = new RuntimeLifecycle(Set.of("a"), polling);
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    reportReady(lifecycle, "a", READ);
    var health = new AtomicReference<>(new RuntimeLifecycle.RuntimeHealth(true, false));
    lifecycle.monitorGroupHealth("a", health::get);
    lifecycle.refreshGroupHealth("a");

    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Put");
    health.set(new RuntimeLifecycle.RuntimeHealth(true, true));
    polling.refresh();

    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Put");
    assertAllowed(lifecycle, "a", "etcdserverpb.Watch/Watch");
    assertTrue(lifecycle.snapshot().allDataReady());
  }

  @Test
  void runtimeHealthObservationFailureRevokesPreviouslyReadyDataAdmission() {
    var polling = new ManualHealthPolling();
    var lifecycle = new RuntimeLifecycle(Set.of("a"), polling);
    lifecycle.authenticationReady("a");
    lifecycle.beginRecovery();
    var failHealth = new AtomicBoolean();
    lifecycle.monitorGroupHealth("a", () -> {
      if (failHealth.get()) throw new IllegalStateException("health unavailable");
      return new RuntimeLifecycle.RuntimeHealth(true, true);
    });
    lifecycle.refreshGroupHealth("a");
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");

    failHealth.set(true);
    polling.refresh();
    assertUnavailable(lifecycle, "a", "etcdserverpb.KV/Range");
    assertFalse(lifecycle.snapshot().allDataReady());

    failHealth.set(false);
    polling.refresh();
    assertAllowed(lifecycle, "a", "etcdserverpb.KV/Range");
  }

  private static final class ManualHealthPolling implements RuntimeLifecycle.HealthPollingFactory {
    private Runnable refresh;
    private boolean stopped;

    @Override
    public RuntimeLifecycle.HealthPollingHandle start(Runnable refresh) {
      this.refresh = refresh;
      return () -> stopped = true;
    }

    private void refresh() {
      refresh.run();
    }

    private boolean stopped() {
      return stopped;
    }
  }

  private static void reportReady(RuntimeLifecycle lifecycle, String group,
      RuntimeLifecycle.Capability capability) {
    lifecycle.report(lifecycle.snapshot().revision(), group, capability, READY);
  }

  private static void assertAllowed(RuntimeLifecycle lifecycle, String group, String method) {
    assertTrue(RuntimeRpcAdmission.rejection(lifecycle, group, method).isEmpty(),
        () -> method + " should be admitted for " + group);
  }

  private static void assertUnavailable(RuntimeLifecycle lifecycle, String group, String method) {
    Status status = RuntimeRpcAdmission.rejection(lifecycle, group, method).orElseThrow();
    assertEquals(Status.Code.UNAVAILABLE, status.getCode(), method + " for " + group);
  }
}
