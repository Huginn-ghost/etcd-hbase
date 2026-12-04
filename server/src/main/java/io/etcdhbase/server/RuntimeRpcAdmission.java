package io.etcdhbase.server;

import io.etcdhbase.server.RuntimeLifecycle.Capability;
import io.etcdhbase.server.RuntimeLifecycle.Readiness;
import io.grpc.Status;
import java.util.Optional;

/** Applies the shared lifecycle state to every authenticated or data RPC before request admission. */
final class RuntimeRpcAdmission {
  private static final String AUTH_PREFIX = "etcdserverpb.Auth/";
  private static final String CLUSTER_PREFIX = "etcdserverpb.Cluster/";
  private static final String KV_PREFIX = "etcdserverpb.KV/";
  private static final String LEASE_PREFIX = "etcdserverpb.Lease/";
  private static final String WATCH_PREFIX = "etcdserverpb.Watch/";

  private RuntimeRpcAdmission() {}

  static Optional<Status> rejection(RuntimeLifecycle lifecycle, String tableGroup,
      String fullMethodName) {
    int slash = fullMethodName.indexOf('/');
    if (slash < 1 || slash == fullMethodName.length() - 1) {
      return Optional.empty();
    }
    RuntimeLifecycle.GroupSnapshot snapshot = lifecycle.groupSnapshot(tableGroup);
    if (snapshot.phase() == RuntimeLifecycle.Phase.DRAINING) {
      if (!lifecycle.acceptsRequestsDuringDrain()) {
        return unavailable("runtime is draining");
      }
      if (fullMethodName.startsWith(AUTH_PREFIX)) {
        return snapshot.authReachable() ? Optional.empty()
            : unavailable("authentication endpoint is not ready");
      }
      Capability drainingCapability = capability(fullMethodName);
      if (drainingCapability == null) return Optional.empty();
      return snapshot.capabilityReady(drainingCapability) ? Optional.empty()
          : unavailable("table-group data path is not ready");
    }
    if (fullMethodName.startsWith(AUTH_PREFIX)) {
      return snapshot.authReachable() ? Optional.empty()
          : unavailable("authentication endpoint is not ready");
    }
    Capability capability = capability(fullMethodName);
    if (capability == null) return Optional.empty();
    Readiness readiness = snapshot.readiness(capability);
    if (readiness != Readiness.READY) {
      return unavailable("table-group data path is not ready (" + readiness + ")");
    }
    return snapshot.authReachable() ? Optional.empty()
        : unavailable("authentication endpoint is not ready");
  }

  private static Capability capability(String fullMethodName) {
    if (fullMethodName.startsWith(CLUSTER_PREFIX)) {
      return fullMethodName.equals(CLUSTER_PREFIX + "MemberList") ? Capability.READ : Capability.WRITE;
    }
    if (fullMethodName.startsWith(KV_PREFIX)) {
      return fullMethodName.equals(KV_PREFIX + "Range") ? Capability.READ : Capability.WRITE;
    }
    if (fullMethodName.startsWith(LEASE_PREFIX)) {
      return switch (fullMethodName) {
        case LEASE_PREFIX + "LeaseTimeToLive", LEASE_PREFIX + "LeaseLeases" -> Capability.READ;
        default -> Capability.WRITE;
      };
    }
    return fullMethodName.startsWith(WATCH_PREFIX) ? Capability.HISTORY_WATCH : null;
  }

  private static Optional<Status> unavailable(String description) {
    return Optional.of(Status.UNAVAILABLE.withDescription(description));
  }
}
