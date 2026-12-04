package io.etcdhbase.server;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Owns runtime lifecycle and the health facts used to project process and table-group readiness. */
final class RuntimeLifecycle {
  enum Phase { STARTING, AUTH_READY, RECOVERING, SERVING, DEGRADED, DRAINING, STOPPED }
  enum Capability { READ, WRITE, HISTORY_WATCH }
  enum Degradation { AUTH_UNAVAILABLE, BACKEND_UNAVAILABLE, PROCESS_UNRESPONSIVE }
  enum Readiness {
    READY, NOT_REPORTED, UNKNOWN_GROUP, STARTING, AUTH_UNAVAILABLE, AUTH_READY, RECOVERING,
    DEGRADED, DRAINING, STOPPED, SCHEMA_UNAVAILABLE, IDENTITY_UNAVAILABLE,
    RECOVERY_UNAVAILABLE, OWNER_UNAVAILABLE, HISTORY_UNAVAILABLE, CAPACITY_UNAVAILABLE
  }

  record RuntimeHealth(boolean authenticationReady, boolean dataReady) {}

  /** Sampled by the lifecycle health observer, away from the RPC admission path. */
  @FunctionalInterface
  interface RuntimeHealthSource {
    RuntimeHealth current();
  }

  @FunctionalInterface
  interface HealthPollingFactory {
    HealthPollingHandle start(Runnable refresh);
  }

  @FunctionalInterface
  interface HealthPollingHandle {
    void stop();
  }

  private static final class HealthMonitor {
    private final RuntimeHealthSource source;
    private boolean dataWasReady;

    private HealthMonitor(RuntimeHealthSource source) {
      this.source = source;
    }
  }

  private record HealthObservation(String group, HealthMonitor monitor) {}

  private record PublishedState(Snapshot snapshot, Map<String, GroupSnapshot> groupSnapshots) {
    private PublishedState {
      Objects.requireNonNull(snapshot, "snapshot");
      groupSnapshots = Map.copyOf(Objects.requireNonNull(groupSnapshots, "groupSnapshots"));
    }
  }

  // Keep synchronized owner and lease-time checks off RPC threads while refreshing readiness often.
  private static final long HEALTH_REFRESH_INTERVAL_MILLIS = 250;

  private static final List<Readiness> READINESS_PRIORITY = List.of(
      Readiness.UNKNOWN_GROUP,
      Readiness.STARTING,
      Readiness.AUTH_UNAVAILABLE,
      Readiness.AUTH_READY,
      Readiness.RECOVERING,
      Readiness.DEGRADED,
      Readiness.DRAINING,
      Readiness.STOPPED,
      Readiness.SCHEMA_UNAVAILABLE,
      Readiness.IDENTITY_UNAVAILABLE,
      Readiness.RECOVERY_UNAVAILABLE,
      Readiness.OWNER_UNAVAILABLE,
      Readiness.HISTORY_UNAVAILABLE,
      Readiness.CAPACITY_UNAVAILABLE,
      Readiness.NOT_REPORTED);

  /** An immutable point-in-time view; callers must not use it as a lock across admission. */
  record Snapshot(long revision, Phase phase, Phase lastActivePhase,
      Set<Degradation> degradations, Set<String> authReadyGroups,
      Map<String, Map<Capability, Set<Readiness>>> groups) {
    Snapshot {
      if (revision < 0) throw new IllegalArgumentException("revision must not be negative");
      Objects.requireNonNull(phase, "phase");
      Objects.requireNonNull(lastActivePhase, "lastActivePhase");
      if (lastActivePhase == Phase.DEGRADED || lastActivePhase == Phase.DRAINING
          || lastActivePhase == Phase.STOPPED) {
        throw new IllegalArgumentException("last active phase must be a running phase");
      }
      degradations = Set.copyOf(Objects.requireNonNull(degradations, "degradations"));
      authReadyGroups = Set.copyOf(Objects.requireNonNull(authReadyGroups, "authReadyGroups"));
      groups = immutableGroups(groups);
      if (!groups.keySet().containsAll(authReadyGroups)) {
        throw new IllegalArgumentException("authentication readiness references an unknown group");
      }
    }

    boolean live() {
      return phase != Phase.STOPPED && !degradations.contains(Degradation.PROCESS_UNRESPONSIVE);
    }

    boolean authReachable() {
      return !authReadyGroups.isEmpty() && phase != Phase.STOPPED && lastActivePhase != Phase.STARTING
          && !degradations.contains(Degradation.AUTH_UNAVAILABLE)
          && !degradations.contains(Degradation.PROCESS_UNRESPONSIVE);
    }

    boolean authReachable(String group) {
      Objects.requireNonNull(group, "group");
      return authReadyGroups.contains(group) && phase != Phase.STOPPED
          && !degradations.contains(Degradation.AUTH_UNAVAILABLE)
          && !degradations.contains(Degradation.PROCESS_UNRESPONSIVE);
    }

    boolean allDataReady() {
      return phase == Phase.SERVING && allDataCapabilitiesReady();
    }

    private boolean allDataCapabilitiesReady() {
      return !groups.isEmpty()
          && authReadyGroups.containsAll(groups.keySet())
          && groups.values().stream()
              .allMatch(capabilities -> capabilities.values().stream().allMatch(Set::isEmpty));
    }

    Readiness readiness(String group, Capability capability) {
      Objects.requireNonNull(group, "group");
      Objects.requireNonNull(capability, "capability");
      Map<Capability, Set<Readiness>> facts = groups.get(group);
      if (facts == null) return Readiness.UNKNOWN_GROUP;
      Set<Readiness> reasons = RuntimeLifecycle.readinessReasons(
          phase, authReadyGroups.contains(group), facts, capability);
      if (reasons.isEmpty()) return Readiness.READY;
      for (Readiness candidate : READINESS_PRIORITY) {
        if (reasons.contains(candidate)) return candidate;
      }
      throw new IllegalStateException("readiness has no reported reason");
    }

    Set<Readiness> readinessReasons(String group, Capability capability) {
      Objects.requireNonNull(group, "group");
      Objects.requireNonNull(capability, "capability");
      Map<Capability, Set<Readiness>> facts = groups.get(group);
      if (facts == null) return Set.of(Readiness.UNKNOWN_GROUP);
      return RuntimeLifecycle.readinessReasons(
          phase, authReadyGroups.contains(group), facts, capability);
    }
  }

  /** Per-group immutable view for the RPC admission hot path. */
  record GroupSnapshot(long revision, Phase phase, Set<Degradation> degradations,
      boolean authenticationReady, Map<Capability, Set<Readiness>> capabilities) {
    GroupSnapshot {
      if (revision < 0) throw new IllegalArgumentException("revision must not be negative");
      Objects.requireNonNull(phase, "phase");
      degradations = Set.copyOf(Objects.requireNonNull(degradations, "degradations"));
      capabilities = immutableCapabilities(capabilities);
    }

    boolean authReachable() {
      return authenticationReady && phase != Phase.STOPPED
          && !degradations.contains(Degradation.AUTH_UNAVAILABLE)
          && !degradations.contains(Degradation.PROCESS_UNRESPONSIVE);
    }

    boolean capabilityReady(Capability capability) {
      Set<Readiness> issues = capabilities.get(Objects.requireNonNull(capability, "capability"));
      return authenticationReady && issues != null && issues.isEmpty()
          && degradations.isEmpty();
    }

    Readiness readiness(Capability capability) {
      Objects.requireNonNull(capability, "capability");
      return RuntimeLifecycle.readiness(
          phase, authenticationReady, capabilities, capability);
    }
  }

  private long revision;
  private Phase phase = Phase.STARTING;
  private Phase lastActivePhase = Phase.STARTING;
  private final Set<Degradation> degradations = EnumSet.noneOf(Degradation.class);
  private final Set<String> authReadyGroups = new HashSet<>();
  private final Map<String, EnumMap<Capability, EnumSet<Readiness>>> groups = new HashMap<>();
  private final Map<String, HealthMonitor> healthMonitors = new HashMap<>();
  private final HealthPollingFactory healthPollingFactory;
  private HealthPollingHandle healthPollingHandle;
  private boolean acceptingRequests = true;
  private volatile PublishedState publishedState;

  RuntimeLifecycle(Set<String> tableGroups) {
    this(tableGroups, RuntimeLifecycle::startHealthPolling);
  }

  RuntimeLifecycle(Set<String> tableGroups, HealthPollingFactory healthPollingFactory) {
    Objects.requireNonNull(tableGroups, "tableGroups");
    this.healthPollingFactory = Objects.requireNonNull(healthPollingFactory, "healthPollingFactory");
    for (String group : Set.copyOf(tableGroups)) {
      if (group.isBlank()) throw new IllegalArgumentException("table group must not be blank");
      var facts = new EnumMap<Capability, EnumSet<Readiness>>(Capability.class);
      for (Capability capability : Capability.values()) {
        facts.put(capability, EnumSet.of(Readiness.NOT_REPORTED));
      }
      groups.put(group, facts);
    }
    publishSnapshot();
  }

  Snapshot snapshot() { return publishedState.snapshot(); }

  GroupSnapshot groupSnapshot(String group) {
    Objects.requireNonNull(group, "group");
    PublishedState state = publishedState;
    GroupSnapshot snapshot = state.groupSnapshots().get(group);
    if (snapshot != null) return snapshot;
    Snapshot process = state.snapshot();
    return new GroupSnapshot(process.revision(), process.phase(), process.degradations(), false, Map.of());
  }

  boolean live() { return publishedState.snapshot().live(); }

  synchronized boolean acceptsRequestsDuringDrain() { return acceptingRequests; }

  private Snapshot snapshotCurrent() {
    Map<String, Map<Capability, Set<Readiness>>> copy = new HashMap<>();
    groups.forEach((group, facts) -> {
      var capabilities = new EnumMap<Capability, Set<Readiness>>(Capability.class);
      facts.forEach((capability, reasons) -> capabilities.put(capability, Set.copyOf(reasons)));
      copy.put(group, Map.copyOf(capabilities));
    });
    return new Snapshot(revision, phase, lastActivePhase, degradations, authReadyGroups, copy);
  }

  private void publishSnapshot() {
    Snapshot snapshot = snapshotCurrent();
    Map<String, GroupSnapshot> groupSnapshots = new HashMap<>();
    snapshot.groups().forEach((group, capabilities) -> groupSnapshots.put(group,
        new GroupSnapshot(snapshot.revision(), snapshot.phase(), snapshot.degradations(),
            snapshot.authReadyGroups().contains(group), capabilities)));
    publishedState = new PublishedState(snapshot, groupSnapshots);
  }

  private boolean allDataCapabilitiesReadyCurrent() {
    return !groups.isEmpty()
        && authReadyGroups.containsAll(groups.keySet())
        && groups.values().stream()
            .allMatch(capabilities -> capabilities.values().stream().allMatch(Set::isEmpty));
  }

  private static HealthPollingHandle startHealthPolling(Runnable refresh) {
    var executor = new ScheduledThreadPoolExecutor(1, task -> {
      Thread thread = new Thread(task, "etcd-hbase-runtime-health");
      thread.setDaemon(true);
      return thread;
    });
    executor.setRemoveOnCancelPolicy(true);
    executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    executor.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
    try {
      executor.scheduleWithFixedDelay(refresh, HEALTH_REFRESH_INTERVAL_MILLIS,
          HEALTH_REFRESH_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
    } catch (RuntimeException | Error failure) {
      executor.shutdownNow();
      throw failure;
    }
    return () -> executor.shutdownNow();
  }

  synchronized void monitorGroupHealth(String group, RuntimeHealthSource source) {
    Objects.requireNonNull(group, "group");
    Objects.requireNonNull(source, "source");
    if (!groups.containsKey(group)) throw new IllegalArgumentException("unknown table group: " + group);
    if (phase != Phase.RECOVERING && phase != Phase.SERVING) {
      throw new IllegalStateException("cannot monitor group health in " + phase);
    }
    HealthMonitor monitor = new HealthMonitor(source);
    monitor.dataWasReady = groups.get(group).values().stream().anyMatch(issues -> issues.isEmpty());
    if (healthMonitors.putIfAbsent(group, monitor) != null) {
      throw new IllegalStateException("runtime health is already monitored for " + group);
    }
    if (healthPollingHandle == null) {
      try {
        healthPollingHandle = Objects.requireNonNull(
            healthPollingFactory.start(this::refreshMonitoredGroups), "health polling handle");
      } catch (RuntimeException | Error failure) {
        healthMonitors.remove(group, monitor);
        throw failure;
      }
    }
  }

  void refreshGroupHealth(String group) {
    Objects.requireNonNull(group, "group");
    for (HealthObservation observation : beginHealthObservations(group)) {
      observeHealth(observation);
    }
  }

  private void refreshMonitoredGroups() {
    for (HealthObservation observation : beginHealthObservations(null)) {
      observeHealth(observation);
    }
  }

  private synchronized List<HealthObservation> beginHealthObservations(String group) {
    if (phase != Phase.RECOVERING && phase != Phase.SERVING) return List.of();
    if (group != null) {
      HealthMonitor monitor = healthMonitors.get(group);
      return monitor == null ? List.of() : List.of(nextHealthObservation(group, monitor));
    }
    return healthMonitors.entrySet().stream()
        .map(entry -> nextHealthObservation(entry.getKey(), entry.getValue())).toList();
  }

  private static HealthObservation nextHealthObservation(String group, HealthMonitor monitor) {
    return new HealthObservation(group, monitor);
  }

  private void observeHealth(HealthObservation observation) {
    // Serialize sample and apply per group so an older read cannot overwrite a later one.
    synchronized (observation.monitor()) {
      synchronized (this) {
        if (healthMonitors.get(observation.group()) != observation.monitor()
            || (phase != Phase.RECOVERING && phase != Phase.SERVING)) {
          return;
        }
      }
      RuntimeHealth health;
      try {
        health = Objects.requireNonNull(observation.monitor().source.current(), "runtime health");
      } catch (RuntimeException failure) {
        health = new RuntimeHealth(false, false);
      }
      applyHealth(observation, health);
    }
  }

  private synchronized void applyHealth(HealthObservation observation, RuntimeHealth health) {
    HealthMonitor monitor = healthMonitors.get(observation.group());
    if (monitor != observation.monitor()
        || (phase != Phase.RECOVERING && phase != Phase.SERVING)) {
      return;
    }

    long previousRevision = revision;
    boolean authChanged = health.authenticationReady()
        ? authReadyGroups.add(observation.group())
        : authReadyGroups.remove(observation.group());
    if (authChanged) revision = nextRevision();

    boolean dataReady = health.authenticationReady() && health.dataReady();
    for (Capability capability : Capability.values()) {
      EnumSet<Readiness> issues = groups.get(observation.group()).get(capability);
      if (dataReady) {
        monitor.dataWasReady = true;
        if (issues.contains(Readiness.RECOVERY_UNAVAILABLE)) {
          clearGroupIssueInternal(revision, observation.group(), capability,
              Readiness.RECOVERY_UNAVAILABLE);
        }
        if (issues.contains(Readiness.NOT_REPORTED)) {
          reportInternal(revision, observation.group(), capability, Readiness.READY);
        }
      } else if (monitor.dataWasReady) {
        reportInternal(revision, observation.group(), capability, Readiness.RECOVERY_UNAVAILABLE);
      }
    }
    if (phase == Phase.RECOVERING && allDataCapabilitiesReadyCurrent()) {
      transitionInternal(revision, Phase.SERVING);
    }
    if (revision != previousRevision) publishSnapshot();
  }

  /**
   * Every mutation is based on an observed revision. A stale caller must reobserve its component;
   * replaying an old success could otherwise reopen readiness after a newer failure.
   */
  synchronized void transition(long expectedRevision, Phase next) {
    transitionInternal(expectedRevision, next);
    publishSnapshot();
  }

  private void transitionInternal(long expectedRevision, Phase next) {
    requireRevision(expectedRevision);
    Objects.requireNonNull(next, "next");
    if (next == Phase.SERVING && groups.isEmpty()) {
      throw new IllegalStateException("cannot serve without configured table groups");
    }
    if (!allowed(next)) {
      throw new IllegalStateException("invalid lifecycle transition: " + phase + " -> " + next);
    }
    long nextRevision = nextRevision();
    if (next == Phase.RECOVERING) resetGroupReadiness();
    phase = next;
    if (next != Phase.DEGRADED && next != Phase.DRAINING && next != Phase.STOPPED) {
      lastActivePhase = next;
    }
    revision = nextRevision;
  }

  synchronized void authenticationReady(String group) {
    long previousRevision = revision;
    Objects.requireNonNull(group, "group");
    if (!groups.containsKey(group)) throw new IllegalArgumentException("unknown table group: " + group);
    if (phase == Phase.STARTING) {
      transitionInternal(revision, Phase.AUTH_READY);
    } else if (phase != Phase.AUTH_READY && phase != Phase.RECOVERING && phase != Phase.SERVING) {
      throw new IllegalStateException("cannot report authentication readiness in " + phase);
    }
    if (authReadyGroups.add(group)) revision = nextRevision();
    if (phase == Phase.RECOVERING && allDataCapabilitiesReadyCurrent()) {
      transitionInternal(revision, Phase.SERVING);
    }
    if (revision != previousRevision) publishSnapshot();
  }

  synchronized void beginRecovery() {
    if (phase == Phase.AUTH_READY) {
      transitionInternal(revision, Phase.RECOVERING);
      publishSnapshot();
    }
  }

  synchronized void reportGroupReady(String group) {
    long previousRevision = revision;
    if (phase != Phase.RECOVERING && phase != Phase.SERVING) {
      throw new IllegalStateException("cannot report group readiness in " + phase);
    }
    if (!groups.containsKey(group)) throw new IllegalArgumentException("unknown table group: " + group);
    for (Capability capability : Capability.values()) {
      reportInternal(revision, group, capability, Readiness.READY);
    }
    if (phase == Phase.RECOVERING && allDataCapabilitiesReadyCurrent()) {
      transitionInternal(revision, Phase.SERVING);
    }
    if (revision != previousRevision) publishSnapshot();
  }

  synchronized void reportGroupUnavailable(String group, Readiness issue) {
    long previousRevision = revision;
    if (phase != Phase.RECOVERING && phase != Phase.SERVING) {
      throw new IllegalStateException("cannot report group health in " + phase);
    }
    if (!groups.containsKey(group)) throw new IllegalArgumentException("unknown table group: " + group);
    Objects.requireNonNull(issue, "issue");
    if (!isGroupIssue(issue)) {
      throw new IllegalArgumentException("not a group issue: " + issue);
    }
    for (Capability capability : Capability.values()) {
      reportInternal(revision, group, capability, issue);
    }
    if (revision != previousRevision) publishSnapshot();
  }

  synchronized void beginDraining() {
    beginDraining(true);
  }

  synchronized void beginDrainingAndStopAcceptingRequests() {
    beginDraining(false);
  }

  private void beginDraining(boolean acceptRequests) {
    long previousRevision = revision;
    if (phase != Phase.DRAINING && phase != Phase.STOPPED) {
      transitionInternal(revision, Phase.DRAINING);
      acceptingRequests = acceptRequests;
    } else if (!acceptRequests) {
      acceptingRequests = false;
    }
    if (revision != previousRevision) publishSnapshot();
    stopHealthPolling();
  }

  synchronized void stopAcceptingRequests() {
    acceptingRequests = false;
  }

  synchronized void stopped() {
    if (phase == Phase.DRAINING) {
      transitionInternal(revision, Phase.STOPPED);
      publishSnapshot();
    }
  }

  synchronized void degrade(long expectedRevision, Degradation cause) {
    requireRevision(expectedRevision);
    Objects.requireNonNull(cause, "cause");
    if (phase == Phase.STOPPED || degradations.contains(cause)) {
      throw new IllegalStateException("cannot add degradation " + cause + " in " + phase);
    }
    long nextRevision = nextRevision();
    degradations.add(cause);
    if (phase != Phase.DRAINING) phase = Phase.DEGRADED;
    revision = nextRevision;
    publishSnapshot();
  }

  synchronized void clearDegradation(long expectedRevision, Degradation cause) {
    requireRevision(expectedRevision);
    Objects.requireNonNull(cause, "cause");
    if ((phase != Phase.DEGRADED && phase != Phase.DRAINING) || !degradations.contains(cause)) {
      throw new IllegalStateException("cannot clear degradation " + cause + " in " + phase);
    }
    long nextRevision = nextRevision();
    degradations.remove(cause);
    revision = nextRevision;
    publishSnapshot();
  }

  /**
   * READY only clears the initial NOT_REPORTED marker. Clear a reported issue by its own code
   * after every source represented by that code has recovered.
   */
  synchronized void report(long expectedRevision, String group, Capability capability, Readiness fact) {
    long previousRevision = revision;
    reportInternal(expectedRevision, group, capability, fact);
    if (revision != previousRevision) publishSnapshot();
  }

  private void reportInternal(long expectedRevision, String group, Capability capability,
      Readiness fact) {
    requireRevision(expectedRevision);
    Objects.requireNonNull(group, "group");
    Objects.requireNonNull(capability, "capability");
    Objects.requireNonNull(fact, "fact");
    if (phase != Phase.RECOVERING && phase != Phase.SERVING) {
      throw new IllegalStateException("cannot report group health in " + phase);
    }
    EnumMap<Capability, EnumSet<Readiness>> facts = groups.get(group);
    if (facts == null) throw new IllegalArgumentException("unknown table group: " + group);
    if (fact != Readiness.READY && !isGroupIssue(fact)) {
      throw new IllegalArgumentException("not a group health fact: " + fact);
    }
    EnumSet<Readiness> issues = facts.get(capability);
    boolean changed = fact == Readiness.READY
        ? issues.contains(Readiness.NOT_REPORTED)
        : !issues.contains(fact);
    if (changed) {
      long nextRevision = nextRevision();
      if (fact == Readiness.READY) issues.remove(Readiness.NOT_REPORTED);
      else issues.add(fact);
      revision = nextRevision;
    }
  }

  /** Clears one reported issue without allowing another success to hide remaining blockers. */
  synchronized void clearGroupIssue(long expectedRevision, String group, Capability capability,
      Readiness issue) {
    clearGroupIssueInternal(expectedRevision, group, capability, issue);
    publishSnapshot();
  }

  private void clearGroupIssueInternal(long expectedRevision, String group, Capability capability,
      Readiness issue) {
    requireRevision(expectedRevision);
    Objects.requireNonNull(group, "group");
    Objects.requireNonNull(capability, "capability");
    Objects.requireNonNull(issue, "issue");
    if (phase != Phase.RECOVERING && phase != Phase.SERVING) {
      throw new IllegalStateException("cannot clear group health in " + phase);
    }
    EnumMap<Capability, EnumSet<Readiness>> facts = groups.get(group);
    if (facts == null) throw new IllegalArgumentException("unknown table group: " + group);
    if (!isGroupIssue(issue)) throw new IllegalArgumentException("not a group issue: " + issue);
    EnumSet<Readiness> issues = facts.get(capability);
    if (!issues.contains(issue)) {
      throw new IllegalStateException("group issue was not reported: " + issue);
    }
    long nextRevision = nextRevision();
    issues.remove(issue);
    revision = nextRevision;
  }

  private void stopHealthPolling() {
    HealthPollingHandle current = healthPollingHandle;
    healthPollingHandle = null;
    if (current != null) current.stop();
  }

  private void resetGroupReadiness() {
    groups.values().forEach(facts ->
        facts.replaceAll((capability, issues) -> EnumSet.of(Readiness.NOT_REPORTED)));
  }

  private void requireRevision(long expectedRevision) {
    if (revision != expectedRevision) {
      throw new IllegalStateException(
          "stale lifecycle revision: expected " + expectedRevision + ", current " + revision);
    }
  }

  private long nextRevision() {
    return Math.incrementExact(revision);
  }

  private boolean allowed(Phase next) {
    if (next == Phase.DRAINING) return phase != Phase.DRAINING && phase != Phase.STOPPED;
    return switch (phase) {
      case STARTING -> next == Phase.AUTH_READY;
      case AUTH_READY -> next == Phase.RECOVERING;
      case RECOVERING -> next == Phase.SERVING;
      case SERVING, STOPPED -> false;
      case DEGRADED -> degradations.isEmpty()
          && next == (lastActivePhase == Phase.STARTING ? Phase.STARTING : Phase.AUTH_READY);
      case DRAINING -> next == Phase.STOPPED;
    };
  }

  private static boolean isGroupIssue(Readiness fact) {
    return switch (fact) {
      case SCHEMA_UNAVAILABLE, IDENTITY_UNAVAILABLE, RECOVERY_UNAVAILABLE, OWNER_UNAVAILABLE,
          HISTORY_UNAVAILABLE, CAPACITY_UNAVAILABLE -> true;
      default -> false;
    };
  }

  private static Readiness readiness(Phase phase, boolean authenticationReady,
      Map<Capability, Set<Readiness>> capabilities, Capability capability) {
    Set<Readiness> reasons = readinessReasons(
        phase, authenticationReady, capabilities, capability);
    if (reasons.isEmpty()) return Readiness.READY;
    for (Readiness candidate : READINESS_PRIORITY) {
      if (reasons.contains(candidate)) return candidate;
    }
    throw new IllegalStateException("readiness has no reported reason");
  }

  private static Set<Readiness> readinessReasons(Phase phase, boolean authenticationReady,
      Map<Capability, Set<Readiness>> capabilities, Capability capability) {
    Set<Readiness> reported = capabilities.get(capability);
    if (reported == null) return Set.of(Readiness.UNKNOWN_GROUP);
    return switch (phase) {
      case STARTING -> Set.of(Readiness.STARTING);
      case AUTH_READY -> authenticationReady
          ? Set.of(Readiness.AUTH_READY) : Set.of(Readiness.AUTH_UNAVAILABLE);
      case RECOVERING -> {
        if (!authenticationReady) yield Set.of(Readiness.AUTH_UNAVAILABLE);
        yield reported.equals(Set.of(Readiness.NOT_REPORTED))
            ? Set.of(Readiness.RECOVERING)
            : reported.stream().filter(value -> value != Readiness.NOT_REPORTED)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
      }
      case DEGRADED -> Set.of(Readiness.DEGRADED);
      case DRAINING -> Set.of(Readiness.DRAINING);
      case STOPPED -> Set.of(Readiness.STOPPED);
      case SERVING -> authenticationReady ? reported : Set.of(Readiness.AUTH_UNAVAILABLE);
    };
  }

  private static Map<Capability, Set<Readiness>> immutableCapabilities(
      Map<Capability, Set<Readiness>> capabilities) {
    Objects.requireNonNull(capabilities, "capabilities");
    if (capabilities.isEmpty()) return Map.of();
    var copy = new EnumMap<Capability, Set<Readiness>>(Capability.class);
    for (Capability capability : Capability.values()) {
      Set<Readiness> reasons = capabilities.get(capability);
      if (reasons == null) {
        throw new IllegalArgumentException("missing group capability " + capability);
      }
      copy.put(capability, Set.copyOf(reasons));
    }
    if (capabilities.size() != Capability.values().length) {
      throw new IllegalArgumentException("unexpected table-group capability");
    }
    return Map.copyOf(copy);
  }

  private static Map<String, Map<Capability, Set<Readiness>>> immutableGroups(
      Map<String, Map<Capability, Set<Readiness>>> groups) {
    Objects.requireNonNull(groups, "groups");
    Map<String, Map<Capability, Set<Readiness>>> copy = new HashMap<>();
    groups.forEach((group, capabilities) -> {
      Objects.requireNonNull(group, "group");
      Objects.requireNonNull(capabilities, "capabilities");
      var capabilityCopy = new EnumMap<Capability, Set<Readiness>>(Capability.class);
      for (Capability capability : Capability.values()) {
        Set<Readiness> reasons = capabilities.get(capability);
        if (reasons == null) {
          throw new IllegalArgumentException("missing group capability " + capability);
        }
        capabilityCopy.put(capability, Set.copyOf(reasons));
      }
      if (capabilities.size() != Capability.values().length) {
        throw new IllegalArgumentException("unexpected table-group capability");
      }
      copy.put(group, Map.copyOf(capabilityCopy));
    });
    return Map.copyOf(copy);
  }
}
