package io.etcdhbase.server;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Owns runtime lifecycle and the health facts used to project process and table-group readiness. */
final class RuntimeLifecycle {
  enum Phase { STARTING, AUTH_READY, RECOVERING, SERVING, DEGRADED, DRAINING, STOPPED }
  enum Capability { READ, WRITE, HISTORY_WATCH }
  enum Degradation { AUTH_UNAVAILABLE, BACKEND_UNAVAILABLE, PROCESS_UNRESPONSIVE }
  enum Readiness {
    READY, NOT_REPORTED, UNKNOWN_GROUP, STARTING, AUTH_READY, RECOVERING, DEGRADED, DRAINING,
    STOPPED, SCHEMA_UNAVAILABLE, IDENTITY_UNAVAILABLE, RECOVERY_UNAVAILABLE, OWNER_UNAVAILABLE,
    HISTORY_UNAVAILABLE, CAPACITY_UNAVAILABLE
  }

  private static final List<Readiness> READINESS_PRIORITY = List.of(
      Readiness.UNKNOWN_GROUP,
      Readiness.STARTING,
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
      Set<Degradation> degradations, Map<String, Map<Capability, Set<Readiness>>> groups) {
    Snapshot {
      if (revision < 0) throw new IllegalArgumentException("revision must not be negative");
      Objects.requireNonNull(phase, "phase");
      Objects.requireNonNull(lastActivePhase, "lastActivePhase");
      if (lastActivePhase == Phase.DEGRADED || lastActivePhase == Phase.DRAINING
          || lastActivePhase == Phase.STOPPED) {
        throw new IllegalArgumentException("last active phase must be a running phase");
      }
      degradations = Set.copyOf(Objects.requireNonNull(degradations, "degradations"));
      groups = immutableGroups(groups);
    }

    boolean live() {
      return phase != Phase.STOPPED && !degradations.contains(Degradation.PROCESS_UNRESPONSIVE);
    }

    boolean authReachable() {
      return phase != Phase.STOPPED && lastActivePhase != Phase.STARTING
          && !degradations.contains(Degradation.AUTH_UNAVAILABLE)
          && !degradations.contains(Degradation.PROCESS_UNRESPONSIVE);
    }

    Readiness readiness(String group, Capability capability) {
      Set<Readiness> reasons = readinessReasons(group, capability);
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
      return switch (phase) {
        case STARTING -> Set.of(Readiness.STARTING);
        case AUTH_READY -> Set.of(Readiness.AUTH_READY);
        case RECOVERING -> Set.of(Readiness.RECOVERING);
        case DEGRADED -> Set.of(Readiness.DEGRADED);
        case DRAINING -> Set.of(Readiness.DRAINING);
        case STOPPED -> Set.of(Readiness.STOPPED);
        case SERVING -> facts.get(capability);
      };
    }
  }

  private long revision;
  private Phase phase = Phase.STARTING;
  private Phase lastActivePhase = Phase.STARTING;
  private final Set<Degradation> degradations = EnumSet.noneOf(Degradation.class);
  private final Map<String, EnumMap<Capability, EnumSet<Readiness>>> groups = new HashMap<>();

  RuntimeLifecycle(Set<String> tableGroups) {
    Objects.requireNonNull(tableGroups, "tableGroups");
    for (String group : Set.copyOf(tableGroups)) {
      if (group.isBlank()) throw new IllegalArgumentException("table group must not be blank");
      var facts = new EnumMap<Capability, EnumSet<Readiness>>(Capability.class);
      for (Capability capability : Capability.values()) {
        facts.put(capability, EnumSet.of(Readiness.NOT_REPORTED));
      }
      groups.put(group, facts);
    }
  }

  synchronized Snapshot snapshot() {
    Map<String, Map<Capability, Set<Readiness>>> copy = new HashMap<>();
    groups.forEach((group, facts) -> {
      var capabilities = new EnumMap<Capability, Set<Readiness>>(Capability.class);
      facts.forEach((capability, reasons) -> capabilities.put(capability, Set.copyOf(reasons)));
      copy.put(group, Map.copyOf(capabilities));
    });
    return new Snapshot(revision, phase, lastActivePhase, degradations, copy);
  }

  /**
   * Every mutation is based on an observed revision. A stale caller must reobserve its component;
   * replaying an old success could otherwise reopen readiness after a newer failure.
   */
  synchronized void transition(long expectedRevision, Phase next) {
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
  }

  /**
   * READY only clears the initial NOT_REPORTED marker. Clear a reported issue by its own code
   * after every source represented by that code has recovered.
   */
  synchronized void report(long expectedRevision, String group, Capability capability, Readiness fact) {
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
        if (reasons == null) throw new IllegalArgumentException("missing group capability " + capability);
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
