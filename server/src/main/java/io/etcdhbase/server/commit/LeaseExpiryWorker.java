package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.MutationOperationEnvelope;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.lease.LeaseExpiryStepCommand;
import io.etcdhbase.core.lease.LeaseTimeObservation;
import io.etcdhbase.core.lease.LeaseTimeSource;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.time.Duration;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/** Runs a single bounded expiry step at a time while this table-group runtime owns M2. */
public final class LeaseExpiryWorker {
  private static final long IDLE_POLL_MILLIS = 1_000;
  private static final long PROGRESS_DELAY_MILLIS = 20;
  private static final long RETRY_DELAY_MILLIS = 250;
  private static final Executor CLEANUP = task -> Thread.ofVirtual().name("m4-expiry-cleanup").start(task);

  private final Object lock = new Object();
  private final Object stepAttemptLock = new Object();
  private final String tableGroup;
  private final ByteKey authorizationDigest;
  private final ByteKey checkpointPrefix = LeaseExpiryCheckpoint.routePrefix();
  private final int bucketCount;
  private final long timeoutMillis;
  private final CommitControlStore control;
  private final SystemRecordStore records;
  private final M3OwnerLease owner;
  private final MutationRelay relay;
  private final AuthorizedBackendIdentity identity;
  private final LeaseTimeSource time;
  private final BudgetManager budgets;
  private final BudgetManager.Reservation reservation;
  private final Executor worker;
  private final ScheduledExecutorService timer;
  private final Clock clock;
  private final RequestMetrics metrics;
  private final AtomicBoolean clockHealthy = new AtomicBoolean(true);
  private final AtomicBoolean checkpointHealthy = new AtomicBoolean(false);
  private final AtomicLong checkpointOwnerEpoch = new AtomicLong(-1);
  private final AtomicLong standbyClosureLowerBound = new AtomicLong(-1);
  private final AtomicReference<String> readinessProgress = new AtomicReference<>("not-started");
  private final AtomicReference<String> lastStepOutcome = new AtomicReference<>("none");
  private StepAttempt stepAttempt;
  private final CompletableFuture<Void> initialReadiness = new CompletableFuture<>();
  private final CompletableFuture<Void> drained = new CompletableFuture<>();
  private ScheduledFuture<?> scheduled;
  private RequestScope activeScope;
  private boolean cycleOutstanding;
  private boolean running;
  private boolean initialExpiryClosureComplete;
  private long initialExpiryClosureOwnerEpoch = -1;
  private long lastIdleWindowStart = -1;

  private final Optional<BiFunction<CommitOwnerService.OwnerToken, RequestScope,
      CompletableFuture<Void>>> publicationRecovery;

  public LeaseExpiryWorker(String tableGroup, ByteKey authorizationDigest, int bucketCount,
      long timeoutMillis, CommitControlStore control, SystemRecordStore records,
      M3OwnerLease owner, MutationRelay relay, AuthorizedBackendIdentity identity,
      LeaseTimeSource time, BudgetManager budgets, BudgetManager.Reservation reservation,
      Executor worker, ScheduledExecutorService timer, Clock clock, RequestMetrics metrics) {
    this(tableGroup, authorizationDigest, bucketCount, timeoutMillis, control, records, owner, relay,
        identity, time, budgets, reservation, worker, timer, clock, metrics, Optional.empty());
  }

  LeaseExpiryWorker(String tableGroup, ByteKey authorizationDigest, int bucketCount,
      long timeoutMillis, CommitControlStore control, SystemRecordStore records,
      M3OwnerLease owner, MutationRelay relay, AuthorizedBackendIdentity identity,
      LeaseTimeSource time, BudgetManager budgets, BudgetManager.Reservation reservation,
      Executor worker, ScheduledExecutorService timer, Clock clock, RequestMetrics metrics,
      Optional<BiFunction<CommitOwnerService.OwnerToken, RequestScope, CompletableFuture<Void>>>
          publicationRecovery) {
    this.publicationRecovery = Objects.requireNonNull(publicationRecovery, "publicationRecovery");

    this.tableGroup = Objects.requireNonNull(tableGroup, "tableGroup");
    this.authorizationDigest = Objects.requireNonNull(authorizationDigest, "authorizationDigest");
    this.control = Objects.requireNonNull(control, "control");
    this.records = Objects.requireNonNull(records, "records");
    this.owner = Objects.requireNonNull(owner, "owner");
    this.relay = Objects.requireNonNull(relay, "relay");
    this.identity = Objects.requireNonNull(identity, "identity");
    this.time = Objects.requireNonNull(time, "time");
    this.budgets = Objects.requireNonNull(budgets, "budgets");
    this.reservation = Objects.requireNonNull(reservation, "reservation");
    this.worker = Objects.requireNonNull(worker, "worker");
    this.timer = Objects.requireNonNull(timer, "timer");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    if (tableGroup.isBlank() || authorizationDigest.length() != 32 || bucketCount < 1
        || bucketCount > 65_536 || timeoutMillis < 1 || timeoutMillis > 300_000
        || !identity.scope().tableGroupId().equals(tableGroup)
        || !identity.allowedTableGroupIds().contains(tableGroup)) {
      throw new IllegalArgumentException("invalid Lease expiry worker configuration");
    }
    this.bucketCount = bucketCount;
    this.timeoutMillis = timeoutMillis;
    try {
      clockHealthy.set(observeClock().healthy());
    } catch (RuntimeException unavailable) {
      clockHealthy.set(false);
    }
  }

  public void start() {
    synchronized (lock) {
      if (running || drained.isDone()) throw new IllegalStateException("Lease expiry worker cannot start twice");
      running = true;
      readinessProgress.set("scheduled");
      try {
        scheduleLocked(0);
      } catch (RuntimeException | Error failure) {
        running = false;
        throw failure;
      }
    }
  }

  /** A clock failure closes readiness because TTL promises and safe expiry depend on this source. */
  public boolean isReady() {
    synchronized (lock) {
      return clockHealthy.get() && initialExpiryClosureComplete && isDataPathReady();
    }
  }

  /**
   * Data admission requires startup expiry closure and the current owner's verified checkpoint.
   * A standby relies on the active owner for expiry mutation, but still requires a healthy clock
   * before its runtime can serve Lease operations.
   */
  boolean isDataPathReady() {
    synchronized (lock) {
      if (!running || !initialExpiryClosureComplete) return false;
      Optional<CommitOwnerService.OwnerToken> token = owner.currentToken();
      return token.isEmpty() || (initialExpiryClosureOwnerEpoch == token.orElseThrow().epoch()
          && checkpointHealthy.get() && checkpointOwnerEpoch.get() == token.orElseThrow().epoch());
    }
  }

  public boolean isClockHealthy() { return clockHealthy.get(); }

  /** Bounded, non-sensitive startup diagnostics for a failed readiness barrier. */
  String readinessStatus() {
    RequestMetrics.LeaseExpirySnapshot snapshot = metrics.leaseExpiry();
    return readinessProgress.get() + ",checkpointSequence=" + snapshot.checkpointSequence()
        + ",checkpointWindowStop=" + snapshot.windowStopExclusive()
        + ",scanRows=" + snapshot.scanRows() + ",candidates=" + snapshot.candidates()
        + ",revocations=" + snapshot.revocations() + ",retries=" + snapshot.retries()
        + ",lastStep=" + lastStepOutcome.get();
  }

  /** Completes after the first healthy clock and owner/checkpoint inspection. */
  CompletableFuture<Void> initialReadiness() { return initialReadiness.copy(); }

  /** True only after the startup expiry closure proof succeeded. */
  boolean initialReadinessSucceeded() {
    return initialReadiness.isDone() && !initialReadiness.isCompletedExceptionally();
  }

  /** Stops new ticks and cancels only the active unselected owner attempt. */
  public void stop() {
    RequestScope toCancel;
    synchronized (lock) {
      if (!running) {
        if (!cycleOutstanding) drained.complete(null);
        return;
      }
      running = false;
      if (scheduled != null) {
        scheduled.cancel(false);
        scheduled = null;
      }
      toCancel = activeScope;
      if (!cycleOutstanding) drained.complete(null);
    }
    initialReadiness.completeExceptionally(
        new IllegalStateException("Lease expiry worker stopped before becoming ready"));
    if (toCancel != null) toCancel.cancelAsync(CLEANUP);
  }

  public CompletableFuture<Void> drained() { return drained.copy(); }

  private void scheduleLocked(long delayMillis) {
    if (!running || scheduled != null || cycleOutstanding) return;
    scheduled = timer.schedule(this::dispatch, delayMillis, TimeUnit.MILLISECONDS);
  }

  private void dispatch() {
    synchronized (lock) {
      scheduled = null;
      if (!running || cycleOutstanding) return;
      cycleOutstanding = true;
    }
    try {
      worker.execute(this::runCycle);
    } catch (RuntimeException rejected) {
      metrics.recordLeaseExpiryRetry();
      finishCycle(RETRY_DELAY_MILLIS, null, null);
    }
  }

  private void runCycle() {
    Optional<LeaseTimeObservation> observed = observeHealthyClockForCycle();
    if (observed.isEmpty()) return;
    LeaseTimeObservation observation = observed.orElseThrow();
    Optional<CommitOwnerService.OwnerToken> currentOwner = owner.currentToken();
    recordCurrentOwner(currentOwner);
    if (finishReadyStandbyCycle(currentOwner)) return;
    startAdmittedCycle(currentOwner, observation);
  }

  private Optional<LeaseTimeObservation> observeHealthyClockForCycle() {
    readinessProgress.set("observing-clock");
    LeaseTimeObservation observation;
    try {
      observation = observeClock();
    } catch (RuntimeException failure) {
      finishForUnavailableClock();
      return Optional.empty();
    }
    if (!observation.healthy()) {
      finishForUnavailableClock();
      return Optional.empty();
    }
    return Optional.of(observation);
  }

  private void finishForUnavailableClock() {
    clockHealthy.set(false);
    // The last checkpoint proof remains valid for the same owner epoch; only time is unavailable.
    metrics.recordLeaseExpiryRetry();
    finishCycle(IDLE_POLL_MILLIS, null, null);
  }

  private void recordCurrentOwner(Optional<CommitOwnerService.OwnerToken> currentOwner) {
    readinessProgress.set(currentOwner.map(token -> "owner-active-epoch=" + token.epoch())
        .orElse("owner-standby"));
  }

  private boolean finishReadyStandbyCycle(
      Optional<CommitOwnerService.OwnerToken> currentOwner) {
    if (currentOwner.isPresent() || !initialExpiryClosureComplete()) return false;
    clockHealthy.set(true);
    completeInitialReadinessIfReady();
    finishCycle(IDLE_POLL_MILLIS, null, null);
    return true;
  }

  private void startAdmittedCycle(Optional<CommitOwnerService.OwnerToken> currentOwner,
      LeaseTimeObservation observation) {
    RequestScope scope = RequestScope.withTimeout(Duration.ofMillis(timeoutMillis));
    final BudgetManager.Account account;
    try {
      account = budgets.admitReserved(tableGroup, scope, reservation,
          LeaseBudgetProfile.EXPIRY_WORKER_READ_LIMITS);
    } catch (BackendFailure | RuntimeException rejected) {
      metrics.recordLeaseExpiryRetry();
      finishAfterDrain(scope, RETRY_DELAY_MILLIS);
      return;
    }
    var cycleDone = new CompletableFuture<Void>();
    if (!registerCycleProducer(scope, cycleDone)) {
      account.close();
      finishAfterDrain(scope, RETRY_DELAY_MILLIS);
      return;
    }
    if (!markCycleActive(scope)) {
      account.close();
      scope.cancelAsync(CLEANUP);
      cycleDone.complete(null);
      finishAfterDrain(scope, RETRY_DELAY_MILLIS);
      return;
    }

    CompletableFuture<StepOutcome> operation = runOwnerOrStandbyCycle(
        currentOwner, observation, scope, account);
    operation.whenComplete((outcome, failure) -> settleCycleOperation(
        outcome, failure, scope, account, cycleDone));
  }

  private boolean registerCycleProducer(RequestScope scope, CompletableFuture<Void> cycleDone) {
    return scope.startIfOpen(() -> scope.trackPhysicalProducer(cycleDone));
  }

  private boolean markCycleActive(RequestScope scope) {
    synchronized (lock) {
      if (!running) return false;
      activeScope = scope;
      return true;
    }
  }

  private CompletableFuture<StepOutcome> runOwnerOrStandbyCycle(
      Optional<CommitOwnerService.OwnerToken> currentOwner, LeaseTimeObservation observation,
      RequestScope scope, BudgetManager.Account account) {
    try {
      if (currentOwner.isEmpty()) return runStandbyCycle(observation, scope, account);
      return runOwnerCycle(currentOwner.orElseThrow(), observation, scope, account);
    } catch (RuntimeException | Error failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  private CompletableFuture<StepOutcome> runOwnerCycle(CommitOwnerService.OwnerToken token,
      LeaseTimeObservation observation, RequestScope scope, BudgetManager.Account account) {
    readinessProgress.set("checkpoint-inspection-owner-epoch=" + token.epoch());
    return inspectCheckpoint(token, observation, scope, account)
        .thenCompose(status -> dispatchStep(token, status, scope, account));
  }

  private CompletableFuture<StepOutcome> runStandbyCycle(LeaseTimeObservation observation,
      RequestScope scope, BudgetManager.Account account) {
    standbyClosureLowerBound.compareAndSet(-1, observation.nowLowerEpochMillis());
    readinessProgress.set("standby-checkpoint-inspection");
    return inspectStandbyClosure(observation, scope, account)
        .thenApply(ignored -> StepOutcome.IDLE);
  }

  private void settleCycleOperation(StepOutcome outcome, Throwable failure, RequestScope scope,
      BudgetManager.Account account, CompletableFuture<Void> cycleDone) {
    updateCycleReadiness(outcome, failure);
    long delay = cycleDelay(outcome, failure);
    if (failure != null || outcome == StepOutcome.RETRY) metrics.recordLeaseExpiryRetry();
    account.close();
    cycleDone.complete(null);
    finishAfterDrain(scope, delay);
  }

  private void updateCycleReadiness(StepOutcome outcome, Throwable failure) {
    if (failure != null) {
      readinessProgress.set("retry=" + failureOrigin(failure));
    } else if (outcome == StepOutcome.RETRY) {
      readinessProgress.set("step-retry");
    } else if (initialReadinessSucceeded()) {
      readinessProgress.set("ready");
    }
  }

  private static long cycleDelay(StepOutcome outcome, Throwable failure) {
    if (failure != null) return RETRY_DELAY_MILLIS;
    return outcome == StepOutcome.PROGRESSED ? PROGRESS_DELAY_MILLIS : IDLE_POLL_MILLIS;
  }

  private CompletableFuture<StepOutcome> dispatchStep(CommitOwnerService.OwnerToken token,
      CheckpointStatus status, RequestScope scope, BudgetManager.Account account) {
    if (!status.shouldStep()) return CompletableFuture.completedFuture(StepOutcome.IDLE);
    if (!sameOwner(token)) return CompletableFuture.completedFuture(StepOutcome.RETRY);
    var probe = status.idleWindow()
        .map(window -> windowMayHaveCandidates(0, window, scope, account))
        .orElseGet(() -> CompletableFuture.completedFuture(true));
    return probe.thenCompose(found -> {
      if (!sameOwner(token)) return CompletableFuture.completedFuture(StepOutcome.RETRY);
      if (!found) {
        // The owner may use the empty probe locally; standbys require the fenced checkpoint.
        markInitialExpiryClosureComplete(token.epoch());
        completeInitialReadinessIfReady();
        readinessProgress.set("idle-window-closed-owner-epoch=" + token.epoch());
      }
      readinessProgress.set("j53-step-pending-sequence=" + status.checkpointSequence());
      return sendStep(token, status.checkpointSequence(), scope)
          .thenApply(sent -> {
            readinessProgress.set("j53-step-" + (sent ? "completed" : "unconfirmed")
                + "-sequence=" + status.checkpointSequence());
            return sent ? StepOutcome.PROGRESSED : StepOutcome.RETRY;
          });
    });
  }

  private void finishAfterDrain(RequestScope scope, long delayMillis) {
    closeAndDrain(scope, CLEANUP).whenComplete((ignored, failure) ->
        finishCycle(delayMillis, scope, failure));
  }

  static CompletableFuture<Void> closeAndDrain(RequestScope scope, Executor cleanupExecutor) {
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(cleanupExecutor, "cleanupExecutor");
    Throwable closeFailure = null;
    try {
      scope.closeAsync(cleanupExecutor);
    } catch (RuntimeException | Error failure) {
      closeFailure = failure;
    }
    Throwable closeFailureToReport = closeFailure;
    return CompletableFuture.allOf(scope.cleanupCompletion().toCompletableFuture(),
        scope.physicalProducersCompletion().toCompletableFuture()).handle((ignored, drainFailure) -> {
          Throwable actualFailure = drainFailure == null
              ? null : CompletionFailures.unwrapCompletion(drainFailure);
          if (closeFailureToReport != null) {
            if (actualFailure != null && actualFailure != closeFailureToReport) {
              closeFailureToReport.addSuppressed(actualFailure);
            }
            throw new CompletionException(closeFailureToReport);
          }
          if (actualFailure != null) throw new CompletionException(actualFailure);
          return null;
        });
  }

  private void finishCycle(long delayMillis, RequestScope scope, Throwable failure) {
    boolean completeDrain;
    synchronized (lock) {
      if (scope != null && activeScope == scope) activeScope = null;
      cycleOutstanding = false;
      completeDrain = !running;
      if (!completeDrain) scheduleLocked(delayMillis);
    }
    if (failure != null) metrics.recordLeaseExpiryRetry();
    if (completeDrain) completeDrained(failure);
  }

  private void completeDrained(Throwable failure) {
    if (failure == null) drained.complete(null);
    else drained.completeExceptionally(failure);
  }

  CompletableFuture<CheckpointStatus> inspectCheckpoint(
      CommitOwnerService.OwnerToken token, LeaseTimeObservation observation, RequestScope scope,
      BudgetManager.Account account) {
    return inspectCheckpoint(token, observation, scope, account, publicationRecovery);
  }

  private CompletableFuture<CheckpointStatus> inspectCheckpoint(
      CommitOwnerService.OwnerToken token, LeaseTimeObservation observation, RequestScope scope,
      BudgetManager.Account account,
      Optional<BiFunction<CommitOwnerService.OwnerToken, RequestScope, CompletableFuture<Void>>> recovery) {
    final CompletableFuture<Optional<ControlSnapshot>> read = readCheckpointControl(scope, account);
    CompletableFuture<CheckpointStatus> inspection = read.thenCompose(snapshot -> {
      if (snapshot.isEmpty()) {
        markCheckpointUnhealthy();
        return CompletableFuture.failedFuture(
            new IllegalStateException("Lease expiry control state is missing"));
      }
      CommitState state = snapshot.orElseThrow().state();
      if (!state.supportsLeaseExpiryCheckpoints() || state.ownerEpoch() != token.epoch()
          || state.ownerInstance().filter(token.instance()::equals).isEmpty()
          || state.ownerLeaseExpired(clock.millis())) {
        markCheckpointUnhealthy();
        return CompletableFuture.completedFuture(new CheckpointStatus(0, false));
      }
      if (state.publication().isPresent()) {
        // A selected commit must finish before scanning, but it does not invalidate a checkpoint
        // already verified for this owner. A new owner still waits for its first inspection.
        if (recovery.isPresent()) {
          return recovery.orElseThrow().apply(token, scope)
              .exceptionally(failure -> {
                if (CompletionFailures.unwrapCompletion(failure) instanceof BackendFailure unavailable
                    && unavailable.category() == BackendFailure.Category.UNAVAILABLE) {
                  // A foreground writer can finish or replace the selected publication.
                  // Recheck the owner and slot before deciding whether the checkpoint can be read.
                  return null;
                }
                throw new CompletionException(failure);
              })
              .thenCompose(ignored ->
                  inspectCheckpoint(token, observation, scope, account, Optional.empty()));
        }
        return CompletableFuture.completedFuture(new CheckpointStatus(0, false));
      }
      long sequence = state.finalizedSequence();
      readinessProgress.set("checkpoint-control-owner-epoch=" + token.epoch()
          + ",finalizedSequence=" + sequence);
      CompletableFuture<Optional<SystemRecordEntry>> latest = sequence == 0
          ? CompletableFuture.completedFuture(Optional.empty())
          : readLatestCheckpoint(sequence, scope, account);
      return latest.thenApply(entry -> checkpointStatus(entry, sequence, token, observation));
    });
    return inspection.whenComplete((status, failure) -> {
      if (failure != null) {
        markCheckpointUnhealthy();
      } else {
        completeInitialReadinessIfReady();
      }
    });
  }

  /**
   * A standby cannot run the expiry mutation lane, so it waits until the active owner's durable
   * checkpoint proves closure through the same healthy inclusive clock lower bound.
   */
  private CompletableFuture<Boolean> inspectStandbyClosure(LeaseTimeObservation observation,
      RequestScope scope, BudgetManager.Account account) {
    CompletableFuture<Boolean> inspection = readCheckpointControl(scope, account).thenCompose(snapshot -> {
      if (snapshot.isEmpty()) {
        return CompletableFuture.failedFuture(
            new IllegalStateException("Lease expiry control state is missing"));
      }
      CommitState state = snapshot.orElseThrow().state();
      if (!state.supportsLeaseExpiryCheckpoints() || state.ownerInstance().isEmpty()
          || state.ownerLeaseExpired(clock.millis()) || state.publication().isPresent()) {
        return CompletableFuture.completedFuture(false);
      }
      long finalizedSequence = state.finalizedSequence();
      if (finalizedSequence == 0) return CompletableFuture.completedFuture(false);
      return readLatestCheckpoint(finalizedSequence, scope, account)
          .thenApply(entry -> {
            boolean closed = standbyCheckpointCovers(entry, finalizedSequence, state, observation);
            if (closed && owner.currentToken().isEmpty()) {
              markInitialExpiryClosureComplete(state.ownerEpoch());
              completeInitialReadinessIfReady();
            }
            return closed;
          });
    });
    return inspection.whenComplete((closed, failure) -> {
      if (failure != null) markCheckpointUnhealthy();
    });
  }

  private boolean standbyCheckpointCovers(Optional<SystemRecordEntry> entry,
      long finalizedSequence, CommitState state, LeaseTimeObservation observation) {
    if (entry.isEmpty()) return false;
    final long sequence;
    final LeaseExpiryCheckpoint checkpoint;
    try {
      SystemRecordEntry latest = entry.orElseThrow();
      sequence = LeaseExpiryCheckpoint.sequence(latest.identity());
      checkpoint = LeaseExpiryCheckpoint.decode(latest.value());
      if (checkpoint.sequence() != sequence || sequence > finalizedSequence
          || checkpoint.bucketCount() != bucketCount || checkpoint.ownerEpoch() > state.ownerEpoch()) {
        throw new IllegalStateException(
            "persisted Lease expiry checkpoint failed its owner barrier");
      }
    } catch (RuntimeException invalidCheckpoint) {
      markCheckpointUnhealthy();
      throw invalidCheckpoint;
    }
    if (observation.nowLowerEpochMillis() < checkpoint.trustedTimeLowerEpochMillis()) {
      clockHealthy.set(false);
      markCheckpointHealthy(state.ownerEpoch());
      return false;
    }
    clockHealthy.set(observation.healthy());
    markCheckpointHealthy(state.ownerEpoch());
    if (!checkpoint.position().idle() || observation.nowLowerEpochMillis() == Long.MAX_VALUE) {
      return false;
    }
    long closeStop = LeaseExpiryCheckpoint.closedWindowStopExclusive(standbyClosureLowerBound.get());
    return checkpoint.position().windowStartInclusive() >= closeStop;
  }

  private CompletableFuture<Optional<ControlSnapshot>> readCheckpointControl(
      RequestScope scope, BudgetManager.Account account) {
    final ReadReservation reservation;
    try {
      reservation = reserveAndChargeRead(account, LeaseBudgetProfile.EXPIRY_CONTROL_READ_WORK,
          LeaseBudgetProfile.MAX_EXPIRY_CONTROL_READ_BYTES,
          budget -> budget.chargeInternalPointRead(
              LeaseBudgetProfile.MAX_EXPIRY_CONTROL_READ_BYTES));
    } catch (BackendFailure | RuntimeException | Error failure) {
      markCheckpointUnhealthy();
      if (failure instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(failure);
    }
    return runReservedRead(reservation, () -> control.read(scope), "Lease expiry control read");
  }

  private CompletableFuture<Optional<SystemRecordEntry>> readLatestCheckpoint(
      long sequence, RequestScope scope, BudgetManager.Account account) {
    final ReadReservation reservation;
    try {
      reservation = reserveAndChargeRead(account, LeaseBudgetProfile.EXPIRY_CHECKPOINT_SCAN_WORK,
          LeaseBudgetProfile.MAX_EXPIRY_CHECKPOINT_READ_BYTES,
          budget -> budget.chargeInternalScanPage(1,
              LeaseBudgetProfile.MAX_EXPIRY_CHECKPOINT_RECORD_BYTES, 1));
    } catch (BackendFailure | RuntimeException | Error failure) {
      markCheckpointUnhealthy();
      if (failure instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(failure);
    }
    CompletableFuture<Optional<SystemRecordEntry>> read = runReservedRead(reservation,
        () -> records.latestAtOrBefore(SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
            checkpointPrefix, sequence, scope), "Lease expiry checkpoint scan");
    return read.thenApply(entry -> {
      long bytes = entry.map(SystemRecordEntry::encodedBytes).orElse(0L);
      if (bytes > LeaseBudgetProfile.MAX_EXPIRY_CHECKPOINT_RECORD_BYTES) {
        throw new IllegalStateException("Lease expiry checkpoint exceeds its encoded size limit");
      }
      return entry;
    });
  }

  private static ReadReservation reserveAndChargeRead(BudgetManager.Account account,
      BudgetManager.Work work, long maximumReadBytes, ReadCharge charge) throws BackendFailure {
    ReadReservation reservation = reserveRead(account, work, maximumReadBytes);
    try {
      charge.charge(account);
      return reservation;
    } catch (BackendFailure | RuntimeException | Error failure) {
      reservation.close();
      throw failure;
    }
  }

  private static ReadReservation reserveRead(BudgetManager.Account account,
      BudgetManager.Work work, long maximumReadBytes) throws BackendFailure {
    BudgetManager.Lease io = account.tryRetain(BudgetManager.Memory.IO,
        maximumReadBytes).orElseThrow(LeaseExpiryWorker::resourceLimit);
    try {
      BudgetManager.Lease capacity = account.tryAcquire(work)
          .orElseThrow(LeaseExpiryWorker::resourceLimit);
      return new ReadReservation(io, capacity);
    } catch (BackendFailure | RuntimeException | Error failure) {
      io.close();
      throw failure;
    }
  }

  private static <T> CompletableFuture<T> runReservedRead(ReadReservation reservation,
      Supplier<CompletableFuture<T>> operation, String description) {
    final CompletableFuture<T> read;
    try {
      read = Objects.requireNonNull(operation.get(), description);
    } catch (RuntimeException | Error failure) {
      reservation.close();
      if (failure instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(failure);
    }
    return read.whenComplete((ignored, failure) -> reservation.close());
  }

  private record ReadReservation(BudgetManager.Lease io, BudgetManager.Lease capacity)
      implements AutoCloseable {
    private ReadReservation {
      Objects.requireNonNull(io, "io");
      Objects.requireNonNull(capacity, "capacity");
    }

    @Override
    public void close() {
      try {
        capacity.close();
      } finally {
        io.close();
      }
    }
  }

  private void completeInitialReadinessIfReady() {
    synchronized (lock) {
      if (initialExpiryClosureComplete && clockHealthy.get() && isDataPathReady()) {
        initialReadiness.complete(null);
      }
    }
  }

  private void markInitialExpiryClosureComplete(long ownerEpoch) {
    synchronized (lock) {
      initialExpiryClosureComplete = true;
      initialExpiryClosureOwnerEpoch = ownerEpoch;
    }
  }

  private boolean initialExpiryClosureComplete() {
    synchronized (lock) {
      return initialExpiryClosureComplete;
    }
  }

  private CheckpointStatus checkpointStatus(Optional<SystemRecordEntry> entry, long finalizedSequence,
      CommitOwnerService.OwnerToken token, LeaseTimeObservation observation) {
    if (entry.isEmpty()) {
      metrics.recordLeaseExpiryCheckpoint(token.epoch(), 0, 0);
      clockHealthy.set(observation.healthy());
      markCheckpointHealthy(token.epoch());
      readinessProgress.set("checkpoint-missing-finalizedSequence=" + finalizedSequence);
      return new CheckpointStatus(0, true);
    }
    final long sequence;
    final LeaseExpiryCheckpoint checkpoint;
    try {
      SystemRecordEntry latest = entry.orElseThrow();
      sequence = LeaseExpiryCheckpoint.sequence(latest.identity());
      checkpoint = LeaseExpiryCheckpoint.decode(latest.value());
      if (checkpoint.sequence() != sequence || sequence > finalizedSequence
          || checkpoint.bucketCount() != bucketCount || checkpoint.ownerEpoch() > token.epoch()) {
        throw new IllegalStateException(
            "persisted Lease expiry checkpoint failed its owner barrier");
      }
    } catch (RuntimeException invalidCheckpoint) {
      markCheckpointUnhealthy();
      throw invalidCheckpoint;
    }
    metrics.recordLeaseExpiryCheckpoint(token.epoch(), sequence,
        checkpoint.position().windowStopExclusive());
    readinessProgress.set("checkpoint-owner-epoch=" + token.epoch() + ",sequence=" + sequence
        + ",start=" + checkpoint.position().windowStartInclusive()
        + ",stop=" + checkpoint.position().windowStopExclusive()
        + ",bucket=" + checkpoint.position().bucket()
        + ",idle=" + checkpoint.position().idle());
    if (observation.nowLowerEpochMillis() < checkpoint.trustedTimeLowerEpochMillis()) {
      clockHealthy.set(false);
      markCheckpointHealthy(token.epoch());
      return new CheckpointStatus(sequence, false);
    }
    clockHealthy.set(observation.healthy());
    markCheckpointHealthy(token.epoch());
    if (!checkpoint.position().idle()) return new CheckpointStatus(sequence, true);
    long windowStart = checkpoint.position().windowStartInclusive();
    long closeStop = LeaseExpiryCheckpoint.closedWindowStopExclusive(observation.nowLowerEpochMillis());
    if (observation.nowLowerEpochMillis() < Long.MAX_VALUE && windowStart >= closeStop) {
      markInitialExpiryClosureComplete(token.epoch());
      return new CheckpointStatus(sequence, false);
    }
    if (lastIdleWindowStart != windowStart) {
      // Pause between completed expiry windows to leave time for other maintenance.
      // Lease mutations may advance the clock watermark without advancing this scan cursor.
      lastIdleWindowStart = windowStart;
      return new CheckpointStatus(sequence, false);
    }
    if (closeStop <= windowStart) return new CheckpointStatus(sequence, false);
    var idleWindow = bucketCount <= LeaseBudgetProfile.MAX_EXPIRY_IDLE_PROBE_BUCKETS
        ? Optional.of(new IdleWindow(windowStart, closeStop)) : Optional.<IdleWindow>empty();
    return new CheckpointStatus(sequence, true, idleWindow);
  }

  private CompletableFuture<Boolean> windowMayHaveCandidates(int bucket, IdleWindow window,
      RequestScope scope, BudgetManager.Account account) {
    if (bucket == bucketCount) return CompletableFuture.completedFuture(false);
    readinessProgress.set("idle-window-probe-bucket=" + bucket + "/" + bucketCount
        + ",start=" + window.start() + ",stop=" + window.stop());
    long maximumBytes = LeaseBudgetProfile.MAX_EXPIRY_IDLE_PROBE_BYTES;
    final ReadReservation reservation;
    try {
      reservation = reserveRead(account, BudgetManager.Work.scan(), maximumBytes);
    } catch (BackendFailure failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return runReservedRead(reservation,
        () -> records.scanExpiryWindow(bucket, window.start(), window.stop(), Optional.empty(), 1, maximumBytes, scope),
        "Lease expiry idle probe").thenCompose(page -> {
          try {
            account.chargeInternalScanPage(page.physicalRows(), page.encodedBytes(), page.scanRpcCalls());
            metrics.recordLeaseExpiryScan(page.physicalRows(), page.encodedBytes());
          } catch (BackendFailure failure) {
            return CompletableFuture.failedFuture(failure);
          }
          // An empty probe only defers this tick. The durable cursor stays put, so a concurrent
          // insert is still in the next probe window and only the owner lane can advance it.
          if (!page.entries().isEmpty() || !page.exhausted()) return CompletableFuture.completedFuture(true);
          return windowMayHaveCandidates(bucket + 1, window, scope, account);
        });
  }

  private void markCheckpointHealthy(long ownerEpoch) {
    checkpointOwnerEpoch.set(ownerEpoch);
    checkpointHealthy.set(true);
  }

  private void markCheckpointUnhealthy() {
    checkpointHealthy.set(false);
    checkpointOwnerEpoch.set(-1);
  }

  CompletableFuture<Boolean> sendStep(CommitOwnerService.OwnerToken token,
      long checkpointSequence, RequestScope scope) {
    long remaining = Math.min(scope.remainingDeadlineNanos(), MutationForwardRequest.MAX_TIMEOUT_NANOS);
    if (remaining <= 0) return CompletableFuture.completedFuture(false);
    StepAttempt attempt = stepAttempt(token, checkpointSequence);
    InvocationId invocation = attempt.invocationId();
    ByteKey operation = MutationOperationEnvelope.leaseExpiryStep(
        new LeaseExpiryStepCommand(checkpointSequence).encode().bytes());
    ByteKey digest = MutationForwardRequest.digest(tableGroup, operation);
    MutationForwardRequest request = new MutationForwardRequest(tableGroup, invocation, digest,
        authorizationDigest, ServiceAuthorizationContextReference.create(identity, authorizationDigest),
        token.epoch(), remaining, 0, operation);
    return relay.forward(request, scope).thenApply(result -> {
      if (result instanceof MutationRelay.KnownResult known) {
        boolean receiptMatches = java.util.Arrays.equals(known.responseBytes(), invocation.bytes());
        lastStepOutcome.set("known-receipt-matches=" + receiptMatches
            + ",sequence=" + checkpointSequence);
        if (receiptMatches) clearStepAttempt(attempt);
        return receiptMatches;
      }
      String detail = result.getClass().getSimpleName();
      if (result instanceof MutationRelay.KnownRejection rejected) {
        detail += "/" + rejected.category();
      } else if (result instanceof MutationRelay.ResultUnknown unknown) {
        detail += "/" + unknown.category();
      } else if (result instanceof MutationRelay.LeaseRejection rejected) {
        detail += "/" + rejected.reason();
      } else if (result instanceof MutationRelay.SemanticRejection rejected) {
        detail += "/" + rejected.reason();
      }
      lastStepOutcome.set("result=" + detail + ",sequence=" + checkpointSequence);
      if (!(result instanceof MutationRelay.ResultUnknown)) clearStepAttempt(attempt);
      return false;
    });
  }

  private StepAttempt stepAttempt(CommitOwnerService.OwnerToken token, long checkpointSequence) {
    synchronized (stepAttemptLock) {
      // An indeterminate reply keeps its durable writer ticket keyed by this invocation. The
      // attempt is worker-local, so a newly opened runtime generation cannot inherit its ID.
      if (stepAttempt == null || !stepAttempt.matches(token, checkpointSequence)) {
        stepAttempt = new StepAttempt(token.instance(), token.epoch(), checkpointSequence,
            InvocationId.create());
      }
      return stepAttempt;
    }
  }

  private void clearStepAttempt(StepAttempt completed) {
    synchronized (stepAttemptLock) {
      if (stepAttempt == completed) stepAttempt = null;
    }
  }

  private boolean sameOwner(CommitOwnerService.OwnerToken token) {
    return owner.currentToken().filter(current -> current.instance().equals(token.instance())
        && current.epoch() == token.epoch()).isPresent();
  }

  private LeaseTimeObservation observeClock() {
    return Objects.requireNonNull(time.observe(), "Lease time observation");
  }

  private static String failureOrigin(Throwable failure) {
    Throwable unwrapped = CompletionFailures.unwrapCompletion(failure);
    for (Throwable cause = unwrapped; cause != null; cause = cause.getCause()) {
      for (StackTraceElement frame : cause.getStackTrace()) {
        if (frame.getClassName().startsWith("io.etcdhbase.")) {
          return cause.getClass().getSimpleName() + "@" + frame.getClassName() + "#"
              + frame.getMethodName() + ":" + frame.getLineNumber();
        }
      }
    }
    return unwrapped.getClass().getSimpleName();
  }

  private static BackendFailure resourceLimit() {
    return new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
  }

  @FunctionalInterface
  private interface ReadCharge {
    void charge(BudgetManager.Account account) throws BackendFailure;
  }

  private enum StepOutcome { IDLE, PROGRESSED, RETRY }
  private record IdleWindow(long start, long stop) {}
  private record StepAttempt(String ownerInstance, long ownerEpoch, long checkpointSequence,
      InvocationId invocationId) {
    private boolean matches(CommitOwnerService.OwnerToken owner, long sequence) {
      return ownerInstance.equals(owner.instance()) && ownerEpoch == owner.epoch()
          && checkpointSequence == sequence;
    }
  }
  private record CheckpointStatus(long checkpointSequence, boolean shouldStep, Optional<IdleWindow> idleWindow) {
    CheckpointStatus(long checkpointSequence, boolean shouldStep) {
      this(checkpointSequence, shouldStep, Optional.empty());
    }
  }
}
