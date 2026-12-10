package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs one bounded event-history cycle away from the owner lane at a time. */
final class EventHistoryWorker {
  enum State { WAITING, RUNNING, COMPLETE, RETRYING, STOPPED }

  private static final Logger LOG = LoggerFactory.getLogger(EventHistoryWorker.class);
  record CycleResult(boolean progressed, boolean finished) {}

  private static final long PROGRESS_DELAY_MILLIS = 20;
  private static final long IDLE_DELAY_MILLIS = 250;
  private static final long RETRY_DELAY_MILLIS = 1000;
  private static final java.util.concurrent.Executor CLEANUP =
      task -> Thread.ofVirtual().name("event-history-cleanup").start(task);
  private final Object lock = new Object();
  private final ThreadPoolExecutor cycles;
  private final ScheduledExecutorService timer;
  private final Supplier<Optional<CommitOwnerService.OwnerToken>> owner;
  private final BiFunction<Optional<CommitOwnerService.OwnerToken>, RequestScope,
      CompletableFuture<CycleResult>> cycle;
  private final RequestMetrics metrics;
  private final CompletableFuture<Void> drained = new CompletableFuture<>();
  private final CompletableFuture<Void> complete = new CompletableFuture<>();
  private final CompletableFuture<Void> initiallyReady = new CompletableFuture<>();
  private CompletableFuture<Void> nextSuccessfulCycle = new CompletableFuture<>();
  private final AtomicBoolean drainStarted = new AtomicBoolean();
  private ScheduledFuture<?> scheduled;
  private RequestScope service;
  private State state = State.WAITING;
  private Optional<BackendFailure.Category> lastFailure = Optional.empty();
  private Throwable drainFailure;
  private boolean started;
  private boolean running;
  private boolean outstanding;

  EventHistoryWorker(ScheduledExecutorService timer,
      Supplier<Optional<CommitOwnerService.OwnerToken>> owner,
      BiFunction<Optional<CommitOwnerService.OwnerToken>, RequestScope,
          CompletableFuture<CycleResult>> cycle,
      RequestMetrics metrics) {
    this.timer = Objects.requireNonNull(timer, "timer");
    this.owner = Objects.requireNonNull(owner, "owner");
    this.cycle = Objects.requireNonNull(cycle, "cycle");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    cycles = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(1),
        Thread.ofPlatform().daemon().name("event-history-cycle-", 0).factory(),
        new ThreadPoolExecutor.AbortPolicy());
  }

  void start() {
    synchronized (lock) {
      if (started) throw new IllegalStateException("event history worker already started");
      started = true;
      running = true;
      schedule(0);
    }
  }

  State state() { synchronized (lock) { return state; } }
  Optional<BackendFailure.Category> lastFailure() { synchronized (lock) { return lastFailure; } }
  CompletableFuture<Void> drained() { return drained.copy(); }
  CompletableFuture<Void> completion() { return complete.copy(); }
  CompletableFuture<Void> initialReadiness() { return initiallyReady.copy(); }

  CompletableFuture<Void> readinessAfterCurrentCycle() {
    synchronized (lock) {
      if (running && !outstanding && isReady()) return CompletableFuture.completedFuture(null);
      return nextSuccessfulCycle.copy();
    }
  }

  boolean isReady() {
    synchronized (lock) {
      return started && running && initiallyReady.isDone() && !initiallyReady.isCompletedExceptionally()
          && lastFailure.isEmpty();
    }
  }

  void stop() {
    RequestScope cancel;
    boolean idle;
    CompletableFuture<Void> waitingForCycle;
    synchronized (lock) {
      if (!running && started) return;
      started = true;
      running = false;
      state = State.STOPPED;
      if (scheduled != null) scheduled.cancel(false);
      scheduled = null;
      cancel = service;
      idle = !outstanding;
      waitingForCycle = nextSuccessfulCycle;
    }
    complete.completeExceptionally(new CancellationException("event history worker stopped"));
    initiallyReady.completeExceptionally(
        new CancellationException("event history worker stopped before becoming ready"));
    waitingForCycle.completeExceptionally(new CancellationException("event history worker stopped"));
    cycles.shutdown();
    if (cancel != null) cancel.cancelAsync(CLEANUP);
    if (idle) drainAfterExecutorStops();
  }

  private void schedule(long delayMillis) {
    if (!running || outstanding || scheduled != null) return;
    try {
      scheduled = timer.schedule(this::dispatch, delayMillis, TimeUnit.MILLISECONDS);
    } catch (RuntimeException failure) {
      running = false;
      state = State.STOPPED;
      drainFailure = failure;
      lastFailure = Optional.of(BackendFailure.Category.UNAVAILABLE);
      metrics.recordEventHistoryFailure(BackendFailure.Category.UNAVAILABLE);
      complete.completeExceptionally(failure);
      initiallyReady.completeExceptionally(failure);
      nextSuccessfulCycle.completeExceptionally(failure);
      cycles.shutdown();
      drainAfterExecutorStops();
    }
  }

  private void dispatch() {
    RequestScope request;
    synchronized (lock) {
      scheduled = null;
      if (!running || outstanding) return;
      outstanding = true;
      state = State.RUNNING;
      request = RequestScope.withoutDeadline();
      service = request;
    }
    try {
      cycles.execute(() -> runCycle(request));
    } catch (RuntimeException | Error failure) {
      settle(request, null, new BackendFailure(BackendFailure.Category.UNAVAILABLE, failure));
      if (failure instanceof Error fatal) throw fatal;
    }
  }

  private void runCycle(RequestScope scope) {
    synchronized (lock) {
      if (!running) {
        settle(scope, null, new BackendFailure(BackendFailure.Category.CANCELLED));
        return;
      }
    }
    CompletableFuture<CycleResult> result;
    try {
      result = Objects.requireNonNull(cycle.apply(owner.get(), scope), "event history cycle future");
    } catch (RuntimeException | Error failure) {
      settle(scope, null, failure);
      if (failure instanceof Error fatal) throw fatal;
      return;
    }
    result.whenComplete((cycleResult, failure) -> settle(scope, cycleResult, failure));
  }

  private void settle(RequestScope request, CycleResult result, Throwable failure) {
    try {
      request.closeAsync(CLEANUP);
    } catch (RuntimeException | Error cleanup) {
      if (failure == null) failure = cleanup;
      else if (failure != cleanup) failure.addSuppressed(cleanup);
    }
    Throwable primaryFailure = failure;
    var cleanupFailure = request.cleanupOutcomeCompletion().handle((ignored, cleanupProblem) ->
        cleanupProblem == null ? null
            : CompletionFailures.unwrapCompletionPreservingSuppressed(cleanupProblem)).toCompletableFuture();
    var producerFailure = request.physicalProducersCompletion().handle((ignored, producerProblem) ->
        producerProblem == null ? null
            : CompletionFailures.unwrapCompletionPreservingSuppressed(producerProblem)).toCompletableFuture();
    CompletableFuture.allOf(cleanupFailure, producerFailure).whenComplete((ignored, outcomeFailure) -> {
      Throwable settledFailure = primaryFailure == null
          ? null : CompletionFailures.unwrapCompletionPreservingSuppressed(primaryFailure);
      Throwable cleanupCause = cleanupFailure.join();
      Throwable producerCause = producerFailure.join();
      if (settledFailure != null && isPublicationInFlight(settledFailure)
          && cleanupCause == null && producerCause == null
          && request.cleanupFailureCount() == 0 && outcomeFailure == null) {
        finish(request, new CycleResult(false, false), null, null);
        return;
      }
      settledFailure = appendFailure(settledFailure, cleanupCause);
      settledFailure = appendFailure(settledFailure, producerCause);

      Throwable drainFailure = appendFailure(cleanupCause, producerCause);
      if (request.cleanupFailureCount() != 0 && cleanupCause == null) {
        Throwable unreportedFailure = new IllegalStateException("event history cycle cleanup failed");
        settledFailure = appendFailure(settledFailure, unreportedFailure);
        drainFailure = appendFailure(drainFailure, unreportedFailure);
      }
      if (outcomeFailure != null) {
        Throwable cause = CompletionFailures.unwrapCompletionPreservingSuppressed(outcomeFailure);
        settledFailure = appendFailure(settledFailure, cause);
        drainFailure = appendFailure(drainFailure, cause);
      }
      finish(request, result, settledFailure, drainFailure);
    });
  }

  private static boolean isPublicationInFlight(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletionPreservingSuppressed(failure);
    if (!(cause instanceof BackendFailure backend)
        || cause.getSuppressed().length != 0
        || !(backend.getCause() instanceof EventBackfillCycle.ReadinessFailure readiness)) return false;
    return readiness.code() == EventBackfillCycle.ReadinessFailureCode.PUBLICATION_IN_FLIGHT;
  }

  private void finish(RequestScope request, CycleResult result, Throwable failure, Throwable drainFailure) {
    boolean stopped = false;
    boolean finished = false;
    CompletableFuture<Void> successfulCycle = null;
    synchronized (lock) {
      if (service != request || !outstanding) return;
      service = null;
      outstanding = false;
      if (!running) {
        stopped = true;
        this.drainFailure = appendFailure(this.drainFailure, drainFailure);
      } else if (failure != null) {
        Throwable cause = CompletionFailures.unwrapCompletionPreservingSuppressed(failure);
        BackendFailure.Category category = cause instanceof BackendFailure backend
            ? backend.category() : BackendFailure.Category.UNKNOWN;
        if (lastFailure.filter(category::equals).isEmpty()) {
          LOG.warn("event history cycle paused for retry: {} cause={} at={} readiness={}", category,
              cause.getClass().getSimpleName(), failureLocation(cause), readinessFailure(cause));
        }
        lastFailure = Optional.of(category);
        metrics.recordEventHistoryFailure(category);
        state = State.RETRYING;
        schedule(RETRY_DELAY_MILLIS);
      } else if (result.finished()) {
        lastFailure = Optional.empty();
        state = State.COMPLETE;
        initiallyReady.complete(null);
        successfulCycle = nextSuccessfulCycle;
        nextSuccessfulCycle = new CompletableFuture<>();
        finished = true;
      } else {
        lastFailure = Optional.empty();
        state = State.WAITING;
        initiallyReady.complete(null);
        successfulCycle = nextSuccessfulCycle;
        nextSuccessfulCycle = new CompletableFuture<>();
        schedule(result.progressed() ? PROGRESS_DELAY_MILLIS : IDLE_DELAY_MILLIS);
      }
    }
    if (successfulCycle != null) successfulCycle.complete(null);
    if (stopped) drainAfterExecutorStops();
    if (finished) complete.complete(null);
  }

  private static Throwable appendFailure(Throwable primary, Throwable additional) {
    if (additional == null) return primary;
    if (primary == null) return additional;
    if (primary != additional) primary.addSuppressed(additional);
    return primary;
  }

  /** Reports only the first internal source location, never backend messages or record data. */
  private static String failureLocation(Throwable failure) {
    for (var frame : failure.getStackTrace()) {
      if (frame.getClassName().startsWith("io.etcdhbase.")) {
        return frame.getClassName() + "#" + frame.getMethodName() + ":" + frame.getLineNumber();
      }
    }
    return "unavailable";
  }

  private static String readinessFailure(Throwable failure) {
    if (failure instanceof BackendFailure backend
        && backend.getCause() instanceof EventBackfillCycle.ReadinessFailure readiness) {
      return readiness.code().name();
    }
    return "not-applicable";
  }

  private void drainAfterExecutorStops() {
    if (!drainStarted.compareAndSet(false, true)) return;
    CLEANUP.execute(() -> {
      boolean interrupted = false;
      try {
        while (true) {
          try {
            if (cycles.awaitTermination(30, TimeUnit.SECONDS)) break;
          } catch (InterruptedException failure) {
            interrupted = true;
          }
        }
      } finally {
        if (interrupted) Thread.currentThread().interrupt();
      }
      Throwable failure;
      synchronized (lock) { failure = drainFailure; }
      if (failure == null) drained.complete(null);
      else drained.completeExceptionally(failure);
    });
  }
}
