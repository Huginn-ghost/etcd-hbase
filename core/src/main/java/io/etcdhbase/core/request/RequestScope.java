package io.etcdhbase.core.request;

import io.etcdhbase.core.commit.BackupWriterTicket;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Owns request resources; stopping new work and completing cleanup are separate transitions. */
public final class RequestScope implements AutoCloseable {
  public enum ResourceRejectionReason {
    GRPC_CONCURRENT_REQUEST_LIMIT,
    GRPC_REQUEST_BYTES_LIMIT,
    BUDGET_MEMORY_ADMISSION,
    BUDGET_SERVICE_MEMORY,
    BUDGET_MEMORY_RESERVATION,
    BUDGET_SCAN_WORK,
    BUDGET_SCAN_READ,
    MUTATION_OWNER_QUEUE_CAPACITY
  }

  public enum ResourceScope {
    RPC, REQUEST, GLOBAL, GROUP, ACCOUNT, MUTATION_QUEUE_REGULAR, MUTATION_QUEUE_RESERVED,
    MUTATION_QUEUE_BACKGROUND
  }

  public enum ResourceDimension {
    CONCURRENT_REQUESTS, REQUEST_BYTES, MEMORY_BYTES, QUEUED_TASKS, OPERATIONS, SCANNERS,
    CLEANUP, QUEUED_BYTES, PHYSICAL_ROWS, CELL_BYTES, SCAN_RPC_CALLS, SCAN_PAGES,
    POINT_OPERATIONS
  }

  public record ResourceCapacitySnapshot(ResourceScope scope, ResourceDimension dimension,
      long used, long capacity, long attempted) {
    public ResourceCapacitySnapshot {
      Objects.requireNonNull(scope, "scope");
      Objects.requireNonNull(dimension, "dimension");
      if (used < 0 || capacity < 0 || attempted < 0) {
        throw new IllegalArgumentException("resource capacity values must not be negative");
      }
    }
  }

  public record ResourceRejection(UUID traceId, String methodClass,
      ResourceRejectionReason reason, ResourceCapacitySnapshot capacity) {
    public ResourceRejection {
      Objects.requireNonNull(traceId, "traceId");
      Objects.requireNonNull(methodClass, "methodClass");
      Objects.requireNonNull(reason, "reason");
      Objects.requireNonNull(capacity, "capacity");
      if (methodClass.isBlank() || methodClass.length() > 32
          || !methodClass.matches("[A-Z_]+")) {
        throw new IllegalArgumentException("method class must be a bounded enum name");
      }
    }
  }

  /** A per-operation admission check used by bounded internal storage work. */
  @FunctionalInterface
  public interface StorageOperationGate {
    boolean tryStart(long logicalRequestPayloadBytes);

    /** Records a scan RPC only after its initial start or continuation was admitted. */
    default void onScanRpcStarted() { }
  }

  /** Result of attempting to start one storage operation under this scope. */
  public enum StorageOperationStart { STARTED, CLOSED, BUDGET_EXHAUSTED }

  /** Logical backend-call cost measured at the storage adapter boundary. */
  public record StorageCostSnapshot(long logicalOperations, long logicalRequestPayloadBytes) {
    public StorageCostSnapshot {
      if (logicalOperations < 0 || logicalRequestPayloadBytes < 0) {
        throw new IllegalArgumentException("backend cost counters must not be negative");
      }
    }

    public StorageCostSnapshot minus(StorageCostSnapshot earlier) {
      Objects.requireNonNull(earlier, "earlier");
      if (logicalOperations < earlier.logicalOperations
          || logicalRequestPayloadBytes < earlier.logicalRequestPayloadBytes) {
        throw new IllegalArgumentException("backend cost snapshot moved backwards");
      }
      return new StorageCostSnapshot(logicalOperations - earlier.logicalOperations,
          logicalRequestPayloadBytes - earlier.logicalRequestPayloadBytes);
    }
  }

  private static final class StorageCostLedger {
    private final LongAdder logicalOperations = new LongAdder();
    private final LongAdder logicalRequestPayloadBytes = new LongAdder();

    private void record(long requestPayloadBytes) {
      logicalOperations.increment();
      logicalRequestPayloadBytes.add(requestPayloadBytes);
    }

    private StorageCostSnapshot snapshot() {
      return new StorageCostSnapshot(logicalOperations.sum(), logicalRequestPayloadBytes.sum());
    }
  }

  private static final class ResourceDiagnostics {
    private volatile ResourceRejectionObserver observer;
    private volatile UUID traceId;
    private volatile String methodClass;
  }

  @FunctionalInterface
  public interface ResourceRejectionObserver {
    void record(ResourceRejection rejection);
  }

  private final boolean hasDeadline;
  private final long deadlineNanos;
  private final LongSupplier nanoTime;
  private final StorageOperationGate storageOperationGate;
  private final RequestScope parentScope;
  private final ResourceDiagnostics resourceDiagnostics;
  private final Object lock = new Object();
  private final Deque<AutoCloseable> cleanupOrder = new ArrayDeque<>();
  private final Set<AutoCloseable> registrations =
      Collections.newSetFromMap(new IdentityHashMap<>());
  private final AtomicInteger cleanupFailureCount = new AtomicInteger();
  private final AtomicReference<Throwable> firstCleanupFailure = new AtomicReference<>();
  private final StorageCostLedger storageCostLedger;
  private volatile BackupWriterTicket backupWriterTicket;
  private final CompletableFuture<Void> cleanupCompletion = new CompletableFuture<>();
  private final CompletableFuture<Void> cleanupOutcomeCompletion = new CompletableFuture<>();
  private final CompletableFuture<Void> physicalProducersCompletion = new CompletableFuture<>();
  private boolean cancelled;
  private boolean closed;
  private boolean cleanupFinished;
  private int pendingCleanup;
  private int physicalProducers;
  private Throwable physicalProducerFailure;

  public static RequestScope withTimeout(Duration timeout) {
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isNegative()) throw new IllegalArgumentException("timeout must not be negative");
    long nanos;
    try {
      nanos = timeout.toNanos();
    } catch (ArithmeticException overflow) {
      nanos = Long.MAX_VALUE;
    }
    return withTimeoutNanos(nanos, System::nanoTime);
  }

  /** Creates a deadline scope using a monotonic clock, primarily for deterministic tests. */
  public static RequestScope withTimeoutNanos(long timeoutNanos, LongSupplier nanoTime) {
    return new RequestScope(timeoutNanos, nanoTime);
  }

  public static RequestScope withoutDeadline() {
    return withoutDeadline(System::nanoTime);
  }

  /** Creates a no-deadline scope whose child scopes can share a deterministic monotonic clock. */
  public static RequestScope withoutDeadline(LongSupplier nanoTime) {
    return new RequestScope(false, 0, nanoTime);
  }

  /** Creates one child budget, capped by this scope's remaining deadline and sharing its clock. */
  public RequestScope childWithTimeoutNanos(long maximumTimeoutNanos) {
    if (maximumTimeoutNanos < 0) {
      throw new IllegalArgumentException("timeout must not be negative");
    }
    long now = nanoTime.getAsLong();
    long parentRemaining = hasDeadline ? Math.max(0, deadlineNanos - now) : Long.MAX_VALUE;
    return new RequestScope(true, now + Math.min(maximumTimeoutNanos, parentRemaining),
        nanoTime, storageCostLedger, storageOperationGate, this);
  }

  /** Creates a directly derived child with its own capped deadline and operation gate. */
  public RequestScope childWithTimeoutAndStorageOperationGate(long maximumTimeoutNanos,
      StorageOperationGate operationGate) {
    if (maximumTimeoutNanos < 0) {
      throw new IllegalArgumentException("timeout must not be negative");
    }
    Objects.requireNonNull(operationGate, "operationGate");
    if (storageOperationGate != null) {
      throw new IllegalStateException("a storage-operation gate is already attached to this scope");
    }
    long now = nanoTime.getAsLong();
    long parentRemaining = hasDeadline ? Math.max(0, deadlineNanos - now) : Long.MAX_VALUE;
    return new RequestScope(true, now + Math.min(maximumTimeoutNanos, parentRemaining),
        nanoTime, storageCostLedger, operationGate, this);
  }

  /** Creates a child with the same deadline and a request-local storage-operation gate. */
  public RequestScope childWithStorageOperationGate(StorageOperationGate operationGate) {
    Objects.requireNonNull(operationGate, "operationGate");
    if (storageOperationGate != null) {
      throw new IllegalStateException("a storage-operation gate is already attached to this scope");
    }
    return new RequestScope(hasDeadline, deadlineNanos, nanoTime, storageCostLedger,
        operationGate, this);
  }

  /**
   * Creates an independently cancellable service continuation with a fresh deadline while
   * retaining this operation's storage-cost accounting.
   */
  public RequestScope forkWithTimeout(Duration timeout) {
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isNegative()) throw new IllegalArgumentException("timeout must not be negative");
    long timeoutNanos;
    try {
      timeoutNanos = timeout.toNanos();
    } catch (ArithmeticException overflow) {
      timeoutNanos = Long.MAX_VALUE;
    }
    return new RequestScope(true, deadline(timeoutNanos, nanoTime), nanoTime, storageCostLedger,
        storageOperationGate, null, resourceDiagnostics);
  }

  /** Creates an independent service scope sharing only this request's diagnostic correlation. */
  public RequestScope serviceWithTimeout(Duration timeout) {
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isNegative()) throw new IllegalArgumentException("timeout must not be negative");
    long timeoutNanos;
    try {
      timeoutNanos = timeout.toNanos();
    } catch (ArithmeticException overflow) {
      timeoutNanos = Long.MAX_VALUE;
    }
    LongSupplier serviceClock = System::nanoTime;
    return new RequestScope(true, deadline(timeoutNanos, serviceClock), serviceClock,
        new StorageCostLedger(), null, null, resourceDiagnostics);
  }

  RequestScope(long timeoutNanos, LongSupplier nanoTime) {
    this(true, deadline(timeoutNanos, nanoTime), nanoTime);
  }

  private RequestScope(boolean hasDeadline, long deadlineNanos, LongSupplier nanoTime) {
    this(hasDeadline, deadlineNanos, nanoTime, new StorageCostLedger(), null);
  }

  private RequestScope(boolean hasDeadline, long deadlineNanos, LongSupplier nanoTime,
      StorageCostLedger storageCostLedger, StorageOperationGate storageOperationGate) {
    this(hasDeadline, deadlineNanos, nanoTime, storageCostLedger, storageOperationGate, null);
  }

  private RequestScope(boolean hasDeadline, long deadlineNanos, LongSupplier nanoTime,
      StorageCostLedger storageCostLedger, StorageOperationGate storageOperationGate,
      RequestScope parentScope) {
    this(hasDeadline, deadlineNanos, nanoTime, storageCostLedger, storageOperationGate,
        parentScope, parentScope == null ? null : parentScope.resourceDiagnostics);
  }

  private RequestScope(boolean hasDeadline, long deadlineNanos, LongSupplier nanoTime,
      StorageCostLedger storageCostLedger, StorageOperationGate storageOperationGate,
      RequestScope parentScope, ResourceDiagnostics inheritedDiagnostics) {
    this.hasDeadline = hasDeadline;
    this.deadlineNanos = deadlineNanos;
    this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    this.storageCostLedger = Objects.requireNonNull(storageCostLedger, "storageCostLedger");
    this.storageOperationGate = storageOperationGate;
    this.parentScope = parentScope;
    this.resourceDiagnostics = inheritedDiagnostics == null
        ? new ResourceDiagnostics() : inheritedDiagnostics;
    this.backupWriterTicket = parentScope == null ? null : parentScope.backupWriterTicket;
  }

  /** The durable table-group admission ticket inherited by storage child scopes, if any. */
  public java.util.Optional<BackupWriterTicket> backupWriterTicket() {
    return java.util.Optional.ofNullable(backupWriterTicket);
  }

  /** Attaches the ticket before a writer starts; a scope cannot change ticket identity. */
  public void attachBackupWriterTicket(BackupWriterTicket ticket) {
    Objects.requireNonNull(ticket, "ticket");
    synchronized (lock) {
      if (closed) throw new IllegalStateException("closed request scope cannot acquire writer admission");
      if (backupWriterTicket != null && !backupWriterTicket.equals(ticket)) {
        throw new IllegalStateException("request scope already carries another writer ticket");
      }
      backupWriterTicket = ticket;
    }
  }

  /** True only for a child created directly from {@code parent}. */
  public boolean isDirectChildOf(RequestScope parent) {
    return parentScope == Objects.requireNonNull(parent, "parent");
  }

  public long remainingDeadlineNanos() {
    return hasDeadline ? Math.max(0, deadlineNanos - nanoTime.getAsLong()) : Long.MAX_VALUE;
  }

  public boolean isDeadlineExceeded() {
    return hasDeadline && remainingDeadlineNanos() == 0;
  }

  public boolean hasDeadline() {
    return hasDeadline;
  }

  /** True when each HBase storage operation must pass through this scope's admission gate. */
  public boolean hasStorageOperationGate() {
    return storageOperationGate != null;
  }

  public boolean isCancelled() {
    synchronized (lock) {
      return cancelled;
    }
  }

  /** True once new work is stopped, including while another caller is still closing resources. */
  public boolean isClosed() {
    synchronized (lock) {
      return closed;
    }
  }

  /**
   * Starts a nonblocking operation while cancellation and deadline closure are excluded.
   * The starter must return promptly; its invocation is the ownership handoff point.
   */
  public boolean startIfOpen(Runnable starter) {
    Objects.requireNonNull(starter, "starter");
    synchronized (lock) {
      if (closed || isDeadlineExceeded()) return false;
      starter.run();
      return true;
    }
  }

  public int cleanupFailureCount() {
    return cleanupFailureCount.get();
  }

  /** Records one adapter-level operation and its counted row/cell/range payload bytes. */
  public void recordStorageOperation(long logicalRequestPayloadBytes) {
    if (logicalRequestPayloadBytes < 0) {
      throw new IllegalArgumentException("storage request payload bytes must not be negative");
    }
    storageCostLedger.record(logicalRequestPayloadBytes);
  }

  /**
   * Checks the scope and any operation gate, records the attempt, then transfers ownership to the
   * backend producer. A rejected budget attempt never invokes the starter.
   */
  public StorageOperationStart startStorageOperationIfOpen(long logicalRequestPayloadBytes,
      Runnable starter) {
    if (logicalRequestPayloadBytes < 0) {
      throw new IllegalArgumentException("storage request payload bytes must not be negative");
    }
    Objects.requireNonNull(starter, "starter");
    synchronized (lock) {
      if (closed || isDeadlineExceeded()) return StorageOperationStart.CLOSED;
      if (storageOperationGate != null
          && !storageOperationGate.tryStart(logicalRequestPayloadBytes)) {
        return StorageOperationStart.BUDGET_EXHAUSTED;
      }
      storageCostLedger.record(logicalRequestPayloadBytes);
      starter.run();
      return StorageOperationStart.STARTED;
    }
  }

  /** Records a scan start after its storage-operation gate has admitted it. */
  public void recordScanRpcStarted() {
    synchronized (lock) {
      if (storageOperationGate != null) storageOperationGate.onScanRpcStarted();
    }
  }

  public StorageCostSnapshot storageCostSnapshot() {
    return storageCostLedger.snapshot();
  }

  /** Attaches one RPC correlation and observer shared by this scope's derived work. */
  public void attachResourceRejectionObserver(UUID traceId, String methodClass,
      ResourceRejectionObserver observer) {
    Objects.requireNonNull(traceId, "traceId");
    Objects.requireNonNull(observer, "observer");
    if (methodClass == null || methodClass.isBlank() || methodClass.length() > 32
        || !methodClass.matches("[A-Z_]+")) {
      throw new IllegalArgumentException("method class must be a bounded enum name");
    }
    synchronized (resourceDiagnostics) {
      if (resourceDiagnostics.traceId != null) {
        if (!resourceDiagnostics.traceId.equals(traceId)
            || !resourceDiagnostics.methodClass.equals(methodClass)) {
          throw new IllegalStateException("request resource correlation is already attached");
        }
        return;
      }
      resourceDiagnostics.traceId = traceId;
      resourceDiagnostics.methodClass = methodClass;
      resourceDiagnostics.observer = observer;
    }
  }

  /** Reports a bounded rejection after the resource owner's lock has been released. */
  public void recordResourceRejection(ResourceRejectionReason reason,
      ResourceCapacitySnapshot capacity) {
    Objects.requireNonNull(reason, "reason");
    Objects.requireNonNull(capacity, "capacity");
    ResourceRejectionObserver observer = resourceDiagnostics.observer;
    UUID traceId = resourceDiagnostics.traceId;
    String methodClass = resourceDiagnostics.methodClass;
    if (observer == null || traceId == null || methodClass == null) return;
    try {
      observer.record(new ResourceRejection(traceId, methodClass, reason, capacity));
    } catch (RuntimeException ignored) {
      // Diagnostics must never change the resource owner's rejection behavior.
    }
  }

  /** Read-only completion of all resources registered before or during the closing batch. */
  public CompletionStage<Void> cleanupCompletion() {
    return cleanupCompletion.minimalCompletionStage();
  }

  /**
   * Completes with the cleanup batch and exposes its failure outcome without changing
   * {@link #cleanupCompletion()}'s always-successful completion contract. The first failure is
   * primary and later cleanup failures are suppressed on it.
   */
  public CompletionStage<Void> cleanupOutcomeCompletion() {
    return cleanupOutcomeCompletion.minimalCompletionStage();
  }

  /**
   * Tracks a backend producer separately from its cancellable request result. Register it before
   * starting the producer; the stage must settle only after that producer has actually stopped.
   */
  public void trackPhysicalProducer(CompletionStage<?> producerCompletion) {
    Objects.requireNonNull(producerCompletion, "producerCompletion");
    synchronized (lock) {
      if (closed) return;
      physicalProducers = Math.addExact(physicalProducers, 1);
    }
    producerCompletion.whenComplete((ignored, failure) -> physicalProducerFinished(failure));
  }

  /** Completes after the scope is closed and every producer registered before closure has stopped. */
  public CompletionStage<Void> physicalProducersCompletion() {
    return physicalProducersCompletion.minimalCompletionStage();
  }

  public boolean cancel() {
    return finish(true, Runnable::run);
  }

  @Override
  public void close() {
    finish(false, Runnable::run);
  }

  public boolean cancelAsync(Executor cleanupExecutor) {
    return finish(true, cleanupExecutor);
  }

  public boolean closeAsync(Executor cleanupExecutor) {
    return finish(false, cleanupExecutor);
  }

  /** Tracks request-owned work, never the producer future of a shared connection. */
  public <T> CompletableFuture<T> track(CompletableFuture<T> operation) {
    Objects.requireNonNull(operation, "operation");
    AutoCloseable cancellation = () -> operation.cancel(true);
    registerCleanup(cancellation);
    operation.whenComplete(
        (value, failure) -> {
          synchronized (lock) {
            cleanupOrder.remove(cancellation);
            registrations.remove(cancellation);
          }
        });
    return operation;
  }

  /** Identity-deduplicated, reverse-order cleanup; a late resource is closed synchronously. */
  public void registerCleanup(AutoCloseable resource) {
    Objects.requireNonNull(resource, "resource");
    boolean joinsClosingBatch;
    synchronized (lock) {
      if (!registrations.add(resource)) return;
      if (!closed) {
        cleanupOrder.push(resource);
        return;
      }
      joinsClosingBatch = !cleanupFinished;
      if (joinsClosingBatch) pendingCleanup++;
    }
    closeResource(resource, joinsClosingBatch);
  }

  /** Transfers one resource into a releasable owner; finished pages leave no retained registration. */
  public ScopedCleanup registerScopedCleanup(AutoCloseable resource) {
    return registerScopedCleanup(resource, CompletableFuture.completedFuture(null));
  }

  /** The resource initiates cleanup; actualCompletion must settle after all physical cleanup ends. */
  public ScopedCleanup registerScopedCleanup(AutoCloseable resource, CompletionStage<Void> actualCompletion) {
    var registration = new ScopedCleanup(Objects.requireNonNull(resource, "resource"),
        Objects.requireNonNull(actualCompletion, "actualCompletion"));
    registerCleanup(registration);
    return registration;
  }

  int registeredResourceCount() {
    synchronized (lock) {
      return registrations.size();
    }
  }

  public final class ScopedCleanup implements AutoCloseable {
    private final AutoCloseable resource;
    private final CompletionStage<Void> actualCompletion;
    private final AtomicBoolean closeStarted = new AtomicBoolean();
    private final CompletableFuture<Void> closeCompletion = new CompletableFuture<>();

    private ScopedCleanup(AutoCloseable resource, CompletionStage<Void> actualCompletion) {
      this.resource = resource;
      this.actualCompletion = actualCompletion;
    }

    @Override
    public void close() throws Exception {
      if (!closeStarted.compareAndSet(false, true)) return;
      Throwable failure = null;
      try {
        resource.close();
      } catch (Exception | Error problem) {
        failure = problem;
        throw problem;
      } finally {
        Throwable synchronousFailure = failure;
        actualCompletion.whenComplete((ignored, completionFailure) ->
            completeClose(synchronousFailure == null ? completionFailure : synchronousFailure));
      }
    }

    private void completeClose(Throwable failure) {
      synchronized (lock) {
        cleanupOrder.remove(this);
        registrations.remove(this);
      }
      // Duplicate closes never wait, including reentrant scope cleanup. Only the physical
      // completion detaches this registration, and callbacks run outside the state lock.
      if (failure == null) closeCompletion.complete(null);
      else closeCompletion.completeExceptionally(failure);
    }
  }

  /** Root-operation completion stops the request without replacing its original failure. */
  public <T> CompletionStage<T> own(CompletionStage<T> operation) {
    return Objects.requireNonNull(operation, "operation")
        .whenComplete((ignored, failure) -> close());
  }

  private boolean finish(boolean cancellation, Executor executor) {
    Objects.requireNonNull(executor, "cleanupExecutor");
    List<AutoCloseable> resources;
    Throwable stoppedFailure = null;
    boolean producersStopped;
    synchronized (lock) {
      if (closed) return false;
      cancelled = cancellation;
      closed = true;
      resources = new ArrayList<>(cleanupOrder);
      cleanupOrder.clear();
      // The batch sentinel keeps completion pending until the cleanup task itself has run.
      pendingCleanup = resources.size() + 1;
      producersStopped = physicalProducers == 0;
      if (producersStopped) stoppedFailure = physicalProducerFailure;
    }
    if (producersStopped) completePhysicalProducers(stoppedFailure);
    Runnable cleanup = () -> closeBatch(resources);
    try {
      executor.execute(cleanup);
    } catch (java.util.concurrent.RejectedExecutionException rejected) {
      // Generic callers retain cleanup responsibility when their executor refuses ownership.
      cleanup.run();
      throw rejected;
    }
    return true;
  }

  private void physicalProducerFinished(Throwable failure) {
    Throwable stoppedFailure = null;
    boolean producersStopped;
    synchronized (lock) {
      if (physicalProducers <= 0) throw new IllegalStateException("physical producer count underflow");
      if (failure != null) {
        if (physicalProducerFailure == null) physicalProducerFailure = failure;
        else if (physicalProducerFailure != failure) physicalProducerFailure.addSuppressed(failure);
      }
      physicalProducers--;
      producersStopped = closed && physicalProducers == 0;
      if (producersStopped) stoppedFailure = physicalProducerFailure;
    }
    if (producersStopped) completePhysicalProducers(stoppedFailure);
  }

  private void completePhysicalProducers(Throwable failure) {
    if (failure == null) physicalProducersCompletion.complete(null);
    else physicalProducersCompletion.completeExceptionally(failure);
  }

  private void closeBatch(List<AutoCloseable> resources) {
    Error fatal = null;
    try {
      for (var resource : resources) {
        try {
          closeResource(resource, true);
        } catch (Error failure) {
          if (fatal == null) fatal = failure;
        }
      }
    } finally {
      resourceClosed();
    }
    if (fatal != null) throw fatal;
  }

  private void closeResource(AutoCloseable resource, boolean joinsClosingBatch) {
    var actualCloseCompletion =
        resource instanceof ScopedCleanup registration ? registration.closeCompletion : null;
    try {
      resource.close();
    } catch (Exception failure) {
      if (actualCloseCompletion == null) recordCleanupFailure(failure);
    } catch (Error failure) {
      if (actualCloseCompletion == null) recordCleanupFailure(failure);
      throw failure;
    } finally {
      if (actualCloseCompletion == null) {
        if (joinsClosingBatch) resourceClosed();
      } else {
        // Another caller may own a still-running close. The closing batch observes that
        // attempt's outcome rather than treating the duplicate close's return as completion.
        actualCloseCompletion.whenComplete((ignored, failure) -> {
          if (failure != null) recordCleanupFailure(failure);
          if (joinsClosingBatch) resourceClosed();
        });
      }
    }
  }

  private void resourceClosed() {
    boolean complete;
    synchronized (lock) {
      pendingCleanup--;
      complete = pendingCleanup == 0;
      if (complete) cleanupFinished = true;
    }
    // Completion callbacks can re-enter this scope; never run them under its state lock.
    if (complete) {
      cleanupCompletion.complete(null);
      Throwable failure = firstCleanupFailure.get();
      if (failure == null) cleanupOutcomeCompletion.complete(null);
      else cleanupOutcomeCompletion.completeExceptionally(failure);
    }
  }

  private void recordCleanupFailure(Throwable failure) {
    cleanupFailureCount.incrementAndGet();
    Throwable primary = firstCleanupFailure.get();
    if (primary == null && firstCleanupFailure.compareAndSet(null, failure)) return;
    primary = firstCleanupFailure.get();
    if (primary != failure) primary.addSuppressed(failure);
  }

  private static long deadline(long timeoutNanos, LongSupplier nanoTime) {
    if (timeoutNanos < 0) throw new IllegalArgumentException("timeout must not be negative");
    return Objects.requireNonNull(nanoTime, "nanoTime").getAsLong() + timeoutNanos;
  }
}
