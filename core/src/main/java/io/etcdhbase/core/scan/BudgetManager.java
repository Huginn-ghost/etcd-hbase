package io.etcdhbase.core.scan;

import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StoragePage;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Single ledger for global/group/request admission, work and reserved memory lanes. */
public final class BudgetManager {
  public enum Memory { HEAD, PAGE, IO, OUTPUT, CANDIDATE }

  public record Limits(int requests, int queued, int operations, int scanners, int cleanup,
      long queuedBytes, long memoryBytes) {
    public Limits {
      if (requests < 1 || queued < 0 || operations < 1 || scanners < 1 || cleanup < 1
          || queuedBytes < 0 || memoryBytes < 1) throw new IllegalArgumentException("invalid resource limits");
    }
  }

  /**
   * Capacity carved out of total limits for bounded internal work that must remain admissible
   * while regular accounts are saturated.
   */
  public record ReservedCapacity(int requests, int queued, int operations, int scanners,
      int cleanup, long queuedBytes, long memoryBytes) {
    public ReservedCapacity {
      if (requests < 0 || queued < 0 || operations < 0 || scanners < 0 || cleanup < 0
          || queuedBytes < 0 || memoryBytes < 0) {
        throw new IllegalArgumentException("negative reserved capacity");
      }
    }

    public static ReservedCapacity none() {
      return new ReservedCapacity(0, 0, 0, 0, 0, 0, 0);
    }

    public ReservedCapacity plus(ReservedCapacity other) {
      Objects.requireNonNull(other, "other");
      return new ReservedCapacity(
          Math.addExact(requests, other.requests),
          Math.addExact(queued, other.queued),
          Math.addExact(operations, other.operations),
          Math.addExact(scanners, other.scanners),
          Math.addExact(cleanup, other.cleanup),
          Math.addExact(queuedBytes, other.queuedBytes),
          Math.addExact(memoryBytes, other.memoryBytes));
    }

    private boolean fitsWithin(Limits limits) {
      return requests <= limits.requests() && queued <= limits.queued()
          && operations <= limits.operations() && scanners <= limits.scanners()
          && cleanup <= limits.cleanup() && queuedBytes <= limits.queuedBytes()
          && memoryBytes <= limits.memoryBytes();
    }
  }

  public record Reservation(long heads, long page, long io, long output, long candidates) {
    /** Existing reservations fail closed for candidate buffers until callers reserve them. */
    public Reservation(long heads, long page, long io, long output) {
      this(heads, page, io, output, 0);
    }

    public Reservation {
      if (heads < 0 || page < 1 || io < 1 || output < 0 || candidates < 0) {
        throw new IllegalArgumentException("invalid memory reservation");
      }
      try {
        Math.addExact(Math.addExact(Math.addExact(heads, page), Math.addExact(io, output)), candidates);
      } catch (ArithmeticException overflow) {
        throw new IllegalArgumentException("memory reservation overflow", overflow);
      }
    }

    public long total() { return heads + page + io + output + candidates; }

    long capacity(Memory kind) {
      return switch (kind) {
        case HEAD -> heads;
        case PAGE -> page;
        case IO -> io;
        case OUTPUT -> output;
        case CANDIDATE -> candidates;
      };
    }
  }

  public record Work(int queued, int operations, int scanners, int cleanup, long queuedBytes) {
    public Work {
      if (queued < 0 || operations < 0 || scanners < 0 || cleanup < 0 || queuedBytes < 0) {
        throw new IllegalArgumentException("negative resource claim");
      }
    }
    public static Work scan() { return new Work(0, 1, 1, 1, 0); }
    public static Work queued(long bytes) { return new Work(1, 0, 0, 0, bytes); }
  }

  public record Snapshot(long requests, long queued, long operations, long scanners,
      long cleanup, long queuedBytes, long reservedBytes, long allocatedBytes, long retiredScanners,
      long peakScanners, long peakAllocatedBytes) {}

  /** Bounded diagnostics for the selected admission pool, captured under the admission lock. */
  public record AdmissionFailureSnapshot(long globalRequests,
      long globalBytes, int globalRequestCapacity, long globalByteCapacity,
      long groupRequests, long groupBytes, int groupRequestCapacity,
      long groupByteCapacity, long attemptedBytes) {}

  /** Per-request read work; cellBytes includes returned cells and fetched manifest candidates. */
  public record ReadLimits(long physicalRows, long cellBytes, long scanRpcCalls, long pages, long pointOperations) {
    public ReadLimits {
      if (physicalRows < 1 || cellBytes < 1 || scanRpcCalls < 1 || pages < 1 || pointOperations < 1) throw new IllegalArgumentException("invalid read limits");
    }
  }

  private static final long DEFAULT_PAGE_LIMIT = 65_536;
  private static final long DEFAULT_POINT_OPERATION_LIMIT = 65_536;
  private static final Work NO_WORK = new Work(0, 0, 0, 0, 0);
  private record ResourceFailure(RequestScope.ResourceRejectionReason reason,
      RequestScope.ResourceCapacitySnapshot capacity) {}
  private final Limits globalLimits;
  private final Limits requestLimits;
  private final ReservedCapacity globalReservedCapacity;
  private final Counters globalReservedUsage = new Counters();
  private final Map<String, Group> groups;
  private final Counters global = new Counters();
  private final List<CapacityChangeWaiter> changeWaiters = new ArrayList<>();
  private Runnable wakeup;

  public BudgetManager(Limits globalLimits, Map<String, Limits> groupLimits, Limits requestLimits) {
    this(globalLimits, groupLimits, requestLimits, ReservedCapacity.none(), Map.of());
  }

  public BudgetManager(Limits globalLimits, Map<String, Limits> groupLimits, Limits requestLimits,
      ReservedCapacity globalReservedCapacity,
      Map<String, ReservedCapacity> groupReservedCapacity) {
    this.globalLimits = Objects.requireNonNull(globalLimits, "globalLimits");
    this.requestLimits = Objects.requireNonNull(requestLimits, "requestLimits");
    this.globalReservedCapacity = Objects.requireNonNull(globalReservedCapacity, "globalReservedCapacity");
    Objects.requireNonNull(groupReservedCapacity, "groupReservedCapacity");
    if (groupLimits.isEmpty() || groupLimits.size() > 64) throw new IllegalArgumentException("bounded groups required");
    if (!globalReservedCapacity.fitsWithin(globalLimits)) {
      throw new IllegalArgumentException("global reserved capacity exceeds total limits");
    }
    var configured = new java.util.HashMap<String, Group>();
    ReservedCapacity groupCapacityTotal = ReservedCapacity.none();
    for (var entry : groupLimits.entrySet()) {
      String id = entry.getKey();
      Limits limits = entry.getValue();
      if (id == null || !id.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) throw new IllegalArgumentException("invalid group ID");
      Limits checkedLimits = Objects.requireNonNull(limits, "group limits");
      ReservedCapacity reserved = Objects.requireNonNull(
          groupReservedCapacity.getOrDefault(id, ReservedCapacity.none()), "group reserved capacity");
      if (!reserved.fitsWithin(checkedLimits)) {
        throw new IllegalArgumentException("group reserved capacity exceeds total limits");
      }
      configured.put(id, new Group(checkedLimits, reserved));
      groupCapacityTotal = groupCapacityTotal.plus(reserved);
    }
    if (!configured.keySet().containsAll(groupReservedCapacity.keySet())) {
      throw new IllegalArgumentException("reserved capacity names an unknown group");
    }
    if (groupCapacityTotal.requests() > globalReservedCapacity.requests()
        || groupCapacityTotal.queued() > globalReservedCapacity.queued()
        || groupCapacityTotal.operations() > globalReservedCapacity.operations()
        || groupCapacityTotal.scanners() > globalReservedCapacity.scanners()
        || groupCapacityTotal.cleanup() > globalReservedCapacity.cleanup()
        || groupCapacityTotal.queuedBytes() > globalReservedCapacity.queuedBytes()
        || groupCapacityTotal.memoryBytes() > globalReservedCapacity.memoryBytes()) {
      throw new IllegalArgumentException("global reserved capacity must cover all group reserves");
    }
    groups = Map.copyOf(configured);
  }

  public Account admit(String groupId, RequestScope scope, Reservation reservation) throws BackendFailure {
    return admit(groupId, scope, reservation,
        new ReadLimits(1_000_000, 1L << 30, 100_000, DEFAULT_PAGE_LIMIT, DEFAULT_POINT_OPERATION_LIMIT));
  }

  /**
   * Admits after the current owner releases enough capacity. The wait is released by a real budget
   * change and ends when the request scope closes.
   */
  public CompletableFuture<Account> admitAfterCapacityChange(
      String groupId, RequestScope scope, Reservation reservation) {
    return admitAfterCapacityChange(groupId, scope, reservation, false);
  }

  /** Reserved-lane counterpart to {@link #admitAfterCapacityChange}. */
  public CompletableFuture<Account> admitReservedAfterCapacityChange(
      String groupId, RequestScope scope, Reservation reservation) {
    return admitAfterCapacityChange(groupId, scope, reservation, true);
  }

  private CompletableFuture<Account> admitAfterCapacityChange(
      String groupId, RequestScope scope, Reservation reservation, boolean reserved) {
    var result = new CompletableFuture<Account>();
    if (shouldWaitForCapacity(groupId, scope, reservation, reserved, result)) {
      scheduleDeadline(scope, result);
      waitAfterCapacityChange(groupId, scope, reservation, reserved, result);
    }
    return result.copy();
  }

  private void waitAfterCapacityChange(
      String groupId, RequestScope scope, Reservation reservation, boolean reserved,
      CompletableFuture<Account> result) {
    new CapacityWait(groupId, scope, reservation, reserved, result).start();
  }

  private boolean shouldWaitForCapacity(
      String groupId, RequestScope scope, Reservation reservation, boolean reserved,
      CompletableFuture<Account> result) {
    if (result.isDone()) return false;
    try {
      checkScope(scope);
      var account = admit(groupId, scope, reservation, defaultReadLimits(), reserved);
      if (!result.complete(account)) account.close();
      return false;
    } catch (BackendFailure failure) {
      if (failure.category() != BackendFailure.Category.RESOURCE_LIMIT || !scope.hasDeadline()) {
        result.completeExceptionally(failure);
        return false;
      }
      return true;
    } catch (RuntimeException failure) {
      result.completeExceptionally(failure);
      return false;
    }
  }

  public Account admit(String groupId, RequestScope scope, Reservation reservation, ReadLimits readLimits) throws BackendFailure {
    return admit(groupId, scope, reservation, readLimits, false);
  }

  /** Reports the regular pool's bounded capacity snapshot when request admission fails. */
  public Account admit(String groupId, RequestScope scope, Reservation reservation,
      ReadLimits readLimits, Consumer<AdmissionFailureSnapshot> failureObserver)
      throws BackendFailure {
    return admit(groupId, scope, reservation, readLimits, false,
        Objects.requireNonNull(failureObserver, "failureObserver"));
  }

  /**
   * Admits bounded internal work from capacity unavailable to regular request accounts.
   */
  public Account admitReserved(String groupId, RequestScope scope, Reservation reservation)
      throws BackendFailure {
    return admitReserved(groupId, scope, reservation,
        new ReadLimits(1_000_000, 1L << 30, 100_000, DEFAULT_PAGE_LIMIT,
            DEFAULT_POINT_OPERATION_LIMIT));
  }

  public Account admitReserved(String groupId, RequestScope scope, Reservation reservation,
      ReadLimits readLimits) throws BackendFailure {
    return admit(groupId, scope, reservation, readLimits, true, null);
  }

  /**
   * Admits reserved work and reports a bounded snapshot if capacity rejects it. The snapshot is
   * captured while the admission lock is held and deliberately excludes the group identifier.
   */
  public Account admitReserved(String groupId, RequestScope scope, Reservation reservation,
      ReadLimits readLimits, Consumer<AdmissionFailureSnapshot> failureObserver)
      throws BackendFailure {
    return admit(groupId, scope, reservation, readLimits, true,
        Objects.requireNonNull(failureObserver, "failureObserver"));
  }

  private Account admit(String groupId, RequestScope scope, Reservation reservation,
      ReadLimits readLimits, boolean reserved) throws BackendFailure {
    return admit(groupId, scope, reservation, readLimits, reserved, null);
  }

  private Account admit(String groupId, RequestScope scope, Reservation reservation,
      ReadLimits readLimits, boolean reserved,
      Consumer<AdmissionFailureSnapshot> failureObserver) throws BackendFailure {
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(reservation, "reservation");
    Objects.requireNonNull(readLimits, "readLimits");
    Account account = null;
    AdmissionFailureSnapshot rejectedSnapshot = null;
    ResourceFailure resourceFailure;
    synchronized (this) {
      Group group = groups.get(groupId);
      if (group == null) throw new IllegalArgumentException("unconfigured group ID");
      checkScope(scope);
      resourceFailure = admissionFailure(group, reservation.total(), reserved);
      if (resourceFailure != null) {
        if (failureObserver != null) {
          rejectedSnapshot = admissionFailureSnapshot(group, reservation.total(), reserved);
        }
      } else {
        global.admit(reservation.total());
        group.usage.admit(reservation.total());
        if (reserved) {
          globalReservedUsage.admit(reservation.total());
          group.reservedUsage.admit(reservation.total());
        }
        account = new Account(groupId, group, scope, reservation, readLimits, reserved);
      }
    }
    if (account == null) {
      scope.recordResourceRejection(resourceFailure.reason(), resourceFailure.capacity());
      observeAdmissionFailure(failureObserver, rejectedSnapshot);
      throw new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
    }
    account.registration = scope.registerScopedCleanup(account);
    return account;
  }

  private ResourceFailure admissionFailure(Group group, long bytes, boolean reserved) {
    if (bytes > requestLimits.memoryBytes()) {
      return failure(RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION,
          RequestScope.ResourceScope.REQUEST, RequestScope.ResourceDimension.MEMORY_BYTES,
          0, requestLimits.memoryBytes(), bytes);
    }
    ResourceFailure globalFailure = reserved
        ? reservedAdmissionFailure(globalReservedUsage, globalReservedCapacity,
            RequestScope.ResourceScope.GLOBAL, bytes)
        : regularAdmissionFailure(global, globalReservedUsage, globalLimits,
            globalReservedCapacity, RequestScope.ResourceScope.GLOBAL, bytes);
    if (globalFailure != null) return globalFailure;
    return reserved
        ? reservedAdmissionFailure(group.reservedUsage, group.reservedCapacity,
            RequestScope.ResourceScope.GROUP, bytes)
        : regularAdmissionFailure(group.usage, group.reservedUsage, group.limits,
            group.reservedCapacity, RequestScope.ResourceScope.GROUP, bytes);
  }

  private static ResourceFailure reservedAdmissionFailure(Counters usage,
      ReservedCapacity capacity, RequestScope.ResourceScope scope, long bytes) {
    if (usage.requests >= capacity.requests()) {
      return failure(RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION, scope,
          RequestScope.ResourceDimension.CONCURRENT_REQUESTS, usage.requests,
          capacity.requests(), 1);
    }
    if (bytes > capacity.memoryBytes() - usage.reservedBytes) {
      return failure(RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION, scope,
          RequestScope.ResourceDimension.MEMORY_BYTES, usage.reservedBytes,
          capacity.memoryBytes(), bytes);
    }
    return null;
  }

  private static ResourceFailure regularAdmissionFailure(Counters usage, Counters reservedUsage,
      Limits limits, ReservedCapacity reserved, RequestScope.ResourceScope scope, long bytes) {
    long requestCapacity = limits.requests() - reserved.requests();
    long requestUsage = usage.requests - reservedUsage.requests;
    if (requestUsage >= requestCapacity) {
      return failure(RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION, scope,
          RequestScope.ResourceDimension.CONCURRENT_REQUESTS, requestUsage, requestCapacity, 1);
    }
    long memoryCapacity = limits.memoryBytes() - reserved.memoryBytes();
    long memoryUsage = usage.reservedBytes - reservedUsage.reservedBytes;
    if (bytes > memoryCapacity - memoryUsage) {
      return failure(RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION, scope,
          RequestScope.ResourceDimension.MEMORY_BYTES, memoryUsage, memoryCapacity, bytes);
    }
    return null;
  }

  private static ResourceFailure failure(RequestScope.ResourceRejectionReason reason,
      RequestScope.ResourceScope scope, RequestScope.ResourceDimension dimension,
      long used, long capacity, long attempted) {
    return new ResourceFailure(reason,
        new RequestScope.ResourceCapacitySnapshot(scope, dimension, used, capacity, attempted));
  }

  private static void observeAdmissionFailure(Consumer<AdmissionFailureSnapshot> observer,
      AdmissionFailureSnapshot snapshot) {
    if (observer == null || snapshot == null) return;
    try {
      observer.accept(snapshot);
    } catch (RuntimeException ignored) {
      // Diagnostic callbacks cannot replace the configured rejection.
    }
  }

  private AdmissionFailureSnapshot admissionFailureSnapshot(Group group, long bytes,
      boolean reserved) {
    if (reserved) {
      return new AdmissionFailureSnapshot(
          globalReservedUsage.requests, globalReservedUsage.reservedBytes,
          globalReservedCapacity.requests(), globalReservedCapacity.memoryBytes(),
          group.reservedUsage.requests, group.reservedUsage.reservedBytes,
          group.reservedCapacity.requests(), group.reservedCapacity.memoryBytes(), bytes);
    }
    return new AdmissionFailureSnapshot(
        global.requests - globalReservedUsage.requests,
        global.reservedBytes - globalReservedUsage.reservedBytes,
        globalLimits.requests() - globalReservedCapacity.requests(),
        globalLimits.memoryBytes() - globalReservedCapacity.memoryBytes(),
        group.usage.requests - group.reservedUsage.requests,
        group.usage.reservedBytes - group.reservedUsage.reservedBytes,
        group.limits.requests() - group.reservedCapacity.requests(),
        group.limits.memoryBytes() - group.reservedCapacity.memoryBytes(), bytes);
  }

  /** Reserves long-lived service memory without consuming a request concurrency slot. */
  public ServiceMemory reserveServiceMemory(String groupId, RequestScope scope, long bytes) throws BackendFailure {
    Objects.requireNonNull(scope, "scope");
    if (bytes <= 0) throw new IllegalArgumentException("service reservation must be positive");
    ServiceMemory memory = null;
    ResourceFailure resourceFailure = null;
    synchronized (this) {
      Group group = groups.get(groupId);
      if (group == null) throw new IllegalArgumentException("unconfigured group ID");
      checkScope(scope);
      long globalRegularBytes = global.reservedBytes - globalReservedUsage.reservedBytes;
      long groupRegularBytes = group.usage.reservedBytes - group.reservedUsage.reservedBytes;
      long globalCapacity = globalLimits.memoryBytes() - globalReservedCapacity.memoryBytes();
      long groupCapacity = group.limits.memoryBytes() - group.reservedCapacity.memoryBytes();
      if (bytes > globalCapacity - globalRegularBytes) {
        resourceFailure = failure(RequestScope.ResourceRejectionReason.BUDGET_SERVICE_MEMORY,
            RequestScope.ResourceScope.GLOBAL, RequestScope.ResourceDimension.MEMORY_BYTES,
            globalRegularBytes, globalCapacity, bytes);
      } else if (bytes > groupCapacity - groupRegularBytes) {
        resourceFailure = failure(RequestScope.ResourceRejectionReason.BUDGET_SERVICE_MEMORY,
            RequestScope.ResourceScope.GROUP, RequestScope.ResourceDimension.MEMORY_BYTES,
            groupRegularBytes, groupCapacity, bytes);
      }
      if (resourceFailure == null) {
        global.reservedBytes += bytes;
        group.usage.reservedBytes += bytes;
        global.allocatedBytes += bytes;
        group.usage.allocatedBytes += bytes;
        global.peakAllocatedBytes = Math.max(global.peakAllocatedBytes, global.allocatedBytes);
        group.usage.peakAllocatedBytes = Math.max(group.usage.peakAllocatedBytes, group.usage.allocatedBytes);
        memory = new ServiceMemory(group, scope, bytes);
      }
    }
    if (resourceFailure != null) {
      scope.recordResourceRejection(resourceFailure.reason(), resourceFailure.capacity());
      throw new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
    }
    if (memory == null) throw new IllegalStateException("service memory admission produced no result");
    try {
      memory.registration = scope.registerScopedCleanup(memory);
      checkScope(scope);
      return memory;
    } catch (BackendFailure | RuntimeException | Error failure) {
      try { memory.close(); }
      catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
      throw failure;
    }
  }

  /** A service reservation is bound to one manager, table group and lifecycle. */
  public final class ServiceMemory implements AutoCloseable {
    private final Group group;
    private final RequestScope scope;
    private final long bytes;
    private RequestScope.ScopedCleanup registration;
    private boolean closed;

    private ServiceMemory(Group group, RequestScope scope, long bytes) {
      this.group = group;
      this.scope = scope;
      this.bytes = bytes;
    }

    public boolean permits(Account account) {
      Objects.requireNonNull(account, "account");
      synchronized (BudgetManager.this) {
        return isActive() && account.owner() == BudgetManager.this && account.group == group;
      }
    }

    public boolean isActive() {
      synchronized (BudgetManager.this) {
        return !closed && !scope.isClosed() && !scope.isDeadlineExceeded();
      }
    }

    @Override public void close() {
      synchronized (BudgetManager.this) {
        if (closed) return;
        closed = true;
        global.reservedBytes -= bytes;
        group.usage.reservedBytes -= bytes;
        global.allocatedBytes -= bytes;
        group.usage.allocatedBytes -= bytes;
      }
      try {
        if (registration != null) registration.close();
      } catch (Exception cleanupFailure) {
        throw new IllegalStateException("service reservation cleanup failed", cleanupFailure);
      } finally {
        changed();
      }
    }
  }

  public synchronized Snapshot snapshot() { return global.snapshot(); }

  boolean owns(Account account) { return account.owner() == this; }
  int cleanupCapacity() { return globalLimits.cleanup(); }

  synchronized AutoCloseable onRelease(Runnable listener) {
    if (wakeup != null) throw new IllegalStateException("budget already has a scheduler");
    wakeup = Objects.requireNonNull(listener, "listener");
    return () -> {
      synchronized (BudgetManager.this) {
        if (wakeup == listener) wakeup = null;
      }
    };
  }

  /** Completes after any released budget lease changes admission capacity. */
  private CapacityChangeWaiter nextChange() {
    var waiter = new CapacityChangeWaiter();
    synchronized (this) {
      changeWaiters.add(waiter);
    }
    return waiter;
  }

  private void changed() {
    Runnable listener;
    List<CapacityChangeWaiter> changed;
    synchronized (this) {
      listener = wakeup;
      changed = List.copyOf(changeWaiters);
      changeWaiters.clear();
    }
    if (listener != null) listener.run();
    changed.forEach(CapacityChangeWaiter::close);
  }

  /**
   * One admission owns every retry and has exactly one terminal callback on its result. Each
   * capacity change replaces the current waiter instead of retaining the old wait chain.
   */
  private final class CapacityWait implements AutoCloseable {
    private final String groupId;
    private final RequestScope scope;
    private final Reservation reservation;
    private final boolean reserved;
    private final CompletableFuture<Account> result;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile CapacityChangeWaiter current;
    private volatile RequestScope.ScopedCleanup registration;

    private CapacityWait(String groupId, RequestScope scope, Reservation reservation, boolean reserved,
        CompletableFuture<Account> result) {
      this.groupId = groupId;
      this.scope = scope;
      this.reservation = reservation;
      this.reserved = reserved;
      this.result = result;
    }

    private void start() {
      result.whenComplete((ignored, failure) -> close());
      var cleanup = scope.registerScopedCleanup(this);
      registration = cleanup;
      if (closed.get()) closeRegistration(cleanup);
      retry();
    }

    private void retry() {
      if (closed.get() || result.isDone()) return;
      var next = nextChange();
      current = next;
      // Retry after registering the waiter so a release between the failed admission and waiter
      // registration cannot be missed.
      if (!shouldWaitForCapacity(groupId, scope, reservation, reserved, result)) {
        next.close();
        return;
      }
      next.completion().whenComplete((ignored, failure) -> {
        next.close();
        retry();
      });
    }

    @Override
    public void close() {
      if (!closed.compareAndSet(false, true)) return;
      var waiter = current;
      current = null;
      if (waiter != null) waiter.close();
      result.completeExceptionally(new BackendFailure(BackendFailure.Category.CANCELLED));
      var cleanup = registration;
      if (cleanup != null) closeRegistration(cleanup);
    }

    private void closeRegistration(RequestScope.ScopedCleanup current) {
      try {
        current.close();
      } catch (Exception failure) {
        throw new IllegalStateException("capacity wait cleanup failed", failure);
      }
    }
  }

  private final class CapacityChangeWaiter implements AutoCloseable {
    private final AtomicBoolean closed = new AtomicBoolean();
    private final CompletableFuture<Void> completion = new CompletableFuture<>();

    private CompletableFuture<Void> completion() {
      return completion;
    }

    @Override
    public void close() {
      if (!closed.compareAndSet(false, true)) return;
      synchronized (BudgetManager.this) {
        changeWaiters.remove(this);
      }
      completion.complete(null);
    }
  }

  private static void checkScope(RequestScope scope) throws BackendFailure {
    if (scope.isClosed()) throw new BackendFailure(BackendFailure.Category.CANCELLED);
    if (scope.isDeadlineExceeded()) throw new BackendFailure(BackendFailure.Category.TIMEOUT);
  }

  private static ReadLimits defaultReadLimits() {
    return new ReadLimits(1_000_000, 1L << 30, 100_000, DEFAULT_PAGE_LIMIT,
        DEFAULT_POINT_OPERATION_LIMIT);
  }

  private static void scheduleDeadline(RequestScope scope, CompletableFuture<Account> result) {
    if (!scope.hasDeadline()) return;
    long remaining = scope.remainingDeadlineNanos();
    if (remaining == 0) {
      result.completeExceptionally(new BackendFailure(BackendFailure.Category.TIMEOUT));
      return;
    }
    CompletableFuture.delayedExecutor(remaining, TimeUnit.NANOSECONDS).execute(() -> {
      if (result.isDone()) return;
      result.completeExceptionally(new BackendFailure(scope.isClosed()
          ? BackendFailure.Category.CANCELLED : BackendFailure.Category.TIMEOUT));
    });
  }

  public final class Account implements AutoCloseable {
    private final String groupId;
    private final Group group;
    private final RequestScope scope;
    private final Reservation reservation;
    private final boolean reserved;
    private final Counters usage = new Counters();
    private final EnumMap<Memory, Long> memory = new EnumMap<>(Memory.class);
    private RequestScope.ScopedCleanup registration;
    private boolean closed;
    private boolean admissionReleased;
    private final ReadLimits readLimits;
    private long physicalRows, cellBytes, candidateBytes, reportedCandidateBytes, scanRpcCalls, pages;
    private long pointReads;
    private boolean readExhausted;
    private final CompletableFuture<Void> drained = new CompletableFuture<>();

    private Account(String groupId, Group group, RequestScope scope, Reservation reservation,
        ReadLimits readLimits, boolean reserved) {
      this.groupId = groupId;
      this.group = group;
      this.scope = scope;
      this.reservation = reservation;
      this.readLimits = readLimits;
      this.reserved = reserved;
      for (Memory kind : Memory.values()) memory.put(kind, 0L);
    }

    String groupId() { return groupId; }
    private BudgetManager owner() { return BudgetManager.this; }
    RequestScope scope() { return scope; }
    public boolean belongsTo(RequestScope expectedScope) { return scope == expectedScope; }
    public Reservation reservation() { return reservation; }
    public CompletionStage<Void> termination() { return drained.minimalCompletionStage(); }
    public long pointReads() { synchronized (BudgetManager.this) { return pointReads; } }
    void chargePoint() throws BackendFailure {
      ResourceFailure resourceFailure = null;
      synchronized (BudgetManager.this) {
        requireActive();
        if (pointReads >= readLimits.pointOperations()) {
          readExhausted = true;
          resourceFailure = readFailure(RequestScope.ResourceDimension.POINT_OPERATIONS,
              pointReads, readLimits.pointOperations(), 1);
        } else {
          pointReads++;
        }
      }
      throwIfRejected(resourceFailure);
    }

    /** Charges a bounded internal system-record Get before its value is fetched. */
    public void chargeInternalPointRead(long maximumBytes) throws BackendFailure {
      if (maximumBytes < 0) throw new IllegalArgumentException("negative internal read bytes");
      ResourceFailure resourceFailure = null;
      synchronized (BudgetManager.this) {
        requireActive();
        if (pointReads >= readLimits.pointOperations()) {
          readExhausted = true;
          resourceFailure = readFailure(RequestScope.ResourceDimension.POINT_OPERATIONS,
              pointReads, readLimits.pointOperations(), 1);
        } else if (maximumBytes > readLimits.cellBytes() - cellBytes) {
          readExhausted = true;
          resourceFailure = readFailure(RequestScope.ResourceDimension.CELL_BYTES,
              cellBytes, readLimits.cellBytes(), maximumBytes);
        } else {
          pointReads++;
          cellBytes = Math.addExact(cellBytes, maximumBytes);
        }
      }
      throwIfRejected(resourceFailure);
    }

    /** Charges one bounded internal scan page using its returned physical cost. */
    public void chargeInternalScanPage(long physicalRows, long returnedCellBytes,
        long scanRpcCalls) throws BackendFailure {
      if (physicalRows < 0 || returnedCellBytes < 0 || scanRpcCalls < 1) {
        throw new IllegalArgumentException("invalid internal scan-page cost");
      }
      ResourceFailure resourceFailure;
      synchronized (BudgetManager.this) {
        requireActive();
        resourceFailure = scanReadFailure(physicalRows, returnedCellBytes, scanRpcCalls);
        if (resourceFailure != null) {
          readExhausted = true;
        } else {
          this.physicalRows = Math.addExact(this.physicalRows, physicalRows);
          cellBytes = Math.addExact(cellBytes, returnedCellBytes);
          this.scanRpcCalls = Math.addExact(this.scanRpcCalls, scanRpcCalls);
          pages++;
        }
      }
      throwIfRejected(resourceFailure);
    }

    /** Charges a candidate before its value is fetched so limits bound attempted bytes too. */
    public void chargeCandidateRead(long bytes) throws BackendFailure {
      if (bytes < 0) throw new IllegalArgumentException("negative candidate read bytes");
      ResourceFailure resourceFailure = null;
      synchronized (BudgetManager.this) {
        requireActive();
        if (bytes > readLimits.cellBytes() - cellBytes) {
          readExhausted = true;
          resourceFailure = readFailure(RequestScope.ResourceDimension.CELL_BYTES,
              cellBytes, readLimits.cellBytes(), bytes);
        } else {
          cellBytes = Math.addExact(cellBytes, bytes);
          candidateBytes = Math.addExact(candidateBytes, bytes);
        }
      }
      throwIfRejected(resourceFailure);
    }
    public boolean isActive() {
      synchronized (BudgetManager.this) { return !closed && !readExhausted && !scope.isClosed() && !scope.isDeadlineExceeded(); }
    }

    void charge(StoragePage.Cost cost) throws BackendFailure {
      ResourceFailure resourceFailure;
      synchronized (BudgetManager.this) {
        requireActive();
        long pageCandidateBytes = cost.observations().getOrDefault(
            StoragePage.Observation.MANIFEST_CANDIDATE_BYTES, 0L);
        resourceFailure = scanReadFailure(cost.physicalRows(), cost.returnedCellBytes(),
            cost.scanRpcCalls());
        if (resourceFailure != null) {
          readExhausted = true;
        } else if (pageCandidateBytes > candidateBytes - reportedCandidateBytes) {
          throw new IllegalStateException("manifest page reports candidate bytes that were not fetched");
        } else {
          physicalRows += cost.physicalRows();
          cellBytes = Math.addExact(cellBytes, cost.returnedCellBytes());
          reportedCandidateBytes = Math.addExact(reportedCandidateBytes, pageCandidateBytes);
          scanRpcCalls += cost.scanRpcCalls();
          pages++;
        }
      }
      throwIfRejected(resourceFailure);
    }

    public Optional<Lease> tryAcquire(Work work) throws BackendFailure {
      Objects.requireNonNull(work, "work");
      ResourceFailure resourceFailure;
      synchronized (BudgetManager.this) {
        requireActive();
        resourceFailure = workFailure(work);
        if (resourceFailure == null) {
          global.add(work, 1);
          group.usage.add(work, 1);
          if (reserved) {
            globalReservedUsage.add(work, 1);
            group.reservedUsage.add(work, 1);
          }
          usage.add(work, 1);
        }
      }
      if (resourceFailure != null) {
        scope.recordResourceRejection(resourceFailure.reason(), resourceFailure.capacity());
        return Optional.empty();
      }
      return Optional.of(new Lease(this, work, null, 0));
    }

    public Optional<Lease> tryRetain(Memory kind, long bytes) throws BackendFailure {
      Objects.requireNonNull(kind, "kind");
      if (bytes < 0) throw new IllegalArgumentException("negative retained bytes");
      ResourceFailure resourceFailure = null;
      synchronized (BudgetManager.this) {
        requireActive();
        long used = memory.get(kind);
        long capacity = reservation.capacity(kind);
        if (bytes > capacity - used) {
          resourceFailure = failure(RequestScope.ResourceRejectionReason.BUDGET_MEMORY_RESERVATION,
              RequestScope.ResourceScope.ACCOUNT, RequestScope.ResourceDimension.MEMORY_BYTES,
              used, capacity, bytes);
        } else {
          memory.put(kind, used + bytes);
          global.allocatedBytes += bytes;
          group.usage.allocatedBytes += bytes;
          usage.allocatedBytes += bytes;
          global.peakAllocatedBytes = Math.max(global.peakAllocatedBytes, global.allocatedBytes);
          group.usage.peakAllocatedBytes = Math.max(group.usage.peakAllocatedBytes,
              group.usage.allocatedBytes);
          usage.peakAllocatedBytes = Math.max(usage.peakAllocatedBytes, usage.allocatedBytes);
        }
      }
      if (resourceFailure != null) {
        scope.recordResourceRejection(resourceFailure.reason(), resourceFailure.capacity());
        return Optional.empty();
      }
      return Optional.of(new Lease(this, NO_WORK, kind, bytes));
    }

    private ResourceFailure scanReadFailure(long attemptedRows, long attemptedBytes,
        long attemptedCalls) {
      if (attemptedRows > readLimits.physicalRows() - physicalRows) {
        return readFailure(RequestScope.ResourceDimension.PHYSICAL_ROWS, physicalRows,
            readLimits.physicalRows(), attemptedRows);
      }
      if (attemptedBytes > readLimits.cellBytes() - cellBytes) {
        return readFailure(RequestScope.ResourceDimension.CELL_BYTES, cellBytes,
            readLimits.cellBytes(), attemptedBytes);
      }
      if (attemptedCalls > readLimits.scanRpcCalls() - scanRpcCalls) {
        return readFailure(RequestScope.ResourceDimension.SCAN_RPC_CALLS, scanRpcCalls,
            readLimits.scanRpcCalls(), attemptedCalls);
      }
      if (pages >= readLimits.pages()) {
        return readFailure(RequestScope.ResourceDimension.SCAN_PAGES, pages,
            readLimits.pages(), 1);
      }
      return null;
    }

    private ResourceFailure workFailure(Work work) {
      ResourceFailure failure;
      if (reserved) {
        failure = workCapacityFailure(work, globalReservedUsage, null,
            globalReservedCapacity.queued(), globalReservedCapacity.operations(),
            globalReservedCapacity.scanners(), globalReservedCapacity.cleanup(),
            globalReservedCapacity.queuedBytes(), RequestScope.ResourceScope.GLOBAL);
        if (failure != null) return failure;
        failure = workCapacityFailure(work, group.reservedUsage, null,
            group.reservedCapacity.queued(), group.reservedCapacity.operations(),
            group.reservedCapacity.scanners(), group.reservedCapacity.cleanup(),
            group.reservedCapacity.queuedBytes(), RequestScope.ResourceScope.GROUP);
      } else {
        failure = regularWorkCapacityFailure(work, global, globalReservedUsage,
            globalLimits, globalReservedCapacity, RequestScope.ResourceScope.GLOBAL);
        if (failure != null) return failure;
        failure = regularWorkCapacityFailure(work, group.usage, group.reservedUsage,
            group.limits, group.reservedCapacity, RequestScope.ResourceScope.GROUP);
      }
      if (failure != null) return failure;
      return workCapacityFailure(work, usage, null, requestLimits.queued(),
          requestLimits.operations(), requestLimits.scanners(), requestLimits.cleanup(),
          requestLimits.queuedBytes(), RequestScope.ResourceScope.REQUEST);
    }

    private ResourceFailure regularWorkCapacityFailure(Work work, Counters current,
        Counters reservedUsage, Limits limits, ReservedCapacity reserved,
        RequestScope.ResourceScope resourceScope) {
      return workCapacityFailure(work, current, reservedUsage,
          limits.queued() - reserved.queued(), limits.operations() - reserved.operations(),
          limits.scanners() - reserved.scanners(), limits.cleanup() - reserved.cleanup(),
          limits.queuedBytes() - reserved.queuedBytes(), resourceScope);
    }

    private ResourceFailure workCapacityFailure(Work work, Counters current,
        Counters reservedUsage, long queuedCapacity, long operationCapacity,
        long scannerCapacity, long cleanupCapacity, long queuedByteCapacity,
        RequestScope.ResourceScope resourceScope) {
      long reservedQueued = reservedUsage == null ? 0 : reservedUsage.queued;
      long reservedOperations = reservedUsage == null ? 0 : reservedUsage.operations;
      long reservedScanners = reservedUsage == null ? 0 : reservedUsage.scanners;
      long reservedCleanup = reservedUsage == null ? 0 : reservedUsage.cleanup;
      long reservedBytes = reservedUsage == null ? 0 : reservedUsage.queuedBytes;
      ResourceFailure failure = workDimensionFailure(resourceScope,
          RequestScope.ResourceDimension.QUEUED_TASKS, current.queued - reservedQueued,
          queuedCapacity, work.queued());
      if (failure != null) return failure;
      failure = workDimensionFailure(resourceScope, RequestScope.ResourceDimension.OPERATIONS,
          current.operations - reservedOperations, operationCapacity, work.operations());
      if (failure != null) return failure;
      failure = workDimensionFailure(resourceScope, RequestScope.ResourceDimension.SCANNERS,
          current.scanners - reservedScanners, scannerCapacity, work.scanners());
      if (failure != null) return failure;
      failure = workDimensionFailure(resourceScope, RequestScope.ResourceDimension.CLEANUP,
          current.cleanup - reservedCleanup, cleanupCapacity, work.cleanup());
      if (failure != null) return failure;
      return workDimensionFailure(resourceScope, RequestScope.ResourceDimension.QUEUED_BYTES,
          current.queuedBytes - reservedBytes, queuedByteCapacity, work.queuedBytes());
    }

    private ResourceFailure workDimensionFailure(RequestScope.ResourceScope resourceScope,
        RequestScope.ResourceDimension dimension, long used, long capacity, long attempted) {
      if (attempted <= capacity - used) return null;
      return failure(RequestScope.ResourceRejectionReason.BUDGET_SCAN_WORK, resourceScope,
          dimension, used, capacity, attempted);
    }

    private ResourceFailure readFailure(RequestScope.ResourceDimension dimension, long used,
        long capacity, long attempted) {
      return failure(RequestScope.ResourceRejectionReason.BUDGET_SCAN_READ,
          RequestScope.ResourceScope.REQUEST, dimension, used, capacity, attempted);
    }

    private void throwIfRejected(ResourceFailure resourceFailure) throws BackendFailure {
      if (resourceFailure == null) return;
      scope.recordResourceRejection(resourceFailure.reason(), resourceFailure.capacity());
      throw new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
    }

    void requireActive() throws BackendFailure {
      synchronized (BudgetManager.this) {
        checkScope(scope);
        if (closed) throw new BackendFailure(BackendFailure.Category.CANCELLED);
        if (readExhausted) throw new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT);
      }
    }

    private void releaseAdmissionIfDrained() {
      if (!closed || admissionReleased || !usage.empty()) return;
      admissionReleased = true;
      global.requests--;
      group.usage.requests--;
      global.reservedBytes -= reservation.total();
      group.usage.reservedBytes -= reservation.total();
      if (reserved) {
        globalReservedUsage.releaseAdmission(reservation.total());
        group.reservedUsage.releaseAdmission(reservation.total());
      }
    }

    private void signalDrain() {
      boolean finished;
      synchronized (BudgetManager.this) { finished = admissionReleased; }
      if (finished) drained.complete(null);
    }

    @Override
    public void close() {
      synchronized (BudgetManager.this) {
        if (closed) return;
        closed = true;
        releaseAdmissionIfDrained();
      }
      try {
        if (registration != null) registration.close();
      } catch (Exception cleanupFailure) {
        throw new IllegalStateException("budget registration cleanup failed", cleanupFailure);
      } finally {
        signalDrain();
        changed();
      }
    }
  }

  public final class Lease implements AutoCloseable {
    private final Account account;
    private final Work work;
    private final Memory kind;
    private final long bytes;
    private boolean released;

    private Lease(Account account, Work work, Memory kind, long bytes) {
      this.account = account;
      this.work = work;
      this.kind = kind;
      this.bytes = bytes;
    }

    @Override
    public void close() { release(true); }

    void rollback() { release(false); }

    private void release(boolean notify) {
      synchronized (BudgetManager.this) {
        if (released) return;
        released = true;
        global.add(work, -1);
        account.group.usage.add(work, -1);
        account.usage.add(work, -1);
        if (account.reserved) {
          globalReservedUsage.add(work, -1);
          account.group.reservedUsage.add(work, -1);
        }
        if (kind != null) {
          account.memory.put(kind, account.memory.get(kind) - bytes);
          global.allocatedBytes -= bytes;
          account.group.usage.allocatedBytes -= bytes;
          account.usage.allocatedBytes -= bytes;
        }
        account.releaseAdmissionIfDrained();
      }
      account.signalDrain();
      if (notify) changed();
    }

    /** Unknown cleanup consumes bounded capacity until the service is replaced/recovered. */
    void retire() {
      synchronized (BudgetManager.this) {
        if (released) return;
        released = true;
        global.retiredScanners += work.scanners();
        account.group.usage.retiredScanners += work.scanners();
      }
      changed();
    }
  }

  private static final class Group {
    private final Limits limits;
    private final ReservedCapacity reservedCapacity;
    private final Counters usage = new Counters();
    private final Counters reservedUsage = new Counters();

    private Group(Limits limits, ReservedCapacity reservedCapacity) {
      this.limits = limits;
      this.reservedCapacity = reservedCapacity;
    }
  }

  private static final class Counters {
    long requests, queued, operations, scanners, cleanup, queuedBytes, reservedBytes, allocatedBytes, retiredScanners;
    long peakScanners, peakAllocatedBytes;

    void admit(long bytes) { requests++; reservedBytes += bytes; }
    void releaseAdmission(long bytes) { requests--; reservedBytes -= bytes; }
    void add(Work work, int sign) {
      queued += sign * (long) work.queued();
      operations += sign * (long) work.operations();
      scanners += sign * (long) work.scanners();
      cleanup += sign * (long) work.cleanup();
      queuedBytes += sign * work.queuedBytes();
      peakScanners = Math.max(peakScanners, scanners);
    }
    boolean empty() { return queued == 0 && operations == 0 && scanners == 0 && cleanup == 0 && allocatedBytes == 0; }
    Snapshot snapshot() { return new Snapshot(requests, queued, operations, scanners, cleanup, queuedBytes, reservedBytes,
        allocatedBytes, retiredScanners, peakScanners, peakAllocatedBytes); }
  }
}
