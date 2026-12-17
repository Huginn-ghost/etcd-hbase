package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationRepository;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class MutationOwnerLaneTest {
  private static final String GROUP = "group-a";
  private static final ByteKey DIGEST = ByteKey.copyOf(new byte[32]);
  private static final ByteKey CONTEXT = ByteKey.copyOf("context".getBytes(StandardCharsets.UTF_8));
  private static final long LONG_TIMEOUT = TimeUnit.SECONDS.toNanos(30);

  @Test
  void ownerQueueRejectionRetainsRequestCorrelationAndConfiguredCapacity() throws Exception {
    var started = new CountDownLatch(1);
    var firstWork = new CompletableFuture<OwnerForwarding.Reply>();
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      started.countDown();
      return firstWork;
    }, 0)) {
      var firstScope = RequestScope.withoutDeadline();
      var rejectedScope = RequestScope.withoutDeadline();
      rejectedScope.attachResourceRejectionObserver(
          java.util.UUID.fromString("4ab237de-8751-41f0-a589-4b833cc1bf13"),
          "KV_UNARY", fixture.metrics::recordResourceRejection);
      try {
        var firstRequest = request(LONG_TIMEOUT);
        var first = fixture.lane.receive("trusted-peer", firstRequest, firstScope);
        assertTrue(started.await(5, TimeUnit.SECONDS));
        var rejected = fixture.lane.receive("trusted-peer", request(LONG_TIMEOUT), rejectedScope);
        var unknown = assertInstanceOf(OwnerForwarding.Unknown.class,
            rejected.get(5, TimeUnit.SECONDS));
        assertEquals(BackendFailure.Category.RESOURCE_LIMIT, unknown.category());

        var event = fixture.metrics.resourceRejectionHistory().get(0);
        assertEquals("4ab237de-8751-41f0-a589-4b833cc1bf13", event.traceId().toString());
        assertEquals("KV_UNARY", event.methodClass());
        assertEquals(RequestScope.ResourceRejectionReason.MUTATION_OWNER_QUEUE_CAPACITY,
            event.reason());
        assertEquals(RequestScope.ResourceDimension.QUEUED_TASKS,
            event.capacity().dimension());
        assertEquals(1, event.capacity().used());
        assertEquals(1, event.capacity().capacity());
        assertEquals(1, event.capacity().attempted());
        firstWork.complete(new OwnerForwarding.Completed(
            firstRequest.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, first.get(5, TimeUnit.SECONDS));
      } finally {
        firstWork.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        rejectedScope.close();
      }
    }
  }

  @Test
  void nextRequestBindsOnlyAfterThePreviousPublicationFinalizes() throws Exception {
    var firstResult = new CompletableFuture<OwnerForwarding.Reply>();
    var firstStarted = new CountDownLatch(1);
    var firstBinding = new AtomicReference<InvocationBinding>();
    var secondBinding = new AtomicReference<InvocationBinding>();
    var calls = new AtomicInteger();
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      if (calls.getAndIncrement() == 0) {
        firstBinding.set(binding);
        firstStarted.countDown();
        return firstResult;
      }
      secondBinding.set(binding);
      return CompletableFuture.completedFuture(new OwnerForwarding.Completed(request.invocationId().bytes()));
    })) {
      var first = request(LONG_TIMEOUT);
      var second = request(LONG_TIMEOUT);
      var firstScope = RequestScope.withoutDeadline();
      var secondScope = RequestScope.withoutDeadline();
      try {
        var firstReply = fixture.lane.receive("trusted-peer", first, firstScope);
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));
        var secondReply = fixture.lane.receive("trusted-peer", second, secondScope);
        assertEquals(1, fixture.queue.snapshot().waiting());
        assertFalse(secondReply.isDone());
        assertTrue(fixture.repository.read(second.invocationId(), secondScope).join().isEmpty());

        InvocationBinding old = firstBinding.get();
        var slot = new PublicationSlot(old.transactionId(), old.invocationId(), 1, 0, 1,
            1, 2, true, ByteKey.copyOf(new byte[] {1}), DIGEST);
        fixture.state.updateAndGet(state -> state.publish(slot).finalizePublication(old.transactionId()));
        firstResult.complete(new OwnerForwarding.Completed(first.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, firstReply.get(5, TimeUnit.SECONDS));
        assertInstanceOf(OwnerForwarding.Completed.class, secondReply.get(5, TimeUnit.SECONDS));
        assertEquals(1, secondBinding.get().baseSequence());
        assertEquals(2, secondBinding.get().baseRevision());
      } finally {
        firstResult.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        secondScope.close();
      }
    }
  }

  @Test
  void queueWaitConsumesForwardedDeadlineBeforeBinding() throws Exception {
    var clock = new AtomicLong();
    var firstResult = new CompletableFuture<OwnerForwarding.Reply>();
    var started = new CountDownLatch(1);
    var calls = new AtomicInteger();
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      calls.incrementAndGet();
      started.countDown();
      return firstResult;
    }, clock)) {
      var first = request(LONG_TIMEOUT);
      var second = request(1_000);
      var firstScope = RequestScope.withoutDeadline();
      var secondScope = RequestScope.withoutDeadline();
      try {
        var firstReply = fixture.lane.receive("trusted-peer", first, firstScope);
        assertTrue(started.await(5, TimeUnit.SECONDS));
        var waiting = fixture.lane.receive("trusted-peer", second, secondScope);
        clock.set(1_000);
        firstResult.complete(new OwnerForwarding.Completed(first.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, firstReply.get(5, TimeUnit.SECONDS));
        var unknown = assertInstanceOf(OwnerForwarding.Unknown.class, waiting.get(5, TimeUnit.SECONDS));
        assertEquals(BackendFailure.Category.TIMEOUT, unknown.category());
        assertEquals(1, calls.get());
        assertTrue(fixture.repository.read(second.invocationId(), secondScope).join().isEmpty());
      } finally {
        firstResult.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        secondScope.close();
      }
    }
  }

  @Test
  void queueWaitReducesTheBudgetPassedToTheReceiver() throws Exception {
    var clock = new AtomicLong();
    var firstResult = new CompletableFuture<OwnerForwarding.Reply>();
    var started = new CountDownLatch(1);
    var observedBudget = new AtomicLong(-1);
    var calls = new AtomicInteger();
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      if (calls.getAndIncrement() == 0) {
        started.countDown();
        return firstResult;
      }
      observedBudget.set(request.remainingTimeoutNanos());
      return CompletableFuture.completedFuture(new OwnerForwarding.Completed(request.invocationId().bytes()));
    }, clock)) {
      var first = request(LONG_TIMEOUT);
      var second = request(TimeUnit.SECONDS.toNanos(1));
      var firstScope = RequestScope.withoutDeadline();
      var secondScope = RequestScope.withoutDeadline();
      try {
        var firstReply = fixture.lane.receive("trusted-peer", first, firstScope);
        assertTrue(started.await(5, TimeUnit.SECONDS));
        var waiting = fixture.lane.receive("trusted-peer", second, secondScope);
        clock.set(TimeUnit.MILLISECONDS.toNanos(400));
        firstResult.complete(new OwnerForwarding.Completed(first.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, firstReply.get(5, TimeUnit.SECONDS));
        assertInstanceOf(OwnerForwarding.Completed.class, waiting.get(5, TimeUnit.SECONDS));
        assertEquals(TimeUnit.MILLISECONDS.toNanos(600), observedBudget.get());
      } finally {
        firstResult.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        secondScope.close();
      }
    }
  }

  @Test
  void malformedCompletedReceiptDoesNotBecomeSuccess() throws Exception {
    try (Fixture fixture = new Fixture((request, binding, identity, scope) ->
        CompletableFuture.completedFuture(new OwnerForwarding.Completed(new byte[] {1})))) {
      try (RequestScope scope = RequestScope.withoutDeadline()) {
        var unknown = assertInstanceOf(OwnerForwarding.Unknown.class,
            fixture.lane.receive("trusted-peer", request(LONG_TIMEOUT), scope).get(5, TimeUnit.SECONDS));
        assertEquals(BackendFailure.Category.UNKNOWN, unknown.category());
      }
    }
  }

  @Test
  void indeterminateOwnerReplyKeepsTheDurableWriterTicket() throws Exception {
    try (Fixture fixture = new Fixture((request, binding, identity, scope) ->
        CompletableFuture.completedFuture(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN)), true);
        RequestScope scope = RequestScope.withoutDeadline()) {
      MutationForwardRequest operation = request(LONG_TIMEOUT);
      var reply = assertInstanceOf(OwnerForwarding.Unknown.class,
          fixture.lane.receive("trusted-peer", operation, scope).get(5, TimeUnit.SECONDS));

      assertEquals(BackendFailure.Category.UNKNOWN, reply.category());
      assertEquals(1, fixture.state.get().backupWriterTickets().size(),
          "maintenance must continue to see an owner result whose publication is unresolved");
      var retained = fixture.state.get().backupWriterTickets().getFirst();
      assertEquals(BackupWriterTicketWork.ticketIdForInvocation(operation.invocationId()), retained.ticketId());

      try (RequestScope retryScope = RequestScope.withoutDeadline()) {
        var retry = assertInstanceOf(OwnerForwarding.Unknown.class,
            fixture.lane.receive("trusted-peer", operation, retryScope).get(5, TimeUnit.SECONDS));
        assertEquals(BackendFailure.Category.UNKNOWN, retry.category());
      }
      assertEquals(java.util.List.of(retained), fixture.state.get().backupWriterTickets(),
          "same-invocation retry must read back the retained ticket instead of leaking another one");
    }
  }

  @Test
  void cancellingQueuedRetryDoesNotReleaseTheActiveInvocationTicket() throws Exception {
    var firstResult = new CompletableFuture<OwnerForwarding.Reply>();
    var firstStarted = new CountDownLatch(1);
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      firstStarted.countDown();
      return firstResult;
    }, true)) {
      var operation = request(LONG_TIMEOUT);
      var firstScope = RequestScope.withoutDeadline();
      var retryScope = RequestScope.withoutDeadline();
      try {
        var first = fixture.lane.receive("trusted-peer", operation, firstScope);
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));
        var retry = fixture.lane.receive("trusted-peer", operation, retryScope);
        assertEquals(1, fixture.queue.snapshot().waiting());
        assertEquals(1, fixture.state.get().backupWriterTickets().size());

        retryScope.cancel();
        var cancelled = assertInstanceOf(OwnerForwarding.Unknown.class, retry.get(5, TimeUnit.SECONDS));
        assertEquals(BackendFailure.Category.CANCELLED, cancelled.category());
        assertEquals(1, fixture.state.get().backupWriterTickets().size(),
            "a queued retry must not release the active request's shared durable ticket");

        firstResult.complete(new OwnerForwarding.Completed(operation.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, first.get(5, TimeUnit.SECONDS));
        assertTrue(fixture.state.get().backupWriterTickets().isEmpty());
      } finally {
        firstResult.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        retryScope.close();
      }
    }
  }

  @Test
  void persistentFenceDrainsAdmittedMutationAndRejectsQueuedMutation() throws Exception {
    var firstResult = new CompletableFuture<OwnerForwarding.Reply>();
    var firstStarted = new CountDownLatch(1);
    var calls = new AtomicInteger();
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      if (calls.incrementAndGet() == 1) {
        firstStarted.countDown();
        return firstResult;
      }
      return CompletableFuture.completedFuture(new OwnerForwarding.Completed(request.invocationId().bytes()));
    }, true)) {
      var firstScope = RequestScope.withoutDeadline();
      var secondScope = RequestScope.withoutDeadline();
      try {
        var firstRequest = request(LONG_TIMEOUT);
        var first = fixture.lane.receive("trusted-peer", firstRequest, firstScope);
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));
        assertEquals(1, fixture.state.get().backupWriterTickets().size());

        var operationId = java.util.UUID.fromString("00000000-0000-0000-0000-000000000067");
        fixture.state.updateAndGet(state -> state.beginBackupMaintenance(operationId));
        var second = fixture.lane.receive("trusted-peer", request(LONG_TIMEOUT), secondScope);
        assertTrue(second.isDone(), "fenced admission must reject before entering the local queue");
        var rejected = assertInstanceOf(OwnerForwarding.Unknown.class, second.join());
        assertEquals(BackendFailure.Category.UNAVAILABLE, rejected.category());
        assertEquals(1, calls.get());
        assertEquals(1, fixture.state.get().backupWriterTickets().size());

        firstResult.complete(new OwnerForwarding.Completed(firstRequest.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, first.get(5, TimeUnit.SECONDS));
        assertEquals(1, calls.get());
        assertTrue(fixture.state.get().backupWriterTickets().isEmpty());
        assertEquals(BackupMaintenanceFence.Phase.FENCING,
            fixture.state.get().backupMaintenanceFence().orElseThrow().phase());
      } finally {
        firstResult.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        secondScope.close();
      }
    }
  }

  @Test
  void queuedMutationRechecksPersistentFenceBeforeProcessing() throws Exception {
    var firstResult = new CompletableFuture<OwnerForwarding.Reply>();
    var firstStarted = new CountDownLatch(1);
    var calls = new AtomicInteger();
    try (Fixture fixture = new Fixture((request, binding, identity, scope) -> {
      if (calls.incrementAndGet() == 1) {
        firstStarted.countDown();
        return firstResult;
      }
      return CompletableFuture.completedFuture(
          new OwnerForwarding.Completed(request.invocationId().bytes()));
    }, true)) {
      var firstScope = RequestScope.withoutDeadline();
      var queuedScope = RequestScope.withoutDeadline();
      try {
        var firstRequest = request(LONG_TIMEOUT);
        var first = fixture.lane.receive("trusted-peer", firstRequest, firstScope);
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

        var queued = fixture.lane.receive("trusted-peer", request(LONG_TIMEOUT), queuedScope);
        assertEquals(1, fixture.queue.snapshot().waiting());
        assertFalse(queued.isDone());
        fixture.state.updateAndGet(state -> state.beginBackupMaintenance(
            java.util.UUID.fromString("00000000-0000-0000-0000-000000000068")));

        firstResult.complete(new OwnerForwarding.Completed(firstRequest.invocationId().bytes()));
        assertInstanceOf(OwnerForwarding.Completed.class, first.get(5, TimeUnit.SECONDS));
        var rejected = assertInstanceOf(OwnerForwarding.Unknown.class, queued.get(5, TimeUnit.SECONDS));
        assertEquals(BackendFailure.Category.UNAVAILABLE, rejected.category());
        assertEquals(1, calls.get(), "the queued mutation must not reach its processor");
        assertTrue(fixture.state.get().backupWriterTickets().isEmpty());
        assertEquals(BackupMaintenanceFence.Phase.FENCING,
            fixture.state.get().backupMaintenanceFence().orElseThrow().phase());
      } finally {
        firstResult.complete(new OwnerForwarding.Unknown(BackendFailure.Category.UNKNOWN));
        firstScope.close();
        queuedScope.close();
      }
    }
  }

  private static MutationForwardRequest request(long timeout) {
    ByteKey operation = ByteKey.copyOf(new byte[] {1, 2, 3});
    return new MutationForwardRequest(GROUP, InvocationId.create(),
        MutationForwardRequest.digest(GROUP, operation), DIGEST, CONTEXT, 1, timeout,
        MutationForwardRequest.MAX_HOPS, operation);
  }

  private static final class Fixture implements AutoCloseable {
    private final AtomicReference<CommitState> state = new AtomicReference<>(
        CommitState.initial(DIGEST, 1).claimOwner("owner", 0, Long.MAX_VALUE));
    private final MemoryInvocations repository = new MemoryInvocations();
    private final SerialMutationQueue queue;
    private final RequestMetrics metrics = new RequestMetrics();
    private final MutationOwnerLane lane;

    private Fixture(MutationForwardReceiver.MutationProcessor processor) {
      this(processor, null);
    }

    private Fixture(MutationForwardReceiver.MutationProcessor processor, AtomicLong clock) {
      this(processor, clock, false);
    }

    private Fixture(MutationForwardReceiver.MutationProcessor processor, boolean backupReady) {
      this(processor, null, backupReady);
    }

    private Fixture(MutationForwardReceiver.MutationProcessor processor, int maxQueued) {
      this(processor, null, false, maxQueued);
    }

    private Fixture(MutationForwardReceiver.MutationProcessor processor, AtomicLong clock,
        boolean backupReady) {
      this(processor, clock, backupReady, 2);
    }

    private Fixture(MutationForwardReceiver.MutationProcessor processor, AtomicLong clock,
        boolean backupReady, int maxQueued) {
      queue = new SerialMutationQueue(maxQueued, 20_000, Duration.ofSeconds(30));
      if (backupReady) state.set(backupReadyState());
      CommitControlStore control = new CommitControlStore() {
        @Override public Optional<String> tableGroupId() { return Optional.of(GROUP); }
        @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
          var observed = state.get();
          return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(observed,
              java.nio.ByteBuffer.allocate(Long.BYTES).putLong(observed.stateVersion()).array())));
        }
        @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState value, RequestScope scope) {
          throw new UnsupportedOperationException();
        }
        @Override public CompletableFuture<Boolean> compareAndSet(
            ControlSnapshot expected, CommitState value, RequestScope scope) {
          return CompletableFuture.completedFuture(state.compareAndSet(expected.state(), value));
        }
      };
      var identity = new AuthorizedBackendIdentity("provider", "fixture", "context",
          new AuthenticationScope(GROUP, "profile"), Set.of(GROUP), 0);
      var receiver = new MutationForwardReceiver(control, new InvocationService(repository),
          (peer, request, barrierGeneration, scope) -> CompletableFuture.completedFuture(
              CommitAuthorizationProofTestSupport.verified(identity, DIGEST, barrierGeneration)), processor);
      lane = clock == null ? new MutationOwnerLane(GROUP, queue, receiver, metrics)
          : new MutationOwnerLane(GROUP, queue, receiver, clock::get);
    }

    @Override public void close() throws Exception {
      queue.close();
      queue.drained().get(5, TimeUnit.SECONDS);
      assertTrue(queue.awaitTermination(Duration.ofSeconds(5)));
    }
  }

  private static CommitState backupReadyState() {
    return CommitState.restore(CommitState.EVENT_REGISTRY_FORMAT_VERSION, DIGEST, Optional.of("owner"),
        1, Long.MAX_VALUE, 1, 0, 1, 0, 1, Optional.empty(), 0,
        Optional.of(ByteKey.copyOf(new byte[16])), Optional.empty(), 1, true, 0);
  }

  private static final class MemoryInvocations implements InvocationRepository {
    private final Map<InvocationId, InvocationBinding> bindings = new ConcurrentHashMap<>();

    @Override public CompletableFuture<Optional<InvocationBinding>> read(InvocationId id, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(bindings.get(id)));
    }

    @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
        InvocationBinding value, RequestScope scope) {
      var previous = bindings.putIfAbsent(value.invocationId(), value);
      return CompletableFuture.completedFuture(previous == null
          ? SystemRecordStore.CreateResult.CREATED : SystemRecordStore.CreateResult.ALREADY_PRESENT);
    }

    @Override public CompletableFuture<Boolean> compareAndSet(
        InvocationBinding expected, InvocationBinding replacement, RequestScope scope) {
      return CompletableFuture.completedFuture(bindings.replace(expected.invocationId(), expected, replacement));
    }
  }
}
