package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitDecisionRepository;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationRepository;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.lease.LeaseTimeObservation;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Exercises worker retry, receiver binding, outcome resolution and durable writer tickets together. */
class ExpiryRetryProtocolTest {
  private static final String GROUP = "expiry-retry";
  private static final ByteKey DIGEST = ByteKey.copyOf(new byte[32]);
  private static final Clock CLOCK = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);

  @Test
  void unknownAfterBindConvergesBeforeWorkerCreatesAnotherAttempt() {
    var fixture = new Fixture();
    try (var scope = RequestScope.withoutDeadline()) {
      assertFalse(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      InvocationId original = fixture.requests.getFirst().invocationId();
      assertEquals(InvocationBinding.State.PREPARING, fixture.bindings.get(original).state());
      assertTrue(fixture.hasTicket(original));

      var competing = fixture.advanceWithoutArchivedDecision();
      assertFalse(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      assertEquals(original, fixture.requests.get(1).invocationId());
      assertEquals(InvocationBinding.State.PREPARING, fixture.bindings.get(original).state());
      assertTrue(fixture.hasTicket(original), "an unavailable decision must not release the ticket");

      fixture.decision.set(CommitDecision.from(competing));
      assertFalse(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      assertEquals(original, fixture.requests.get(2).invocationId());
      assertEquals(InvocationBinding.State.NOT_SELECTED, fixture.bindings.get(original).state());
      assertFalse(fixture.hasTicket(original));

      assertTrue(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      assertNotEquals(original, fixture.requests.get(3).invocationId());
      assertEquals(1, fixture.executorCalls.get());
      assertEquals(2, fixture.checkpoint.get().sequence(),
          "the newly dispatched real expiry executor must advance the checkpoint from the new base");
    }
  }

  @Test
  void selectedUnknownAttemptIsResolvedWithoutExecutingANewMutation() {
    var fixture = new Fixture();
    try (var scope = RequestScope.withoutDeadline()) {
      assertFalse(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      InvocationId original = fixture.requests.getFirst().invocationId();
      var slot = fixture.publishOriginal(original);
      assertFalse(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      assertEquals(original, fixture.requests.get(1).invocationId());
      assertTrue(fixture.hasTicket(original));
      assertEquals(0, fixture.executorCalls.get());

      fixture.decision.set(CommitDecision.from(slot));
      fixture.control.state.updateAndGet(state -> state.finalizePublication(slot.transactionId()));
      assertTrue(fixture.worker.sendStep(fixture.owner, 0, scope).join());
      assertEquals(original, fixture.requests.get(2).invocationId());
      assertFalse(fixture.hasTicket(original));
      assertEquals(0, fixture.executorCalls.get(), "selected work must be resolved without replay");
    }
  }

  private static final class Fixture {
    private final Control control = new Control(initialState());
    private final CommitOwnerService.OwnerToken owner =
        new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    private final Map<InvocationId, InvocationBinding> bindings = new ConcurrentHashMap<>();
    private final List<MutationForwardRequest> requests = new ArrayList<>();
    private final java.util.concurrent.atomic.AtomicInteger executorCalls = new java.util.concurrent.atomic.AtomicInteger();
    private final AtomicReference<CommitDecision> decision = new AtomicReference<>();
    private final AtomicReference<io.etcdhbase.core.lease.LeaseExpiryCheckpoint> checkpoint = new AtomicReference<>();
    private final LeaseExpiryWorker worker;

    private Fixture() {
      var repository = invocationRepository();
      var invocations = new InvocationService(repository);
      var decisions = mock(CommitDecisionRepository.class);
      when(decisions.read(anyLong(), any())).thenAnswer(call ->
          CompletableFuture.completedFuture(Optional.ofNullable(decision.get())));
      var executor = expiryExecutor(invocations);
      var budgets = budgets();
      var processor = new LeaseExpiryStepOwnerProcessor(GROUP, () -> Optional.of(owner), budgets,
          LeaseBudgetProfile.EXPIRY_WORKER_MEMORY, executor,
          new CommitOutcomeResolver(control, decisions), invocations, CLOCK);
      var identity = new AuthorizedBackendIdentity("test-provider", "subject", "context",
          new AuthenticationScope(GROUP, "profile"), Set.of(GROUP), 1);
      var receiver = new MutationForwardReceiver(control, invocations,
          (peer, request, generation, scope) -> CompletableFuture.completedFuture(
              CommitAuthorizationProofTestSupport.verified(identity, DIGEST, generation)),
          processor, CLOCK);
      var relay = new MutationRelay(control,
          (group, instance, epoch) -> CompletableFuture.completedFuture(
              new OwnerForwarding.Route(instance, epoch, "local", "peer")),
          (route, request, scope) -> {
            requests.add(request);
            return receiver.receive("peer", request, scope);
          });
      var ownerLease = mock(M3OwnerLease.class);
      when(ownerLease.currentToken()).thenReturn(Optional.of(owner));
      worker = new LeaseExpiryWorker(GROUP, DIGEST, 4, 10_000, control,
          mock(SystemRecordStore.class), ownerLease, relay, identity,
          () -> new LeaseTimeObservation(20, 20, true), budgets,
          LeaseBudgetProfile.EXPIRY_WORKER_MEMORY, Runnable::run,
          mock(ScheduledExecutorService.class), CLOCK, new RequestMetrics());
    }

    private LeaseExpiryStepExecutor expiryExecutor(InvocationService invocations) {
      var views = mock(io.etcdhbase.core.commit.ReadViewService.class);
      var pin = mock(io.etcdhbase.core.commit.PinnedReadView.class);
      var view = mock(io.etcdhbase.core.commit.ReadView.class);
      when(pin.view()).thenReturn(view);
      when(view.barrierSequence()).thenAnswer(call -> control.state.get().publishedSequence());
      when(view.targetRevision()).thenAnswer(call -> control.state.get().publishedRevision());
      when(view.selectedDecision()).thenReturn(Optional.empty());
      when(views.openAuxiliary(any(), any())).thenReturn(CompletableFuture.completedFuture(pin));
      var leases = mock(io.etcdhbase.core.commit.LeaseReadView.class);
      when(leases.expiryCheckpoint(any(), any(), any())).thenReturn(
          CompletableFuture.completedFuture(Optional.empty()));
      when(leases.finish(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
      var preparation = mock(LeaseAuxiliaryMutationPreparation.class);
      var manifest = mock(io.etcdhbase.core.commit.ManifestRoot.class);
      when(manifest.systemIdentity()).thenReturn(DIGEST);
      when(preparation.prepare(any(), any(), any(), any(), any(), any())).thenAnswer(call -> {
        executorCalls.incrementAndGet();
        InvocationBinding binding = call.getArgument(0);
        java.util.Iterator<io.etcdhbase.core.commit.PreparedAuxiliaryRecord> records = call.getArgument(2);
        var record = records.next();
        assertFalse(records.hasNext());
        assertEquals(io.etcdhbase.core.commit.SystemRecordType.LEASE_EXPIRY_CHECKPOINT, record.targetType());
        checkpoint.set(io.etcdhbase.core.lease.LeaseExpiryCheckpoint.decode(record.payload()));
        var sealed = invocations.transition(binding, binding.seal(DIGEST), call.getArgument(4)).join();
        return CompletableFuture.completedFuture(new LeaseAuxiliaryMutationPreparation.Sealed(sealed, manifest));
      });
      var publisher = mock(io.etcdhbase.core.commit.CommitPublisher.class);
      when(publisher.publish(any(), any(), any(), any(), any())).thenAnswer(call -> {
        InvocationBinding binding = call.getArgument(0);
        var state = control.state.get();
        var slot = new PublicationSlot(binding.transactionId(), binding.invocationId(), binding.preparedOwnerEpoch(),
            state.publishedSequence(), state.publishedRevision(), state.publishedSequence() + 1,
            state.publishedRevision(), false, DIGEST, DIGEST);
        control.state.set(state.publish(slot).finalizePublication(slot.transactionId()));
        var published = CommitDecision.from(slot);
        decision.set(published);
        return CompletableFuture.completedFuture(new CommitOutcomeResolver.Resolution(
            CommitOutcomeResolver.State.SELECTED_FINALIZED, Optional.of(published), Optional.empty()));
      });
      return new LeaseExpiryStepExecutor(GROUP, DIGEST, 4, control, views, leases,
          mock(SystemRecordStore.class), () -> new LeaseTimeObservation(20, 20, true), CLOCK,
          preparation, publisher, mock(LeaseRevocationExecutor.class), new RequestMetrics());
    }

    private InvocationRepository invocationRepository() {
      return new InvocationRepository() {
        @Override public CompletableFuture<Optional<InvocationBinding>> read(InvocationId id, RequestScope scope) {
          return CompletableFuture.completedFuture(Optional.ofNullable(bindings.get(id)));
        }
        @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
            InvocationBinding proposed, RequestScope scope) {
          boolean created = bindings.putIfAbsent(proposed.invocationId(), proposed) == null;
          if (created && bindings.size() == 1) control.failNextRead.set(true);
          return CompletableFuture.completedFuture(created ? SystemRecordStore.CreateResult.CREATED
              : SystemRecordStore.CreateResult.ALREADY_PRESENT);
        }
        @Override public CompletableFuture<Boolean> compareAndSet(
            InvocationBinding expected, InvocationBinding replacement, RequestScope scope) {
          return CompletableFuture.completedFuture(bindings.replace(expected.invocationId(), expected, replacement));
        }
      };
    }

    private PublicationSlot advanceWithoutArchivedDecision() {
      var state = control.state.get();
      var slot = new PublicationSlot(TransactionId.create(), InvocationId.create(), state.ownerEpoch(),
          state.publishedSequence(), state.publishedRevision(), state.publishedSequence() + 1,
          state.publishedRevision() + 1, true, DIGEST, DIGEST);
      control.state.set(state.publish(slot).finalizePublication(slot.transactionId()));
      return slot;
    }

    private PublicationSlot publishOriginal(InvocationId id) {
      var binding = bindings.get(id).seal(DIGEST);
      bindings.put(id, binding);
      var state = control.state.get();
      var slot = new PublicationSlot(binding.transactionId(), id, binding.preparedOwnerEpoch(),
          binding.baseSequence(), binding.baseRevision(), binding.baseSequence() + 1,
          binding.baseRevision() + 1, true, DIGEST, DIGEST);
      control.state.set(state.publish(slot));
      return slot;
    }

    private boolean hasTicket(InvocationId id) {
      var ticketId = BackupWriterTicketWork.ticketIdForInvocation(id);
      return control.state.get().backupWriterTickets().stream().anyMatch(ticket -> ticket.ticketId().equals(ticketId));
    }
  }

  private static BudgetManager budgets() {
    var capacity = LeaseBudgetProfile.perGroupCapacity(1_572_864);
    var limits = new BudgetManager.Limits(capacity.requests(), capacity.queued(), capacity.operations(),
        capacity.scanners(), capacity.cleanup(), capacity.queuedBytes(), capacity.memoryBytes());
    return new BudgetManager(limits, Map.of(GROUP, limits), limits, capacity, Map.of(GROUP, capacity));
  }

  private static CommitState initialState() {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(DIGEST, 7).claimOwner("owner", 10, 50)
        .upgradeAuxiliaryFormat("owner", 1, 11).upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13).upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  private static final class Control implements CommitControlStore {
    private final AtomicReference<CommitState> state;
    private final AtomicBoolean failNextRead = new AtomicBoolean();
    private Control(CommitState initial) { state = new AtomicReference<>(initial); }
    @Override public Optional<String> tableGroupId() { return Optional.of(GROUP); }
    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      if (failNextRead.compareAndSet(true, false)) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      var current = state.get();
      return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(current, new byte[] {1})));
    }
    @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState initial, RequestScope scope) {
      throw new UnsupportedOperationException();
    }
    @Override public CompletableFuture<Boolean> compareAndSet(
        ControlSnapshot observed, CommitState replacement, RequestScope scope) {
      return CompletableFuture.completedFuture(state.compareAndSet(observed.state(), replacement));
    }
  }
}
