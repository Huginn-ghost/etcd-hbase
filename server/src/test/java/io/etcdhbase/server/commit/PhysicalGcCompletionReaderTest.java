package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PhysicalGcCompletionReaderTest {
  private static final ByteKey PROFILE = bytes(32, 1);
  private static final InvocationId OPERATION = InvocationId.create();
  private static final GcCheckpoint.RegistryBinding REGISTRIES =
      new GcCheckpoint.RegistryBinding(PROFILE, bytes(16, 2), bytes(16, 3), bytes(16, 4));

  @Test
  void durableOlderReceiptSurvivesANewerPendingSweepAndOwnerTakeover() {
    var summary = summary(OPERATION, 11, 10, 20);
    var selected = state().publishPhysicalCompaction(summary).claimOwner("next", 10_000, 20_000)
        .selectCompaction(20, InvocationId.create());
    var control = control(new AtomicReference<>(selected));
    try (var scope = scope()) {
      var reader = new PhysicalGcCompletionReader(control, REGISTRIES, 2, 3);
      assertEquals(PhysicalCompactionWaiter.Progress.COMPLETE, reader.readNext(target(), scope).join());
    }
  }

  @Test
  void storageFailureAndForeignTargetCannotBecomeCompletion() {
    var control = mock(CommitControlStore.class);
    when(control.read(any())).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("unavailable")));
    try (var scope = scope()) {
      var reader = new PhysicalGcCompletionReader(control, REGISTRIES, 2, 3);
      assertThrows(CompletionException.class, () -> reader.readNext(target(), scope).join());
      var foreign = new CompactionOperation(OPERATION, PROFILE, PROFILE, bytes(32, 8), 10, 30, 3,
          20, 10, PROFILE, CompactionOperation.Stage.LOGICAL);
      assertThrows(CompletionException.class, () -> reader.readNext(foreign, scope).join());
      verify(control, times(1)).read(any());
    }
  }

  @Test
  void successorSummaryMustDominateBothBoundsAndBothTopologies() {
    var next = InvocationId.create();
    var selected = state().selectCompaction(20, next).publishPhysicalCompaction(summary(next, 101, 20, 40));
    var control = control(new AtomicReference<>(selected));
    try (var scope = scope()) {
      assertEquals(PhysicalCompactionWaiter.Progress.COMPLETE,
          new PhysicalGcCompletionReader(control, REGISTRIES, 2, 3).readNext(target(), scope).join());
      assertEquals(PhysicalCompactionWaiter.Progress.WAITING,
          new PhysicalGcCompletionReader(control, REGISTRIES, 3, 2).readNext(target(), scope).join());
      var outside = new CompactionOperation(OPERATION, PROFILE, PROFILE, PROFILE, 10, 30, 3,
          41, 10, PROFILE, CompactionOperation.Stage.LOGICAL);
      assertEquals(PhysicalCompactionWaiter.Progress.WAITING,
          new PhysicalGcCompletionReader(control, REGISTRIES, 2, 3).readNext(outside, scope).join());
    }
  }

  private static CommitControlStore control(AtomicReference<CommitState> state) {
    var control = mock(CommitControlStore.class);
    when(control.read(any())).thenAnswer(call -> CompletableFuture.completedFuture(
        Optional.of(new ControlSnapshot(state.get(), new byte[] {1}))));
    return control;
  }

  private static CommitState state() {
    return CommitState.restore(6, PROFILE, Optional.of("owner"), 3, 10_000, 100,
        50, 30, 50, 30, Optional.empty(), 10, Optional.of(REGISTRIES.eventNamespace()),
        Optional.empty(), 1, true, 4, Optional.of(OPERATION));
  }

  private static CompactionOperation target() {
    return new CompactionOperation(OPERATION, PROFILE, PROFILE, PROFILE, 10, 30, 3,
        20, 10, PROFILE, CompactionOperation.Stage.LOGICAL);
  }

  private static PhysicalCompactionSummary summary(InvocationId operation, long generation, long revision, long sequence) {
    return new PhysicalCompactionSummary(operation, generation, 3, 4, revision, sequence, revision, sequence,
        REGISTRIES, 2, 3, PhysicalCompactionSummary.allDomains(), PROFILE);
  }

  private static RequestScope scope() { return RequestScope.withTimeout(Duration.ofSeconds(5)); }

  private static ByteKey bytes(int length, int value) {
    var bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return ByteKey.copyOf(bytes);
  }
}
