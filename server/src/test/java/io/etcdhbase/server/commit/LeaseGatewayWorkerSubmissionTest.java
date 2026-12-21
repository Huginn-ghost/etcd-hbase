package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class LeaseGatewayWorkerSubmissionTest {
  private static final String GROUP = "group";
  private static final BudgetManager.Reservation RESERVATION =
      new BudgetManager.Reservation(0, 1024, 1 << 20, 10 << 20, 1 << 20);

  @ParameterizedTest
  @ValueSource(strings = {"grant", "revoke"})
  void rejectedWorkerSubmissionCompletesTheObserverAndProducer(String operation) throws Exception {
    var limits = new BudgetManager.Limits(2, 0, 2, 1, 1, 0, 32 << 20);
    var budgets = new BudgetManager(limits, Map.of(GROUP, limits), limits);
    var scope = RequestScope.withTimeout(Duration.ofSeconds(5));
    var drained = new CompletableFuture<Void>();
    var terminal = new AtomicBoolean();
    @SuppressWarnings("unchecked")
    StreamObserver<Object> observer = mock(StreamObserver.class);
    try {
      scope.trackPhysicalProducer(drained);
      var account = budgets.admit(GROUP, scope, RESERVATION);
      assertNotNull(account);
      Executor rejecting = ignored -> {
        throw new RejectedExecutionException("synthetic worker saturation");
      };

      LeaseGateway.submitLeaseWorker(operation, rejecting,
          () -> { throw new AssertionError("rejected work must not run"); },
          scope, observer, terminal, drained);

      assertTrue(drained.isDone());
      assertFalse(scope.physicalProducersCompletion().toCompletableFuture().isDone());
      ArgumentCaptor<Throwable> failure = ArgumentCaptor.forClass(Throwable.class);
      verify(observer).onError(failure.capture());
      assertEquals(Status.Code.RESOURCE_EXHAUSTED,
          Status.fromThrowable(failure.getValue()).getCode());
      scope.close();
      scope.physicalProducersCompletion().toCompletableFuture().get(2, TimeUnit.SECONDS);
      assertEquals(0, budgets.snapshot().requests());
    } finally {
      scope.close();
    }
  }

  @Test
  void fatalSynchronousWorkerFailureIsPropagatedAfterSettlement() throws Exception {
    var limits = new BudgetManager.Limits(1, 0, 1, 1, 1, 0, 32 << 20);
    var budgets = new BudgetManager(limits, Map.of(GROUP, limits), limits);
    var scope = RequestScope.withTimeout(Duration.ofSeconds(5));
    var drained = new CompletableFuture<Void>();
    var terminal = new AtomicBoolean();
    @SuppressWarnings("unchecked")
    StreamObserver<Object> observer = mock(StreamObserver.class);
    var fatal = new AssertionError("synthetic executor failure");
    try {
      scope.trackPhysicalProducer(drained);
      assertNotNull(budgets.admit(GROUP, scope, RESERVATION));
      Executor rejecting = ignored -> {
        throw fatal;
      };

      assertSame(fatal, assertThrows(AssertionError.class,
          () -> LeaseGateway.submitLeaseWorker("grant", rejecting, () -> {},
              scope, observer, terminal, drained)));

      assertTrue(drained.isDone());
      verify(observer).onError(org.mockito.ArgumentMatchers.any(Throwable.class));
      scope.close();
      assertEquals(0, budgets.snapshot().requests());
    } finally {
      scope.close();
    }
  }
}
