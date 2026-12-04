package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.request.RequestScope;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class RuntimeShutdownBudgetTest {
  @Test
  void allShutdownPhasesAndOperationScopesUseTheSameAbsoluteDeadline() {
    AtomicLong now = new AtomicLong(Long.MAX_VALUE - 5);
    RuntimeShutdownDeadline deadline = RuntimeShutdownDeadline.afterNanos(10, now::get);
    RequestScope memberOperation = deadline.newRequestScope();

    assertEquals(10, deadline.remainingNanos());
    assertEquals(10, memberOperation.remainingDeadlineNanos());

    long firstPhaseWait = deadline.limitWaitNanos(8);
    now.addAndGet(firstPhaseWait);

    assertEquals(2, deadline.remainingNanos());
    assertEquals(2, memberOperation.remainingDeadlineNanos());
    assertEquals(2, deadline.limitWaitNanos(8),
        "a later phase must receive only the remaining part of the original budget");

    now.addAndGet(2);
    assertTrue(deadline.isExpired());
    assertEquals(0, memberOperation.remainingDeadlineNanos());
    memberOperation.close();
  }

  @Test
  void expiredDeadlineCannotGiveAWaiterANewBudget() {
    AtomicLong now = new AtomicLong(100);
    RuntimeShutdownDeadline deadline = RuntimeShutdownDeadline.afterNanos(5, now::get);
    long originalDeadline = deadline.deadlineNanos();
    now.addAndGet(6);

    assertTrue(deadline.isExpired());
    assertEquals(0, deadline.remainingNanos());
    assertEquals(0, deadline.limitWaitNanos(1_000));
    assertEquals(originalDeadline, deadline.deadlineNanos(),
        "the absolute deadline remains unchanged after expiry");
    assertThrows(IllegalArgumentException.class,
        () -> RuntimeShutdownDeadline.afterNanos(-1, now::get));
  }
}
