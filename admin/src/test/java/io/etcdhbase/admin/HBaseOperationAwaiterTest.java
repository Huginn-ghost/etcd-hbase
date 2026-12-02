package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class HBaseOperationAwaiterTest {
  @Test
  void preservesBackendFailureAndCancelsAnExpiredOperation() {
    var unavailable = new IOException("private-fixture-diagnostic");
    assertSame(
        unavailable,
        assertThrows(
            IOException.class,
            () ->
                HBaseOperationAwaiter.await(
                    CompletableFuture.failedFuture(unavailable), Duration.ZERO)));
    var pending = new CompletableFuture<Void>();
    assertThrows(TimeoutException.class, () -> HBaseOperationAwaiter.await(pending, Duration.ZERO));
    assertTrue(pending.isCancelled());
  }

  @Test
  void preservesInterruptionAndCancelsThePendingOperation() {
    var pending = new CompletableFuture<Void>();
    try {
      Thread.currentThread().interrupt();
      assertThrows(
          InterruptedException.class,
          () -> HBaseOperationAwaiter.await(pending, Duration.ofSeconds(30)));
      assertTrue(Thread.currentThread().isInterrupted());
      assertTrue(pending.isCancelled());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void closesAnOwnedResourceThatArrivesAfterTimeout() throws Exception {
    var unavailable = new IOException("private-fixture-diagnostic");
    assertSame(
        unavailable,
        assertThrows(
            IOException.class,
            () ->
                HBaseOperationAwaiter.awaitOwned(
                    CompletableFuture.failedFuture(unavailable), Duration.ZERO)));

    var opening = new CompletableFuture<AutoCloseable>();
    var closeCount = new AtomicInteger();
    var closed = new CountDownLatch(1);
    assertThrows(
        TimeoutException.class,
        () -> HBaseOperationAwaiter.awaitOwned(opening, Duration.ZERO));
    assertFalse(opening.isCancelled());

    opening.complete(
        () -> {
          closeCount.incrementAndGet();
          closed.countDown();
        });

    assertTrue(closed.await(5, TimeUnit.SECONDS));
    assertEquals(1, closeCount.get());
  }

  @Test
  void restoresInterruptionAndClosesAnOwnedResourceThatArrivesLater() throws Exception {
    var opening = new CompletableFuture<AutoCloseable>();
    var closeCount = new AtomicInteger();
    var closed = new CountDownLatch(1);
    try {
      Thread.currentThread().interrupt();
      assertThrows(
          InterruptedException.class,
          () -> HBaseOperationAwaiter.awaitOwned(opening, Duration.ofSeconds(30)));
      assertTrue(Thread.currentThread().isInterrupted());
      assertFalse(opening.isCancelled());
    } finally {
      Thread.interrupted();
    }

    opening.complete(
        () -> {
          closeCount.incrementAndGet();
          closed.countDown();
        });

    assertTrue(closed.await(5, TimeUnit.SECONDS));
    assertEquals(1, closeCount.get());
  }
}
