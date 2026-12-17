package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import io.grpc.ManagedChannel;
import org.junit.jupiter.api.Test;

class RuntimeProcessCleanupTest {
  @Test
  void preservesPrimaryFailureAndClosesEveryProcess() throws Exception {
    var closed = new ArrayList<String>();
    var primary = new IllegalStateException("test failed");
    var cleanup = new IllegalArgumentException("close failed");
    M5AuthenticateGatewayProcessIT.closeProcesses(primary,
        () -> { closed.add("first"); throw cleanup; },
        null,
        () -> closed.add("second"));
    assertEquals(List.of("first", "second"), closed);
    assertArrayEquals(new Throwable[] {cleanup}, primary.getSuppressed());
  }

  @Test
  void reportsFirstCleanupFailureAfterClosingEveryProcess() {
    var closed = new ArrayList<String>();
    var first = new IllegalStateException("first close failed");
    var second = new AssertionError("second close failed");
    var thrown = assertThrows(IllegalStateException.class, () ->
        M5AuthenticateGatewayProcessIT.closeProcesses(null,
            () -> { closed.add("first"); throw first; },
            () -> { closed.add("second"); throw second; }));
    assertSame(first, thrown);
    assertArrayEquals(new Throwable[] {second}, thrown.getSuppressed());
    assertEquals(List.of("first", "second"), closed);
  }
  @Test
  void interruptedCleanupPreservesPrimaryAndClosesRemainingProcesses() throws Exception {
    var closed = new ArrayList<String>();
    var primary = new IllegalStateException("scenario failed");
    var interruption = new InterruptedException("close interrupted");
    try {
      M5AuthenticateGatewayProcessIT.closeProcesses(primary,
          () -> { closed.add("first"); throw interruption; },
          () -> closed.add("second"));
      assertEquals(List.of("first", "second"), closed);
      assertArrayEquals(new Throwable[] {interruption}, primary.getSuppressed());
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void dualResourcesPreserveScenarioFailureAndCloseBoth() {
    var closed = new ArrayList<String>();
    var body = new IllegalStateException("scenario failed");
    var cleanup = new IllegalArgumentException("second close failed");
    var result = assertThrows(IllegalStateException.class, () -> M4LeaseRpcIT.withTwoResources(
        () -> (AutoCloseable) () -> closed.add("first"),
        () -> (AutoCloseable) () -> { closed.add("second"); throw cleanup; },
        (first, second) -> { throw body; }));
    assertSame(body, result);
    assertArrayEquals(new Throwable[] {cleanup}, body.getSuppressed());
    assertEquals(List.of("second", "first"), closed);
  }

  @Test
  void dualResourcesCloseFirstWhenSecondCreationFails() {
    var closed = new ArrayList<String>();
    var failure = new IllegalStateException("second creation failed");
    var result = assertThrows(IllegalStateException.class, () -> M4LeaseRpcIT.withTwoResources(
        () -> (AutoCloseable) () -> closed.add("first"),
        () -> { throw failure; },
        (first, second) -> null));
    assertSame(failure, result);
    assertEquals(List.of("first"), closed);
  }

  @Test
  void watchChannelCleanupDoesNotReplaceScenarioFailure() throws Exception {
    var channel = mock(ManagedChannel.class);
    when(channel.awaitTermination(10, TimeUnit.SECONDS)).thenReturn(false);
    var body = new IllegalStateException("watch failed");
    var result = assertThrows(IllegalStateException.class, () -> {
      try (var cleanup = M4LeaseRpcIT.watchChannelCleanup(channel)) {
        throw body;
      }
    });
    assertSame(body, result);
    assertEquals(1, body.getSuppressed().length);
    assertTrue(body.getSuppressed()[0] instanceof AssertionError);
    verify(channel).shutdownNow();
  }

  @Test
  void watchChannelCleanupRestoresInterruptAndPreservesScenarioFailure() throws Exception {
    var channel = mock(ManagedChannel.class);
    var interruption = new InterruptedException("channel interrupted");
    when(channel.awaitTermination(10, TimeUnit.SECONDS)).thenThrow(interruption);
    var body = new IllegalStateException("watch failed");
    try {
      var result = assertThrows(IllegalStateException.class, () -> {
        try (var cleanup = M4LeaseRpcIT.watchChannelCleanup(channel)) {
          throw body;
        }
      });
      assertSame(body, result);
      assertArrayEquals(new Throwable[] {interruption}, body.getSuppressed());
      assertTrue(Thread.currentThread().isInterrupted());
      verify(channel).shutdownNow();
    } finally {
      Thread.interrupted();
    }
  }

}
