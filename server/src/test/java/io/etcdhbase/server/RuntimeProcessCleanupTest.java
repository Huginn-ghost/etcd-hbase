package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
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
}
