package io.etcdhbase.server.identity;

import static io.etcdhbase.server.identity.IdentityFixtureCleanup.runWithCleanup;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class IdentityFixtureCleanupTest {
  @Test
  void fixtureCleanupPreservesBodyAndAllCleanupFailures() {
    var body = new AssertionError("body");
    var first = new IllegalStateException("first cleanup");
    var second = new IllegalArgumentException("second cleanup");
    var completed = new AtomicBoolean();
    var result = assertThrows(AssertionError.class, () -> runWithCleanup(
        () -> { throw body; }, () -> { throw first; }, () -> { throw second; },
        () -> completed.set(true)));
    assertSame(body, result);
    assertEquals(1, result.getSuppressed().length);
    assertSame(first, result.getSuppressed()[0]);
    assertSame(second, first.getSuppressed()[0]);
    assertTrue(completed.get());
  }
}
