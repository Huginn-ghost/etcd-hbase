package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.etcdhbase.server.commit.M3TableGroupRuntime.StartupFailure;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

class M3TableGroupRuntimeStartupFailureTest {
  @Test
  void classifiesIdentityStartupFailureAtTheExceptionOwner() {
    var startup = startupFixture(
        new BackendIdentityException(BackendIdentityException.Reason.BACKEND_UNAVAILABLE));

    assertEquals(StartupFailure.ACTIVATION, startup.reason());
    assertEquals("M3 table-group startup failed", startup.getMessage());
  }

  @Test
  void classifiesNonIdentityStartupFailureWithoutExposingMessages() {
    var startup = startupFixture(new IllegalArgumentException("sensitive"));

    assertEquals(StartupFailure.UNSPECIFIED, startup.reason());
    assertEquals("M3 table-group startup failed", startup.getMessage());
  }

  @Test
  void classifiesNestedTimeoutAndNonTimeoutIdentityFailures() {
    assertEquals(
        StartupFailure.ACTIVATION_TIMEOUT,
        startupFixture(
                new IOException(
                    "sensitive",
                    new ExecutionException(
                        "sensitive",
                        new BackendIdentityException(
                            BackendIdentityException.Reason.TIMEOUT))))
            .reason());
    assertEquals(
        StartupFailure.ACTIVATION,
        startupFixture(
                new BackendIdentityException(
                    BackendIdentityException.Reason.INSUFFICIENT_PERMISSION))
            .reason());
  }

  @Test
  void stopsAcyclicCauseCycleWithoutMatchingIdentityFailure() {
    var first = new IOException("first");
    var second = new ExecutionException("second", first);
    first.initCause(second);
    assertEquals(StartupFailure.UNSPECIFIED, startupFixture(first).reason());
  }

  @Test
  void ignoresIdentityFailureBeyondTheEightNodeBound() {
    Throwable current = new BackendIdentityException(BackendIdentityException.Reason.TIMEOUT);
    for (int depth = 0; depth < 8; depth++) {
      current = new IOException("wrapper-" + depth, current);
    }
    assertEquals(StartupFailure.UNSPECIFIED, startupFixture(current).reason());
  }

  private static M3TableGroupRuntime.StartupException startupFixture(Throwable cause) {
    return M3TableGroupRuntimeStartupFixture.startup(cause);
  }
}
