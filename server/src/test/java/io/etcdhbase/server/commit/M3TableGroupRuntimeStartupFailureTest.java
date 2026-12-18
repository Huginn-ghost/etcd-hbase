package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.etcdhbase.server.commit.M3TableGroupRuntime.StartupFailure;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.util.concurrent.CompletableFuture;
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

  private static M3TableGroupRuntime.StartupException startupFixture(Throwable cause) {
    return new M3TableGroupRuntime.StartupException(
        cause, CompletableFuture.completedFuture(null), null);
  }
}
