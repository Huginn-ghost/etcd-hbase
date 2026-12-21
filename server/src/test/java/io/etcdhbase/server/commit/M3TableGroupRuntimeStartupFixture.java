package io.etcdhbase.server.commit;

import java.util.concurrent.CompletableFuture;

/** Same-package test fixture for startup exceptions whose constructor is intentionally internal. */
public final class M3TableGroupRuntimeStartupFixture {
  private M3TableGroupRuntimeStartupFixture() {}

  public static M3TableGroupRuntime.StartupException startup(Throwable cause) {
    return new M3TableGroupRuntime.StartupException(
        cause, CompletableFuture.completedFuture(null), null);
  }
}
