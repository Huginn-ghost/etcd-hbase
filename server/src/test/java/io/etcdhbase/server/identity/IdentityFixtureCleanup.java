package io.etcdhbase.server.identity;

final class IdentityFixtureCleanup {
  private IdentityFixtureCleanup() {}

  @FunctionalInterface
  interface CleanupAction {
    void run() throws Exception;
  }

  static void runWithCleanup(CleanupAction body, CleanupAction... cleanup)
      throws Exception {
    Throwable primary = null;
    try {
      body.run();
    } catch (Exception | Error failure) {
      primary = failure;
      throw failure;
    } finally {
      Throwable combined = null;
      for (var action : cleanup) {
        try {
          action.run();
        } catch (Throwable failure) {
          if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
          if (failure == primary) continue;
          if (combined == null) combined = failure;
          else if (combined != failure) combined.addSuppressed(failure);
        }
      }
      if (combined != null) {
        if (primary != null) primary.addSuppressed(combined);
        else if (combined instanceof Exception exception) throw exception;
        else if (combined instanceof Error error) throw error;
        else throw new AssertionError("fixture cleanup failed", combined);
      }
    }
  }
}
