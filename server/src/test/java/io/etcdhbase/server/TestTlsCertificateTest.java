package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TestTlsCertificateTest {
  @Test
  void forcedTerminationReapsProcessAndPreservesInterruptStatus() throws Exception {
    Process process = new ProcessBuilder("sh", "-c", "exec sleep 60").start();
    try {
      Thread.currentThread().interrupt();

      TestTlsCertificate.terminateAndReap(process);

      assertFalse(process.isAlive());
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
      if (process.isAlive()) {
        process.destroyForcibly();
        process.waitFor();
      }
    }
  }
}
