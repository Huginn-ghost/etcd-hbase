package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class CommitDiagnosticTest {
  @Test
  void disabledAndFailingSinksCannotAffectCommitWork() {
    CommitDiagnostic disabled = CommitDiagnostic.from(CommitDiagnostic.disabledSink());
    AtomicInteger invocations = new AtomicInteger();
    CommitDiagnostic enabled = CommitDiagnostic.from(event -> {
      invocations.incrementAndGet();
      throw new IllegalStateException(event);
    });

    assertFalse(disabled.enabled());
    assertDoesNotThrow(() -> disabled.record("disabled-event"));
    assertTrue(enabled.enabled());
    assertDoesNotThrow(() -> enabled.record("best-effort-event"));
    assertEquals(1, invocations.get());
  }

  @Test
  void enabledSinkReceivesTheOriginalEvent() {
    List<String> events = new ArrayList<>();
    CommitDiagnostic diagnostic = CommitDiagnostic.from(events::add);

    diagnostic.record("owner-selected");

    assertEquals(List.of("owner-selected"), events);
  }
}
