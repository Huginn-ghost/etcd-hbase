package io.etcdhbase.server.commit;

import java.util.Objects;
import java.util.function.Consumer;

/** Isolates optional commit diagnostics from mutation and expiry behavior. */
final class CommitDiagnostic {
  private static final Consumer<String> NO_OP_SINK = ignored -> { };
  private static final CommitDiagnostic DISABLED = new CommitDiagnostic(NO_OP_SINK, false);

  private final Consumer<String> sink;
  private final boolean enabled;

  private CommitDiagnostic(Consumer<String> sink, boolean enabled) {
    this.sink = sink;
    this.enabled = enabled;
  }

  static Consumer<String> disabledSink() {
    return NO_OP_SINK;
  }

  static CommitDiagnostic from(Consumer<String> sink) {
    Objects.requireNonNull(sink, "sink");
    if (sink == NO_OP_SINK) return DISABLED;
    return new CommitDiagnostic(sink, true);
  }

  boolean enabled() {
    return enabled;
  }

  void record(String event) {
    if (!enabled) return;
    try {
      sink.accept(event);
    } catch (RuntimeException ignored) {
      // Diagnostics must not alter commit or expiry behavior.
    }
  }
}
