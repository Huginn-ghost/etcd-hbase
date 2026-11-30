package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.request.RequestScope;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Reads the single owner-fenced all-domain receipt; shard observations alone cannot complete RPCs. */
final class PhysicalGcCompletionReader {
  private final CommitControlStore control;
  private final GcCheckpoint.RegistryBinding registries;
  private final int historyBuckets;
  private final int systemBuckets;

  PhysicalGcCompletionReader(CommitControlStore control, GcCheckpoint.RegistryBinding registries,
      int historyBuckets, int systemBuckets) {
    this.control = Objects.requireNonNull(control, "control");
    this.registries = Objects.requireNonNull(registries, "registries");
    this.historyBuckets = historyBuckets;
    this.systemBuckets = systemBuckets;
  }

  CompletableFuture<PhysicalCompactionWaiter.Progress> readNext(CompactionOperation target, RequestScope scope) {
    if (!target.profile().equals(registries.profile())) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("Compact profile differs"));
    }
    return control.read(scope).thenApply(found -> {
      var state = found.orElseThrow(() -> new IllegalStateException("missing physical GC control")).state();
      if (!state.profileFingerprint().equals(registries.profile())
          || !state.eventRegistryNamespace().equals(Optional.of(registries.eventNamespace()))) {
        throw new IllegalArgumentException("physical GC control binding differs");
      }
      return state.physicalCompactionSummary().filter(summary -> summary.covers(target, registries,
          historyBuckets, systemBuckets)).isPresent() ? PhysicalCompactionWaiter.Progress.COMPLETE
              : PhysicalCompactionWaiter.Progress.WAITING;
    });
  }
}
