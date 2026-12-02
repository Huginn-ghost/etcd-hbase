package io.etcdhbase.admin.bootstrap;

import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryKey;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecordCodec;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Persists the immutable ACTIVE proof in the target table group's system-record table. */
public final class BootstrapActivationStore {
  private static final BootstrapRegistryRecordCodec CODEC = new BootstrapRegistryRecordCodec();

  private BootstrapActivationStore() {}

  /** Reads the strong, generation-bound ACTIVE marker. */
  public static CompletableFuture<Optional<BootstrapRegistryRecord>> read(
      SystemRecordStore records, BootstrapTargetBinding target, RequestScope scope) {
    Objects.requireNonNull(records, "records");
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(scope, "scope");
    return records.read(SystemRecordType.BOOTSTRAP_ACTIVE, identity(target), scope)
        .thenApply(encoded -> encoded.map(value -> decode(value, target)));
  }

  /**
   * Creates the exact ACTIVE marker and resolves an ambiguous acknowledgement with a strong
   * readback. An existing marker for another operation or generation is never replaced.
   */
  public static CompletableFuture<BootstrapRegistryRecord> publish(
      SystemRecordStore records, BootstrapRegistryRecord active, RequestScope scope) {
    Objects.requireNonNull(records, "records");
    Objects.requireNonNull(active, "active");
    Objects.requireNonNull(scope, "scope");
    requireActive(active);
    ByteKey identity = identity(active.targetBinding());
    ByteKey expected = ByteKey.copyOf(CODEC.encode(active));
    CompletableFuture<SystemRecordStore.CreateResult> write;
    try {
      write = Objects.requireNonNull(
          records.createIfAbsent(SystemRecordType.BOOTSTRAP_ACTIVE, identity, expected, scope),
          "ACTIVE marker write stage");
    } catch (RuntimeException failure) {
      return resolveAmbiguousWrite(records, active, identity, expected, failure, scope);
    }
    return write.handle((result, failure) -> new WriteOutcome(result, unwrap(failure)))
        .thenCompose(outcome -> {
          if (outcome.failure() != null) {
            return resolveAmbiguousWrite(
                records, active, identity, expected, outcome.failure(), scope);
          }
          if (outcome.result() == SystemRecordStore.CreateResult.CONFLICT) {
            return verifyReadback(records, active, identity, expected,
                new IllegalStateException("bootstrap ACTIVE marker conflicts with this operation"),
                false, scope);
          }
          return verifyReadback(records, active, identity, expected, null, true, scope);
        });
  }

  /** Stable key uses the same domain-separated full target identity as the external registry. */
  public static ByteKey identity(BootstrapTargetBinding target) {
    Objects.requireNonNull(target, "target");
    return ByteKey.copyOf(BootstrapRegistryKey.forTarget(target).rowKeyBytes());
  }

  private static CompletableFuture<BootstrapRegistryRecord> resolveAmbiguousWrite(
      SystemRecordStore records,
      BootstrapRegistryRecord active,
      ByteKey identity,
      ByteKey expected,
      Throwable writeFailure,
      RequestScope scope) {
    return verifyReadback(records, active, identity, expected, writeFailure, true, scope);
  }

  private static CompletableFuture<BootstrapRegistryRecord> verifyReadback(
      SystemRecordStore records,
      BootstrapRegistryRecord active,
      ByteKey identity,
      ByteKey expected,
      Throwable writeFailure,
      boolean acceptExact,
      RequestScope scope) {
    CompletableFuture<Optional<ByteKey>> read;
    try {
      read = Objects.requireNonNull(
          records.read(SystemRecordType.BOOTSTRAP_ACTIVE, identity, scope),
          "ACTIVE marker read stage");
    } catch (RuntimeException readFailureDuringCall) {
      return failedRead(writeFailure, readFailureDuringCall);
    }
    return read.handle((observed, readFailure) -> {
      if (readFailure != null) {
        throw combine(writeFailure, unwrap(readFailure));
      }
      if (observed.isPresent() && expected.equals(observed.orElseThrow())) {
        if (acceptExact) return active;
        throw new CompletionException(
            new IllegalStateException("bootstrap ACTIVE marker write reported a conflict"));
      }
      if (writeFailure != null) throw new CompletionException(writeFailure);
      if (observed.isPresent()) {
        throw new CompletionException(
            new IllegalStateException("bootstrap ACTIVE marker conflicts with this operation"));
      }
      throw new CompletionException(
          new IllegalStateException("bootstrap ACTIVE marker is absent after publication"));
    });
  }

  private static CompletableFuture<BootstrapRegistryRecord> failedRead(
      Throwable writeFailure, Throwable readFailure) {
    return CompletableFuture.failedFuture(combine(writeFailure, readFailure));
  }

  private static CompletionException combine(Throwable writeFailure, Throwable readFailure) {
    if (writeFailure != null) {
      writeFailure.addSuppressed(readFailure);
      return new CompletionException(writeFailure);
    }
    return new CompletionException(readFailure);
  }

  private static BootstrapRegistryRecord decode(ByteKey encoded, BootstrapTargetBinding target) {
    BootstrapRegistryRecord record = CODEC.decode(encoded.bytes());
    requireActive(record);
    if (!target.equals(record.targetBinding())) {
      throw new IllegalArgumentException("bootstrap ACTIVE marker target does not match its key");
    }
    return record;
  }

  private static void requireActive(BootstrapRegistryRecord record) {
    if (record.recordVersion() != BootstrapRegistryRecord.ACTIVE_RECORD_VERSION
        || record.phase() != BootstrapRegistryPhase.ACTIVE) {
      throw new IllegalArgumentException("bootstrap ACTIVE marker has an unsupported phase");
    }
  }

  private static Throwable unwrap(Throwable failure) {
    if (failure instanceof CompletionException completion && completion.getCause() != null) {
      return completion.getCause();
    }
    return failure;
  }

  private record WriteOutcome(SystemRecordStore.CreateResult result, Throwable failure) {}
}
