package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmWriter;
import io.etcdhbase.core.request.RequestScope;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.apache.hadoop.ipc.RemoteException;

/** Converts verified materialization evidence into bounded, best-effort maintenance alarms. */
final class MaterializationAlarmSignals {
  private static final String SPACE_LIMITING_EXCEPTION =
      "org.apache.hadoop.hbase.quotas.SpaceLimitingException";
  private static final String NOSPACE_SOURCE = "hbase.m2.materialization_write";
  private static final String CORRUPT_SOURCE = "hbase.m2.row_integrity";
  private static final int MAX_CAUSE_DEPTH = 16;

  private MaterializationAlarmSignals() {}

  static <T> CompletableFuture<T> propagateWriteFailure(Throwable failure, byte[] rowKey,
      Optional<MaintenanceAlarmWriter> writer, RequestScope scope) {
    Objects.requireNonNull(failure, "failure");
    Objects.requireNonNull(rowKey, "rowKey");
    Objects.requireNonNull(writer, "writer");
    Objects.requireNonNull(scope, "scope");
    if (writer.isEmpty() || !isSpaceLimitingFailure(failure)) {
      return CompletableFuture.failedFuture(failure);
    }
    MaintenanceAlarm alarm = alarm(MaintenanceAlarm.Type.NOSPACE, NOSPACE_SOURCE, rowKey);
    return failAfterBestEffort(failure,
        recordBestEffort(alarm, writer.orElseThrow(), scope, failure));
  }

  static <T> CompletableFuture<T> observeIntegrity(Supplier<T> observation, byte[] rowKey,
      Optional<MaintenanceAlarmWriter> writer, RequestScope scope) {
    Objects.requireNonNull(observation, "observation");
    Objects.requireNonNull(rowKey, "rowKey");
    Objects.requireNonNull(writer, "writer");
    Objects.requireNonNull(scope, "scope");
    try {
      return CompletableFuture.completedFuture(observation.get());
    } catch (PersistedIntegrityFailure corruption) {
      RuntimeException original = corruption.original();
      if (writer.isEmpty()) return CompletableFuture.failedFuture(original);
      MaintenanceAlarm alarm = alarm(MaintenanceAlarm.Type.CORRUPT, CORRUPT_SOURCE, rowKey);
      return failAfterBestEffort(original,
          recordBestEffort(alarm, writer.orElseThrow(), scope, original));
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  static RuntimeException corrupt(String message) {
    return new PersistedIntegrityFailure(new IllegalArgumentException(message));
  }

  static <T> T persistedDecode(Supplier<T> decode) {
    try {
      return decode.get();
    } catch (PersistedIntegrityFailure failure) {
      throw failure;
    } catch (IllegalArgumentException | ArithmeticException invalidData) {
      throw new PersistedIntegrityFailure(invalidData);
    }
  }

  private static boolean isSpaceLimitingFailure(Throwable failure) {
    Throwable current = failure;
    for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (SPACE_LIMITING_EXCEPTION.equals(current.getClass().getName())) return true;
      if (current instanceof RemoteException remote
          && SPACE_LIMITING_EXCEPTION.equals(remote.getClassName())) {
        return true;
      }
      Throwable cause = current.getCause();
      if (cause == current) return false;
      current = cause;
    }
    return false;
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type, String source, byte[] rowKey) {
    return new MaintenanceAlarm(type, source, fingerprint(source, rowKey),
        Math.max(0, System.currentTimeMillis()));
  }

  private static ByteKey fingerprint(String source, byte[] evidence) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(source.getBytes(StandardCharsets.US_ASCII));
      digest.update((byte) 0);
      digest.update(evidence);
      return ByteKey.copyOf(digest.digest());
    } catch (NoSuchAlgorithmException impossible) {
      throw new AssertionError("SHA-256 is required by the Java platform", impossible);
    }
  }

  private static CompletableFuture<Void> recordBestEffort(MaintenanceAlarm alarm,
      MaintenanceAlarmWriter writer, RequestScope scope, Throwable primaryFailure) {
    try {
      return Objects.requireNonNull(writer.record(alarm, scope), "alarm record future")
          .handle((ignored, failure) -> {
            if (failure != null) preserveSecondaryFailure(primaryFailure, failure);
            return (Void) null;
          });
    } catch (RuntimeException failure) {
      preserveSecondaryFailure(primaryFailure, failure);
      return CompletableFuture.completedFuture(null);
    }
  }

  private static void preserveSecondaryFailure(
      Throwable primaryFailure, Throwable secondaryFailure) {
    if (secondaryFailure != primaryFailure) primaryFailure.addSuppressed(secondaryFailure);
  }

  private static <T> CompletableFuture<T> failAfterBestEffort(Throwable original,
      CompletableFuture<Void> alarmWrite) {
    return alarmWrite.thenCompose(ignored -> CompletableFuture.<T>failedFuture(original));
  }

  private static final class PersistedIntegrityFailure extends IllegalArgumentException {
    private final RuntimeException original;

    private PersistedIntegrityFailure(RuntimeException original) {
      super(original.getMessage(), original);
      this.original = original;
    }

    private RuntimeException original() {
      return original;
    }
  }
}
