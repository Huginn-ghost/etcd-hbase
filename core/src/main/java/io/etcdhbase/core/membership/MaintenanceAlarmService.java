package io.etcdhbase.core.membership;

import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Reads the bounded alarm catalog and records its immutable first value per type. */
public final class MaintenanceAlarmService
    implements MaintenanceAlarmReader, MaintenanceAlarmWriter {
  private static final List<MaintenanceAlarm.Type> READ_ORDER =
      List.of(MaintenanceAlarm.Type.NOSPACE, MaintenanceAlarm.Type.CORRUPT);

  private final MaintenanceAlarmStore store;

  public MaintenanceAlarmService(MaintenanceAlarmStore store) {
    this.store = Objects.requireNonNull(store, "store");
  }

  @Override
  public CompletableFuture<Optional<MaintenanceAlarm>> read(
      MaintenanceAlarm.Type type, RequestScope scope) {
    return store.read(Objects.requireNonNull(type, "type"),
        Objects.requireNonNull(scope, "scope"));
  }

  @Override
  public CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    var reads = new ArrayList<CompletableFuture<Optional<MaintenanceAlarm>>>(READ_ORDER.size());
    for (MaintenanceAlarm.Type type : READ_ORDER) reads.add(store.read(type, scope));
    return CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)).thenApply(ignored ->
        reads.stream().map(CompletableFuture::join).flatMap(Optional::stream).toList());
  }

  @Override
  public CompletableFuture<MaintenanceAlarm> record(
      MaintenanceAlarm proposed, RequestScope scope) {
    Objects.requireNonNull(proposed, "proposed");
    Objects.requireNonNull(scope, "scope");
    CompletableFuture<MaintenanceAlarmStore.CreateResult> create;
    try {
      create = Objects.requireNonNull(store.createIfAbsent(proposed, scope),
          "maintenance alarm create future");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return create.handle(CreateAttempt::new).thenCompose(attempt -> {
      if (attempt.failure() != null) {
        Throwable cause = CompletionFailures.unwrapCompletion(attempt.failure());
        if (!isAmbiguous(cause)) return CompletableFuture.failedFuture(cause);
        if (scope.isClosed() || scope.isDeadlineExceeded()) {
          return CompletableFuture.failedFuture(new BackendFailure(
              scope.isDeadlineExceeded()
                  ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED,
              cause));
        }
        return readWinner(proposed.type(), scope, cause);
      }
      if (attempt.result() == null) {
        return CompletableFuture.failedFuture(
            new IllegalStateException("maintenance alarm store returned no create result"));
      }
      return switch (attempt.result()) {
        case CREATED, ALREADY_PRESENT -> CompletableFuture.completedFuture(proposed);
        case CONFLICT -> readWinner(proposed.type(), scope, null);
      };
    });
  }

  private CompletableFuture<MaintenanceAlarm> readWinner(
      MaintenanceAlarm.Type type, RequestScope scope, Throwable priorUnknown) {
    CompletableFuture<Optional<MaintenanceAlarm>> read;
    try {
      read = Objects.requireNonNull(store.read(type, scope), "maintenance alarm read future");
    } catch (RuntimeException failure) {
      return failedReadback(priorUnknown, failure);
    }
    return read.handle(ReadAttempt::new).thenCompose(attempt -> {
      if (attempt.failure() != null) {
        return failedReadback(priorUnknown,
            CompletionFailures.unwrapCompletion(attempt.failure()));
      }
      if (attempt.value() == null) {
        return CompletableFuture.failedFuture(
            new IllegalStateException("maintenance alarm store returned no read result"));
      }
      if (attempt.value().isPresent()) {
        return CompletableFuture.completedFuture(attempt.value().orElseThrow());
      }
      return priorUnknown == null
          ? CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN))
          : CompletableFuture.failedFuture(priorUnknown);
    });
  }

  private static CompletableFuture<MaintenanceAlarm> failedReadback(
      Throwable priorUnknown, Throwable readFailure) {
    if (priorUnknown == null) return CompletableFuture.failedFuture(readFailure);
    if (priorUnknown != readFailure) priorUnknown.addSuppressed(readFailure);
    return CompletableFuture.failedFuture(
        new BackendFailure(BackendFailure.Category.UNKNOWN, priorUnknown));
  }

  private static boolean isAmbiguous(Throwable failure) {
    if (!(failure instanceof BackendFailure backend)) return false;
    return switch (backend.category()) {
      case TIMEOUT, CANCELLED, UNAVAILABLE, UNKNOWN -> true;
      default -> false;
    };
  }

  private record CreateAttempt(MaintenanceAlarmStore.CreateResult result, Throwable failure) {}
  private record ReadAttempt(Optional<MaintenanceAlarm> value, Throwable failure) {}
}
