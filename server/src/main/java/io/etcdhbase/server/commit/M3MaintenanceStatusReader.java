package io.etcdhbase.server.commit;

import etcdserverpb.Rpc;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.protocol.ResponseHeaderFactory;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

/** Builds the documented, non-Raft Status projection from one table-group control snapshot. */
final class M3MaintenanceStatusReader
    implements io.etcdhbase.grpc.service.MaintenanceService.StatusReader {
  private final CommitControlStore control;
  private final MaintenanceAlarmReader alarms;
  private final Function<RequestScope, CompletableFuture<HBaseTableGroupSizeReader.Sizes>> sizeReader;
  private final Configuration configuration;

  M3MaintenanceStatusReader(CommitControlStore control, MaintenanceAlarmReader alarms,
      Function<RequestScope, CompletableFuture<HBaseTableGroupSizeReader.Sizes>> sizeReader,
      Configuration configuration) {
    this.control = Objects.requireNonNull(control, "control");
    this.alarms = alarms;
    this.sizeReader = Objects.requireNonNull(sizeReader, "sizeReader");
    this.configuration = Objects.requireNonNull(configuration, "configuration");
  }

  @Override
  public CompletableFuture<Rpc.StatusResponse> read(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    CompletableFuture<Optional<ControlSnapshot>> controlRead =
        invoke(() -> control.read(scope), "maintenance status control read future");
    CompletableFuture<AlarmRead> alarmRead = readAlarms(scope);
    CompletableFuture<HBaseTableGroupSizeReader.Sizes> sizes = readSizes(scope);

    return controlRead.thenCombine(alarmRead, StatusInputs::new)
        .thenCombine(sizes, (inputs, tableSizes) -> new StatusInputs(
            inputs.controlSnapshot(), inputs.alarmRead(), tableSizes))
        .thenCompose(inputs -> {
          CommitState state = Objects.requireNonNull(inputs.controlSnapshot(), "control snapshot")
              .orElseThrow(() -> new CompletionException(
                  new BackendFailure(BackendFailure.Category.UNAVAILABLE)))
              .state();
          TreeSet<String> errors = statusErrors(inputs.alarmRead(), inputs.sizes());
          return resolveLeader(state, scope, errors).thenApply(leader ->
              toResponse(state, inputs.sizes(), leader, errors));
        });
  }

  private CompletableFuture<AlarmRead> readAlarms(RequestScope scope) {
    if (alarms == null) return CompletableFuture.completedFuture(new AlarmRead(false, List.of()));
    CompletableFuture<List<MaintenanceAlarm>> read = invoke(
        () -> alarms.readAll(scope), "maintenance alarm read future");
    return read.handle((values, failure) -> {
      if (failure != null) {
        return unavailableUnlessRequestEnded(failure, scope, new AlarmRead(false, List.of()));
      }
      if (values == null) return new AlarmRead(false, List.of());
      try {
        return new AlarmRead(true, List.copyOf(values));
      } catch (RuntimeException malformed) {
        return new AlarmRead(false, List.of());
      }
    });
  }

  private CompletableFuture<HBaseTableGroupSizeReader.Sizes> readSizes(RequestScope scope) {
    long sampleSequence = configuration.metrics().beginTableGroupSizeSample();
    CompletableFuture<HBaseTableGroupSizeReader.Sizes> read = invoke(
        () -> sizeReader.apply(scope), "table-group size future");
    return read.handle((sizes, failure) -> {
      HBaseTableGroupSizeReader.Sizes result;
      if (failure != null) {
        result = unavailableUnlessRequestEnded(failure, scope,
            HBaseTableGroupSizeReader.Sizes.unavailable());
      } else {
        result = sizes == null ? HBaseTableGroupSizeReader.Sizes.unavailable() : sizes;
      }
      configuration.metrics().recordTableGroupSizeSample(sampleSequence,
          configuration.tableGroupId(), configuration.physicalTableCount(),
          configuration.clock().millis(),
          result.available(), result.compressedBytes(), result.uncompressedBytes());
      return result;
    });
  }

  private TreeSet<String> statusErrors(
      AlarmRead alarmRead, HBaseTableGroupSizeReader.Sizes sizes) {
    TreeSet<String> errors = new TreeSet<>();
    errors.add("Raft metrics unavailable: this service does not use Raft");
    if (configuration.version().isBlank()) errors.add("application build version unavailable");
    if (!alarmRead.available()) {
      errors.add("maintenance alarm catalog unavailable");
    } else {
      for (MaintenanceAlarm alarm : alarmRead.alarms()) {
        errors.add(switch (Objects.requireNonNull(alarm, "maintenance alarm").type()) {
          case NOSPACE -> "NOSPACE alarm active";
          case CORRUPT -> "CORRUPT alarm active";
        });
      }
    }
    if (!sizes.available()) errors.add("table-group size metrics unavailable");
    return errors;
  }

  private CompletableFuture<Long> resolveLeader(
      CommitState state, RequestScope scope, TreeSet<String> errors) {
    long now = configuration.clock().millis();
    if (state.ownerInstance().isEmpty() || state.ownerEpoch() == 0
        || state.ownerLeaseExpired(now)) {
      errors.add("current commit owner unavailable");
      return CompletableFuture.completedFuture(0L);
    }
    String instance = state.ownerInstance().orElseThrow();
    Optional<CommitOwnerService.OwnerToken> local;
    try {
      local = Objects.requireNonNull(configuration.localOwnerToken().get(), "local owner token");
    } catch (RuntimeException failure) {
      errors.add("current commit owner member mapping unavailable");
      return CompletableFuture.completedFuture(0L);
    }
    if (local.filter(token -> token.instance().equals(instance)
        && token.epoch() == state.ownerEpoch()).isPresent()) {
      return CompletableFuture.completedFuture(configuration.memberId());
    }

    CompletableFuture<OptionalLong> lookup = invoke(
        () -> configuration.ownerMemberIdResolver().resolve(instance, scope),
        "owner member mapping future");
    return lookup.handle((memberId, failure) -> {
      if (failure != null) {
        return unavailableUnlessRequestEnded(failure, scope, OptionalLong.empty());
      }
      return memberId == null ? OptionalLong.empty() : memberId;
    }).thenApply(memberId -> {
      if (memberId.isEmpty() || memberId.getAsLong() == 0) {
        errors.add("current commit owner member mapping unavailable");
        return 0L;
      }
      return memberId.getAsLong();
    });
  }

  private Rpc.StatusResponse toResponse(CommitState state,
      HBaseTableGroupSizeReader.Sizes sizes, long leader, TreeSet<String> errors) {
    return Rpc.StatusResponse.newBuilder()
        .setHeader(ResponseHeaderFactory.create(configuration.clusterId(), configuration.memberId(),
            state.publishedRevision(), 0))
        .setVersion(configuration.version())
        .setLeader(leader)
        .setRaftIndex(0)
        .setRaftTerm(0)
        .setRaftAppliedIndex(0)
        .setDbSize(sizes.available() ? sizes.compressedBytes() : 0)
        .setDbSizeInUse(sizes.available() ? sizes.uncompressedBytes() : 0)
        .setIsLearner(false)
        .addAllErrors(errors)
        .build();
  }

  private static <T> CompletableFuture<T> invoke(
      java.util.function.Supplier<CompletableFuture<T>> operation, String name) {
    try {
      return Objects.requireNonNull(operation.get(), name);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  private static <T> T unavailableUnlessRequestEnded(
      Throwable failure, RequestScope scope, T unavailable) {
    Throwable cause = unwrap(failure);
    if (cause instanceof Error fatal) throw fatal;
    if (cause instanceof InterruptedException) Thread.currentThread().interrupt();
    if (cause instanceof InterruptedException || cause instanceof CancellationException
        || cause instanceof TimeoutException || scope.isCancelled() || scope.isClosed()
        || scope.isDeadlineExceeded()
        || cause instanceof BackendFailure backendFailure
            && backendFailure.category() == BackendFailure.Category.CANCELLED) {
      throw new CompletionException(cause);
    }
    return unavailable;
  }

  private static Throwable unwrap(Throwable failure) {
    Throwable current = Objects.requireNonNull(failure, "failure");
    while ((current instanceof CompletionException
        || current instanceof java.util.concurrent.ExecutionException)
        && current.getCause() != null) {
      current = current.getCause();
    }
    return current;
  }

  private record AlarmRead(boolean available, List<MaintenanceAlarm> alarms) {
    private AlarmRead {
      alarms = List.copyOf(Objects.requireNonNull(alarms, "alarms"));
    }
  }

  private record StatusInputs(
      Optional<ControlSnapshot> controlSnapshot, AlarmRead alarmRead,
      HBaseTableGroupSizeReader.Sizes sizes) {
    private StatusInputs(Optional<ControlSnapshot> controlSnapshot, AlarmRead alarmRead) {
      this(controlSnapshot, alarmRead, null);
    }
  }

  @FunctionalInterface
  interface OwnerMemberIdResolver {
    CompletableFuture<OptionalLong> resolve(String ownerInstance, RequestScope scope);
  }

  record Configuration(String tableGroupId, long clusterId, long memberId, String version,
      int physicalTableCount, RequestMetrics metrics, Clock clock,
      Supplier<Optional<CommitOwnerService.OwnerToken>> localOwnerToken,
      OwnerMemberIdResolver ownerMemberIdResolver) {
    Configuration {
      Objects.requireNonNull(tableGroupId, "tableGroupId");
      Objects.requireNonNull(version, "version");
      Objects.requireNonNull(metrics, "metrics");
      Objects.requireNonNull(clock, "clock");
      Objects.requireNonNull(localOwnerToken, "localOwnerToken");
      Objects.requireNonNull(ownerMemberIdResolver, "ownerMemberIdResolver");
      if (tableGroupId.isBlank() || tableGroupId.length() > 64
          || clusterId == 0 || memberId == 0 || physicalTableCount < 1 || physicalTableCount > 64) {
        throw new IllegalArgumentException("maintenance status configuration is invalid");
      }
    }
  }
}
