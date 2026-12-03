package io.etcdhbase.grpc.service;

import etcdserverpb.MaintenanceGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.grpc.protocol.ErrorProjection;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** M0 Maintenance surface with an optional read-only alarm handler. */
public final class MaintenanceService extends MaintenanceGrpc.MaintenanceImplBase {
  private final MaintenanceAlarmReader alarmReader;
  private final MaintenanceAccessResolver accessResolver;
  private final AlarmHeaderReader alarmHeaderReader;
  private final StatusReader statusReader;
  private final Supplier<RequestScope> currentScope;
  private final Supplier<Optional<String>> currentAuthToken;

  /** Keeps the M0 service surface explicitly unimplemented until a table-group handler is wired. */
  public MaintenanceService() {
    this.alarmReader = null;
    this.accessResolver = null;
    this.alarmHeaderReader = null;
    this.statusReader = null;
    this.currentScope = RequestScopeInterceptor::currentScope;
    this.currentAuthToken = RequestScopeInterceptor::currentAuthToken;
  }

  /**
   * Creates a table-group alarm handler. The access resolver validates the current J50 token and
   * returns a request-owned authorization lease; the header reader supplies the authoritative
   * table-group header for this request.
   */
  public MaintenanceService(MaintenanceAlarmReader alarmReader,
      MaintenanceAccessResolver accessResolver, AlarmHeaderReader alarmHeaderReader) {
    this(alarmReader, accessResolver, alarmHeaderReader, null,
        RequestScopeInterceptor::currentScope, RequestScopeInterceptor::currentAuthToken);
  }

  /** Creates a table-group maintenance service with read-only Alarm and Status handlers. */
  public MaintenanceService(MaintenanceAlarmReader alarmReader,
      MaintenanceAccessResolver accessResolver, AlarmHeaderReader alarmHeaderReader,
      StatusReader statusReader) {
    this(alarmReader, accessResolver, alarmHeaderReader, statusReader,
        RequestScopeInterceptor::currentScope, RequestScopeInterceptor::currentAuthToken);
  }

  MaintenanceService(MaintenanceAlarmReader alarmReader,
      MaintenanceAccessResolver accessResolver, AlarmHeaderReader alarmHeaderReader,
      StatusReader statusReader,
      Supplier<RequestScope> currentScope, Supplier<Optional<String>> currentAuthToken) {
    this.alarmReader = alarmReader;
    this.accessResolver = Objects.requireNonNull(accessResolver, "accessResolver");
    this.alarmHeaderReader = alarmReader == null ? alarmHeaderReader
        : Objects.requireNonNull(alarmHeaderReader, "alarmHeaderReader");
    this.statusReader = statusReader;
    this.currentScope = Objects.requireNonNull(currentScope, "currentScope");
    this.currentAuthToken = Objects.requireNonNull(currentAuthToken, "currentAuthToken");
  }

  @Override
  public void alarm(Rpc.AlarmRequest request, StreamObserver<Rpc.AlarmResponse> responseObserver) {
    Objects.requireNonNull(responseObserver, "responseObserver");
    Objects.requireNonNull(request, "request");
    if (request.getAction() == Rpc.AlarmRequest.AlarmAction.UNRECOGNIZED) {
      failInvalidArgument(responseObserver, "etcdserver: unknown alarm action");
      return;
    }
    if (request.getAction() != Rpc.AlarmRequest.AlarmAction.GET) {
      UnimplementedStreams.failUnary(responseObserver, "Maintenance.Alarm");
      return;
    }
    if (request.getAlarm() == Rpc.AlarmType.UNRECOGNIZED) {
      failInvalidArgument(responseObserver, "etcdserver: unknown alarm type");
      return;
    }
    if (alarmReader == null) {
      UnimplementedStreams.failUnary(responseObserver, "Maintenance.Alarm");
      return;
    }

    final RequestScope scope;
    final Optional<String> authToken;
    try {
      scope = Objects.requireNonNull(currentScope.get(), "request scope");
      authToken = Objects.requireNonNull(currentAuthToken.get(), "auth token context");
    } catch (RuntimeException failure) {
      responseObserver.onError(ErrorProjection.project(failure));
      return;
    }

    runRequest(scope, () -> readAlarmResponse(request, authToken, scope), responseObserver);
  }

  private CompletableFuture<Rpc.AlarmResponse> readAlarmResponse(
      Rpc.AlarmRequest request, Optional<String> authToken, RequestScope scope) {
    return authorizeAlarmRead(authToken, scope)
        .thenCompose(access -> readAuthorizedAlarmResponse(request, access, scope));
  }

  private CompletableFuture<MaintenanceRequestAccess> authorizeAlarmRead(
      Optional<String> authToken, RequestScope scope) {
    return invoke(scope, () -> accessResolver.authorize(authToken, scope),
        "alarm authorization future");
  }

  private CompletableFuture<Rpc.AlarmResponse> readAuthorizedAlarmResponse(
      Rpc.AlarmRequest request, MaintenanceRequestAccess access, RequestScope scope) {
    if (access == null) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("alarm authorization returned no access lease"));
    }
    access.releaseAfterPhysicalDrain(scope);
    return readValidatedAlarmHeader(scope)
        .thenCompose(header -> readRequestedAlarms(request, header, scope)
            .thenApply(alarms -> new AlarmReadContext(access, header, alarms)))
        .thenCompose(read -> revalidateAndBuildAlarmResponse(read, scope));
  }

  private CompletableFuture<Rpc.ResponseHeader> readValidatedAlarmHeader(RequestScope scope) {
    return invoke(scope, () -> alarmHeaderReader.read(scope), "alarm header future")
        .thenCompose(MaintenanceService::validateAlarmHeader);
  }

  private static CompletableFuture<Rpc.ResponseHeader> validateAlarmHeader(
      Rpc.ResponseHeader header) {
    if (header == null || header.getClusterId() == 0 || header.getMemberId() == 0) {
      return CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    return CompletableFuture.completedFuture(header);
  }

  private CompletableFuture<List<MaintenanceAlarm>> readRequestedAlarms(
      Rpc.AlarmRequest request, Rpc.ResponseHeader header, RequestScope scope) {
    if (request.getMemberID() != 0 && request.getMemberID() != header.getMemberId()) {
      return CompletableFuture.completedFuture(List.of());
    }
    return readAlarms(request.getAlarm(), scope);
  }

  private CompletableFuture<Rpc.AlarmResponse> revalidateAndBuildAlarmResponse(
      AlarmReadContext read, RequestScope scope) {
    return invoke(scope, () -> read.access().revalidate(scope), "alarm access revalidation future")
        .thenApply(ignored -> toResponse(read.header(), read.alarms()));
  }

  private CompletableFuture<List<MaintenanceAlarm>> readAlarms(
      Rpc.AlarmType requestedType, RequestScope scope) {
    if (requestedType == Rpc.AlarmType.NONE) {
      return invoke(scope, () -> alarmReader.readAll(scope), "maintenance alarm read-all future")
          .thenApply(values -> Objects.requireNonNull(values, "maintenance alarm records"));
    }
    MaintenanceAlarm.Type type = switch (requestedType) {
      case NOSPACE -> MaintenanceAlarm.Type.NOSPACE;
      case CORRUPT -> MaintenanceAlarm.Type.CORRUPT;
      case NONE, UNRECOGNIZED -> throw new IllegalArgumentException("invalid alarm type");
    };
    return invoke(scope, () -> alarmReader.read(type, scope), "maintenance alarm read future")
        .thenApply(found -> Objects.requireNonNull(found, "maintenance alarm read result")
            .map(List::of).orElseGet(List::of));
  }

  private static Rpc.AlarmResponse toResponse(
      Rpc.ResponseHeader header, List<MaintenanceAlarm> alarms) {
    var response = Rpc.AlarmResponse.newBuilder().setHeader(header);
    for (MaintenanceAlarm alarm : Objects.requireNonNull(alarms, "alarms")) {
      response.addAlarms(Rpc.AlarmMember.newBuilder()
          .setMemberID(header.getMemberId())
          .setAlarm(toWireType(Objects.requireNonNull(alarm, "alarm").type())));
    }
    return response.build();
  }

  private static Rpc.AlarmType toWireType(MaintenanceAlarm.Type type) {
    return switch (Objects.requireNonNull(type, "type")) {
      case NOSPACE -> Rpc.AlarmType.NOSPACE;
      case CORRUPT -> Rpc.AlarmType.CORRUPT;
    };
  }

  private static void failInvalidArgument(
      StreamObserver<Rpc.AlarmResponse> responseObserver, String description) {
    responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(description).asRuntimeException());
  }

  private static <T> CompletableFuture<T> invoke(RequestScope scope,
      Supplier<CompletableFuture<T>> operation, String futureName) {
    var result = new AtomicReference<CompletableFuture<T>>();
    boolean started = scope.startIfOpen(() -> {
      try {
        result.set(Objects.requireNonNull(operation.get(), futureName));
      } catch (RuntimeException failure) {
        result.set(CompletableFuture.failedFuture(failure));
      }
    });
    return started ? result.get() : CompletableFuture.failedFuture(new BackendFailure(
        scope.isDeadlineExceeded() ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
  }

  private static <T> void runRequest(RequestScope scope,
      Supplier<CompletableFuture<T>> operation, StreamObserver<T> observer) {
    var drained = new CompletableFuture<Void>();
    if (!scope.startIfOpen(() -> {
      scope.trackPhysicalProducer(drained);
      scope.registerScopedCleanup(() -> { }, drained);
    })) return;
    CompletableFuture<T> response;
    try {
      response = Objects.requireNonNull(operation.get(), "maintenance response future");
    } catch (RuntimeException failure) {
      response = CompletableFuture.failedFuture(failure);
    } catch (Error fatal) {
      drained.completeExceptionally(fatal);
      throw fatal;
    }
    response.whenComplete((value, failure) -> {
      try {
        deliverIfOpen(scope, observer, value, failure);
      } finally {
        drained.complete(null);
      }
    });
  }

  private static <T> void deliverIfOpen(
      RequestScope scope, StreamObserver<T> observer, T value, Throwable failure) {
    scope.startIfOpen(() -> deliver(observer, value, failure));
  }

  private static <T> void deliver(StreamObserver<T> observer, T value, Throwable failure) {
    if (failure != null) observer.onError(ErrorProjection.project(failure));
    else {
      observer.onNext(value);
      observer.onCompleted();
    }
  }

  @Override
  public void status(
      Rpc.StatusRequest request, StreamObserver<Rpc.StatusResponse> responseObserver) {
    Objects.requireNonNull(responseObserver, "responseObserver");
    Objects.requireNonNull(request, "request");
    if (statusReader == null) {
      UnimplementedStreams.failUnary(responseObserver, "Maintenance.Status");
      return;
    }

    final RequestScope scope;
    final Optional<String> authToken;
    try {
      scope = Objects.requireNonNull(currentScope.get(), "request scope");
      authToken = Objects.requireNonNull(currentAuthToken.get(), "auth token context");
    } catch (RuntimeException failure) {
      responseObserver.onError(ErrorProjection.project(failure));
      return;
    }

    runRequest(scope, () -> readStatusResponse(authToken, scope), responseObserver);
  }

  private CompletableFuture<Rpc.StatusResponse> readStatusResponse(
      Optional<String> authToken, RequestScope scope) {
    return invoke(scope, () -> accessResolver.authorize(authToken, scope),
        "maintenance status authorization future").thenCompose(access -> {
          if (access == null) {
            return CompletableFuture.failedFuture(
                new IllegalStateException("maintenance status authorization returned no access lease"));
          }
          access.releaseAfterPhysicalDrain(scope);
          return invoke(scope, () -> statusReader.read(scope), "maintenance status future")
              .thenCompose(response -> {
                if (response == null) {
                  return CompletableFuture.failedFuture(
                      new IllegalStateException("maintenance status reader returned no response"));
                }
                return invoke(scope, () -> access.revalidate(scope),
                    "maintenance status access revalidation future")
                    .thenApply(ignored -> response);
              });
        });
  }

  @Override
  public void defragment(
      Rpc.DefragmentRequest request, StreamObserver<Rpc.DefragmentResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.Defragment");
  }

  @Override
  public void hash(Rpc.HashRequest request, StreamObserver<Rpc.HashResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.Hash");
  }

  @Override
  public void hashKV(
      Rpc.HashKVRequest request, StreamObserver<Rpc.HashKVResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.HashKV");
  }

  @Override
  public void snapshot(
      Rpc.SnapshotRequest request, StreamObserver<Rpc.SnapshotResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.Snapshot");
  }

  @Override
  public void moveLeader(
      Rpc.MoveLeaderRequest request, StreamObserver<Rpc.MoveLeaderResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.MoveLeader");
  }

  @Override
  public void downgrade(
      Rpc.DowngradeRequest request, StreamObserver<Rpc.DowngradeResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.Downgrade");
  }

  @FunctionalInterface
  public interface MaintenanceAccessResolver {
    CompletableFuture<MaintenanceRequestAccess> authorize(
        Optional<String> authToken, RequestScope scope);
  }

  public interface MaintenanceRequestAccess {
    CompletableFuture<Void> revalidate(RequestScope scope);
    void releaseAfterPhysicalDrain(RequestScope scope);
  }

  @FunctionalInterface
  public interface StatusReader {
    CompletableFuture<Rpc.StatusResponse> read(RequestScope scope);
  }

  @FunctionalInterface
  public interface AlarmHeaderReader {
    CompletableFuture<Rpc.ResponseHeader> read(RequestScope scope);
  }

  private record AlarmReadContext(
      MaintenanceRequestAccess access, Rpc.ResponseHeader header, List<MaintenanceAlarm> alarms) {
    private AlarmReadContext {
      Objects.requireNonNull(access, "access");
      Objects.requireNonNull(header, "header");
      Objects.requireNonNull(alarms, "alarms");
    }
  }
}
