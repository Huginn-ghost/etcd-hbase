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
import java.util.function.Supplier;

/** M0 Maintenance surface with an optional read-only alarm handler. */
public final class MaintenanceService extends MaintenanceGrpc.MaintenanceImplBase {
  private final MaintenanceAlarmReader alarmReader;
  private final AlarmAccessResolver alarmAccessResolver;
  private final AlarmHeaderReader alarmHeaderReader;
  private final Supplier<RequestScope> currentScope;
  private final Supplier<Optional<String>> currentAuthToken;

  /** Keeps the M0 service surface explicitly unimplemented until a table-group handler is wired. */
  public MaintenanceService() {
    this.alarmReader = null;
    this.alarmAccessResolver = null;
    this.alarmHeaderReader = null;
    this.currentScope = RequestScopeInterceptor::currentScope;
    this.currentAuthToken = RequestScopeInterceptor::currentAuthToken;
  }

  /**
   * Creates a table-group alarm handler. The access resolver validates the current J50 token and
   * returns a request-owned authorization lease; the header reader supplies the authoritative
   * table-group header for this request.
   */
  public MaintenanceService(MaintenanceAlarmReader alarmReader,
      AlarmAccessResolver alarmAccessResolver, AlarmHeaderReader alarmHeaderReader) {
    this(alarmReader, alarmAccessResolver, alarmHeaderReader,
        RequestScopeInterceptor::currentScope, RequestScopeInterceptor::currentAuthToken);
  }

  MaintenanceService(MaintenanceAlarmReader alarmReader,
      AlarmAccessResolver alarmAccessResolver, AlarmHeaderReader alarmHeaderReader,
      Supplier<RequestScope> currentScope, Supplier<Optional<String>> currentAuthToken) {
    this.alarmReader = Objects.requireNonNull(alarmReader, "alarmReader");
    this.alarmAccessResolver = Objects.requireNonNull(alarmAccessResolver, "alarmAccessResolver");
    this.alarmHeaderReader = Objects.requireNonNull(alarmHeaderReader, "alarmHeaderReader");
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

    readAlarmResponse(request, authToken, scope).whenComplete((response, failure) -> {
      if (failure != null) {
        responseObserver.onError(ErrorProjection.project(failure));
      } else {
        responseObserver.onNext(response);
        responseObserver.onCompleted();
      }
    });
  }

  private CompletableFuture<Rpc.AlarmResponse> readAlarmResponse(
      Rpc.AlarmRequest request, Optional<String> authToken, RequestScope scope) {
    return invoke(() -> alarmAccessResolver.authorize(authToken, scope),
        "alarm authorization future").thenCompose(access -> {
          if (access == null) {
            return CompletableFuture.failedFuture(
                new IllegalStateException("alarm authorization returned no access lease"));
          }
          access.releaseAfterPhysicalDrain(scope);
          return invoke(() -> alarmHeaderReader.read(scope), "alarm header future")
              .thenCompose(header -> {
                if (header == null || header.getClusterId() == 0 || header.getMemberId() == 0) {
                  return CompletableFuture.failedFuture(
                      new BackendFailure(BackendFailure.Category.UNAVAILABLE));
                }
                CompletableFuture<List<MaintenanceAlarm>> alarms =
                    request.getMemberID() != 0 && request.getMemberID() != header.getMemberId()
                        ? CompletableFuture.completedFuture(List.of())
                        : readAlarms(request.getAlarm(), scope);
                return alarms.thenCompose(values ->
                    invoke(() -> access.revalidate(scope), "alarm access revalidation future")
                        .thenApply(ignored -> toResponse(header, values)));
              });
        });
  }

  private CompletableFuture<List<MaintenanceAlarm>> readAlarms(
      Rpc.AlarmType requestedType, RequestScope scope) {
    if (requestedType == Rpc.AlarmType.NONE) {
      return invoke(() -> alarmReader.readAll(scope), "maintenance alarm read-all future")
          .thenApply(values -> Objects.requireNonNull(values, "maintenance alarm records"));
    }
    MaintenanceAlarm.Type type = switch (requestedType) {
      case NOSPACE -> MaintenanceAlarm.Type.NOSPACE;
      case CORRUPT -> MaintenanceAlarm.Type.CORRUPT;
      case NONE, UNRECOGNIZED -> throw new IllegalArgumentException("invalid alarm type");
    };
    return invoke(() -> alarmReader.read(type, scope), "maintenance alarm read future")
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

  private static <T> CompletableFuture<T> invoke(
      Supplier<CompletableFuture<T>> operation, String futureName) {
    try {
      return Objects.requireNonNull(operation.get(), futureName);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  @Override
  public void status(
      Rpc.StatusRequest request, StreamObserver<Rpc.StatusResponse> responseObserver) {
    UnimplementedStreams.failUnary(responseObserver, "Maintenance.Status");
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
  public interface AlarmAccessResolver {
    CompletableFuture<AlarmRequestAccess> authorize(Optional<String> authToken, RequestScope scope);
  }

  public interface AlarmRequestAccess {
    CompletableFuture<Void> revalidate(RequestScope scope);
    void releaseAfterPhysicalDrain(RequestScope scope);
  }

  @FunctionalInterface
  public interface AlarmHeaderReader {
    CompletableFuture<Rpc.ResponseHeader> read(RequestScope scope);
  }
}
