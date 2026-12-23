package io.etcdhbase.server.commit;

import etcdserverpb.Rpc;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.grpc.protocol.ErrorProjection;
import io.etcdhbase.grpc.protocol.ResponseHeaderFactory;
import io.etcdhbase.hbase.api.HBaseAccessVerifier;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.error.HBaseFailures;
import io.etcdhbase.hbase.identity.HBaseAccessVerifiers;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CompletionException;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.security.access.Permission.Action;

/** Serves the strongly fenced member directory after checking the caller's current READ access. */
public final class MemberListGateway
    implements BiConsumer<Rpc.MemberListRequest, StreamObserver<Rpc.MemberListResponse>> {
  private final String tableGroup;
  private final long clusterId;
  private final long memberId;
  private final CommitControlStore control;
  private final Optional<MemberDirectoryLifecycle> directory;
  private final HBaseConnectionFactory connections;
  private final HBaseAccessVerifier readPermissions;
  private final AuthenticatedRequestIdentityResolver requestIdentities;

  public MemberListGateway(String tableGroup, AuthorizedBackendIdentity serviceIdentity,
      ByteKey serviceAuthorizationDigest, long clusterId, long memberId,
      CommitControlStore control, Optional<MemberDirectoryLifecycle> directory,
      HBaseConnectionFactory connections,
      List<TableName> readTables, AuthSessionService authSessions) {
    this.tableGroup = Objects.requireNonNull(tableGroup, "tableGroup");
    Objects.requireNonNull(serviceIdentity, "serviceIdentity");
    Objects.requireNonNull(serviceAuthorizationDigest, "serviceAuthorizationDigest");
    this.control = Objects.requireNonNull(control, "control");
    this.directory = Objects.requireNonNull(directory, "directory");
    this.connections = Objects.requireNonNull(connections, "connections");
    if (tableGroup.isBlank() || !serviceIdentity.scope().tableGroupId().equals(tableGroup)
        || !serviceIdentity.allowedTableGroupIds().contains(tableGroup)
        || serviceAuthorizationDigest.length() != 32 || clusterId == 0 || memberId == 0) {
      throw new IllegalArgumentException("invalid member-list gateway identity");
    }
    this.clusterId = clusterId;
    this.memberId = memberId;
    this.readPermissions = readPermissionVerifier(readTables);
    this.requestIdentities = new AuthenticatedRequestIdentityResolver(tableGroup,
        serviceIdentity, serviceAuthorizationDigest, authSessions);
  }

  /** Both linearizable request values use the authoritative directory and revision fences. */
  @Override
  public void accept(Rpc.MemberListRequest request,
      StreamObserver<Rpc.MemberListResponse> observer) {
    accept(request, RequestScopeInterceptor.currentAuthToken(),
        RequestScopeInterceptor.currentScope(), observer);
  }

  void accept(Rpc.MemberListRequest request, Optional<String> authToken, RequestScope scope,
      StreamObserver<Rpc.MemberListResponse> observer) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(authToken, "authToken");
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(observer, "observer");
    var gatewayDrained = new CompletableFuture<Void>();
    if (!scope.startIfOpen(() -> scope.trackPhysicalProducer(gatewayDrained))) return;

    CompletableFuture<Rpc.MemberListResponse> response;
    try {
      response = requestIdentities.resolve(authToken, scope).thenCompose(identity -> {
        identity.releaseAfterPhysicalDrain(scope);
        return verifyReadPermission(identity.identity(), scope)
            .thenCompose(ignored -> requestIdentities.revalidate(identity, scope))
            .thenCompose(ignored -> readDirectory(scope))
            .thenCompose(snapshot -> requestIdentities.revalidate(identity, scope)
                .thenCompose(ignored -> verifyReadPermission(identity.identity(), scope))
                .thenApply(ignored -> memberListResponse(snapshot)));
      });
    } catch (RuntimeException failure) {
      response = CompletableFuture.failedFuture(failure);
    } catch (Error fatal) {
      gatewayDrained.completeExceptionally(fatal);
      throw fatal;
    }

    response.whenComplete((value, failure) -> {
      try {
        scope.startIfOpen(() -> {
          if (failure != null) observer.onError(project(failure));
          else {
            observer.onNext(value);
            observer.onCompleted();
          }
        });
      } finally {
        gatewayDrained.complete(null);
      }
    });
  }

  private CompletableFuture<Void> verifyReadPermission(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    return startBackendOperation(scope, () -> connections.connectionFor(identity))
        .thenCompose(connection -> startBackendOperation(scope,
            () -> readPermissions.verify(connection, identity.scope())))
        .exceptionallyCompose(failure -> {
          Throwable cause = CompletionFailures.unwrapCompletion(failure);
          return CompletableFuture.failedFuture(cause instanceof Error
              ? cause : HBaseFailures.classify(cause));
        });
  }

  private CompletableFuture<Long> readPublishedRevision(RequestScope scope) {
    return control.read(scope).thenApply(found -> found.map(snapshot ->
        snapshot.state().publishedRevision()).orElseThrow(() -> new CompletionException(
            new BackendFailure(BackendFailure.Category.UNAVAILABLE))))
        .exceptionallyCompose(failure -> {
          Throwable cause = CompletionFailures.unwrapCompletion(failure);
          if (cause instanceof Error) return CompletableFuture.failedFuture(cause);
          if (cause instanceof BackendFailure) return CompletableFuture.failedFuture(cause);
          return CompletableFuture.failedFuture(
              new BackendFailure(BackendFailure.Category.UNAVAILABLE, cause));
        });
  }

  private CompletableFuture<MemberDirectoryLifecycle.RevisionedSnapshot> readDirectory(
      RequestScope scope) {
    return directory.map(value -> value.readWithRevision(tableGroup, scope,
        () -> readPublishedRevision(scope))).orElseGet(() -> CompletableFuture.failedFuture(
            new MemberDirectoryUnavailable(MemberDirectoryUnavailableReason.CAPABILITY_DISABLED)));
  }

  private Rpc.MemberListResponse memberListResponse(
      MemberDirectoryLifecycle.RevisionedSnapshot snapshot) {
    var response = Rpc.MemberListResponse.newBuilder().setHeader(ResponseHeaderFactory.create(
        clusterId, memberId, snapshot.publishedRevision(), 0));
    for (MemberDirectoryLifecycle.Member member : snapshot.directory().members()) {
      response.addMembers(Rpc.Member.newBuilder()
          .setID(member.memberId())
          .setName(Long.toUnsignedString(member.memberId(), 16))
          .addAllClientURLs(member.clientUrls().stream().map(java.net.URI::toASCIIString).toList()));
    }
    return response.build();
  }

  private static HBaseAccessVerifier readPermissionVerifier(List<TableName> readTables) {
    Objects.requireNonNull(readTables, "readTables");
    Set<TableName> distinct = new LinkedHashSet<>(readTables);
    if (distinct.isEmpty() || distinct.size() > 64 || distinct.contains(null)) {
      throw new IllegalArgumentException("member-list read access requires 1 to 64 tables");
    }
    return HBaseAccessVerifiers.tablePermissions(distinct.stream()
        .map(table -> new HBaseAccessVerifiers.TableAccess(table, Set.of(Action.READ)))
        .toList());
  }

  private static <T> CompletableFuture<T> startBackendOperation(RequestScope scope,
      Supplier<? extends CompletionStage<T>> start) {
    var drained = new CompletableFuture<Void>();
    var result = new CompletableFuture<T>();
    boolean accepted;
    try {
      accepted = scope.startIfOpen(() -> {
        scope.trackPhysicalProducer(drained);
        try {
          CompletionStage<T> operation = Objects.requireNonNull(start.get(), "backend operation");
          operation.whenComplete((value, failure) -> {
            try {
              if (failure == null) result.complete(value);
              else result.completeExceptionally(failure);
            } finally {
              drained.complete(null);
            }
          });
        } catch (RuntimeException | Error failure) {
          result.completeExceptionally(failure);
          drained.complete(null);
          if (failure instanceof Error fatal) throw fatal;
        }
      });
    } catch (RuntimeException | Error failure) {
      drained.complete(null);
      if (failure instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(failure);
    }
    if (!accepted) {
      return CompletableFuture.failedFuture(new BackendFailure(scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
    }
    return scope.track(result.copy());
  }

  private static StatusRuntimeException project(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    if (cause instanceof MemberDirectoryUnavailable unavailable) {
      return unavailable(unavailable.reason().description());
    }
    if (cause instanceof MemberDirectoryLifecycle.DirectoryFailure directoryFailure) {
      return switch (directoryFailure.reason()) {
        case UNAVAILABLE -> unavailable("member directory is unavailable");
        case CORRUPT -> Status.DATA_LOSS
            .withDescription("member directory is corrupt").asRuntimeException();
        case CONCURRENT_PUBLICATION -> unavailable("member directory changed concurrently");
      };
    }
    if (cause instanceof IllegalArgumentException) {
      return Status.DATA_LOSS.withDescription("member directory is corrupt").asRuntimeException();
    }
    if (cause instanceof StatusRuntimeException statusFailure) return statusFailure;
    return ErrorProjection.project(cause);
  }

  private static StatusRuntimeException unavailable(String description) {
    return Status.UNAVAILABLE.withDescription(description).asRuntimeException();
  }

  private enum MemberDirectoryUnavailableReason {
    CAPABILITY_DISABLED("member directory capability is not enabled");

    private final String description;

    MemberDirectoryUnavailableReason(String description) {
      this.description = description;
    }

    private String description() {
      return description;
    }
  }

  private static final class MemberDirectoryUnavailable extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final MemberDirectoryUnavailableReason reason;

    private MemberDirectoryUnavailable(MemberDirectoryUnavailableReason reason) {
      super(reason.description());
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    private MemberDirectoryUnavailableReason reason() {
      return reason;
    }
  }
}
