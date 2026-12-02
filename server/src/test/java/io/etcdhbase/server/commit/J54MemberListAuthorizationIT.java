package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import etcdserverpb.Rpc;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises MemberList's READ gate against a real HBase AccessController. */
@Timeout(600)
class J54MemberListAuthorizationIT {
  private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
  private static final AuthenticationScope AUTHENTICATION_SCOPE =
      new AuthenticationScope("j54-acl-group", "j54-acl-profile");

  @Test
  void memberListRejectsAnIdentityWithoutTableReadAcl() throws Exception {
    String superuser = UserGroupInformation.getCurrentUser().getShortUserName();
    try (var cluster = TemporaryHBaseClusterProcess.startWithSimpleAuthorization(superuser)) {
      Configuration configuration = cluster.clientConfiguration();
      configuration.set("hbase.security.authentication", "simple");
      configuration.set("hadoop.security.authentication", "simple");
      configuration.setBoolean("hbase.security.authorization", false);

      try (var identities = new HBaseBackendIdentityProvider("j54-member-list-acl",
          AUTHENTICATION_SCOPE, configuration, HBaseAuthenticators.simpleDevelopment(),
          (connection, ignored) -> CompletableFuture.completedFuture(null),
          2, 1, REQUEST_TIMEOUT)) {
        AuthorizedBackendIdentity administrator = authenticate(identities, superuser);
        AsyncConnection adminConnection = await(identities.connectionFor(administrator));
        TableName table = TableName.valueOf("default", "j54_acl_"
            + java.util.UUID.randomUUID().toString().replace("-", ""));
        await(adminConnection.getAdmin().createTable(TableDescriptorBuilder.newBuilder(table)
            .setColumnFamily(ColumnFamilyDescriptorBuilder.of("data"))
            .build()));

        AuthorizedBackendIdentity readerWithoutAcl = authenticate(identities,
            "j54-no-read-" + java.util.UUID.randomUUID().toString().replace("-", ""));
        CommitControlStore control = mock(CommitControlStore.class);
        var gateway = new MemberListGateway(AUTHENTICATION_SCOPE.tableGroupId(),
            readerWithoutAcl, ByteKey.copyOf(new byte[32]), 1, 1, control,
            Optional.empty(), identities, List.of(table), null);
        var observer = new RecordingObserver();
        try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
          gateway.accept(Rpc.MemberListRequest.newBuilder().setLinearizable(true).build(),
              Optional.empty(), scope, observer);
          observer.await();

          assertEquals(Status.Code.PERMISSION_DENIED,
              Status.fromThrowable(observer.failure()).getCode());
          assertNull(observer.response());
          assertFalse(observer.completed());
          verify(control, never()).read(any(RequestScope.class));
        }
      }
    }
  }

  private static AuthorizedBackendIdentity authenticate(HBaseBackendIdentityProvider identities,
      String principal) throws Exception {
    try (BackendCredentials credentials = new BackendCredentials(principal, new char[0])) {
      return identities.authenticate(credentials, AUTHENTICATION_SCOPE)
          .toCompletableFuture().get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
  }

  private static final class RecordingObserver implements StreamObserver<Rpc.MemberListResponse> {
    private final CompletableFuture<Void> terminal = new CompletableFuture<>();
    private final AtomicReference<Rpc.MemberListResponse> response = new AtomicReference<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile boolean completed;

    @Override
    public void onNext(Rpc.MemberListResponse value) {
      response.set(value);
    }

    @Override
    public void onError(Throwable value) {
      failure.set(value);
      terminal.complete(null);
    }

    @Override
    public void onCompleted() {
      completed = true;
      terminal.complete(null);
    }

    private void await() throws Exception {
      terminal.get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }

    private Rpc.MemberListResponse response() {
      return response.get();
    }

    private Throwable failure() {
      return failure.get();
    }

    private boolean completed() {
      return completed;
    }
  }
}
