package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import etcdserverpb.Rpc;
import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.auth.CredentialEnvelope;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MemberDirectoryLifecycle;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.security.access.Permission;
import org.junit.jupiter.api.Test;

class MemberListGatewayTest {
  private static final String TABLE_GROUP = "member-group";
  private static final String TOKEN = "opaque-member-token";
  private static final long CLUSTER_ID = 23;
  private static final long LOCAL_MEMBER_ID = 17;
  private static final long PUBLISHED_REVISION = 42;
  private static final AuthenticationScope AUTH_SCOPE = new AuthenticationScope(TABLE_GROUP, "profile");
  private static final AuthorizedBackendIdentity SERVICE_IDENTITY = identity("service");
  private static final AuthorizedBackendIdentity USER_IDENTITY = identity("client-user");
  private static final ByteKey SERVICE_AUTHORIZATION = ByteKey.copyOf(new byte[32]);
  private static final List<TableName> READ_TABLES = List.of(TableName.valueOf("system"),
      TableName.valueOf("history"), TableName.valueOf("current"));

  @Test
  void returnsOneRevisionedSnapshotWithControlledClientUrlsForEitherLinearizableValue() {
    Fixture fixture = new Fixture(null);
    fixture.stubDirectory(snapshot(List.of(
        member(LOCAL_MEMBER_ID, "https://member-11.example:2379"),
        member(19, "https://member-13.example:2379"))));

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver first = fixture.call(false, Optional.empty(), scope);
      RecordingObserver second = fixture.call(true, Optional.empty(), scope);

      Rpc.MemberListResponse response = first.response;
      assertNotNull(response);
      assertTrue(first.completed);
      assertNull(first.failure);
      assertEquals(CLUSTER_ID, response.getHeader().getClusterId());
      assertEquals(LOCAL_MEMBER_ID, response.getHeader().getMemberId());
      assertEquals(PUBLISHED_REVISION, response.getHeader().getRevision());
      assertEquals(0, response.getHeader().getRaftTerm());
      assertEquals(2, response.getMembersCount());
      assertEquals(LOCAL_MEMBER_ID, response.getMembers(0).getID());
      assertEquals("11", response.getMembers(0).getName());
      assertEquals(List.of("https://member-11.example:2379"),
          response.getMembers(0).getClientURLsList());
      assertEquals(0, response.getMembers(0).getPeerURLsCount());
      assertFalse(response.getMembers(0).getIsLearner());
      assertEquals(PUBLISHED_REVISION, second.response.getHeader().getRevision());
      assertEquals(List.of("permission", "directory", "permission", "permission", "directory",
          "permission"), fixture.events);
      verify(fixture.control, times(2)).read(scope);
    }
  }

  @Test
  void resolvesJ50IdentityAndChecksItsReadPermissionBeforeAndAfterDirectoryRead() {
    AuthSessionService sessions = mock(AuthSessionService.class);
    Fixture fixture = new Fixture(sessions);
    AuthSession session = session();
    AuthSessionService.ResolvedIdentity initial = resolved(USER_IDENTITY, session);
    when(sessions.resolve(eq(TOKEN), any(RequestScope.class)))
        .thenReturn(CompletableFuture.completedFuture(initial));
    when(sessions.resolveByDigest(eq(session.tokenDigest()), any(RequestScope.class)))
        .thenAnswer(ignored -> CompletableFuture.completedFuture(resolved(USER_IDENTITY, session)));
    fixture.stubDirectory(snapshot(List.of(member(LOCAL_MEMBER_ID,
        "https://member-11.example:2379"))));

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.of(TOKEN), scope);

      assertNotNull(observer.response);
      assertTrue(observer.completed);
      verify(sessions).resolve(TOKEN, scope);
      verify(sessions, times(2)).resolveByDigest(session.tokenDigest(), scope);
      verify(fixture.connections, times(2)).connectionFor(USER_IDENTITY);
      verify(fixture.connections, never()).connectionFor(SERVICE_IDENTITY);
    }
  }

  @Test
  void permissionDenialDoesNotReadDirectoryOrRevision() {
    Fixture fixture = new Fixture(null);
    fixture.permissionResults = List.of(false, true, true);

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.empty(), scope);

      observer.requireFailure(Status.Code.PERMISSION_DENIED);
      verify(fixture.members, never()).readWithRevision(
          eq(TABLE_GROUP), any(RequestScope.class), any());
      verify(fixture.control, never()).read(any(RequestScope.class));
      assertEquals(1, fixture.permissionChecks.get());
    }
  }

  @Test
  void invalidTokenDoesNotReadDirectoryOrCheckHBasePermissions() {
    AuthSessionService sessions = mock(AuthSessionService.class);
    when(sessions.resolve(eq(TOKEN), any(RequestScope.class))).thenReturn(
        CompletableFuture.failedFuture(new AuthSessionException(AuthSessionException.Reason.INVALID_TOKEN)));
    Fixture fixture = new Fixture(sessions);

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.of(TOKEN), scope);

      observer.requireFailure(Status.Code.UNAUTHENTICATED);
      verify(fixture.members, never()).readWithRevision(
          eq(TABLE_GROUP), any(RequestScope.class), any());
      verify(fixture.control, never()).read(any(RequestScope.class));
      verify(fixture.connections, never()).connectionFor(any());
    }
  }

  @Test
  void emptyOrRevokedDirectoryFailsClosedWithoutReturningMemberUrls() {
    Fixture fixture = new Fixture(null);
    var unavailable = mock(MemberDirectoryLifecycle.DirectoryFailure.class);
    when(unavailable.reason()).thenReturn(MemberDirectoryLifecycle.Reason.UNAVAILABLE);
    when(fixture.members.readWithRevision(eq(TABLE_GROUP), any(RequestScope.class), any()))
        .thenReturn(CompletableFuture.failedFuture(unavailable));

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.empty(), scope);

      observer.requireFailure(Status.Code.UNAVAILABLE);
      assertNull(observer.response);
    }
  }

  @Test
  void corruptStoredDirectoryDataMapsToDataLossWithoutReturningMembers() {
    Fixture fixture = new Fixture(null);
    when(fixture.members.readWithRevision(eq(TABLE_GROUP), any(RequestScope.class), any()))
        .thenReturn(CompletableFuture.failedFuture(
            new IllegalArgumentException("stored member directory record is corrupt")));

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.empty(), scope);

      observer.requireFailure(Status.Code.DATA_LOSS);
      assertNull(observer.response);
    }
  }

  @Test
  void revisionBarrierFailureIsUnavailableAndDoesNotReturnMembers() {
    Fixture fixture = new Fixture(null);
    when(fixture.control.read(any(RequestScope.class))).thenReturn(
        CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE)));
    fixture.stubDirectoryFromRevision();

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.empty(), scope);

      observer.requireFailure(Status.Code.UNAVAILABLE);
      verify(fixture.members).readWithRevision(eq(TABLE_GROUP), eq(scope), any());
      assertNull(observer.response);
    }
  }

  @Test
  void unsupportedDirectoryCapabilityReturnsUnavailableWithoutReadingRevision() {
    Fixture fixture = new Fixture(null, false);

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      RecordingObserver observer = fixture.call(false, Optional.empty(), scope);

      observer.requireFailure(Status.Code.UNAVAILABLE);
      assertEquals("member directory capability is not enabled",
          Status.fromThrowable(observer.failure).getDescription());
      verify(fixture.members, never()).readWithRevision(
          eq(TABLE_GROUP), any(RequestScope.class), any());
      verify(fixture.control, never()).read(any(RequestScope.class));
      assertNull(observer.response);
    }
  }

  private static MemberDirectoryLifecycle.Snapshot snapshot(
      List<MemberDirectoryLifecycle.Member> members) {
    byte[] generation = new byte[16];
    generation[15] = 1;
    return new MemberDirectoryLifecycle.Snapshot(1, ByteKey.copyOf(generation),
        Instant.parse("2030-01-01T00:00:00Z"), members);
  }

  private static MemberDirectoryLifecycle.Member member(long memberId, String clientUrl) {
    return new MemberDirectoryLifecycle.Member(memberId, 1,
        List.of(URI.create(clientUrl)), Instant.parse("2030-01-01T00:00:00Z"));
  }

  private static AuthorizedBackendIdentity identity(String subject) {
    return new AuthorizedBackendIdentity("provider", subject, "context-" + subject,
        AUTH_SCOPE, Set.of(TABLE_GROUP), 1);
  }

  private static AuthSession session() {
    var envelope = new CredentialEnvelope("key-1", CredentialEnvelope.CURRENT_AAD_VERSION,
        new byte[CredentialEnvelope.NONCE_BYTES], new byte[CredentialEnvelope.TAG_BYTES]);
    return new AuthSession(ByteKey.copyOf(new byte[16]), ByteKey.copyOf(new byte[32]),
        ByteKey.copyOf(new byte[32]), "trust-domain", "provider", AUTH_SCOPE,
        ByteKey.copyOf(new byte[32]), 1, 1, 1, 2, 0, 1, AuthSession.Status.ACTIVE, envelope);
  }

  private static AuthSessionService.ResolvedIdentity resolved(
      AuthorizedBackendIdentity identity, AuthSession session) {
    AuthSessionService.ResolvedIdentity resolved = mock(AuthSessionService.ResolvedIdentity.class);
    when(resolved.identity()).thenReturn(identity);
    when(resolved.session()).thenReturn(session);
    when(resolved.release()).thenReturn(CompletableFuture.completedFuture(null));
    return resolved;
  }

  private static final class Fixture {
    private final MemberDirectoryLifecycle members = mock(MemberDirectoryLifecycle.class);
    private final CommitControlStore control = mock(CommitControlStore.class);
    private final HBaseConnectionFactory connections = mock(HBaseConnectionFactory.class);
    private final AsyncConnection connection = mock(AsyncConnection.class);
    private final AsyncAdmin admin = mock(AsyncAdmin.class);
    private final AtomicInteger permissionChecks = new AtomicInteger();
    private final List<String> events = new CopyOnWriteArrayList<>();
    private List<Boolean> permissionResults = List.of(true, true, true);
    private final MemberListGateway gateway;

    private Fixture(AuthSessionService sessions) {
      this(sessions, true);
    }

    private Fixture(AuthSessionService sessions, boolean directorySupported) {
      when(connection.getAdmin()).thenReturn(admin);
      when(connections.connectionFor(any(AuthorizedBackendIdentity.class)))
          .thenReturn(CompletableFuture.completedFuture(connection));
      when(admin.hasUserPermissions(anyList())).thenAnswer(invocation -> {
        permissionChecks.incrementAndGet();
        events.add("permission");
        List<Permission> requested = invocation.getArgument(0);
        assertEquals(READ_TABLES.size(), requested.size());
        return CompletableFuture.completedFuture(permissionResults);
      });
      gateway = new MemberListGateway(TABLE_GROUP, SERVICE_IDENTITY, SERVICE_AUTHORIZATION,
          CLUSTER_ID, LOCAL_MEMBER_ID, control,
          directorySupported ? Optional.of(members) : Optional.empty(),
          connections, READ_TABLES, sessions);
      var state = mock(CommitState.class);
      when(state.publishedRevision()).thenReturn(PUBLISHED_REVISION);
      when(control.read(any(RequestScope.class))).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(state, new byte[] {1}))));
    }

    private RecordingObserver call(boolean linearizable, Optional<String> authToken,
        RequestScope scope) {
      RecordingObserver observer = new RecordingObserver();
      gateway.accept(Rpc.MemberListRequest.newBuilder().setLinearizable(linearizable).build(),
          authToken, scope, observer);
      return observer;
    }

    private void stubDirectory(MemberDirectoryLifecycle.Snapshot directory) {
      when(members.readWithRevision(
          eq(TABLE_GROUP), any(RequestScope.class), any())).thenAnswer(invocation -> {
        events.add("directory");
        Supplier<CompletableFuture<Long>> readRevision = invocation.getArgument(2);
        return readRevision.get().thenApply(revision ->
            new MemberDirectoryLifecycle.RevisionedSnapshot(revision, directory));
      });
    }

    private void stubDirectoryFromRevision() {
      when(members.readWithRevision(
          eq(TABLE_GROUP), any(RequestScope.class), any())).thenAnswer(invocation -> {
        events.add("directory");
        Supplier<CompletableFuture<Long>> readRevision = invocation.getArgument(2);
        return readRevision.get().thenApply(revision ->
            new MemberDirectoryLifecycle.RevisionedSnapshot(revision,
                snapshot(List.of(member(LOCAL_MEMBER_ID, "https://member-11.example:2379")))));
      });
    }
  }

  private static final class RecordingObserver implements StreamObserver<Rpc.MemberListResponse> {
    private Rpc.MemberListResponse response;
    private Throwable failure;
    private boolean completed;

    @Override public void onNext(Rpc.MemberListResponse value) { response = value; }
    @Override public void onError(Throwable value) { failure = value; }
    @Override public void onCompleted() { completed = true; }

    private void requireFailure(Status.Code expected) {
      assertNotNull(failure);
      assertEquals(expected, Status.fromThrowable(failure).getCode());
      assertFalse(completed);
    }
  }
}
