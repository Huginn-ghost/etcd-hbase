package io.etcdhbase.grpc.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import etcdserverpb.Rpc;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.request.RequestScope;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class MaintenanceServiceTest {
  private static final long CLUSTER_ID = 101;
  private static final long MEMBER_ID = 202;
  private static final Optional<String> AUTH_TOKEN = Optional.of("fixture-token");

  @Test
  void getAllAlarmsRetainsHeaderAndRevalidatesAfterRead() {
    try (var fixture = new Fixture()) {
      var noSpace = alarm(MaintenanceAlarm.Type.NOSPACE, 1);
      var corrupt = alarm(MaintenanceAlarm.Type.CORRUPT, 2);
      var observer = new Observer<Rpc.AlarmResponse>();
      var request = Rpc.AlarmRequest.newBuilder()
          .setAction(Rpc.AlarmRequest.AlarmAction.GET)
          .setMemberID(0)
          .setAlarm(Rpc.AlarmType.NONE)
          .build();

      fixture.service.alarm(request, observer);

      assertEquals(List.of("authorize", "release", "header", "readAll"), fixture.events);
      assertTrue(observer.values.isEmpty());
      assertFalse(observer.completed);
      assertEquals(AUTH_TOKEN, fixture.tokenSeen);
      assertSame(fixture.scope, fixture.authorizedScope);
      assertSame(fixture.scope, fixture.releaseScope);
      assertSame(fixture.scope, fixture.headerScope);
      assertSame(fixture.scope, fixture.readScope);

      fixture.allAlarms.complete(List.of(noSpace, corrupt));

      assertEquals(List.of("authorize", "release", "header", "readAll", "revalidate"),
          fixture.events);
      assertSame(fixture.scope, fixture.revalidationScope);
      assertNull(observer.failure);
      assertTrue(observer.completed);
      assertEquals(1, observer.values.size());
      var response = observer.values.get(0);
      assertEquals(fixture.header, response.getHeader());
      assertEquals(2, response.getAlarmsCount());
      assertEquals(MEMBER_ID, response.getAlarms(0).getMemberID());
      assertEquals(Rpc.AlarmType.NOSPACE, response.getAlarms(0).getAlarm());
      assertEquals(MEMBER_ID, response.getAlarms(1).getMemberID());
      assertEquals(Rpc.AlarmType.CORRUPT, response.getAlarms(1).getAlarm());
    }
  }

  @Test
  void memberIdFiltersCallsToAlarmReader() {
    try (var matching = new Fixture(); var nonmatching = new Fixture()) {
      var alarm = alarm(MaintenanceAlarm.Type.NOSPACE, 3);
      matching.allAlarms.complete(List.of(alarm));
      var matchingObserver = new Observer<Rpc.AlarmResponse>();
      matching.service.alarm(alarmRequest(MEMBER_ID, Rpc.AlarmType.NONE), matchingObserver);

      assertNull(matchingObserver.failure);
      assertTrue(matchingObserver.completed);
      assertEquals(1, matchingObserver.values.get(0).getAlarmsCount());
      assertTrue(matching.events.contains("readAll"));

      var nonmatchingObserver = new Observer<Rpc.AlarmResponse>();
      nonmatching.service.alarm(alarmRequest(MEMBER_ID + 1, Rpc.AlarmType.NONE),
          nonmatchingObserver);

      assertNull(nonmatchingObserver.failure);
      assertTrue(nonmatchingObserver.completed);
      assertEquals(1, nonmatchingObserver.values.size());
      assertEquals(0, nonmatchingObserver.values.get(0).getAlarmsCount());
      assertEquals(nonmatching.header, nonmatchingObserver.values.get(0).getHeader());
      assertEquals(List.of("authorize", "release", "header", "revalidate"), nonmatching.events);
    }
  }

  @Test
  void noSpaceAndCorruptRequestsSelectTheirTypedReaders() {
    assertSpecificAlarm(Rpc.AlarmType.NOSPACE, MaintenanceAlarm.Type.NOSPACE, 4);
    assertSpecificAlarm(Rpc.AlarmType.CORRUPT, MaintenanceAlarm.Type.CORRUPT, 5);
  }

  @Test
  void unknownEnumValuesAreInvalidArgument() {
    try (var fixture = new Fixture()) {
      var unknownAction = Rpc.AlarmRequest.newBuilder()
          .setActionValue(99)
          .setAlarm(Rpc.AlarmType.NONE)
          .build();
      var unknownActionObserver = new Observer<Rpc.AlarmResponse>();
      fixture.service.alarm(unknownAction, unknownActionObserver);
      assertError(unknownActionObserver, Status.Code.INVALID_ARGUMENT,
          "etcdserver: unknown alarm action");

      var unknownType = Rpc.AlarmRequest.newBuilder()
          .setAction(Rpc.AlarmRequest.AlarmAction.GET)
          .setAlarmValue(99)
          .build();
      var unknownTypeObserver = new Observer<Rpc.AlarmResponse>();
      fixture.service.alarm(unknownType, unknownTypeObserver);
      assertError(unknownTypeObserver, Status.Code.INVALID_ARGUMENT,
          "etcdserver: unknown alarm type");
      assertTrue(fixture.events.isEmpty());
    }
  }

  @Test
  void alarmWritesRemainUnimplemented() {
    try (var fixture = new Fixture()) {
      for (var action : List.of(Rpc.AlarmRequest.AlarmAction.ACTIVATE,
          Rpc.AlarmRequest.AlarmAction.DEACTIVATE)) {
        var observer = new Observer<Rpc.AlarmResponse>();
        var request = Rpc.AlarmRequest.newBuilder()
            .setAction(action)
            .setAlarm(Rpc.AlarmType.NONE)
            .build();

        fixture.service.alarm(request, observer);

        assertError(observer, Status.Code.UNIMPLEMENTED, null);
      }
      assertTrue(fixture.events.isEmpty());
    }
  }

  @Test
  void authorizationDenialIsProjectedBeforeReading() {
    try (var fixture = new Fixture()) {
      fixture.authorizationResult = CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.PERMISSION));
      var observer = new Observer<Rpc.AlarmResponse>();

      fixture.service.alarm(alarmRequest(0, Rpc.AlarmType.NONE), observer);

      assertError(observer, Status.Code.PERMISSION_DENIED, "etcdserver: permission denied");
      assertEquals(AUTH_TOKEN, fixture.tokenSeen);
      assertEquals(List.of("authorize"), fixture.events);
    }
  }

  @Test
  void revalidationDenialDoesNotReturnAlarmData() {
    try (var fixture = new Fixture()) {
      fixture.allAlarms.complete(List.of(alarm(MaintenanceAlarm.Type.NOSPACE, 6)));
      fixture.revalidationResult = CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.PERMISSION));
      var observer = new Observer<Rpc.AlarmResponse>();

      fixture.service.alarm(alarmRequest(0, Rpc.AlarmType.NONE), observer);

      assertError(observer, Status.Code.PERMISSION_DENIED, "etcdserver: permission denied");
      assertEquals(List.of("authorize", "release", "header", "readAll", "revalidate"),
          fixture.events);
    }
  }

  @Test
  void statusUsesJ50AccessAndRevalidatesAfterReading() {
    try (var fixture = new Fixture()) {
      var expected = Rpc.StatusResponse.newBuilder().setVersion("v-test").build();
      var observer = new Observer<Rpc.StatusResponse>();

      fixture.service.status(Rpc.StatusRequest.getDefaultInstance(), observer);

      assertEquals(List.of("authorize", "release", "status"), fixture.events);
      assertTrue(observer.values.isEmpty());
      assertFalse(observer.completed);
      assertSame(fixture.scope, fixture.authorizedScope);
      assertSame(fixture.scope, fixture.releaseScope);
      assertSame(fixture.scope, fixture.statusScope);
      assertEquals(AUTH_TOKEN, fixture.tokenSeen);

      fixture.statusResponse.complete(expected);

      assertEquals(List.of("authorize", "release", "status", "revalidate"), fixture.events);
      assertSame(fixture.scope, fixture.revalidationScope);
      assertNull(observer.failure);
      assertTrue(observer.completed);
      assertEquals(List.of(expected), observer.values);
    }
  }

  @Test
  void statusAuthorizationDenialOccursBeforeReading() {
    try (var fixture = new Fixture()) {
      fixture.authorizationResult = CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.PERMISSION));
      var observer = new Observer<Rpc.StatusResponse>();

      fixture.service.status(Rpc.StatusRequest.getDefaultInstance(), observer);

      assertError(observer, Status.Code.PERMISSION_DENIED, "etcdserver: permission denied");
      assertEquals(List.of("authorize"), fixture.events);
    }
  }

  @Test
  void statusRevalidationDenialDoesNotReturnStatusData() {
    try (var fixture = new Fixture()) {
      fixture.statusResponse.complete(Rpc.StatusResponse.newBuilder().setVersion("v-test").build());
      fixture.revalidationResult = CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.PERMISSION));
      var observer = new Observer<Rpc.StatusResponse>();

      fixture.service.status(Rpc.StatusRequest.getDefaultInstance(), observer);

      assertError(observer, Status.Code.PERMISSION_DENIED, "etcdserver: permission denied");
      assertEquals(List.of("authorize", "release", "status", "revalidate"), fixture.events);
    }
  }

  @Test
  void protocolOnlyConstructorRemainsUnimplemented() {
    var observer = new Observer<Rpc.AlarmResponse>();
    var statusObserver = new Observer<Rpc.StatusResponse>();

    MaintenanceService service = new MaintenanceService();
    service.alarm(alarmRequest(0, Rpc.AlarmType.NONE), observer);
    service.status(Rpc.StatusRequest.getDefaultInstance(), statusObserver);

    assertError(observer, Status.Code.UNIMPLEMENTED, null);
    assertError(statusObserver, Status.Code.UNIMPLEMENTED, null);
  }

  @Test
  void cancellationBeforeAuthorizationDrainsAndReleasesLateAccess() {
    for (boolean status : List.of(false, true)) {
      try (var fixture = new Fixture()) {
        fixture.authorizationResult = new CompletableFuture<>();
        Observer<?> observer = startRequest(fixture, status);
        fixture.scope.cancel();
        assertFalse(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
        assertFalse(fixture.scope.physicalProducersCompletion().toCompletableFuture().isDone());

        fixture.authorizationResult.complete(fixture.access);

        assertEquals(List.of("authorize", "release"), fixture.events);
        assertEquals(1, fixture.released.get());
        assertTrue(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
        assertNoOutbound(observer);
      }
    }
  }

  @Test
  void cancellationDuringReadPreventsRevalidationAndWaitsForDrain() {
    for (boolean status : List.of(false, true)) {
      try (var fixture = new Fixture()) {
        Observer<?> observer = startRequest(fixture, status);
        fixture.scope.cancel();
        assertFalse(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
        completeRead(fixture, status);

        assertFalse(fixture.events.contains("revalidate"));
        assertEquals(1, fixture.released.get());
        assertTrue(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
        assertNoOutbound(observer);
      }
    }
  }

  @Test
  void cancellationDuringRevalidationSuppressesLateResponse() {
    for (boolean status : List.of(false, true)) {
      try (var fixture = new Fixture()) {
        fixture.revalidationResult = new CompletableFuture<>();
        Observer<?> observer = startRequest(fixture, status);
        completeRead(fixture, status);
        assertTrue(fixture.events.contains("revalidate"));
        fixture.scope.cancel();
        assertFalse(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
        fixture.revalidationResult.complete(null);

        assertEquals(1, fixture.released.get());
        assertTrue(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
        assertNoOutbound(observer);
      }
    }
  }

  @Test
  void cancellationAndOutboundDeliveryAreOrderedByScope() throws Exception {
    for (boolean status : List.of(false, true)) {
      assertCancellationAndDeliveryOrder(status);
    }
  }

  private static void assertCancellationAndDeliveryOrder(boolean status) throws Exception {
    try (var fixture = new Fixture()) {
      var executor = Executors.newFixedThreadPool(2);
      var entered = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      var cancelling = new CountDownLatch(1);
      var afterClose = new AtomicBoolean();
      var completed = new AtomicBoolean();
      try {
        startBlockingRequest(fixture, status, entered, release, afterClose, completed);
        var delivery = CompletableFuture.runAsync(() -> completeRead(fixture, status), executor);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        var cancellation = CompletableFuture.runAsync(() -> {
          cancelling.countDown();
          fixture.scope.cancel();
        }, executor);
        assertTrue(cancelling.await(5, TimeUnit.SECONDS));
        assertFalse(cancellation.isDone());
        release.countDown();
        delivery.get(5, TimeUnit.SECONDS);
        cancellation.get(5, TimeUnit.SECONDS);
        assertTrue(completed.get());
        assertFalse(afterClose.get());
        assertEquals(1, fixture.released.get());
      } finally {
        release.countDown();
        executor.shutdownNow();
      }
    }
  }

  private static void startBlockingRequest(Fixture fixture, boolean status,
      CountDownLatch entered, CountDownLatch release, AtomicBoolean afterClose,
      AtomicBoolean completed) {
    if (status) {
      fixture.service.status(Rpc.StatusRequest.getDefaultInstance(),
          blockingObserver(fixture.scope, entered, release, afterClose, completed));
    } else {
      fixture.service.alarm(alarmRequest(0, Rpc.AlarmType.NONE),
          blockingObserver(fixture.scope, entered, release, afterClose, completed));
    }
  }

  private static <T> StreamObserver<T> blockingObserver(RequestScope scope,
      CountDownLatch entered, CountDownLatch release, AtomicBoolean afterClose,
      AtomicBoolean completed) {
    return new StreamObserver<>() {
      @Override
      public void onNext(T value) {
        afterClose.set(scope.isClosed());
        entered.countDown();
        try {
          if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("delivery timed out");
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new AssertionError(interrupted);
        }
      }

      @Override
      public void onError(Throwable failure) {
        throw new AssertionError(failure);
      }

      @Override
      public void onCompleted() {
        afterClose.set(afterClose.get() || scope.isClosed());
        completed.set(true);
      }
    };
  }

  private static Observer<?> startRequest(Fixture fixture, boolean status) {
    if (status) {
      var observer = new Observer<Rpc.StatusResponse>();
      fixture.service.status(Rpc.StatusRequest.getDefaultInstance(), observer);
      return observer;
    }
    var observer = new Observer<Rpc.AlarmResponse>();
    fixture.service.alarm(alarmRequest(0, Rpc.AlarmType.NONE), observer);
    return observer;
  }

  private static void completeRead(Fixture fixture, boolean status) {
    if (status) fixture.statusResponse.complete(Rpc.StatusResponse.getDefaultInstance());
    else fixture.allAlarms.complete(List.of());
  }

  private static void assertNoOutbound(Observer<?> observer) {
    assertTrue(observer.values.isEmpty());
    assertNull(observer.failure);
    assertFalse(observer.completed);
  }

  private static void assertSpecificAlarm(
      Rpc.AlarmType requestedType, MaintenanceAlarm.Type expectedType, int fingerprintByte) {
    try (var fixture = new Fixture()) {
      var expectedAlarm = alarm(expectedType, fingerprintByte);
      fixture.specificAlarms.put(expectedType, expectedAlarm);
      var observer = new Observer<Rpc.AlarmResponse>();

      fixture.service.alarm(alarmRequest(0, requestedType), observer);

      assertNull(observer.failure);
      assertTrue(observer.completed);
      assertEquals(List.of(expectedType), fixture.requestedTypes);
      assertEquals(1, observer.values.get(0).getAlarmsCount());
      assertEquals(expectedType == MaintenanceAlarm.Type.NOSPACE
              ? Rpc.AlarmType.NOSPACE : Rpc.AlarmType.CORRUPT,
          observer.values.get(0).getAlarms(0).getAlarm());
      assertEquals(MEMBER_ID, observer.values.get(0).getAlarms(0).getMemberID());
    }
  }

  private static Rpc.AlarmRequest alarmRequest(long memberId, Rpc.AlarmType alarmType) {
    return Rpc.AlarmRequest.newBuilder()
        .setAction(Rpc.AlarmRequest.AlarmAction.GET)
        .setMemberID(memberId)
        .setAlarm(alarmType)
        .build();
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type, int fingerprintByte) {
    byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    java.util.Arrays.fill(fingerprint, (byte) fingerprintByte);
    return new MaintenanceAlarm(type, "test.alarm", ByteKey.copyOf(fingerprint), fingerprintByte);
  }

  private static void assertError(
      Observer<?> observer, Status.Code expectedCode, String expectedDescription) {
    assertNotNull(observer.failure);
    var status = Status.fromThrowable(observer.failure);
    assertEquals(expectedCode, status.getCode());
    if (expectedDescription != null) assertEquals(expectedDescription, status.getDescription());
    assertTrue(observer.values.isEmpty());
    assertFalse(observer.completed);
  }

  private static final class Fixture implements AutoCloseable {
    private final RequestScope scope = RequestScope.withoutDeadline();
    private final Rpc.ResponseHeader header = Rpc.ResponseHeader.newBuilder()
        .setClusterId(CLUSTER_ID)
        .setMemberId(MEMBER_ID)
        .setRevision(303)
        .build();
    private final List<String> events = new ArrayList<>();
    private final List<MaintenanceAlarm.Type> requestedTypes = new ArrayList<>();
    private final Map<MaintenanceAlarm.Type, MaintenanceAlarm> specificAlarms =
        new EnumMap<>(MaintenanceAlarm.Type.class);
    private final CompletableFuture<List<MaintenanceAlarm>> allAlarms = new CompletableFuture<>();
    private final AtomicInteger released = new AtomicInteger();
    private final MaintenanceService.MaintenanceRequestAccess access;
    private CompletableFuture<MaintenanceService.MaintenanceRequestAccess> authorizationResult;
    private CompletableFuture<Void> revalidationResult = CompletableFuture.completedFuture(null);
    private Optional<String> tokenSeen;
    private RequestScope authorizedScope;
    private RequestScope releaseScope;
    private RequestScope headerScope;
    private RequestScope readScope;
    private RequestScope statusScope;
    private RequestScope revalidationScope;
    private final CompletableFuture<Rpc.StatusResponse> statusResponse = new CompletableFuture<>();
    private final MaintenanceService service;

    private Fixture() {
      access = new MaintenanceService.MaintenanceRequestAccess() {
        @Override
        public CompletableFuture<Void> revalidate(RequestScope requestScope) {
          events.add("revalidate");
          revalidationScope = requestScope;
          return revalidationResult;
        }

        @Override
        public void releaseAfterPhysicalDrain(RequestScope requestScope) {
          events.add("release");
          releaseScope = requestScope;
          var done = new CompletableFuture<Void>();
          requestScope.registerScopedCleanup(() -> requestScope.physicalProducersCompletion()
              .whenComplete((ignored, failure) -> {
                released.incrementAndGet();
                done.complete(null);
              }), done);
        }
      };
      authorizationResult = CompletableFuture.completedFuture(access);
      MaintenanceAlarmReader alarmReader = new MaintenanceAlarmReader() {
        @Override
        public CompletableFuture<Optional<MaintenanceAlarm>> read(
            MaintenanceAlarm.Type type, RequestScope requestScope) {
          events.add("read:" + type);
          requestedTypes.add(type);
          readScope = requestScope;
          return CompletableFuture.completedFuture(Optional.ofNullable(specificAlarms.get(type)));
        }

        @Override
        public CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope requestScope) {
          events.add("readAll");
          readScope = requestScope;
          return allAlarms;
        }
      };
      service = new MaintenanceService(alarmReader, this::authorize, this::readHeader,
          this::readStatus,
          () -> scope, () -> AUTH_TOKEN);
    }

    private CompletableFuture<MaintenanceService.MaintenanceRequestAccess> authorize(
        Optional<String> suppliedToken, RequestScope requestScope) {
      events.add("authorize");
      tokenSeen = suppliedToken;
      authorizedScope = requestScope;
      return authorizationResult;
    }

    private CompletableFuture<Rpc.ResponseHeader> readHeader(RequestScope requestScope) {
      events.add("header");
      headerScope = requestScope;
      return CompletableFuture.completedFuture(header);
    }

    private CompletableFuture<Rpc.StatusResponse> readStatus(RequestScope requestScope) {
      events.add("status");
      statusScope = requestScope;
      return statusResponse;
    }

    @Override
    public void close() {
      scope.close();
    }
  }

  private static final class Observer<T> implements StreamObserver<T> {
    private final List<T> values = new ArrayList<>();
    private Throwable failure;
    private boolean completed;

    @Override
    public void onNext(T value) {
      values.add(value);
    }

    @Override
    public void onError(Throwable error) {
      failure = error;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }
  }
}
