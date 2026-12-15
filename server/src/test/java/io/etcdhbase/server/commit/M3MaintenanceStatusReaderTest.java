package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import etcdserverpb.Rpc;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmReader;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class M3MaintenanceStatusReaderTest {
  private static final String TABLE_GROUP = "group-status";
  private static final long NOW = 1_000;
  private static final long CLUSTER_ID = 101;
  private static final long MEMBER_ID = 202;
  private static final Clock CLOCK = Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);
  private static final ByteKey FINGERPRINT = ByteKey.copyOf(new byte[32]);

  @Test
  void projectsTheAuthoritativeHeaderLocalOwnerAlarmsAndScopedSizes() {
    String instance = OwnerIncarnation.newId("local-peer");
    var metrics = new RequestMetrics();
    var unresolvedLookups = new AtomicInteger();
    var reader = reader(state(instance, 4, NOW + 10_000, 17),
        alarmReader(List.of(alarm(MaintenanceAlarm.Type.NOSPACE),
            alarm(MaintenanceAlarm.Type.CORRUPT))),
        HBaseTableGroupSizeReader.Sizes.available(91, 141), metrics,
        Optional.of(new CommitOwnerService.OwnerToken(instance, 4)),
        (owner, scope) -> {
          unresolvedLookups.incrementAndGet();
          return CompletableFuture.completedFuture(OptionalLong.empty());
        }, "0.1.0-test");

    Rpc.StatusResponse response = read(reader);

    assertEquals(CLUSTER_ID, response.getHeader().getClusterId());
    assertEquals(MEMBER_ID, response.getHeader().getMemberId());
    assertEquals(17, response.getHeader().getRevision());
    assertEquals("0.1.0-test", response.getVersion());
    assertEquals(MEMBER_ID, response.getLeader());
    assertEquals(0, response.getRaftIndex());
    assertEquals(0, response.getRaftTerm());
    assertEquals(0, response.getRaftAppliedIndex());
    assertFalse(response.getIsLearner());
    assertEquals(91, response.getDbSize());
    assertEquals(141, response.getDbSizeInUse());
    assertTrue(response.getErrorsList().contains("NOSPACE alarm active"));
    assertTrue(response.getErrorsList().contains("CORRUPT alarm active"));
    assertTrue(response.getErrorsList().contains("Raft metrics unavailable: this service does not use Raft"));
    assertEquals(0, unresolvedLookups.get());
    assertEquals(Optional.of(new RequestMetrics.TableGroupSizeSnapshot(
        TABLE_GROUP, 4, NOW, true, 91, 141)), metrics.tableGroupSizeSample());
  }

  @Test
  void olderSizeReadCompletingLaterDoesNotReplaceTheNewerStatusSample() {
    var metrics = new RequestMetrics();
    var firstSizeRead = new CompletableFuture<HBaseTableGroupSizeReader.Sizes>();
    var secondSizeRead = new CompletableFuture<HBaseTableGroupSizeReader.Sizes>();
    var sizeReadCount = new AtomicInteger();
    var configuration = new M3MaintenanceStatusReader.Configuration(
        TABLE_GROUP, CLUSTER_ID, MEMBER_ID, "0.1.0-test", 4, metrics, CLOCK,
        Optional::empty,
        (owner, scope) -> CompletableFuture.completedFuture(OptionalLong.empty()));
    var reader = new M3MaintenanceStatusReader(control(CommitState.initial(FINGERPRINT, 39)),
        alarmReader(List.of()), scope -> sizeReadCount.getAndIncrement() == 0
            ? firstSizeRead : secondSizeRead, configuration);

    try (RequestScope olderScope = RequestScope.withoutDeadline();
        RequestScope newerScope = RequestScope.withoutDeadline()) {
      CompletableFuture<Rpc.StatusResponse> olderRequest = reader.read(olderScope);
      CompletableFuture<Rpc.StatusResponse> newerRequest = reader.read(newerScope);

      secondSizeRead.complete(HBaseTableGroupSizeReader.Sizes.available(20, 30));
      newerRequest.join();
      firstSizeRead.complete(HBaseTableGroupSizeReader.Sizes.available(10, 15));
      olderRequest.join();
    }

    assertEquals(Optional.of(new RequestMetrics.TableGroupSizeSnapshot(
        TABLE_GROUP, 4, NOW, true, 20, 30)), metrics.tableGroupSizeSample());
  }

  @Test
  void resolvesARemoteOwnerByItsDurableInstanceDigest() {
    String owner = OwnerIncarnation.newId("remote-peer");
    var lookedUpInstance = new AtomicReference<String>();
    var reader = reader(state(owner, 8, NOW + 10_000, 19), alarmReader(List.of()),
        HBaseTableGroupSizeReader.Sizes.available(0, 0), new RequestMetrics(),
        Optional.of(new CommitOwnerService.OwnerToken(OwnerIncarnation.newId("local-peer"), 3)),
        (instance, scope) -> {
          lookedUpInstance.set(instance);
          return CompletableFuture.completedFuture(OptionalLong.of(909));
        }, "0.1.0-test");

    Rpc.StatusResponse response = read(reader);

    assertEquals(owner, lookedUpInstance.get());
    assertEquals(909, response.getLeader());
    assertTrue(response.getErrorsList().contains(
        "Raft metrics unavailable: this service does not use Raft"));
    assertFalse(response.getErrorsList().contains("current commit owner member mapping unavailable"));
  }

  @Test
  void reportsAnUnmappedRemoteOwnerWithoutGuessingItsMemberId() {
    String owner = OwnerIncarnation.newId("unmapped-remote-peer");
    var reader = reader(state(owner, 8, NOW + 10_000, 20), alarmReader(List.of()),
        HBaseTableGroupSizeReader.Sizes.available(0, 0), new RequestMetrics(),
        Optional.of(new CommitOwnerService.OwnerToken(OwnerIncarnation.newId("local-peer"), 3)),
        (instance, scope) -> CompletableFuture.completedFuture(OptionalLong.empty()),
        "0.1.0-test");

    Rpc.StatusResponse response = read(reader);

    assertEquals(0, response.getLeader());
    assertTrue(response.getErrorsList().contains(
        "current commit owner member mapping unavailable"));
    assertTrue(response.getErrorsList().contains(
        "Raft metrics unavailable: this service does not use Raft"));
  }

  @Test
  void preservesUnsignedClusterAndMemberIdsWithTheHighBitSet() {
    long clusterId = Long.MIN_VALUE + 101;
    long localMemberId = Long.MIN_VALUE + 202;
    String localOwner = OwnerIncarnation.newId("high-bit-local-peer");
    var localConfiguration = new M3MaintenanceStatusReader.Configuration(
        TABLE_GROUP, clusterId, localMemberId, "0.1.0-test", 4, new RequestMetrics(), CLOCK,
        () -> Optional.of(new CommitOwnerService.OwnerToken(localOwner, 11)),
        (owner, scope) -> CompletableFuture.completedFuture(OptionalLong.empty()));
    var localReader = new M3MaintenanceStatusReader(
        control(state(localOwner, 11, NOW + 10_000, 41)), alarmReader(List.of()),
        scope -> CompletableFuture.completedFuture(HBaseTableGroupSizeReader.Sizes.available(0, 0)),
        localConfiguration);

    Rpc.StatusResponse localResponse = read(localReader);

    assertEquals(clusterId, localResponse.getHeader().getClusterId());
    assertEquals(localMemberId, localResponse.getHeader().getMemberId());
    assertEquals(localMemberId, localResponse.getLeader());

    long remoteMemberId = Long.MIN_VALUE + 303;
    String remoteOwner = OwnerIncarnation.newId("high-bit-remote-peer");
    var remoteConfiguration = new M3MaintenanceStatusReader.Configuration(
        TABLE_GROUP, clusterId, MEMBER_ID, "0.1.0-test", 4, new RequestMetrics(), CLOCK,
        () -> Optional.of(new CommitOwnerService.OwnerToken(OwnerIncarnation.newId("local-peer"), 3)),
        (owner, scope) -> CompletableFuture.completedFuture(OptionalLong.of(remoteMemberId)));
    var remoteReader = new M3MaintenanceStatusReader(
        control(state(remoteOwner, 12, NOW + 10_000, 42)), alarmReader(List.of()),
        scope -> CompletableFuture.completedFuture(HBaseTableGroupSizeReader.Sizes.available(0, 0)),
        remoteConfiguration);

    Rpc.StatusResponse remoteResponse = read(remoteReader);

    assertEquals(remoteMemberId, remoteResponse.getLeader());
    assertFalse(remoteResponse.getErrorsList().contains(
        "current commit owner member mapping unavailable"));
  }

  @Test
  void unavailableOwnerAlarmAndSizeDataAreProjectedWithoutInventingHealthyValues() {
    var metrics = new RequestMetrics();
    var resolverCalls = new AtomicInteger();
    var reader = reader(CommitState.initial(FINGERPRINT, 23), failingAlarmReader(),
        CompletableFuture.<HBaseTableGroupSizeReader.Sizes>failedFuture(
            new IllegalStateException("metrics endpoint unavailable")), metrics,
        Optional.empty(), (instance, scope) -> {
          resolverCalls.incrementAndGet();
          return CompletableFuture.completedFuture(OptionalLong.of(2));
        }, "");

    Rpc.StatusResponse response = read(reader);

    assertEquals(0, response.getLeader());
    assertEquals(0, response.getDbSize());
    assertEquals(0, response.getDbSizeInUse());
    assertTrue(response.getErrorsList().contains("current commit owner unavailable"));
    assertTrue(response.getErrorsList().contains("maintenance alarm catalog unavailable"));
    assertTrue(response.getErrorsList().contains("table-group size metrics unavailable"));
    assertTrue(response.getErrorsList().contains("application build version unavailable"));
    assertEquals(0, resolverCalls.get());
    assertEquals(Optional.of(new RequestMetrics.TableGroupSizeSnapshot(
        TABLE_GROUP, 4, NOW, false, 0, 0)), metrics.tableGroupSizeSample());
  }

  @Test
  void expiredOwnerIsReportedUnavailableWithoutLookingUpAStaleMember() {
    String instance = OwnerIncarnation.newId("expired-peer");
    var resolverCalls = new AtomicInteger();
    var reader = reader(state(instance, 5, NOW, 29), alarmReader(List.of()),
        HBaseTableGroupSizeReader.Sizes.available(0, 0), new RequestMetrics(),
        Optional.of(new CommitOwnerService.OwnerToken(instance, 5)),
        (owner, scope) -> {
          resolverCalls.incrementAndGet();
          return CompletableFuture.completedFuture(OptionalLong.of(77));
        }, "0.1.0-test");

    Rpc.StatusResponse response = read(reader);

    assertEquals(0, response.getLeader());
    assertTrue(response.getErrorsList().contains("current commit owner unavailable"));
    assertEquals(0, resolverCalls.get());
  }

  @Test
  void requestTimeoutIsNotConvertedIntoAnUnavailableMetricSample() {
    var metrics = new RequestMetrics();
    var reader = reader(CommitState.initial(FINGERPRINT, 31), alarmReader(List.of()),
        CompletableFuture.<HBaseTableGroupSizeReader.Sizes>failedFuture(
            new TimeoutException("status deadline")), metrics,
        Optional.empty(), (owner, scope) -> CompletableFuture.completedFuture(OptionalLong.empty()),
        "0.1.0-test");

    try (RequestScope scope = RequestScope.withoutDeadline()) {
      CompletionException failure = org.junit.jupiter.api.Assertions.assertThrows(
          CompletionException.class, () -> reader.read(scope).join());
      assertInstanceOf(TimeoutException.class, failure.getCause());
    }
    assertTrue(metrics.tableGroupSizeSample().isEmpty());
  }

  private static Rpc.StatusResponse read(M3MaintenanceStatusReader reader) {
    try (RequestScope scope = RequestScope.withoutDeadline()) {
      return reader.read(scope).join();
    }
  }

  private static M3MaintenanceStatusReader reader(CommitState state,
      MaintenanceAlarmReader alarmReader,
      HBaseTableGroupSizeReader.Sizes sizes, RequestMetrics metrics,
      Optional<CommitOwnerService.OwnerToken> localOwner,
      M3MaintenanceStatusReader.OwnerMemberIdResolver resolver, String version) {
    return reader(state, alarmReader, CompletableFuture.completedFuture(sizes), metrics,
        localOwner, resolver, version);
  }

  private static M3MaintenanceStatusReader reader(CommitState state,
      MaintenanceAlarmReader alarmReader,
      CompletableFuture<HBaseTableGroupSizeReader.Sizes> sizes, RequestMetrics metrics,
      Optional<CommitOwnerService.OwnerToken> localOwner,
      M3MaintenanceStatusReader.OwnerMemberIdResolver resolver, String version) {
    var configuration = new M3MaintenanceStatusReader.Configuration(
        TABLE_GROUP, CLUSTER_ID, MEMBER_ID, version, 4, metrics, CLOCK,
        () -> localOwner, resolver);
    return new M3MaintenanceStatusReader(control(state), alarmReader,
        scope -> sizes, configuration);
  }

  private static CommitControlStore control(CommitState state) {
    return new CommitControlStore() {
      @Override
      public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
        return CompletableFuture.completedFuture(Optional.of(
            new ControlSnapshot(state, new byte[] {1})));
      }

      @Override
      public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState,
          RequestScope scope) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
      }

      @Override
      public CompletableFuture<Boolean> compareAndSet(ControlSnapshot observed,
          CommitState replacement, RequestScope scope) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
      }
    };
  }

  private static MaintenanceAlarmReader alarmReader(List<MaintenanceAlarm> alarms) {
    return new MaintenanceAlarmReader() {
      @Override
      public CompletableFuture<Optional<MaintenanceAlarm>> read(
          MaintenanceAlarm.Type type, RequestScope scope) {
        return CompletableFuture.completedFuture(alarms.stream()
            .filter(alarm -> alarm.type() == type).findFirst());
      }

      @Override
      public CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope scope) {
        return CompletableFuture.completedFuture(alarms);
      }
    };
  }

  private static MaintenanceAlarmReader failingAlarmReader() {
    return new MaintenanceAlarmReader() {
      @Override
      public CompletableFuture<Optional<MaintenanceAlarm>> read(
          MaintenanceAlarm.Type type, RequestScope scope) {
        return CompletableFuture.failedFuture(new IllegalStateException("alarm read failed"));
      }

      @Override
      public CompletableFuture<List<MaintenanceAlarm>> readAll(RequestScope scope) {
        return CompletableFuture.failedFuture(new IllegalStateException("alarm read failed"));
      }
    };
  }

  private static CommitState state(String owner, long epoch, long leaseDeadline, long revision) {
    return CommitState.restore(FINGERPRINT, Optional.of(owner), epoch, leaseDeadline,
        1, 0, revision, 0, revision, Optional.empty(), 0);
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type) {
    return new MaintenanceAlarm(type, "test-status", ByteKey.copyOf(new byte[32]), NOW);
  }
}
