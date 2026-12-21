package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.bytes.KeyRange;
import io.etcdhbase.core.commit.HistoryGcCheckpointStore;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationResultResolver;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.ResultDirectory;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.ManifestCatalog;
import io.etcdhbase.core.commit.ReadViewService;
import io.etcdhbase.core.commit.ResultCatalog;
import io.etcdhbase.core.commit.ResultIdentity;
import io.etcdhbase.core.commit.ResultPage;
import io.etcdhbase.core.commit.ResultPreparation;
import io.etcdhbase.core.commit.ResultRepository;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.scan.ScanScheduler;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.hbase.codec.RevisionTimestamp;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.HBaseCommitDecisionRepository;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseInvocationRepository;
import io.etcdhbase.hbase.storage.HBaseManifestRepository;
import io.etcdhbase.hbase.storage.HBaseResultRepository;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.commit.OwnerForwardingRuntime;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.nio.file.Files;
import org.apache.hadoop.conf.Configuration;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Scan;

/** Shared real-HBase scenarios; each invocation owns and drains its complete fixture. */
final class J52PhysicalCompactScenario {
  private static final int CLIENT_DEADLINE_SECONDS = 180;
  private static final int PHYSICAL_COMPACT_DEADLINE_SECONDS = 600;
  private static final SnapshotPinConfiguration PINS =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));
  private static final RuntimeConfiguration.ResourceBudgets RESOURCES =
      new RuntimeConfiguration.ResourceBudgets(65_536, 8, 300_000, 4 << 20, 4 << 20, 8, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS);
  private static final ByteString KEY = ByteString.copyFromUtf8("physical-key");
  private final Path artifacts;

  J52PhysicalCompactScenario(Path artifacts) {
    this.artifacts = artifacts;
  }

  void pinnedGoClientVerifiesCompactRangeAndWatchOnBothLayouts() throws Exception {
    Path root = WireProcesses.repositoryRoot();
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      assertAll("Go Compact, Range and Watch boundaries in both layouts",
          () -> verifyGoCompactLayout(root, cluster, "history-table.json"),
          () -> verifyGoCompactLayout(root, cluster, "native-cell-versions.json"));
    }
  }

  private void verifyGoCompactLayout(Path root, TemporaryHBaseClusterProcess cluster, String layout)
      throws Exception {
    try (var fixture = Fixture.open(cluster, layout);
        var server = Bootstrap.startConfigured(new RuntimeConfiguration.Listener(
            "j52-go", "127.0.0.1", 0, fixture.plan.source().tableGroupId()), RESOURCES,
            fixture.runtime.kvService(), fixture.runtime.leaseService(), fixture.runtime.watchService(),
            new io.etcdhbase.server.observability.RequestMetrics())) {
      try {
        runGoCompactScenario(root, server.boundListener().port(), layout);
      } catch (Exception | AssertionError failure) {
        fixture.recordCompletionProgress(failure);
        throw failure;
      }
    }
  }

  private void runGoCompactScenario(Path root, int port, String layout) throws Exception {
    Path log = artifacts.resolve(layout + "-compact-go.log");
    var builder = new ProcessBuilder(root.resolve("scripts/dev/go-m0.sh").toString(), "test", "-v",
        "-tags=m5compactintegration", "-count=1", "-run", "^TestM5CompactJavaInterop$", "./internal/scenario")
        .directory(root.toFile());
    builder.environment().put("ETCD_HBASE_J52_JAVA_ENDPOINT", "127.0.0.1:" + port);
    WireProcesses.run(builder, log, Duration.ofMinutes(7));
    String output = Files.readString(log);
    assertTrue(output.contains("--- PASS: TestM5CompactJavaInterop"),
        "Go interop must execute for " + layout + "; output:\n" + output);
    assertFalse(output.contains("--- SKIP:"), "Go interop must not skip for " + layout);
    for (int revision : List.of(3, 4, 5, 0, -1)) {
      assertTrue(output.contains("--- PASS: TestM5CompactJavaInterop/watch/" + revision),
          "missing Watch boundary " + revision + " for " + layout + "; output:\n" + output);
    }
  }

  void kvOnlyRuntimeCannotReportFullPhysicalCompletion() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        var backend = cluster.clientConfiguration();
        var plan = Fixture.plan(layout,
            backend.getInt("hbase.zookeeper.property.clientPort", -1));
        try (var fixture = Fixture.open(backend, plan, true, "1", null, false)) {
          long target = fixture.put(KEY, "value");
          assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
              () -> fixture.client().compact(Rpc.CompactionRequest.newBuilder()
                  .setRevision(target).setPhysical(true).build())).getStatus().getCode());
          fixture.awaitCompletion(target, target - 1, false);
          assertCompacted(fixture, target);
        }
      }
    }
  }

  void eventProtectionKeepsPhysicalRpcWaitingAfterKvCompletionInBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        try (var fixture = Fixture.open(cluster, layout);
            var scope = RequestScope.withTimeout(Duration.ofMinutes(2))) {
          fixture.put(KEY, "old");
          var events = EventHistoryPinManager.openSelected(fixture.records, fixture.control, PINS,
              java.time.Clock.systemUTC(), scope).get(30, TimeUnit.SECONDS);
          var pin = events.register(new EventHistoryPinManager.Requirement(2, 1,
              ByteKey.copyOf(new byte[32]), java.util.Optional.empty(), java.util.Optional.empty()), scope).join();
          try {
            long target = fixture.put(KEY, "new");
            var olderWaiting = KVGrpc.newFutureStub(fixture.channel).withDeadlineAfter(90, TimeUnit.SECONDS)
                .compact(Rpc.CompactionRequest.newBuilder().setRevision(target).setPhysical(true).build());
            fixture.awaitCompletion(target, 0, false);
            assertFalse(olderWaiting.isDone(), "KV receipts cannot bypass an active event protection");
            var olderOperation = fixture.selectedOperation();

            long newerTarget = fixture.put(KEY, "newer");
            var newerWaiting = KVGrpc.newFutureStub(fixture.channel).withDeadlineAfter(90, TimeUnit.SECONDS)
                .compact(Rpc.CompactionRequest.newBuilder().setRevision(newerTarget).setPhysical(true).build());
            fixture.awaitCompletion(newerTarget, 0, false);
            var newerOperation = fixture.selectedOperation();
            assertNotEquals(olderOperation, newerOperation,
                "a newer Compact receives its own durable operation identity");
            assertEquals(newerTarget, fixture.selectedCompact(scope).revision());
            assertFalse(olderWaiting.isDone(), "an older RPC must not report success before system receipts drain");
            assertFalse(newerWaiting.isDone(), "a newer RPC remains protected until the event pin is released");
            assertTrue(olderWaiting.cancel(true), "cancellation detaches only the older RPC waiter");

            pin.close();
            pin.releaseCompletion().toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(newerTarget, awaitRpc(newerWaiting, fixture, 90).getHeader().getRevision());
            fixture.assertSystemCompletion();
            assertEquals(newerOperation, fixture.selectedOperation(),
                "late work for the cancelled older request cannot replace the newer control identity");
            assertEquals(newerTarget, fixture.control.read(scope).join().orElseThrow().state().compactRevision());
            System.out.printf("j52-event-pin layout=%s kvCompleteBeforeRelease=true newerOperationPreserved=true "
                + "allSystemReceipts=true%n", fixture.plan.primary().layout());
          } finally {
            pin.close();
            pin.releaseCompletion().toCompletableFuture().get(30, TimeUnit.SECONDS);
          }
        }
      }
    }
  }

  void resultQueryPinKeepsPhysicalRpcWaitingUntilItsPageAndAllSystemReceiptsDrainInBothLayouts()
      throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        try (var fixture = Fixture.open(cluster, layout)) {
          long target = fixture.put(KEY, "query-protected");
          try (var queryScope = RequestScope.withTimeout(Duration.ofMinutes(4));
              var query = new QueryFixture(fixture, queryScope)) {
            query.reading.get(30, TimeUnit.SECONDS);
            var queryTransaction = query.binding.transactionId();
            try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
              var boundary = fixture.pins.readBoundary(scope).get(30, TimeUnit.SECONDS);
              assertTrue(boundary.protections().stream().anyMatch(protection ->
                  protection.transactionId().filter(queryTransaction::equals).isPresent()),
                  "the result query must hold its exact durable transaction protection");
            }

            var waiting = KVGrpc.newFutureStub(fixture.channel)
                .withDeadlineAfter(PHYSICAL_COMPACT_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .compact(Rpc.CompactionRequest.newBuilder().setRevision(target).setPhysical(true).build());
            fixture.awaitCompletion(target, target - 1, false);
            assertFalse(waiting.isDone(),
                "KV history completion cannot bypass an active result-page protection");
            try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
              var results = new HBaseResultRepository(fixture.records);
              var identity = ResultIdentity.from(query.binding);
              var directory = results.readDirectory(identity, scope).get(30, TimeUnit.SECONDS).orElseThrow();
              assertEquals(1, directory.pages().size());
              assertTrue(results.readPage(identity, 0, scope).get(30, TimeUnit.SECONDS).isPresent(),
                  "the protected durable page remains strongly readable during physical collection");
            }

            query.gate.complete(null);
            try (var resolved = query.result.get(30, TimeUnit.SECONDS)) {
              assertEquals(target, resolved.revision());
              assertEquals(3, resolved.payload().buffer().remaining());
            }
            try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
              var boundary = fixture.pins.readBoundary(scope).get(30, TimeUnit.SECONDS);
              assertFalse(boundary.protections().stream().anyMatch(protection ->
                  protection.transactionId().filter(queryTransaction::equals).isPresent()),
                  "materializing and closing the query releases its persistent protection");
            }

            assertEquals(target, awaitRpc(waiting, fixture, 360).getHeader().getRevision());
            fixture.assertSystemCompletion();
            System.out.printf("j52-result-query layout=%s kvReceiptsBeforeRelease=true durablePageRetained=true "
                + "allSystemReceiptsAfterRelease=true%n", fixture.plan.primary().layout());
          }
        }
      }
    }
  }

  void zeroRevisionOnANonemptyTablePersistsCompletionWithoutBusinessScansInBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        for (boolean physical : List.of(false, true)) verifyZeroRevision(cluster, layout, physical);
      }
    }
  }

  private static void verifyZeroRevision(TemporaryHBaseClusterProcess cluster,
      String layout, boolean physical) throws Exception {
    var businessScans = new java.util.concurrent.atomic.AtomicInteger();
    var backend = cluster.clientConfiguration();
    var plan = Fixture.plan(layout,
        backend.getInt("hbase.zookeeper.property.clientPort", -1));
    try (var fixture = Fixture.open(backend, plan, true, "1", businessScans)) {
      fixture.put(KEY, "old");
      fixture.put(KEY, "new");
      var other = ByteString.copyFromUtf8("another-key");
      long revision = fixture.put(other, "retained");
      businessScans.set(0);
      assertEquals(revision, fixture.client().compact(Rpc.CompactionRequest.newBuilder()
          .setRevision(0).setPhysical(physical).build()).getHeader().getRevision());
      fixture.awaitCompletion(0, revision - 1, true);
      assertEquals(0, businessScans.get(), "zero revision has no business history to enumerate");
      assertEquals(ByteString.copyFromUtf8("new"), fixture.client().range(
          Rpc.RangeRequest.newBuilder().setKey(KEY).build()).getKvs(0).getValue());
      assertEquals(ByteString.copyFromUtf8("retained"), fixture.client().range(
          Rpc.RangeRequest.newBuilder().setKey(other).build()).getKvs(0).getValue());
      System.out.printf("j52-zero-rpc layout=%s physical=%s durable=true businessScans=0%n",
          plan.primary().layout(), physical);
      try {
        fixture.client().compact(Rpc.CompactionRequest.newBuilder()
            .setRevision(revision).setPhysical(true).build());
      } catch (StatusRuntimeException failure) {
        fixture.recordCompletionProgress(failure);
        throw failure;
      }
      assertTrue(businessScans.get() > 0, "the observer must see scans for a positive target");
    }
  }

  void physicalRpcWaitsForAnOldPinThenConfirmsEveryEligibleVersionInBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        try (var fixture = Fixture.open(cluster, layout)) { verifyPinnedRpc(fixture); }
      }
    }
  }

  private static void verifyPinnedRpc(Fixture fixture) throws Exception {
    try (var readerScope = RequestScope.withTimeout(Duration.ofMinutes(2))) {
      assertEquals(2, fixture.put(KEY, "version-2"));
      var oldRead = fixture.views.open(OptionalLong.of(2), ByteKey.copyOf(new byte[32]), readerScope)
          .get(30, TimeUnit.SECONDS);
      try {
        var history = populateHistory(fixture);
        var waiting = KVGrpc.newFutureStub(fixture.channel)
            .withDeadlineAfter(PHYSICAL_COMPACT_DEADLINE_SECONDS, TimeUnit.SECONDS)
            .compact(Rpc.CompactionRequest.newBuilder().setRevision(history.target()).setPhysical(true).build());
        fixture.awaitLowerCompletion(2);
        assertFalse(waiting.isDone(), "a completed sweep at pin revision 2 cannot complete the higher target");
        assertEquals(history.target() + 1, fixture.put(ByteString.copyFromUtf8("concurrent-key"), "still-writable"),
            "physical waiting must release the owner mutation lane");
        assertCompacted(fixture, history.target());
        assertFalse(waiting.isDone(), "duplicate ErrCompacted must not discard the original durable task");
        release(oldRead);
        assertEquals(history.target(),
            awaitRpc(waiting, fixture, PHYSICAL_COMPACT_DEADLINE_SECONDS + 30)
                .getHeader().getRevision());
        fixture.assertSystemCompletion();
        assertRetainedHistory(fixture, history);
        System.out.printf("j52-physical-rpc layout=%s oldPinBlocked=true ownerLaneFree=true "
            + "duplicateCompacted=true confirmedDeletes=72 realAdmin=true%n", fixture.plan.primary().layout());
      } finally { release(oldRead); }
    }
  }

  void standbyForwardsCompactOverMtlsAndKeepsWaitingAcrossOwnerTakeoverInBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure();
        var certificateA = TestTlsCertificate.create(artifacts, "compact-a");
        var certificateB = TestTlsCertificate.create(artifacts, "compact-b")) {
      var trusted = artifacts.resolve("compact-trusted.pem");
      Files.writeString(trusted, Files.readString(certificateA.certificate()) + "\n"
          + Files.readString(certificateB.certificate()));
      int portA = availablePort();
      int portB = availablePort();
      var peers = List.of(new M3RuntimeConfiguration.OwnerPeer("compact-a", "127.0.0.1", portA, "compact-a"),
          new M3RuntimeConfiguration.OwnerPeer("compact-b", "127.0.0.1", portB, "compact-b"));
      var replicaA = new Replica("compact-a", new M3RuntimeConfiguration.OwnerForwardingSettings("127.0.0.1",
          portA, certificateA.certificate().toString(), certificateA.privateKey().toString(), trusted.toString(), peers));
      var replicaB = new Replica("compact-b", new M3RuntimeConfiguration.OwnerForwardingSettings("127.0.0.1",
          portB, certificateB.certificate().toString(), certificateB.privateKey().toString(), trusted.toString(), peers));
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        var configuration = cluster.clientConfiguration();
        var plan = Fixture.plan(layout,
            configuration.getInt("hbase.zookeeper.property.clientPort", -1));
        try (var owner = Fixture.open(configuration, plan, true, "1", null, true, replicaA);
            var standby = Fixture.open(configuration, plan, false, "2", null, true, replicaB)) {
          verifyForwardingAndTakeover(owner, standby);
          System.out.printf("j52-compact-forwarding layout=%s mtls=true ingressMember=2 ownerLaneFree=true "
              + "cancelled=true takeover=true fullReceipts=true%n", plan.primary().layout());
        }
      }
    }
  }

  private static void verifyForwardingAndTakeover(Fixture owner, Fixture standby) throws Exception {
    long first = standby.put(KEY, "forwarded-old");
    var logical = standby.client().compact(Rpc.CompactionRequest.newBuilder().setRevision(first).build());
    assertEquals(2, logical.getHeader().getMemberId());
    assertEquals(first, logical.getHeader().getRevision());
    assertCompacted(standby, first);
    assertEquals(Status.Code.OUT_OF_RANGE, assertThrows(StatusRuntimeException.class,
        () -> standby.client().compact(Rpc.CompactionRequest.newBuilder().setRevision(Long.MAX_VALUE).build()))
            .getStatus().getCode());
    verifyForwardedPhysicalWait(owner, standby);
    verifyForwardedCancellationAndTakeover(owner, standby);
  }

  private static void verifyForwardedPhysicalWait(Fixture owner, Fixture standby) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(2))) {
      long oldRevision = standby.put(KEY, "pinned-old");
      var read = standby.views.open(OptionalLong.of(oldRevision), ByteKey.copyOf(new byte[32]), scope).join();
      try {
        long target = standby.put(KEY, "pinned-new");
        var waiting = KVGrpc.newFutureStub(standby.channel).withDeadlineAfter(90, TimeUnit.SECONDS)
            .compact(Rpc.CompactionRequest.newBuilder().setRevision(target).setPhysical(true).build());
        owner.awaitLowerCompletion(oldRevision);
        assertFalse(waiting.isDone());
        assertEquals(target + 1, standby.put(ByteString.copyFromUtf8("forwarded-concurrent"), "lane-free"));
        release(read);
        var response = awaitRpc(waiting, standby, 90);
        assertEquals(2, response.getHeader().getMemberId());
        assertEquals(target, response.getHeader().getRevision());
        standby.assertSystemCompletion();
      } finally { release(read); }
    }
  }

  private static void verifyForwardedCancellationAndTakeover(Fixture owner, Fixture standby) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      long oldRevision = standby.put(KEY, "takeover-old");
      var read = standby.views.open(OptionalLong.of(oldRevision), ByteKey.copyOf(new byte[32]), scope).join();
      try {
        long target = standby.put(KEY, "takeover-new");
        var cancelled = KVGrpc.newFutureStub(standby.channel).withDeadlineAfter(90, TimeUnit.SECONDS)
            .compact(Rpc.CompactionRequest.newBuilder().setRevision(target).setPhysical(true).build());
        owner.awaitLowerCompletion(oldRevision);
        var operation = standby.selectedOperation();
        long epoch = standby.keyCheckpoint().ownerEpoch();
        assertFalse(cancelled.isDone());
        assertTrue(cancelled.cancel(true));
        owner.stopRuntime();
        standby.awaitOwnerAfter(epoch);
        assertEquals(operation, standby.selectedOperation());
        assertCompacted(standby, target);
        release(read);
        standby.awaitFullCompletion(target);
        assertTrue(standby.keyCheckpoint().ownerEpoch() > epoch);
        long next = standby.put(KEY, "new-owner");
        var completed = KVGrpc.newBlockingStub(standby.channel).withDeadlineAfter(90, TimeUnit.SECONDS).compact(Rpc.CompactionRequest.newBuilder().setRevision(next)
            .setPhysical(true).build());
        assertEquals(2, completed.getHeader().getMemberId());
        standby.assertSystemCompletion();
      } finally { release(read); }
    }
  }

  private static int availablePort() throws Exception {
    try (var socket = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  private record Replica(String instance, M3RuntimeConfiguration.OwnerForwardingSettings forwarding) {}

  private static Rpc.CompactionResponse awaitRpc(
      com.google.common.util.concurrent.ListenableFuture<Rpc.CompactionResponse> waiting,
      Fixture fixture, int seconds) throws Exception {
    try { return waiting.get(seconds, TimeUnit.SECONDS); }
    catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
      fixture.recordCompletionProgress(failure);
      throw failure;
    }
  }

  private record HistoryTarget(long target, List<ByteString> keys, long baselineA, long baselineB) {}

  private static HistoryTarget populateHistory(Fixture fixture) {
    var inverse = invertedBucketKeys(fixture.plan);
    fixture.put(inverse.getFirst(), "old-a");
    long baselineA = fixture.put(inverse.getFirst(), "new-a");
    fixture.put(inverse.getLast(), "old-b");
    long baselineB = fixture.put(inverse.getLast(), "new-b");
    return new HistoryTarget(writeRemainingVersions(fixture), inverse, baselineA, baselineB);
  }

  private static long writeRemainingVersions(Fixture fixture) {
    long target = 2;
    for (int version = 3; version <= 72; version++) target = fixture.put(KEY, "version-" + version);
    return target;
  }

  private static void assertRetainedHistory(Fixture fixture, HistoryTarget history) throws Exception {
    fixture.assertExactRetainedBaseline(KEY, history.target(), 71);
    fixture.assertExactRetainedBaseline(history.keys().getFirst(), history.baselineA(), 2);
    fixture.assertExactRetainedBaseline(history.keys().getLast(), history.baselineB(), 2);
    assertEquals(ByteString.copyFromUtf8("version-72"), fixture.client().range(
        Rpc.RangeRequest.newBuilder().setKey(KEY).build()).getKvs(0).getValue());
    assertEquals(ByteString.copyFromUtf8("still-writable"), fixture.client().range(
        Rpc.RangeRequest.newBuilder().setKey(ByteString.copyFromUtf8("concurrent-key")).build())
        .getKvs(0).getValue());
  }

  void cancelledPhysicalRpcResumesAfterOwnerProcessDeathAndLogicalOnlyRegistration() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
        try (var fixture = Fixture.open(cluster, layout)) { verifyProcessRestart(fixture, cluster, layout); }
      }
    }
  }

  private void verifyProcessRestart(Fixture fixture, TemporaryHBaseClusterProcess cluster,
      String layout) throws Exception {
    try (var readerScope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      fixture.put(KEY, "version-2");
      var oldRead = fixture.views.open(OptionalLong.of(2), ByteKey.copyOf(new byte[32]), readerScope)
          .get(30, TimeUnit.SECONDS);
      try {
        long target = writeRemainingVersions(fixture);
        fixture.stopRuntime();
        M3TableGroupRuntimeIT.waitForLeaseExpiry(fixture.plan, fixture.provider, fixture.identity);
        var run = Files.createDirectory(artifacts.resolve(layout));
        var configuration = run.resolve("hbase-site.xml");
        try (var output = Files.newOutputStream(configuration)) { cluster.clientConfiguration().writeXml(output); }
        var selected = selectCancelAndKill(fixture, cluster.clientConfiguration(), layout, configuration, run, target);
        M3TableGroupRuntimeIT.waitForLeaseExpiry(fixture.plan, fixture.provider, fixture.identity);
        try (var second = Child.start(fixture, cluster.clientConfiguration(), layout, configuration, run, "3")) {
          fixture.connect(second.port);
          assertCompacted(fixture, target);
          assertEquals(selected.operation(), fixture.selectedOperation());
          release(oldRead);
          fixture.awaitFullCompletion(target);
          assertTrue(fixture.keyCheckpoint().ownerEpoch() > selected.ownerEpoch());
          fixture.assertExactRetainedBaseline(KEY, target, 71);
          verifyLogicalOnlyResume(fixture);
          System.out.printf("j52-physical-restart layout=%s cancelled=true processKilled=true "
              + "newOwner=true originalOperation=true logicalOnlyResumed=true%n", fixture.plan.primary().layout());
        }
      } finally { release(oldRead); }
    }
  }

  private record SelectedTask(io.etcdhbase.core.commit.InvocationId operation, long ownerEpoch) {}

  private static SelectedTask selectCancelAndKill(Fixture fixture, Configuration backend, String layout,
      Path configuration, Path run, long target) throws Exception {
    try (var first = Child.start(fixture, backend, layout, configuration, run, "2")) {
      fixture.connect(first.port);
      var waiting = KVGrpc.newFutureStub(fixture.channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .compact(Rpc.CompactionRequest.newBuilder().setRevision(target).setPhysical(true).build());
      fixture.awaitLowerCompletion(2);
      assertFalse(waiting.isDone());
      var selected = new SelectedTask(fixture.selectedOperation(), fixture.keyCheckpoint().ownerEpoch());
      assertTrue(waiting.cancel(true));
      first.kill();
      return selected;
    }
  }

  private static void verifyLogicalOnlyResume(Fixture fixture) throws Exception {
    long next = fixture.put(KEY, "logical-only");
    assertEquals(next, fixture.client().compact(Rpc.CompactionRequest.newBuilder()
        .setRevision(next).setPhysical(false).build()).getHeader().getRevision());
    fixture.awaitFullCompletion(next);
    fixture.assertExactRetainedBaseline(KEY, next, 72);
  }

  private static void assertCompacted(Fixture fixture, long revision) {
    var duplicate = assertThrows(StatusRuntimeException.class, () -> fixture.client().compact(
        Rpc.CompactionRequest.newBuilder().setRevision(revision).setPhysical(true).build()));
    assertEquals(Status.Code.OUT_OF_RANGE, duplicate.getStatus().getCode());
  }

  private static void release(io.etcdhbase.core.commit.PinnedReadView view) throws Exception {
    view.close();
    view.termination().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  private static List<ByteString> invertedBucketKeys(M3TableGroupPlan plan) {
    var candidates = java.util.stream.IntStream.range(1, 256)
        .mapToObj(value -> ByteKey.copyOf(new byte[] {(byte) value})).toList();
    int lastBucket = plan.primary().codec().saltProfile().bucketCount() - 1;
    var first = candidates.stream().filter(key -> plan.primary().codec().bucket(key) == 0)
        .reduce((left, right) -> right).orElseThrow();
    var last = candidates.stream().filter(key -> plan.primary().codec().bucket(key) == lastBucket)
        .findFirst().orElseThrow();
    assertTrue(first.compareTo(last) > 0);
    return List.of(ByteString.copyFrom(first.bytes()), ByteString.copyFrom(last.bytes()));
  }

  private static final class Child implements AutoCloseable {
    private final Process process;
    private final Path log;
    private int port;
    private boolean killed;

    private Child(Process process, Path log) { this.process = process; this.log = log; }

    static Child start(Fixture fixture, Configuration backend, String layout, Path configuration,
        Path run, String member) throws Exception {
      Path ready = run.resolve("ready-" + member);
      Path log = run.resolve("runtime-" + member + ".log");
      Path hosts = run.resolve("hosts");
      Files.writeString(hosts, "127.0.0.1 localhost\n::1 localhost\n");
      var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
          "-Djdk.net.hosts.file=" + hosts.toAbsolutePath(),
          "-Djava.security.krb5.conf=" + backend.get("etcdhbase.test.security.krb5"),
          "-cp", System.getProperty("java.class.path"), J52PhysicalRuntimeProcess.class.getName(),
          configuration.toString(), layout,
          Integer.toString(backend.getInt("hbase.zookeeper.property.clientPort", -1)),
          fixture.plan.primary().table().getNamespaceAsString(), member, ready.toString())
          .redirectErrorStream(true).redirectOutput(log.toFile()).start();
      var child = new Child(process, log);
      try {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.isRegularFile(ready)) {
          assertTrue(process.isAlive(), "runtime process exited before readiness; log: " + log);
          assertTrue(System.nanoTime() < deadline, "runtime readiness timed out; log: " + log);
          Thread.sleep(20);
        }
        child.port = Integer.parseInt(Files.readString(ready));
        return child;
      } catch (Exception | Error failure) {
        process.destroyForcibly();
        if (!process.waitFor(10, TimeUnit.SECONDS)) failure.addSuppressed(new IllegalStateException("runtime did not stop"));
        throw failure;
      }
    }

    void kill() throws Exception {
      assertTrue(process.isAlive());
      killed = true;
      process.destroyForcibly();
      assertTrue(process.waitFor(10, TimeUnit.SECONDS));
      assertNotEquals(0, process.exitValue());
    }

    @Override public void close() throws Exception {
      try {
        if (process.isAlive()) {
          process.getOutputStream().write('\n');
          process.getOutputStream().flush();
          process.getOutputStream().close();
          assertTrue(process.waitFor(40, TimeUnit.SECONDS), "runtime did not drain; log: " + log);
        }
        if (!killed) assertEquals(0, process.exitValue(), "runtime failed; log: " + log);
      } finally {
        if (process.isAlive()) {
          process.destroyForcibly();
          assertTrue(process.waitFor(10, TimeUnit.SECONDS));
        }
      }
    }
  }

  static final class Fixture implements AutoCloseable {
    private final M3TableGroupPlan plan;
    private final HBaseBackendIdentityProvider provider;
    private final BudgetManager budgets;
    private final ScanScheduler scans;
    private io.etcdhbase.hbase.api.HBaseConnectionFactory runtimeConnections;
    private AuthorizedBackendIdentity identity;
    private AsyncConnection connection;
    private HistoryGcCheckpointStore checkpoints;
    private HBaseSystemRecordStore records;
    private ReadViewService views;
    private SnapshotPinManager pins;
    private HBaseCommitControlStore control;
    private M3TableGroupRuntime runtime;
    private OwnerForwardingRuntime forwarding;
    private Bootstrap server;
    private ManagedChannel channel;

    private Fixture(M3TableGroupPlan plan, HBaseBackendIdentityProvider provider) {
      this.plan = plan;
      this.provider = provider;
      runtimeConnections = provider;
      var limits = new BudgetManager.Limits(16, 16, 32, 16, 32, 8L << 20, 1L << 30);
      var reserve = io.etcdhbase.server.commit.LeaseBudgetProfile.perGroupCapacity(1_572_864);
      budgets = new BudgetManager(limits, Map.of(plan.source().tableGroupId(), limits), limits,
          reserve, Map.of(plan.source().tableGroupId(), reserve));
      scans = new ScanScheduler(budgets, Duration.ofSeconds(30));
    }

    static Fixture open(TemporaryHBaseClusterProcess cluster, String layout) throws Exception {
      var configuration = cluster.clientConfiguration();
      var plan = plan(layout, configuration.getInt("hbase.zookeeper.property.clientPort", -1));
      return open(configuration, plan, true, "1");
    }

    private static M3TableGroupPlan plan(String layout, int port) throws Exception {
      return plan(layout, port, "m3_runtime_" + java.util.UUID.randomUUID().toString().replace("-", ""));
    }

    private static M3TableGroupPlan plan(String layout, int port, String namespace) throws Exception {
      // The physical compaction scenarios retain more than 64 native versions before collection.
      return M3TableGroupRuntimeIT.planWithNativeVersions(layout, port, namespace, 2, 128);
    }

    static Fixture openExisting(Configuration configuration, String layout, int port,
        String namespace, String member) throws Exception {
      return open(configuration, plan(layout, port, namespace), false, member);
    }

    private static Fixture open(Configuration configuration, M3TableGroupPlan plan,
        boolean fresh, String member) throws Exception {
      return open(configuration, plan, fresh, member, null);
    }

    private static Fixture open(Configuration configuration, M3TableGroupPlan plan,
        boolean fresh, String member, java.util.concurrent.atomic.AtomicInteger businessScans) throws Exception {
      return open(configuration, plan, fresh, member, businessScans, true);
    }

    private static Fixture open(Configuration configuration, M3TableGroupPlan plan,
        boolean fresh, String member, java.util.concurrent.atomic.AtomicInteger businessScans,
        boolean fullRuntime) throws Exception {
      return open(configuration, plan, fresh, member, businessScans, fullRuntime, null);
    }

    private static Fixture open(Configuration configuration, M3TableGroupPlan plan,
        boolean fresh, String member, java.util.concurrent.atomic.AtomicInteger businessScans,
        boolean fullRuntime, Replica replica) throws Exception {
      var authentication = new AuthenticationScope(plan.source().tableGroupId(), plan.source().hbaseProfile().id());
      var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(), authentication,
          configuration, HBaseAuthenticators.kerberosPassword(),
          (backend, ignored) -> backend.getAdmin().listNamespaces().thenApply(names -> null),
          1, 1, Duration.ofSeconds(30));
      var fixture = new Fixture(plan, provider);
      try {
        String principal = "admin@" + configuration.get("etcdhbase.test.security.realm");
        var keytab = Path.of(configuration.get("etcdhbase.test.security.admin.keytab"));
        fixture.identity = provider.activateTrusted(() -> KerberosUserContext.fromKeytab(principal, keytab))
            .toCompletableFuture().get(30, TimeUnit.SECONDS);
        if (fresh) fixture.initialize();
        else fixture.bind();
        if (businessScans != null) fixture.observeBusinessScans(businessScans);
        fixture.start(member, fullRuntime, replica);
        return fixture;
      } catch (Exception | Error failure) {
        try { fixture.close(); } catch (Exception | Error cleanup) { failure.addSuppressed(cleanup); }
        throw failure;
      }
    }

    /** Transparent counters delegate every operation, including real ADMIN checks, to HBase. */
    private void observeBusinessScans(java.util.concurrent.atomic.AtomicInteger businessScans) {
      runtimeConnections = new io.etcdhbase.hbase.api.HBaseConnectionFactory() {
        @Override public java.util.concurrent.CompletionStage<AsyncConnection> connectionFor(
            AuthorizedBackendIdentity requested) {
          return provider.connectionFor(requested).thenApply(actual -> {
            return org.mockito.Mockito.mock(AsyncConnection.class, invocation -> {
              Object result = org.mockito.AdditionalAnswers.delegatesTo(actual).answer(invocation);
              String method = invocation.getMethod().getName();
              if ((method.equals("getTableBuilder") || method.equals("getTable"))
                  && plan.primary().table().equals(invocation.getArgument(0))) {
                return method.equals("getTableBuilder") ? observedBuilder(result, businessScans)
                    : observedTable(result, businessScans);
              }
              return result;
            });
          });
        }
        @Override public void close() { /* The real provider retains connection ownership. */ }
      };
    }

    private static Object observedBuilder(Object actual, java.util.concurrent.atomic.AtomicInteger scans) {
      return org.mockito.Mockito.mock(org.apache.hadoop.hbase.client.AsyncTableBuilder.class, invocation -> {
        Object result = org.mockito.AdditionalAnswers.delegatesTo(actual).answer(invocation);
        if (invocation.getMethod().getName().equals("build")) return observedTable(result, scans);
        return result == actual ? invocation.getMock() : result;
      });
    }

    private static Object observedTable(Object actual, java.util.concurrent.atomic.AtomicInteger scans) {
      return org.mockito.Mockito.mock(org.apache.hadoop.hbase.client.AsyncTable.class, invocation -> {
        if (invocation.getMethod().getName().startsWith("scan")) scans.incrementAndGet();
        return org.mockito.AdditionalAnswers.delegatesTo(actual).answer(invocation);
      });
    }

    private void initialize() throws Exception {
      M3TableGroupInitializer.initializeFresh(plan, "sha256:" + plan.source().fingerprint(), identity, provider, PINS);
      connection = provider.connectionFor(identity).toCompletableFuture().get(30, TimeUnit.SECONDS);
      var admin = connection.getAdmin();
      var system = admin.getDescriptor(plan.system().table()).get(30, TimeUnit.SECONDS);
      admin.modifyTable(plan.system().withGcFencingCapability(
          plan.system().withCompactionCapability(system))).get(30, TimeUnit.SECONDS);
      bind();
    }

    private void bind() throws Exception {
      connection = provider.connectionFor(identity).toCompletableFuture().get(30, TimeUnit.SECONDS);
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        records = HBaseSystemRecordStore.open(provider, identity, plan.system(), scope).get(30, TimeUnit.SECONDS);
        control = HBaseCommitControlStore.open(provider, identity, plan.system(), scope).get(30, TimeUnit.SECONDS);
        pins = SnapshotPinManager.open(records, PINS, scope).get(30, TimeUnit.SECONDS);
        checkpoints = new HistoryGcCheckpointStore(records, plan.source().tableGroupId(),
            plan.system().profileFingerprint(), pins.registryIdentity(), plan.primary().codec().saltProfile().bucketCount(),
            plan.primary().codec()::bucket);
        views = new ReadViewService(control, new ManifestCatalog(new HBaseManifestRepository(records)), pins,
            plan.system().profileFingerprint());
      }
    }

    private void start(String member, boolean fullRuntime, Replica replica) throws Exception {
      var activation = fullRuntime ? activation(member) : M3TableGroupRuntimeIT.activation(member);
      if (replica != null) {
        activation = new M3RuntimeConfiguration(activation.memberId(), activation.ownerLeaseMs(), activation.heartbeatMs(),
            activation.startupTimeoutMs(), activation.shutdownTimeoutMs(), activation.memoryBytes(),
            activation.maxEtcdRequestBytes(), activation.pinShards(), activation.pinSlotsPerShard(), activation.pinLeaseMs(),
            activation.readCacheEnabled(), activation.m4LeaseApiEnabled(), activation.leaseMinTtlSeconds(),
            activation.leaseClockUncertaintyMs(), activation.leaseClockMaxDriftPpm(), activation.leaseMaximumBindings(),
            activation.leaseMaximumKeyBytes(), activation.leaseMaximumRevokeCostBytes(), replica.instance(),
            replica.forwarding(), activation.activationProfile(), activation.resultWindowRetentionMs());
        forwarding = new OwnerForwardingRuntime(replica.instance(), replica.forwarding(),
            OwnerForwardingRuntime.requestLimits(activation.memoryBytes(), activation.maxEtcdRequestBytes(), 8),
            30_000, activation.shutdownTimeoutMs());
      }
      try (var startup = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        runtime = M3TableGroupRuntime.open(plan, activation, RESOURCES,
            runtimeConnections, identity, budgets, scans, startup, forwarding);
      } catch (M3TableGroupRuntime.StartupException failure) {
        try { failure.cleanup().toCompletableFuture().get(30, TimeUnit.SECONDS); }
        catch (Exception cleanup) { failure.addSuppressed(cleanup); }
        throw failure;
      }
      if (forwarding != null) forwarding.start();
      bind();
      server = Bootstrap.startConfigured(new RuntimeConfiguration.Listener("j52-physical", "127.0.0.1", 0,
          plan.source().tableGroupId()), RESOURCES, runtime.kvService());
      connect(server.boundListener().port());
    }

    private static io.etcdhbase.server.config.M3RuntimeConfiguration activation(String member) throws Exception {
      var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
      var tree = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(
          Files.readAllBytes(Path.of("..", "config", "examples", "m4", "activation.json")));
      tree.put("member_id", member);
      // Keep the production gate, with an explicit shorter window for this bounded fixture.
      tree.put("result_window_retention_ms", 1_000);
      return new io.etcdhbase.server.config.M3RuntimeConfigurationLoader(
          io.etcdhbase.server.config.M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST)
          .load(new java.io.ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
    }

    int port() { return server.boundListener().port(); }

    private void connect(int port) throws Exception {
      if (channel != null) {
        channel.shutdownNow();
        assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
      }
      channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    }

    private io.etcdhbase.core.commit.InvocationId selectedOperation() throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        return control.read(scope).get(30, TimeUnit.SECONDS).orElseThrow().state().compactOperationId().orElseThrow();
      }
    }

    private io.etcdhbase.core.commit.HistoryGcCheckpoint keyCheckpoint() throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        return checkpoints.read(plan.primary().codec().bucket(ByteKey.copyOf(KEY.toByteArray())), scope)
            .get(30, TimeUnit.SECONDS).orElseThrow();
      }
    }

    private KVGrpc.KVBlockingStub client() {
      return KVGrpc.newBlockingStub(channel)
          .withDeadlineAfter(CLIENT_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    private long put(ByteString key, String value) {
      return client().put(Rpc.PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)).build())
          .getHeader().getRevision();
    }

    private void awaitLowerCompletion(long revision) throws Exception {
      awaitCompletion(revision, 0, true);
    }

    private void awaitFullCompletion(long revision) throws Exception {
      try {
        awaitCompletion(revision, revision - 1, false);
        awaitSystemCompletion();
      } catch (Exception | AssertionError failure) {
        recordCompletionProgress(failure);
        throw failure;
      }
    }

    private CompactionOperation selectedCompact(RequestScope scope) throws Exception {
      return CompactionOperation.decode(records.read(SystemRecordType.COMPACTION,
          ByteKey.copyOf(selectedOperation().bytes()), scope).get(30, TimeUnit.SECONDS).orElseThrow());
    }

    private void awaitSystemCompletion() throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(300))) {
        var target = selectedCompact(scope);
        var registries = physicalRegistries(scope);
        long delayMillis = 100;
        while (true) {
          assertFalse(scope.isDeadlineExceeded(), "checked physical operation summary did not complete");
          try {
            var summary = control.read(scope).join().orElseThrow().state().physicalCompactionSummary();
            if (summary.filter(value -> value.covers(target, registries,
                plan.primary().codec().saltProfile().bucketCount(), plan.system().saltProfile().bucketCount()))
                .isPresent()) return;
          } catch (java.util.concurrent.CompletionException failure) {
            if (!scope.isDeadlineExceeded()) throw failure;
            var timeout = new AssertionError("checked physical operation summary did not complete");
            timeout.initCause(failure);
            throw timeout;
          }
          Thread.sleep(delayMillis);
          delayMillis = Math.min(1000, delayMillis * 2);
        }
      }
    }

    private GcCheckpoint.RegistryBinding physicalRegistries(RequestScope scope) {
      var pins = SnapshotPinManager.openSealed(records, PINS, java.time.Clock.systemUTC(), scope).join();
      var events = EventHistoryPinManager.openSelected(records, control, PINS, java.time.Clock.systemUTC(), scope).join();
      return new GcCheckpoint.RegistryBinding(plan.system().profileFingerprint(), pins.registryIdentity(),
          events.registryIdentity(), events.namespace().orElseThrow());
    }

    private void recordCompletionProgress(Throwable failure) {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        var state = control.read(scope).join().orElseThrow().state();
        System.err.printf("j52-control epoch=%d published=%d finalized=%d compact=%d publication=%s%n",
            state.ownerEpoch(), state.publishedSequence(), state.finalizedSequence(),
            state.compactRevision(), state.publication().isPresent());
        System.err.printf("j52-summary progress=%s%n", state.physicalCompactionSummary()
            .map(summary -> "generation=" + summary.generation() + ":revision=" + summary.targetRevision()
                + ":sequence=" + summary.targetSequence() + ":historyBuckets=" + summary.historyBuckets()
                + ":systemBuckets=" + summary.systemBuckets()).orElse("missing"));
        J52GcDiagnostics.print(records, plan, scope);
      } catch (Exception diagnosticFailure) {
        failure.addSuppressed(diagnosticFailure);
      }
    }

    private void assertSystemCompletion() throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        var target = selectedCompact(scope);
        var system = new GcCheckpointStore(records);
        for (var domain : SystemRecordClosure.Domain.values()) {
          for (int bucket = 0; bucket < plan.system().saltProfile().bucketCount(); bucket++) {
            assertTrue(system.read(plan.source().tableGroupId(), domain, bucket, scope).join().orElseThrow()
                .completion().covers(target.revision(), target.baseSequence()), domain + " receipt must precede RPC success");
          }
        }
        var registries = physicalRegistries(scope);
        assertTrue(control.read(scope).join().orElseThrow().state().physicalCompactionSummary()
            .filter(summary -> summary.covers(target, registries,
                plan.primary().codec().saltProfile().bucketCount(), plan.system().saltProfile().bucketCount())).isPresent(),
            "checked operation summary must precede RPC success");
      }
    }

    private void awaitCompletion(long revision, long sequence, boolean exact) throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(20))) {
        int buckets = plan.primary().codec().saltProfile().bucketCount();
        for (int bucket = 0; bucket < buckets; bucket++) {
          while (true) {
            var checkpoint = checkpoints.read(bucket, scope).get(20, TimeUnit.SECONDS);
            if (checkpoint.filter(value -> value.completedGeneration() > 0
                && (exact ? value.completedRevision() == revision : value.completedRevision() >= revision)
                && value.completedSequence() >= sequence).isPresent()) break;
            assertFalse(scope.isDeadlineExceeded(), "background did not finish the conservative pin-bound sweep");
            Thread.sleep(20);
          }
        }
      }
    }

    private void assertExactRetainedBaseline(ByteString businessKey, long revision, int historyRows) throws Exception {
      var binding = plan.primary();
      var key = ByteKey.copyOf(businessKey.toByteArray());
      var table = connection.getTable(binding.table());
      if (binding.layout() == StorageTableBinding.Layout.NATIVE) {
        var row = table.get(new Get(binding.codec().encode(key, 1)).addFamily(binding.family()).readVersions(128))
            .get(30, TimeUnit.SECONDS);
        assertEquals(3, row.size(), "all obsolete m/v/f timestamps must be absent");
        for (var cell : row.rawCells()) assertEquals(RevisionTimestamp.timestamp(revision), cell.getTimestamp());
      } else {
        var range = binding.codec().physicalRange(binding.codec().bucket(key), KeyRange.point(key));
        var scan = new Scan().withStartRow(range.lowerInclusive().orElseThrow().bytes(), true)
            .withStopRow(range.upperExclusive().orElseThrow().bytes(), false).addFamily(binding.family());
        var rows = table.scanAll(scan).get(30, TimeUnit.SECONDS);
        assertEquals(historyRows, rows.size(), "all obsolete guards must remain while their m/v cells are absent");
        for (var row : rows) {
          long version = binding.codec().decode(row.getRow()).revision().orElseThrow();
          if (version == revision) {
            assertNotNull(row.getValue(binding.family(), new byte[] {'m'}));
            assertNotNull(row.getValue(binding.family(), new byte[] {'v'}));
          } else {
            assertTrue(version < revision);
            assertEquals(RowFenceMessages.State.RETIRED,
                RowFenceMessages.decode(row.getValue(binding.family(), new byte[] {'g'})).state());
            assertNull(row.getValue(binding.family(), new byte[] {'m'}));
            assertNull(row.getValue(binding.family(), new byte[] {'v'}));
          }
        }
      }
    }

    private void awaitOwnerAfter(long oldEpoch) throws Exception {
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        while (control.read(scope).join().orElseThrow().state().ownerEpoch() <= oldEpoch) {
          assertFalse(scope.isDeadlineExceeded(), "standby did not take over the owner lease");
          Thread.sleep(20);
        }
      }
    }

    private void stopRuntime() throws Exception {
      Exception failure = null;
      if (channel != null) {
        channel.shutdownNow();
        if (!channel.awaitTermination(10, TimeUnit.SECONDS)) failure = new IllegalStateException("RPC channel did not stop");
      }
      for (AutoCloseable resource : new AutoCloseable[] {server, runtime == null ? null : () -> {
        runtime.close();
        runtime.drained().get(30, TimeUnit.SECONDS);
      }, forwarding}) {
        if (resource == null) continue;
        try { resource.close(); }
        catch (Exception problem) { if (failure == null) failure = problem; else failure.addSuppressed(problem); }
      }
      if (failure != null) throw failure;
      channel = null;
      server = null;
      runtime = null;
      forwarding = null;
      assertEquals(0, budgets.snapshot().requests());
    }

    @Override public void close() throws Exception {
      Exception failure = null;
      try { stopRuntime(); } catch (Exception problem) { failure = problem; }
      for (AutoCloseable resource : new AutoCloseable[] {scans, provider}) {
        try { resource.close(); }
        catch (Exception problem) { if (failure == null) failure = problem; else failure.addSuppressed(problem); }
      }
      if (failure != null) throw failure;
    }
  }

  private static final class QueryFixture implements AutoCloseable {
    private final RequestScope scope;
    private final java.util.concurrent.CompletableFuture<Void> gate = new java.util.concurrent.CompletableFuture<>();
    private final java.util.concurrent.CompletableFuture<Void> reading = new java.util.concurrent.CompletableFuture<>();
    private final InvocationBinding binding;
    private final InvocationResultResolver resolver;
    private final BudgetManager.Account account;
    private final java.util.concurrent.CompletableFuture<InvocationResultResolver.ResolvedNoChanges> result;

    private QueryFixture(Fixture fixture, RequestScope scope) throws BackendFailure {
      this.scope = scope;
      try {
        var store = fixture.records;
        var invocations = new InvocationService(new HBaseInvocationRepository(store));
        var state = fixture.control.read(scope).join().orElseThrow().state();
        var proposed = InvocationBinding.begin(InvocationId.create(), ByteKey.copyOf(new byte[32]),
            ByteKey.copyOf(new byte[32]), TransactionId.create(), state.ownerEpoch(),
            state.publishedSequence(), state.publishedRevision());
        binding = invocations.bindOrJoin(proposed, scope).join();

        var identity = ResultIdentity.from(binding);
        var page = new ResultPage(identity, 0, new byte[] {1, 2, 3});
        var repository = new HBaseResultRepository(store);
        var reference = new ResultPreparation(repository).prepare(identity, List.of(page), scope).join();
        invocations.completeWithoutChanges(binding, reference, new ResultCatalog(repository),
            () -> java.util.concurrent.CompletableFuture.completedFuture(null), scope).join();

        resolver = new InvocationResultResolver(new HBaseInvocationRepository(store),
            new CommitOutcomeResolver(fixture.control, new HBaseCommitDecisionRepository(store)),
            new ManifestCatalog(new HBaseManifestRepository(store)),
            new ResultCatalog(delayedPages(repository, gate, reading)), fixture.pins);
        var limits = new BudgetManager.Limits(2, 0, 2, 1, 1, 0, 2_000_000);
        var budgets = new BudgetManager(limits, Map.of("j52-result-query", limits), limits);
        account = budgets.admit("j52-result-query", scope,
            new BudgetManager.Reservation(0, 1, 1_000_000, 100));
        result = resolver.resolveNoChanges(binding.invocationId(), binding.requestDigest(),
            binding.authorizationScopeDigest(), scope, account);
      } catch (BackendFailure | RuntimeException | Error failure) {
        gate.complete(null);
        throw failure;
      }
    }

    private static ResultRepository delayedPages(ResultRepository delegate,
        java.util.concurrent.CompletableFuture<Void> pageGate,
        java.util.concurrent.CompletableFuture<Void> pageReading) {
      return new ResultRepository() {
        @Override
        public java.util.concurrent.CompletableFuture<Optional<ResultDirectory>> readDirectory(
            ResultIdentity identity, RequestScope scope) {
          return delegate.readDirectory(identity, scope).thenApply(directory -> {
            pageReading.complete(null);
            return directory;
          });
        }

        @Override
        public java.util.concurrent.CompletableFuture<Optional<ResultPage>> readPage(
            ResultIdentity identity, int index, RequestScope scope) {
          return pageGate.thenCompose(ignored -> delegate.readPage(identity, index, scope));
        }

        @Override
        public java.util.concurrent.CompletableFuture<io.etcdhbase.core.commit.SystemRecordStore.CreateResult>
            createPage(ResultPage page, RequestScope scope) {
          return delegate.createPage(page, scope);
        }

        @Override
        public java.util.concurrent.CompletableFuture<io.etcdhbase.core.commit.SystemRecordStore.CreateResult>
            createDirectory(ResultDirectory directory, RequestScope scope) {
          return delegate.createDirectory(directory, scope);
        }
      };
    }

    @Override
    public void close() throws Exception {
      scope.close();
      gate.complete(null);
      scope.cleanupOutcomeCompletion().toCompletableFuture().get(20, TimeUnit.SECONDS);
    }
  }
}
