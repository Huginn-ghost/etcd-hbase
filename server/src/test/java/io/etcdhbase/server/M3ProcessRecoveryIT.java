package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import etcdserverpb.Rpc;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.bytes.KeyRange;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.ManifestPreparation;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.MutationOperationEnvelope;
import io.etcdhbase.core.commit.ReadViewRecordStore;
import io.etcdhbase.core.commit.ResultPreparation;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.commit.TxnReadSession;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.kv.PutCommand;
import io.etcdhbase.core.kv.CompareReadExecutor;
import io.etcdhbase.core.kv.ResultNode;
import io.etcdhbase.core.kv.TxnCommand;
import io.etcdhbase.core.kv.TxnEvaluator;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.scan.DirectRecordReader;
import io.etcdhbase.core.scan.ScanScheduler;
import io.etcdhbase.core.storage.ReadProjection;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.hbase.codec.ResultMessages;
import io.etcdhbase.hbase.storage.M3TestEnvironment;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.server.commit.PutCommitPreparation;
import io.etcdhbase.server.commit.TableGroupStores;
import io.etcdhbase.server.commit.TxnCommitPreparation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

/** Process death after the real control CAS, with HBase kept alive for a fresh recovery owner. */
class M3ProcessRecoveryIT {
  private static final Duration TIMEOUT = Duration.ofMinutes(2);
  private static final SnapshotPinConfiguration PIN_CONFIGURATION =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));

  @TempDir(cleanup = CleanupMode.ON_SUCCESS) Path temporaryDirectory;

  @Test
  void selectedPutIsRecoveredAfterPublisherProcessExits() throws Exception {
    for (StorageTableBinding.Layout layout : List.of(
        StorageTableBinding.Layout.HISTORY, StorageTableBinding.Layout.NATIVE)) {
      try (M3TestEnvironment fixture = M3TestEnvironment.start(layout)) {
        var priorValue = new byte[] {1, 0};
        try (var engine = new M3PutCommitIT.Engine(fixture, Duration.ofSeconds(15))) {
          assertEquals(2, engine.put(priorValue, true).result().revision());
        }
        assertRevokedReadCannotSeal(fixture);
        Prepared prepared = prepareNextPut(fixture);
        waitForOldOwnerExpiry(fixture);
        runPublisherAtSigtermStage(fixture, prepared.id(), layout, "selected");
        assertPendingPhysicalState(fixture, prepared, priorValue);
        waitForOldOwnerExpiry(fixture);
        recoverAndVerify(fixture, prepared, priorValue, layout);
      }
    }
  }

  @Test
  void selectedDeleteIsRecoveredAfterPublisherProcessExits() throws Exception {
    for (StorageTableBinding.Layout layout : List.of(
        StorageTableBinding.Layout.HISTORY, StorageTableBinding.Layout.NATIVE)) {
      try (M3TestEnvironment fixture = M3TestEnvironment.start(layout)) {
        var priorValue = new byte[] {1, 0};
        try (var engine = new M3PutCommitIT.Engine(fixture, Duration.ofSeconds(15))) {
          assertEquals(2, engine.put(priorValue, true).result().revision());
        }
        Prepared prepared = prepareNextDelete(fixture);
        waitForOldOwnerExpiry(fixture);
        runPublisherAtSigtermStage(fixture, prepared.id(), layout, "selected");
        assertPendingPhysicalState(fixture, prepared, priorValue);
        waitForOldOwnerExpiry(fixture);
        recoverDeleteAndVerify(fixture, prepared, priorValue, layout);
      }
    }
  }

  @Test
  void selectedPutSurvivesForcedExitAfterShutdownBudgetExpires() throws Exception {
    try (M3TestEnvironment fixture = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY)) {
      byte[] priorValue = new byte[] {1, 0};
      try (var engine = new M3PutCommitIT.Engine(fixture, Duration.ofSeconds(15))) {
        assertEquals(2, engine.put(priorValue, true).result().revision());
      }
      Prepared prepared = prepareNextPut(fixture);
      waitForOldOwnerExpiry(fixture);
      runPublisherAtStage(fixture, prepared.id(), StorageTableBinding.Layout.HISTORY, "selected", true);
      assertPendingPhysicalState(fixture, prepared, priorValue);
      waitForOldOwnerExpiry(fixture);
      recoverAndVerify(fixture, prepared, priorValue, StorageTableBinding.Layout.HISTORY);
    }
  }

  @Test
  void sigtermAtPreparedAndPostPublicationStages() throws Exception {
    try (M3TestEnvironment fixture = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY)) {
      byte[] priorValue = new byte[] {1, 0};
      try (var engine = new M3PutCommitIT.Engine(fixture, Duration.ofSeconds(15))) {
        assertEquals(2, engine.put(priorValue, true).result().revision());
      }
      Prepared prepared = prepareNextPut(fixture);
      waitForOldOwnerExpiry(fixture);

      runPublisherAtSigtermStage(fixture, prepared.id(), StorageTableBinding.Layout.HISTORY, "prepared");
      var budgets = budgets(fixture);
      RequestScope scope = RequestScope.withTimeout(TIMEOUT);
      try {
        var stores = openStores(fixture, scope);
        assertTrue(stores.control().read(scope).join().orElseThrow().state().publication().isEmpty(),
            "SIGTERM before selection must leave no publication decision");
      } finally {
        closeAndDrain(scope, budgets);
      }

      runPublisherAtSigtermStage(fixture, prepared.id(), StorageTableBinding.Layout.HISTORY,
          "post-publication");
      RequestScope outboundScope = RequestScope.withTimeout(TIMEOUT);
      try {
        var stores = openStores(fixture, outboundScope);
        var state = stores.control().read(outboundScope).join().orElseThrow().state();
        assertTrue(state.publication().isEmpty());
        assertEquals(3, state.publishedRevision());
        assertEquals(3, state.finalizedRevision());
        assertArrayEquals(new byte[] {9, (byte) 0xff},
            fixture.openPrimary(outboundScope).get(M3PutCommitIT.KEY, 3, ReadProjection.FULL)
                .join().orElseThrow().value().orElseThrow());
      } finally {
        closeAndDrain(outboundScope, budgets);
      }
    }
  }

  private static Prepared prepareNextDelete(M3TestEnvironment fixture) throws Exception {
    var budgets = budgets(fixture);
    RequestScope scope = RequestScope.withTimeout(TIMEOUT);
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30))) {
      var stores = openStores(fixture, scope);
      var state = stores.control().read(scope).join().orElseThrow().state();
      var request = Rpc.DeleteRangeRequest.newBuilder().setKey(ByteString.copyFrom(M3PutCommitIT.KEY.bytes()))
          .setPrevKv(true).build();
      InvocationId id = InvocationId.create();
      ByteKey digest = MutationForwardRequest.digest(fixture.system().tableGroupId(),
          MutationOperationEnvelope.deleteRange(request.toByteArray()));
      var invocations = new InvocationService(stores.invocations());
      var binding = invocations.bindOrJoin(InvocationBinding.begin(id, digest, M3PutCommitIT.AUTHORIZATION,
          TransactionId.create(), Math.addExact(state.ownerEpoch(), 1), state.publishedSequence(),
          state.publishedRevision()), scope).join();
      var account = budgets.admit(fixture.system().tableGroupId(), scope, reservation());
      int buckets = fixture.salt().profile().bucketCount();
      var session = TxnReadSession.open(stores.views(), List.of(), M3PutCommitIT.AUTHORIZATION,
          fixture.openPrimary(scope), stores.manifests(), fixture.primary().codec()::bucket, buckets, scope).join();
      var comparisons = new CompareReadExecutor(session, scans, account, scope,
          new CompareReadExecutor.Limits(buckets, 4096, 64, 5L << 20));
      var evaluator = new TxnEvaluator(session, comparisons, account, scope,
          new TxnEvaluator.Limits(5L << 20, 1L << 20, 8L << 20), fixture.primary().codec()::bucket,
          stores.records(), stores.manifestRepository());
      var command = new TxnCommand(List.of(), List.of(
          new TxnCommand.Delete(KeyRange.point(M3PutCommitIT.KEY), true)), List.of());
      var evaluated = evaluator.evaluate(command, Optional.of(binding)).join();
      var preparation = new TxnCommitPreparation(new ResultPreparation(stores.resultRepository()), stores.results(),
          new ManifestPreparation(stores.manifestRepository(),
              new ManifestPreparation.Limits(1, 4L << 20, 1, 8L << 20)), invocations, 8L << 20);
      var sealed = assertInstanceOf(TxnCommitPreparation.Sealed.class,
          preparation.prepare(evaluated, binding, scope, account).join());
      assertEquals(InvocationBinding.State.SEALED, sealed.invocation().state());
      return new Prepared(id, digest);
    } finally {
      closeAndDrain(scope, budgets);
    }
  }

  private void recoverDeleteAndVerify(M3TestEnvironment fixture, Prepared prepared,
      byte[] priorValue, StorageTableBinding.Layout layout)
      throws Exception {
    runRecoveryWithCandidatePackage(fixture, prepared, layout);
    var budgets = budgets(fixture);
    RequestScope scope = RequestScope.withTimeout(TIMEOUT);
    try {
      var stores = openStores(fixture, scope);
      var state = stores.control().read(scope).join().orElseThrow().state();
      var binding = stores.invocations().read(prepared.id(), scope).join().orElseThrow();
      assertEquals(Math.addExact(binding.preparedOwnerEpoch(), 1), state.ownerEpoch(),
          "the independent packaged process must take over at a higher owner epoch");
      assertFalse(state.publication().isPresent());
      var account = budgets.admit(fixture.system().tableGroupId(), scope, reservation());
      try (var result = stores.invocationResults().resolveTransaction(prepared.id(), prepared.digest(),
          M3PutCommitIT.AUTHORIZATION, scope, account).join()) {
        var root = assertInstanceOf(ResultNode.Txn.class, ResultMessages.decodeTree(result.payload().buffer()).root());
        var deleted = assertInstanceOf(ResultNode.Delete.class, root.responses().getFirst());
        assertEquals(3, root.header().revision());
        assertEquals(1, deleted.deleted());
        assertArrayEquals(priorValue, deleted.previous().getFirst().value().orElseThrow());
      }
      var physical = fixture.openPrimary(scope);
      var current = physical.get(M3PutCommitIT.KEY, 3, ReadProjection.FULL).join().orElseThrow();
      assertEquals(StorageMetadata.State.TOMBSTONE, current.metadata().state());
      assertArrayEquals(priorValue, physical.get(M3PutCommitIT.KEY, 2, ReadProjection.FULL)
          .join().orElseThrow().value().orElseThrow());
      state = stores.control().read(scope).join().orElseThrow().state();
      assertFalse(state.publication().isPresent());
      assertEquals(3, state.publishedRevision());
      assertEquals(3, state.finalizedRevision());
      assertEquals(2, state.finalizedSequence());
    } finally {
      closeAndDrain(scope, budgets);
    }
  }

  private static Prepared prepareNextPut(M3TestEnvironment fixture) throws Exception {
    var budgets = budgets(fixture);
    RequestScope scope = RequestScope.withTimeout(TIMEOUT);
    try {
      var stores = openStores(fixture, scope);
      var state = stores.control().read(scope).join().orElseThrow().state();
      assertTrue(state.publication().isEmpty());
      var request = Rpc.PutRequest.newBuilder().setKey(ByteString.copyFrom(M3PutCommitIT.KEY.bytes()))
          .setValue(ByteString.copyFrom(new byte[] {9, (byte) 0xff})).setPrevKv(true).build();
      InvocationId id = InvocationId.create();
      ByteKey digest = MutationForwardRequest.digest(
          fixture.system().tableGroupId(), ByteKey.copyOf(request.toByteArray()));
      InvocationBinding binding = InvocationBinding.begin(id, digest, M3PutCommitIT.AUTHORIZATION,
          TransactionId.create(), Math.addExact(state.ownerEpoch(), 1), state.publishedSequence(),
          state.publishedRevision());
      var invocations = new InvocationService(stores.invocations());
      binding = invocations.bindOrJoin(binding, scope).join();
      var preparation = new PutCommitPreparation(new ResultPreparation(stores.resultRepository()),
          stores.results(), new ManifestPreparation(stores.manifestRepository(),
              new ManifestPreparation.Limits(1, 4L << 20, 1, 8L << 20)), invocations);
      var account = budgets.admit(fixture.system().tableGroupId(), scope, reservation());
      var command = new PutCommand(M3PutCommitIT.KEY, request.getValue().toByteArray(),
          0, true, false, false);
      var view = openReadView(fixture, stores, scope);
      try (var point = new DirectRecordReader(view, account, 5L << 20)
          .readForPreparation(M3PutCommitIT.KEY, state.publishedRevision(), ReadProjection.FULL).join()) {
        var sealed = preparation.prepare(command, binding, point.record(), scope, account,
            view::finishRead).join();
        assertEquals(InvocationBinding.State.SEALED, sealed.invocation().state());
      }
      return new Prepared(id, digest);
    } finally {
      closeAndDrain(scope, budgets);
    }
  }

  private static void assertRevokedReadCannotSeal(M3TestEnvironment fixture) throws Exception {
    var budgets = budgets(fixture);
    RequestScope scope = RequestScope.withTimeout(TIMEOUT);
    try {
      var stores = openStores(fixture, scope);
      var state = stores.control().read(scope).join().orElseThrow().state();
      var account = budgets.admit(fixture.system().tableGroupId(), scope, reservation());
      var view = openReadView(fixture, stores, scope);
      var id = InvocationId.create();
      var transaction = TransactionId.create();
      var binding = InvocationBinding.begin(id, ByteKey.copyOf(new byte[32]),
          M3PutCommitIT.AUTHORIZATION, transaction, Math.addExact(state.ownerEpoch(), 1),
          state.publishedSequence(), state.publishedRevision());
      var invocations = new InvocationService(stores.invocations());
      binding = invocations.bindOrJoin(binding, scope).join();
      var preparation = new PutCommitPreparation(new ResultPreparation(stores.resultRepository()),
          stores.results(), new ManifestPreparation(stores.manifestRepository(),
              new ManifestPreparation.Limits(1, 4L << 20, 1, 8L << 20)), invocations);
      var futureClockPins = SnapshotPinManager.open(stores.records(), PIN_CONFIGURATION,
          Clock.offset(Clock.systemUTC(), Duration.ofMinutes(2)), scope).join();
      var command = new PutCommand(M3PutCommitIT.KEY, new byte[] {8}, 0, true, false, false);
      try (var point = new DirectRecordReader(view, account, 5L << 20)
          .readForPreparation(M3PutCommitIT.KEY, state.publishedRevision(), ReadProjection.FULL).join()) {
        InvocationBinding attempt = binding;
        var failure = assertThrows(CompletionException.class, () -> preparation.prepare(command,
            attempt, point.record(), scope, account, () -> futureClockPins.revokeExpiredPins(scope)
                .thenCompose(ignored -> view.finishRead())).join());
        assertEquals(BackendFailure.Category.CANCELLED,
            assertInstanceOf(BackendFailure.class, failure.getCause()).category());
      }
      assertEquals(InvocationBinding.State.PREPARING,
          stores.invocations().read(id, scope).join().orElseThrow().state());
      var rootIdentity = ManifestRoot.create(transaction, binding.preparedOwnerEpoch(),
          binding.baseSequence(), binding.baseRevision(), 0, 0, Optional.empty()).systemIdentity();
      assertTrue(stores.manifests().readRoot(rootIdentity, scope).join().isEmpty());
      assertEquals(state.publishedRevision(),
          stores.control().read(scope).join().orElseThrow().state().publishedRevision());
    } finally {
      closeAndDrain(scope, budgets);
    }
  }

  private static ReadViewRecordStore openReadView(M3TestEnvironment fixture, TableGroupStores stores,
      RequestScope scope) throws Exception {
    var pinned = stores.views().open(OptionalLong.empty(), M3PutCommitIT.AUTHORIZATION, scope).join();
    return new ReadViewRecordStore(pinned, fixture.openPrimary(scope), stores.manifests(),
        fixture.primary().codec()::bucket, fixture.salt().profile().bucketCount(), scope);
  }

  private void runPublisherAtSigtermStage(M3TestEnvironment fixture, InvocationId id,
      StorageTableBinding.Layout layout, String stage) throws Exception {
    runPublisherAtStage(fixture, id, layout, stage, false);
  }

  private void runPublisherAtStage(M3TestEnvironment fixture, InvocationId id,
      StorageTableBinding.Layout layout, String stage, boolean forceAfterBudget) throws Exception {
    Path run = Files.createDirectory(temporaryDirectory.resolve(
        layout.name().toLowerCase() + "-" + stage));
    Path configuration = run.resolve("hbase-site.xml");
    Path hosts = run.resolve("hosts");
    Path log = run.resolve("publisher.log");
    fixture.writeClientConfiguration(configuration);
    // The disposable cluster uses loopback; do not let ZooKeeper's hostname diagnostics depend on DNS.
    Files.writeString(hosts, "127.0.0.1 localhost\n::1 localhost\n");
    String classpath = candidatePackageClasspath();
    String current = fixture.current().map(value -> value.table().getNameAsString()).orElse("-");
    var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Djdk.net.hosts.file=" + hosts.toAbsolutePath(), "-cp", classpath,
        M3CrashWriterMain.class.getName(), configuration.toString(),
        fixture.system().tableGroupId(), fixture.system().table().getNameAsString(),
        fixture.saltProfileId(), layout.name(), fixture.primary().table().getNameAsString(), current)
        .redirectErrorStream(true).redirectOutput(log.toFile());
    builder.environment().put("M3_FIXTURE_INVOCATION", id.value().toString());
    builder.environment().put("M3_FIXTURE_SIGTERM_STAGE", stage);
    builder.environment().put("M3_FIXTURE_BLOCK_SHUTDOWN", Boolean.toString(forceAfterBudget));
    Process child = builder.start();
    try {
      assertTrue(child.pid() > 0 && child.pid() != ProcessHandle.current().pid());
      String marker = "m3-crash-fixture: waiting-for-sigterm stage=" + stage;
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
      while (System.nanoTime() < deadline) {
        if (Files.isRegularFile(log) && Files.readString(log).contains(marker)) break;
        if (!child.isAlive()) {
          throw new AssertionError("publisher exited before " + stage + " stage; log: " + log);
        }
        Thread.sleep(100);
      }
      assertTrue(Files.isRegularFile(log) && Files.readString(log).contains(marker),
          "publisher did not reach " + stage + " stage; log: " + log);
      child.destroy();
      if (forceAfterBudget) {
        assertFalse(child.waitFor(3, TimeUnit.SECONDS), "blocked shutdown must outlive its grace budget");
        assertTrue(Files.readString(log).contains("m3-crash-fixture: shutdown hook blocked"),
            "the shutdown hook must be active before forced termination");
        child.destroyForcibly();
        assertTrue(child.waitFor(10, TimeUnit.SECONDS), "publisher remained alive after forced termination");
        assertTrue(child.exitValue() != 0, "force-killed publisher must not report successful exit");
      } else if (!child.waitFor(10, TimeUnit.SECONDS)) {
        child.destroyForcibly();
        assertTrue(child.waitFor(10, TimeUnit.SECONDS), "publisher remained alive after force termination");
      }
      assertTrue(Files.readString(log).contains(marker));
    } finally {
      if (child.isAlive()) {
        child.destroyForcibly();
        assertTrue(child.waitFor(10, TimeUnit.SECONDS), "publisher did not stop after forced termination");
      }
    }
  }

  private static void assertPendingPhysicalState(
      M3TestEnvironment fixture, Prepared prepared, byte[] priorValue) throws Exception {
    var budgets = budgets(fixture);
    RequestScope scope = RequestScope.withTimeout(TIMEOUT);
    try {
      var stores = openStores(fixture, scope);
      var state = stores.control().read(scope).join().orElseThrow().state();
      assertTrue(state.publication().isPresent());
      assertEquals(3, state.publishedRevision());
      assertEquals(2, state.finalizedRevision());
      var binding = stores.invocations().read(prepared.id(), scope).join().orElseThrow();
      var publication = state.publication().orElseThrow();
      assertEquals(prepared.id(), publication.invocationId());
      assertTrue(binding.manifestRoot().filter(publication.manifestRoot()::equals).isPresent());
      assertTrue(stores.manifests().readRoot(publication.manifestRoot(), scope).join().isPresent(),
          "the selected decision's root remains durable before the replacement owner recovers it");
      var physical = fixture.openPrimary(scope).get(M3PutCommitIT.KEY, 3, ReadProjection.FULL)
          .join().orElseThrow();
      assertArrayEquals(priorValue, physical.value().orElseThrow());
    } finally {
      closeAndDrain(scope, budgets);
    }
  }

  private void recoverAndVerify(M3TestEnvironment fixture, Prepared prepared,
      byte[] priorValue, StorageTableBinding.Layout layout)
      throws Exception {
    runRecoveryWithCandidatePackage(fixture, prepared, layout);
    var budgets = budgets(fixture);
    RequestScope scope = RequestScope.withTimeout(TIMEOUT);
    try {
      var stores = openStores(fixture, scope);
      var state = stores.control().read(scope).join().orElseThrow().state();
      var binding = stores.invocations().read(prepared.id(), scope).join().orElseThrow();
      assertEquals(Math.addExact(binding.preparedOwnerEpoch(), 1), state.ownerEpoch(),
          "the independent packaged process must take over at a higher owner epoch");
      assertFalse(state.publication().isPresent());
      var account = budgets.admit(fixture.system().tableGroupId(), scope, reservation());
      try (var result = stores.invocationResults().resolve(prepared.id(), prepared.digest(),
          M3PutCommitIT.AUTHORIZATION, scope, account).join()) {
        var put = ResultMessages.decodePut(result.payload().buffer());
        assertEquals(3, put.revision());
        assertArrayEquals(priorValue, put.previous().orElseThrow().value().orElseThrow());
        assertEquals(2, put.previous().orElseThrow().metadata().modificationRevision());
      }
      var physical = fixture.openPrimary(scope).get(M3PutCommitIT.KEY, 3, ReadProjection.FULL)
          .join().orElseThrow();
      assertArrayEquals(new byte[] {9, (byte) 0xff}, physical.value().orElseThrow());
      state = stores.control().read(scope).join().orElseThrow().state();
      assertFalse(state.publication().isPresent());
      assertEquals(3, state.publishedRevision());
      assertEquals(3, state.finalizedRevision());
      assertEquals(2, state.finalizedSequence());
    } finally {
      closeAndDrain(scope, budgets);
    }
  }

  private void runRecoveryWithCandidatePackage(M3TestEnvironment fixture, Prepared prepared,
      StorageTableBinding.Layout layout) throws Exception {
    Path run = Files.createDirectory(temporaryDirectory.resolve(
        layout.name().toLowerCase() + "-recovery"));
    Path configuration = run.resolve("hbase-site.xml");
    Path hosts = run.resolve("hosts");
    Path log = run.resolve("recovery.log");
    fixture.writeClientConfiguration(configuration);
    Files.writeString(hosts, "127.0.0.1 localhost\n::1 localhost\n");
    String current = fixture.current().map(value -> value.table().getNameAsString()).orElse("-");
    Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Djdk.net.hosts.file=" + hosts.toAbsolutePath(), "-cp", candidatePackageClasspath(),
        M3RecoveryOwnerMain.class.getName(), configuration.toString(),
        fixture.system().tableGroupId(), fixture.system().table().getNameAsString(),
        fixture.saltProfileId(), layout.name(), fixture.primary().table().getNameAsString(), current,
        prepared.id().value().toString())
        .redirectErrorStream(true).redirectOutput(log.toFile()).start();
    try {
      assertTrue(child.pid() > 0 && child.pid() != ProcessHandle.current().pid());
      assertTrue(child.waitFor(90, TimeUnit.SECONDS), "candidate-package recovery process did not exit; log: " + log);
      assertEquals(0, child.exitValue(), "candidate-package recovery failed; log: " + log);
      assertTrue(Files.readString(log).contains(
          "m3-package-recovery: finalized invocation=" + prepared.id()),
          "recovery marker did not name the selected invocation; log: " + log);
    } finally {
      if (child.isAlive()) {
        child.destroyForcibly();
        assertTrue(child.waitFor(10, TimeUnit.SECONDS));
      }
    }
  }

  private static String candidatePackageClasspath() throws Exception {
    String configured = System.getenv("J56_TEST_RUNTIME_DIR");
    if (configured == null || configured.isBlank()) return System.getProperty("java.class.path");
    return M5RuntimePackageTestSupport.classpath(Path.of(configured));
  }

  private static TableGroupStores openStores(M3TestEnvironment fixture, RequestScope scope) {
    return TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
        fixture.primary(), fixture.current(), PIN_CONFIGURATION, scope).join();
  }

  private static void waitForOldOwnerExpiry(M3TestEnvironment fixture) throws Exception {
    long deadline;
    try (RequestScope scope = RequestScope.withTimeout(TIMEOUT)) {
      deadline = fixture.control().read(scope).join().orElseThrow().state().ownerLeaseDeadlineEpochMillis();
    }
    long waitUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
    while (System.currentTimeMillis() <= deadline) {
      if (System.nanoTime() >= waitUntil) throw new IllegalStateException("fixture owner did not expire");
      Thread.sleep(Math.min(200, Math.max(1, deadline - System.currentTimeMillis() + 1)));
    }
  }

  private static BudgetManager budgets(M3TestEnvironment fixture) {
    var limits = new BudgetManager.Limits(4, 4, 4, 4, 4, 1L << 20, 256L << 20);
    return new BudgetManager(limits, Map.of(fixture.system().tableGroupId(), limits), limits);
  }

  private static BudgetManager.Reservation reservation() {
    return new BudgetManager.Reservation(64L << 10, 64L << 10, 2L << 20, 16L << 20, 48L << 20);
  }

  private static void closeAndDrain(RequestScope scope, BudgetManager budgets) throws Exception {
    scope.close();
    scope.cleanupCompletion().toCompletableFuture().get(30, TimeUnit.SECONDS);
    scope.physicalProducersCompletion().toCompletableFuture().get(30, TimeUnit.SECONDS);
    assertEquals(0, budgets.snapshot().allocatedBytes());
    assertEquals(0, budgets.snapshot().reservedBytes());
  }

  private record Prepared(InvocationId id, ByteKey digest) {}
}
