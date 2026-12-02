package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.lease.ExpiryCandidateIdentity;
import io.etcdhbase.core.lease.ExpiryCandidateRecord;
import io.etcdhbase.core.lease.LeaseExpiryCandidateGcPlanner;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.lease.LeaseIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.AsyncTableBuilder;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Real HBase coverage for Lease expiry-index retirement and restart behavior. */
final class HBaseLeaseExpiryCandidateGcIT {
  private static final byte[] FAMILY = new byte[] {'s'};
  private static final int BUCKETS = 4;
  private static final long LEASE_ID = 73;
  private static final long INCARNATION = 1;
  private static final long OLD_DEADLINE = 1_500;
  private static final long RENEWED_DEADLINE = 2_500;
  private static final long LATEST_DEADLINE = 3_500;
  private static final LeaseExpiryCandidateGcPlanner.ExpiryWindow WINDOW =
      new LeaseExpiryCandidateGcPlanner.ExpiryWindow(1_000, 4_000);

  private static M1TestEnvironment environment;

  @BeforeAll
  static void startCluster() throws Exception {
    environment = M1TestEnvironment.start(1);
  }

  @AfterAll
  static void stopCluster() throws Exception {
    if (environment != null) environment.close();
  }

  @Test
  void cancelledPageRetainsParentAdmissionUntilProducerDrains() throws Exception {
    verifyPageAdmissionDrain(true, true);
  }

  @Test
  void closedPageRetainsParentAdmissionUntilProducerDrains() throws Exception {
    verifyPageAdmissionDrain(false, true);
  }

  @Test
  void completedPageReleasesParentAdmissionAfterProducerDrains() throws Exception {
    verifyPageAdmissionDrain(false, false);
  }

  private static void verifyPageAdmissionDrain(boolean cancel, boolean closeInFlight)
      throws Exception {
    try (var setup = RequestScope.withTimeout(Duration.ofMinutes(3));
        var parent = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(setup);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, setup);
      putCheckpoint(fixture, setup, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      var permit = fixture.authority().authorize(parent);
      var limits = new BudgetManager.Limits(1, 0, 1, 1, 1, 0, 16);
      var budgets = new BudgetManager(limits, Map.of("gc", limits), limits);
      var account = budgets.admit("gc", parent, new BudgetManager.Reservation(0, 1, 1, 0));
      var slot = account.tryAcquire(BudgetManager.Work.scan()).orElseThrow();
      var released = new CompletableFuture<Void>();
      parent.registerScopedCleanup(() -> parent.physicalProducersCompletion().whenComplete(
          (ignored, failure) -> {
            slot.close();
            released.complete(null);
          }), released);

      var faults = new RetirementFaults(environment.connection());
      faults.gateNextRetirement.set(true);
      var records = HBaseSystemRecordStore.open(
          faults, environment.identity(), fixture.binding(), setup).join();
      int bucket = records.bucket(SystemRecordType.EXPIRY_CANDIDATE, candidate);
      var pass = new HBaseLeaseExpiryCandidateGcAdapter(records).processWindow(bucket, WINDOW,
          Optional.empty(), HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES,
          new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(parent.remainingDeadlineNanos()),
          permit, parent);
      try {
        faults.retirementReached.get(60, TimeUnit.SECONDS);
        assertFalse(pass.isDone());
        if (closeInFlight) {
          stopParent(parent, cancel);
          assertThrows(CompletionException.class, pass::join);
          assertFalse(parent.physicalProducersCompletion().toCompletableFuture().isDone());
          assertFalse(released.isDone());
          assertEquals(1, budgets.snapshot().requests());
          assertEquals(1, budgets.snapshot().operations());
        } else {
          faults.resume.complete(null);
          assertTrue(pass.get(60, TimeUnit.SECONDS).confirmedRetirements() >= 1);
          parent.close();
        }
        faults.resume.complete(null);
        parent.physicalProducersCompletion().toCompletableFuture().get(60, TimeUnit.SECONDS);
        released.get(60, TimeUnit.SECONDS);
        assertEquals(0, budgets.snapshot().requests());
        assertEquals(0, budgets.snapshot().operations());
      } finally {
        faults.resume.complete(null);
      }
    }
  }

  private static void stopParent(RequestScope parent, boolean cancel) {
    if (cancel) assertTrue(parent.cancel());
    else parent.close();
  }

  @Test
  void renewalDuringRetirementKeepsTheNewestLeaseAndExpiryCandidate() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3));
        var renewalScope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      LeaseState original = LeaseState.grant(new LeaseIdentity(LEASE_ID, INCARNATION), 60,
          OLD_DEADLINE, 1);
      LeaseState renewed = original.renew(RENEWED_DEADLINE, 2);
      ByteKey oldCandidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      ByteKey renewedCandidate = putCandidate(fixture, RENEWED_DEADLINE, 1, 2, scope);
      putLease(fixture, original, scope);
      putLease(fixture, renewed, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());

      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
      var faults = new RetirementFaults(environment.connection());
      faults.gateNextRetirement.set(true);
      HBaseSystemRecordStore delayedRecords = HBaseSystemRecordStore.open(
          faults, environment.identity(), fixture.binding(), scope).join();
      int bucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, oldCandidate);
      CompletableFuture<HBaseLeaseExpiryCandidateGcAdapter.PageResult> pass =
          new HBaseLeaseExpiryCandidateGcAdapter(delayedRecords).processWindow(bucket, WINDOW,
              Optional.empty(), HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
              HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES,
              new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(scope.remainingDeadlineNanos()),
              permit, scope);
      try {
        faults.retirementReached.get(60, TimeUnit.SECONDS);

        LeaseState latest = renewed.renew(LATEST_DEADLINE, 3);
        ByteKey latestCandidate = putCandidate(fixture, LATEST_DEADLINE, 2, 3, renewalScope);
        putLease(fixture, latest, renewalScope);

        faults.resume.complete(null);
        HBaseLeaseExpiryCandidateGcAdapter.PageResult result = pass.get(60, TimeUnit.SECONDS);
        assertTrue(result.confirmedRetirements() >= 1);
        assertEquals(Optional.empty(), fixture.records().read(
            SystemRecordType.EXPIRY_CANDIDATE, oldCandidate, scope).join());
        assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
            oldCandidate, scope).join().isPresent());
        assertEquals(Optional.of(new ExpiryCandidateRecord(3).encode()), fixture.records().read(
            SystemRecordType.EXPIRY_CANDIDATE, latestCandidate, scope).join());
        assertEquals(Optional.of(LeaseStateMessages.encode(latest)), fixture.records().read(
            SystemRecordType.LEASE_STATE,
            LeaseRecordIdentity.stateVersion(LEASE_ID, latest.sequence()), scope).join());
        assertEquals(Optional.empty(), fixture.records().read(
            SystemRecordType.EXPIRY_CANDIDATE, renewedCandidate, scope).join());
        assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
            renewedCandidate, scope).join().isPresent());
      } finally {
        faults.resume.complete(null);
      }
    }
  }

  @Test
  void openExpiryWindowRetainsAStaleCandidate() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1_000, 0);
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);

      var result = process(fixture.records(), candidate, Optional.empty(), permit, scope);

      assertFalse(result.bucketComplete());
      assertEquals(LeaseExpiryCandidateGcPlanner.Reason.EXPIRY_WINDOW_NOT_CLOSED,
          result.deferred().orElseThrow().reason());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isEmpty());
    }
  }

  @Test
  void exhaustingOneBucketDoesNotCompleteTheExpiryWindowForOtherBuckets() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey firstCandidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      int firstBucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, firstCandidate);
      long otherLeaseId = LEASE_ID + 1;
      long leaseIdLimit = LEASE_ID + BUCKETS * 8L;
      while (otherLeaseId < leaseIdLimit) {
        ByteKey identity = new ExpiryCandidateIdentity(OLD_DEADLINE, otherLeaseId, INCARNATION, 0)
            .encode();
        if (fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, identity) != firstBucket) {
          break;
        }
        otherLeaseId++;
      }
      assertTrue(otherLeaseId < leaseIdLimit, "fixture must span two buckets");
      ByteKey otherBucketCandidate = putCandidate(fixture, otherLeaseId, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);

      var result = process(fixture.records(), firstCandidate, Optional.empty(), permit, scope);

      assertTrue(result.bucketComplete());
      assertTrue(result.deferred().isEmpty());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          firstCandidate, scope).join().isEmpty());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          firstCandidate, scope).join().isPresent());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          otherBucketCandidate, scope).join().isPresent(),
          "completing the requested bucket must leave another bucket for its own scan");
    }
  }

  @Test
  void scanBudgetIsReservedBeforeScanAndExhaustionLeavesTheCursorUnchanged() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
      int bucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, candidate);
      var adapter = new HBaseLeaseExpiryCandidateGcAdapter(fixture.records());
      var budget = new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(
          scope.remainingDeadlineNanos(),
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_STORAGE_OPERATIONS,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_REQUEST_PAYLOAD_BYTES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES);

      var result = adapter.processWindow(bucket, WINDOW,
          Optional.empty(), HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES, budget, permit, scope).join();

      assertTrue(result.budgetExhausted());
      assertEquals(Optional.empty(), result.nextAfterIdentity());
      assertFalse(result.bucketComplete());
      var budgetState = budget.snapshot();
      assertTrue(budgetState.startedOperations() > 0,
          "authority and checkpoint checks should run before scan reservation");
      assertEquals(0, budgetState.scanPhysicalRows());
      assertEquals(0, budgetState.scanEncodedBytes());
      assertEquals(0, budgetState.scanRpcCalls(), "the rejected expiry-window scan must not start");
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent(), "budget rejection must precede retirement");
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isEmpty());
    }
  }

  @Test
  void protectedViewFanoutIsDeduplicatedAndBounded() {
    var protections = new java.util.ArrayList<SnapshotGcBoundary.Protection>();
    for (long sequence = 1;
        sequence <= HBaseLeaseExpiryCandidateGcAdapter.MAX_PROTECTED_VIEW_SEQUENCES;
        sequence++) {
      protections.add(protection(sequence));
    }
    protections.add(protection(1));

    assertEquals(HBaseLeaseExpiryCandidateGcAdapter.MAX_PROTECTED_VIEW_SEQUENCES,
        HBaseLeaseExpiryCandidateGcAdapter.protectedViewSequences(protections).size());

    protections.add(protection(HBaseLeaseExpiryCandidateGcAdapter.MAX_PROTECTED_VIEW_SEQUENCES + 1L));
    assertThrows(HBaseRequestCompletion.StorageOperationBudgetExceeded.class,
        () -> HBaseLeaseExpiryCandidateGcAdapter.protectedViewSequences(protections));
  }

  @Test
  void operationBudgetStopsAfterLastConfirmedCandidateAndFreshBudgetResumes() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
      var adapter = new HBaseLeaseExpiryCandidateGcAdapter(fixture.records());

      ByteKey firstCandidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      int targetBucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, firstCandidate);
      long secondLeaseId = LEASE_ID + 1;
      while (fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE,
          new ExpiryCandidateIdentity(OLD_DEADLINE, secondLeaseId, INCARNATION, 0).encode())
          != targetBucket) {
        secondLeaseId++;
      }
      ByteKey secondCandidate = putCandidate(fixture, secondLeaseId, OLD_DEADLINE, 0, 1, scope);

      long calibrationLeaseId = secondLeaseId + 1;
      ByteKey calibrationCandidate = new ExpiryCandidateIdentity(OLD_DEADLINE,
          calibrationLeaseId, INCARNATION, 0).encode();
      while (fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, calibrationCandidate)
          == targetBucket) {
        calibrationLeaseId++;
        calibrationCandidate = new ExpiryCandidateIdentity(OLD_DEADLINE,
            calibrationLeaseId, INCARNATION, 0).encode();
      }
      calibrationCandidate = putCandidate(fixture, calibrationLeaseId, OLD_DEADLINE, 0, 1, scope);
      int calibrationBucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE,
          calibrationCandidate);

      var calibrationBudget = new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(
          scope.remainingDeadlineNanos());
      var calibration = adapter.processWindow(calibrationBucket, WINDOW, Optional.empty(),
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES, calibrationBudget, permit, scope).join();
      assertTrue(calibration.bucketComplete());
      assertEquals(1, calibration.confirmedRetirements());
      int oneCandidateOperations = calibrationBudget.snapshot().startedOperations();

      var limitedBudget = new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(
          scope.remainingDeadlineNanos(), oneCandidateOperations + 1,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_REQUEST_PAYLOAD_BYTES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES + 1,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES);
      var firstPage = adapter.processWindow(targetBucket, WINDOW, Optional.empty(),
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES, limitedBudget, permit, scope).join();

      assertTrue(firstPage.budgetExhausted());
      assertEquals(1, firstPage.confirmedRetirements());
      assertEquals(Optional.of(firstCandidate), firstPage.nextAfterIdentity());
      assertFalse(firstPage.bucketComplete());
      var limitedState = limitedBudget.snapshot();
      assertEquals(2, limitedState.scanPhysicalRows());
      assertTrue(limitedState.scanRpcCalls() > 0);
      assertTrue(limitedState.startedScanRpcCalls() >= limitedState.scanRpcCalls());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          firstCandidate, scope).join().isEmpty());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          firstCandidate, scope).join().isPresent());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          secondCandidate, scope).join().isPresent());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          secondCandidate, scope).join().isEmpty());

      var resumed = process(fixture.records(), secondCandidate,
          firstPage.nextAfterIdentity(), permit, scope);

      assertTrue(resumed.bucketComplete());
      assertEquals(Optional.of(secondCandidate), resumed.nextAfterIdentity());
      assertEquals(1, resumed.confirmedRetirements());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          secondCandidate, scope).join().isEmpty());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          secondCandidate, scope).join().isPresent());
    }
  }

  @Test
  void operationBudgetStopsBeforeRetirementAndBeforeTombstoneConfirmation() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
      var adapter = new HBaseLeaseExpiryCandidateGcAdapter(fixture.records());

      ByteKey calibration = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      int calibrationBucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE,
          calibration);
      var calibrationBudget = new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(
          scope.remainingDeadlineNanos());
      var calibrationPage = adapter.processWindow(calibrationBucket, WINDOW, Optional.empty(),
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES, calibrationBudget, permit, scope).join();
      assertTrue(calibrationPage.bucketComplete());
      int oneCandidateOperations = calibrationBudget.snapshot().startedOperations();

      ByteKey unstartedCandidate = putCandidateInBucket(fixture,
          (calibrationBucket + 1) % BUCKETS, 2_000, scope);
      int unstartedBucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE,
          unstartedCandidate);
      var beforeRetirementBudget = new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(
          scope.remainingDeadlineNanos(), oneCandidateOperations - 2,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_REQUEST_PAYLOAD_BYTES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES + 1,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES);
      var beforeRetirement = adapter.processWindow(unstartedBucket, WINDOW, Optional.empty(),
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES,
          beforeRetirementBudget, permit, scope).join();

      assertTrue(beforeRetirement.budgetExhausted());
      assertTrue(beforeRetirement.nextAfterIdentity().isEmpty());
      assertTrue(beforeRetirementBudget.snapshot().scanRpcCalls() > 0,
          "the page scan should finish before the operation budget stops retirement");
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          unstartedCandidate, scope).join().isPresent());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          unstartedCandidate, scope).join().isEmpty());
      assertTrue(process(fixture.records(), unstartedCandidate,
          beforeRetirement.nextAfterIdentity(), permit, scope).bucketComplete());

      ByteKey uncertainCandidate = putCandidateInBucket(fixture,
          (calibrationBucket + 2) % BUCKETS, 4_000, scope);
      int uncertainBucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE,
          uncertainCandidate);
      var faults = new RetirementFaults(environment.connection());
      faults.loseNextRetirementAcknowledgement.set(true);
      HBaseSystemRecordStore faultedRecords = HBaseSystemRecordStore.open(
          faults, environment.identity(), fixture.binding(), scope).join();
      var afterRetirementBudget = new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(
          scope.remainingDeadlineNanos(), oneCandidateOperations - 1,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_REQUEST_PAYLOAD_BYTES,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES + 1,
          HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES);
      var afterRetirement = new HBaseLeaseExpiryCandidateGcAdapter(faultedRecords)
          .processWindow(uncertainBucket, WINDOW, Optional.empty(),
              HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
              HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES,
              afterRetirementBudget, permit, scope).join();

      assertTrue(afterRetirement.budgetExhausted());
      assertTrue(afterRetirement.retirementUnconfirmed());
      assertTrue(afterRetirement.nextAfterIdentity().isEmpty());
      assertTrue(afterRetirementBudget.snapshot().scanRpcCalls() > 0);
      assertFalse(faults.loseNextRetirementAcknowledgement.get());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          uncertainCandidate, scope).join().isEmpty());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          uncertainCandidate, scope).join().isPresent());

      var resumed = process(fixture.records(), uncertainCandidate,
          afterRetirement.nextAfterIdentity(), permit, scope);

      assertTrue(resumed.bucketComplete());
      assertEquals(Optional.of(uncertainCandidate), resumed.nextAfterIdentity());
      assertFalse(resumed.retirementUnconfirmed());
    }
  }

  @Test
  void candidateBeyondFinalizedSequenceIsRetained() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      long futureSequence = fixture.authority().control().read(scope).join().orElseThrow()
          .state().finalizedSequence() + 1;
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, futureSequence, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);

      var result = process(fixture.records(), candidate, Optional.empty(), permit, scope);

      assertFalse(result.bucketComplete());
      assertEquals(LeaseExpiryCandidateGcPlanner.Reason.CANDIDATE_NOT_FINALIZED,
          result.deferred().orElseThrow().reason());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent());
    }
  }

  @Test
  void protectedEventViewRetainsTheLeaseVersionThatReferencesItsCandidate() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      LeaseState original = LeaseState.grant(new LeaseIdentity(LEASE_ID, INCARNATION), 60,
          OLD_DEADLINE, 5);
      LeaseState renewed = original.renew(RENEWED_DEADLINE, 6);
      ByteKey oldCandidate = putCandidate(fixture, OLD_DEADLINE, 0, 5, scope);
      putCandidate(fixture, RENEWED_DEADLINE, 1, 6, scope);
      putLease(fixture, original, scope);
      putLease(fixture, renewed, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());

      long compactRevision = fixture.authority().control().read(scope).join().orElseThrow()
          .state().compactRevision();
      EventHistoryPinManager.Pin pin = fixture.authority().eventPins().register(
          new EventHistoryPinManager.Requirement(compactRevision, original.sequence(),
              SystemRecordGcTestFixture.DIGEST, Optional.empty(), Optional.empty()), scope).join();
      try {
        SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
        var result = process(fixture.records(), oldCandidate, Optional.empty(), permit, scope);

        assertEquals(LeaseExpiryCandidateGcPlanner.Reason.PROTECTED_VIEW_REFERENCES_CANDIDATE,
            result.deferred().orElseThrow().reason());
        assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
            oldCandidate, scope).join().isPresent());
        assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
            oldCandidate, scope).join().isEmpty());
      } finally {
        pin.complete(scope).join();
      }
    }
  }

  @Test
  void staleOwnerCannotAdvanceOrRetireAnExpiryCandidate() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);

      var control = fixture.authority().control();
      var observed = control.read(scope).join().orElseThrow();
      long takeoverTime = observed.state().ownerLeaseDeadlineEpochMillis() + 1;
      assertTrue(control.compareAndSet(observed, observed.state().claimOwner(
          "lease-gc-successor", takeoverTime, takeoverTime + 180_000), scope).join());

      assertThrows(CompletionException.class, () -> process(fixture.records(),
          candidate, Optional.empty(), permit, scope));
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isEmpty());
    }
  }

  @Test
  void checkpointWithAnotherBucketLayoutFailsClosed() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS / 2, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);

      assertThrows(CompletionException.class, () -> process(fixture.records(),
          candidate, Optional.empty(), permit, scope));
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isEmpty());
    }
  }

  @Test
  void unscannedEmptyPageCannotCompleteAnExpiryWindow() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.startInclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
      ByteKey probe = new ExpiryCandidateIdentity(OLD_DEADLINE, LEASE_ID,
          INCARNATION, 0).encode();

      var result = process(fixture.records(), probe, Optional.empty(), permit, scope);

      assertFalse(result.bucketComplete());
      assertTrue(result.nextAfterIdentity().isEmpty());
      assertEquals(LeaseExpiryCandidateGcPlanner.Reason.EXPIRY_WINDOW_NOT_SCANNED,
          result.deferred().orElseThrow().reason());
    }
  }

  @Test
  void selectedPublicationBlocksLeaseExpiryGcBeforeScanning() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);

      var control = fixture.authority().control();
      var observed = control.read(scope).join().orElseThrow();
      var state = observed.state();
      TransactionId transaction = TransactionId.create();
      ManifestRoot root = ManifestRoot.create(transaction, state.ownerEpoch(),
          state.publishedSequence(), state.publishedRevision(), 0, 0, Optional.empty());
      PublicationSlot selected = new PublicationSlot(transaction, InvocationId.create(),
          state.ownerEpoch(), state.publishedSequence(), state.publishedRevision(),
          state.publishedSequence() + 1, state.publishedRevision() + 1, true,
          root.systemIdentity(), root.digest());
      assertTrue(control.compareAndSet(observed, state.publish(selected), scope).join());

      var result = process(fixture.records(), candidate, Optional.empty(), permit, scope);

      assertFalse(result.bucketComplete());
      assertEquals(LeaseExpiryCandidateGcPlanner.Reason.PENDING_LEASE_WORK,
          result.deferred().orElseThrow().reason());
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isEmpty());
    }
  }

  @Test
  void restartAfterLostRetirementAcknowledgementAdvancesThroughDurableTombstone()
      throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      Fixture fixture = fixture(scope);
      ByteKey candidate = putCandidate(fixture, OLD_DEADLINE, 0, 1, scope);
      putCheckpoint(fixture, scope, BUCKETS, WINDOW.stopExclusive() - 1,
          WINDOW.stopExclusive());
      SystemRecordRetirement.Permit permit = fixture.authority().authorize(scope);
      var faults = new RetirementFaults(environment.connection());
      faults.loseNextRetirementAcknowledgement.set(true);
      HBaseSystemRecordStore ackLostRecords = HBaseSystemRecordStore.open(
          faults, environment.identity(), fixture.binding(), scope).join();
      var unavailableReadbackRecords = org.mockito.Mockito.spy(ackLostRecords);
      var readbackFailure = new BackendFailure(BackendFailure.Category.UNAVAILABLE);
      org.mockito.Mockito.doReturn(CompletableFuture.failedFuture(readbackFailure))
          .when(unavailableReadbackRecords)
          .readTombstone(org.mockito.ArgumentMatchers.eq(SystemRecordType.EXPIRY_CANDIDATE),
              org.mockito.ArgumentMatchers.eq(candidate),
              org.mockito.ArgumentMatchers.any(RequestScope.class));
      int bucket = fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, candidate);

      // A lost mutation acknowledgement is normally resolved by a strong tombstone readback.
      // Make that proof unavailable once to exercise restart after an unresolved retirement.
      var unavailable = assertThrows(CompletionException.class,
          () -> new HBaseLeaseExpiryCandidateGcAdapter(unavailableReadbackRecords)
              .processWindow(bucket, WINDOW, Optional.empty(),
                  HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
                  HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES,
                  new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(scope.remainingDeadlineNanos()),
                  permit, scope)
              .join());
      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, CompletionFailures.unwrapCompletion(unavailable))
              .category());
      assertFalse(faults.loseNextRetirementAcknowledgement.get(),
          "the retirement mutation must lose its acknowledgement after HBase applies it");
      assertTrue(fixture.records().read(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isEmpty());
      assertTrue(fixture.records().readTombstone(SystemRecordType.EXPIRY_CANDIDATE,
          candidate, scope).join().isPresent());

      HBaseSystemRecordStore restartedRecords = HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), fixture.binding(), scope).join();
      var resumed = process(restartedRecords, candidate, Optional.empty(), permit, scope);

      assertTrue(resumed.bucketComplete());
      assertEquals(Optional.of(candidate), resumed.nextAfterIdentity());
      assertEquals(0, resumed.confirmedRetirements());
      assertTrue(resumed.deferred().isEmpty());
      assertFalse(resumed.retirementUnconfirmed());
    }
  }

  private static Fixture fixture(RequestScope scope) throws Exception {
    String suffix = UUID.randomUUID().toString().replace("-", "");
    var salt = new HashSaltStrategy(new SaltProfile(HashSaltStrategy.STRATEGY_ID, 1,
        BUCKETS, 2));
    TableName table = TableName.valueOf("lease_gc_" + suffix);
    SystemTableBinding binding = new SystemTableBinding(table, FAMILY,
        "lease-gc-" + suffix, "lease-gc-salt-" + suffix, salt);
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
            .setTimeToLive(HConstants.FOREVER).setMaxVersions(1).build())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.table-group-id", binding.tableGroupId())
        .setValue("etcdhbase.m0.salt-profile-id", "lease-gc-salt-" + suffix)
        .setValue("etcdhbase.m0.salt-strategy-id", salt.profile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version", "1")
        .setValue("etcdhbase.m0.salt-bucket-count", Integer.toString(BUCKETS))
        .setValue("etcdhbase.m0.salt-width-bytes", "2")
        .setValue("etcdhbase.m0.record-categories", String.join(",", "CONTROL",
            "INVOCATION", "CANDIDATE", "MANIFEST", "DECISION", "SNAPSHOT_PIN",
            "RESULT", "TABLE_GROUP_IDENTITY", "WORKSET", "LEASE_STATE",
            "LEASE_ENUMERATION", "EXPIRY_CANDIDATE", "AUXILIARY", "LEASE_RESULT",
            "LEASE_BINDING", "LEASE_EXPIRY_CHECKPOINT"))
        .setValue("etcdhbase.m4.auxiliary-format", "3")
        .build();
    environment.create(table, SystemRecordGcTestFixture.descriptor(binding, descriptor),
        salt.splitKeys().toArray(byte[][]::new));
    HBaseSystemRecordStore records = HBaseSystemRecordStore.open(environment.factory(),
        environment.identity(), binding, scope).join();
    return new Fixture(binding, records, SystemRecordGcTestFixture.prepare(records, scope));
  }

  private static void putCheckpoint(Fixture fixture, RequestScope scope, int bucketCount,
      long trustedTimeLower, long scannedThrough) {
    var state = fixture.authority().control().read(scope).join().orElseThrow().state();
    long checkpointSequence = state.finalizedSequence();
    LeaseExpiryCheckpoint checkpoint = new LeaseExpiryCheckpoint(state.ownerEpoch(),
        checkpointSequence, bucketCount, checkpointSequence - 1, trustedTimeLower,
        LeaseExpiryCheckpoint.idleAt(scannedThrough));
    assertEquals(SystemRecordStore.CreateResult.CREATED, fixture.records().createIfAbsent(
        SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
        LeaseExpiryCheckpoint.versionIdentity(checkpoint.sequence()), checkpoint.encode(), scope).join());
  }

  private static void putLease(Fixture fixture, LeaseState state, RequestScope scope) {
    assertEquals(SystemRecordStore.CreateResult.CREATED, fixture.records().createIfAbsent(
        SystemRecordType.LEASE_STATE,
        LeaseRecordIdentity.stateVersion(state.identity().leaseId(), state.sequence()),
        LeaseStateMessages.encode(state), scope).join());
  }

  private static ByteKey putCandidate(Fixture fixture, long deadline, long renewalGeneration,
      long stateSequence, RequestScope scope) {
    return putCandidate(fixture, LEASE_ID, deadline, renewalGeneration, stateSequence, scope);
  }

  private static ByteKey putCandidate(Fixture fixture, long leaseId, long deadline,
      long renewalGeneration, long stateSequence, RequestScope scope) {
    ByteKey identity = new ExpiryCandidateIdentity(deadline, leaseId, INCARNATION,
        renewalGeneration).encode();
    assertEquals(SystemRecordStore.CreateResult.CREATED, fixture.records().createIfAbsent(
        SystemRecordType.EXPIRY_CANDIDATE, identity,
        new ExpiryCandidateRecord(stateSequence).encode(), scope).join());
    return identity;
  }

  private static ByteKey putCandidateInBucket(Fixture fixture, int bucket,
      long firstLeaseId, RequestScope scope) {
    long leaseIdLimit = firstLeaseId + BUCKETS * 32L;
    for (long leaseId = firstLeaseId; leaseId < leaseIdLimit; leaseId++) {
      ByteKey identity = new ExpiryCandidateIdentity(OLD_DEADLINE, leaseId, INCARNATION, 0).encode();
      if (fixture.records().bucket(SystemRecordType.EXPIRY_CANDIDATE, identity) == bucket) {
        return putCandidate(fixture, leaseId, OLD_DEADLINE, 0, 1, scope);
      }
    }
    throw new AssertionError("could not find an expiry candidate in bucket " + bucket);
  }

  private static SnapshotGcBoundary.Protection protection(long sequence) {
    byte[] pinId = java.nio.ByteBuffer.allocate(2 * Long.BYTES)
        .putLong(0).putLong(sequence).array();
    return new SnapshotGcBoundary.Protection(0, Math.toIntExact(sequence), 1,
        ByteKey.copyOf(pinId), 1, sequence, Optional.empty(), Optional.empty(), Optional.empty());
  }

  private static HBaseLeaseExpiryCandidateGcAdapter.PageResult process(
      HBaseSystemRecordStore records, ByteKey candidateIdentity, Optional<ByteKey> afterIdentity,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    int bucket = records.bucket(SystemRecordType.EXPIRY_CANDIDATE, candidateIdentity);
    return new HBaseLeaseExpiryCandidateGcAdapter(records).processWindow(bucket, WINDOW,
        afterIdentity, HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_ENTRIES,
        HBaseLeaseExpiryCandidateGcAdapter.MAX_PAGE_BYTES,
        new HBaseLeaseExpiryCandidateGcAdapter.PageBudget(scope.remainingDeadlineNanos()),
        permit, scope).join();
  }

  private record Fixture(SystemTableBinding binding, HBaseSystemRecordStore records,
      SystemRecordGcTestFixture.Authority authority) {}

  /** Intercepts only the row-atomic retirement mutation, leaving reads and fencing real. */
  private static final class RetirementFaults implements HBaseConnectionFactory {
    final AtomicBoolean gateNextRetirement = new AtomicBoolean();
    final AtomicBoolean loseNextRetirementAcknowledgement = new AtomicBoolean();
    final CompletableFuture<Void> retirementReached = new CompletableFuture<>();
    final CompletableFuture<Void> resume = new CompletableFuture<>();
    private final AsyncConnection proxy;

    RetirementFaults(AsyncConnection connection) {
      proxy = (AsyncConnection) Proxy.newProxyInstance(AsyncConnection.class.getClassLoader(),
          new Class<?>[] {AsyncConnection.class}, (self, method, arguments) -> {
            Object result = invoke(connection, method, arguments);
            return method.getName().equals("getTableBuilder") ? builder(result) : result;
          });
    }

    private Object builder(Object target) {
      return Proxy.newProxyInstance(AsyncTableBuilder.class.getClassLoader(),
          new Class<?>[] {AsyncTableBuilder.class}, (self, method, arguments) -> {
            Object result = invoke(target, method, arguments);
            if (result == target) return self;
            return method.getName().equals("build") ? table(result) : result;
          });
    }

    private Object table(Object target) {
      return Proxy.newProxyInstance(AsyncTable.class.getClassLoader(),
          new Class<?>[] {AsyncTable.class}, (self, method, arguments) -> {
            if (!method.getName().equals("checkAndMutate") || arguments == null
                || arguments.length == 0 || !(arguments[0] instanceof CheckAndMutate mutation)
                || !(mutation.getAction() instanceof RowMutations)) {
              return invoke(target, method, arguments);
            }
            if (gateNextRetirement.compareAndSet(true, false)) {
              retirementReached.complete(null);
              return resume.thenCompose(ignored -> future(invoke(target, method, arguments)));
            }
            CompletableFuture<Object> applied = future(invoke(target, method, arguments));
            if (loseNextRetirementAcknowledgement.compareAndSet(true, false)) {
              return applied.thenCompose(ignored -> CompletableFuture.failedFuture(
                  new BackendFailure(BackendFailure.Category.UNKNOWN)));
            }
            return applied;
          });
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] arguments) {
      try {
        return method.invoke(target, arguments);
      } catch (InvocationTargetException failure) {
        throw new CompletionException(failure.getCause());
      } catch (ReflectiveOperationException failure) {
        throw new CompletionException(failure);
      }
    }

    @SuppressWarnings("unchecked")
    private static CompletableFuture<Object> future(Object value) {
      return (CompletableFuture<Object>) value;
    }

    @Override
    public CompletableFuture<AsyncConnection> connectionFor(AuthorizedBackendIdentity identity) {
      return CompletableFuture.completedFuture(proxy);
    }

    @Override
    public void close() {}
  }
}
