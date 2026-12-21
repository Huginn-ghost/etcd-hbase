package io.etcdhbase.core.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StoragePage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class BudgetManagerTest {
  private static final BudgetManager.Limits GLOBAL = new BudgetManager.Limits(4, 4, 2, 1, 2, 4096, 8192);
  private static final BudgetManager.Limits GROUP = new BudgetManager.Limits(2, 2, 1, 1, 1, 2048, 4096);
  private static final BudgetManager.Limits REQUEST = new BudgetManager.Limits(1, 2, 1, 1, 1, 1024, 2048);
  private static final BudgetManager.Reservation MEMORY = new BudgetManager.Reservation(512, 512, 512, 512);

  @Test
  void reportsMemoryWorkAndReadBudgetRejectionsWithoutChangingAdmissionResults() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    var rejections = new ArrayList<RequestScope.ResourceRejection>();
    var scope = RequestScope.withoutDeadline();
    scope.attachResourceRejectionObserver(UUID.fromString("daf6bb4b-ec06-421d-97a4-56e2c944b3d1"),
        "KV_UNARY", rejections::add);
    var readLimits = new BudgetManager.ReadLimits(1, 4, 1, 1, 1);
    try (scope; var account = manager.admit("alpha", scope, MEMORY, readLimits)) {
      var scanner = account.tryAcquire(BudgetManager.Work.scan()).orElseThrow();
      assertTrue(account.tryAcquire(BudgetManager.Work.scan()).isEmpty());
      scanner.close();
      try (var head = account.tryRetain(BudgetManager.Memory.HEAD, 512).orElseThrow()) {
        assertTrue(account.tryRetain(BudgetManager.Memory.HEAD, 1).isEmpty());
      }
      account.chargeInternalScanPage(1, 4, 1);
      BackendFailure scanFailure = assertThrows(BackendFailure.class,
          () -> account.chargeInternalScanPage(1, 0, 1));
      assertEquals(BackendFailure.Category.RESOURCE_LIMIT, scanFailure.category());
    }

    assertEquals(3, rejections.size());
    assertRejection(rejections.get(0), RequestScope.ResourceRejectionReason.BUDGET_SCAN_WORK,
        RequestScope.ResourceScope.GLOBAL, RequestScope.ResourceDimension.SCANNERS, 1, 1, 1);
    assertRejection(rejections.get(1), RequestScope.ResourceRejectionReason.BUDGET_MEMORY_RESERVATION,
        RequestScope.ResourceScope.ACCOUNT, RequestScope.ResourceDimension.MEMORY_BYTES, 512, 512, 1);
    assertRejection(rejections.get(2), RequestScope.ResourceRejectionReason.BUDGET_SCAN_READ,
        RequestScope.ResourceScope.REQUEST, RequestScope.ResourceDimension.PHYSICAL_ROWS, 1, 1, 1);
    assertEquals(0, manager.snapshot().requests());
    assertEquals(0, manager.snapshot().allocatedBytes());
  }

  @Test
  void reportsConfiguredMemoryAdmissionFailureAndAllowsAnInLimitReservation() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    var firstScope = RequestScope.withTimeout(Duration.ofSeconds(5));
    var secondScope = RequestScope.withTimeout(Duration.ofSeconds(5));
    var rejectedScope = RequestScope.withoutDeadline();
    var rejections = new ArrayList<RequestScope.ResourceRejection>();
    rejectedScope.attachResourceRejectionObserver(
        UUID.fromString("02bb3276-d63e-4e31-9300-63a98c40e3a1"), "KV_UNARY", rejections::add);
    try (firstScope; secondScope; rejectedScope;
        var first = manager.admit("alpha", firstScope, MEMORY);
        var second = manager.admit("alpha", secondScope, MEMORY)) {
      assertThrows(BackendFailure.class, () -> manager.admit("alpha", rejectedScope, MEMORY));
      assertEquals(1, rejections.size());
      assertRejection(rejections.get(0), RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION,
          RequestScope.ResourceScope.GROUP, RequestScope.ResourceDimension.CONCURRENT_REQUESTS,
          2, 2, 1);
    }
    assertEquals(0, manager.snapshot().requests());
  }

  @Test
  void admissionWaitsForAnActualBudgetRelease() throws Exception {
    var limits = new BudgetManager.Limits(1, 0, 1, 1, 1, 0, MEMORY.total());
    var manager = new BudgetManager(limits, Map.of("alpha", limits), limits);
    var firstScope = RequestScope.withTimeout(Duration.ofSeconds(5));
    var secondScope = RequestScope.withTimeout(Duration.ofSeconds(5));
    try (firstScope; secondScope) {
      var first = manager.admit("alpha", firstScope, MEMORY);
      var admitted = manager.admitAfterCapacityChange("alpha", secondScope, MEMORY);

      assertFalse(admitted.isDone());
      firstScope.close();

      try (var second = admitted.get(5, TimeUnit.SECONDS)) {
        assertEquals(1, manager.snapshot().requests());
      }
    }
    assertEquals(0, manager.snapshot().requests());
  }

  @Test
  void reservedAdmissionWaitsForAnActualReservedBudgetRelease() throws Exception {
    var limits = new BudgetManager.Limits(2, 0, 2, 2, 2, 0, MEMORY.total());
    var reserved = new BudgetManager.ReservedCapacity(1, 0, 1, 1, 1, 0, MEMORY.total());
    var manager = new BudgetManager(limits, Map.of("alpha", limits), limits, reserved,
        Map.of("alpha", reserved));
    var firstScope = RequestScope.withTimeout(Duration.ofSeconds(5));
    var secondScope = RequestScope.withTimeout(Duration.ofSeconds(5));
    try (firstScope; secondScope) {
      var first = manager.admitReserved("alpha", firstScope, MEMORY);
      var admitted = manager.admitReservedAfterCapacityChange("alpha", secondScope, MEMORY);

      assertFalse(admitted.isDone());
      firstScope.close();

      try (var second = admitted.get(5, TimeUnit.SECONDS)) {
        assertEquals(1, manager.snapshot().requests());
      }
    }
    assertEquals(0, manager.snapshot().requests());
  }

  @Test
  void admissionTimesOutWithoutWaitingForAnUnrelatedBudgetChange() throws Exception {
    var limits = new BudgetManager.Limits(1, 0, 1, 1, 1, 0, MEMORY.total());
    var manager = new BudgetManager(limits, Map.of("alpha", limits), limits);
    try (var firstScope = RequestScope.withTimeout(Duration.ofSeconds(5));
         var waitingScope = RequestScope.withTimeout(Duration.ofMillis(50));
         var first = manager.admit("alpha", firstScope, MEMORY)) {
      var admitted = manager.admitAfterCapacityChange("alpha", waitingScope, MEMORY);
      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> admitted.get(2, TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof BackendFailure backend
          && backend.category() == BackendFailure.Category.TIMEOUT);
    }
  }

  @Test
  void admissionWithoutDeadlineFailsClosedInsteadOfWaitingForever() throws Exception {
    var limits = new BudgetManager.Limits(1, 0, 1, 1, 1, 0, MEMORY.total());
    var manager = new BudgetManager(limits, Map.of("alpha", limits), limits);
    try (var firstScope = RequestScope.withoutDeadline();
         var waitingScope = RequestScope.withoutDeadline();
         var first = manager.admit("alpha", firstScope, MEMORY)) {
      var admitted = manager.admitAfterCapacityChange("alpha", waitingScope, MEMORY);
      var failure = assertThrows(java.util.concurrent.CompletionException.class, admitted::join);
      assertTrue(failure.getCause() instanceof BackendFailure backend
          && backend.category() == BackendFailure.Category.RESOURCE_LIMIT);
    }
  }

  private static void assertRejection(RequestScope.ResourceRejection rejection,
      RequestScope.ResourceRejectionReason reason, RequestScope.ResourceScope scope,
      RequestScope.ResourceDimension dimension, long used, long capacity, long attempted) {
    assertEquals(reason, rejection.reason());
    assertEquals(scope, rejection.capacity().scope());
    assertEquals(dimension, rejection.capacity().dimension());
    assertEquals(used, rejection.capacity().used());
    assertEquals(capacity, rejection.capacity().capacity());
    assertEquals(attempted, rejection.capacity().attempted());
  }

  @Test
  void invalidReadLimitsCannotConsumeAdmissionOrMemory() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline()) {
      assertThrows(NullPointerException.class, () -> manager.admit("alpha", scope, MEMORY, null));
      assertEquals(0, manager.snapshot().requests());
      assertEquals(0, manager.snapshot().reservedBytes());
      try (var account = manager.admit("alpha", scope, MEMORY)) {
        assertTrue(account.isActive());
        assertEquals(1, manager.snapshot().requests());
      }
    }
    assertEquals(0, manager.snapshot().requests());
    assertEquals(0, manager.snapshot().reservedBytes());
  }

  @Test
  void serviceMemoryUsesGlobalAndGroupCapacityWithoutTakingRequestAdmission() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP, "beta", GROUP, "gamma", GROUP), REQUEST);
    var rejections = new ArrayList<RequestScope.ResourceRejection>();
    UUID traceId = UUID.fromString("cda9acb1-6963-41d2-8a52-fcfa6f96f32f");
    try (var alphaScope = RequestScope.withoutDeadline();
         var betaScope = RequestScope.withoutDeadline();
         var requestScope = RequestScope.withoutDeadline();
         var alpha = manager.reserveServiceMemory("alpha", alphaScope, 3072);
         var beta = manager.reserveServiceMemory("beta", betaScope, 4096);
         var rest = manager.reserveServiceMemory("alpha", alphaScope, 1024)) {
      requestScope.attachResourceRejectionObserver(traceId, "KV_UNARY", rejections::add);
      assertEquals(0, manager.snapshot().requests());
      assertEquals(8192, manager.snapshot().reservedBytes());
      assertEquals(8192, manager.snapshot().allocatedBytes());
      assertThrows(BackendFailure.class, () -> manager.reserveServiceMemory("gamma", requestScope, 1));
      assertEquals(1, rejections.size());
      assertEquals(traceId, rejections.get(0).traceId());
      assertRejection(rejections.get(0), RequestScope.ResourceRejectionReason.BUDGET_SERVICE_MEMORY,
          RequestScope.ResourceScope.GLOBAL, RequestScope.ResourceDimension.MEMORY_BYTES,
          8192, 8192, 1);
      assertThrows(BackendFailure.class, () -> manager.admit("alpha", requestScope, MEMORY));
      assertEquals(2, rejections.size());
      assertRejection(rejections.get(1), RequestScope.ResourceRejectionReason.BUDGET_MEMORY_ADMISSION,
          RequestScope.ResourceScope.GLOBAL, RequestScope.ResourceDimension.MEMORY_BYTES,
          8192, 8192, MEMORY.total());
      alpha.close();
      try (var request = manager.admit("alpha", requestScope, MEMORY)) {
        assertEquals(1, manager.snapshot().requests());
        assertTrue(rest.permits(request));
        assertFalse(beta.permits(request));
      }
      assertFalse(alpha.isActive());
      assertEquals(2, rejections.size(), "an in-limit admission must not be diagnosed as rejected");
    }
    assertEquals(0, manager.snapshot().requests());
    assertEquals(0, manager.snapshot().reservedBytes());
    assertEquals(0, manager.snapshot().allocatedBytes());
  }

  @Test
  void readCompletionChecksAccountStateUnderTheChargingLock() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline()) {
      var account = manager.admit("alpha", scope, MEMORY);
      var observedActive = new CompletableFuture<Boolean>();
      var finishCharge = new CountDownLatch(1);
      var completion = new CompletableFuture<BackendFailure>();
      Thread worker = Thread.ofPlatform().daemon().start(() -> {
        observedActive.complete(account.isActive());
        try {
          finishCharge.await();
          account.charge(new StoragePage.Cost(1, 32, 1));
          completion.complete(null);
        } catch (BackendFailure failure) {
          completion.complete(failure);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          completion.completeExceptionally(interrupted);
        }
      });
      try {
        assertTrue(observedActive.get(5, TimeUnit.SECONDS));
        account.close();
        finishCharge.countDown();
        BackendFailure failure = completion.get(5, TimeUnit.SECONDS);
        assertNotNull(failure, "an earlier active observation cannot authorize a later charge");
        assertEquals(BackendFailure.Category.CANCELLED, failure.category());
      } finally {
        finishCharge.countDown();
        worker.join(5000);
        assertFalse(worker.isAlive());
      }
      assertEquals(0, manager.snapshot().requests());
      assertEquals(0, manager.snapshot().reservedBytes());
    }
  }

  @Test
  void admissionIsAtomicAcrossGlobalGroupAndRequestLimits() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP, "beta", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline(); var first = manager.admit("alpha", scope, MEMORY);
        var otherScope = RequestScope.withoutDeadline(); var second = manager.admit("alpha", otherScope, MEMORY)) {
      assertThrows(BackendFailure.class, () -> manager.admit("alpha", scope, MEMORY));
      assertEquals(2, manager.snapshot().requests());
      assertEquals(4096, manager.snapshot().reservedBytes());
      try (var permit = first.tryAcquire(BudgetManager.Work.scan()).orElseThrow()) {
        assertTrue(second.tryAcquire(BudgetManager.Work.scan()).isEmpty());
        assertEquals(1, manager.snapshot().scanners());
      }
      assertEquals(0, manager.snapshot().scanners());
      assertThrows(IllegalArgumentException.class, () -> manager.admit("unknown", scope, MEMORY));
    }
    assertEquals(0, manager.snapshot().requests());
    assertEquals(0, manager.snapshot().reservedBytes());
  }

  @Test
  void reservedAdmissionSurvivesRegularRequestAndScannerSaturation() throws Exception {
    var total = new BudgetManager.Limits(2, 0, 2, 1, 2, 0, 1000);
    var reserve = new BudgetManager.ReservedCapacity(1, 0, 1, 1, 1, 0, 400);
    var manager = new BudgetManager(total, Map.of("alpha", total),
        new BudgetManager.Limits(1, 0, 2, 1, 2, 0, 1000), reserve, Map.of("alpha", reserve));
    var regularScope = RequestScope.withoutDeadline();
    var reservedScope = RequestScope.withoutDeadline();
    try (regularScope; reservedScope;
         var regular = manager.admit("alpha", regularScope,
             new BudgetManager.Reservation(0, 1, 599, 0));
         var reserved = manager.admitReserved("alpha", reservedScope,
             new BudgetManager.Reservation(0, 1, 399, 0))) {
      assertThrows(BackendFailure.class, () -> manager.admit("alpha", regularScope,
          new BudgetManager.Reservation(0, 1, 1, 0)));
      assertTrue(regular.tryAcquire(BudgetManager.Work.scan()).isEmpty(),
          "regular scans cannot borrow the scanner reserved for expiry work");
      try (var scan = reserved.tryAcquire(BudgetManager.Work.scan()).orElseThrow()) {
        assertEquals(2, manager.snapshot().requests());
        assertEquals(1, manager.snapshot().scanners());
        assertThrows(BackendFailure.class, () -> manager.admitReserved("alpha", regularScope,
            new BudgetManager.Reservation(0, 1, 1, 0)));
      }
    }
    assertEquals(0, manager.snapshot().requests());
    assertEquals(0, manager.snapshot().reservedBytes());
    assertEquals(0, manager.snapshot().scanners());
  }

  @Test
  void headAndOutputCannotConsumeTheReservedProgressPage() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline(); var account = manager.admit("alpha", scope, MEMORY);
        var heads = account.tryRetain(BudgetManager.Memory.HEAD, 512).orElseThrow();
        var output = account.tryRetain(BudgetManager.Memory.OUTPUT, 512).orElseThrow()) {
      assertTrue(account.tryRetain(BudgetManager.Memory.HEAD, 1).isEmpty());
      try (var page = account.tryRetain(BudgetManager.Memory.PAGE, 512).orElseThrow()) {
        assertEquals(1536, manager.snapshot().allocatedBytes());
      }
    }
    assertEquals(0, manager.snapshot().allocatedBytes());
  }

  @Test
  void cancellationKeepsAdmissionAndIoReservedUntilTheirActualOwnerReleases() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline()) {
      var account = manager.admit("alpha", scope, MEMORY);
      var operation = account.tryAcquire(BudgetManager.Work.scan()).orElseThrow();
      var bytes = account.tryRetain(BudgetManager.Memory.IO, 512).orElseThrow();
      scope.cancel();
      assertFalse(account.isActive());
      assertEquals(1, manager.snapshot().requests());
      assertEquals(1, manager.snapshot().scanners());
      operation.close();
      operation.close();
      assertEquals(1, manager.snapshot().requests());
      bytes.close();
      assertEquals(0, manager.snapshot().requests());
    }
  }

  @Test
  void rejectedReservationsCannotWrapOrAllocateAnUnboundedPool() {
    assertThrows(IllegalArgumentException.class, () -> new BudgetManager.Reservation(Long.MAX_VALUE, 1, 1, 1));
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline()) {
      assertThrows(BackendFailure.class, () -> manager.admit("alpha", scope,
          new BudgetManager.Reservation(2048, 1, 1, 1)));
      assertEquals(0, manager.snapshot().reservedBytes());
    }
  }

  @Test
  void manifestCandidatePayloadConsumesTheRequestReadByteBudget() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    var readLimits = new BudgetManager.ReadLimits(100, 1024, 100, 8, 8);
    var candidateAndReturnedCost = new StoragePage.Cost(0, 512, 1,
        Map.of(StoragePage.Observation.MANIFEST_CANDIDATE_BYTES, 513L));
    try (var scope = RequestScope.withoutDeadline();
        var account = manager.admit("alpha", scope, MEMORY, readLimits)) {
      account.chargeCandidateRead(513);
      assertThrows(BackendFailure.class, () -> account.charge(candidateAndReturnedCost),
          "candidate payload and returned cells share the bounded request read-byte budget");
    }
  }

  @Test
  void internalPointReadsShareBothPointAndReadByteLimits() throws Exception {
    var manager = new BudgetManager(GLOBAL, Map.of("alpha", GROUP), REQUEST);
    try (var scope = RequestScope.withoutDeadline();
        var account = manager.admit("alpha", scope, MEMORY, new BudgetManager.ReadLimits(100, 1024, 100, 8, 2))) {
      account.chargeInternalPointRead(512);
      account.chargeInternalPointRead(512);
      assertEquals(2, account.pointReads());
      assertThrows(BackendFailure.class, () -> account.chargeInternalPointRead(1));
    }
  }
}
