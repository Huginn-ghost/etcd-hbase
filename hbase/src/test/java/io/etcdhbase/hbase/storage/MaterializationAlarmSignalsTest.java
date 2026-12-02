package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.membership.MaintenanceAlarmWriter;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.ipc.RemoteException;
import org.junit.jupiter.api.Test;

class MaterializationAlarmSignalsTest {
  private static final String SPACE_LIMITING_EXCEPTION =
      "org.apache.hadoop.hbase.quotas.SpaceLimitingException";
  private static final byte[] ROW = {1, 2, 3};

  @Test
  void recordsNospaceOnlyForExactRemoteSpaceLimitAndPreservesWriteFailure() {
    var remote = new RemoteException(SPACE_LIMITING_EXCEPTION, "quota rejected the write");
    var original = new BackendFailure(BackendFailure.Category.UNAVAILABLE, remote);
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };

    try (var scope = RequestScope.withoutDeadline()) {
      var propagated = MaterializationAlarmSignals.<Void>propagateWriteFailure(
          original, ROW, Optional.of(writer), scope);
      var failure = assertThrows(CompletionException.class, propagated::join);
      assertSame(original, failure.getCause());
    }

    assertEquals(MaintenanceAlarm.Type.NOSPACE, recorded.get().type());
    assertEquals("hbase.m2.materialization_write", recorded.get().evidenceSource());
    assertEquals(MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES,
        recorded.get().evidenceFingerprint().length());
  }

  @Test
  void doesNotRecordOrdinaryIoTransientBudgetOrDifferentRemoteFailures() {
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };
    List<Throwable> failures = List.of(
        new BackendFailure(BackendFailure.Category.PERMISSION),
        new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT),
        new BackendFailure(BackendFailure.Category.UNAVAILABLE, new IOException("disk I/O")),
        new RemoteException("org.apache.hadoop.hbase.quotas.OtherQuotaException", "rejected"),
        new IOException("org.apache.hadoop.hbase.quotas.SpaceLimitingException"));

    try (var scope = RequestScope.withoutDeadline()) {
      for (Throwable original : failures) {
        var propagated = MaterializationAlarmSignals.<Void>propagateWriteFailure(
            original, ROW, Optional.of(writer), scope);
        var failure = assertThrows(CompletionException.class, propagated::join);
        assertSame(original, failure.getCause());
      }
    }

    assertNull(recorded.get());
  }

  @Test
  void recordsCorruptWhenThePersistedRowIntegrityCheckRejectsData() {
    var binding = new StorageTableBinding(TableName.valueOf("group_kv"), new byte[] {'d'},
        StorageTableBinding.Layout.NATIVE, new HashSaltStrategy());
    var corruptRow = Result.create(List.of(new KeyValue(ROW, new byte[] {'d'},
        new byte[] {'x'}, 1L, new byte[] {1})));
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };

    try (var scope = RequestScope.withoutDeadline()) {
      var observed = MaterializationAlarmSignals.<String>observeIntegrity(
          () -> {
            HBaseMaterializationStore.validateQualifiers(
                binding, corruptRow, RowFenceMessages.RowKind.NATIVE);
            return "valid";
          }, ROW, Optional.of(writer), scope);
      var failure = assertThrows(CompletionException.class, observed::join);
      assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

    assertEquals(MaintenanceAlarm.Type.CORRUPT, recorded.get().type());
    assertEquals("hbase.m2.row_integrity", recorded.get().evidenceSource());
  }

  @Test
  void retiredFenceRejectionDoesNotCreateCorruptionAlarm() {
    var retired = new IllegalStateException(
        "retired row guard permanently rejects late materialization");
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };

    try (var scope = RequestScope.withoutDeadline()) {
      var observed = MaterializationAlarmSignals.<String>observeIntegrity(
          () -> { throw retired; }, ROW, Optional.of(writer), scope);
      var failure = assertThrows(CompletionException.class, observed::join);
      assertSame(retired, failure.getCause());
    }

    assertNull(recorded.get());
  }

  @Test
  void unrelatedIllegalArgumentDoesNotCreateCorruptionAlarm() {
    var invalidRequest = new IllegalArgumentException("invalid materialization request");
    var recorded = new AtomicReference<MaintenanceAlarm>();
    MaintenanceAlarmWriter writer = (alarm, scope) -> {
      recorded.set(alarm);
      return CompletableFuture.completedFuture(alarm);
    };

    try (var scope = RequestScope.withoutDeadline()) {
      var observed = MaterializationAlarmSignals.<String>observeIntegrity(
          () -> { throw invalidRequest; }, ROW, Optional.of(writer), scope);
      var failure = assertThrows(CompletionException.class, observed::join);
      assertSame(invalidRequest, failure.getCause());
    }

    assertNull(recorded.get());
  }

  @Test
  void alarmWriteFailureDoesNotReplaceTheOriginalQuotaFailure() {
    var remote = new RemoteException(SPACE_LIMITING_EXCEPTION, "quota rejected the write");
    var original = new BackendFailure(BackendFailure.Category.UNAVAILABLE, remote);
    var alarmFailure = new IllegalStateException("alarm store unavailable");
    MaintenanceAlarmWriter writer = (alarm, scope) -> CompletableFuture.failedFuture(alarmFailure);

    try (var scope = RequestScope.withoutDeadline()) {
      var propagated = MaterializationAlarmSignals.<Void>propagateWriteFailure(
          original, ROW, Optional.of(writer), scope);
      var failure = assertThrows(CompletionException.class, propagated::join);
      assertSame(original, failure.getCause());
      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure.getCause()).category());
      assertSame(alarmFailure, original.getSuppressed()[0]);
    }
  }
}
