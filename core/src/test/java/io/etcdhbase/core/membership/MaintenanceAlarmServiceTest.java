package io.etcdhbase.core.membership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class MaintenanceAlarmServiceTest {
  @Test
  void keepsOneImmutableAlarmAcrossDuplicateAndDistinctEvidence() {
    var store = new InMemoryAlarmStore();
    var service = new MaintenanceAlarmService(store);
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      var first = alarm(MaintenanceAlarm.Type.CORRUPT, 1);
      var repeated = alarm(MaintenanceAlarm.Type.CORRUPT, 1);
      var distinct = alarm(MaintenanceAlarm.Type.CORRUPT, 2);

      assertEquals(first, service.record(first, scope).join());
      assertEquals(first, service.record(repeated, scope).join());
      assertEquals(first, service.record(distinct, scope).join());
      assertEquals(1, store.records.size());
      assertEquals(first, store.records.get(MaintenanceAlarm.Type.CORRUPT));
    }
  }

  @Test
  void resolvesAnUnknownCreateAcknowledgementByReadingThePersistedWinner() {
    var store = new InMemoryAlarmStore();
    store.failAfterNextCreate = true;
    var service = new MaintenanceAlarmService(store);
    var proposed = alarm(MaintenanceAlarm.Type.NOSPACE, 3);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      assertEquals(proposed, service.record(proposed, scope).join());
      assertEquals(1, store.createCalls);
      assertEquals(1, store.readCalls);
    }
  }

  @Test
  void leavesUnknownWhenExactReadbackFindsNoDurableAlarm() {
    var store = new InMemoryAlarmStore();
    store.failBeforeNextCreate = true;
    var service = new MaintenanceAlarmService(store);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      var failure = assertThrows(CompletionException.class,
          () -> service.record(alarm(MaintenanceAlarm.Type.CORRUPT, 4), scope).join());
      assertEquals(BackendFailure.Category.UNKNOWN,
          ((BackendFailure) CompletionFailures.unwrapCompletion(failure)).category());
      assertEquals(0, store.records.size());
    }
  }

  @Test
  void preservesPermissionDenialWithoutAttemptingReadback() {
    var store = new InMemoryAlarmStore();
    store.createFailure = new BackendFailure(BackendFailure.Category.PERMISSION);
    var service = new MaintenanceAlarmService(store);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(2))) {
      var failure = assertThrows(CompletionException.class,
          () -> service.record(alarm(MaintenanceAlarm.Type.CORRUPT, 5), scope).join());
      assertEquals(BackendFailure.Category.PERMISSION,
          ((BackendFailure) CompletionFailures.unwrapCompletion(failure)).category());
      assertEquals(0, store.readCalls);
    }
  }

  private static MaintenanceAlarm alarm(MaintenanceAlarm.Type type, int evidenceByte) {
    byte[] fingerprint = new byte[MaintenanceAlarm.EVIDENCE_FINGERPRINT_BYTES];
    fingerprint[0] = (byte) evidenceByte;
    return new MaintenanceAlarm(type, "test.fixture", ByteKey.copyOf(fingerprint), 100);
  }

  private static final class InMemoryAlarmStore implements MaintenanceAlarmStore {
    private final Map<MaintenanceAlarm.Type, MaintenanceAlarm> records =
        new EnumMap<>(MaintenanceAlarm.Type.class);
    private int createCalls;
    private int readCalls;
    private boolean failAfterNextCreate;
    private boolean failBeforeNextCreate;
    private BackendFailure createFailure;

    @Override
    public CompletableFuture<Optional<MaintenanceAlarm>> read(
        MaintenanceAlarm.Type type, RequestScope scope) {
      readCalls++;
      return CompletableFuture.completedFuture(Optional.ofNullable(records.get(type)));
    }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(
        MaintenanceAlarm alarm, RequestScope scope) {
      createCalls++;
      if (createFailure != null) return CompletableFuture.failedFuture(createFailure);
      if (failBeforeNextCreate) {
        failBeforeNextCreate = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      MaintenanceAlarm current = records.putIfAbsent(alarm.type(), alarm);
      if (current == null && failAfterNextCreate) {
        failAfterNextCreate = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      if (current == null) return CompletableFuture.completedFuture(CreateResult.CREATED);
      return CompletableFuture.completedFuture(current.equals(alarm)
          ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }
  }
}
