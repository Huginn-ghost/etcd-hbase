package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.AsyncTableBuilder;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.junit.jupiter.api.Test;

class HBaseWriterTicketStoreTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  @SuppressWarnings("unchecked")
  void durableTicketCoversPinMutationAndFreezeRejectsNewWatchRootMutation() {
    var connection = mock(AsyncConnection.class);
    AsyncTableBuilder<AdvancedScanResultConsumer> builder = mock(AsyncTableBuilder.class);
    AsyncTable<AdvancedScanResultConsumer> table = mock(AsyncTable.class);
    var binding = new SystemTableBinding(TableName.valueOf("ticket_store"), new byte[] {'s'},
        "ticket-group", "ticket-salt", new HashSaltStrategy());
    when(connection.getTableBuilder(binding.table())).thenReturn(builder);
    when(builder.setOperationTimeout(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(builder);
    when(builder.setRpcTimeout(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(builder);
    when(builder.setReadRpcTimeout(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(builder);
    when(builder.setScanTimeout(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(builder);
    when(builder.build()).thenReturn(table);

    var backend = new CompletableFuture<CheckAndMutateResult>();
    doReturn(backend).when(table).checkAndMutate(any(CheckAndMutate.class));
    var records = new HBaseSystemRecordStore(connection, binding,
        true, true, true, true, true, true, true);
    var control = new MemoryControl(readyState());
    records.installBackupWriterControl(control);

    try (RequestScope writerScope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var first = records.createIfAbsent(SystemRecordType.SNAPSHOT_PIN,
          ByteKey.copyOf(new byte[] {1}), ByteKey.copyOf(new byte[] {2}), writerScope);
      assertEquals(1, control.state.get().backupWriterTickets().size(),
          "writer admission must be durable before the HBase producer starts");

      var operationId = UUID.fromString("00000000-0000-0000-0000-000000000071");
      mutate(control, state -> state.beginBackupMaintenance(operationId));
      assertTrue(control.state.get().backupMaintenanceFence().orElseThrow().admissionClosed());
      try (RequestScope rejectedScope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
        assertThrows(CompletionException.class, () -> records.createIfAbsent(
            SystemRecordType.EVENT_REVISION_INDEX, ByteKey.copyOf(new byte[] {3}),
            ByteKey.copyOf(new byte[] {4}), rejectedScope).join());
      }
      verify(table, times(1)).checkAndMutate(any(CheckAndMutate.class));
      assertEquals(1, control.state.get().backupWriterTickets().size(),
          "freeze waits for the already admitted physical HBase operation");

      backend.complete(new CheckAndMutateResult(true, null));
      assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED, first.join());
      assertTrue(control.state.get().backupWriterTickets().isEmpty(),
          "the ticket is released only after the physical producer completes");
    }
  }

  private static CommitState readyState() {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(PROFILE, 1).claimOwner("owner", 10, 50)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  private static void mutate(MemoryControl control,
      java.util.function.UnaryOperator<CommitState> transition) {
    CommitState observed = control.state.get();
    try (var scope = RequestScope.withoutDeadline()) {
      assertTrue(control.compareAndSet(new ControlSnapshot(observed, control.token(observed)),
          transition.apply(observed), scope).join());
    }
  }

  private static final class MemoryControl implements CommitControlStore {
    private final AtomicReference<CommitState> state;
    private MemoryControl(CommitState initial) { state = new AtomicReference<>(initial); }

    @Override public Optional<String> tableGroupId() { return Optional.of("ticket-group"); }

    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      CommitState current = state.get();
      return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(current, token(current))));
    }

    @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState,
        RequestScope scope) {
      return CompletableFuture.failedFuture(new UnsupportedOperationException());
    }

    @Override public CompletableFuture<Boolean> compareAndSet(ControlSnapshot observed,
        CommitState replacement, RequestScope scope) {
      if (state.get() != observed.state()) return CompletableFuture.completedFuture(false);
      state.set(replacement);
      return CompletableFuture.completedFuture(true);
    }

    private byte[] token(CommitState current) {
      return java.nio.ByteBuffer.allocate(Long.BYTES).putLong(current.stateVersion()).array();
    }
  }
}
