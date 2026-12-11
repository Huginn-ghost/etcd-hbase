package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService.OwnerToken;
import io.etcdhbase.core.request.RequestScope;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Server worker entry point for the shared durable ticket lifecycle. */
final class BackupWriterTicketGuard {
  static final String EVENT_HISTORY_BACKFILL_WORKER = "event-history-backfill";

  private BackupWriterTicketGuard() {}

  static <T> CompletableFuture<T> run(CommitControlStore control, String tableGroupId,
      OwnerToken owner, BackupWriterTicket.Kind kind, RequestScope scope,
      Function<RequestScope, CompletableFuture<T>> operation) {
    return BackupWriterTicketWork.run(control, tableGroupId, owner, kind, scope, operation);
  }

  static <T> CompletableFuture<T> run(CommitControlStore control, String tableGroupId,
      OwnerToken owner, BackupWriterTicket.Kind kind, UUID ticketId, RequestScope scope,
      Function<RequestScope, CompletableFuture<T>> operation) {
    return BackupWriterTicketWork.run(control, tableGroupId, owner, kind, ticketId, scope, operation);
  }

  static <T> CompletableFuture<T> runForWorker(CommitControlStore control, String tableGroupId,
      OwnerToken owner, BackupWriterTicket.Kind kind, String workerName, RequestScope scope,
      Function<RequestScope, CompletableFuture<T>> operation) {
    return BackupWriterTicketWork.runForWorker(control, tableGroupId, owner, kind,
        workerTicketId(tableGroupId, owner, kind, workerName), scope, operation);
  }

  static UUID workerTicketId(String tableGroupId, OwnerToken owner,
      BackupWriterTicket.Kind kind, String workerName) {
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(owner, "owner");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(workerName, "workerName");
    if (tableGroupId.isBlank() || workerName.isBlank()) {
      throw new IllegalArgumentException("table group and worker name are required");
    }
    String identity = "etcdhbase:backup-writer-worker:v1:"
        + tableGroupId.length() + ":" + tableGroupId + ":" + kind.name() + ":"
        + workerName.length() + ":" + workerName + ":"
        + owner.instance().length() + ":" + owner.instance() + ":" + owner.epoch();
    return UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8));
  }
}
