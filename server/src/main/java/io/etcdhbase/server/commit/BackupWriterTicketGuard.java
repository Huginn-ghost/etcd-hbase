package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService.OwnerToken;
import io.etcdhbase.core.request.RequestScope;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Server worker entry point for the shared durable ticket lifecycle. */
final class BackupWriterTicketGuard {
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
}
