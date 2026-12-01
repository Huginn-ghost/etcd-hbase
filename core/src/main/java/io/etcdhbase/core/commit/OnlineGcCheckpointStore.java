package io.etcdhbase.core.commit;

import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Uses the shared checkpoint CAS protocol in an isolated online-GC row namespace. */
public final class OnlineGcCheckpointStore {
  private final GcCheckpointStore checkpoints;

  public OnlineGcCheckpointStore(SystemRecordStore records) {
    checkpoints = GcCheckpointStore.forOnlineGc(records);
  }

  /** Claims or resumes one online domain/bucket under the proposed owner and Compact bounds. */
  public CompletableFuture<GcCheckpointStore.Claim> claim(GcCheckpoint proposed, RequestScope scope) {
    return checkpoints.claim(proposed, scope);
  }

  /** Advances only the exact checkpoint version acquired by this worker. */
  public CompletableFuture<Boolean> advance(GcCheckpointStore.Held acquired,
      SystemRecordClosure.Page page, RequestScope scope) {
    return checkpoints.advance(acquired, page, scope);
  }

  public CompletableFuture<Optional<GcCheckpoint>> read(String tableGroupId,
      SystemRecordClosure.Domain domain, int bucket, RequestScope scope) {
    return checkpoints.read(tableGroupId, domain, bucket, scope);
  }
}
