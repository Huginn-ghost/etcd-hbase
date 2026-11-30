package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Adds the online maintenance collection path without changing Compact's physical closure
 * contract. Online checkpoints and completion are owned by the online scheduler.
 */
public interface OnlineSystemRecordClosure extends SystemRecordClosure {
  /** Collects one bounded page for the online maintenance schedule. */
  CompletableFuture<Page> collectOnline(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      Optional<Proof> proof, int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope);
}
