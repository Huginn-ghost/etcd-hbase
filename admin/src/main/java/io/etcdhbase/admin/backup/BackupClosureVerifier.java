package io.etcdhbase.admin.backup;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** Read-only, table-group-bound verification of the roots included at one frozen cut. */
@FunctionalInterface
public interface BackupClosureVerifier {
  CompletableFuture<ByteKey> verify(Request request, RequestScope scope);

  /** Identity and watermarks are sourced from the persisted operation, never from a caller. */
  record Request(UUID operationId, long generation, String tableGroupId, ByteKey profileFingerprint,
      String ownerInstance, long ownerEpoch, long sequence, long revision) {
    public Request {
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(tableGroupId, "tableGroupId");
      Objects.requireNonNull(profileFingerprint, "profileFingerprint");
      Objects.requireNonNull(ownerInstance, "ownerInstance");
      if (generation <= 0 || tableGroupId.isBlank() || profileFingerprint.length() != 32
          || ownerInstance.isBlank() || ownerEpoch <= 0 || sequence < 0 || revision < 0) {
        throw new IllegalArgumentException("invalid backup closure verification request");
      }
    }
  }
}
