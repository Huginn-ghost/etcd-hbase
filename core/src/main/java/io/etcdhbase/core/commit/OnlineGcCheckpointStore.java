package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Stores online GC progress in a key namespace separate from Compact's physical completion
 * checkpoints. The encoded progress contract is shared; online completion is not.
 */
public final class OnlineGcCheckpointStore {
  private static final int MAX_ATTEMPTS = 8;
  private static final int MAX_GROUP_BYTES = 255;
  private static final byte[] IDENTITY_PREFIX = {'O', 'G', 'C', 1};

  private final SystemRecordStore records;

  public OnlineGcCheckpointStore(SystemRecordStore records) {
    this.records = Objects.requireNonNull(records, "records");
  }

  /** Claims or resumes one online domain/bucket under the proposed owner and Compact bounds. */
  public CompletableFuture<GcCheckpointStore.Claim> claim(GcCheckpoint proposed, RequestScope scope) {
    Objects.requireNonNull(proposed, "proposed");
    Objects.requireNonNull(scope, "scope");
    if (proposed.phase() != GcCheckpoint.Phase.FENCING || proposed.exhausted()
        || proposed.position().afterIdentity().isPresent() || proposed.fencePosition().afterIdentity().isPresent()
        || proposed.completedPages() != 0 || proposed.sweep() != 0 || proposed.pendingRecords() != 0
        || !proposed.completion().equals(GcCheckpoint.Completion.none()) || proposed.proof().isPresent()) {
      throw new IllegalArgumentException("an online GC lease proposal must start with an empty fence pass");
    }
    return claim(proposed, scope, 0);
  }

  private CompletableFuture<GcCheckpointStore.Claim> claim(
      GcCheckpoint proposed, RequestScope scope, int attempt) {
    if (attempt >= MAX_ATTEMPTS) {
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
    }
    ByteKey key = identity(proposed.tableGroupId(), proposed.domain(), proposed.bucket());
    return records.read(SystemRecordType.RECOVERY_CHECKPOINT, key, scope).thenCompose(found -> {
      if (found.isEmpty()) {
        ByteKey value = proposed.encode();
        return records.createIfAbsent(SystemRecordType.RECOVERY_CHECKPOINT, key, value, scope)
            .thenCompose(created -> switch (created) {
              case CREATED -> CompletableFuture.completedFuture(new GcCheckpointStore.Held(proposed, value));
              case ALREADY_PRESENT, CONFLICT -> claim(proposed, scope, attempt + 1);
            });
      }
      GcCheckpoint observed = decode(found.orElseThrow());
      proposed.requireSameShard(observed);
      if (observed.maintenanceEpoch() > proposed.maintenanceEpoch()
          || observed.plan().generation() > proposed.plan().generation()
          || observed.plan().safeSequence() > proposed.plan().safeSequence()
          || observed.plan().safeRevision() > proposed.plan().safeRevision()) {
        return CompletableFuture.completedFuture(new GcCheckpointStore.Superseded(observed));
      }
      GcCheckpoint takeover = proposed.resumeFrom(observed);
      if (takeover.equals(observed)) {
        return CompletableFuture.completedFuture(new GcCheckpointStore.Held(observed, found.orElseThrow()));
      }
      return records.compareAndSet(SystemRecordType.RECOVERY_CHECKPOINT, key,
              Optional.of(found.orElseThrow()), takeover.encode(), scope)
          .thenCompose(updated -> updated
              ? CompletableFuture.completedFuture(new GcCheckpointStore.Held(takeover, takeover.encode()))
              : claim(proposed, scope, attempt + 1));
    });
  }

  /** Advances only the exact checkpoint version acquired by this worker. */
  public CompletableFuture<Boolean> advance(GcCheckpointStore.Held acquired,
      SystemRecordClosure.Page page, RequestScope scope) {
    Objects.requireNonNull(acquired, "acquired");
    Objects.requireNonNull(page, "page");
    Objects.requireNonNull(scope, "scope");
    GcCheckpoint previous = acquired.checkpoint();
    if (!previous.encode().equals(acquired.exactBytes())) {
      throw new IllegalArgumentException("online checkpoint receipt bytes mismatch");
    }
    GcCheckpoint next = previous.after(page);
    requireCursorShard(next);
    return records.compareAndSet(SystemRecordType.RECOVERY_CHECKPOINT,
        identity(next.tableGroupId(), next.domain(), next.bucket()),
        Optional.of(acquired.exactBytes()), next.encode(), scope);
  }

  public CompletableFuture<Optional<GcCheckpoint>> read(String tableGroupId,
      SystemRecordClosure.Domain domain, int bucket, RequestScope scope) {
    ByteKey key = identity(tableGroupId, domain, bucket);
    return records.read(SystemRecordType.RECOVERY_CHECKPOINT, key, scope).thenApply(found ->
        found.map(encoded -> {
          GcCheckpoint checkpoint = decode(encoded);
          if (!checkpoint.tableGroupId().equals(tableGroupId)
              || checkpoint.domain() != domain || checkpoint.bucket() != bucket) {
            throw new IllegalArgumentException("online GC checkpoint row identity mismatch");
          }
          return checkpoint;
        }));
  }

  private GcCheckpoint decode(ByteKey encoded) {
    GcCheckpoint checkpoint = GcCheckpoint.decode(encoded);
    requireCursorShard(checkpoint);
    return checkpoint;
  }

  private void requireCursorShard(GcCheckpoint checkpoint) {
    checkpoint.proof().ifPresent(proof -> {
      if (records.bucket(checkpoint.domain().recordType(), proof.target()) != checkpoint.bucket()
          || proof.stage().preparation() && (checkpoint.domain() != SystemRecordClosure.Domain.INVOCATION
              || proof.bucket() != 0 || proof.afterIdentity().isPresent() || proof.sequence() != 0)
          || proof.afterIdentity().filter(identity -> records.bucket(proof.stage().source(), identity)
              != proof.bucket()).isPresent()) {
        throw new IllegalArgumentException("online GC proof cursor belongs to another bucket");
      }
    });
    for (var position : List.of(checkpoint.position(), checkpoint.fencePosition())) {
      position.afterIdentity().ifPresent(identity -> {
        if (records.bucket(checkpoint.domain().recordType(), identity) != checkpoint.bucket()) {
          throw new IllegalArgumentException("online GC cursor belongs to another bucket");
        }
      });
    }
  }

  static ByteKey identity(String group, SystemRecordClosure.Domain domain, int bucket) {
    Objects.requireNonNull(group, "tableGroupId");
    Objects.requireNonNull(domain, "domain");
    byte[] encodedGroup = group.getBytes(StandardCharsets.UTF_8);
    if (group.isBlank() || encodedGroup.length > MAX_GROUP_BYTES || bucket < 0 || bucket >= 65_536) {
      throw new IllegalArgumentException("invalid online GC checkpoint identity");
    }
    return ByteKey.copyOf(ByteBuffer.allocate(IDENTITY_PREFIX.length + 1 + encodedGroup.length + 8)
        .put(IDENTITY_PREFIX).put((byte) encodedGroup.length).put(encodedGroup)
        .putInt(domain.recordType().id()).putInt(bucket).array());
  }
}
