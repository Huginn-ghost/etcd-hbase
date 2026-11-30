package io.etcdhbase.server.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.CommitOwnerService.OwnerToken;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.HistoryGcCheckpoint;
import io.etcdhbase.core.commit.HistoryGcCheckpointStore;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.request.RequestScope;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Constant-memory fold of every shard receipt for one frozen operation and maintenance owner. */
final class PhysicalGcReceiptScan {
  private static final SystemRecordClosure.Domain[] DOMAINS = SystemRecordClosure.Domain.values();
  record Receipt(ByteKey encoded, long revision, long sequence) {}

  private final String group;
  private final CompactionOperation target;
  private final OwnerToken owner;
  private final long authorization;
  private final GcCheckpoint.RegistryBinding registries;
  private final HistoryGcCheckpointStore history;
  private final GcCheckpointStore system;
  private final int historyBuckets;
  private final int systemBuckets;
  private final MessageDigest digest;
  private int position;
  private long revision = Long.MAX_VALUE;
  private long sequence = Long.MAX_VALUE;

  PhysicalGcReceiptScan(String group, CompactionOperation target, OwnerToken owner, long authorization,
      GcCheckpoint.RegistryBinding registries, HistoryGcCheckpointStore history, GcCheckpointStore system,
      int historyBuckets, int systemBuckets) {
    this.group = group;
    this.target = target;
    this.owner = owner;
    this.authorization = authorization;
    this.registries = registries;
    this.history = history;
    this.system = system;
    this.historyBuckets = historyBuckets;
    this.systemBuckets = systemBuckets;
    try { digest = MessageDigest.getInstance("SHA-256"); }
    catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
  }

  CompactionOperation target() { return target; }
  OwnerToken owner() { return owner; }
  long authorization() { return authorization; }

  CompletableFuture<Optional<Receipt>> readNext(RequestScope scope) {
    if (complete()) throw new IllegalStateException("all physical receipts have already been checked");
    if (position < historyBuckets) {
      return history.read(position, scope).thenApply(found -> found.flatMap(this::historyReceipt));
    }
    int shard = position - historyBuckets;
    return system.read(group, DOMAINS[shard / systemBuckets], shard % systemBuckets, scope)
        .thenApply(found -> found.flatMap(this::systemReceipt));
  }

  /** Called only after the enclosing page's actual producers and cleanup have drained. */
  void accept(Receipt receipt) {
    digest.update(ByteBuffer.allocate(2 * Integer.BYTES)
        .putInt(position < historyBuckets ? 0 : 1 + (position - historyBuckets) / systemBuckets)
        .putInt(position < historyBuckets ? position : (position - historyBuckets) % systemBuckets).array());
    digest.update(receipt.encoded().bytes());
    revision = Math.min(revision, receipt.revision());
    sequence = Math.min(sequence, receipt.sequence());
    position++;
  }

  boolean complete() { return position == historyBuckets + systemBuckets * DOMAINS.length; }

  /** Finalizes the digest; the maintenance cycle releases this scan before publishing it. */
  PhysicalCompactionSummary finish() {
    if (!complete()) throw new IllegalStateException("physical receipt set is incomplete");
    return new PhysicalCompactionSummary(target.id(), generation(), owner.epoch(), authorization,
        target.revision(), target.baseSequence(), revision, sequence, registries, historyBuckets,
        systemBuckets, PhysicalCompactionSummary.allDomains(), ByteKey.copyOf(digest.digest()));
  }

  private Optional<Receipt> historyReceipt(HistoryGcCheckpoint checkpoint) {
    if (!checkpoint.profile().equals(registries.profile())
        || !checkpoint.registryIdentity().equals(registries.kvIdentity())
        || checkpoint.bucketCount() != historyBuckets) {
      throw new IllegalArgumentException("history receipt binding differs");
    }
    if (checkpoint.ownerEpoch() > owner.epoch() || checkpoint.generation() != generation()
        || !checkpoint.operationId().equals(target.id()) || checkpoint.completedGeneration() != generation()
        || checkpoint.completedRevision() < target.revision()
        || checkpoint.completedSequence() < target.baseSequence()) return Optional.empty();
    return Optional.of(new Receipt(checkpoint.encode(), checkpoint.completedRevision(), checkpoint.completedSequence()));
  }

  private Optional<Receipt> systemReceipt(GcCheckpoint checkpoint) {
    if (!checkpoint.plan().registries().equals(registries) || checkpoint.bucketCount() != systemBuckets) {
      throw new IllegalArgumentException("system receipt binding differs");
    }
    // Completed facts survive a later fence pass and owner takeover; publishing still fences
    // the current owner. A receipt from a future owner or another operation is never accepted.
    if (checkpoint.maintenanceEpoch() > owner.epoch() || checkpoint.plan().generation() != generation()
        || !checkpoint.plan().operationId().equals(target.id())
        || checkpoint.completion().generation() != generation()
        || !checkpoint.completion().covers(target.revision(), target.baseSequence())) return Optional.empty();
    return Optional.of(new Receipt(checkpoint.encode(), checkpoint.completion().revision(), checkpoint.completion().sequence()));
  }

  private long generation() { return Math.addExact(target.controlVersion(), 1); }
}
