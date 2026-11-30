package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import java.nio.ByteBuffer;
import java.util.Objects;

/** Immutable all-domain receipt, published only by an owner-fenced control-row CAS. */
public record PhysicalCompactionSummary(InvocationId operationId, long generation, long ownerEpoch,
    long authorizationGeneration, long targetRevision, long targetSequence,
    long completedRevision, long completedSequence, GcCheckpoint.RegistryBinding registries,
    int historyBuckets, int systemBuckets, long domainMask, ByteKey receiptsDigest) {
  private static final int FORMAT = 1;
  public static final int ENCODED_BYTES = 204;

  public PhysicalCompactionSummary {
    Objects.requireNonNull(operationId, "operationId");
    Objects.requireNonNull(registries, "registries");
    Objects.requireNonNull(receiptsDigest, "receiptsDigest");
    if (generation <= 0 || ownerEpoch <= 0 || authorizationGeneration < 0
        || targetRevision < 0 || targetSequence < 0 || completedRevision < targetRevision
        || completedSequence < targetSequence || historyBuckets < 1 || historyBuckets > 65_536
        || systemBuckets < 1 || systemBuckets > 65_536
        || domainMask != allDomains() || receiptsDigest.length() != 32) {
      throw new IllegalArgumentException("invalid physical Compact summary");
    }
  }

  public static long allDomains() {
    return (1L << SystemRecordClosure.Domain.values().length) - 1;
  }

  /** A later operation must dominate the requested operation in every bound and binding. */
  public boolean covers(CompactionOperation target, GcCheckpoint.RegistryBinding expected,
      int expectedHistoryBuckets, int expectedSystemBuckets) {
    long requestedGeneration = Math.addExact(target.controlVersion(), 1);
    return target.stage() == CompactionOperation.Stage.LOGICAL && registries.equals(expected)
        && registries.profile().equals(target.profile()) && historyBuckets == expectedHistoryBuckets
        && systemBuckets == expectedSystemBuckets
        && generation >= requestedGeneration
        && (generation != requestedGeneration || operationId.equals(target.id()))
        && targetRevision >= target.revision() && targetSequence >= target.baseSequence();
  }

  public ByteKey encode() {
    var output = ByteBuffer.allocate(ENCODED_BYTES).putInt(FORMAT).put(operationId.bytes())
        .putLong(generation).putLong(ownerEpoch).putLong(authorizationGeneration)
        .putLong(targetRevision).putLong(targetSequence).putLong(completedRevision).putLong(completedSequence)
        .put(registries.profile().bytes()).put(registries.kvIdentity().bytes())
        .put(registries.eventIdentity().bytes()).put(registries.eventNamespace().bytes())
        .putInt(historyBuckets).putInt(systemBuckets).putLong(domainMask).put(receiptsDigest.bytes());
    return ByteKey.copyOf(output.array());
  }

  public static PhysicalCompactionSummary decode(ByteKey bytes) {
    if (bytes.length() != ENCODED_BYTES) throw new IllegalArgumentException("invalid physical summary size");
    var input = ByteBuffer.wrap(bytes.bytes());
    if (input.getInt() != FORMAT) throw new IllegalArgumentException("unknown physical summary format");
    var operation = InvocationId.fromBytes(read(input, 16).bytes());
    long generation = input.getLong();
    long epoch = input.getLong();
    long authorization = input.getLong();
    long revision = input.getLong();
    long sequence = input.getLong();
    long completedRevision = input.getLong();
    long completedSequence = input.getLong();
    var registries = new GcCheckpoint.RegistryBinding(read(input, 32), read(input, 16),
        read(input, 16), read(input, 16));
    return new PhysicalCompactionSummary(operation, generation, epoch, authorization, revision, sequence,
        completedRevision, completedSequence, registries, input.getInt(), input.getInt(), input.getLong(), read(input, 32));
  }

  private static ByteKey read(ByteBuffer input, int length) {
    var bytes = new byte[length];
    input.get(bytes);
    return ByteKey.copyOf(bytes);
  }
}
