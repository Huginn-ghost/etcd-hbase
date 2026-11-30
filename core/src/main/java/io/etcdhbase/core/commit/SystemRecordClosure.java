package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.util.concurrent.CompletableFuture;
import java.util.Objects;
import java.util.Optional;

/**
 * Bucket-scoped execution port for bounded system-record closure collection.
 *
 * <p>§6.2 of the M5 design lists the retention rule for every domain. A domain becomes collectable
 * only after Compact, the protection floors, the exact root references and the remaining domains'
 * dependencies have all cleared. The storage adapter owns proof and retirement execution.
 */
public interface SystemRecordClosure {
  /** Installs the current owner/Compact fence across one bounded physical shard page. */
  CompletableFuture<Page> fence(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope);

  /** Starts a bucket page without an unfinished target proof. */
  default CompletableFuture<Page> collect(Domain domain, int bucket,
      Optional<ByteKey> afterIdentity, int maximumRecords, SystemRecordRetirement.Permit permit,
      RequestScope scope) {
    return collect(domain, bucket, afterIdentity, Optional.empty(), maximumRecords, permit, scope);
  }

  /** Collects one bucket, resuming the unfinished target's incoming-reference proof across all buckets. */
  CompletableFuture<Page> collect(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      Optional<Proof> proof, int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope);

  public enum ProofStage {
    TARGET(SystemRecordType.INVOCATION), INVOCATION(SystemRecordType.INVOCATION),
    DECISION(SystemRecordType.DECISION), INDEX(SystemRecordType.EVENT_REVISION_INDEX),
    MANIFEST(SystemRecordType.MANIFEST), RESULT(SystemRecordType.RESULT), AUXILIARY(SystemRecordType.AUXILIARY),
    PREPARATION_CANDIDATE(SystemRecordType.INVOCATION, true),
    PREPARATION_EVENT(SystemRecordType.INVOCATION, true),
    PREPARATION_RESULT(SystemRecordType.INVOCATION, true),
    PREPARATION_AUXILIARY(SystemRecordType.INVOCATION, true);

    private final SystemRecordType source;
    private final boolean preparation;
    ProofStage(SystemRecordType source) { this(source, false); }
    ProofStage(SystemRecordType source, boolean preparation) {
      this.source = source;
      this.preparation = preparation;
    }
    public SystemRecordType source() { return source; }
    public boolean preparation() { return preparation; }

    public ProofStage nextPreparationStage() {
      return switch (this) {
        case PREPARATION_CANDIDATE -> PREPARATION_EVENT;
        case PREPARATION_EVENT -> PREPARATION_RESULT;
        case PREPARATION_RESULT -> PREPARATION_AUXILIARY;
        default -> throw new IllegalStateException("preparation proof has no next stage");
      };
    }
  }

  /** Bounded source-scan progress, owned and fenced by the enclosing shard checkpoint. */
  public record Proof(ByteKey target, ByteKey digest, ProofStage stage, int bucket,
      Optional<ByteKey> afterIdentity, long revision, long sequence) {
    public Proof {
      Objects.requireNonNull(target, "target");
      Objects.requireNonNull(digest, "digest");
      Objects.requireNonNull(stage, "stage");
      Objects.requireNonNull(afterIdentity, "afterIdentity");
      if (target.length() == 0 || target.length() > GcCheckpoint.MAX_CURSOR_BYTES || digest.length() != 32
          || bucket < 0 || bucket >= 65_536 || revision < 0 || sequence < 0) {
        throw new IllegalArgumentException("invalid closure proof");
      }
      new GcCheckpoint.Position(afterIdentity);
    }
  }

  /** Record domains; each page independently checks the surviving reference graph. */
  public enum Domain {
    INVOCATION(SystemRecordType.INVOCATION),
    EVENT_INDEX(SystemRecordType.EVENT_REVISION_INDEX),
    RESULT(SystemRecordType.RESULT),
    CANDIDATE(SystemRecordType.CANDIDATE),
    MANIFEST(SystemRecordType.MANIFEST),
    DECISION(SystemRecordType.DECISION),
    EVENT(SystemRecordType.EVENT),
    AUXILIARY(SystemRecordType.AUXILIARY),
    LEASE_STATE(SystemRecordType.LEASE_STATE),
    LEASE_BINDING(SystemRecordType.LEASE_BINDING);

    private final SystemRecordType recordType;

    Domain(SystemRecordType recordType) { this.recordType = recordType; }

    public SystemRecordType recordType() { return recordType; }
  }

  /**
   * A bounded page and its remaining obligations under the frozen permit bounds. Pending counts
   * eligible protected, referenced or unconfirmed records; newer retained records are not pending.
   */
  public record Page(Domain domain, int examined, int retired, Optional<ByteKey> lastIdentity,
      boolean exhausted, int pending, Optional<Proof> proof) {
    public Page(Domain domain, int examined, int retired, Optional<ByteKey> lastIdentity,
        boolean exhausted, int pending) {
      this(domain, examined, retired, lastIdentity, exhausted, pending, Optional.empty());
    }

    public Page {
      Objects.requireNonNull(domain, "domain");
      Objects.requireNonNull(lastIdentity, "lastIdentity");
      Objects.requireNonNull(proof, "proof");
      if (examined < 0 || retired < 0 || pending < 0 || retired > examined || pending > examined - retired) {
        throw new IllegalArgumentException("invalid closure page counters");
      }
      if (exhausted && proof.isPresent() || !exhausted && lastIdentity.isEmpty() && proof.isEmpty()) {
        throw new IllegalArgumentException("an unfinished closure page must publish a resume point");
      }
    }
  }

}
