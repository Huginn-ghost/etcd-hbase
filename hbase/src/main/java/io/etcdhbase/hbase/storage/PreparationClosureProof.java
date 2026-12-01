package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuxiliaryReference;
import io.etcdhbase.core.commit.EventReference;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.ManifestCandidateReference;
import io.etcdhbase.core.commit.ManifestChildReference;
import io.etcdhbase.core.commit.ManifestDirectoryPage;
import io.etcdhbase.core.commit.ManifestPage;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.EventDirectoryPage;
import io.etcdhbase.core.commit.EventPage;
import io.etcdhbase.core.commit.PreparedEvent;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.AuxiliaryDirectory;
import io.etcdhbase.core.commit.AuxiliaryPage;
import io.etcdhbase.core.commit.AuxiliaryRecordReference;
import io.etcdhbase.core.commit.PreparedAuxiliaryRecord;
import io.etcdhbase.core.commit.ResultDirectory;
import io.etcdhbase.core.commit.ResultPage;
import io.etcdhbase.core.commit.RetirementTombstone;
import io.etcdhbase.core.commit.SystemRecordClosure.Proof;
import io.etcdhbase.core.commit.SystemRecordClosure.ProofStage;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.ManifestMessages;
import io.etcdhbase.hbase.codec.ResultMessages;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Validates a sealed preparation in bounded, checkpointable ordinal steps. */
final class PreparationClosureProof {
  private static final int ITEMS_PER_PAGE = 1;
  private static final int MAX_READS = 32;
  private static final long MAX_BYTES = 48L << 20;
  private final SystemRecordStore records;
  private final Budget budget;
  private final PageBudget pageBudget;

  PreparationClosureProof(SystemRecordStore records) {
    this(records, new PageBudget());
  }

  PreparationClosureProof(SystemRecordStore records, PageBudget pageBudget) {
    this.records = java.util.Objects.requireNonNull(records, "records");
    this.budget = new Budget();
    this.pageBudget = java.util.Objects.requireNonNull(pageBudget, "pageBudget");
  }

  /** Bounds one invocation graph; PageBudget caps all such proofs in the enclosing GC page. */
  private static final class Budget {
    private int reads;
    private long bytes;
    private int items;

    private boolean reserveItem() {
      if (items == ITEMS_PER_PAGE) return false;
      items++;
      return true;
    }

    private boolean reserve(long maximumBytes) {
      if (reads == MAX_READS || bytes > MAX_BYTES - maximumBytes) return false;
      reads++;
      bytes += maximumBytes;
      return true;
    }
  }

  /** Aggregate read cap shared by all invocation proofs in one closure page. */
  static final class PageBudget {
    private final int maximumReads;
    private final long maximumBytes;
    private int reads;
    private long bytes;

    PageBudget() {
      this(MAX_READS, MAX_BYTES);
    }

    PageBudget(int maximumReads, long maximumBytes) {
      if (maximumReads < 1 || maximumBytes < 1) {
        throw new IllegalArgumentException("invalid preparation page budget");
      }
      this.maximumReads = maximumReads;
      this.maximumBytes = maximumBytes;
    }

    synchronized boolean reserve(long requestedBytes) {
      if (requestedBytes < 0) throw new IllegalArgumentException("negative preparation read bytes");
      if (reads >= maximumReads || requestedBytes > maximumBytes - bytes) return false;
      reads++;
      bytes = Math.addExact(bytes, requestedBytes);
      return true;
    }
  }

  /** Missing data is an unresolved obligation; a continuation is not a completeness receipt. */
  record Result(boolean complete, Optional<Proof> continuation, Optional<ByteKey> receipt) {}

  CompletableFuture<Result> verify(SystemRecordEntry entry, InvocationBinding binding,
      Optional<Proof> resume, RequestScope scope) {
    if (!entry.identity().equals(ByteKey.copyOf(binding.invocationId().bytes()))
        || !entry.value().equals(ByteKey.copyOf(InvocationMessages.encode(binding)))) {
      throw new IllegalArgumentException("preparation proof invocation does not match its row");
    }
    ByteKey rootKey = binding.manifestRoot().orElseThrow();
    return read(SystemRecordType.MANIFEST, rootKey, 1L << 20, scope).thenCompose(found -> {
      if (found.isEmpty()) return missing();
      ByteKey encodedRoot = found.orElseThrow();
      ManifestRoot root = ManifestMessages.decodeRoot(encodedRoot.bytes());
      if (!root.systemIdentity().equals(rootKey) || !root.transactionId().equals(binding.transactionId())
          || root.ownerEpoch() != binding.preparedOwnerEpoch() || root.baseSequence() != binding.baseSequence()
          || root.baseRevision() != binding.baseRevision()
          || root.resultReference().filter(reference -> !reference.identity().matches(binding)).isPresent()) {
        throw new IllegalArgumentException("manifest root differs from its invocation attempt");
      }
      ByteKey receipt = receipt(binding, encodedRoot);
      ByteKey digest = hash(receipt.bytes());
      Proof saved = resume.orElseGet(() -> new Proof(entry.identity(), digest,
          ProofStage.PREPARATION_CANDIDATE, 0, Optional.empty(), 0, 0));
      if (!saved.stage().preparation() || !saved.target().equals(entry.identity())
          || !saved.digest().equals(digest) || saved.bucket() != 0
          || saved.afterIdentity().isPresent() || saved.sequence() != 0) {
        throw new IllegalArgumentException("preparation closure checkpoint differs from its protected root");
      }
      return visit(root, entry.identity(), digest, saved.stage(), saved.revision(), scope)
          .thenApply(result -> result.complete()
              ? new Result(true, Optional.empty(), Optional.of(receipt)) : result);
    }).exceptionallyCompose(failure -> {
      var cause = io.etcdhbase.core.error.CompletionFailures.unwrapCompletion(failure);
      if (cause instanceof PageBudgetExhausted) return CompletableFuture.failedFuture(cause);
      if (cause instanceof BudgetExhausted) {
        // The root read has no digest-bound continuation yet. Stop before this invocation row
        // so the enclosing checkpoint can retry it with a fresh page budget.
        return CompletableFuture.failedFuture(new PageBudgetExhausted());
      }
      return CompletableFuture.failedFuture(failure);
    });
  }

  private CompletableFuture<Result> visit(ManifestRoot root, ByteKey target, ByteKey digest,
      ProofStage stage, long ordinal, RequestScope scope) {
    if (scope.isClosed() || scope.isDeadlineExceeded()) {
      return CompletableFuture.failedFuture(new IllegalStateException("preparation proof scope is inactive"));
    }
    long size = switch (stage) {
      case PREPARATION_CANDIDATE -> root.candidateCount();
      case PREPARATION_EVENT -> root.eventCount();
      case PREPARATION_RESULT -> root.resultReference().map(reference -> (long) reference.pageCount()).orElse(0L);
      case PREPARATION_AUXILIARY -> root.auxiliaryReference().map(AuxiliaryReference::itemCount).orElse(0L);
      default -> throw new IllegalArgumentException("invalid preparation proof stage");
    };
    if (ordinal > size) throw new IllegalArgumentException("preparation proof ordinal exceeds the root");
    if (ordinal == size) {
      if (stage == ProofStage.PREPARATION_AUXILIARY) {
        return CompletableFuture.completedFuture(new Result(true, Optional.empty(), Optional.empty()));
      }
      return visit(root, target, digest, stage.nextPreparationStage(), 0, scope);
    }
    if (!budget.reserveItem()) {
      return CompletableFuture.completedFuture(new Result(false, Optional.of(
          new Proof(target, digest, stage, 0, Optional.empty(), ordinal, 0)), Optional.empty()));
    }
    CompletableFuture<Boolean> checked = switch (stage) {
      case PREPARATION_CANDIDATE -> candidate(root, root.candidateDirectory().orElseThrow(), ordinal, scope);
      case PREPARATION_EVENT -> event(root, root.eventDirectory().orElseThrow(), ordinal, scope);
      case PREPARATION_RESULT -> result(root, Math.toIntExact(ordinal), scope);
      case PREPARATION_AUXILIARY -> auxiliary(root, ordinal, scope);
      default -> throw new IllegalArgumentException("invalid preparation proof stage");
    };
    return checked.thenComposeAsync(present -> present
        ? visit(root, target, digest, stage, ordinal + 1, scope) : missing())
        .exceptionallyCompose(failure -> {
          if (io.etcdhbase.core.error.CompletionFailures.unwrapCompletion(failure) instanceof BudgetExhausted) {
            return CompletableFuture.completedFuture(new Result(false, Optional.of(
                new Proof(target, digest, stage, 0, Optional.empty(), ordinal, 0)), Optional.empty()));
          }
          return CompletableFuture.failedFuture(failure);
        });
  }

  private CompletableFuture<Boolean> candidate(ManifestRoot root, ManifestChildReference ref,
      long index, RequestScope scope) {
    if (index < 0 || index >= ref.itemCount()) throw new IllegalArgumentException("candidate index outside directory");
    if (ref.level() == 0) {
      return read(SystemRecordType.MANIFEST, ref.identity(), ManifestPage.MAX_PAGE_BYTES, scope)
          .thenCompose(found -> {
        if (found.isEmpty()) return no();
        var page = ManifestMessages.decodePage(found.orElseThrow().bytes());
        if (!page.transactionId().equals(root.transactionId()) || !page.reference().equals(ref)) {
          throw new IllegalArgumentException("candidate page differs from its reference");
        }
        ManifestCandidateReference item = page.candidates().get(Math.toIntExact(index));
        return read(SystemRecordType.CANDIDATE, item.candidateIdentity(),
            PreparedCandidate.MAX_VALUE_BYTES + 16_384L, scope).thenApply(value -> value.map(encoded -> {
          var candidate = ManifestMessages.decodeCandidate(encoded.bytes());
          if (!candidate.transactionId().equals(root.transactionId()) || candidate.ownerEpoch() != root.ownerEpoch()
              || candidate.baseSequence() != root.baseSequence() || candidate.baseRevision() != root.baseRevision()
              || records.bucket(SystemRecordType.CANDIDATE, candidate.systemIdentity()) != item.bucket()
              || !candidate.systemIdentity().equals(item.candidateIdentity())
              || !candidate.record().key().equals(item.logicalKey())
              || !candidate.contentDigest().equals(item.candidateDigest())
              || !candidate.valueDigest().equals(item.valueDigest())
              || candidate.record().metadata().valueLength() != item.valueLength()
              || (candidate.record().metadata().state() == io.etcdhbase.core.storage.StorageMetadata.State.TOMBSTONE)
                  != item.tombstone()) {
            throw new IllegalArgumentException("candidate differs from its reference");
          }
          return true;
        }).orElse(false));
      });
    }
    return read(SystemRecordType.MANIFEST, ref.identity(), ManifestDirectoryPage.MAX_PAGE_BYTES, scope)
        .thenCompose(found -> {
      if (found.isEmpty()) return no();
      var directory = ManifestMessages.decodeDirectory(found.orElseThrow().bytes());
      if (!directory.transactionId().equals(root.transactionId()) || !directory.reference().equals(ref)) {
        throw new IllegalArgumentException("candidate directory differs from its reference");
      }
      long offset = index;
      for (var child : directory.children()) {
        if (offset < child.itemCount()) return candidate(root, child, offset, scope);
        offset -= child.itemCount();
      }
      throw new IllegalArgumentException("candidate directory has an item gap");
    });
  }

  private CompletableFuture<Boolean> event(ManifestRoot root, EventReference ref, long ordinal, RequestScope scope) {
    if (ordinal < ref.firstOrdinal() || ordinal > ref.lastOrdinal()) {
      throw new IllegalArgumentException("event ordinal outside directory");
    }
    if (ref.level() == 0) {
      return read(SystemRecordType.MANIFEST, ref.identity(), EventPage.MAX_PAGE_BYTES, scope).thenCompose(found -> {
        if (found.isEmpty()) return no();
        var page = ManifestMessages.decodeEventPage(found.orElseThrow().bytes());
        if (!page.transactionId().equals(root.transactionId()) || !page.reference().equals(ref)) {
          throw new IllegalArgumentException("event page differs from its reference");
        }
        var item = page.events().get(Math.toIntExact(ordinal - page.firstOrdinal()));
        return read(SystemRecordType.EVENT, item.identity(), PreparedEvent.MAX_EVENT_BYTES + 16_384L, scope)
            .thenApply(value -> value.map(encoded -> {
          var event = ManifestMessages.decodeEvent(encoded.bytes());
          if (!event.transactionId().equals(root.transactionId()) || event.ownerEpoch() != root.ownerEpoch()
              || event.baseSequence() != root.baseSequence() || event.baseRevision() != root.baseRevision()
              || event.ordinal() != ordinal || !event.systemIdentity().equals(item.identity())
              || !event.digest().equals(item.digest()) || event.retainedBytes() != item.encodedBytes()) {
            throw new IllegalArgumentException("event differs from its reference");
          }
          return true;
        }).orElse(false));
      });
    }
    return read(SystemRecordType.MANIFEST, ref.identity(), 1L << 20, scope)
        .thenCompose(found -> {
      if (found.isEmpty()) return no();
      var directory = ManifestMessages.decodeEventDirectory(found.orElseThrow().bytes());
      if (!directory.transactionId().equals(root.transactionId()) || !directory.reference().equals(ref)) {
        throw new IllegalArgumentException("event directory differs from its reference");
      }
      var child = directory.children().stream()
          .filter(item -> ordinal >= item.firstOrdinal() && ordinal <= item.lastOrdinal()).findFirst()
          .orElseThrow(() -> new IllegalArgumentException("event directory has an ordinal gap"));
      return event(root, child, ordinal, scope);
    });
  }

  private CompletableFuture<Boolean> result(ManifestRoot root, int index, RequestScope scope) {
    var ref = root.resultReference().orElseThrow();
    return read(SystemRecordType.RESULT, ResultDirectory.systemIdentity(ref.identity()), 1L << 20, scope)
        .thenCompose(found -> {
      if (found.isEmpty()) return no();
      ResultDirectory directory = ResultMessages.decodeDirectory(found.orElseThrow().bytes());
      if (!ref.matches(directory)) throw new IllegalArgumentException("result directory differs from its reference");
      var pageRef = directory.pages().get(index);
      return read(SystemRecordType.RESULT, ResultPage.systemIdentity(ref.identity(), index),
          ResultPage.MAX_PAYLOAD_BYTES + 16_384L, scope).thenApply(value -> value.map(encoded -> {
        var page = ResultMessages.decodePage(encoded.bytes());
        if (!pageRef.matches(page) || !page.systemIdentity().equals(ResultPage.systemIdentity(ref.identity(), index))) {
          throw new IllegalArgumentException("result page differs from its reference");
        }
        return true;
      }).orElse(false));
    });
  }

  private CompletableFuture<Boolean> auxiliary(ManifestRoot root, long ordinal, RequestScope scope) {
    var ref = root.auxiliaryReference().orElseThrow();
    return read(SystemRecordType.AUXILIARY, ref.identity(), 1L << 20, scope).thenCompose(found -> {
      if (found.isEmpty()) return no();
      var directory = ManifestMessages.decodeAuxiliaryDirectory(found.orElseThrow().bytes());
      if (!directory.transactionId().equals(root.transactionId()) || !directory.reference().equals(ref)) {
        throw new IllegalArgumentException("auxiliary directory differs from its reference");
      }
      var pageRef = directory.pages().stream()
          .filter(page -> ordinal >= page.firstOrdinal() && ordinal <= page.lastOrdinal()).findFirst()
          .orElseThrow(() -> new IllegalArgumentException("auxiliary directory has an ordinal gap"));
      return read(SystemRecordType.AUXILIARY, pageRef.identity(), AuxiliaryPage.MAX_PAGE_BYTES, scope)
          .thenCompose(storedPage -> {
        if (storedPage.isEmpty()) return no();
        var page = ManifestMessages.decodeAuxiliaryPage(storedPage.orElseThrow().bytes());
        if (!page.transactionId().equals(root.transactionId()) || !page.reference().equals(pageRef)) {
          throw new IllegalArgumentException("auxiliary page differs from its reference");
        }
        var recordRef = page.records().get(Math.toIntExact(ordinal - page.firstOrdinal()));
        return read(SystemRecordType.AUXILIARY, recordRef.identity(),
            PreparedAuxiliaryRecord.MAX_PAYLOAD_BYTES + 16_384L, scope).thenApply(stored -> stored.map(encoded -> {
          var record = ManifestMessages.decodeAuxiliaryRecord(encoded.bytes());
          if (!recordRef.matches(record) || !record.transactionId().equals(root.transactionId())
              || record.ownerEpoch() != root.ownerEpoch() || record.baseSequence() != root.baseSequence()
              || record.ordinal() != ordinal) {
            throw new IllegalArgumentException("auxiliary record differs from its reference");
          }
          return true;
        }).orElse(false));
      });
    });
  }

  private static CompletableFuture<Boolean> no() { return CompletableFuture.completedFuture(false); }
  private static CompletableFuture<Result> missing() {
    return CompletableFuture.completedFuture(new Result(false, Optional.empty(), Optional.empty()));
  }

  private CompletableFuture<Optional<ByteKey>> read(SystemRecordType type, ByteKey identity,
      long maximumBytes, RequestScope scope) {
    if (!budget.reserve(maximumBytes)) return CompletableFuture.failedFuture(new BudgetExhausted());
    if (!pageBudget.reserve(maximumBytes)) return CompletableFuture.failedFuture(new PageBudgetExhausted());
    return records.read(type, identity, scope).thenApply(found -> {
      if (found.filter(value -> value.length() > maximumBytes).isPresent()) {
        throw new IllegalArgumentException("preparation proof record exceeds its byte bound");
      }
      return found;
    });
  }

  private static final class BudgetExhausted extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  static final class PageBudgetExhausted extends RuntimeException {
    private static final long serialVersionUID = 1L;

    PageBudgetExhausted() {
      super("preparation closure page read budget exhausted");
    }
  }

  static ByteKey receipt(InvocationBinding binding, ByteKey root) {
    ByteKey bindingDigest = bindingDigest(binding);
    ByteKey rootDigest = hash(root.bytes());
    return ByteKey.copyOf(java.nio.ByteBuffer.allocate(64).put(bindingDigest.bytes()).put(rootDigest.bytes()).array());
  }

  static CompletableFuture<Boolean> receiptMatchesBinding(ByteKey receipt, InvocationBinding binding,
      SystemRecordStore records, HBaseSystemRecordStore retirement, RequestScope scope) {
    InvocationClosureEvidence.checked(receipt);
    if (!bindingDigestMatches(receipt, binding)) return CompletableFuture.completedFuture(false);
    ByteKey rootIdentity = binding.manifestRoot().orElseThrow();
    return records.read(SystemRecordType.MANIFEST, rootIdentity, scope).thenCompose(found -> {
      if (found.isPresent()) {
        ByteKey rootBytes = found.orElseThrow();
        ManifestRoot root = ManifestMessages.decodeRoot(rootBytes.bytes());
        if (!rootMatchesBinding(root, rootIdentity, binding)) return CompletableFuture.completedFuture(false);
        return CompletableFuture.completedFuture(rootDigestMatches(receipt, rootDigest(rootBytes)));
      }
      return retirement.readTombstone(SystemRecordType.MANIFEST, rootIdentity, scope).thenApply(tombstone -> {
        if (tombstone.isEmpty()) return false;
        RetirementTombstone retiredRoot = tombstone.orElseThrow();
        if (retiredRoot.type() != SystemRecordType.MANIFEST || !retiredRoot.identity().equals(rootIdentity)) {
          throw new IllegalStateException("manifest retirement tombstone differs from its row");
        }
        return rootDigestMatches(receipt, retiredRoot.retiredValueDigest());
      });
    });
  }

  static ByteKey rootDigest(ByteKey root) {
    return hash(root.bytes());
  }

  private static boolean bindingDigestMatches(ByteKey receipt, InvocationBinding binding) {
    return java.util.Arrays.equals(java.util.Arrays.copyOfRange(receipt.bytes(), 0, 32), bindingDigest(binding).bytes());
  }

  private static boolean rootDigestMatches(ByteKey receipt, ByteKey rootDigest) {
    return rootDigest.length() == 32
        && java.util.Arrays.equals(java.util.Arrays.copyOfRange(receipt.bytes(), 32, 64), rootDigest.bytes());
  }

  private static boolean rootMatchesBinding(ManifestRoot root, ByteKey rootIdentity, InvocationBinding binding) {
    return root.systemIdentity().equals(rootIdentity) && root.transactionId().equals(binding.transactionId())
        && root.ownerEpoch() == binding.preparedOwnerEpoch() && root.baseSequence() == binding.baseSequence()
        && root.baseRevision() == binding.baseRevision()
        && root.resultReference().filter(reference -> !reference.identity().matches(binding)).isEmpty();
  }

  private static ByteKey bindingDigest(InvocationBinding binding) {
    var stable = InvocationBinding.begin(binding.invocationId(), binding.requestDigest(),
        binding.authorizationScopeDigest(), binding.transactionId(), binding.preparedOwnerEpoch(),
        binding.baseSequence(), binding.baseRevision()).seal(binding.manifestRoot().orElseThrow());
    return hash(InvocationMessages.encode(stable));
  }

  private static ByteKey hash(byte[] bytes) {
    try {
      var hash = MessageDigest.getInstance("SHA-256");
      return ByteKey.copyOf(hash.digest(bytes));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }
}
