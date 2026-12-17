package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.ManifestRecordFormat;
import io.etcdhbase.core.commit.ResultDirectory;
import io.etcdhbase.core.commit.SystemRecordClosure.Domain;
import io.etcdhbase.core.commit.SystemRecordClosure.Proof;
import io.etcdhbase.core.commit.SystemRecordClosure.ProofStage;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.CommitDecisionMessages;
import io.etcdhbase.hbase.codec.EventRevisionIndexMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.ResultMessages;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;

/** Resumes absence proofs under the enclosing checkpoint's frozen plan, binding and row CAS. */
final class ClosureReferenceProof {
  private static final long MAX_SCAN_BYTES = 16L << 20;
  private final SystemRecordStore records;
  private final HBaseSystemRecordStore retirement;
  private final java.util.function.Function<SystemRecordEntry, CompletableFuture<Boolean>> proveClosed;
  private final int buckets;
  private final SystemRecordEntry target;
  private final ByteKey digest;
  private final Budget budget;
  private final long initialRows;
  private int stage;
  private int bucket;
  private Optional<ByteKey> after;
  private long revision;
  private long sequence;

  ClosureReferenceProof(SystemRecordStore records, int buckets, SystemRecordEntry target,
      Optional<Proof> resume, Budget budget, HBaseSystemRecordStore retirement,
      java.util.function.Function<SystemRecordEntry, CompletableFuture<Boolean>> proveClosed) {
    this.records = records;
    this.retirement = retirement;
    this.proveClosed = java.util.Objects.requireNonNull(proveClosed, "proveClosed");
    this.buckets = buckets;
    this.target = target;
    this.budget = budget;
    initialRows = budget.rows;
    digest = digest(target.value());
    var saved = resume.orElseGet(() -> new Proof(target.identity(), digest, ProofStage.TARGET,
        0, Optional.empty(), 0, 0));
    if (!saved.target().equals(target.identity()) || !saved.digest().equals(digest)
        || saved.bucket() >= buckets) throw new IllegalArgumentException("closure proof target changed");
    stage = saved.stage().ordinal();
    bucket = saved.bucket();
    after = saved.afterIdentity();
    revision = saved.revision();
    sequence = saved.sequence();
  }

  CompletableFuture<SystemRecordGcTarget> bounds(SystemRecordGcTarget decoded, RequestScope scope) {
    if (stage > ProofStage.TARGET.ordinal()) return CompletableFuture.completedFuture(
        new SystemRecordGcTarget(decoded.transaction(), revision, sequence));
    // Auxiliary records carry sequence but no KV revision. Their directories and payloads
    // must share the preparation bounds, or retained parents create false old obligations.
    if (decoded.transaction().isEmpty() || decoded.revision() != 0) return remember(decoded);
    var transaction = decoded.transaction().orElseThrow();
    var root = ByteKey.copyOf(ByteBuffer.allocate(17).put(transaction.bytes())
        .put(ManifestRecordFormat.MANIFEST_ROOT).array());
    if (!budget.available()) return CompletableFuture.failedFuture(new Paused(
        new Proof(target.identity(), digest, ProofStage.TARGET, bucket, after, revision, sequence)));
    return records.read(SystemRecordType.MANIFEST, root, scope).thenCompose(found -> {
      budget.chargePoint(root, found);
      if (found.isPresent()) return remember(SystemRecordGcTarget.decode(SystemRecordType.MANIFEST,
          new SystemRecordEntry(root, found.orElseThrow())));
      return find(ProofStage.TARGET, entry -> invocation(entry).transactionId().equals(transaction), scope)
          .thenCompose(binding -> remember(binding.map(entry -> {
            var invocation = invocation(entry);
            return SystemRecordGcTarget.prepared(transaction, invocation.baseRevision(), invocation.baseSequence());
          }).orElse(decoded)));
    });
  }

  private CompletableFuture<SystemRecordGcTarget> remember(SystemRecordGcTarget bounds) {
    revision = bounds.revision();
    sequence = bounds.sequence();
    return CompletableFuture.completedFuture(bounds);
  }

  CompletableFuture<Boolean> referenced(Domain domain, SystemRecordGcTarget bounds,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    if (bounds.transaction().isEmpty()) return auxiliaryEdges(domain, scope);
    var transaction = bounds.transaction().orElseThrow();
    return protectingInvocation(transaction, scope).thenCompose(found -> found ? yes() : exists(ProofStage.DECISION, entry -> {
      var decision = CommitDecisionMessages.decode(entry.value().bytes());
      SystemRecordGcTarget.requireSequenceIdentity(entry.identity(), decision.sequence());
      return domain == Domain.MANIFEST && decision.manifestRoot().equals(target.identity())
          || decision.transactionId().equals(transaction)
              && (decision.revision() >= permit.safeRevision() || decision.sequence() >= permit.safeSequence());
    }, scope)).thenCompose(found -> found ? yes() : indexEdges(domain, scope));
  }

  private CompletableFuture<Boolean> protectingInvocation(
      io.etcdhbase.core.commit.TransactionId transaction, RequestScope scope) {
    var source = ProofStage.INVOCATION;
    if (stage > source.ordinal()) return CompletableFuture.completedFuture(false);
    if (stage < source.ordinal()) {
      stage = source.ordinal();
      bucket = 0;
      after = Optional.empty();
    }
    return scanInvocations(transaction, scope);
  }

  private CompletableFuture<Boolean> scanInvocations(
      io.etcdhbase.core.commit.TransactionId transaction, RequestScope scope) {
    if (scope.isClosed() || scope.isDeadlineExceeded()) return CompletableFuture.failedFuture(
        new IllegalStateException("closure proof scope is no longer active"));
    if (bucket == buckets) {
      stage++;
      bucket = 0;
      after = Optional.empty();
      return CompletableFuture.completedFuture(false);
    }
    if (!budget.available()) return CompletableFuture.failedFuture(new Paused(
        new Proof(target.identity(), digest, ProofStage.INVOCATION, bucket, after, revision, sequence)));
    return records.scanBucket(SystemRecordType.INVOCATION, bucket, after, budget.rows(), budget.bytes(), scope)
        .thenComposeAsync(page -> {
          budget.charge(page);
          return inspectInvocationPage(page.entries(), 0, transaction, scope).thenCompose(found -> {
            if (found) return yes();
            if (page.exhausted()) {
              bucket++;
              after = Optional.empty();
            } else after = page.lastIdentity();
            return scanInvocations(transaction, scope);
          });
        });
  }

  private CompletableFuture<Boolean> inspectInvocationPage(java.util.List<SystemRecordEntry> entries,
      int index, io.etcdhbase.core.commit.TransactionId transaction, RequestScope scope) {
    if (index == entries.size()) return CompletableFuture.completedFuture(false);
    SystemRecordEntry entry = entries.get(index);
    InvocationBinding binding = invocation(entry);
    if (!binding.transactionId().equals(transaction)) {
      return inspectInvocationPage(entries, index + 1, transaction, scope);
    }
    if (binding.state() == InvocationBinding.State.WINDOW_CLOSED) {
      if (binding.manifestRoot().isEmpty()) {
        return inspectInvocationPage(entries, index + 1, transaction, scope);
      }
      return retirement.readInvocationClosureEvidence(entry.identity(), scope).thenCompose(receipt -> {
        if (receipt.isEmpty()) return proveClosed.apply(entry).thenCompose(proven -> proven
            ? inspectInvocationPage(entries, index + 1, transaction, scope) : yes());
        return requireMatchingReceipt(receipt.orElseThrow(), binding, scope)
            .thenCompose(ignored -> inspectInvocationPage(entries, index + 1, transaction, scope));
      });
    }
    if (binding.state() != InvocationBinding.State.NOT_SELECTED) return yes();
    return retirement.readInvocationClosureEvidence(entry.identity(), scope).thenCompose(receipt -> {
      if (receipt.isEmpty()) return yes();
      return requireMatchingReceipt(receipt.orElseThrow(), binding, scope)
          .thenCompose(ignored -> inspectInvocationPage(entries, index + 1, transaction, scope));
    });
  }

  private CompletableFuture<Void> requireMatchingReceipt(ByteKey receipt, InvocationBinding binding,
      RequestScope scope) {
    return PreparationClosureProof.receiptMatchesBinding(
        receipt, binding, records, retirement, scope).thenAccept(matches -> {
          if (!matches) throw new IllegalStateException("invocation closure receipt differs from its root");
        });
  }

  private CompletableFuture<Boolean> indexEdges(Domain domain, RequestScope scope) {
    if (domain != Domain.DECISION && domain != Domain.MANIFEST) return manifestEdges(domain, scope);
    return exists(ProofStage.INDEX, entry -> {
      var index = EventRevisionIndexMessages.decode(entry.value().bytes());
      SystemRecordGcTarget.requireSequenceIdentity(entry.identity(), index.decision().revision());
      return switch (domain) {
        case DECISION -> index.decision().sequence() == ByteBuffer.wrap(target.identity().bytes()).getLong();
        case MANIFEST -> index.decision().manifestRoot().equals(target.identity())
            || index.events().identity().equals(target.identity());
        default -> false;
      };
    }, scope).thenCompose(found -> found ? yes() : manifestEdges(domain, scope));
  }

  private CompletableFuture<Boolean> manifestEdges(Domain domain, RequestScope scope) {
    if (domain == Domain.DECISION || domain == Domain.EVENT_INDEX) return auxiliaryEdges(domain, scope);
    // Manifest roots refer to result directories, whose kind differs from result pages. Pages
    // can only be referenced by their exact result directory, so no manifest scan is needed.
    if (domain == Domain.RESULT) {
      if (target.identity().bytes()[16] == ManifestRecordFormat.RESULT_PAGE) {
        return resultDirectoryReferences(scope);
      }
      return canonicalManifestReference(SystemRecordType.RESULT, scope);
    }
    // ManifestRoot validates its auxiliary reference as the canonical directory identity.
    // Auxiliary pages and records still require the complete auxiliary-parent scan below.
    if (domain == Domain.AUXILIARY) {
      if (target.identity().bytes()[16] != ManifestRecordFormat.AUXILIARY_DIRECTORY) {
        return auxiliaryEdges(domain, scope);
      }
      return canonicalManifestReference(SystemRecordType.AUXILIARY, scope)
          .thenCompose(found -> found ? yes() : auxiliaryEdges(domain, scope));
    }
    return exists(ProofStage.MANIFEST, entry -> SystemRecordReferences.manifestReferences(
        entry, domain.recordType(), target.identity()), scope)
        .thenCompose(found -> found ? yes() : auxiliaryEdges(domain, scope));
  }

  private CompletableFuture<Boolean> canonicalManifestReference(SystemRecordType type, RequestScope scope) {
    int manifestStage = ProofStage.MANIFEST.ordinal();
    if (stage > manifestStage) return CompletableFuture.completedFuture(false);
    stage = manifestStage;
    bucket = 0;
    after = Optional.empty();
    if (!budget.available()) return CompletableFuture.failedFuture(new Paused(
        new Proof(target.identity(), digest, ProofStage.MANIFEST, bucket, after, revision, sequence)));
    // Result and auxiliary directories share a transaction identity with their only valid root.
    byte[] identity = target.identity().bytes();
    identity[16] = ManifestRecordFormat.MANIFEST_ROOT;
    ByteKey root = ByteKey.copyOf(identity);
    return records.read(SystemRecordType.MANIFEST, root, scope).thenApply(found -> {
      budget.chargePoint(root, found);
      if (found.isPresent() && SystemRecordReferences.manifestReferences(
          new SystemRecordEntry(root, found.orElseThrow()), type, target.identity())) {
        return true;
      }
      stage = manifestStage + 1;
      return false;
    });
  }

  private CompletableFuture<Boolean> resultDirectoryReferences(RequestScope scope) {
    int manifestStage = ProofStage.MANIFEST.ordinal();
    if (stage > manifestStage) return CompletableFuture.completedFuture(false);
    stage = manifestStage;
    bucket = 0;
    after = Optional.empty();
    if (!budget.available()) return CompletableFuture.failedFuture(new Paused(
        new Proof(target.identity(), digest, ProofStage.MANIFEST, bucket, after, revision, sequence)));
    var page = ResultMessages.decodePage(target.value().bytes());
    var identity = ResultDirectory.systemIdentity(page.identity());
    // Result directories can only name ordered pages of their own exact preparation identity.
    return records.read(SystemRecordType.RESULT, identity, scope).thenApply(found -> {
      budget.chargePoint(identity, found);
      if (found.isEmpty()) {
        stage = manifestStage + 1;
        return false;
      }
      var directory = ResultMessages.decodeDirectory(found.orElseThrow().bytes());
      SystemRecordReferences.requireIdentity(identity, directory.systemIdentity());
      if (!directory.identity().equals(page.identity())) {
        throw new IllegalArgumentException("result directory differs from its page preparation");
      }
      boolean referenced = page.index() < directory.pages().size();
      if (!referenced) stage = manifestStage + 1;
      return referenced;
    });
  }

  private CompletableFuture<Boolean> auxiliaryEdges(Domain domain, RequestScope scope) {
    return domain == Domain.AUXILIARY || domain == Domain.LEASE_STATE || domain == Domain.LEASE_BINDING
        ? exists(ProofStage.AUXILIARY, entry -> SystemRecordReferences.auxiliaryReferences(
            entry, domain.recordType(), target.identity()), scope) : CompletableFuture.completedFuture(false);
  }

  private CompletableFuture<Boolean> exists(ProofStage source, Predicate<SystemRecordEntry> predicate,
      RequestScope scope) {
    return find(source, predicate, scope).thenApply(Optional::isPresent);
  }

  private CompletableFuture<Optional<SystemRecordEntry>> find(ProofStage source,
      Predicate<SystemRecordEntry> predicate, RequestScope scope) {
    if (stage > source.ordinal()) return CompletableFuture.completedFuture(Optional.empty());
    if (stage < source.ordinal()) {
      stage = source.ordinal();
      bucket = 0;
      after = Optional.empty();
    }
    return scan(source, predicate, scope);
  }

  private CompletableFuture<Optional<SystemRecordEntry>> scan(ProofStage source,
      Predicate<SystemRecordEntry> predicate, RequestScope scope) {
    if (scope.isClosed() || scope.isDeadlineExceeded()) return CompletableFuture.failedFuture(
        new IllegalStateException("closure proof scope is no longer active"));
    if (bucket == buckets) {
      stage++;
      bucket = 0;
      after = Optional.empty();
      return CompletableFuture.completedFuture(Optional.empty());
    }
    if (!budget.available()) return CompletableFuture.failedFuture(new Paused(
        new Proof(target.identity(), digest, source, bucket, after, revision, sequence)));
    return records.scanBucket(source.source(), bucket, after, budget.rows(), budget.bytes(), scope)
        .thenComposeAsync(page -> {
          budget.charge(page);
          for (var entry : page.entries()) if (predicate.test(entry)) {
            return CompletableFuture.completedFuture(Optional.of(entry));
          }
          if (page.exhausted()) {
            bucket++;
            after = Optional.empty();
          } else after = page.lastIdentity();
          return scan(source, predicate, scope);
        });
  }

  Optional<Proof> publicationResume() {
    if (budget.rows == initialRows) return Optional.empty();
    // Reuse confirmed source scans under the checkpoint's frozen plan. If all stages finished,
    // conservatively repeat the last stage; there is no serialized terminal proof stage.
    var sources = ProofStage.values();
    var savedStage = sources[Math.min(stage, ProofStage.AUXILIARY.ordinal())];
    return Optional.of(new Proof(target.identity(), digest, savedStage, bucket, after, revision, sequence));
  }

  private static InvocationBinding invocation(SystemRecordEntry entry) {
    var binding = InvocationMessages.decode(entry.value().bytes());
    SystemRecordReferences.requireIdentity(entry.identity(), ByteKey.copyOf(binding.invocationId().bytes()));
    return binding;
  }

  private static CompletableFuture<Boolean> yes() { return CompletableFuture.completedFuture(true); }

  private static ByteKey digest(ByteKey value) {
    try { return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(value.bytes())); }
    catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException("SHA-256 is unavailable", impossible); }
  }

  /** Carries progress to the shard CAS; it is not a storage failure or evidence of absence. */
  static final class Paused extends RuntimeException {
    private final Proof proof;
    Paused(Proof proof) { super("closure proof page is incomplete"); this.proof = proof; }
    Proof proof() { return proof; }
  }

  static final class Budget {
    private static final int MAX_SCANS = 4096;
    private static final long MAX_ROWS = 32768;
    private static final long MAX_BYTES = 64L << 20;
    private int scans;
    private long rows;
    private long bytes;
    // Reserve one complete scan including lookahead; other page work shares the request ledger.
    boolean available() {
      return scans < MAX_SCANS && rows + 1025 <= MAX_ROWS && bytes <= MAX_BYTES - MAX_SCAN_BYTES;
    }
    int rows() { return 1024; }
    long bytes() { return MAX_SCAN_BYTES; }
    void charge(SystemRecordPage page) {
      charge(page.physicalRows(), page.encodedBytes());
    }
    void chargePoint(ByteKey identity, Optional<ByteKey> value) {
      charge(1, Math.addExact(identity.length(), value.map(ByteKey::length).orElse(0)));
    }
    private void charge(long scannedRows, long scannedBytes) {
      scans++;
      rows = Math.addExact(rows, scannedRows);
      bytes = Math.addExact(bytes, scannedBytes);
      if (rows > MAX_ROWS || bytes > MAX_BYTES) throw new IllegalStateException("closure proof page exceeded budget");
    }
  }
}
