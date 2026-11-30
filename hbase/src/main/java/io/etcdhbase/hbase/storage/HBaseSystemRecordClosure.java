package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.SystemRecordClosure.Proof;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.commit.SystemRecordClosure.Domain;
import io.etcdhbase.core.commit.SystemRecordClosure.Page;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.InvocationMessages;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Enumerates bounded retirement pages and proves the complete surviving direct reference set. */
public final class HBaseSystemRecordClosure implements io.etcdhbase.core.commit.SystemRecordClosure {
  private static final long MAX_SCAN_BYTES = 8L << 20;
  private final SystemRecordStore records;
  private final HBaseSystemRecordStore retirement;
  private final SystemRecordGcAuthority authority;
  private final InvocationWindowCloser windows;
  private final ByteKey profile;
  private final int bucketCount;

  public HBaseSystemRecordClosure(HBaseSystemRecordStore store) {
    this(store, ResultWindowRetention.unconfigured());
  }

  public HBaseSystemRecordClosure(HBaseSystemRecordStore store, ResultWindowRetention resultRetention) {
    this(store, store, store.profileFingerprint(), store.bucketCount(), new SystemRecordGcAuthority(store),
        resultRetention);
    store.requireGcFencing();
  }

  HBaseSystemRecordClosure(SystemRecordStore records, HBaseSystemRecordStore retirement,
      ByteKey profile, int bucketCount, SystemRecordGcAuthority authority, ResultWindowRetention resultRetention) {
    this.authority = Objects.requireNonNull(authority, "authority");
    this.records = Objects.requireNonNull(records, "records");
    this.retirement = Objects.requireNonNull(retirement, "retirement");
    windows = new InvocationWindowCloser(records, retirement, authority, resultRetention);
    this.profile = Objects.requireNonNull(profile, "profile");
    if (profile.length() != 32 || bucketCount < 1 || bucketCount > 65_536) {
      throw new IllegalArgumentException("invalid closure configuration");
    }
    this.bucketCount = bucketCount;
  }

  @Override
  public CompletableFuture<Page> fence(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope) {
    validatePage(domain, bucket, afterIdentity, maximumRecords, permit, scope);
    return authority.validate(permit, scope).thenCompose(ignored -> records.scanBucket(domain.recordType(), bucket,
        afterIdentity, maximumRecords, scanBytes(domain), scope)).thenCompose(page -> {
          CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
          for (var entry : page.entries()) {
            chain = chain.thenCompose(ignored -> retirement.fenceForGc(domain.recordType(), entry.identity(), permit, scope));
          }
          return chain.thenApply(ignored -> new Page(domain, page.entries().size(), 0,
              page.lastIdentity(), page.exhausted(), 0));
        });
  }

  @Override
  public CompletableFuture<Page> collect(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      Optional<Proof> proof, int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope) {
    validatePage(domain, bucket, afterIdentity, maximumRecords, permit, scope);
    var progress = new Progress(maximumRecords, afterIdentity, proof);
    return authority.validate(permit, scope).thenCompose(ignored ->
        discardRetiredProof(domain, progress, scope)).thenCompose(ignored ->
        collectBucket(domain, bucket, afterIdentity, progress, permit, scope)).handle((exhausted, failure) -> {
          if (failure == null) return new Page(domain, progress.examined, progress.retired,
              progress.lastIdentity, exhausted, progress.pending, progress.resume);
          var cause = CompletionFailures.unwrapCompletion(failure);
          if (cause instanceof SystemRecordGcAuthority.PublicationInFlight && progress.examined > 0) {
            // A publication cannot erase work already confirmed under this frozen permit.
            // Stop before the interrupted target; this prefix is never an EOF receipt.
            return new Page(domain, progress.examined, progress.retired,
                progress.lastIdentity, false, progress.pending, progress.resume);
          }
          if (cause instanceof ClosureReferenceProof.Paused paused) return new Page(domain, progress.examined,
              progress.retired, progress.lastIdentity, false, progress.pending, Optional.of(paused.proof()));
          throw new java.util.concurrent.CompletionException(cause);
        });
  }

  private CompletableFuture<Void> discardRetiredProof(Domain domain, Progress progress, RequestScope scope) {
    if (progress.resume.isEmpty()) return CompletableFuture.completedFuture(null);
    // Retirement may have succeeded before a lost checkpoint CAS; an absent target needs no proof.
    return records.read(domain.recordType(), progress.resume.orElseThrow().target(), scope).thenAccept(found -> {
      if (found.isEmpty()) progress.resume = Optional.empty();
    });
  }

  private static long scanBytes(Domain domain) {
    // A prepared auxiliary payload may itself be 8 MiB, before its envelope and identity.
    return domain == Domain.AUXILIARY ? 16L << 20 : MAX_SCAN_BYTES;
  }

  private void validatePage(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope) {
    Objects.requireNonNull(domain, "domain");
    Objects.requireNonNull(afterIdentity, "afterIdentity");
    Objects.requireNonNull(permit, "permit");
    Objects.requireNonNull(scope, "scope");
    if (maximumRecords < 1 || maximumRecords > 1024 || bucket < 0 || bucket >= bucketCount
        || afterIdentity.filter(identity -> records.bucket(domain.recordType(), identity) != bucket).isPresent()) {
      throw new IllegalArgumentException("invalid closure page or shard");
    }
    permit.requireUsable(profile, scope);
  }

  private CompletableFuture<Boolean> collectBucket(Domain domain, int bucket, Optional<ByteKey> after,
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope) {
    requireActive(scope);
    if (progress.remainingRows == 0) return CompletableFuture.completedFuture(false);
    return records.scanBucket(domain.recordType(), bucket, after, progress.remainingRows, scanBytes(domain), scope)
        .thenComposeAsync(page -> collectEntries(domain, page, progress, permit, scope).thenCompose(ignored -> {
          progress.remainingRows = Math.max(0, progress.remainingRows - Math.toIntExact(page.physicalRows()));
          page.lastIdentity().ifPresent(identity -> progress.lastIdentity = Optional.of(identity));
          return page.exhausted() ? CompletableFuture.completedFuture(true)
              : collectBucket(domain, bucket, page.lastIdentity(), progress, permit, scope);
        }));
  }

  private CompletableFuture<Void> collectEntries(Domain domain, SystemRecordPage page,
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope) {
    CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
    for (var entry : page.entries()) {
      chain = chain.thenCompose(ignored -> {
        requireActive(scope);
        var work = domain == Domain.INVOCATION ? closeWindow(entry, progress, permit, scope)
            : collectRecord(domain, entry, progress, permit, scope);
        return work.thenRun(() -> {
          progress.examined++;
          progress.lastIdentity = Optional.of(entry.identity());
          if (progress.resume.filter(proof -> proof.target().equals(entry.identity())).isPresent()) {
            progress.resume = Optional.empty();
          }
        });
      });
    }
    return chain;
  }

  private CompletableFuture<Void> closeWindow(SystemRecordEntry entry, Progress progress,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    var binding = InvocationMessages.decode(entry.value().bytes());
    SystemRecordReferences.requireIdentity(entry.identity(), ByteKey.copyOf(binding.invocationId().bytes()));
    if (binding.state() == InvocationBinding.State.WINDOW_CLOSED
        || binding.baseRevision() >= permit.safeRevision() - 1
        || binding.baseSequence() >= permit.safeSequence() - 1) {
      return CompletableFuture.completedFuture(null);
    }
    return windows.close(entry.identity(), permit, scope)
        .thenCompose(ignored -> records.read(SystemRecordType.INVOCATION, entry.identity(), scope))
        .thenAccept(found -> {
          var current = InvocationMessages.decode(found.orElseThrow(
              () -> new IllegalStateException("invocation non-replay binding is missing")).bytes());
          if (!current.sameAttempt(binding)) throw new IllegalStateException("invocation attempt changed during GC");
          if (current.state() != InvocationBinding.State.WINDOW_CLOSED) progress.pending++;
        });
  }

  private CompletableFuture<Void> collectRecord(Domain domain, SystemRecordEntry entry, Progress progress,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    var saved = progress.resume.filter(proof -> proof.target().equals(entry.identity()));
    var proof = new ClosureReferenceProof(records, bucketCount, entry, saved, progress.proofBudget);
    var decoded = SystemRecordGcTarget.decode(domain.recordType(), entry);
    return proof.bounds(decoded, scope).<Void>thenCompose(target -> {
      if (target.revision() >= permit.safeRevision() || target.sequence() >= permit.safeSequence()) {
        return CompletableFuture.completedFuture(null);
      }
      var baseline = domain == Domain.LEASE_STATE || domain == Domain.LEASE_BINDING
          ? isLeaseBaseline(domain, entry, permit, scope) : CompletableFuture.completedFuture(false);
      return baseline.thenCompose(retain -> retain ? CompletableFuture.completedFuture(null)
          : authority.validate(permit, scope).thenCompose(protections -> {
            if (protections.stream().anyMatch(protection -> protection.transactionId()
                .filter(transaction -> target.transaction().filter(transaction::equals).isPresent()).isPresent()
                || protection.rootIdentity().filter(entry.identity()::equals).isPresent())) {
              progress.pending++;
              return CompletableFuture.completedFuture(null);
            }
            return proof.referenced(domain, target, permit, scope).thenCompose(referenced -> {
              if (referenced) {
                progress.pending++;
                return CompletableFuture.completedFuture(null);
              }
              return retirement.retire(domain.recordType(), entry.identity(), entry.value(), permit,
                  SystemRecordRetirement.Reason.UNREFERENCED_CLOSURE, scope).thenAccept(outcome -> {
                    if (outcome.retiredNow() || outcome.alreadyRetired()) progress.retired++;
                    else progress.pending++;
                  });
            });
          }));
    }).exceptionallyCompose(failure -> pauseProofForPublication(proof, failure));
  }

  private static CompletableFuture<Void> pauseProofForPublication(ClosureReferenceProof proof, Throwable failure) {
    if (CompletionFailures.unwrapCompletion(failure) instanceof SystemRecordGcAuthority.PublicationInFlight) {
      var saved = proof.publicationResume();
      if (saved.isPresent()) return CompletableFuture.failedFuture(new ClosureReferenceProof.Paused(saved.orElseThrow()));
    }
    return CompletableFuture.failedFuture(failure);
  }

  private CompletableFuture<Boolean> isLeaseBaseline(Domain domain, SystemRecordEntry entry,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    var version = LeaseHistoryGcVersion.decode(domain.recordType(), entry);
    return records.latestAtOrBefore(domain.recordType(), version.route(), permit.safeSequence(), scope)
        .thenApply(found -> {
          var baseline = found.orElseThrow(() -> new IllegalStateException("Lease history baseline is missing"));
          var current = LeaseHistoryGcVersion.decode(domain.recordType(), baseline);
          if (!current.route().equals(version.route()) || current.sequence() > permit.safeSequence()
              || current.sequence() < version.sequence()) throw new IllegalArgumentException("invalid Lease baseline");
          return current.sequence() == version.sequence();
        });
  }

  private static void requireActive(RequestScope scope) {
    if (scope.isClosed() || scope.isDeadlineExceeded()) {
      throw new IllegalStateException("system-record closure scope is no longer active");
    }
  }

  private static final class Progress {
    private final ClosureReferenceProof.Budget proofBudget = new ClosureReferenceProof.Budget();
    private Optional<Proof> resume;
    private int remainingRows;
    private Optional<ByteKey> lastIdentity;
    private int examined;
    private int retired;
    private int pending;

    private Progress(int maximumRows, Optional<ByteKey> after, Optional<Proof> resume) {
      this.resume = resume;
      remainingRows = maximumRows;
      lastIdentity = after;
    }

  }

}
