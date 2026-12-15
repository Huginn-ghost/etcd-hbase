package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.NotSelectedPreparationGcPlanner;
import io.etcdhbase.core.commit.OnlineSystemRecordClosure;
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
import io.etcdhbase.hbase.codec.ManifestMessages;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Enumerates bounded retirement pages and proves the complete surviving direct reference set. */
public final class HBaseSystemRecordClosure implements OnlineSystemRecordClosure {
  private static final long MAX_SCAN_BYTES = 8L << 20;
  private final SystemRecordStore records;
  private final HBaseSystemRecordStore retirement;
  private final SystemRecordGcAuthority authority;
  private final InvocationWindowCloser windows;
  private final NotSelectedPreparationGcPlanner invocationGcPlanner =
      new NotSelectedPreparationGcPlanner();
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
    return collect(domain, bucket, afterIdentity, proof, maximumRecords, permit, scope, false);
  }

  @Override
  public CompletableFuture<Page> collectOnline(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      Optional<Proof> proof, int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope) {
    return collect(domain, bucket, afterIdentity, proof, maximumRecords, permit, scope, true);
  }

  private CompletableFuture<Page> collect(Domain domain, int bucket, Optional<ByteKey> afterIdentity,
      Optional<Proof> proof, int maximumRecords, SystemRecordRetirement.Permit permit, RequestScope scope,
      boolean online) {
    validatePage(domain, bucket, afterIdentity, maximumRecords, permit, scope);
    var progress = new Progress(maximumRecords, afterIdentity, proof);
    return authority.validate(permit, scope).thenCompose(ignored ->
        discardRetiredProof(domain, progress, scope)).thenCompose(ignored ->
        collectBucket(domain, bucket, afterIdentity, progress, permit, scope, online)).handle((exhausted, failure) -> {
          if (failure == null) return new Page(domain, progress.examined, progress.retired,
              progress.lastIdentity, exhausted, progress.pending, progress.resume);
          var cause = CompletionFailures.unwrapCompletion(failure);
          if (cause instanceof SystemRecordGcAuthority.PublicationInFlight && progress.examined > 0) {
            // A publication cannot erase work already confirmed under this frozen permit.
            // Stop before the interrupted target; this prefix is never an EOF receipt.
            return new Page(domain, progress.examined, progress.retired,
                progress.lastIdentity, false, progress.pending, progress.resume);
          }
          if (cause instanceof PreparationClosureProof.PageBudgetExhausted) {
            // Keep the exclusive cursor at the last completed invocation. The next checkpoint
            // page retries the current row with a fresh aggregate read budget.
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
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope, boolean online) {
    requireActive(scope);
    if (progress.remainingRows == 0) return CompletableFuture.completedFuture(false);
    return records.scanBucket(domain.recordType(), bucket, after, progress.remainingRows, scanBytes(domain), scope)
        .thenComposeAsync(page -> collectEntries(domain, page, progress, permit, scope, online).thenCompose(ignored -> {
          progress.remainingRows = Math.max(0, progress.remainingRows - Math.toIntExact(page.physicalRows()));
          page.lastIdentity().ifPresent(identity -> progress.lastIdentity = Optional.of(identity));
          return page.exhausted() ? CompletableFuture.completedFuture(true)
              : collectBucket(domain, bucket, page.lastIdentity(), progress, permit, scope, online);
        }));
  }

  private CompletableFuture<Void> collectEntries(Domain domain, SystemRecordPage page,
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope, boolean online) {
    CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
    for (var entry : page.entries()) {
      chain = chain.thenCompose(ignored -> {
        requireActive(scope);
        var work = domain != Domain.INVOCATION ? collectRecord(domain, entry, progress, permit, scope)
            : online ? retireClosedInvocation(entry, progress, permit, scope)
                : closeWindow(entry, progress, permit, scope);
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
    if (binding.baseRevision() >= permit.safeRevision() - 1
        || binding.baseSequence() >= permit.safeSequence() - 1) {
      return CompletableFuture.completedFuture(null);
    }
    CompletableFuture<Void> close = binding.state() == InvocationBinding.State.WINDOW_CLOSED
        ? CompletableFuture.completedFuture(null)
        : windows.close(entry.identity(), permit, scope).thenApply(ignored -> null);
    return close.thenCompose(ignored -> records.read(SystemRecordType.INVOCATION, entry.identity(), scope))
        .thenCompose(found -> {
          if (found.isEmpty()) return confirmRetiredInvocation(entry.identity(), scope);
          var value = found.orElseThrow();
          var current = InvocationMessages.decode(value.bytes());
          if (!current.sameAttempt(binding)) {
            throw new IllegalStateException("invocation attempt changed during GC");
          }
          if (current.state() != InvocationBinding.State.WINDOW_CLOSED) {
            progress.pending++;
          }
          return CompletableFuture.completedFuture(null);
        });
  }

  private CompletableFuture<Void> retireClosedInvocation(SystemRecordEntry entry, Progress progress,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    var binding = InvocationMessages.decode(entry.value().bytes());
    SystemRecordReferences.requireIdentity(entry.identity(), ByteKey.copyOf(binding.invocationId().bytes()));
    if (binding.baseRevision() >= permit.safeRevision() - 1
        || binding.baseSequence() >= permit.safeSequence() - 1) {
      return CompletableFuture.completedFuture(null);
    }
    if (binding.state() == InvocationBinding.State.SEALED) {
      var outcomes = new CommitOutcomeResolver(retirement.controlStore(),
          new HBaseCommitDecisionRepository(records));
      return outcomes.resolve(binding, scope).thenCompose(resolution -> {
        if (resolution.state() != CommitOutcomeResolver.State.NOT_SELECTED) {
          return closeAndRetireInvocation(entry, binding, progress, permit, scope, Optional.empty());
        }
        var saved = progress.resume.filter(proof -> proof.target().equals(entry.identity())
            && proof.stage().preparation());
        return new PreparationClosureProof(records, progress.preparationBudget)
            .verify(entry, binding, saved, scope).thenCompose(proof -> {
          if (proof.continuation().isPresent()) {
            return CompletableFuture.failedFuture(new ClosureReferenceProof.Paused(proof.continuation().orElseThrow()));
          }
          progress.resume = Optional.empty();
          if (!proof.complete()) {
            progress.pending++;
            return CompletableFuture.completedFuture(null);
          }
          return closeAndRetireInvocation(entry, binding, progress, permit, scope, proof.receipt());
        });
      });
    }
    if ((binding.state() == InvocationBinding.State.NOT_SELECTED
        || binding.state() == InvocationBinding.State.WINDOW_CLOSED) && binding.manifestRoot().isPresent()) {
      return retirement.readInvocationClosureEvidence(entry.identity(), scope).thenCompose(found -> {
        if (found.isPresent()) {
          return PreparationClosureProof.receiptMatchesBinding(
              found.orElseThrow(), binding, records, retirement, scope).thenCompose(matches -> {
            if (!matches) throw new IllegalStateException("closure receipt differs from the invocation root");
            return closeAndRetireInvocation(entry, binding, progress, permit, scope, found);
          });
        }
        return proveClosedPreparation(entry, binding, progress, permit, scope);
      });
    }
    return closeAndRetireInvocation(entry, binding, progress, permit, scope, Optional.empty());
  }

  private CompletableFuture<Void> proveClosedPreparation(SystemRecordEntry entry, InvocationBinding binding,
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope) {
    var outcomes = new CommitOutcomeResolver(retirement.controlStore(),
        new HBaseCommitDecisionRepository(records));
    var resolved = binding.state() == InvocationBinding.State.WINDOW_CLOSED
        ? outcomes.resolveForGc(binding, scope) : outcomes.resolve(binding, scope);
    return resolved.thenCompose(resolution -> {
      boolean notSelected = resolution.state() == CommitOutcomeResolver.State.NOT_SELECTED;
      boolean selectedFinalized = resolution.state() == CommitOutcomeResolver.State.SELECTED_FINALIZED;
      if (!notSelected && !selectedFinalized) {
        progress.pending++;
        return CompletableFuture.completedFuture(null);
      }
      var saved = progress.resume.filter(proof -> proof.target().equals(entry.identity())
          && proof.stage().preparation());
      return new PreparationClosureProof(records, progress.preparationBudget)
          .verify(entry, binding, saved, scope).thenCompose(proof -> {
        if (proof.continuation().isPresent()) {
          return CompletableFuture.failedFuture(new ClosureReferenceProof.Paused(proof.continuation().orElseThrow()));
        }
        progress.resume = Optional.empty();
        if (!proof.complete()) {
          // A legacy pass may have removed a descendant before a closure receipt existed.
          progress.pending++;
          return CompletableFuture.completedFuture(null);
        }
        if (selectedFinalized) {
          return installVerifiedPreparationReceipt(entry, proof.receipt().orElseThrow(),
              progress, permit, scope);
        }
        return closeAndRetireInvocation(entry, binding, progress, permit, scope, proof.receipt());
      });
    });
  }

  private CompletableFuture<Void> installVerifiedPreparationReceipt(SystemRecordEntry entry, ByteKey receipt,
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope) {
    return windows.closeVerified(entry.identity(), entry.value(), receipt, permit, scope)
        .thenCompose(ignored -> retirement.readInvocationClosureEvidence(entry.identity(), scope))
        .thenAccept(stored -> {
          if (stored.isEmpty()) {
            progress.pending++;
          } else if (!stored.orElseThrow().equals(receipt)) {
            throw new IllegalStateException("stored invocation closure receipt differs from verified graph");
          }
        });
  }

  private CompletableFuture<Void> closeAndRetireInvocation(SystemRecordEntry entry, InvocationBinding binding,
      Progress progress, SystemRecordRetirement.Permit permit, RequestScope scope, Optional<ByteKey> receipt) {
    boolean rootVerified = receipt.isPresent();
    CompletableFuture<Void> close = rootVerified
        ? windows.closeVerified(entry.identity(), entry.value(), receipt.orElseThrow(), permit, scope)
            .thenApply(ignored -> null)
        : (binding.state() == InvocationBinding.State.WINDOW_CLOSED
            ? CompletableFuture.completedFuture(null)
            : windows.close(entry.identity(), permit, scope).thenApply(ignored -> null));
    return close.thenCompose(ignored -> records.read(SystemRecordType.INVOCATION, entry.identity(), scope))
        .thenCompose(found -> {
          if (found.isEmpty()) return confirmRetiredInvocation(entry.identity(), scope).thenRun(() -> progress.retired++);
          var value = found.orElseThrow();
          var current = InvocationMessages.decode(value.bytes());
          if (!current.sameAttempt(binding)) {
            throw new IllegalStateException("invocation attempt changed during GC");
          }
          if (rootVerified && !current.manifestRoot().equals(binding.manifestRoot())) {
            throw new IllegalStateException("verified manifest root changed during GC");
          }
          if (rootVerified) {
            return retirement.readInvocationClosureEvidence(entry.identity(), scope).thenCompose(stored -> {
              if (stored.isEmpty()) {
                progress.pending++;
                return CompletableFuture.completedFuture(null);
              }
              if (!stored.orElseThrow().equals(receipt.orElseThrow())) {
                throw new IllegalStateException("stored invocation closure receipt differs from verified graph");
              }
              return retireWindowClosedInvocation(entry, value, current, progress, permit, scope, true);
            });
          }
          return retireWindowClosedInvocation(entry, value, current, progress, permit, scope, false);
        });
  }

  private CompletableFuture<Void> retireWindowClosedInvocation(SystemRecordEntry entry, ByteKey value,
      InvocationBinding current, Progress progress, SystemRecordRetirement.Permit permit,
      RequestScope scope, boolean rootVerified) {
    if (current.state() != InvocationBinding.State.WINDOW_CLOSED) {
      progress.pending++;
      return CompletableFuture.completedFuture(null);
    }
    var outcomes = new CommitOutcomeResolver(retirement.controlStore(),
        new HBaseCommitDecisionRepository(records));
    return outcomes.resolveForGc(current, scope).thenCompose(resolution -> {
      if (resolution.state() != CommitOutcomeResolver.State.NOT_SELECTED) {
        invocationGcPlanner.plan(current, resolution, false);
        progress.pending++;
        return CompletableFuture.completedFuture(null);
      }
      boolean resumedIncomingProof = progress.resume.filter(proof -> proof.target().equals(entry.identity())
          && !proof.stage().preparation()).isPresent();
      var complete = rootVerified || resumedIncomingProof
          ? CompletableFuture.completedFuture(true) : manifestRootComplete(current, scope);
      return complete.thenCompose(rootComplete -> {
        var plan = invocationGcPlanner.plan(current, resolution, rootComplete);
        if (!plan.mayRetire()) {
          progress.pending++;
          return CompletableFuture.completedFuture(null);
        }
        return collectRecord(Domain.INVOCATION, new SystemRecordEntry(entry.identity(), value),
            progress, permit, scope);
      });
    });
  }

  private CompletableFuture<Void> confirmRetiredInvocation(
      ByteKey identity, RequestScope scope) {
    return retirement.readTombstone(SystemRecordType.INVOCATION, identity, scope).thenAccept(found -> {
      var tombstone = found.orElseThrow(
          () -> new IllegalStateException("invocation disappeared without a replay tombstone"));
      if (tombstone.type() != SystemRecordType.INVOCATION || !tombstone.identity().equals(identity)) {
        throw new IllegalArgumentException("invocation tombstone does not match its row");
      }
    });
  }

  private CompletableFuture<Boolean> manifestRootComplete(InvocationBinding binding, RequestScope scope) {
    var identity = binding.manifestRoot();
    if (identity.isEmpty()) return CompletableFuture.completedFuture(true);
    ByteKey rootIdentity = identity.orElseThrow();
    return records.read(SystemRecordType.MANIFEST, rootIdentity, scope).thenCompose(found -> {
      if (found.isEmpty()) {
        // A retired root does not prove that its former descendants were complete.
        return CompletableFuture.completedFuture(false);
      }
      ManifestRoot root = ManifestMessages.decodeRoot(found.orElseThrow().bytes());
      if (!root.systemIdentity().equals(rootIdentity)
          || !root.transactionId().equals(binding.transactionId())
          || root.ownerEpoch() != binding.preparedOwnerEpoch()
          || root.baseSequence() != binding.baseSequence()
          || root.baseRevision() != binding.baseRevision()) {
        throw new IllegalArgumentException("manifest root differs from its invocation attempt");
      }
      // Until a resumable descendant proof is available, only an empty root can prove its
      // complete closure from this read. A root's presence alone is not a proof of its pages.
      return CompletableFuture.completedFuture(root.candidateDirectory().isEmpty()
          && root.eventDirectory().isEmpty() && root.resultReference().isEmpty()
          && root.auxiliaryReference().isEmpty());
    });
  }

  private CompletableFuture<Void> collectRecord(Domain domain, SystemRecordEntry entry, Progress progress,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    var saved = progress.resume.filter(proof -> proof.target().equals(entry.identity()));
    var proof = new ClosureReferenceProof(records, bucketCount, entry, saved, progress.proofBudget, retirement,
        invocation -> proveSelectedClosed(invocation, progress, permit, scope));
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

  /** Installs the same complete receipt used by online GC before releasing a selected root. */
  private CompletableFuture<Boolean> proveSelectedClosed(SystemRecordEntry entry, Progress progress,
      SystemRecordRetirement.Permit permit, RequestScope scope) {
    var binding = InvocationMessages.decode(entry.value().bytes());
    if (binding.state() != InvocationBinding.State.WINDOW_CLOSED || binding.manifestRoot().isEmpty()) {
      return CompletableFuture.completedFuture(false);
    }
    var outcomes = new CommitOutcomeResolver(retirement.controlStore(),
        new HBaseCommitDecisionRepository(records));
    return outcomes.resolveForGc(binding, scope).thenCompose(resolution -> {
      if (resolution.state() != CommitOutcomeResolver.State.SELECTED_FINALIZED) {
        return CompletableFuture.completedFuture(false);
      }
      return new PreparationClosureProof(records, progress.preparationBudget)
          .verify(entry, binding, Optional.empty(), scope).thenCompose(proof -> {
            if (!proof.complete() || proof.continuation().isPresent()) {
              // This physical proof has only one checkpoint slot. Keep the target protected;
              // the independent online invocation sweep persists the preparation continuation.
              return CompletableFuture.completedFuture(false);
            }
            var receipt = proof.receipt().orElseThrow();
            return windows.closeVerified(entry.identity(), entry.value(), receipt, permit, scope)
                .thenCompose(ignored -> retirement.readInvocationClosureEvidence(entry.identity(), scope))
                .thenApply(stored -> stored.filter(receipt::equals).isPresent());
          });
    });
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
    private final PreparationClosureProof.PageBudget preparationBudget =
        new PreparationClosureProof.PageBudget();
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
