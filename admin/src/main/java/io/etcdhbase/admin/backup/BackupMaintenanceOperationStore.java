package io.etcdhbase.admin.backup;

import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.bytes.ByteKey;
import java.security.SecureRandom;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import java.util.function.Predicate;

/** Persists the backup maintenance operation in the table group's authoritative commit control row. */
public final class BackupMaintenanceOperationStore {
  private static final int MAX_CAS_ATTEMPTS = 32;
  private static final SecureRandom CUT_TOKENS = new SecureRandom();

  public record Status(UUID operationId, long generation, String tableGroupId,
      ByteKey profileFingerprint, String ownerInstance, long ownerEpoch,
      BackupMaintenanceFence.Phase phase, String blockedReason,
      Optional<BackupMaintenanceFence.Cut> cut, int outstandingWriters,
      boolean publicationPending, long publishedSequence, long publishedRevision,
      long finalizedSequence, long finalizedRevision) {
    public Status {
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(tableGroupId, "tableGroupId");
      Objects.requireNonNull(profileFingerprint, "profileFingerprint");
      Objects.requireNonNull(ownerInstance, "ownerInstance");
      Objects.requireNonNull(phase, "phase");
      Objects.requireNonNull(blockedReason, "blockedReason");
      cut = Objects.requireNonNull(cut, "cut");
      if (generation <= 0 || tableGroupId.isBlank() || profileFingerprint.length() != 32
          || ownerEpoch <= 0 || outstandingWriters < 0) {
        throw new IllegalArgumentException("invalid maintenance operation status");
      }
    }
  }

  private final CommitControlStore control;

  public BackupMaintenanceOperationStore(CommitControlStore control) {
    this.control = Objects.requireNonNull(control, "control");
  }

  /** Creates the operation once. Retries and unknown acknowledgements read back this same ID. */
  public CompletableFuture<Status> begin(UUID operationId, RequestScope scope) {
    Objects.requireNonNull(operationId, "operationId");
    if (control.tableGroupId().filter(group -> !group.isBlank()).isEmpty()) {
      return CompletableFuture.failedFuture(unavailable());
    }
    return update(operationId, state -> state.beginBackupMaintenance(operationId),
        state -> state.backupMaintenanceFence().filter(fence ->
            fence.operationId().equals(operationId)).isPresent(), scope, 0, true);
  }

  public CompletableFuture<Status> markDraining(UUID operationId, RequestScope scope) {
    return update(operationId, state -> state.markBackupDraining(operationId),
        state -> atLeast(state, BackupMaintenanceFence.Phase.DRAINING), scope, 0);
  }

  public CompletableFuture<Status> beginClosure(UUID operationId, RequestScope scope) {
    return update(operationId, state -> state.beginBackupClosure(operationId),
        state -> atLeast(state, BackupMaintenanceFence.Phase.VERIFYING_CLOSURE), scope, 0);
  }

  /** Retries the same blocked operation only after durable writers and selected publication drain. */
  public CompletableFuture<Status> resume(UUID operationId, RequestScope scope) {
    return update(operationId, state -> state.resumeBackupMaintenance(operationId),
        state -> state.backupMaintenanceFence().filter(fence ->
            fence.phase() == BackupMaintenanceFence.Phase.FENCING).isPresent(), scope, 0);
  }

  /** Records a fail-closed reason; it never records a cut or thaws writer admission. */
  public CompletableFuture<Status> block(UUID operationId, String reasonCode, RequestScope scope) {
    Objects.requireNonNull(reasonCode, "reasonCode");
    return update(operationId, state -> state.blockBackupMaintenance(operationId, reasonCode),
        state -> state.backupMaintenanceFence().filter(fence ->
            fence.phase() == BackupMaintenanceFence.Phase.BLOCKED).isPresent(), scope, 0);
  }

  /** Thaw is available only for an explicitly aborted operation after its durable drain checks. */
  public CompletableFuture<Status> abort(UUID operationId, RequestScope scope) {
    return update(operationId, state -> state.abortBackupMaintenance(operationId),
        state -> state.backupMaintenanceFence().filter(fence ->
            fence.phase() == BackupMaintenanceFence.Phase.ABORTED).isPresent(), scope, 0);
  }

  /** Commits a verifier-produced digest only against the exact drained request it was asked to prove. */
  CompletableFuture<Status> establishCut(UUID operationId,
      BackupClosureVerifier.Request request, ByteKey closureDigest, RequestScope scope) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(closureDigest, "closureDigest");
    if (!operationId.equals(request.operationId()) || closureDigest.length() != 32
        || control.tableGroupId().filter(request.tableGroupId()::equals).isEmpty()) {
      return CompletableFuture.failedFuture(unavailable());
    }
    byte[] tokenBytes = new byte[32];
    CUT_TOKENS.nextBytes(tokenBytes);
    ByteKey token = ByteKey.copyOf(tokenBytes);
    return update(operationId, state -> {
      BackupMaintenanceFence fence = state.backupMaintenanceFence().orElseThrow(
          BackupMaintenanceOperationStore::unavailableCompletion);
      if (fence.generation() != request.generation()
          || !fence.ownerInstance().equals(request.ownerInstance())
          || fence.ownerEpoch() != request.ownerEpoch()
          || !state.profileFingerprint().equals(request.profileFingerprint())) {
        throw new IllegalStateException("closure proof identity differs from durable maintenance state");
      }
      return state.establishBackupCut(operationId, request.tableGroupId(), request.sequence(),
          request.revision(), closureDigest, token);
    }, state -> state.backupMaintenanceFence()
        .filter(fence -> fence.phase() == BackupMaintenanceFence.Phase.CUT_ESTABLISHED
            && fence.cut().filter(cut -> cut.generation() == request.generation()
                && cut.tableGroupId().equals(request.tableGroupId())
                && cut.profileFingerprint().equals(request.profileFingerprint())
                && cut.sequence() == request.sequence()
                && cut.revision() == request.revision()
                && cut.closureDigest().equals(closureDigest)).isPresent())
        .isPresent(), scope, 0);
  }

  public CompletableFuture<Status> read(UUID operationId, RequestScope scope) {
    Objects.requireNonNull(operationId, "operationId");
    return control.read(scope).thenApply(found -> {
      CommitState state = found.orElseThrow(BackupMaintenanceOperationStore::unavailableCompletion).state();
      BackupMaintenanceFence fence = state.backupMaintenanceFence().orElseThrow(
          BackupMaintenanceOperationStore::unavailableCompletion);
      if (!fence.operationId().equals(operationId)) throw unavailableCompletion();
      return status(state, fence);
    });
  }

  private CompletableFuture<Status> update(UUID operationId, Function<CommitState, CommitState> change,
      Predicate<CommitState> completed, RequestScope scope, int attempt) {
    return update(operationId, change, completed, scope, attempt, false);
  }

  private CompletableFuture<Status> update(UUID operationId, Function<CommitState, CommitState> change,
      Predicate<CommitState> completed, RequestScope scope, int attempt,
      boolean allowAbortedReplacement) {
    if (attempt >= MAX_CAS_ATTEMPTS) return unknown();
    return control.read(scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.failedFuture(unavailable());
      ControlSnapshot observed = found.orElseThrow();
      CommitState state = observed.state();
      Optional<BackupMaintenanceFence> current = state.backupMaintenanceFence();
      if (conflictsWithOperation(current, operationId, allowAbortedReplacement)) {
        return CompletableFuture.failedFuture(unavailable());
      }
      if (completed.test(state)) return CompletableFuture.completedFuture(
          status(state, current.orElseThrow()));
      final CommitState replacement;
      try {
        replacement = change.apply(state);
      } catch (IllegalArgumentException | IllegalStateException | ArithmeticException invalid) {
        return CompletableFuture.failedFuture(invalid);
      }
      return control.compareAndSet(observed, replacement, scope)
          .handle((updated, failure) -> new CasResult(updated, failure))
          .thenCompose(result -> resolve(operationId, change, completed, scope, attempt, result,
              allowAbortedReplacement));
    });
  }

  private CompletableFuture<Status> resolve(UUID operationId, Function<CommitState, CommitState> change,
      Predicate<CommitState> completed, RequestScope scope, int attempt, CasResult result,
      boolean allowAbortedReplacement) {
    return control.read(scope).handle((found, failure) -> new ReadResult(found, failure))
        .thenCompose(read -> {
          if (read.failure() != null) return unknown();
          if (read.found().isEmpty()) return unknown();
          CommitState current = read.found().orElseThrow().state();
          Optional<BackupMaintenanceFence> fence = current.backupMaintenanceFence();
          if (conflictsWithOperation(fence, operationId, allowAbortedReplacement)) {
            return CompletableFuture.failedFuture(unavailable());
          }
          if (completed.test(current)) {
            return CompletableFuture.completedFuture(status(current, fence.orElseThrow()));
          }
          if (result.failure() != null && !retryable(result.failure())) {
            return CompletableFuture.failedFuture(CompletionFailures.unwrapCompletion(result.failure()));
          }
          return update(operationId, change, completed, scope, attempt + 1,
              allowAbortedReplacement);
        });
  }

  private static boolean conflictsWithOperation(Optional<BackupMaintenanceFence> current,
      UUID operationId, boolean allowAbortedReplacement) {
    if (current.isEmpty() || current.orElseThrow().operationId().equals(operationId)) return false;
    return !allowAbortedReplacement
        || current.orElseThrow().phase() != BackupMaintenanceFence.Phase.ABORTED;
  }

  private static boolean atLeast(CommitState state, BackupMaintenanceFence.Phase target) {
    return state.backupMaintenanceFence().map(fence -> {
      if (fence.phase() == BackupMaintenanceFence.Phase.BLOCKED
          || fence.phase() == BackupMaintenanceFence.Phase.ABORTED) return true;
      return rank(fence.phase()) >= rank(target);
    }).orElse(false);
  }

  private static int rank(BackupMaintenanceFence.Phase phase) {
    return switch (phase) {
      case FENCING -> 0;
      case DRAINING -> 1;
      case VERIFYING_CLOSURE -> 2;
      case CUT_ESTABLISHED -> 3;
      case BLOCKED, ABORTED -> Integer.MAX_VALUE;
    };
  }

  private Status status(CommitState state, BackupMaintenanceFence fence) {
    String group = control.tableGroupId()
        .orElseThrow(BackupMaintenanceOperationStore::unavailableCompletion);
    return new Status(fence.operationId(), fence.generation(), group, state.profileFingerprint(),
        fence.ownerInstance(), fence.ownerEpoch(),
        fence.phase(), fence.blockedReason(), fence.cut(), state.backupWriterTickets().size(),
        state.publication().isPresent(), state.publishedSequence(), state.publishedRevision(),
        state.finalizedSequence(), state.finalizedRevision());
  }

  private static boolean retryable(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    return cause instanceof BackendFailure backend && switch (backend.category()) {
      case TIMEOUT, CANCELLED, UNAVAILABLE, UNKNOWN -> true;
      default -> false;
    };
  }

  private static BackendFailure unavailable() {
    return new BackendFailure(BackendFailure.Category.UNAVAILABLE);
  }

  private static CompletionException unavailableCompletion() {
    return new CompletionException(unavailable());
  }

  private static <T> CompletableFuture<T> unknown() {
    return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
  }

  private record CasResult(Boolean updated, Throwable failure) {}
  private record ReadResult(Optional<ControlSnapshot> found, Throwable failure) {}
}
