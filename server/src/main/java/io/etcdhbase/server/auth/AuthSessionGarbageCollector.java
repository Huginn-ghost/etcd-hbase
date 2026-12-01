package io.etcdhbase.server.auth;

import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.AuthSessionBorrow;
import io.etcdhbase.core.auth.AuthSessionBorrowPage;
import io.etcdhbase.core.auth.AuthSessionGcCheckpoint;
import io.etcdhbase.core.auth.AuthSessionPage;
import io.etcdhbase.core.auth.AuthSessionRetirementTodo;
import io.etcdhbase.core.auth.AuthSessionRuntimeLease;
import io.etcdhbase.core.auth.AuthSessionScanCursor;
import io.etcdhbase.core.auth.AuthSessionStore;
import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.auth.AuthSlot;
import io.etcdhbase.core.request.RequestScope;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

/** Bounded, resumable retirement of expired authentication sessions. */
final class AuthSessionGarbageCollector {
  private static final int SESSION_PAGE_ROWS = 64;
  private static final long SESSION_PAGE_BYTES = 512L << 10;
  private static final int BORROW_PAGE_ROWS = 64;
  private static final long BORROW_PAGE_BYTES = 256L << 10;
  private static final int MAX_RETIREMENTS_PER_PAGE = 4;
  private static final long RUNTIME_FENCE_CLOCK_SKEW_MILLIS = 5_000;

  private final AuthSessionStore store;
  private final Clock clock;

  AuthSessionGarbageCollector(AuthSessionStore store, Clock clock) {
    this.store = Objects.requireNonNull(store, "store");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /** Advances one durable session page and a bounded number of retirement steps. */
  CompletionStage<Void> runOnePage(RequestScope scope) {
    Objects.requireNonNull(scope, "scope");
    return readOrCreateCheckpoint(scope).thenCompose(checkpoint ->
        store.scanSessions(checkpoint.cursor(), SESSION_PAGE_ROWS, SESSION_PAGE_BYTES, scope)
            .thenCompose(page -> processSessions(page.sessions(), 0, 0, scope)
                .thenCompose(processedSessions -> advanceCheckpoint(checkpoint,
                    checkpoint.after(page, processedSessions), scope, 0))));
  }

  private CompletionStage<Integer> processSessions(List<AuthSession> sessions, int index,
      int retirements, RequestScope scope) {
    if (index >= sessions.size() || retirements >= MAX_RETIREMENTS_PER_PAGE) {
      return CompletableFuture.completedFuture(index);
    }
    AuthSession scanned = sessions.get(index);
    if (!mayNeedRetirement(scanned, clock.millis())) {
      return processSessions(sessions, index + 1, retirements, scope);
    }
    return processSession(scanned, scope).thenCompose(advanced ->
        processSessions(sessions, index + 1, retirements + (advanced ? 1 : 0), scope));
  }

  private CompletionStage<Boolean> processSession(AuthSession scanned, RequestScope scope) {
    return store.readSession(scanned.tokenDigest(), scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.completedFuture(false);
      AuthSession current = found.orElseThrow();
      if (!sameSessionGeneration(scanned, current)) return CompletableFuture.completedFuture(false);
      return store.readSessionRetirementTodo(current.tokenDigest(), scope).thenCompose(foundTodo -> {
        if (foundTodo.isPresent()) {
          AuthSessionRetirementTodo todo = foundTodo.orElseThrow();
          if (!todo.matches(current)) return failed(unavailable());
          return processTodoForSession(todo, current, scope);
        }
        return requiresRetirement(current, scope).thenCompose(required -> {
          if (!required) return CompletableFuture.completedFuture(false);
          return createTodo(current, scope).thenCompose(todo ->
              processTodoForSession(todo, current, scope));
        });
      });
    });
  }

  private CompletionStage<Boolean> processTodoForSession(AuthSessionRetirementTodo todo,
      AuthSession session, RequestScope scope) {
    if (isTerminal(session.status()) && session.status() != todo.terminalStatus()) {
      if (todo.phase() == AuthSessionRetirementTodo.Phase.TOMBSTONED) {
        return failed(unavailable());
      }
      AuthSessionRetirementTodo replacement = todo.withTerminalStatus(session.status());
      return advanceTodo(todo, replacement, scope, 0).thenCompose(advanced -> advanced
          ? processTodo(replacement, scope) : CompletableFuture.completedFuture(false));
    }
    return processTodo(todo, scope);
  }

  private CompletionStage<Boolean> requiresRetirement(AuthSession session, RequestScope scope) {
    if (session.isTombstone()) {
      // New runtimes also write durable borrows while resolving pre-protocol session records.
      return CompletableFuture.completedFuture(true);
    }
    // Protocol-0 rows are safe to retire only after all runtimes that lack durable borrows drain.
    if (session.status() == AuthSession.Status.RETIRING) {
      return CompletableFuture.completedFuture(true);
    }
    if (session.status() == AuthSession.Status.PREPARING
        || session.status() == AuthSession.Status.ACTIVE) {
      return CompletableFuture.completedFuture(clock.millis() >= session.expiresAtEpochMillis());
    }
    if (!isTerminal(session.status())) return CompletableFuture.completedFuture(false);
    return store.readSlot(session.slotIndex(), scope).thenApply(found -> {
      if (found.isEmpty()) return false;
      AuthSlot slot = found.orElseThrow();
      if (slot.generation() > session.slotGeneration() || slot.state() == AuthSlot.State.EMPTY) {
        return false;
      }
      if (slot.generation() != session.slotGeneration()
          || !session.sessionId().equals(slot.sessionId())) throw unavailable();
      return true;
    });
  }

  private CompletionStage<AuthSessionRetirementTodo> createTodo(
      AuthSession session, RequestScope scope) {
    AuthSession.Status terminalStatus = terminalStatus(session, clock.millis());
    AuthSessionRetirementTodo initial = AuthSessionRetirementTodo.start(session, terminalStatus);
    CompletionStage<Boolean> created;
    try {
      created = store.createSessionRetirementTodoIfAbsent(initial, scope);
    } catch (RuntimeException failure) {
      created = CompletableFuture.failedFuture(failure);
    }
    return created.handle((inserted, failure) -> {
      if (failure == null && Boolean.TRUE.equals(inserted)) {
        return CompletableFuture.completedFuture(initial);
      }
      return store.readSessionRetirementTodo(session.tokenDigest(), scope)
          .thenCompose(found -> {
            if (found.isPresent()) {
              AuthSessionRetirementTodo current = found.orElseThrow();
              if (current.matches(session)) {
                return CompletableFuture.completedFuture(current);
              }
            }
            return failed(unavailableWithSuppressed(failure, null));
          }).exceptionallyCompose(readFailure -> failed(
              unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Boolean> processTodo(AuthSessionRetirementTodo todo,
      RequestScope scope) {
    return switch (todo.phase()) {
      case PREPARED -> prepareRetirement(todo, scope);
      case WAITING_FOR_RUNTIME_FENCE -> resumeRuntimeFenceWait(todo, scope);
      case SCANNING_BORROWS -> scanBorrowPage(todo, scope);
      case WAITING_FOR_BORROWS -> advanceTodo(todo,
          todo.withPhase(AuthSessionRetirementTodo.Phase.SCANNING_BORROWS), scope, 0);
      case BORROWS_DRAINED -> tombstoneSession(todo, scope);
      case TOMBSTONED -> releaseSlotAndDeleteTodo(todo, scope);
    };
  }

  private CompletionStage<Boolean> resumeRuntimeFenceWait(
      AuthSessionRetirementTodo todo, RequestScope scope) {
    AuthSessionRetirementTodo scanning = todo.withPhase(
        AuthSessionRetirementTodo.Phase.SCANNING_BORROWS);
    return advanceTodo(todo, scanning, scope, 0).thenCompose(advanced -> advanced
        ? processTodo(scanning, scope) : CompletableFuture.completedFuture(false));
  }

  private CompletionStage<Boolean> prepareRetirement(AuthSessionRetirementTodo todo,
      RequestScope scope) {
    return retireSession(todo, scope).thenCompose(retired -> {
      if (!retired) return CompletableFuture.completedFuture(false);
      return moveSlot(todo, AuthSlot.State.RETIRING, scope, 0).thenCompose(ignored -> {
        return advanceTodo(todo,
            todo.withPhase(AuthSessionRetirementTodo.Phase.SCANNING_BORROWS), scope, 0);
      });
    });
  }

  private CompletionStage<Boolean> retireSession(AuthSessionRetirementTodo todo,
      RequestScope scope) {
    return store.readSession(todo.tokenDigest(), scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.completedFuture(true);
      AuthSession session = found.orElseThrow();
      if (!todo.matches(session)) return failed(unavailable());
      if (isTerminal(session.status())) {
        return session.status() == todo.terminalStatus()
            ? CompletableFuture.completedFuture(true)
            : retargetTodo(todo, session.status(), scope).thenApply(ignored -> false);
      }
      if (session.status() == AuthSession.Status.RETIRING) {
        return CompletableFuture.completedFuture(true);
      }
      if (clock.millis() < session.expiresAtEpochMillis()) {
        return CompletableFuture.completedFuture(false);
      }
      AuthSession retiring = session.withStatus(AuthSession.Status.RETIRING);
      return compareAndSetSession(session, retiring, scope, 0).thenCompose(updated -> {
        if (updated.status() == AuthSession.Status.RETIRING) {
          return CompletableFuture.completedFuture(true);
        }
        if (isTerminal(updated.status())) {
          if (updated.status() == todo.terminalStatus()) {
            return CompletableFuture.completedFuture(true);
          }
          return retargetTodo(todo, updated.status(), scope).thenApply(ignored -> false);
        }
        return failed(unavailable());
      });
    });
  }

  private CompletionStage<Boolean> scanBorrowPage(AuthSessionRetirementTodo todo,
      RequestScope scope) {
    return store.scanBorrows(todo.tokenDigest(), todo.afterBorrowId(), BORROW_PAGE_ROWS,
        BORROW_PAGE_BYTES, scope).thenCompose(page -> inspectBorrowPage(todo, page, 0, scope));
  }

  private CompletionStage<Boolean> inspectBorrowPage(AuthSessionRetirementTodo todo,
      AuthSessionBorrowPage page, int index, RequestScope scope) {
    if (index >= page.borrows().size()) {
      AuthSessionRetirementTodo replacement;
      if (page.exhausted()) {
        replacement = todo.withPhase(AuthSessionRetirementTodo.Phase.BORROWS_DRAINED);
      } else {
        replacement = todo.withBorrowProgress(page.lastBorrowId(), false);
      }
      return advanceTodo(todo, replacement, scope, 0);
    }
    AuthSessionBorrow borrow = page.borrows().get(index);
    if (!borrowMatches(todo, borrow)) return failed(unavailable());
    if (borrow.state() == AuthSessionBorrow.State.ACTIVE) {
      return retireFencedRuntimeBorrow(borrow, scope, 0).thenCompose(retired -> retired
          ? inspectBorrowPage(todo, page, index + 1, scope)
          : advanceTodo(todo, todo.withPhase(AuthSessionRetirementTodo.Phase.WAITING_FOR_BORROWS),
              scope, 0));
    }
    return deletePendingBorrow(todo, borrow, scope, 0).thenCompose(active -> active
        ? advanceTodo(todo, todo.withPhase(AuthSessionRetirementTodo.Phase.WAITING_FOR_BORROWS),
            scope, 0)
        : inspectBorrowPage(todo, page, index + 1, scope));
  }

  /**
   * An ACTIVE borrow can be reclaimed only after its runtime lease has expired and a durable
   * compare-and-set has made that runtime generation permanently fenced.
   */
  private CompletionStage<Boolean> retireFencedRuntimeBorrow(
      AuthSessionBorrow borrow, RequestScope scope, int attempt) {
    return store.readRuntimeLease(borrow.runtimeInstanceId(), scope).thenCompose(found -> {
      if (found.isEmpty()) {
        return CompletableFuture.completedFuture(false);
      }
      AuthSessionRuntimeLease lease = found.orElseThrow();
      if (lease.state() == AuthSessionRuntimeLease.State.FENCED) {
        return deleteBorrowAfterRuntimeFence(borrow, lease, scope, 0);
      }
      Optional<AuthSessionRuntimeLease> fence = lease.fenceIfExpired(
          clock.millis(), RUNTIME_FENCE_CLOCK_SKEW_MILLIS);
      if (fence.isEmpty()) return CompletableFuture.completedFuture(false);
      AuthSessionRuntimeLease fenced = fence.orElseThrow();
      CompletionStage<Boolean> changed;
      try {
        changed = store.compareAndSetRuntimeLease(lease, fenced, scope);
      } catch (RuntimeException failure) {
        changed = CompletableFuture.failedFuture(failure);
      }
      return changed.handle((updated, failure) -> {
        if (failure == null && Boolean.TRUE.equals(updated)) {
          return deleteBorrowAfterRuntimeFence(borrow, fenced, scope, 0);
        }
        if (attempt > 0) {
          return AuthSessionGarbageCollector.<Boolean>failed(
              unavailableWithSuppressed(failure, null));
        }
        return retireFencedRuntimeBorrow(borrow, scope, attempt + 1)
            .exceptionallyCompose(readFailure -> AuthSessionGarbageCollector.<Boolean>failed(
                unavailableWithSuppressed(failure, unwrap(readFailure))));
      }).thenCompose(stage -> stage);
    });
  }

  private CompletionStage<Boolean> deleteBorrowAfterRuntimeFence(
      AuthSessionBorrow borrow, AuthSessionRuntimeLease fence, RequestScope scope, int attempt) {
    CompletionStage<Boolean> deleted;
    try {
      deleted = store.deleteActiveBorrowIfRuntimeFenced(borrow, fence, scope);
    } catch (RuntimeException failure) {
      deleted = CompletableFuture.failedFuture(failure);
    }
    return deleted.handle((removed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(removed)) {
        return CompletableFuture.completedFuture(true);
      }
      return store.readBorrow(borrow.tokenDigest(), borrow.borrowId(), scope).thenCompose(found -> {
        if (found.isEmpty()) return CompletableFuture.completedFuture(true);
        AuthSessionBorrow current = found.orElseThrow();
        if (!sameBorrow(borrow, current) || current.state() != AuthSessionBorrow.State.ACTIVE) {
          return failed(unavailableWithSuppressed(failure, null));
        }
        if (attempt == 0 && current.equals(borrow)) {
          return deleteBorrowAfterRuntimeFence(current, fence, scope, 1);
        }
        return failed(unavailableWithSuppressed(failure, null));
      }).exceptionallyCompose(readFailure -> failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Boolean> deletePendingBorrow(AuthSessionRetirementTodo todo,
      AuthSessionBorrow pending, RequestScope scope, int attempt) {
    CompletionStage<Boolean> deleted;
    try {
      deleted = store.deletePendingBorrowIfUnchanged(pending, scope);
    } catch (RuntimeException failure) {
      deleted = CompletableFuture.failedFuture(failure);
    }
    return deleted.handle((removed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(removed)) {
        return CompletableFuture.completedFuture(false);
      }
      return store.readBorrow(todo.tokenDigest(), pending.borrowId(), scope).thenCompose(found -> {
        if (found.isEmpty()) return CompletableFuture.completedFuture(false);
        AuthSessionBorrow current = found.orElseThrow();
        if (!borrowMatches(todo, current)) return failed(unavailableWithSuppressed(failure, null));
        if (current.state() == AuthSessionBorrow.State.ACTIVE) {
          return CompletableFuture.completedFuture(true);
        }
        if (attempt == 0 && current.equals(pending)) {
          return deletePendingBorrow(todo, pending, scope, 1);
        }
        return failed(unavailableWithSuppressed(failure, null));
      }).exceptionallyCompose(readFailure -> failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Boolean> tombstoneSession(AuthSessionRetirementTodo todo,
      RequestScope scope) {
    return store.readSession(todo.tokenDigest(), scope).thenCompose(found -> {
      if (found.isEmpty()) return advanceTodo(todo,
          todo.withPhase(AuthSessionRetirementTodo.Phase.TOMBSTONED), scope, 0);
      AuthSession session = found.orElseThrow();
      if (!todo.matches(session)) return failed(unavailable());
      if (isTerminal(session.status()) && session.status() != todo.terminalStatus()) {
        return retargetTodo(todo, session.status(), scope).thenApply(ignored -> false);
      }
      if (session.status() == todo.terminalStatus() && session.isTombstone()) {
        return advanceTodo(todo, todo.withPhase(AuthSessionRetirementTodo.Phase.TOMBSTONED),
            scope, 0);
      }
      if (session.status() != AuthSession.Status.RETIRING
          && session.status() != todo.terminalStatus()) return failed(unavailable());
      AuthSession tombstone = session.asTombstone(todo.terminalStatus());
      return compareAndSetSession(session, tombstone, scope, 0).thenCompose(updated -> {
        if (updated.status() == todo.terminalStatus() && updated.isTombstone()) {
          return advanceTodo(todo, todo.withPhase(AuthSessionRetirementTodo.Phase.TOMBSTONED),
              scope, 0);
        }
        if (isTerminal(updated.status()) && updated.status() != todo.terminalStatus()) {
          return retargetTodo(todo, updated.status(), scope).thenApply(ignored -> false);
        }
        return failed(unavailable());
      });
    });
  }

  private CompletionStage<Boolean> releaseSlotAndDeleteTodo(AuthSessionRetirementTodo todo,
      RequestScope scope) {
    return moveSlot(todo, AuthSlot.State.EMPTY, scope, 0)
        .thenCompose(ignored -> deleteTodo(todo, scope, 0))
        .thenApply(ignored -> true);
  }

  private CompletionStage<Void> moveSlot(AuthSessionRetirementTodo todo, AuthSlot.State target,
      RequestScope scope, int attempt) {
    return store.readSlot(todo.slotIndex(), scope).thenCompose(found -> {
      if (found.isEmpty()) {
        return target == AuthSlot.State.EMPTY ? CompletableFuture.<Void>completedFuture(null)
            : AuthSessionGarbageCollector.<Void>failed(unavailable());
      }
      AuthSlot current = found.orElseThrow();
      if (current.generation() > todo.slotGeneration()) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      if (current.generation() < todo.slotGeneration()) {
        return AuthSessionGarbageCollector.<Void>failed(unavailable());
      }
      if (current.state() == AuthSlot.State.EMPTY) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      if (!todo.sessionId().equals(current.sessionId())) {
        return AuthSessionGarbageCollector.<Void>failed(unavailable());
      }
      if (target == AuthSlot.State.RETIRING && current.state() == AuthSlot.State.RETIRING) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      if (target == AuthSlot.State.EMPTY && current.state() != AuthSlot.State.RETIRING) {
        return moveSlot(todo, AuthSlot.State.RETIRING, scope, attempt + 1)
            .thenCompose(ignored -> moveSlot(todo, AuthSlot.State.EMPTY, scope, attempt + 1));
      }
      AuthSlot replacement = target == AuthSlot.State.RETIRING
          ? new AuthSlot(current.index(), current.generation(), current.sessionId(),
              current.operationId(), AuthSlot.State.RETIRING)
          : new AuthSlot(current.index(), current.generation(), null, null, AuthSlot.State.EMPTY);
      return compareAndSetSlot(todo, current, replacement, target, scope, attempt);
    });
  }

  private CompletionStage<Void> compareAndSetSlot(AuthSessionRetirementTodo todo,
      AuthSlot observed, AuthSlot replacement, AuthSlot.State target, RequestScope scope,
      int attempt) {
    CompletionStage<Boolean> updated;
    try {
      updated = store.compareAndSetSlot(observed, replacement, scope);
    } catch (RuntimeException failure) {
      updated = CompletableFuture.failedFuture(failure);
    }
    return updated.handle((changed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(changed)) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      return store.readSlot(todo.slotIndex(), scope).thenCompose(found -> {
        if (found.isEmpty()) {
          return target == AuthSlot.State.EMPTY ? CompletableFuture.<Void>completedFuture(null)
              : AuthSessionGarbageCollector.<Void>failed(unavailableWithSuppressed(failure, null));
        }
        AuthSlot current = found.orElseThrow();
        if (current.generation() > todo.slotGeneration()
            || current.state() == AuthSlot.State.EMPTY) {
          return CompletableFuture.<Void>completedFuture(null);
        }
        if (current.generation() != todo.slotGeneration()
            || !todo.sessionId().equals(current.sessionId())) {
          return AuthSessionGarbageCollector.<Void>failed(unavailableWithSuppressed(failure, null));
        }
        if (current.equals(replacement)) return CompletableFuture.<Void>completedFuture(null);
        if (attempt < 2) return moveSlot(todo, target, scope, attempt + 1);
        return AuthSessionGarbageCollector.<Void>failed(unavailableWithSuppressed(failure, null));
      }).exceptionallyCompose(readFailure -> AuthSessionGarbageCollector.<Void>failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<AuthSession> compareAndSetSession(AuthSession observed,
      AuthSession replacement, RequestScope scope, int attempt) {
    CompletionStage<Boolean> updated;
    try {
      updated = store.compareAndSetSession(observed, replacement, scope);
    } catch (RuntimeException failure) {
      updated = CompletableFuture.failedFuture(failure);
    }
    return updated.handle((changed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(changed)) {
        return CompletableFuture.completedFuture(replacement);
      }
      return store.readSession(observed.tokenDigest(), scope).thenCompose(found -> {
        if (found.isEmpty()) return failed(unavailableWithSuppressed(failure, null));
        AuthSession current = found.orElseThrow();
        if (!sameSessionGeneration(observed, current)) {
          return failed(unavailableWithSuppressed(failure, null));
        }
        if (current.equals(replacement)) return CompletableFuture.completedFuture(current);
        if (isTerminal(current.status())) {
          if (current.status() != replacement.status()) {
            return CompletableFuture.completedFuture(current);
          }
          if (attempt == 0 && replacement.isTombstone()) {
            return compareAndSetSession(current, replacement, scope, 1);
          }
          return failed(unavailableWithSuppressed(failure, null));
        }
        if (attempt == 0 && current.equals(observed)) {
          return compareAndSetSession(observed, replacement, scope, 1);
        }
        return failed(unavailableWithSuppressed(failure, null));
      }).exceptionallyCompose(readFailure -> failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Boolean> retargetTodo(AuthSessionRetirementTodo todo,
      AuthSession.Status terminalStatus, RequestScope scope) {
    if (!isTerminal(terminalStatus)
        || todo.phase() == AuthSessionRetirementTodo.Phase.TOMBSTONED) {
      return failed(unavailable());
    }
    return advanceTodo(todo, todo.withTerminalStatus(terminalStatus), scope, 0);
  }

  private CompletionStage<Boolean> advanceTodo(AuthSessionRetirementTodo observed,
      AuthSessionRetirementTodo replacement, RequestScope scope, int attempt) {
    if (!observed.allowsReplacement(replacement)) return failed(unavailable());
    CompletionStage<Boolean> updated;
    try {
      updated = store.compareAndSetSessionRetirementTodo(observed, replacement, scope);
    } catch (RuntimeException failure) {
      updated = CompletableFuture.failedFuture(failure);
    }
    return updated.handle((changed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(changed)) {
        return CompletableFuture.completedFuture(true);
      }
      return store.readSessionRetirementTodo(observed.tokenDigest(), scope).thenCompose(found -> {
        if (found.isEmpty()) return failed(unavailableWithSuppressed(failure, null));
        AuthSessionRetirementTodo current = found.orElseThrow();
        if (!sameTodoIdentity(observed, current)) {
          return failed(unavailableWithSuppressed(failure, null));
        }
        if (current.equals(replacement)) return CompletableFuture.completedFuture(true);
        if (current.equals(observed) && attempt == 0) {
          return advanceTodo(observed, replacement, scope, 1);
        }
        return CompletableFuture.completedFuture(false);
      }).exceptionallyCompose(readFailure -> failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Void> deleteTodo(AuthSessionRetirementTodo todo,
      RequestScope scope, int attempt) {
    CompletionStage<Boolean> deleted;
    try {
      deleted = store.deleteSessionRetirementTodoIfUnchanged(todo, scope);
    } catch (RuntimeException failure) {
      deleted = CompletableFuture.failedFuture(failure);
    }
    return deleted.handle((removed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(removed)) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      return store.readSessionRetirementTodo(todo.tokenDigest(), scope).thenCompose(found -> {
        if (found.isEmpty()) return CompletableFuture.<Void>completedFuture(null);
        AuthSessionRetirementTodo current = found.orElseThrow();
        if (!sameTodoIdentity(todo, current)) {
          return AuthSessionGarbageCollector.<Void>failed(unavailableWithSuppressed(failure, null));
        }
        if (!current.equals(todo)) return CompletableFuture.<Void>completedFuture(null);
        if (attempt == 0) return deleteTodo(todo, scope, 1);
        return CompletableFuture.<Void>completedFuture(null);
      }).exceptionallyCompose(readFailure -> AuthSessionGarbageCollector.<Void>failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<AuthSessionGcCheckpoint> readOrCreateCheckpoint(RequestScope scope) {
    return store.readSessionGcCheckpoint(scope).thenCompose(found -> {
      if (found.isPresent()) return CompletableFuture.completedFuture(found.orElseThrow());
      AuthSessionGcCheckpoint initial = AuthSessionGcCheckpoint.start();
      CompletionStage<Boolean> created;
      try {
        created = store.createSessionGcCheckpointIfAbsent(initial, scope);
      } catch (RuntimeException failure) {
        created = CompletableFuture.failedFuture(failure);
      }
      return created.handle((inserted, failure) -> {
        if (failure == null && Boolean.TRUE.equals(inserted)) {
          return CompletableFuture.<AuthSessionGcCheckpoint>completedFuture(initial);
        }
      return store.readSessionGcCheckpoint(scope).thenCompose(current -> current.isPresent()
          ? CompletableFuture.completedFuture(current.orElseThrow())
          : AuthSessionGarbageCollector.<AuthSessionGcCheckpoint>failed(
              unavailableWithSuppressed(failure, null)))
            .exceptionallyCompose(readFailure -> AuthSessionGarbageCollector.<AuthSessionGcCheckpoint>failed(
                unavailableWithSuppressed(failure, unwrap(readFailure))));
      }).thenCompose(stage -> stage);
    });
  }

  private CompletionStage<Void> advanceCheckpoint(AuthSessionGcCheckpoint observed,
      AuthSessionGcCheckpoint replacement, RequestScope scope, int attempt) {
    CompletionStage<Boolean> updated;
    try {
      updated = store.compareAndSetSessionGcCheckpoint(observed, replacement, scope);
    } catch (RuntimeException failure) {
      updated = CompletableFuture.failedFuture(failure);
    }
    return updated.handle((changed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(changed)) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      return store.readSessionGcCheckpoint(scope).thenCompose(found -> {
        if (found.isEmpty()) {
          return AuthSessionGarbageCollector.<Void>failed(unavailableWithSuppressed(failure, null));
        }
        AuthSessionGcCheckpoint current = found.orElseThrow();
        if (current.equals(replacement) || current.completedPages() > observed.completedPages()) {
          return CompletableFuture.<Void>completedFuture(null);
        }
        if (current.equals(observed) && attempt == 0) {
          return advanceCheckpoint(observed, replacement, scope, 1);
        }
        return AuthSessionGarbageCollector.<Void>failed(unavailableWithSuppressed(failure, null));
      }).exceptionallyCompose(readFailure -> AuthSessionGarbageCollector.<Void>failed(
          unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(stage -> stage);
  }

  private static boolean mayNeedRetirement(AuthSession session, long nowEpochMillis) {
    return switch (session.status()) {
      case PREPARING, ACTIVE -> nowEpochMillis >= session.expiresAtEpochMillis();
      case RETIRING, REVOKED, EXPIRED -> true;
    };
  }

  private static AuthSession.Status terminalStatus(AuthSession session, long nowEpochMillis) {
    if (session.status() == AuthSession.Status.REVOKED
        || session.status() == AuthSession.Status.EXPIRED) return session.status();
    return nowEpochMillis >= session.expiresAtEpochMillis()
        ? AuthSession.Status.EXPIRED : AuthSession.Status.REVOKED;
  }

  private static boolean borrowMatches(AuthSessionRetirementTodo todo, AuthSessionBorrow borrow) {
    return todo.tokenDigest().equals(borrow.tokenDigest())
        && todo.sessionId().equals(borrow.sessionId())
        && todo.slotIndex() == borrow.slotIndex()
        && todo.slotGeneration() == borrow.slotGeneration();
  }

  private static boolean sameBorrow(AuthSessionBorrow left, AuthSessionBorrow right) {
    return left.tokenDigest().equals(right.tokenDigest())
        && left.sessionId().equals(right.sessionId())
        && left.slotIndex() == right.slotIndex()
        && left.slotGeneration() == right.slotGeneration()
        && left.borrowId().equals(right.borrowId())
        && left.runtimeInstanceId().equals(right.runtimeInstanceId())
        && left.createdAtEpochMillis() == right.createdAtEpochMillis()
        && left.state() == right.state();
  }

  private static boolean sameSessionGeneration(AuthSession left, AuthSession right) {
    return left.tokenDigest().equals(right.tokenDigest())
        && left.sessionId().equals(right.sessionId())
        && left.slotIndex() == right.slotIndex()
        && left.slotGeneration() == right.slotGeneration()
        && left.borrowProtocolVersion() == right.borrowProtocolVersion();
  }

  private static boolean sameTodoIdentity(AuthSessionRetirementTodo left,
      AuthSessionRetirementTodo right) {
    return left.tokenDigest().equals(right.tokenDigest())
        && left.sessionId().equals(right.sessionId())
        && left.slotIndex() == right.slotIndex()
        && left.slotGeneration() == right.slotGeneration()
        && left.borrowProtocolVersion() == right.borrowProtocolVersion();
  }

  private static boolean isTerminal(AuthSession.Status status) {
    return status == AuthSession.Status.REVOKED || status == AuthSession.Status.EXPIRED;
  }

  private static AuthSessionException unavailable() {
    return new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
  }

  private static AuthSessionException unavailableWithSuppressed(
      Throwable first, Throwable second) {
    AuthSessionException unavailable = unavailable();
    if (first != null) unavailable.addSuppressed(unwrap(first));
    if (second != null) unavailable.addSuppressed(unwrap(second));
    return unavailable;
  }

  private static Throwable unwrap(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    return failure;
  }

  private static <T> CompletionStage<T> failed(Throwable failure) {
    return CompletableFuture.failedFuture(failure);
  }
}
