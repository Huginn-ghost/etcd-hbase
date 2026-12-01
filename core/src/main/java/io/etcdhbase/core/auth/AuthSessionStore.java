package io.etcdhbase.core.auth;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

/** Strong-read, exact-CAS persistence boundary for authentication-control records. */
public interface AuthSessionStore {
  CompletionStage<Optional<AuthSession>> readSession(ByteKey tokenDigest, RequestScope scope);

  CompletionStage<Boolean> createSessionIfAbsent(AuthSession session, RequestScope scope);

  /** Deletes only the exact observed session after it has been made unavailable. */
  CompletionStage<Boolean> deleteSessionIfUnchanged(AuthSession observed, RequestScope scope);

  CompletionStage<Boolean> compareAndSetSession(
      AuthSession observed, AuthSession replacement, RequestScope scope);

  CompletionStage<Optional<AuthSessionBorrow>> readBorrow(
      ByteKey tokenDigest, ByteKey borrowId, RequestScope scope);

  CompletionStage<Boolean> createBorrowIfAbsent(AuthSessionBorrow borrow, RequestScope scope);

  CompletionStage<Boolean> compareAndSetBorrow(
      AuthSessionBorrow observed, AuthSessionBorrow replacement, RequestScope scope);

  /** Deletes a pending borrow after retirement has fenced its admission. */
  CompletionStage<Boolean> deletePendingBorrowIfUnchanged(
      AuthSessionBorrow observed, RequestScope scope);

  /** Releases an active borrow only after its owner has proved that physical work has drained. */
  CompletionStage<Boolean> releaseBorrowIfUnchanged(AuthSessionBorrow observed, RequestScope scope);

  /** Deletes an active borrow only after its exact runtime instance has been durably fenced. */
  CompletionStage<Boolean> deleteActiveBorrowIfRuntimeFenced(
      AuthSessionBorrow observed, AuthSessionRuntimeLease runtimeFence, RequestScope scope);

  CompletionStage<Optional<AuthSessionRuntimeLease>> readRuntimeLease(
      ByteKey runtimeInstanceId, RequestScope scope);

  CompletionStage<Boolean> createRuntimeLeaseIfAbsent(
      AuthSessionRuntimeLease lease, RequestScope scope);

  CompletionStage<Boolean> compareAndSetRuntimeLease(
      AuthSessionRuntimeLease observed, AuthSessionRuntimeLease replacement, RequestScope scope);

  /** Scans one session's borrow rows in borrow-ID order with strict row and byte bounds. */
  CompletionStage<AuthSessionBorrowPage> scanBorrows(ByteKey tokenDigest,
      Optional<ByteKey> afterBorrowId, int maximumRows, long maximumBytes, RequestScope scope);

  /** Scans one salted bucket of session rows, advancing through every configured bucket. */
  CompletionStage<AuthSessionPage> scanSessions(AuthSessionScanCursor cursor,
      int maximumRows, long maximumBytes, RequestScope scope);

  CompletionStage<Optional<AuthSessionGcCheckpoint>> readSessionGcCheckpoint(RequestScope scope);

  CompletionStage<Boolean> createSessionGcCheckpointIfAbsent(
      AuthSessionGcCheckpoint checkpoint, RequestScope scope);

  CompletionStage<Boolean> compareAndSetSessionGcCheckpoint(
      AuthSessionGcCheckpoint observed, AuthSessionGcCheckpoint replacement, RequestScope scope);

  CompletionStage<Optional<AuthSessionRetirementTodo>> readSessionRetirementTodo(
      ByteKey tokenDigest, RequestScope scope);

  CompletionStage<Boolean> createSessionRetirementTodoIfAbsent(
      AuthSessionRetirementTodo todo, RequestScope scope);

  CompletionStage<Boolean> compareAndSetSessionRetirementTodo(
      AuthSessionRetirementTodo observed, AuthSessionRetirementTodo replacement,
      RequestScope scope);

  CompletionStage<Boolean> deleteSessionRetirementTodoIfUnchanged(
      AuthSessionRetirementTodo observed, RequestScope scope);

  CompletionStage<Optional<AuthSlot>> readSlot(int index, RequestScope scope);

  CompletionStage<Boolean> createSlotIfAbsent(AuthSlot slot, RequestScope scope);

  CompletionStage<Boolean> compareAndSetSlot(
      AuthSlot observed, AuthSlot replacement, RequestScope scope);

  CompletionStage<Optional<SubjectAuthority>> readAuthority(
      ByteKey subjectDigest, RequestScope scope);

  CompletionStage<Boolean> createAuthorityIfAbsent(
      SubjectAuthority authority, RequestScope scope);

  CompletionStage<Boolean> compareAndSetAuthority(
      SubjectAuthority observed, SubjectAuthority replacement, RequestScope scope);
}
