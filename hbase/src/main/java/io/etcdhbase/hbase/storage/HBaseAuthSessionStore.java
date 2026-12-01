package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.AuthSessionBorrow;
import io.etcdhbase.core.auth.AuthSessionBorrowPage;
import io.etcdhbase.core.auth.AuthSessionGcCheckpoint;
import io.etcdhbase.core.auth.AuthSessionPage;
import io.etcdhbase.core.auth.AuthSessionRetirementTodo;
import io.etcdhbase.core.auth.AuthSessionRuntimeLease;
import io.etcdhbase.core.auth.AuthSessionScanCursor;
import io.etcdhbase.core.auth.AuthDeploymentRegistry;
import io.etcdhbase.core.auth.AuthDeploymentRegistryStore;
import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.auth.AuthSessionStore;
import io.etcdhbase.core.auth.AuthSlot;
import io.etcdhbase.core.auth.SubjectAuthority;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.AuthControlKeyCodec;
import io.etcdhbase.hbase.codec.AuthMessages;
import io.etcdhbase.hbase.codec.AuthDeploymentRegistryMessages;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.error.HBaseFailures;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;

/** Strong-read, exact-byte CAS store for the isolated J50 authentication-control table. */
public final class HBaseAuthSessionStore
    implements AuthSessionStore, AuthDeploymentRegistryStore {
  public static final int MAX_RECORD_BYTES = AuthMessages.MAX_RECORD_BYTES;
  public static final int MAX_SCAN_ROWS = 256;
  public static final long MAX_SCAN_BYTES = 1L << 20;
  private static final byte[] VALUE = {'r'};

  private final AsyncConnection connection;
  private final AuthControlBinding binding;

  HBaseAuthSessionStore(AsyncConnection connection, AuthControlBinding binding) {
    this.connection = Objects.requireNonNull(connection, "connection");
    this.binding = Objects.requireNonNull(binding, "binding");
  }

  /** Opens the pre-provisioned control table using the independently authorized service identity. */
  public static CompletableFuture<HBaseAuthSessionStore> open(
      HBaseConnectionFactory connections, AuthorizedBackendIdentity identity,
      AuthControlBinding binding, RequestScope scope) {
    Objects.requireNonNull(connections, "connections");
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(scope, "scope");
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, identity).thenCompose(connection ->
        HBaseRequestCompletion.startRequest(scope, () ->
            connection.getAdmin().getDescriptor(binding.table()).thenApply(descriptor -> {
              binding.validate(descriptor);
              return new HBaseAuthSessionStore(connection, binding);
            }))).exceptionallyCompose(failure -> CompletableFuture.failedFuture(
                HBaseFailures.classify(failure)));
  }

  @Override
  public CompletionStage<Optional<AuthDeploymentRegistry>> readRegistry(RequestScope scope) {
    byte[] row = binding.keyCodec().deploymentRegistry(binding.trustDomain());
    return execute(scope, (table, timeout) -> table.get(new Get(row)
        .setConsistency(Consistency.STRONG).addColumn(binding.family(), VALUE)))
        .thenApply(result -> {
          try {
            return decode(result, row).map(bytes -> {
              var registry = AuthDeploymentRegistryMessages.decode(bytes);
              if (!registry.trustDomain().equals(binding.trustDomain())) throw invalidRecord();
              return registry;
            });
          } catch (IllegalArgumentException malformed) {
            throw new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
          }
        });
  }

  @Override
  public CompletionStage<Boolean> createRegistryIfAbsent(AuthDeploymentRegistry initial,
      RequestScope scope) {
    Objects.requireNonNull(initial, "initial");
    if (!initial.trustDomain().equals(binding.trustDomain()) || initial.configurationGeneration() != 1
        || initial.revision() != 1 || initial.revocation() != null) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("invalid initial deployment registry"));
    }
    return create(binding.keyCodec().deploymentRegistry(binding.trustDomain()),
        AuthDeploymentRegistryMessages.encode(initial), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetRegistry(AuthDeploymentRegistry observed,
      AuthDeploymentRegistry replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    if (!observed.trustDomain().equals(binding.trustDomain()) || !observed.permitsReplacement(replacement)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("invalid deployment registry transition"));
    }
    return compareAndSet(binding.keyCodec().deploymentRegistry(binding.trustDomain()),
        AuthDeploymentRegistryMessages.encode(observed), AuthDeploymentRegistryMessages.encode(replacement),
        scope);
  }

  @Override
  public CompletionStage<Optional<AuthSession>> readSession(ByteKey tokenDigest, RequestScope scope) {
    requireDigest(tokenDigest, "tokenDigest");
    byte[] row = binding.keyCodec().session(tokenDigest);
    return read(row, scope).thenApply(value -> value.map(bytes -> {
      AuthSession session = AuthMessages.decodeSession(bytes);
      if (!session.tokenDigest().equals(tokenDigest)
          || !session.trustDomain().equals(binding.trustDomain())) throw invalidRecord();
      return session;
    }));
  }

  @Override
  public CompletionStage<Boolean> createSessionIfAbsent(AuthSession session, RequestScope scope) {
    Objects.requireNonNull(session, "session");
    if (!session.trustDomain().equals(binding.trustDomain())) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "session trust domain does not match its auth-control table"));
    }
    byte[] row = binding.keyCodec().session(session.tokenDigest());
    return create(row, AuthMessages.encode(session), scope);
  }

  @Override
  public CompletionStage<Boolean> deleteSessionIfUnchanged(AuthSession observed, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    if (observed.status() == AuthSession.Status.ACTIVE
        || observed.status() == AuthSession.Status.PREPARING) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "active auth sessions must be retired before deletion"));
    }
    byte[] row = binding.keyCodec().session(observed.tokenDigest());
    return deleteExact(row, AuthMessages.encode(observed), scope).thenCompose(deleted -> {
      if (deleted || observed.borrowProtocolVersion() != 0
          || observed.credentialEnvelope() == null) {
        return CompletableFuture.completedFuture(deleted);
      }
      return deleteExact(row, AuthMessages.encodeLegacySessionV1(observed), scope);
    });
  }

  @Override
  public CompletionStage<Boolean> compareAndSetSession(
      AuthSession observed, AuthSession replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (!observed.tokenDigest().equals(replacement.tokenDigest())
        || !observed.sessionId().equals(replacement.sessionId())
        || !sameSessionIdentityAndMetadata(observed, replacement)
        || !allowedEnvelopeTransition(observed, replacement)
        || !allowedSessionTransition(observed.status(), replacement.status())) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "session CAS must preserve identity and follow a terminal-safe transition"));
    }
    byte[] row = binding.keyCodec().session(observed.tokenDigest());
    byte[] replacementBytes = AuthMessages.encode(replacement);
    return compareAndSet(row, AuthMessages.encode(observed), replacementBytes, scope)
        .thenCompose(updated -> {
          if (updated || observed.borrowProtocolVersion() != 0
              || observed.credentialEnvelope() == null) {
            return CompletableFuture.completedFuture(updated);
          }
          return compareAndSet(row, AuthMessages.encodeLegacySessionV1(observed),
              replacementBytes, scope);
        });
  }

  @Override
  public CompletionStage<Optional<AuthSessionBorrow>> readBorrow(
      ByteKey tokenDigest, ByteKey borrowId, RequestScope scope) {
    requireDigest(tokenDigest, "tokenDigest");
    requireBytes(borrowId, 16, "borrowId");
    byte[] row = binding.keyCodec().sessionBorrow(tokenDigest, borrowId);
    return read(row, scope).thenApply(value -> value.map(bytes -> {
      AuthSessionBorrow borrow = AuthMessages.decodeBorrow(bytes);
      if (!borrow.tokenDigest().equals(tokenDigest) || !borrow.borrowId().equals(borrowId)) {
        throw invalidRecord();
      }
      return borrow;
    }));
  }

  @Override
  public CompletionStage<Boolean> createBorrowIfAbsent(AuthSessionBorrow borrow, RequestScope scope) {
    Objects.requireNonNull(borrow, "borrow");
    return create(binding.keyCodec().sessionBorrow(borrow.tokenDigest(), borrow.borrowId()),
        AuthMessages.encode(borrow), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetBorrow(
      AuthSessionBorrow observed, AuthSessionBorrow replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (!sameBorrowExceptState(observed, replacement)
        || observed.state() != AuthSessionBorrow.State.PENDING
        || replacement.state() != AuthSessionBorrow.State.ACTIVE) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "borrow CAS must only admit an unchanged pending borrow"));
    }
    return compareAndSet(binding.keyCodec().sessionBorrow(observed.tokenDigest(), observed.borrowId()),
        AuthMessages.encode(observed), AuthMessages.encode(replacement), scope);
  }

  @Override
  public CompletionStage<Boolean> deletePendingBorrowIfUnchanged(
      AuthSessionBorrow observed, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    if (observed.state() != AuthSessionBorrow.State.PENDING) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "only a pending borrow may be discarded without physical drain"));
    }
    return deleteExact(binding.keyCodec().sessionBorrow(observed.tokenDigest(), observed.borrowId()),
        AuthMessages.encode(observed), scope);
  }

  @Override
  public CompletionStage<Boolean> releaseBorrowIfUnchanged(
      AuthSessionBorrow observed, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    if (observed.state() != AuthSessionBorrow.State.ACTIVE) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "only an admitted borrow can be released after physical drain"));
    }
    return deleteExact(binding.keyCodec().sessionBorrow(observed.tokenDigest(), observed.borrowId()),
        AuthMessages.encode(observed), scope);
  }

  @Override
  public CompletionStage<Boolean> deleteActiveBorrowIfRuntimeFenced(
      AuthSessionBorrow observed, AuthSessionRuntimeLease runtimeFence, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(runtimeFence, "runtimeFence");
    if (observed.state() != AuthSessionBorrow.State.ACTIVE
        || runtimeFence.state() != AuthSessionRuntimeLease.State.FENCED
        || !observed.runtimeInstanceId().equals(runtimeFence.runtimeInstanceId())) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "an active borrow may be removed only with its runtime fence"));
    }
    byte[] runtimeRow = binding.keyCodec().sessionRuntimeLease(runtimeFence.runtimeInstanceId());
    return read(runtimeRow, scope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.completedFuture(false);
      AuthSessionRuntimeLease current = AuthMessages.decodeRuntimeLease(found.orElseThrow());
      if (!current.equals(runtimeFence)) return CompletableFuture.completedFuture(false);
      return deleteExact(binding.keyCodec().sessionBorrow(
          observed.tokenDigest(), observed.borrowId()), AuthMessages.encode(observed), scope);
    });
  }

  @Override
  public CompletionStage<Optional<AuthSessionRuntimeLease>> readRuntimeLease(
      ByteKey runtimeInstanceId, RequestScope scope) {
    requireBytes(runtimeInstanceId, 16, "runtimeInstanceId");
    byte[] row = binding.keyCodec().sessionRuntimeLease(runtimeInstanceId);
    return read(row, scope).thenApply(value -> value.map(bytes -> {
      AuthSessionRuntimeLease lease = AuthMessages.decodeRuntimeLease(bytes);
      if (!lease.runtimeInstanceId().equals(runtimeInstanceId)) throw invalidRecord();
      return lease;
    }));
  }

  @Override
  public CompletionStage<Boolean> createRuntimeLeaseIfAbsent(
      AuthSessionRuntimeLease lease, RequestScope scope) {
    Objects.requireNonNull(lease, "lease");
    if (lease.state() != AuthSessionRuntimeLease.State.ACTIVE || lease.generation() != 1) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "new runtime leases must start active at generation one"));
    }
    // Keep the fence tombstone durable: an old process must not recreate its lease after a long pause.
    return create(binding.keyCodec().sessionRuntimeLease(lease.runtimeInstanceId()),
        AuthMessages.encode(lease), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetRuntimeLease(
      AuthSessionRuntimeLease observed, AuthSessionRuntimeLease replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (!observed.allowsReplacement(replacement)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "runtime lease CAS must extend or fence the exact active generation"));
    }
    return compareAndSet(binding.keyCodec().sessionRuntimeLease(observed.runtimeInstanceId()),
        AuthMessages.encode(observed), AuthMessages.encode(replacement), scope);
  }

  @Override
  public CompletionStage<AuthSessionBorrowPage> scanBorrows(ByteKey tokenDigest,
      Optional<ByteKey> afterBorrowId, int maximumRows, long maximumBytes, RequestScope scope) {
    requireDigest(tokenDigest, "tokenDigest");
    Objects.requireNonNull(afterBorrowId, "afterBorrowId");
    validateScanBudget(maximumRows, maximumBytes);
    AuthControlKeyCodec.ScanBounds bounds = binding.keyCodec()
        .sessionBorrowBounds(tokenDigest, afterBorrowId);
    Scan scan = new Scan().withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setLimit(maximumRows + 1).setCaching(1).setMaxResultSize(maximumBytes)
        .addFamily(binding.family());
    return scan(scan, scope, new BorrowPageCollector(tokenDigest, afterBorrowId,
        maximumRows, maximumBytes));
  }

  @Override
  public CompletionStage<AuthSessionPage> scanSessions(AuthSessionScanCursor cursor,
      int maximumRows, long maximumBytes, RequestScope scope) {
    Objects.requireNonNull(cursor, "cursor");
    validateScanBudget(maximumRows, maximumBytes);
    AuthControlKeyCodec.ScanBounds bounds = binding.keyCodec()
        .sessionBucketBounds(cursor.bucket(), cursor.afterTokenDigest());
    Scan scan = new Scan().withStartRow(bounds.startRow(), bounds.startInclusive())
        .withStopRow(bounds.stopRow(), bounds.stopInclusive())
        .setLimit(maximumRows + 1).setCaching(1).setMaxResultSize(maximumBytes)
        .addFamily(binding.family());
    return scan(scan, scope, new SessionPageCollector(cursor, maximumRows, maximumBytes));
  }

  @Override
  public CompletionStage<Optional<AuthSessionGcCheckpoint>> readSessionGcCheckpoint(RequestScope scope) {
    byte[] row = binding.keyCodec().sessionGcCheckpoint();
    return read(row, scope).thenApply(value -> value.map(AuthMessages::decodeGcCheckpoint));
  }

  @Override
  public CompletionStage<Boolean> createSessionGcCheckpointIfAbsent(
      AuthSessionGcCheckpoint checkpoint, RequestScope scope) {
    Objects.requireNonNull(checkpoint, "checkpoint");
    return create(binding.keyCodec().sessionGcCheckpoint(), AuthMessages.encode(checkpoint), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetSessionGcCheckpoint(
      AuthSessionGcCheckpoint observed, AuthSessionGcCheckpoint replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (!observed.allowsReplacement(replacement)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "session GC checkpoint must advance by one bounded page"));
    }
    return compareAndSet(binding.keyCodec().sessionGcCheckpoint(), AuthMessages.encode(observed),
        AuthMessages.encode(replacement), scope);
  }

  @Override
  public CompletionStage<Optional<AuthSessionRetirementTodo>> readSessionRetirementTodo(
      ByteKey tokenDigest, RequestScope scope) {
    requireDigest(tokenDigest, "tokenDigest");
    byte[] row = binding.keyCodec().sessionRetirementTodo(tokenDigest);
    return read(row, scope).thenApply(value -> value.map(AuthMessages::decodeRetirementTodo));
  }

  @Override
  public CompletionStage<Boolean> createSessionRetirementTodoIfAbsent(
      AuthSessionRetirementTodo todo, RequestScope scope) {
    Objects.requireNonNull(todo, "todo");
    return create(binding.keyCodec().sessionRetirementTodo(todo.tokenDigest()),
        AuthMessages.encode(todo), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetSessionRetirementTodo(
      AuthSessionRetirementTodo observed, AuthSessionRetirementTodo replacement,
      RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (!observed.allowsReplacement(replacement)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "session retirement todo must follow its durable state machine"));
    }
    return compareAndSet(binding.keyCodec().sessionRetirementTodo(observed.tokenDigest()),
        AuthMessages.encode(observed), AuthMessages.encode(replacement), scope);
  }

  @Override
  public CompletionStage<Boolean> deleteSessionRetirementTodoIfUnchanged(
      AuthSessionRetirementTodo observed, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    if (observed.phase() != AuthSessionRetirementTodo.Phase.TOMBSTONED) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "retirement todo cannot be deleted before the session tombstone is durable"));
    }
    return deleteExact(binding.keyCodec().sessionRetirementTodo(observed.tokenDigest()),
        AuthMessages.encode(observed), scope);
  }

  @Override
  public CompletionStage<Optional<AuthSlot>> readSlot(int index, RequestScope scope) {
    byte[] row = binding.keyCodec().slot(index);
    return read(row, scope).thenApply(value -> value.map(bytes -> {
      AuthSlot slot = AuthMessages.decodeSlot(bytes);
      if (slot.index() != index) throw invalidRecord();
      return slot;
    }));
  }

  @Override
  public CompletionStage<Boolean> createSlotIfAbsent(AuthSlot slot, RequestScope scope) {
    Objects.requireNonNull(slot, "slot");
    if (slot.state() != AuthSlot.State.EMPTY || slot.generation() != 0) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "new auth slots must start empty at generation zero"));
    }
    return create(binding.keyCodec().slot(slot.index()), AuthMessages.encode(slot), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetSlot(
      AuthSlot observed, AuthSlot replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (observed.index() != replacement.index()
        || !allowedSlotTransition(observed, replacement)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "slot CAS must preserve its index and follow a bounded transition"));
    }
    return compareAndSet(binding.keyCodec().slot(observed.index()),
        AuthMessages.encode(observed), AuthMessages.encode(replacement), scope);
  }

  @Override
  public CompletionStage<Optional<SubjectAuthority>> readAuthority(
      ByteKey subjectDigest, RequestScope scope) {
    requireDigest(subjectDigest, "subjectDigest");
    byte[] row = binding.keyCodec().authority(subjectDigest);
    return read(row, scope).thenApply(value -> value.map(bytes -> {
      SubjectAuthority authority = AuthMessages.decodeAuthority(bytes);
      if (!authority.subjectDigest().equals(subjectDigest)
          || !authority.trustDomain().equals(binding.trustDomain())) throw invalidRecord();
      return authority;
    }));
  }

  @Override
  public CompletionStage<Boolean> createAuthorityIfAbsent(
      SubjectAuthority authority, RequestScope scope) {
    Objects.requireNonNull(authority, "authority");
    if (!authority.trustDomain().equals(binding.trustDomain())
        || authority.state() != SubjectAuthority.State.ACTIVE
        || !authority.revocationTargets().isEmpty()) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "new auth authority must be active in its bound trust domain"));
    }
    return create(binding.keyCodec().authority(authority.subjectDigest()),
        AuthMessages.encode(authority), scope);
  }

  @Override
  public CompletionStage<Boolean> compareAndSetAuthority(
      SubjectAuthority observed, SubjectAuthority replacement, RequestScope scope) {
    Objects.requireNonNull(observed, "observed");
    Objects.requireNonNull(replacement, "replacement");
    if (!observed.allowsTransitionTo(replacement)) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "authority CAS must preserve scope and follow a safe revocation transition"));
    }
    return compareAndSet(binding.keyCodec().authority(observed.subjectDigest()),
        AuthMessages.encode(observed), AuthMessages.encode(replacement), scope);
  }

  private CompletableFuture<Optional<byte[]>> read(byte[] row, RequestScope scope) {
    return execute(scope, (table, timeout) -> table.get(new Get(row)
        .setConsistency(Consistency.STRONG).addColumn(binding.family(), VALUE))
        .thenApply(result -> decode(result, row)));
  }

  private CompletableFuture<Boolean> create(byte[] row, byte[] value, RequestScope scope) {
    return create(row, value, scope, 0);
  }

  private CompletableFuture<Boolean> create(byte[] row, byte[] value, RequestScope scope,
      long cellTtlMillis) {
    if (value.length == 0 || value.length > MAX_RECORD_BYTES) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "auth-control value exceeds its size limit"));
    }
    Put put = new Put(row).setDurability(Durability.SYNC_WAL).addColumn(binding.family(), VALUE, value);
    if (cellTtlMillis > 0) put.setTTL(cellTtlMillis);
    return execute(scope, (table, timeout) -> table.checkAndMutate(
        CheckAndMutate.newBuilder(row).ifNotExists(binding.family(), VALUE).build(put))
        .thenApply(result -> result.isSuccess()));
  }

  private CompletableFuture<Boolean> compareAndSet(
      byte[] row, byte[] expected, byte[] replacement, RequestScope scope) {
    return compareAndSet(row, expected, replacement, scope, 0);
  }

  private CompletableFuture<Boolean> compareAndSet(
      byte[] row, byte[] expected, byte[] replacement, RequestScope scope, long cellTtlMillis) {
    if (expected.length == 0 || expected.length > MAX_RECORD_BYTES
        || replacement.length == 0 || replacement.length > MAX_RECORD_BYTES) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "auth-control value exceeds its size limit"));
    }
    Put put = new Put(row).setDurability(Durability.SYNC_WAL)
        .addColumn(binding.family(), VALUE, replacement);
    if (cellTtlMillis > 0) put.setTTL(cellTtlMillis);
    return execute(scope, (table, timeout) -> table.checkAndMutate(CheckAndMutate
        .newBuilder(row).ifEquals(binding.family(), VALUE, expected).build(put))
        .thenApply(result -> result.isSuccess()));
  }

  private CompletableFuture<Boolean> deleteExact(byte[] row, byte[] expected, RequestScope scope) {
    if (expected.length == 0 || expected.length > MAX_RECORD_BYTES) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "auth-control value exceeds its size limit"));
    }
    Delete delete = new Delete(row).setDurability(Durability.SYNC_WAL);
    return execute(scope, (table, timeout) -> table.checkAndMutate(CheckAndMutate
        .newBuilder(row).ifEquals(binding.family(), VALUE, expected).build(delete))
        .thenApply(result -> result.isSuccess()));
  }

  private static void validateScanBudget(int maximumRows, long maximumBytes) {
    if (maximumRows < 1 || maximumRows > MAX_SCAN_ROWS
        || maximumBytes < 1 || maximumBytes > MAX_SCAN_BYTES) {
      throw new IllegalArgumentException("auth-control scan budget is outside its limit");
    }
  }

  private <T> CompletableFuture<T> scan(Scan scan, RequestScope scope,
      ScanCollector<T> collector) {
    long requestPayloadBytes = (long) scan.getStartRow().length + scan.getStopRow().length
        + binding.family().length + VALUE.length;
    return execute(scope, requestPayloadBytes, (table, timeoutNanos) -> {
      var completion = new CompletableFuture<T>();
      var stoppedByCollector = new AtomicReference<Throwable>();
      table.scan(scan, new AdvancedScanResultConsumer() {
        @Override
        public void onNext(Result[] results, ScanController controller) {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            stopForClosedScope(scope, controller);
            return;
          }
          try {
            collector.onBatch(results.length);
          } catch (RuntimeException failure) {
            stoppedByCollector.compareAndSet(null, failure);
            terminate(controller, failure);
            return;
          }
          for (Result result : results) {
            try {
              if (!collector.onResult(result)) {
                controller.terminate();
                return;
              }
            } catch (RuntimeException failure) {
              stoppedByCollector.compareAndSet(null, failure);
              terminate(controller, failure);
              return;
            }
          }
        }

        @Override
        public void onHeartbeat(ScanController controller) {
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            stopForClosedScope(scope, controller);
          }
        }

        @Override
        public void onError(Throwable error) {
          Throwable collectorFailure = stoppedByCollector.get();
          completion.completeExceptionally(collectorFailure == null
              ? HBaseFailures.classify(error) : collectorFailure);
        }

        @Override
        public void onComplete() {
          if (completion.isDone()) return;
          Throwable collectorFailure = stoppedByCollector.get();
          if (collectorFailure != null) {
            completion.completeExceptionally(collectorFailure);
            return;
          }
          if (scope.isDeadlineExceeded() || scope.isClosed()) {
            completion.completeExceptionally(new BackendFailure(scope.isDeadlineExceeded()
                ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
            return;
          }
          try {
            completion.complete(collector.complete());
          } catch (RuntimeException failure) {
            completion.completeExceptionally(failure);
          }
        }
      });
      return completion;
    });
  }

  private static void terminate(AdvancedScanResultConsumer.ScanController controller,
      RuntimeException failure) {
    try {
      controller.terminate();
    } catch (RuntimeException terminationFailure) {
      failure.addSuppressed(terminationFailure);
    }
  }

  private static void stopForClosedScope(RequestScope scope,
      AdvancedScanResultConsumer.ScanController controller) {
    if (scope.isDeadlineExceeded()) scope.cancel();
    controller.terminate();
  }

  private interface ScanCollector<T> {
    boolean onResult(Result result);

    default void onBatch(int resultCount) {}

    T complete();
  }

  private final class SessionPageCollector implements ScanCollector<AuthSessionPage> {
    private final int bucket;
    private final int maximumRows;
    private final long maximumBytes;
    private final ArrayList<AuthSession> sessions = new ArrayList<>();
    private long encodedBytes;
    private long physicalRows;
    private long scanRpcCalls;
    private Optional<ByteKey> lastInspected = Optional.empty();
    private byte[] previousRow;
    private boolean hasMore;

    private SessionPageCollector(AuthSessionScanCursor cursor, int maximumRows,
        long maximumBytes) {
      this.bucket = cursor.bucket();
      this.maximumRows = maximumRows;
      this.maximumBytes = maximumBytes;
      this.previousRow = cursor.afterTokenDigest()
          .map(binding.keyCodec()::session).orElse(null);
    }

    @Override
    public boolean onResult(Result result) {
      physicalRows++;
      byte[] row = result.getRow();
      requireStrictlyIncreasing(previousRow, row, "session");
      previousRow = row;
      AuthControlKeyCodec.DecodedKey decoded = binding.keyCodec().decode(row);
      if (decoded.kind() != AuthControlKeyCodec.Kind.SESSION
          || decoded.identity().length() != 32
          || binding.keyCodec().sessionBucket(decoded.identity()) != bucket) {
        throw invalidRecord();
      }
      if (physicalRows > maximumRows) {
        hasMore = true;
        return false;
      }
      byte[] value = scanValue(result, row);
      long nextBytes = Math.addExact(encodedBytes,
          Math.addExact((long) decoded.identity().length(), value.length));
      if (nextBytes > maximumBytes) {
        if (lastInspected.isEmpty()) throw scanBudgetExceeded();
        hasMore = true;
        return false;
      }
      AuthSession session = AuthMessages.decodeSession(value);
      if (!session.tokenDigest().equals(decoded.identity())
          || !session.trustDomain().equals(binding.trustDomain())) throw invalidRecord();
      sessions.add(session);
      lastInspected = Optional.of(session.tokenDigest());
      encodedBytes = nextBytes;
      return true;
    }

    @Override
    public void onBatch(int resultCount) {
      if (resultCount < 1) throw invalidRecord();
      scanRpcCalls++;
    }

    @Override
    public AuthSessionPage complete() {
      AuthSessionScanCursor nextCursor;
      boolean cycleCompleted = false;
      if (hasMore) {
        ByteKey last = lastInspected.orElseThrow(HBaseAuthSessionStore::invalidRecord);
        nextCursor = new AuthSessionScanCursor(bucket, Optional.of(last));
      } else if (bucket + 1 >= binding.keyCodec().bucketCount()) {
        nextCursor = AuthSessionScanCursor.firstBucket();
        cycleCompleted = true;
      } else {
        nextCursor = new AuthSessionScanCursor(bucket + 1, Optional.empty());
      }
      return new AuthSessionPage(sessions, nextCursor, cycleCompleted, encodedBytes,
          physicalRows, Math.max(1, scanRpcCalls));
    }
  }

  private final class BorrowPageCollector implements ScanCollector<AuthSessionBorrowPage> {
    private final ByteKey tokenDigest;
    private final int maximumRows;
    private final long maximumBytes;
    private final ArrayList<AuthSessionBorrow> borrows = new ArrayList<>();
    private long encodedBytes;
    private long physicalRows;
    private long scanRpcCalls;
    private Optional<ByteKey> lastInspected = Optional.empty();
    private byte[] previousRow;
    private boolean hasMore;

    private BorrowPageCollector(ByteKey tokenDigest, Optional<ByteKey> afterBorrowId,
        int maximumRows, long maximumBytes) {
      this.tokenDigest = tokenDigest;
      this.maximumRows = maximumRows;
      this.maximumBytes = maximumBytes;
      this.previousRow = afterBorrowId
          .map(borrowId -> binding.keyCodec().sessionBorrow(tokenDigest, borrowId)).orElse(null);
    }

    @Override
    public boolean onResult(Result result) {
      physicalRows++;
      byte[] row = result.getRow();
      requireStrictlyIncreasing(previousRow, row, "borrow");
      previousRow = row;
      AuthControlKeyCodec.DecodedKey decoded = binding.keyCodec().decode(row);
      if (decoded.kind() != AuthControlKeyCodec.Kind.SESSION_BORROW
          || decoded.identity().length() != 48
          || !ByteKey.copyOf(Arrays.copyOfRange(decoded.identity().bytes(), 0, 32))
              .equals(tokenDigest)) {
        throw invalidRecord();
      }
      ByteKey borrowId = ByteKey.copyOf(Arrays.copyOfRange(decoded.identity().bytes(), 32, 48));
      if (!Arrays.equals(row, binding.keyCodec().sessionBorrow(tokenDigest, borrowId))) {
        throw invalidRecord();
      }
      if (physicalRows > maximumRows) {
        hasMore = true;
        return false;
      }
      byte[] value = scanValue(result, row);
      long nextBytes = Math.addExact(encodedBytes,
          Math.addExact((long) decoded.identity().length(), value.length));
      if (nextBytes > maximumBytes) {
        if (lastInspected.isEmpty()) throw scanBudgetExceeded();
        hasMore = true;
        return false;
      }
      AuthSessionBorrow borrow = AuthMessages.decodeBorrow(value);
      if (!borrow.tokenDigest().equals(tokenDigest) || !borrow.borrowId().equals(borrowId)) {
        throw invalidRecord();
      }
      borrows.add(borrow);
      lastInspected = Optional.of(borrowId);
      encodedBytes = nextBytes;
      return true;
    }

    @Override
    public void onBatch(int resultCount) {
      if (resultCount < 1) throw invalidRecord();
      scanRpcCalls++;
    }

    @Override
    public AuthSessionBorrowPage complete() {
      return new AuthSessionBorrowPage(borrows, lastInspected, !hasMore, encodedBytes,
          physicalRows, Math.max(1, scanRpcCalls));
    }
  }

  private byte[] scanValue(Result result, byte[] row) {
    Optional<byte[]> value = decode(result, row);
    return value.orElseThrow(HBaseAuthSessionStore::invalidRecord);
  }

  private static void requireStrictlyIncreasing(byte[] previous, byte[] current, String recordKind) {
    if (current == null || previous != null
        && org.apache.hadoop.hbase.util.Bytes.compareTo(previous, current) >= 0) {
      throw new IllegalArgumentException(recordKind + " scan rows are not strictly ordered");
    }
  }

  private static CompletionException scanBudgetExceeded() {
    return new CompletionException(new BackendFailure(BackendFailure.Category.RESOURCE_LIMIT));
  }

  private <T> CompletableFuture<T> execute(RequestScope scope,
      TableOperation<T> operation) {
    return execute(scope, 0, operation);
  }

  private <T> CompletableFuture<T> execute(RequestScope scope, long requestPayloadBytes,
      TableOperation<T> operation) {
    Objects.requireNonNull(scope, "scope");
    return HBaseRequestCompletion.startRequest(scope, requestPayloadBytes, () -> {
      long timeout = Math.max(1, Math.min(TimeUnit.SECONDS.toNanos(30),
          scope.remainingDeadlineNanos()));
      AsyncTable<AdvancedScanResultConsumer> table = connection.getTableBuilder(binding.table())
          .setOperationTimeout(timeout, TimeUnit.NANOSECONDS)
          .setRpcTimeout(timeout, TimeUnit.NANOSECONDS)
          .setReadRpcTimeout(timeout, TimeUnit.NANOSECONDS)
          .setWriteRpcTimeout(timeout, TimeUnit.NANOSECONDS)
          .setScanTimeout(timeout, TimeUnit.NANOSECONDS)
          .build();
      return operation.apply(table, timeout);
    });
  }

  private Optional<byte[]> decode(Result result, byte[] expectedRow) {
    if (result.isEmpty()) return Optional.empty();
    if (!Arrays.equals(expectedRow, result.getRow())) throw invalidRecord();
    Cell[] cells = result.rawCells();
    if (cells == null || cells.length != 1
        || !CellUtil.matchingFamily(cells[0], binding.family())
        || !CellUtil.matchingQualifier(cells[0], VALUE)) {
      throw invalidRecord();
    }
    int length = cells[0].getValueLength();
    if (length <= 0 || length > MAX_RECORD_BYTES) throw invalidRecord();
    byte[] value = result.getValue(binding.family(), VALUE);
    if (value == null || value.length != length) throw invalidRecord();
    return Optional.of(value);
  }

  private static void requireDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != 32) throw new IllegalArgumentException(name + " must be SHA-256");
  }

  private static void requireBytes(ByteKey value, int length, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != length) {
      throw new IllegalArgumentException(name + " has an invalid length");
    }
  }

  private static boolean sameBorrowExceptState(AuthSessionBorrow left, AuthSessionBorrow right) {
    return left.tokenDigest().equals(right.tokenDigest())
        && left.sessionId().equals(right.sessionId())
        && left.slotIndex() == right.slotIndex()
        && left.slotGeneration() == right.slotGeneration()
        && left.borrowId().equals(right.borrowId())
        && left.runtimeInstanceId().equals(right.runtimeInstanceId())
        && left.createdAtEpochMillis() == right.createdAtEpochMillis();
  }

  private static boolean sameSessionIdentityAndMetadata(AuthSession left, AuthSession right) {
    return left.sessionId().equals(right.sessionId())
        && left.tokenDigest().equals(right.tokenDigest())
        && left.subjectDigest().equals(right.subjectDigest())
        && left.trustDomain().equals(right.trustDomain())
        && left.providerId().equals(right.providerId())
        && left.scope().equals(right.scope())
        && left.datasetDigest().equals(right.datasetDigest())
        && left.credentialGeneration() == right.credentialGeneration()
        && left.authorizationGeneration() == right.authorizationGeneration()
        && left.createdAtEpochMillis() == right.createdAtEpochMillis()
        && left.expiresAtEpochMillis() == right.expiresAtEpochMillis()
        && left.slotIndex() == right.slotIndex()
        && left.slotGeneration() == right.slotGeneration()
        && left.borrowProtocolVersion() == right.borrowProtocolVersion();
  }

  private static boolean allowedEnvelopeTransition(AuthSession observed, AuthSession replacement) {
    if (Objects.equals(observed.credentialEnvelope(), replacement.credentialEnvelope())) return true;
    boolean terminalStatus = replacement.status() == AuthSession.Status.REVOKED
        || replacement.status() == AuthSession.Status.EXPIRED;
    boolean retiring = observed.status() == AuthSession.Status.RETIRING && terminalStatus;
    // A crash after the terminal CAS may leave the envelope for a later GC attempt to clear.
    boolean terminalCleanup = observed.status() == replacement.status()
        && (observed.status() == AuthSession.Status.REVOKED
            || observed.status() == AuthSession.Status.EXPIRED);
    return (retiring || terminalCleanup)
        && observed.credentialEnvelope() != null && replacement.credentialEnvelope() == null;
  }

  private static boolean allowedSessionTransition(AuthSession.Status oldState,
      AuthSession.Status newState) {
    return switch (oldState) {
      case PREPARING -> newState == AuthSession.Status.ACTIVE
          || newState == AuthSession.Status.RETIRING || newState == AuthSession.Status.REVOKED
          || newState == AuthSession.Status.EXPIRED;
      case ACTIVE -> newState == AuthSession.Status.RETIRING
          || newState == AuthSession.Status.REVOKED || newState == AuthSession.Status.EXPIRED;
      case RETIRING -> newState == AuthSession.Status.REVOKED
          || newState == AuthSession.Status.EXPIRED;
      case REVOKED, EXPIRED -> newState == oldState;
    };
  }

  private static boolean allowedSlotTransition(AuthSlot oldSlot, AuthSlot newSlot) {
    if (oldSlot.state() == AuthSlot.State.EMPTY && newSlot.state() == AuthSlot.State.RESERVED) {
      return oldSlot.generation() < Long.MAX_VALUE
          && newSlot.generation() == oldSlot.generation() + 1;
    }
    if (oldSlot.generation() != newSlot.generation()) return false;
    return switch (oldSlot.state()) {
      case EMPTY -> false;
      case RESERVED -> sameReservation(oldSlot, newSlot)
          && (newSlot.state() == AuthSlot.State.ACTIVE
              || newSlot.state() == AuthSlot.State.RETIRING);
      case ACTIVE -> sameReservation(oldSlot, newSlot)
          && newSlot.state() == AuthSlot.State.RETIRING;
      case RETIRING -> newSlot.state() == AuthSlot.State.EMPTY
          && newSlot.sessionId() == null && newSlot.operationId() == null;
    };
  }

  private static boolean sameReservation(AuthSlot left, AuthSlot right) {
    return Objects.equals(left.sessionId(), right.sessionId())
        && Objects.equals(left.operationId(), right.operationId());
  }

  private static IllegalArgumentException invalidRecord() {
    return new IllegalArgumentException("auth-control row violates its record format");
  }

  @FunctionalInterface
  private interface TableOperation<T> {
    CompletableFuture<T> apply(AsyncTable<AdvancedScanResultConsumer> table, long timeoutNanos);
  }
}
