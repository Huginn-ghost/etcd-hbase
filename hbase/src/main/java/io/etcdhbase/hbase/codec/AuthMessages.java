package io.etcdhbase.hbase.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.AuthSessionBorrow;
import io.etcdhbase.core.auth.AuthSessionGcCheckpoint;
import io.etcdhbase.core.auth.AuthSessionRetirementTodo;
import io.etcdhbase.core.auth.AuthSessionRuntimeLease;
import io.etcdhbase.core.auth.AuthSessionScanCursor;
import io.etcdhbase.core.auth.AuthSlot;
import io.etcdhbase.core.auth.CredentialEnvelope;
import io.etcdhbase.core.auth.SubjectAuthority;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.hbase.auth.proto.AuthProtos;
import io.etcdhbase.spi.identity.AuthenticationScope;
import java.util.Objects;
import java.util.Optional;

/** Strict codec for the private auth-control protobuf schema. */
public final class AuthMessages {
  public static final int FORMAT_VERSION = 1;
  private static final int SESSION_FORMAT_VERSION = 2;
  public static final int MAX_RECORD_BYTES = 128 * 1024;

  private AuthMessages() {}

  public static byte[] encode(AuthSession session) {
    Objects.requireNonNull(session, "session");
    return encodeSession(session, SESSION_FORMAT_VERSION);
  }

  /** Encodes the pre-borrow layout for exact CAS against persisted format-1 session rows. */
  public static byte[] encodeLegacySessionV1(AuthSession session) {
    Objects.requireNonNull(session, "session");
    if (session.borrowProtocolVersion() != 0 || session.credentialEnvelope() == null) {
      throw new IllegalArgumentException("legacy sessions require format-1-compatible fields");
    }
    return encodeSession(session, FORMAT_VERSION);
  }

  private static byte[] encodeSession(AuthSession session, int formatVersion) {
    var builder = AuthProtos.AuthSessionRecord.newBuilder()
        .setFormatVersion(formatVersion)
        .setSessionId(bytes(session.sessionId()))
        .setTokenDigest(bytes(session.tokenDigest()))
        .setSubjectDigest(bytes(session.subjectDigest()))
        .setTrustDomain(session.trustDomain())
        .setProviderId(session.providerId())
        .setTableGroupId(session.scope().tableGroupId())
        .setConnectionProfileId(session.scope().connectionProfileId())
        .setDatasetDigest(bytes(session.datasetDigest()))
        .setCredentialGeneration(session.credentialGeneration())
        .setAuthorizationGeneration(session.authorizationGeneration())
        .setCreatedAtEpochMillis(session.createdAtEpochMillis())
        .setExpiresAtEpochMillis(session.expiresAtEpochMillis())
        .setSlotIndex(session.slotIndex())
        .setSlotGeneration(session.slotGeneration())
        .setStatus(sessionStatus(session.status()));
    if (formatVersion == SESSION_FORMAT_VERSION) {
      builder.setBorrowProtocolVersion(session.borrowProtocolVersion());
    }
    CredentialEnvelope sourceEnvelope = session.credentialEnvelope();
    if (sourceEnvelope != null) {
      builder.setCredentialEnvelope(AuthProtos.CredentialEnvelope.newBuilder()
          .setKeyId(sourceEnvelope.keyId()).setAadVersion(sourceEnvelope.aadVersion())
          .setNonce(ByteString.copyFrom(sourceEnvelope.nonce()))
          .setCiphertext(ByteString.copyFrom(sourceEnvelope.ciphertext())));
    } else if (formatVersion == FORMAT_VERSION) {
      throw new IllegalArgumentException("format-1 sessions require a credential envelope");
    }
    return checkedSize(builder.build().toByteArray());
  }

  public static AuthSession decodeSession(byte[] bytes) {
    AuthProtos.AuthSessionRecord record = parse(bytes, AuthProtos.AuthSessionRecord::parseFrom);
    int formatVersion = record.getFormatVersion();
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion()
        || formatVersion != FORMAT_VERSION && formatVersion != SESSION_FORMAT_VERSION
        || !record.hasSessionId() || !record.hasTokenDigest() || !record.hasSubjectDigest()
        || !record.hasTrustDomain() || !record.hasProviderId() || !record.hasTableGroupId()
        || !record.hasConnectionProfileId() || !record.hasDatasetDigest()
        || !record.hasCredentialGeneration() || !record.hasAuthorizationGeneration()
        || !record.hasCreatedAtEpochMillis() || !record.hasExpiresAtEpochMillis()
        || !record.hasSlotIndex() || !record.hasSlotGeneration() || !record.hasStatus()
        || formatVersion == SESSION_FORMAT_VERSION && !record.hasBorrowProtocolVersion()
        || formatVersion == FORMAT_VERSION && record.hasBorrowProtocolVersion()
        || formatVersion == FORMAT_VERSION && !record.hasCredentialEnvelope()) {
      throw invalid();
    }
    CredentialEnvelope envelope = null;
    if (record.hasCredentialEnvelope()) {
      AuthProtos.CredentialEnvelope encodedEnvelope = record.getCredentialEnvelope();
      if (!encodedEnvelope.getUnknownFields().asMap().isEmpty()
          || !encodedEnvelope.hasKeyId() || !encodedEnvelope.hasAadVersion()
          || !encodedEnvelope.hasNonce() || !encodedEnvelope.hasCiphertext()) {
        throw invalid();
      }
      envelope = new CredentialEnvelope(encodedEnvelope.getKeyId(), encodedEnvelope.getAadVersion(),
          encodedEnvelope.getNonce().toByteArray(), encodedEnvelope.getCiphertext().toByteArray());
    } else if (record.getStatus() != AuthProtos.AuthSessionStatus.AUTH_SESSION_REVOKED
        && record.getStatus() != AuthProtos.AuthSessionStatus.AUTH_SESSION_EXPIRED) {
      throw invalid();
    }
    try {
      return new AuthSession(
          key(record.getSessionId()), key(record.getTokenDigest()), key(record.getSubjectDigest()),
          record.getTrustDomain(), record.getProviderId(),
          new AuthenticationScope(record.getTableGroupId(), record.getConnectionProfileId()),
          key(record.getDatasetDigest()), record.getCredentialGeneration(),
          record.getAuthorizationGeneration(), record.getCreatedAtEpochMillis(),
          record.getExpiresAtEpochMillis(), record.getSlotIndex(), record.getSlotGeneration(),
          sessionStatus(record.getStatus()), envelope,
          formatVersion == FORMAT_VERSION ? 0 : record.getBorrowProtocolVersion());
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  public static byte[] encode(AuthSessionBorrow borrow) {
    Objects.requireNonNull(borrow, "borrow");
    var record = AuthProtos.AuthSessionBorrowRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setTokenDigest(bytes(borrow.tokenDigest()))
        .setSessionId(bytes(borrow.sessionId()))
        .setSlotIndex(borrow.slotIndex())
        .setSlotGeneration(borrow.slotGeneration())
        .setBorrowId(bytes(borrow.borrowId()))
        .setRuntimeInstanceId(bytes(borrow.runtimeInstanceId()))
        .setCreatedAtEpochMillis(borrow.createdAtEpochMillis())
        .setStatus(borrowStatus(borrow.state()))
        .build();
    return checkedSize(record.toByteArray());
  }

  public static AuthSessionBorrow decodeBorrow(byte[] bytes) {
    AuthProtos.AuthSessionBorrowRecord record = parse(bytes,
        AuthProtos.AuthSessionBorrowRecord::parseFrom);
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
        || !record.hasTokenDigest() || !record.hasSessionId() || !record.hasSlotIndex()
        || !record.hasSlotGeneration() || !record.hasBorrowId()
        || !record.hasRuntimeInstanceId() || !record.hasCreatedAtEpochMillis()
        || !record.hasStatus()) {
      throw invalid();
    }
    try {
      return new AuthSessionBorrow(key(record.getTokenDigest()), key(record.getSessionId()),
          record.getSlotIndex(), record.getSlotGeneration(), key(record.getBorrowId()),
          key(record.getRuntimeInstanceId()), record.getCreatedAtEpochMillis(),
          borrowStatus(record.getStatus()));
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  public static byte[] encode(AuthSessionRuntimeLease lease) {
    Objects.requireNonNull(lease, "lease");
    var record = AuthProtos.AuthSessionRuntimeLeaseRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setRuntimeInstanceId(bytes(lease.runtimeInstanceId()))
        .setGeneration(lease.generation())
        .setLeaseExpiresAtEpochMillis(lease.leaseExpiresAtEpochMillis())
        .setStatus(runtimeLeaseStatus(lease.state()))
        .build();
    return checkedSize(record.toByteArray());
  }

  public static AuthSessionRuntimeLease decodeRuntimeLease(byte[] bytes) {
    AuthProtos.AuthSessionRuntimeLeaseRecord record = parse(bytes,
        AuthProtos.AuthSessionRuntimeLeaseRecord::parseFrom);
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
        || !record.hasRuntimeInstanceId() || !record.hasGeneration()
        || !record.hasLeaseExpiresAtEpochMillis() || !record.hasStatus()) {
      throw invalid();
    }
    try {
      return new AuthSessionRuntimeLease(key(record.getRuntimeInstanceId()),
          record.getGeneration(), record.getLeaseExpiresAtEpochMillis(),
          runtimeLeaseStatus(record.getStatus()));
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  public static byte[] encode(AuthSessionGcCheckpoint checkpoint) {
    Objects.requireNonNull(checkpoint, "checkpoint");
    var builder = AuthProtos.AuthSessionGcCheckpointRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setBucket(checkpoint.cursor().bucket())
        .setCompletedCycles(checkpoint.completedCycles())
        .setCompletedPages(checkpoint.completedPages());
    checkpoint.cursor().afterTokenDigest().ifPresent(value -> builder.setAfterTokenDigest(bytes(value)));
    return checkedSize(builder.build().toByteArray());
  }

  public static AuthSessionGcCheckpoint decodeGcCheckpoint(byte[] bytes) {
    AuthProtos.AuthSessionGcCheckpointRecord record = parse(bytes,
        AuthProtos.AuthSessionGcCheckpointRecord::parseFrom);
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
        || !record.hasBucket() || !record.hasCompletedCycles() || !record.hasCompletedPages()) {
      throw invalid();
    }
    try {
      Optional<ByteKey> after = record.hasAfterTokenDigest()
          ? Optional.of(key(record.getAfterTokenDigest())) : Optional.empty();
      return new AuthSessionGcCheckpoint(new AuthSessionScanCursor(record.getBucket(), after),
          record.getCompletedCycles(), record.getCompletedPages());
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  public static byte[] encode(AuthSessionRetirementTodo todo) {
    Objects.requireNonNull(todo, "todo");
    var builder = AuthProtos.AuthSessionRetirementTodoRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setTokenDigest(bytes(todo.tokenDigest()))
        .setSessionId(bytes(todo.sessionId()))
        .setSlotIndex(todo.slotIndex())
        .setSlotGeneration(todo.slotGeneration())
        .setBorrowProtocolVersion(todo.borrowProtocolVersion())
        .setTerminalStatus(sessionStatus(todo.terminalStatus()))
        .setPhase(retirementPhase(todo.phase()))
        .setActiveBorrowSeen(todo.activeBorrowSeen());
    todo.afterBorrowId().ifPresent(value -> builder.setAfterBorrowId(bytes(value)));
    return checkedSize(builder.build().toByteArray());
  }

  public static AuthSessionRetirementTodo decodeRetirementTodo(byte[] bytes) {
    AuthProtos.AuthSessionRetirementTodoRecord record = parse(bytes,
        AuthProtos.AuthSessionRetirementTodoRecord::parseFrom);
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
        || !record.hasTokenDigest() || !record.hasSessionId() || !record.hasSlotIndex()
        || !record.hasSlotGeneration() || !record.hasBorrowProtocolVersion()
        || !record.hasTerminalStatus() || !record.hasPhase()
        || !record.hasActiveBorrowSeen()) {
      throw invalid();
    }
    try {
      Optional<ByteKey> after = record.hasAfterBorrowId()
          ? Optional.of(key(record.getAfterBorrowId())) : Optional.empty();
      return new AuthSessionRetirementTodo(key(record.getTokenDigest()), key(record.getSessionId()),
          record.getSlotIndex(), record.getSlotGeneration(), record.getBorrowProtocolVersion(),
          sessionStatus(record.getTerminalStatus()), retirementPhase(record.getPhase()), after,
          record.getActiveBorrowSeen());
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  public static byte[] encode(AuthSlot slot) {
    Objects.requireNonNull(slot, "slot");
    var builder = AuthProtos.AuthSlotRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION).setIndex(slot.index())
        .setGeneration(slot.generation()).setStatus(slotStatus(slot.state()));
    if (slot.sessionId() != null) builder.setSessionId(bytes(slot.sessionId()));
    if (slot.operationId() != null) builder.setOperationId(slot.operationId());
    return checkedSize(builder.build().toByteArray());
  }

  public static AuthSlot decodeSlot(byte[] bytes) {
    AuthProtos.AuthSlotRecord record = parse(bytes, AuthProtos.AuthSlotRecord::parseFrom);
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
        || !record.hasIndex() || !record.hasGeneration() || !record.hasStatus()) {
      throw invalid();
    }
    AuthSlot.State state = slotStatus(record.getStatus());
    try {
      ByteKey sessionId = record.hasSessionId() ? key(record.getSessionId()) : null;
      String operationId = record.hasOperationId() ? record.getOperationId() : null;
      return new AuthSlot(record.getIndex(), record.getGeneration(), sessionId, operationId, state);
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  public static byte[] encode(SubjectAuthority authority) {
    Objects.requireNonNull(authority, "authority");
    var encoded = AuthProtos.SubjectAuthorityRecord.newBuilder()
        .setFormatVersion(FORMAT_VERSION)
        .setSubjectDigest(bytes(authority.subjectDigest()))
        .setTrustDomain(authority.trustDomain())
        .setProviderId(authority.providerId())
        .setTableGroupId(authority.scope().tableGroupId())
        .setConnectionProfileId(authority.scope().connectionProfileId())
        .setCredentialGeneration(authority.credentialGeneration())
        .setAuthorizationGeneration(authority.authorizationGeneration())
        .setStatus(authorityStatus(authority.state()));
    authority.revocationTargets().forEach(target -> encoded.addRevocationTargets(
        AuthProtos.SubjectAuthorityRevocationTarget.newBuilder()
            .setTableGroupId(target.tableGroupId())
            .setBarrierGeneration(target.barrierGeneration())
            .setInstalled(target.installed())
            .build()));
    if (authority.revocationOperationId() != null) {
      encoded.setRevocationOperationId(bytes(authority.revocationOperationId()));
      encoded.setRevocationOperationSequence(authority.revocationOperationSequence());
      encoded.setRevocationConfigurationGeneration(authority.revocationConfigurationGeneration());
    }
    return checkedSize(encoded.build().toByteArray());
  }

  public static SubjectAuthority decodeAuthority(byte[] bytes) {
    AuthProtos.SubjectAuthorityRecord record = parse(bytes, AuthProtos.SubjectAuthorityRecord::parseFrom);
    if (!record.getUnknownFields().asMap().isEmpty()
        || !record.hasFormatVersion() || record.getFormatVersion() != FORMAT_VERSION
        || !record.hasSubjectDigest() || !record.hasTrustDomain() || !record.hasProviderId()
        || !record.hasTableGroupId() || !record.hasConnectionProfileId()
        || !record.hasCredentialGeneration() || !record.hasAuthorizationGeneration()
        || !record.hasStatus()) {
      throw invalid();
    }
    if (record.hasRevocationOperationId() != record.hasRevocationOperationSequence()
        || record.hasRevocationOperationId() != record.hasRevocationConfigurationGeneration()) throw invalid();
    try {
      var targets = record.getRevocationTargetsList().stream().map(target -> {
        if (!target.getUnknownFields().asMap().isEmpty()
            || !target.hasTableGroupId() || !target.hasBarrierGeneration() || !target.hasInstalled()) {
          throw invalid();
        }
        return new SubjectAuthority.RevocationTarget(target.getTableGroupId(),
            target.getBarrierGeneration(), target.getInstalled());
      }).toList();
      return new SubjectAuthority(key(record.getSubjectDigest()), record.getTrustDomain(),
          record.getProviderId(),
          new AuthenticationScope(record.getTableGroupId(), record.getConnectionProfileId()),
          record.getCredentialGeneration(), record.getAuthorizationGeneration(),
          authorityStatus(record.getStatus()), targets,
          record.hasRevocationOperationId() ? key(record.getRevocationOperationId()) : null,
          record.getRevocationOperationSequence(), record.getRevocationConfigurationGeneration());
    } catch (IllegalArgumentException | NullPointerException invalidRecord) {
      throw invalid();
    }
  }

  private static AuthProtos.AuthSessionStatus sessionStatus(AuthSession.Status status) {
    return switch (status) {
      case PREPARING -> AuthProtos.AuthSessionStatus.AUTH_SESSION_PREPARING;
      case ACTIVE -> AuthProtos.AuthSessionStatus.AUTH_SESSION_ACTIVE;
      case RETIRING -> AuthProtos.AuthSessionStatus.AUTH_SESSION_RETIRING;
      case REVOKED -> AuthProtos.AuthSessionStatus.AUTH_SESSION_REVOKED;
      case EXPIRED -> AuthProtos.AuthSessionStatus.AUTH_SESSION_EXPIRED;
    };
  }

  private static AuthSession.Status sessionStatus(AuthProtos.AuthSessionStatus status) {
    return switch (status) {
      case AUTH_SESSION_PREPARING -> AuthSession.Status.PREPARING;
      case AUTH_SESSION_ACTIVE -> AuthSession.Status.ACTIVE;
      case AUTH_SESSION_RETIRING -> AuthSession.Status.RETIRING;
      case AUTH_SESSION_REVOKED -> AuthSession.Status.REVOKED;
      case AUTH_SESSION_EXPIRED -> AuthSession.Status.EXPIRED;
      default -> throw invalid();
    };
  }

  private static AuthProtos.AuthSessionBorrowStatus borrowStatus(AuthSessionBorrow.State state) {
    return switch (state) {
      case PENDING -> AuthProtos.AuthSessionBorrowStatus.AUTH_SESSION_BORROW_PENDING;
      case ACTIVE -> AuthProtos.AuthSessionBorrowStatus.AUTH_SESSION_BORROW_ACTIVE;
    };
  }

  private static AuthProtos.AuthSessionRuntimeLeaseStatus runtimeLeaseStatus(
      AuthSessionRuntimeLease.State state) {
    return switch (state) {
      case ACTIVE -> AuthProtos.AuthSessionRuntimeLeaseStatus.AUTH_SESSION_RUNTIME_LEASE_ACTIVE;
      case FENCED -> AuthProtos.AuthSessionRuntimeLeaseStatus.AUTH_SESSION_RUNTIME_LEASE_FENCED;
    };
  }

  private static AuthSessionRuntimeLease.State runtimeLeaseStatus(
      AuthProtos.AuthSessionRuntimeLeaseStatus status) {
    return switch (status) {
      case AUTH_SESSION_RUNTIME_LEASE_ACTIVE -> AuthSessionRuntimeLease.State.ACTIVE;
      case AUTH_SESSION_RUNTIME_LEASE_FENCED -> AuthSessionRuntimeLease.State.FENCED;
      default -> throw invalid();
    };
  }

  private static AuthSessionBorrow.State borrowStatus(
      AuthProtos.AuthSessionBorrowStatus status) {
    return switch (status) {
      case AUTH_SESSION_BORROW_PENDING -> AuthSessionBorrow.State.PENDING;
      case AUTH_SESSION_BORROW_ACTIVE -> AuthSessionBorrow.State.ACTIVE;
      default -> throw invalid();
    };
  }

  private static AuthProtos.AuthSessionRetirementPhase retirementPhase(
      AuthSessionRetirementTodo.Phase phase) {
    return switch (phase) {
      case PREPARED -> AuthProtos.AuthSessionRetirementPhase.AUTH_SESSION_RETIREMENT_PREPARED;
      case WAITING_FOR_RUNTIME_FENCE ->
          AuthProtos.AuthSessionRetirementPhase.AUTH_SESSION_RETIREMENT_WAITING_FOR_RUNTIME_FENCE;
      case SCANNING_BORROWS ->
          AuthProtos.AuthSessionRetirementPhase.AUTH_SESSION_RETIREMENT_SCANNING_BORROWS;
      case WAITING_FOR_BORROWS ->
          AuthProtos.AuthSessionRetirementPhase.AUTH_SESSION_RETIREMENT_WAITING_FOR_BORROWS;
      case BORROWS_DRAINED ->
          AuthProtos.AuthSessionRetirementPhase.AUTH_SESSION_RETIREMENT_BORROWS_DRAINED;
      case TOMBSTONED -> AuthProtos.AuthSessionRetirementPhase.AUTH_SESSION_RETIREMENT_TOMBSTONED;
    };
  }

  private static AuthSessionRetirementTodo.Phase retirementPhase(
      AuthProtos.AuthSessionRetirementPhase phase) {
    return switch (phase) {
      case AUTH_SESSION_RETIREMENT_PREPARED -> AuthSessionRetirementTodo.Phase.PREPARED;
      case AUTH_SESSION_RETIREMENT_WAITING_FOR_RUNTIME_FENCE ->
          AuthSessionRetirementTodo.Phase.WAITING_FOR_RUNTIME_FENCE;
      case AUTH_SESSION_RETIREMENT_SCANNING_BORROWS ->
          AuthSessionRetirementTodo.Phase.SCANNING_BORROWS;
      case AUTH_SESSION_RETIREMENT_WAITING_FOR_BORROWS ->
          AuthSessionRetirementTodo.Phase.WAITING_FOR_BORROWS;
      case AUTH_SESSION_RETIREMENT_BORROWS_DRAINED ->
          AuthSessionRetirementTodo.Phase.BORROWS_DRAINED;
      case AUTH_SESSION_RETIREMENT_TOMBSTONED -> AuthSessionRetirementTodo.Phase.TOMBSTONED;
      default -> throw invalid();
    };
  }

  private static AuthProtos.AuthSlotStatus slotStatus(AuthSlot.State status) {
    return switch (status) {
      case EMPTY -> AuthProtos.AuthSlotStatus.AUTH_SLOT_EMPTY;
      case RESERVED -> AuthProtos.AuthSlotStatus.AUTH_SLOT_RESERVED;
      case ACTIVE -> AuthProtos.AuthSlotStatus.AUTH_SLOT_ACTIVE;
      case RETIRING -> AuthProtos.AuthSlotStatus.AUTH_SLOT_RETIRING;
    };
  }

  private static AuthSlot.State slotStatus(AuthProtos.AuthSlotStatus status) {
    return switch (status) {
      case AUTH_SLOT_EMPTY -> AuthSlot.State.EMPTY;
      case AUTH_SLOT_RESERVED -> AuthSlot.State.RESERVED;
      case AUTH_SLOT_ACTIVE -> AuthSlot.State.ACTIVE;
      case AUTH_SLOT_RETIRING -> AuthSlot.State.RETIRING;
      default -> throw invalid();
    };
  }

  private static AuthProtos.SubjectAuthorityStatus authorityStatus(SubjectAuthority.State status) {
    return switch (status) {
      case ACTIVE -> AuthProtos.SubjectAuthorityStatus.SUBJECT_AUTHORITY_ACTIVE;
      case REVOKED -> AuthProtos.SubjectAuthorityStatus.SUBJECT_AUTHORITY_REVOKED;
      case REVOKING -> AuthProtos.SubjectAuthorityStatus.SUBJECT_AUTHORITY_REVOKING;
    };
  }

  private static SubjectAuthority.State authorityStatus(
      AuthProtos.SubjectAuthorityStatus status) {
    return switch (status) {
      case SUBJECT_AUTHORITY_ACTIVE -> SubjectAuthority.State.ACTIVE;
      case SUBJECT_AUTHORITY_REVOKED -> SubjectAuthority.State.REVOKED;
      case SUBJECT_AUTHORITY_REVOKING -> SubjectAuthority.State.REVOKING;
      default -> throw invalid();
    };
  }

  private static ByteString bytes(ByteKey value) {
    return ByteString.copyFrom(value.bytes());
  }

  private static ByteKey key(ByteString value) {
    return ByteKey.copyOf(value.toByteArray());
  }

  private static byte[] checkedSize(byte[] encoded) {
    if (encoded.length > MAX_RECORD_BYTES) throw invalid();
    return encoded;
  }

  private static <T> T parse(byte[] encoded,
      CheckedParser<T> parser) {
    Objects.requireNonNull(encoded, "encoded");
    if (encoded.length == 0 || encoded.length > MAX_RECORD_BYTES) throw invalid();
    try {
      return parser.parse(encoded);
    } catch (InvalidProtocolBufferException malformed) {
      throw new IllegalArgumentException("invalid auth-control record", malformed);
    }
  }

  @FunctionalInterface
  private interface CheckedParser<T> {
    T parse(byte[] encoded) throws InvalidProtocolBufferException;
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("auth-control record violates its format");
  }
}
