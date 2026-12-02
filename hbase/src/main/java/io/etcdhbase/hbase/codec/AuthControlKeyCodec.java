package io.etcdhbase.hbase.codec;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.spi.salt.SaltStrategy;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import org.apache.hadoop.hbase.HConstants;

/** Salted, length-prefixed row keys for the isolated authentication-control table. */
public final class AuthControlKeyCodec {
  public enum Kind {
    SESSION(1, 32),
    SUBJECT_AUTHORITY(2, 32),
    SLOT(3, Integer.BYTES),
    AUTH_DEPLOYMENT_REGISTRY(8, 32),
    SESSION_BORROW(9, 48),
    SESSION_GC_CHECKPOINT(10, 32),
    SESSION_RETIREMENT_TODO(11, 32),
    SESSION_RUNTIME_LEASE(12, 16);

    private final int id;
    private final int identityLength;

    Kind(int id, int identityLength) {
      this.id = id;
      this.identityLength = identityLength;
    }

    public int id() {
      return id;
    }

    public int identityLength() {
      return identityLength;
    }
  }

  public record ScanBounds(byte[] startRow, boolean startInclusive,
      byte[] stopRow, boolean stopInclusive) {
    public ScanBounds {
      startRow = Objects.requireNonNull(startRow, "startRow").clone();
      stopRow = Objects.requireNonNull(stopRow, "stopRow").clone();
    }

    @Override public byte[] startRow() { return startRow.clone(); }
    @Override public byte[] stopRow() { return stopRow.clone(); }
  }

  private static final ByteKey SESSION_GC_CHECKPOINT_ID = ByteKey.copyOf(new byte[32]);

  public record DecodedKey(Kind kind, ByteKey identity) {
    public DecodedKey {
      Objects.requireNonNull(kind, "kind");
      Objects.requireNonNull(identity, "identity");
    }
  }

  public static final int FORMAT_VERSION = 1;
  private static final int MAX_IDENTITY_BYTES = 48;
  private final SaltStrategy salt;

  public AuthControlKeyCodec(SaltStrategy salt) {
    this.salt = Objects.requireNonNull(salt, "salt");
  }

  public int bucketCount() {
    return salt.profile().bucketCount();
  }

  public byte[] session(ByteKey tokenDigest) {
    return encode(Kind.SESSION, tokenDigest);
  }

  public byte[] sessionBorrow(ByteKey tokenDigest, ByteKey borrowId) {
    requireLength(tokenDigest, 32, "tokenDigest");
    requireLength(borrowId, 16, "borrowId");
    return encode(Kind.SESSION_BORROW, ByteKey.copyOf(ByteBuffer.allocate(48)
        .put(tokenDigest.bytes()).put(borrowId.bytes()).array()));
  }

  public byte[] sessionGcCheckpoint() {
    return encode(Kind.SESSION_GC_CHECKPOINT, SESSION_GC_CHECKPOINT_ID);
  }

  public byte[] sessionRetirementTodo(ByteKey tokenDigest) {
    return encode(Kind.SESSION_RETIREMENT_TODO, tokenDigest);
  }

  public byte[] sessionRuntimeLease(ByteKey runtimeInstanceId) {
    return encode(Kind.SESSION_RUNTIME_LEASE, runtimeInstanceId);
  }

  public int sessionBucket(ByteKey tokenDigest) {
    requireLength(tokenDigest, 32, "tokenDigest");
    return bucketNumber(checkedPrefix(salt.salt(identifier(Kind.SESSION, tokenDigest))));
  }

  /** Bounds a forward scan to one session salt bucket. */
  public ScanBounds sessionBucketBounds(int bucket, Optional<ByteKey> afterTokenDigest) {
    Objects.requireNonNull(afterTokenDigest, "afterTokenDigest");
    byte[] prefix = kindBucketPrefix(Kind.SESSION, 32, bucket);
    byte[] start = prefix;
    boolean startInclusive = true;
    if (afterTokenDigest.isPresent()) {
      ByteKey tokenDigest = afterTokenDigest.orElseThrow();
      if (sessionBucket(tokenDigest) != bucket) {
        throw new IllegalArgumentException("session scan cursor belongs to another salt bucket");
      }
      start = session(tokenDigest);
      startInclusive = false;
    }
    return new ScanBounds(start, startInclusive, prefixEnd(prefix), false);
  }

  /** Bounds one session's borrow rows, all routed by that session's token digest. */
  public ScanBounds sessionBorrowBounds(ByteKey tokenDigest, Optional<ByteKey> afterBorrowId) {
    requireLength(tokenDigest, 32, "tokenDigest");
    Objects.requireNonNull(afterBorrowId, "afterBorrowId");
    afterBorrowId.ifPresent(value -> requireLength(value, 16, "afterBorrowId"));
    byte[] prefix = sessionBorrowPrefix(tokenDigest);
    byte[] start = prefix;
    boolean startInclusive = true;
    if (afterBorrowId.isPresent()) {
      start = sessionBorrow(tokenDigest, afterBorrowId.orElseThrow());
      startInclusive = false;
    }
    return new ScanBounds(start, startInclusive, prefixEnd(prefix), false);
  }

  public byte[] authority(ByteKey subjectDigest) {
    return encode(Kind.SUBJECT_AUTHORITY, subjectDigest);
  }

  public byte[] deploymentRegistry(String trustDomain) {
    if (trustDomain == null || !trustDomain.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalArgumentException("invalid auth deployment binding");
    }
    try {
      var digest = MessageDigest.getInstance("SHA-256");
      digest.update("etcd-hbase/auth-deployment-registry/v1\0".getBytes(StandardCharsets.UTF_8));
      return encode(Kind.AUTH_DEPLOYMENT_REGISTRY,
          ByteKey.copyOf(digest.digest(trustDomain.getBytes(StandardCharsets.UTF_8))));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 unavailable", impossible);
    }
  }

  public byte[] slot(int index) {
    if (index < 0) throw new IllegalArgumentException("slot index must not be negative");
    return encode(Kind.SLOT, ByteKey.copyOf(ByteBuffer.allocate(Integer.BYTES).putInt(index).array()));
  }

  public byte[] encode(Kind kind, ByteKey identity) {
    validate(kind, identity);
    byte[] identifier = identifier(kind, identity);
    byte[] prefix = checkedPrefix(salt.salt(routingIdentifier(kind, identity)));
    long rowLength = (long) prefix.length + 1 + Integer.BYTES + identity.length();
    if (rowLength > HConstants.MAX_ROW_LENGTH) {
      throw new IllegalArgumentException("auth-control row exceeds the HBase row limit");
    }
    return ByteBuffer.allocate((int) rowLength).put(prefix).put((byte) kind.id())
        .putInt(identity.length()).put(identity.bytes()).array();
  }

  public DecodedKey decode(byte[] row) {
    Objects.requireNonNull(row, "row");
    int prefixBytes = salt.profile().saltWidthBytes();
    if (row.length < prefixBytes + 1 + Integer.BYTES + 1
        || row.length > HConstants.MAX_ROW_LENGTH) {
      throw invalidRow();
    }
    ByteBuffer encoded = ByteBuffer.wrap(row);
    byte[] prefix = new byte[prefixBytes];
    encoded.get(prefix);
    Kind kind = kind(Byte.toUnsignedInt(encoded.get()));
    int identityLength = encoded.getInt();
    if (identityLength != encoded.remaining() || identityLength != kind.identityLength()) {
      throw invalidRow();
    }
    byte[] identityBytes = new byte[identityLength];
    encoded.get(identityBytes);
    ByteKey identity = ByteKey.copyOf(identityBytes);
    if (!Arrays.equals(prefix, checkedPrefix(salt.salt(routingIdentifier(kind, identity))))) {
      throw invalidRow();
    }
    return new DecodedKey(kind, identity);
  }

  private static byte[] identifier(Kind kind, ByteKey identity) {
    return ByteBuffer.allocate(1 + Integer.BYTES + identity.length())
        .put((byte) kind.id()).putInt(identity.length()).put(identity.bytes()).array();
  }

  private static byte[] routingIdentifier(Kind kind, ByteKey identity) {
    if (kind != Kind.SESSION_BORROW) return identifier(kind, identity);
    byte[] tokenDigest = Arrays.copyOfRange(identity.bytes(), 0, 32);
    return identifier(kind, ByteKey.copyOf(tokenDigest));
  }

  private byte[] sessionBorrowPrefix(ByteKey tokenDigest) {
    int bucket = bucketNumber(checkedPrefix(salt.salt(identifier(Kind.SESSION_BORROW,
        tokenDigest))));
    return kindBucketPrefix(Kind.SESSION_BORROW, 48, bucket, tokenDigest.bytes());
  }

  private byte[] kindBucketPrefix(Kind kind, int identityLength, int bucket) {
    return kindBucketPrefix(kind, identityLength, bucket, new byte[0]);
  }

  private byte[] kindBucketPrefix(Kind kind, int identityLength, int bucket, byte[] identityPrefix) {
    Objects.requireNonNull(kind, "kind");
    if (bucket < 0 || bucket >= salt.profile().bucketCount()
        || identityPrefix.length > identityLength) {
      throw new IllegalArgumentException("invalid auth-control scan bucket or prefix");
    }
    return ByteBuffer.allocate(salt.profile().saltWidthBytes() + 1 + Integer.BYTES
            + identityPrefix.length)
        .put(salt.profile().encodeBucket(bucket)).put((byte) kind.id())
        .putInt(identityLength).put(identityPrefix).array();
  }

  private int bucketNumber(byte[] prefix) {
    int bucket = 0;
    for (byte value : prefix) bucket = (bucket << Byte.SIZE) | Byte.toUnsignedInt(value);
    if (bucket >= salt.profile().bucketCount()) {
      throw new IllegalArgumentException("auth-control salt prefix is outside its profile");
    }
    return bucket;
  }

  private static byte[] prefixEnd(byte[] prefix) {
    byte[] end = prefix.clone();
    for (int index = end.length - 1; index >= 0; index--) {
      if (Byte.toUnsignedInt(end[index]) != 0xff) {
        end[index]++;
        return Arrays.copyOf(end, index + 1);
      }
    }
    throw new IllegalArgumentException("auth-control scan prefix has no finite upper bound");
  }

  private static void validate(Kind kind, ByteKey identity) {
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(identity, "identity");
    if (identity.length() != kind.identityLength() || identity.length() > MAX_IDENTITY_BYTES) {
      throw new IllegalArgumentException("auth-control identity length is invalid");
    }
  }

  private byte[] checkedPrefix(byte[] prefix) {
    Objects.requireNonNull(prefix, "salt prefix");
    if (prefix.length != salt.profile().saltWidthBytes()) {
      throw new IllegalArgumentException("salt strategy returned an invalid prefix width");
    }
    return prefix;
  }

  private static Kind kind(int id) {
    return switch (id) {
      case 1 -> Kind.SESSION;
      case 2 -> Kind.SUBJECT_AUTHORITY;
      case 3 -> Kind.SLOT;
      case 8 -> Kind.AUTH_DEPLOYMENT_REGISTRY;
      case 9 -> Kind.SESSION_BORROW;
      case 10 -> Kind.SESSION_GC_CHECKPOINT;
      case 11 -> Kind.SESSION_RETIREMENT_TODO;
      case 12 -> Kind.SESSION_RUNTIME_LEASE;
      default -> throw invalidRow();
    };
  }

  private static void requireLength(ByteKey value, int length, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != length) {
      throw new IllegalArgumentException(name + " has an invalid length");
    }
  }

  private static IllegalArgumentException invalidRow() {
    return new IllegalArgumentException("auth-control row violates its key format");
  }
}
