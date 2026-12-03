package io.etcdhbase.admin;

import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.RestoreRoot;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.List;

/** Constructs the historical wire representation from a real, empty-new-domain current proof. */
final class HistoricalRestoreRootFixture {
  private static final List<SystemRecordType> V4_TYPES = List.of(
      SystemRecordType.CONTROL, SystemRecordType.INVOCATION, SystemRecordType.MANIFEST,
      SystemRecordType.CANDIDATE, SystemRecordType.EVENT, SystemRecordType.DECISION,
      SystemRecordType.MATERIALIZATION, SystemRecordType.ROW_FENCE, SystemRecordType.SNAPSHOT_PIN,
      SystemRecordType.RECOVERY_CHECKPOINT, SystemRecordType.RESULT,
      SystemRecordType.TABLE_GROUP_IDENTITY, SystemRecordType.WORKSET, SystemRecordType.LEASE_STATE,
      SystemRecordType.LEASE_ENUMERATION, SystemRecordType.EXPIRY_CANDIDATE,
      SystemRecordType.AUXILIARY, SystemRecordType.LEASE_RESULT, SystemRecordType.LEASE_BINDING,
      SystemRecordType.LEASE_EXPIRY_CHECKPOINT, SystemRecordType.EVENT_REVISION_INDEX,
      SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT, SystemRecordType.COMPACTION,
      SystemRecordType.MAINTENANCE_ALARM, SystemRecordType.DEPLOYMENT_BINDING);

  private static final List<SystemRecordType> V5_TYPES = java.util.stream.Stream.concat(
      V4_TYPES.stream(), java.util.stream.Stream.of(
          SystemRecordType.MEMBER_DIRECTORY_ROOT, SystemRecordType.MEMBER_DIRECTORY_PAGE))
      .sorted(java.util.Comparator.comparingInt(SystemRecordType::id)).toList();

  private HistoricalRestoreRootFixture() {}

  static RestoreRoot fromCurrent(RestoreRoot root, GenerationRebuildPlan plan, int version)
      throws Exception {
    List<SystemRecordType> historicalTypes = switch (version) {
      case 4 -> V4_TYPES;
      case 5 -> V5_TYPES;
      default -> throw new IllegalArgumentException("unsupported fixture version");
    };
    byte[] encoded = root.encode();
    ByteBuffer input = ByteBuffer.wrap(encoded, 0, encoded.length - 32);
    input.position(12);
    skipBytes(input);
    skip(input, 16);
    skipBytes(input);
    skipBytes(input);
    skip(input, 8 * Long.BYTES);
    int tables = input.getInt();
    for (int i = 0; i < tables; i++) skipTable(input);
    for (int i = 0; i < 5; i++) skipBytes(input);
    skip(input, 2 * Integer.BYTES);
    skipPhysical(input);
    skipPhysical(input);
    int countOffset = input.position();
    int count = input.getInt();
    var bytes = new ByteArrayOutputStream();
    var output = new DataOutputStream(bytes);
    byte[] prefix = Arrays.copyOf(encoded, countOffset);
    ByteBuffer.wrap(prefix).putInt(4, version);
    output.write(prefix);
    output.writeInt(historicalTypes.size());
    int written = 0;
    for (int i = 0; i < count; i++) {
      SystemRecordType type = SystemRecordType.fromId(input.getInt());
      int valueStart = input.position();
      long sourceRows = input.getLong();
      long targetRows = input.getLong();
      skip(input, 2 * Long.BYTES);
      skipBytes(input);
      skipBytes(input);
      int ordinal = historicalTypes.indexOf(type);
      if (ordinal < 0) {
        if (sourceRows != 0 || targetRows != 0) {
          throw new IllegalArgumentException("historical fixture cannot contain newer record types");
        }
      } else {
        if (ordinal != written++) throw new IllegalArgumentException("unexpected historical type order");
        output.writeInt(version == 4 ? ordinal : type.id());
        output.write(encoded, valueStart, input.position() - valueStart);
      }
    }
    if (written != historicalTypes.size()) throw new IllegalArgumentException("missing historical type");
    output.write(encoded, input.position(), encoded.length - 32 - input.position());
    output.flush();
    byte[] payload = bytes.toByteArray();
    output.write(MessageDigest.getInstance("SHA-256").digest(payload));
    output.flush();
    return RestoreRoot.decode(bytes.toByteArray(), plan);
  }

  private static void skipTable(ByteBuffer input) {
    for (int i = 0; i < 3; i++) skipBytes(input);
    skipPhysical(input);
    skipPhysical(input);
    skip(input, Integer.BYTES + 2 * Long.BYTES);
    skipBytes(input);
    skipBytes(input);
    int derived = input.getInt();
    for (int i = 0; i < derived; i++) {
      skip(input, Integer.BYTES + 6 * Long.BYTES);
      skipBytes(input);
      skipBytes(input);
    }
  }

  private static void skipPhysical(ByteBuffer input) {
    skip(input, 3 * Long.BYTES);
    skipBytes(input);
  }

  private static void skipBytes(ByteBuffer input) {
    skip(input, input.getInt());
  }

  private static void skip(ByteBuffer input, int bytes) {
    input.position(input.position() + bytes);
  }
}
