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

/** Constructs the historical v4 wire representation from a real, empty-new-domain v5 proof. */
final class LegacyV4RootFixture {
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

  private LegacyV4RootFixture() {}

  static RestoreRoot fromV5(RestoreRoot root, GenerationRebuildPlan plan) throws Exception {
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
    ByteBuffer.wrap(prefix).putInt(4, 4);
    output.write(prefix);
    output.writeInt(V4_TYPES.size());
    int written = 0;
    for (int i = 0; i < count; i++) {
      SystemRecordType type = SystemRecordType.fromId(input.getInt());
      int valueStart = input.position();
      long sourceRows = input.getLong();
      long targetRows = input.getLong();
      skip(input, 2 * Long.BYTES);
      skipBytes(input);
      skipBytes(input);
      int ordinal = V4_TYPES.indexOf(type);
      if (ordinal < 0) {
        if (sourceRows != 0 || targetRows != 0) {
          throw new IllegalArgumentException("v4 fixture cannot contain newer record types");
        }
      } else {
        if (ordinal != written++) throw new IllegalArgumentException("unexpected v4 type order");
        output.writeInt(ordinal);
        output.write(encoded, valueStart, input.position() - valueStart);
      }
    }
    if (written != V4_TYPES.size()) throw new IllegalArgumentException("missing v4 type");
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
