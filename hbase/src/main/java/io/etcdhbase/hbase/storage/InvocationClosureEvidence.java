package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;

/** Same-row receipt for a sealed graph checked before its invocation stopped protecting it. */
final class InvocationClosureEvidence {
  static final byte[] COLUMN = {'p'};
  static final long TIMESTAMP = Long.MAX_VALUE - 4;

  private InvocationClosureEvidence() {}

  static ByteKey checked(ByteKey evidence) {
    if (evidence.length() != 64) throw new IllegalArgumentException("invalid invocation closure evidence");
    return evidence;
  }
}
