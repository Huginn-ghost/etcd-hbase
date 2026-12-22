package io.etcdhbase.core.scan;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.bytes.KeyRange;
import io.etcdhbase.core.storage.ReadProjection;
import io.etcdhbase.core.storage.ScanRequest;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import java.util.Map;
import java.util.Optional;

final class ScanFixtures {
  private ScanFixtures() {}

  static BudgetManager budget() {
    var limits = new BudgetManager.Limits(4, 32, 1, 1, 1, 1_000_000, 16_000_000);
    return new BudgetManager(limits, Map.of("public", limits), limits);
  }

  static BudgetManager.Reservation memory(int buckets, long output) {
    return new BudgetManager.Reservation(buckets * 1024L, 1024, 4096, output);
  }

  static ScanRequest template() {
    return new ScanRequest(0, KeyRange.all(), Optional.empty(), Long.MAX_VALUE, ReadProjection.METADATA, 1, 1024, 32);
  }

  static StoredRecord record(byte[] key, boolean deleted) {
    var metadata = new StorageMetadata(1, 1, 1, 0, deleted ? StorageMetadata.State.TOMBSTONE : StorageMetadata.State.LIVE, 0);
    return StoredRecord.metadataOnly(ByteKey.copyOf(key), metadata);
  }

  static StoredRecord live(int key, int bytes) {
    return StoredRecord.live(ByteKey.copyOf(new byte[] {(byte) key}),
        new StorageMetadata(1, 7, 2, 0, StorageMetadata.State.LIVE, bytes), new byte[bytes]);
  }
}
