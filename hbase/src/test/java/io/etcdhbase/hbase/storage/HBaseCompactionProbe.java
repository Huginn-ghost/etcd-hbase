package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.CompactionState;

/** Confirms file replacement and major timestamps in the disposable backend before semantic checks. */
final class HBaseCompactionProbe {
  record StoreFiles(Set<String> paths, long bytes) {}
  record Completed(StoreFiles before, StoreFiles after) {}
  private record RegionMajorTimestamp(byte[] regionName, long timestamp) {}
  private final AsyncAdmin admin;
  private final M1TestEnvironment environment;

  HBaseCompactionProbe(M1TestEnvironment environment) {
    this.environment = environment;
    admin = environment.connection().getAdmin();
  }

  private StoreFiles activeFiles(StorageTableBinding binding) throws Exception {
    var files = environment.activeStoreFiles(binding);
    return new StoreFiles(files.keySet(), files.values().stream().mapToLong(Long::longValue).sum());
  }

  Completed majorCompact(StorageTableBinding binding) throws Exception {
    admin.flush(binding.table()).get(30, TimeUnit.SECONDS);
    var before = activeFiles(binding);
    assertFalse(before.paths().isEmpty(), "the experiment needs actual input StoreFiles");
    assertTrue(before.bytes() > 0);
    var timestamps = inputRegionTimestamps(binding, before);
    admin.majorCompact(binding.table()).get(30, TimeUnit.SECONDS);
    return awaitReplacement(binding, before, timestamps);
  }

  private List<RegionMajorTimestamp> inputRegionTimestamps(StorageTableBinding binding,
      StoreFiles before) throws Exception {
    var timestamps = new ArrayList<RegionMajorTimestamp>();
    for (var region : admin.getRegions(binding.table()).get(30, TimeUnit.SECONDS)) {
      boolean hasInput = before.paths().stream()
          .anyMatch(path -> path.contains("/" + region.getEncodedName() + "/"));
      if (hasInput) {
        long timestamp = admin.getLastMajorCompactionTimestampForRegion(region.getRegionName())
            .get(30, TimeUnit.SECONDS).orElse(0L);
        timestamps.add(new RegionMajorTimestamp(region.getRegionName(), timestamp));
      }
    }
    assertFalse(timestamps.isEmpty(), "input StoreFiles must belong to observed regions");
    return List.copyOf(timestamps);
  }

  private Completed awaitReplacement(StorageTableBinding binding, StoreFiles before,
      List<RegionMajorTimestamp> timestamps) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    while (System.nanoTime() < deadline) {
      var after = activeFiles(binding);
      if (!after.paths().isEmpty() && Collections.disjoint(after.paths(), before.paths())
          && timestampsAdvanced(timestamps)
          && admin.getCompactionState(binding.table()).get(30, TimeUnit.SECONDS) == CompactionState.NONE) {
        assertTrue(after.bytes() > 0);
        return new Completed(before, after);
      }
      Thread.sleep(100);
    }
    throw new AssertionError("major compaction lacked new timestamps and a changed active StoreFile set");
  }

  private boolean timestampsAdvanced(List<RegionMajorTimestamp> previous) throws Exception {
    for (var region : previous) {
      long current = admin.getLastMajorCompactionTimestampForRegion(region.regionName())
          .get(30, TimeUnit.SECONDS).orElse(0L);
      if (current <= region.timestamp()) return false;
    }
    return true;
  }
}
