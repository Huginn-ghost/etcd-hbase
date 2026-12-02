package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.junit.jupiter.api.Test;

class HBaseAuthControlInitializerTest {
  private static final TableName TABLE = TableName.valueOf("auth", "control");
  private static final AuthControlBinding BINDING = new AuthControlBinding(
      TABLE,
      "milvus",
      new HashSaltStrategy(new SaltProfile(HashSaltStrategy.STRATEGY_ID, 1, 4, 2)));

  @Test
  void acceptsOperationalSplitsAndIgnoresSplitParentsAndReplicas() {
    List<byte[]> configuredSplits = BINDING.splitKeys();
    byte[] firstConfiguredSplit = configuredSplits.getFirst();
    byte[] nextConfiguredSplit = configuredSplits.get(1);
    byte[] operationalSplit = Arrays.copyOf(firstConfiguredSplit, firstConfiguredSplit.length + 1);
    assertTrue(Arrays.compareUnsigned(firstConfiguredSplit, operationalSplit) < 0);
    assertTrue(Arrays.compareUnsigned(operationalSplit, nextConfiguredSplit) < 0);

    List<byte[]> actualSplits = new ArrayList<>(configuredSplits);
    actualSplits.add(operationalSplit);
    List<RegionInfo> regions = regionsForSplits(actualSplits);
    regions.add(
        RegionInfoBuilder.newBuilder(TABLE)
            .setStartKey(firstConfiguredSplit)
            .setEndKey(nextConfiguredSplit)
            .setSplit(true)
            .setOffline(true)
            .build());
    regions.add(RegionInfoBuilder.newBuilder(regions.getFirst()).setReplicaId(1).build());

    assertDoesNotThrow(() -> HBaseAuthControlInitializer.requireInitialRegions(BINDING, regions));
  }

  @Test
  void rejectsRegionLayoutMissingAConfiguredSaltBoundary() {
    List<byte[]> actualSplits = new ArrayList<>(BINDING.splitKeys());
    actualSplits.remove(1);

    assertThrows(
        IllegalArgumentException.class,
        () -> HBaseAuthControlInitializer.requireInitialRegions(
            BINDING, regionsForSplits(actualSplits)));
  }

  private static List<RegionInfo> regionsForSplits(List<byte[]> splits) {
    List<byte[]> starts = new ArrayList<>();
    starts.add(new byte[0]);
    starts.addAll(splits);
    starts.sort(Arrays::compareUnsigned);

    List<RegionInfo> regions = new ArrayList<>();
    for (int index = 0; index < starts.size(); index++) {
      byte[] end = index + 1 < starts.size() ? starts.get(index + 1) : new byte[0];
      regions.add(
          RegionInfoBuilder.newBuilder(TABLE)
              .setStartKey(starts.get(index))
              .setEndKey(end)
              .build());
    }
    return regions;
  }
}
