package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

class PlannedHBaseTableTest {
  private static final String OPERATION_ATTRIBUTE = "etcdhbase.j57.restore.operation";
  private static final String PLAN_ATTRIBUTE = "etcdhbase.j57.restore.plan-digest";
  private static final byte[] FAMILY = {'p'};

  @Test
  void progressDescriptorAllowsServerDefaultsButRejectsDifferentOperationOrPlan() {
    TableDescriptor expected = TableDescriptorBuilder.newBuilder(TableName.valueOf("j57:progress"))
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m5.j53.progress.format", "1")
        .setValue(OPERATION_ATTRIBUTE, "operation-1")
        .setValue(PLAN_ATTRIBUTE, "a".repeat(64))
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
            .setMaxVersions(1)
            .setTimeToLive(HConstants.FOREVER)
            .build())
        .build();
    PlannedHBaseTable planned = new PlannedHBaseTable(expected, new byte[0][]);

    TableDescriptor withServerDefault = TableDescriptorBuilder.newBuilder(expected)
        .setValue("hbase.server.generated-default", "present")
        .build();
    assertTrue(planned.matches(withServerDefault));
    assertNotEquals(HBaseGenerationRebuildImporter.descriptorDigest(List.of(expected)),
        HBaseGenerationRebuildImporter.descriptorDigest(List.of(withServerDefault)));

    TableDescriptor withDifferentOperation = TableDescriptorBuilder.newBuilder(expected)
        .setValue(OPERATION_ATTRIBUTE, "operation-2")
        .build();
    assertFalse(planned.matches(withDifferentOperation));

    TableDescriptor withDifferentPlan = TableDescriptorBuilder.newBuilder(expected)
        .setValue(PLAN_ATTRIBUTE, "b".repeat(64))
        .build();
    assertFalse(planned.matches(withDifferentPlan));

    TableDescriptor withUnplannedManagedValue = TableDescriptorBuilder.newBuilder(expected)
        .setValue("etcdhbase.j57.restore.owner", "other")
        .build();
    assertFalse(planned.matches(withUnplannedManagedValue));
  }
}
