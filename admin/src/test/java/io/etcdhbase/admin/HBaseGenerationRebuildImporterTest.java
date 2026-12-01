package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.List;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

class HBaseGenerationRebuildImporterTest {
  private static final byte[] FAMILY = {'d'};

  @Test
  void descriptorDigestDoesNotDependOnInputOrder() {
    TableDescriptor alpha = descriptor("j53:alpha", 1);
    TableDescriptor beta = descriptor("j53:beta", 3);

    ByteKey forward = HBaseGenerationRebuildImporter.descriptorDigest(List.of(alpha, beta));
    ByteKey reverse = HBaseGenerationRebuildImporter.descriptorDigest(List.of(beta, alpha));

    assertEquals(forward, reverse);
  }

  @Test
  void descriptorDigestChangesWhenAColumnFamilyDescriptorChanges() {
    TableDescriptor original = descriptor("j53:alpha", 1);
    TableDescriptor changed = descriptor("j53:alpha", 2);

    assertNotEquals(HBaseGenerationRebuildImporter.descriptorDigest(List.of(original)),
        HBaseGenerationRebuildImporter.descriptorDigest(List.of(changed)));
  }

  @Test
  void descriptorDigestRejectsDuplicateTableNames() {
    TableDescriptor first = descriptor("j53:alpha", 1);
    TableDescriptor duplicateName = descriptor("j53:alpha", 2);

    assertThrows(IllegalArgumentException.class,
        () -> HBaseGenerationRebuildImporter.descriptorDigest(List.of(first, duplicateName)));
  }

  @Test
  void descriptorDigestRejectsAnEmptyDescriptorSet() {
    assertThrows(IllegalArgumentException.class,
        () -> HBaseGenerationRebuildImporter.descriptorDigest(List.of()));
  }

  private static TableDescriptor descriptor(String table, int maxVersions) {
    return TableDescriptorBuilder.newBuilder(TableName.valueOf(table))
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
            .setMaxVersions(maxVersions)
            .build())
        .build();
  }
}
