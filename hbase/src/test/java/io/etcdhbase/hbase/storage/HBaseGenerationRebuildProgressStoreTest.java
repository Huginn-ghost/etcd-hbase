package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import io.etcdhbase.core.maintenance.GenerationRebuildProgressCodec;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.junit.jupiter.api.Test;

class HBaseGenerationRebuildProgressStoreTest {
  private static final byte[] ROW = {'r'};
  private static final byte[] FAMILY = {'p'};
  private static final byte[] STATE = {'s'};
  private static final byte[] ROOT = {'r'};

  @Test
  void rejectsOversizedStateAndRootBeforeCopyingValues() {
    KeyValue state = guardedCell(STATE);
    doReturn(GenerationRebuildProgressCodec.MAX_ENCODED_BYTES + 1).when(state).getValueLength();
    assertThrows(IllegalArgumentException.class, () -> select(result(state), STATE));

    KeyValue root = guardedCell(ROOT);
    doReturn((1 << 20) + 1).when(root).getValueLength();
    assertThrows(IllegalArgumentException.class, () -> select(result(cell(STATE), root), STATE));
  }

  @Test
  void copiesOnlyTheRequestedValueAfterValidatingBothLengths() {
    KeyValue root = guardedCell(ROOT);
    assertArrayEquals(new byte[] {'v'}, select(result(cell(STATE), root), STATE));
  }

  private static byte[] select(Result result, byte[] qualifier) {
    return HBaseGenerationRebuildProgressStore.selectEncodedValue(
        result, ROW, qualifier, "test read").orElseThrow();
  }

  private static Result result(Cell... cells) {
    return Result.create(cells);
  }

  private static KeyValue cell(byte[] qualifier) {
    return new KeyValue(ROW, FAMILY, qualifier, 1, new byte[] {'v'});
  }

  private static KeyValue guardedCell(byte[] qualifier) {
    KeyValue cell = spy(cell(qualifier));
    doThrow(new AssertionError("unselected or oversized value was accessed"))
        .when(cell).getValueArray();
    return cell;
  }
}
