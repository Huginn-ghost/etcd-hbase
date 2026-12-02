package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class HBaseRawTableScannerTest {
  private static final byte[] FAMILY = {'f'};
  private static final byte[] ROW_A = {'a'};
  private static final byte[] ROW_B = {'b'};

  @Test
  void assemblesFragmentsAndResumesBeforeTheRowThatExceedsThePage() throws Exception {
    AsyncTable<?> table = mock(AsyncTable.class);
    ResultScanner first = mock(ResultScanner.class);
    ResultScanner second = mock(ResultScanner.class);
    when(table.getScanner(any(Scan.class))).thenReturn(first, second);
    KeyValue a1 = cell(ROW_A, 'q', 5);
    KeyValue a2 = cell(ROW_A, 'r', 6);
    KeyValue b = cell(ROW_B, 'q', 5);
    when(first.next()).thenReturn(fragment(a1, true), fragment(a2, false),
        fragment(b, false), null);
    when(second.next()).thenReturn(fragment(b, false), null);
    var limits = limits(10, 101, 10, 101, 10, 1000);

    var page1 = HBaseRawTableScanner.readPage(table, FAMILY, Optional.empty(), limits, 0, 0);
    assertFalse(page1.complete());
    assertEquals(1, page1.rows().size());
    assertEquals(2, page1.sourceCells());
    assertEquals(68, page1.sourceBytes());
    assertEquals(ByteKey.copyOf(ROW_A), page1.lastSourceRow().orElseThrow());
    assertEquals(List.of(a1, a2), page1.rows().getFirst().cells());

    var page2 = HBaseRawTableScanner.readPage(table, FAMILY, page1.lastSourceRow(), limits,
        page1.rows().size(), page1.sourceBytes());
    assertTrue(page2.complete());
    assertEquals(1, page2.rows().size());
    assertArrayEquals(ROW_B, page2.rows().getFirst().key());
    var scans = ArgumentCaptor.forClass(Scan.class);
    verify(table, org.mockito.Mockito.times(2)).getScanner(scans.capture());
    assertTrue(scans.getAllValues().getFirst().isRaw());
    assertArrayEquals(ROW_A, scans.getAllValues().getLast().getStartRow());
    assertFalse(scans.getAllValues().getLast().includeStartRow());
    verify(first).close();
    verify(second).close();
  }

  @Test
  void visibleScanPreservesRequestedVersionsAndSystemDefault() throws Exception {
    AsyncTable<?> table = mock(AsyncTable.class);
    ResultScanner first = mock(ResultScanner.class);
    ResultScanner second = mock(ResultScanner.class);
    when(table.getScanner(any(Scan.class))).thenReturn(first, second);
    when(first.next()).thenReturn(null);
    when(second.next()).thenReturn(null);
    var limits = limits(1, 100, 4, 100, 5, 1000);

    HBaseRawTableScanner.readVisiblePage(table, FAMILY, Optional.empty(), limits, 7, 0, 0);
    HBaseRawTableScanner.readVisiblePage(table, FAMILY, Optional.empty(), limits, 0, 0);
    var scans = ArgumentCaptor.forClass(Scan.class);
    verify(table, org.mockito.Mockito.times(2)).getScanner(scans.capture());
    assertFalse(scans.getAllValues().getFirst().isRaw());
    assertEquals(7, scans.getAllValues().getFirst().getMaxVersions());
    assertEquals(1, scans.getAllValues().getLast().getMaxVersions());
    verify(first).close();
    verify(second).close();
  }

  @Test
  void preservesDomainSpecificCellDigests() {
    KeyValue cell = cell(ROW_A, 'q', 5);
    byte[] source = HBaseRawTableScanner.cellSetDigest(List.of(cell), ROW_A, FAMILY,
        new byte[] {'S'}).bytes();
    byte[] target = HBaseRawTableScanner.cellSetDigest(List.of(cell), ROW_A, FAMILY,
        new byte[] {'T'}).bytes();
    assertEquals("cdbed3a0ad6a98ebed249253df8b74c08ee0efd217869664745bf651cbc2e4de",
        HexFormat.of().formatHex(source));
    assertEquals("b6e8f40d4b3a3f294f18b5678905f1ec0328b8327d528682014193e7ecf99366",
        HexFormat.of().formatHex(target));
    assertNotEquals(HexFormat.of().formatHex(source), HexFormat.of().formatHex(target));
  }

  @Test
  void rejectsIncompleteFragmentsAndTableOverflowAndClosesScanners() throws Exception {
    AsyncTable<?> table = mock(AsyncTable.class);
    ResultScanner incomplete = mock(ResultScanner.class);
    ResultScanner overflow = mock(ResultScanner.class);
    when(table.getScanner(any(Scan.class))).thenReturn(incomplete, overflow);
    when(incomplete.next()).thenReturn(fragment(cell(ROW_A, 'q', 5), true), null);
    when(overflow.next()).thenReturn(fragment(cell(ROW_B, 'q', 5), false), null);
    var limits = limits(1, 100, 4, 100, 1, 1000);
    assertThrows(IllegalStateException.class, () -> HBaseRawTableScanner.readPage(
        table, FAMILY, Optional.empty(), limits, 0, 0));
    assertThrows(IllegalArgumentException.class, () -> HBaseRawTableScanner.readPage(
        table, FAMILY, Optional.of(ByteKey.copyOf(ROW_A)), limits, 1, 34));
    verify(incomplete).close();
    verify(overflow).close();
  }

  @Test
  void rejectsOversizedCellBeforeCopyingItsValueAndClosesScanner() throws Exception {
    AsyncTable<?> table = mock(AsyncTable.class);
    ResultScanner scanner = mock(ResultScanner.class);
    when(table.getScanner(any(Scan.class))).thenReturn(scanner);
    KeyValue oversized = spy(cell(ROW_A, 'r', 6));
    doThrow(new AssertionError("oversized value was accessed")).when(oversized).getValueArray();
    when(scanner.next()).thenReturn(fragment(cell(ROW_A, 'q', 5), true),
        fragment(oversized, false));

    assertThrows(IllegalArgumentException.class, () -> HBaseRawTableScanner.readPage(
        table, FAMILY, Optional.empty(), limits(2, 100, 4, 67, 5, 1000), 0, 0));
    verify(scanner).close();
  }

  @Test
  void rejectsCellSizeBeyondIntegerRangeBeforeCopying() throws Exception {
    AsyncTable<?> table = mock(AsyncTable.class);
    ResultScanner scanner = mock(ResultScanner.class);
    when(table.getScanner(any(Scan.class))).thenReturn(scanner);
    KeyValue oversized = spy(cell(ROW_A, 'q', 5));
    doReturn(Integer.MAX_VALUE).when(oversized).getValueLength();
    doThrow(new AssertionError("oversized value was accessed")).when(oversized).getValueArray();
    when(scanner.next()).thenReturn(fragment(oversized, false));

    assertThrows(IllegalArgumentException.class, () -> HBaseRawTableScanner.readPage(
        table, FAMILY, Optional.empty(), limits(1, 100, 4, 100, 5, 1000), 0, 0));
    verify(scanner).close();
  }

  private static HBaseStorageTableImporter.Limits limits(int pageRows, long pageBytes,
      int rowCells, long rowBytes, long tableRows, long tableBytes) {
    return new HBaseStorageTableImporter.Limits(pageRows, pageBytes, rowCells, rowBytes,
        tableRows, tableBytes, Duration.ofSeconds(10));
  }

  private static KeyValue cell(byte[] row, char qualifier, long timestamp) {
    return new KeyValue(row, FAMILY, new byte[] {(byte) qualifier}, timestamp, new byte[] {'v'});
  }

  private static Result fragment(Cell cell, boolean partial) {
    return Result.create(new Cell[] {cell}, null, false, partial);
  }
}
