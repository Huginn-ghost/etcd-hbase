package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.maintenance.GenerationRebuildProgress;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;

/** Bounded strong raw-row scans shared by generation-rebuild import streams. */
final class HBaseRawTableScanner {
  private static final byte[] PAGE_DIGEST_DOMAIN = {'E', 'H', 'R', 'P', 1};
  private static final int MAX_ROW_KEY_BYTES = GenerationRebuildProgress.MAX_CURSOR_BYTES;

  record Row(byte[] key, List<KeyValue> cells, long encodedBytes, ByteKey cellDigest) {
    Row {
      Objects.requireNonNull(key, "key");
      Objects.requireNonNull(cells, "cells");
      Objects.requireNonNull(cellDigest, "cellDigest");
      key = key.clone();
      cells = List.copyOf(cells);
      if (key.length == 0 || key.length > MAX_ROW_KEY_BYTES || cells.isEmpty()
          || encodedBytes <= 0 || cellDigest.length() != 32) {
        throw new IllegalArgumentException("invalid raw HBase row");
      }
    }

    @Override
    public byte[] key() {
      return key.clone();
    }

    long cellCount() {
      return cells.size();
    }
  }

  record Page(List<Row> rows, Optional<ByteKey> lastSourceRow, long sourceCells,
      long sourceBytes, ByteKey digest, boolean complete) {
    Page {
      rows = List.copyOf(rows);
      Objects.requireNonNull(lastSourceRow, "lastSourceRow");
      Objects.requireNonNull(digest, "digest");
      if (sourceCells < 0 || sourceBytes < 0 || digest.length() != 32
          || (rows.isEmpty() && (sourceCells != 0 || sourceBytes != 0))
          || (!rows.isEmpty() && (sourceCells < rows.size() || sourceBytes == 0))) {
        throw new IllegalArgumentException("invalid raw HBase scan page");
      }
      lastSourceRow.filter(row -> row.length() == 0 || row.length() > MAX_ROW_KEY_BYTES)
          .ifPresent(ignored -> { throw new IllegalArgumentException("raw scan cursor exceeds its bound"); });
      long actualCells = 0;
      long actualBytes = 0;
      for (Row row : rows) {
        actualCells = Math.addExact(actualCells, row.cellCount());
        actualBytes = Math.addExact(actualBytes, row.encodedBytes());
      }
      if (actualCells != sourceCells || actualBytes != sourceBytes
          || !rows.isEmpty() && !lastSourceRow.orElseThrow().equals(
              ByteKey.copyOf(rows.getLast().key()))) {
        throw new IllegalArgumentException("raw scan page counters or cursor differ from its rows");
      }
    }
  }

  private HBaseRawTableScanner() {}

  /**
   * Reads at most one configured page after an exclusive physical-row cursor. Reaching a page
   * limit reports an incomplete page; a subsequent empty page records end-of-stream durably.
   */
  static Page readPage(AsyncTable<?> table, byte[] family, Optional<ByteKey> afterSourceRow,
      HBaseStorageTableImporter.Limits limits, long rowsBefore, long bytesBefore)
      throws IOException {
    return readPage(table, family, afterSourceRow, limits, true, 1, rowsBefore, bytesBefore);
  }

  /** Reads the current visible family cells for a system-record page, including value tombstones. */
  static Page readVisiblePage(AsyncTable<?> table, byte[] family,
      Optional<ByteKey> afterSourceRow, HBaseStorageTableImporter.Limits limits,
      long rowsBefore, long bytesBefore) throws IOException {
    return readVisiblePage(table, family, afterSourceRow, limits, 1, rowsBefore, bytesBefore);
  }

  /** Reads visible cells with the table's configured version count for storage proof. */
  static Page readVisiblePage(AsyncTable<?> table, byte[] family,
      Optional<ByteKey> afterSourceRow, HBaseStorageTableImporter.Limits limits,
      int versions, long rowsBefore, long bytesBefore) throws IOException {
    return readPage(table, family, afterSourceRow, limits, false, versions, rowsBefore, bytesBefore);
  }

  private static Page readPage(AsyncTable<?> table, byte[] family,
      Optional<ByteKey> afterSourceRow, HBaseStorageTableImporter.Limits limits,
      boolean raw, int visibleVersions, long rowsBefore, long bytesBefore) throws IOException {
    validatePageInput(table, family, afterSourceRow, limits, rowsBefore, bytesBefore);
    Scan scan = raw ? rawScan(family, limits) : visibleScan(family, limits, visibleVersions);
    afterSourceRow.ifPresent(cursor -> scan.withStartRow(cursor.bytes(), false));
    var rows = new PageAccumulator(limits, afterSourceRow, rowsBefore, bytesBefore);
    var assembler = new RowAssembler(limits);
    try (ResultScanner scanner = table.getScanner(scan)) {
      for (Result result; (result = scanner.next()) != null;) {
        Optional<Row> row = assembler.accept(result);
        if (row.isPresent() && !rows.add(row.orElseThrow())) break;
      }
    }
    assembler.requireComplete();
    return rows.finish(family);
  }

  private static void validatePageInput(AsyncTable<?> table, byte[] family,
      Optional<ByteKey> afterSourceRow, HBaseStorageTableImporter.Limits limits,
      long rowsBefore, long bytesBefore) {
    Objects.requireNonNull(table, "table");
    Objects.requireNonNull(family, "family");
    Objects.requireNonNull(afterSourceRow, "afterSourceRow");
    Objects.requireNonNull(limits, "limits");
    if (family.length == 0 || rowsBefore < 0 || bytesBefore < 0) {
      throw new IllegalArgumentException("invalid raw HBase scan input");
    }
    afterSourceRow.filter(row -> row.length() == 0 || row.length() > MAX_ROW_KEY_BYTES)
        .ifPresent(ignored -> { throw new IllegalArgumentException("raw scan cursor exceeds its bound"); });
  }

  /** Strong raw scan of exactly one row; HBase Get has no raw/tombstone mode. */
  static Optional<Row> readExactRow(AsyncTable<?> table, byte[] family, byte[] row,
      HBaseStorageTableImporter.Limits limits) throws IOException {
    Objects.requireNonNull(table, "table");
    Objects.requireNonNull(family, "family");
    Objects.requireNonNull(row, "row");
    Objects.requireNonNull(limits, "limits");
    if (family.length == 0 || row.length == 0 || row.length > MAX_ROW_KEY_BYTES) {
      throw new IllegalArgumentException("invalid exact raw-row scan input");
    }
    byte[] stop = Arrays.copyOf(row, row.length + 1);
    Scan scan = rawScan(family, limits).withStartRow(row, true).withStopRow(stop, false);
    RowBuffer buffered = null;
    try (ResultScanner scanner = table.getScanner(scan)) {
      for (Result result; (result = scanner.next()) != null;) {
        byte[] resultRow = result.getRow();
        if (!Arrays.equals(resultRow, row)) {
          throw new IllegalStateException("exact raw-row scan escaped its requested row");
        }
        if (buffered == null) buffered = new RowBuffer(resultRow);
        buffered.add(result, limits);
        if (!result.mayHaveMoreCellsInRow()) {
          return Optional.of(buffered.finish());
        }
      }
    }
    if (buffered != null) {
      throw new IllegalStateException("exact raw-row scanner ended with an incomplete row");
    }
    return Optional.empty();
  }

  static ByteKey cellSetDigest(List<KeyValue> cells, byte[] row, byte[] family, byte[] domain) {
    Objects.requireNonNull(cells, "cells");
    Objects.requireNonNull(row, "row");
    Objects.requireNonNull(family, "family");
    Objects.requireNonNull(domain, "domain");
    var cellSet = new MultisetAccumulator();
    for (KeyValue cell : cells) {
      if (!Arrays.equals(CellUtil.cloneRow(cell), row)
          || !Arrays.equals(CellUtil.cloneFamily(cell), family)) {
        throw new IllegalArgumentException("raw cell differs from its expected row or family");
      }
      cellSet.add(canonicalCell(cell));
    }
    return cellSet.finish(domain);
  }

  static boolean matchesCells(Row observed, byte[] expectedRow, byte[] expectedFamily,
      List<KeyValue> expectedCells) {
    return Arrays.equals(observed.key(), expectedRow)
        && observed.cellCount() == expectedCells.size()
        && observed.cellDigest().equals(cellSetDigest(expectedCells, expectedRow,
            expectedFamily, new byte[] {'R'}));
  }

  static byte[] canonicalCell(Cell cell) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.writeByte(1);
        writeBytes(output, CellUtil.cloneRow(cell));
        writeBytes(output, CellUtil.cloneFamily(cell));
        writeBytes(output, CellUtil.cloneQualifier(cell));
        output.writeLong(cell.getTimestamp());
        output.writeByte(cell.getType().getCode());
        writeBytes(output, CellUtil.cloneValue(cell));
        writeBytes(output, CellUtil.cloneTags(cell));
      }
      return bytes.toByteArray();
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode an in-memory raw HBase cell", impossible);
    }
  }

  private static Scan rawScan(byte[] family, HBaseStorageTableImporter.Limits limits) {
    return new Scan().setRaw(true).readAllVersions().addFamily(family)
        .setBatch(limits.maxRowCells()).setAllowPartialResults(true).setCaching(1)
        .setMaxResultSize(limits.pageBytes()).setConsistency(Consistency.STRONG);
  }

  private static Scan visibleScan(byte[] family, HBaseStorageTableImporter.Limits limits,
      int versions) {
    return new Scan().readVersions(versions).addFamily(family).setBatch(limits.maxRowCells())
        .setAllowPartialResults(true).setCaching(1).setMaxResultSize(limits.pageBytes())
        .setConsistency(Consistency.STRONG);
  }

  private static ByteKey pageDigest(List<Row> rows, byte[] family) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        writeBytes(output, PAGE_DIGEST_DOMAIN);
        writeBytes(output, family);
        output.writeInt(rows.size());
        for (Row row : rows) {
          writeBytes(output, row.key());
          output.writeLong(row.cellCount());
          output.writeLong(row.encodedBytes());
          writeBytes(output, row.cellDigest().bytes());
        }
      }
      return sha256(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode a raw HBase page digest", impossible);
    }
  }

  private static byte[] canonicalCell(KeyValue cell) {
    return canonicalCell((Cell) cell);
  }

  private static long canonicalCellSize(Cell cell) {
    int qualifierBytes = cell.getQualifierLength();
    int valueBytes = cell.getValueLength();
    int tagBytes = cell.getTagsLength();
    if (qualifierBytes < 0 || valueBytes < 0 || tagBytes < 0) {
      throw new IllegalArgumentException("HBase cell has an invalid component length");
    }
    // Version, five length prefixes, timestamp and type, followed by the five components.
    return 30L + Short.toUnsignedInt(cell.getRowLength())
        + Byte.toUnsignedInt(cell.getFamilyLength()) + qualifierBytes + valueBytes + tagBytes;
  }

  private static void writeBytes(DataOutputStream output, byte[] value) throws IOException {
    output.writeInt(value.length);
    output.write(value);
  }

  private static ByteKey sha256(byte[] value) {
    try {
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(value));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static final class RowAssembler {
    private final HBaseStorageTableImporter.Limits limits;
    private RowBuffer buffered;

    private RowAssembler(HBaseStorageTableImporter.Limits limits) {
      this.limits = limits;
    }

    private Optional<Row> accept(Result result) {
      byte[] key = result.getRow();
      if (key == null || key.length == 0 || key.length > MAX_ROW_KEY_BYTES) {
        throw new IllegalArgumentException("raw scan returned an invalid HBase row key");
      }
      if (buffered == null) {
        buffered = new RowBuffer(key);
      } else if (!Arrays.equals(buffered.key, key)) {
        throw new IllegalStateException("HBase scanner split a row without a final fragment");
      }
      buffered.add(result, limits);
      if (result.mayHaveMoreCellsInRow()) return Optional.empty();
      Row row = buffered.finish();
      buffered = null;
      return Optional.of(row);
    }

    private void requireComplete() {
      if (buffered != null) {
        throw new IllegalStateException("HBase scanner ended with an incomplete row");
      }
    }
  }

  private static final class PageAccumulator {
    private final HBaseStorageTableImporter.Limits limits;
    private final Optional<ByteKey> previousCursor;
    private final List<Row> rows;
    private long totalRows;
    private long totalBytes;
    private long pageBytes;
    private long sourceCells;
    private boolean reachedPageBound;

    private PageAccumulator(HBaseStorageTableImporter.Limits limits,
        Optional<ByteKey> previousCursor, long rowsBefore, long bytesBefore) {
      this.limits = limits;
      this.previousCursor = previousCursor;
      this.rows = new ArrayList<>(limits.pageRows());
      this.totalRows = rowsBefore;
      this.totalBytes = bytesBefore;
    }

    private boolean add(Row row) {
      if (!rows.isEmpty() && Math.addExact(pageBytes, row.encodedBytes()) > limits.pageBytes()) {
        reachedPageBound = true;
        return false;
      }
      if (totalRows >= limits.maxTableRows()
          || Math.addExact(totalBytes, row.encodedBytes()) > limits.maxTableBytes()) {
        throw new IllegalArgumentException("source table exceeds the configured import bounds");
      }
      rows.add(row);
      totalRows = Math.addExact(totalRows, 1);
      totalBytes = Math.addExact(totalBytes, row.encodedBytes());
      pageBytes = Math.addExact(pageBytes, row.encodedBytes());
      sourceCells = Math.addExact(sourceCells, row.cellCount());
      reachedPageBound = rows.size() >= limits.pageRows() || pageBytes >= limits.pageBytes();
      return !reachedPageBound;
    }

    private Page finish(byte[] family) {
      Optional<ByteKey> cursor = rows.isEmpty()
          ? previousCursor : Optional.of(ByteKey.copyOf(rows.getLast().key()));
      return new Page(rows, cursor, sourceCells, pageBytes,
          pageDigest(rows, family), !reachedPageBound);
    }
  }

  private static final class RowBuffer {
    private final byte[] key;
    private final List<KeyValue> cells = new ArrayList<>();
    private final MultisetAccumulator cellSet = new MultisetAccumulator();
    private long encodedBytes;

    private RowBuffer(byte[] key) {
      this.key = key.clone();
    }

    private void add(Result result, HBaseStorageTableImporter.Limits limits) {
      Cell[] fragment = result.rawCells();
      if (fragment == null || fragment.length == 0) {
        throw new IllegalArgumentException("HBase scanner returned an empty row fragment");
      }
      for (Cell observed : fragment) {
        if (cells.size() >= limits.maxRowCells()) {
          throw new IllegalArgumentException("HBase row exceeds the configured cell bound");
        }
        long nextBytes = Math.addExact(encodedBytes, canonicalCellSize(observed));
        if (nextBytes > limits.maxRowBytes()) {
          throw new IllegalArgumentException("HBase row exceeds the configured byte bound");
        }
        if (!Arrays.equals(CellUtil.cloneRow(observed), key)) {
          throw new IllegalStateException("HBase result contains a cell from another row");
        }
        KeyValue cell = new KeyValue(observed);
        byte[] canonical = canonicalCell(cell);
        encodedBytes = nextBytes;
        cellSet.add(canonical);
        cells.add(cell);
      }
    }

    private Row finish() {
      return new Row(key, cells, encodedBytes, cellSet.finish(new byte[] {'R'}));
    }
  }

  private static final class MultisetAccumulator {
    private final byte[] sum = new byte[32];
    private final byte[] xor = new byte[32];
    private long count;

    private void add(byte[] value) {
      byte[] hash = sha256(value).bytes();
      int carry = 0;
      for (int index = sum.length - 1; index >= 0; index--) {
        int next = Byte.toUnsignedInt(sum[index]) + Byte.toUnsignedInt(hash[index]) + carry;
        sum[index] = (byte) next;
        carry = next >>> Byte.SIZE;
        xor[index] ^= hash[index];
      }
      count = Math.addExact(count, 1);
    }

    private ByteKey finish(byte[] domain) {
      try {
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
          writeBytes(output, domain);
          output.writeLong(count);
          writeBytes(output, sum);
          writeBytes(output, xor);
        }
        return sha256(bytes.toByteArray());
      } catch (IOException impossible) {
        throw new IllegalStateException("cannot encode a raw HBase cell-set digest", impossible);
      }
    }
  }
}
