package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Narrow bridge for verified logical table artifacts consumed by the J53 restore importer. */
public final class SnapshotRecordArtifactRestorer {
  private SnapshotRecordArtifactRestorer() {}

  public record Cell(byte[] family, byte[] qualifier, long timestamp, byte type,
      byte[] value, byte[] tags) {}

  @FunctionalInterface
  public interface RowConsumer {
    void accept(byte[] row, List<Cell> cells) throws IOException;
  }

  /** Validates table/domain correspondence and reads the original logical cluster ID row. */
  public static long verifiedSourceClusterId(BackupManifest manifest,
      Map<String, Path> artifactPaths, SystemTableBinding binding) throws IOException {
    return SnapshotRecordArtifactWriter.verifiedSourceClusterId(manifest, artifactPaths, binding);
  }

  /** Streams a semantically checked table artifact and verifies its digest during the read. */
  public static void streamTable(BackupManifest manifest, TableSnapshotProof table, Path path,
      SystemTableBinding binding, RowConsumer consumer) throws IOException {
    SnapshotRecordArtifactWriter.readTableArtifact(manifest, table, path, binding,
        (row, cells) -> consumer.accept(row, cells.stream().map(cell -> new Cell(
            cell.family(), cell.qualifier(), cell.timestamp(), cell.type(), cell.value(),
            cell.tags())).toList()));
  }
}
