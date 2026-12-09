package io.etcdhbase.admin;

import io.etcdhbase.admin.BackupRestoreImporter.RestoreResult;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.admin.config.StrictConfigurationJson;
import io.etcdhbase.hbase.error.HBaseFailures;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ConnectionFactory;

/** Restores or read-only verifies one J57 isolated import using a configured HBase identity. */
public final class BackupRestoreImportCommand {
  private BackupRestoreImportCommand() {}

  public static void main(String[] args) {
    int result = run(args, System.out, System.err);
    if (result != 0) System.exit(result);
  }

  static int run(String[] args, PrintStream output, PrintStream error) {
    Options options;
    try {
      options = parse(args);
    } catch (IllegalArgumentException invalid) {
      error.println("backup restore-import: invalid or incomplete options");
      return 2;
    }
    try {
      InitializationConfiguration initialization;
      try (var input = Files.newInputStream(options.initialization())) {
        initialization = new InitializationConfigurationLoader().load(input);
      }
      BootstrapOperatorConfiguration operator;
      try (var input = Files.newInputStream(options.operator())) {
        operator = new StrictConfigurationJson().bind(
            new StrictConfigurationJson().read(input), BootstrapOperatorConfiguration.class);
      }
      M3TableGroupPlan sourcePlan = M3TableGroupPlan.from(TableGroupPlanFactory.create(
          initialization, options.tableGroup(), options.historyLayout()));
      operator.validateFor(sourcePlan, initialization);
      BackupSnapshotExportConnections.withManagementIdentity(initialization, operator, sourcePlan,
          (connection, user, configuration) -> {
            var future = ConnectionFactory.createAsyncConnection(configuration, user);
            try (var async = future.get(120, TimeUnit.SECONDS)) {
              RestoreResult restored = options.action().equals("verify")
                  ? BackupRestoreImporter.verify(connection, async, initialization,
                      sourcePlan.source().tableGroupId(), sourcePlan.source().historyLayout(),
                      options.targetSaltProfile(), operator.authControl().trustDomain(),
                      options.backupDirectory(), options.restoreOperationId(),
                      HBaseOperationAwaiter.OPERATION_TIMEOUT)
                  : BackupRestoreImporter.restore(connection, async, initialization,
                      sourcePlan.source().tableGroupId(), sourcePlan.source().historyLayout(),
                      options.targetSaltProfile(), operator.authControl().trustDomain(),
                      options.backupDirectory(), options.restoreOperationId(),
                      HBaseOperationAwaiter.OPERATION_TIMEOUT);
              output.println(options.action() + "_state: TARGET_VERIFIED");
              output.println("restore_operation_id: " + restored.operationId());
              output.println("target_generation: " + restored.targetGeneration());
              output.println("target_cluster_id: " + restored.targetClusterId());
              output.println("selected_layout: " + restored.selectedLayout());
              output.println("target_table_count: " + restored.targetTables().size());
              output.println("target_tables: " + restored.targetTables().stream()
                  .map(TableName::getNameAsString)
                  .collect(java.util.stream.Collectors.joining(",")));
              output.println("restore_root_sha256: " + restored.restoreRoot().digest());
              return null;
            }
          });
      return 0;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      error.println("backup restore-import: interrupted; outcome may be unknown; resume or verify the same restore operation after inspection");
      return 4;
    } catch (Exception failure) {
      var classified = HBaseFailures.classify(failure);
      error.println("backup restore-import: " + classified.category() + ": "
          + classified.safeMessage() + "; outcome may be unknown; use the same restore operation ID to resume or verify");
      return 4;
    }
  }

  static Options parse(String[] args) {
    Objects.requireNonNull(args, "args");
    if (args.length == 0 || !Set.of("restore", "verify").contains(args[0])) {
      throw new IllegalArgumentException("restore or verify action is required");
    }
    Map<String, String> values = new HashMap<>();
    Set<String> known = Set.of("--initialization", "--operator", "--table-group",
        "--history-layout", "--target-salt-profile", "--backup-directory",
        "--restore-operation-id");
    for (int index = 1; index < args.length; index += 2) {
      String key = args[index];
      if (!known.contains(key) || index + 1 >= args.length
          || args[index + 1].isBlank() || values.putIfAbsent(key, args[index + 1]) != null) {
        throw new IllegalArgumentException("restore options are invalid");
      }
    }
    if (!values.keySet().equals(known)) throw new IllegalArgumentException("restore options are incomplete");
    try {
      Path initialization = absolutePath(values.get("--initialization"));
      Path operator = absolutePath(values.get("--operator"));
      Path backup = absolutePath(values.get("--backup-directory"));
      String group = identifier(values.get("--table-group"));
      String salt = identifier(values.get("--target-salt-profile"));
      HistoryLayout layout = HistoryLayout.valueOf(values.get("--history-layout"));
      if (layout == HistoryLayout.UNDECIDED) throw new IllegalArgumentException("restore layout must be selected");
      UUID operation = UUID.fromString(values.get("--restore-operation-id"));
      return new Options(args[0], initialization, operator, group, layout, salt, backup, operation);
    } catch (RuntimeException invalid) {
      throw new IllegalArgumentException("restore options are invalid", invalid);
    }
  }

  private static Path absolutePath(String value) {
    Path path = Path.of(value);
    if (!path.isAbsolute()) throw new IllegalArgumentException("path must be absolute");
    return path.normalize();
  }

  private static String identifier(String value) {
    if (!value.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalArgumentException("identifier is invalid");
    }
    return value;
  }

  record Options(String action, Path initialization, Path operator, String tableGroup,
      HistoryLayout historyLayout, String targetSaltProfile, Path backupDirectory,
      UUID restoreOperationId) {}
}
