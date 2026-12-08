package io.etcdhbase.hbase.backup;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.ConnectionFactory;

/** Owns an isolated MiniDFS and HBase server JVM for ExportSnapshot integration tests. */
public final class TemporaryExportHBaseClusterProcess implements AutoCloseable {
  private static final long START_TIMEOUT_SECONDS = 240;
  private static final long CLIENT_TIMEOUT_SECONDS = 60;
  private static final long STOP_TIMEOUT_SECONDS = 30;
  private static final String READY_PREFIX = "J57_EXPORT_MINIDFS_READY\t";
  private static final String SERVER_MAIN_CLASS =
      "io.etcdhbase.hbase.backup.ExportMiniDfsHBaseClusterMain";

  private final Process process;
  private final Path directory;
  private final Path configurationFile;
  private final Path logFile;
  private boolean closed;

  private TemporaryExportHBaseClusterProcess(
      Process process, Path directory, Path configurationFile, Path logFile) {
    this.process = process;
    this.directory = directory;
    this.configurationFile = configurationFile;
    this.logFile = logFile;
  }

  public static TemporaryExportHBaseClusterProcess start(String authorizationSuperuser)
      throws Exception {
    validateSuperuser(authorizationSuperuser);
    Path target = Path.of("target");
    Files.createDirectories(target);
    Path directory = Files.createTempDirectory(target, "j57-export-minidfs-");
    Path configurationFile = directory.resolve("hbase-site.xml");
    Path readinessFile = directory.resolve("ready.txt");
    Path failureFile = directory.resolve("startup-failure.txt");
    Path logFile = directory.resolve("server.log");

    Process process = new ProcessBuilder(
        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-cp", isolatedServerClasspath(),
        SERVER_MAIN_CLASS,
        configurationFile.toString(), readinessFile.toString(), failureFile.toString(),
        authorizationSuperuser)
        .redirectErrorStream(true)
        .redirectOutput(logFile.toFile())
        .start();

    try {
      awaitReadiness(process, readinessFile, failureFile, logFile);
      TemporaryExportHBaseClusterProcess cluster =
          new TemporaryExportHBaseClusterProcess(process, directory, configurationFile, logFile);
      cluster.awaitClientReadiness();
      return cluster;
    } catch (Exception | Error startupFailure) {
      process.destroyForcibly();
      try {
        process.waitFor(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      } catch (InterruptedException interrupted) {
        startupFailure.addSuppressed(interrupted);
        Thread.currentThread().interrupt();
      }
      if (startupFailure instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      try {
        deleteRecursively(directory);
      } catch (IOException cleanupFailure) {
        startupFailure.addSuppressed(cleanupFailure);
      }
      throw startupFailure;
    }
  }

  public Configuration clientConfiguration() throws IOException {
    if (closed) throw new IllegalStateException("temporary HBase cluster is closed");
    Configuration configuration = HBaseConfiguration.create();
    configuration.addResource(new org.apache.hadoop.fs.Path(configurationFile.toUri()));
    configuration.reloadConfiguration();
    return configuration;
  }

  @Override
  public void close() throws IOException {
    if (closed) return;
    closed = true;
    IOException failure = null;
    if (!process.isAlive()) {
      failure = new IOException("temporary MiniDFS/HBase process exited before shutdown; log: "
          + logFile);
    }
    if (process.isAlive()) {
      try (OutputStream input = process.getOutputStream()) {
        input.write("STOP\n".getBytes(StandardCharsets.US_ASCII));
        input.flush();
      } catch (IOException stopFailure) {
        failure = stopFailure;
      }
      try {
        if (!process.waitFor(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
          process.destroyForcibly();
          if (!process.waitFor(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new IOException("temporary MiniDFS/HBase process could not be stopped");
          }
        } else if (process.exitValue() != 0 && failure == null) {
          failure = new IOException("temporary MiniDFS/HBase process exited with status "
              + process.exitValue() + "; log: " + logFile);
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        IOException interruptedFailure =
            new IOException("interrupted while stopping test cluster", interrupted);
        if (failure != null) interruptedFailure.addSuppressed(failure);
        failure = interruptedFailure;
      }
    }
    try {
      deleteRecursively(directory);
    } catch (IOException cleanupFailure) {
      if (failure == null) failure = cleanupFailure;
      else failure.addSuppressed(cleanupFailure);
    }
    if (failure != null) throw failure;
  }

  private void awaitClientReadiness() throws Exception {
    Configuration configuration = clientConfiguration();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CLIENT_TIMEOUT_SECONDS);
    IOException lastFailure = null;
    while (System.nanoTime() < deadline) {
      if (!process.isAlive()) {
        throw new IOException("temporary MiniDFS/HBase process exited before client readiness; log: "
            + logFile);
      }
      try (var connection = ConnectionFactory.createConnection(configuration);
           var admin = connection.getAdmin()) {
        admin.listTableNames();
        return;
      } catch (IOException notReady) {
        lastFailure = notReady;
        Thread.sleep(200);
      }
    }
    throw new IOException("temporary MiniDFS/HBase server did not become client-ready; log: "
        + logFile, lastFailure);
  }

  private static void awaitReadiness(
      Process process, Path readinessFile, Path failureFile, Path logFile)
      throws IOException, InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(START_TIMEOUT_SECONDS);
    while (System.nanoTime() < deadline) {
      if (Files.isRegularFile(readinessFile)) {
        String readiness = Files.readString(readinessFile, StandardCharsets.UTF_8).strip();
        if (!readiness.startsWith(READY_PREFIX)) {
          throw new IOException("temporary MiniDFS/HBase process returned invalid readiness; log: "
              + logFile);
        }
        return;
      }
      if (Files.isRegularFile(failureFile)) {
        throw new IOException("temporary MiniDFS/HBase startup failed: "
            + Files.readString(failureFile, StandardCharsets.UTF_8) + "; log: " + logFile);
      }
      if (!process.isAlive()) {
        throw new IOException("temporary MiniDFS/HBase process exited before readiness with status "
            + process.exitValue() + "; log: " + logFile);
      }
      Thread.sleep(100);
    }
    throw new IOException("timed out starting temporary MiniDFS/HBase server; log: " + logFile);
  }

  private static String isolatedServerClasspath() throws IOException, URISyntaxException {
    String[] entries = System.getProperty("java.class.path", "")
        .split(java.io.File.pathSeparator);
    List<String> isolated = new ArrayList<>(entries.length + 1);
    for (String entry : entries) {
      Path path = Path.of(entry);
      String name = path.getFileName() == null ? "" : path.getFileName().toString();
      if (!name.startsWith("hbase-shaded-client-byo-hadoop-")
          && !name.startsWith("protobuf-java-")) {
        isolated.add(entry);
      }
    }
    Path testClasses =
        Path.of(TemporaryExportHBaseClusterProcess.class
            .getProtectionDomain().getCodeSource().getLocation().toURI());
    Path legacyProtobuf =
        testClasses.resolveSibling("server-libs").resolve("protobuf-java-server.jar");
    if (!Files.isRegularFile(legacyProtobuf)) {
      throw new IOException("isolated HBase server protobuf is missing; run the Maven test lifecycle");
    }
    isolated.add(legacyProtobuf.toAbsolutePath().toString());
    return String.join(java.io.File.pathSeparator, isolated);
  }

  private static void validateSuperuser(String username) {
    if (username == null || !username.matches("[A-Za-z0-9._@-]{1,128}")) {
      throw new IllegalArgumentException("invalid temporary cluster superuser name");
    }
  }

  private static void deleteRecursively(Path directory) throws IOException {
    if (!Files.exists(directory)) return;
    try (var paths = Files.walk(directory)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(path);
      }
    }
  }
}
