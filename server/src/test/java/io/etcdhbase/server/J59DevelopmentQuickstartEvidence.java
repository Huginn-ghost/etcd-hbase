package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Explicitly selected by the M5 profile, which supplies the locked etcdctl binary. */
@Timeout(300)
class J59DevelopmentQuickstartEvidence {
  @TempDir Path directory;

  @Test
  void developmentQuickstartInitializesAndServesPinnedEtcdctlPutAndGet() throws Exception {
    Path samples = Path.of("..").toAbsolutePath().normalize().resolve("config/examples/j59");
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      int hbasePort = cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1);
      Path initialization = quickstartConfig(samples, "development-initialize.json", hbasePort);
      Path runtime = quickstartConfig(samples, "development-server.json", hbasePort);
      String fingerprint = runQuickstartAdmin("plan", "--config", initialization.toString(),
          "--table-group", "local", "--pin-registry", "2:16:60000").lines()
          .filter(line -> line.startsWith("confirmation_fingerprint: "))
          .map(line -> line.substring("confirmation_fingerprint: ".length())).findFirst().orElseThrow();
      assertTrue(fingerprint.matches("sha256:[a-f0-9]{64}"));
      runQuickstartAdmin("apply", "--config", initialization.toString(), "--confirm-table-group", "local",
          "--confirm-plan", fingerprint, "--pin-registry", "2:16:60000");
      try (var runtimeInput = Files.newInputStream(runtime);
           var activationInput = Files.newInputStream(samples.resolve("development-activation.json"));
           var server = RuntimeServer.startM3(
               new io.etcdhbase.server.config.RuntimeConfigurationLoader().load(runtimeInput),
               new io.etcdhbase.server.config.M3RuntimeConfigurationLoader().load(activationInput))) {
        int port = server.boundListeners().getFirst().port();
        assertTrue(server.dataReady());
        assertEquals("OK", EtcdctlTestSupport.run(port, "put", "j59/hello", "local").strip());
        assertEquals(List.of("j59/hello", "local"),
            EtcdctlTestSupport.run(port, "get", "j59/hello").lines().toList());
      }
    }
  }

  private Path quickstartConfig(Path samples, String name, int hbasePort) throws Exception {
    var config = (ObjectNode) new ObjectMapper().readTree(Files.readString(samples.resolve(name)));
    ((ObjectNode) config.withArray("hbase_profiles").get(0)).put("client_port", hbasePort);
    if (config.has("listeners")) {
      ((ObjectNode) config.withArray("listeners").get(0)).put("port", 0);
    }
    return Files.writeString(directory.resolve(name), config.toString());
  }

  private String runQuickstartAdmin(String... arguments) throws Exception {
    var command = new java.util.ArrayList<>(List.of(
        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-cp", System.getProperty("java.class.path"),
        io.etcdhbase.admin.M3InitializeTablesCommand.class.getName(), "init"));
    command.addAll(List.of(arguments));
    Path log = directory.resolve("quickstart-" + arguments[0] + ".log");
    Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    try {
      assertTrue(process.waitFor(90, TimeUnit.SECONDS), "development initialization timed out");
      String output = Files.readString(log);
      assertEquals(0, process.exitValue(), output);
      return output;
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
        assertTrue(process.waitFor(10, TimeUnit.SECONDS), "initialization process did not exit");
      }
    }
  }
}
