package io.etcdhbase.hbase.backup;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.testing.TestingHBaseCluster;
import org.apache.hadoop.hbase.testing.TestingHBaseClusterOption;
import org.apache.hadoop.hbase.util.VersionInfo;

/** Isolated server JVM for the real ExportSnapshot MiniDFS integration test. */
public final class ExportMiniDfsHBaseClusterMain {
  private static final String ACCESS_CONTROLLER =
      "org.apache.hadoop.hbase.security.access.AccessController";
  private static final String TOKEN_PROVIDER =
      "org.apache.hadoop.hbase.security.token.TokenProvider";

  private ExportMiniDfsHBaseClusterMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 4) {
      throw new IllegalArgumentException("expected configuration, readiness, failure, and superuser");
    }
    Path configurationFile = Path.of(args[0]);
    Path readinessFile = Path.of(args[1]);
    Path failureFile = Path.of(args[2]);
    String superuser = validateSuperuser(args[3]);
    Configuration configuration = HBaseConfiguration.create();
    configureAuthorization(configuration, superuser);

    TestingHBaseCluster cluster = TestingHBaseCluster.create(
        TestingHBaseClusterOption.builder()
            .conf(configuration)
            .numMasters(1)
            .numRegionServers(1)
            .numDataNodes(1)
            .numZkServers(1)
            .createRootDir(true)
            .createWALDir(true)
            .build());
    boolean ready = false;
    try {
      cluster.start();
      try (var output = Files.newOutputStream(configurationFile)) {
        cluster.getConf().writeXml(output);
      }
      publish(readinessFile,
          "J57_EXPORT_MINIDFS_READY\t" + VersionInfo.getVersion()
              + "\t" + Runtime.version());
      ready = true;
      try (BufferedReader input = new BufferedReader(
          new InputStreamReader(System.in, StandardCharsets.US_ASCII))) {
        String command = input.readLine();
        if (!"STOP".equals(command)) {
          throw new IllegalStateException("temporary HBase cluster control channel closed");
        }
      }
    } catch (Exception | Error failure) {
      if (!ready) {
        try {
          Files.writeString(failureFile,
              failure.getClass().getName() + ": " + failure.getMessage(),
              StandardCharsets.UTF_8);
        } catch (IOException markerFailure) {
          failure.addSuppressed(markerFailure);
        }
      }
      throw failure;
    } finally {
      if (cluster.isClusterRunning()) cluster.stop();
    }
  }

  private static void configureAuthorization(Configuration configuration, String superuser) {
    configuration.setInt("hbase.master.info.port", -1);
    configuration.setInt("hbase.regionserver.info.port", -1);
    configuration.set("hbase.security.authentication", "simple");
    configuration.setBoolean("hbase.security.authorization", true);
    configuration.set("hadoop.security.authentication", "simple");
    configuration.set("hbase.zookeeper.quorum", "127.0.0.1");
    configuration.set("hbase.zookeeper.property.clientPortAddress", "127.0.0.1");
    configuration.set("hbase.master.hostname", "127.0.0.1");
    configuration.set("hbase.master.ipc.address", "127.0.0.1");
    configuration.set("hbase.regionserver.hostname", "127.0.0.1");
    configuration.set("hbase.regionserver.ipc.address", "127.0.0.1");
    configuration.set("hbase.client.registry.impl",
        "org.apache.hadoop.hbase.client.ZKConnectionRegistry");
    configuration.set("hbase.superuser", superuser);
    configuration.set("hbase.coprocessor.master.classes", ACCESS_CONTROLLER);
    configuration.set("hbase.coprocessor.regionserver.classes", ACCESS_CONTROLLER);
    configuration.setStrings("hbase.coprocessor.region.classes", ACCESS_CONTROLLER, TOKEN_PROVIDER);
    configuration.setInt("hfile.format.version", 3);
  }

  private static String validateSuperuser(String username) {
    if (username == null || !username.matches("[A-Za-z0-9._@-]{1,128}")) {
      throw new IllegalArgumentException("invalid temporary cluster superuser name");
    }
    return username;
  }

  private static void publish(Path target, String content) throws IOException {
    Path pending = Files.createTempFile(target.getParent(), "cluster-ready-", ".pending");
    try {
      Files.writeString(pending, content, StandardCharsets.UTF_8);
      Files.move(pending, target, StandardCopyOption.ATOMIC_MOVE);
    } finally {
      Files.deleteIfExists(pending);
    }
  }
}
