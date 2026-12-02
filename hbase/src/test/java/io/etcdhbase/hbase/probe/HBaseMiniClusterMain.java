package io.etcdhbase.hbase.probe;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.testing.TestingHBaseCluster;
import org.apache.hadoop.hbase.testing.TestingHBaseClusterOption;
import org.apache.hadoop.hbase.util.VersionInfo;

/** Disposable SIMPLE or Kerberos HBase server, isolated from the application's client runtime. */
public final class HBaseMiniClusterMain {
  private static final String ACCESS_CONTROLLER =
      "org.apache.hadoop.hbase.security.access.AccessController";
  private static final String AUTHORIZATION_SUPERUSER_PREFIX = "authorization-superuser=";

  private HBaseMiniClusterMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length < 3 || args.length > 8) {
      throw new IllegalArgumentException(
          "expected configuration, readiness, failure files, optional simple/kerberos profile"
              + ", region-server count, quota-enabled flag, and SIMPLE authorization options");
    }
    String securityProfile = args.length >= 4 ? args[3] : "simple";
    if (!securityProfile.equals("kerberos") && !securityProfile.equals("simple")) {
      throw new IllegalArgumentException("unknown temporary HBase security profile");
    }
    int regionServers = validateRegionServerCount(args.length >= 5 ? Integer.parseInt(args[4]) : 1);
    boolean spaceQuotasEnabled = false;
    boolean authorizationEnabled = false;
    String authorizationSuperuser = null;
    for (int index = 5; index < args.length; index++) {
      String option = args[index];
      if (option.equals("quota-enabled")) {
        if (spaceQuotasEnabled) {
          throw new IllegalArgumentException("duplicate temporary HBase quota profile");
        }
        spaceQuotasEnabled = true;
      } else if (option.equals("authorization-enabled")) {
        if (authorizationEnabled) {
          throw new IllegalArgumentException("duplicate SIMPLE authorization profile");
        }
        authorizationEnabled = true;
      } else if (option.startsWith(AUTHORIZATION_SUPERUSER_PREFIX)) {
        if (authorizationSuperuser != null) {
          throw new IllegalArgumentException("duplicate SIMPLE authorization superuser");
        }
        authorizationSuperuser = validateAuthorizationSuperuser(
            option.substring(AUTHORIZATION_SUPERUSER_PREFIX.length()));
      } else {
        throw new IllegalArgumentException("unknown temporary HBase profile option");
      }
    }
    if (authorizationEnabled != (authorizationSuperuser != null)) {
      throw new IllegalArgumentException("SIMPLE authorization requires exactly one superuser");
    }
    if (authorizationEnabled && !securityProfile.equals("simple")) {
      throw new IllegalArgumentException("SIMPLE authorization cannot use the Kerberos profile");
    }

    Configuration configuration = HBaseConfiguration.create();
    configuration.setInt("hbase.master.info.port", -1);
    configuration.setInt("hbase.regionserver.info.port", -1);
    configuration.set("hbase.security.authentication", "simple");
    configuration.setBoolean("hbase.security.authorization", false);
    configuration.set("hadoop.security.authentication", "simple");
    configuration.set("hbase.zookeeper.quorum", "127.0.0.1");
    configuration.set("hbase.zookeeper.property.clientPortAddress", "127.0.0.1");
    configuration.set("hbase.master.hostname", "127.0.0.1");
    configuration.set("hbase.master.ipc.address", "127.0.0.1");
    configuration.set("hbase.regionserver.hostname", "127.0.0.1");
    configuration.set("hbase.regionserver.ipc.address", "127.0.0.1");
    configuration.set(
        "hbase.client.registry.impl", "org.apache.hadoop.hbase.client.ZKConnectionRegistry");
    if (spaceQuotasEnabled) enableSpaceQuotaTestSupport(configuration);
    if (authorizationEnabled) enableSimpleAuthorization(configuration, authorizationSuperuser);
    TemporaryKerberosSecurity security = null;
    if (securityProfile.equals("kerberos")) {
      security =
          TemporaryKerberosSecurity.start(
              configuration, Path.of(args[0]).toAbsolutePath().getParent().resolve("security"));
    }
    TestingHBaseClusterOption option =
        TestingHBaseClusterOption.builder()
            .conf(configuration)
            .numMasters(1)
            .numRegionServers(regionServers)
            .numDataNodes(0)
            .numZkServers(1)
            .useExternalDfs("file:///")
            .createRootDir(true)
            .createWALDir(true)
            .build();

    TestingHBaseCluster cluster = TestingHBaseCluster.create(option);
    System.err.println("m0-hbase-cluster phase=starting");
    System.err.flush();
    Path configurationFile = Path.of(args[0]);
    Path readinessFile = Path.of(args[1]);
    Path failureFile = Path.of(args[2]);
    try {
      cluster.start();
      System.err.println("m0-hbase-cluster phase=started");
      System.err.flush();
      try (var output = Files.newOutputStream(configurationFile)) {
        cluster.getConf().writeXml(output);
      }
      String readinessRecord =
          String.join(
              "\t",
              "M0_HBASE_CLUSTER_READY",
              configurationFile.toString(),
              VersionInfo.getVersion(),
              Runtime.version().toString());
      publishReadiness(readinessFile, readinessRecord);
      System.out.println(readinessRecord);
      System.out.flush();
      System.err.println("m0-hbase-cluster phase=ready");
      System.err.flush();
    } catch (Exception | Error startupFailure) {
      try {
        Files.writeString(
            failureFile,
            startupFailure.getClass().getName() + ": " + startupFailure.getMessage(),
            StandardCharsets.UTF_8);
      } catch (java.io.IOException markerFailure) {
        startupFailure.addSuppressed(markerFailure);
      }
      throw startupFailure;
    }

    try (var input =
        new java.io.BufferedReader(
            new java.io.InputStreamReader(System.in, StandardCharsets.US_ASCII))) {
      String command;
      while ((command = input.readLine()) != null && !"STOP".equals(command)) {
        respondToControl(cluster, readinessFile, command);
      }
      if (command == null) throw new IllegalStateException("fixture control channel ended before stop");
    } finally {
      try {
        cluster.stop();
      } finally {
        if (security != null) {
          security.close();
        }
      }
    }
  }

  private static void respondToControl(TestingHBaseCluster cluster, Path readinessFile, String command)
      throws Exception {
    if (command.matches("SCANNERS [a-f0-9]{32}")) {
      int scanners = 0;
      for (var address : cluster.getRegionServerAddresses()) {
        var online = cluster.getOnlineRegionsInterface(address).orElseThrow();
        if (!(online instanceof HRegionServer server)) throw new IllegalStateException("fixture scanner counters are unavailable");
        scanners += server.getRSRpcServices().getScannersCount();
      }
      publishControl(readinessFile.resolveSibling("scanner-count.txt"), command.substring(9) + "\t" + scanners);
    } else if (command.matches("STOREFILES [a-f0-9]{32} [A-Za-z0-9_-]{1,512} [a-f0-9]{2,510}")) {
      publishStoreFiles(cluster, readinessFile, command.split(" "));
    } else {
      throw new IllegalStateException("unknown fixture control command");
    }
  }

  private static void publishStoreFiles(TestingHBaseCluster cluster, Path readinessFile, String[] fields)
      throws Exception {
    var table = org.apache.hadoop.hbase.TableName.valueOf(java.util.Base64.getUrlDecoder().decode(fields[2]));
    byte[] family = java.util.HexFormat.of().parseHex(fields[3]);
    var result = new StringBuilder(fields[1]).append('\n');
    for (var address : cluster.getRegionServerAddresses()) {
      var online = cluster.getOnlineRegionsInterface(address).orElseThrow();
      if (!(online instanceof HRegionServer server)) throw new IllegalStateException("fixture stores are unavailable");
      for (var region : server.getRegions(table)) {
        var store = region.getStore(family);
        if (store == null) throw new IllegalStateException("fixture family is missing");
        for (var file : store.getStorefiles()) {
          String path = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
              file.getPath().toString().getBytes(StandardCharsets.UTF_8));
          result.append(path).append('\t').append(file.getFileInfo().getSize()).append('\n');
        }
      }
    }
    publishControl(readinessFile.resolveSibling("store-files.txt"), result.toString());
  }

  private static void publishControl(Path response, String content) throws java.io.IOException {
    Path pending = response.resolveSibling(response.getFileName() + ".pending");
    Files.writeString(pending, content, StandardCharsets.US_ASCII);
    Files.move(pending, response, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
  }

  static void publishReadiness(Path readinessFile, String record) throws java.io.IOException {
    Path pending = Files.createTempFile(readinessFile.getParent(), "readiness-", ".pending");
    try {
      Files.writeString(pending, record, StandardCharsets.UTF_8);
      Files.move(pending, readinessFile, StandardCopyOption.ATOMIC_MOVE);
    } finally {
      Files.deleteIfExists(pending);
    }
  }

  static int validateRegionServerCount(int count) {
    if (count < 1 || count > 4) {
      throw new IllegalArgumentException("temporary cluster requires 1..4 region servers");
    }
    return count;
  }

  private static void enableSpaceQuotaTestSupport(Configuration configuration) {
    // Match HBase 2.6.6's SpaceQuotaHelperForTests so quota policy and usage refresh promptly.
    configuration.setBoolean("hbase.quota.enabled", true);
    configuration.setInt("hbase.regionserver.quotas.fs.utilization.chore.delay", 1_000);
    configuration.setInt("hbase.regionserver.quotas.fs.utilization.chore.period", 1_000);
    configuration.setInt("hbase.master.quotas.observer.chore.delay", 1_000);
    configuration.setInt("hbase.master.quotas.observer.chore.period", 1_000);
    configuration.setInt("hbase.regionserver.quotas.policy.refresher.chore.delay", 1_000);
    configuration.setInt("hbase.regionserver.quotas.policy.refresher.chore.period", 1_000);
    configuration.setInt("hbase.master.quotas.snapshot.chore.delay", 1_000);
    configuration.setInt("hbase.master.quotas.snapshot.chore.period", 1_000);
    configuration.setInt("hbase.regionserver.quotas.region.size.reporting.chore.delay", 1_000);
    configuration.setInt("hbase.regionserver.quotas.region.size.reporting.chore.period", 1_000);
    configuration.setInt("hbase.hfile.compaction.discharger.interval", 5_000);
  }

  private static void enableSimpleAuthorization(Configuration configuration, String superuser) {
    configuration.setBoolean("hbase.security.authorization", true);
    configuration.set("hbase.superuser", superuser);
    configuration.set("hbase.coprocessor.master.classes", ACCESS_CONTROLLER);
    configuration.set("hbase.coprocessor.regionserver.classes", ACCESS_CONTROLLER);
    configuration.setStrings(
        "hbase.coprocessor.region.classes",
        ACCESS_CONTROLLER,
        "org.apache.hadoop.hbase.security.token.TokenProvider");
    configuration.setInt("hfile.format.version", 3);
  }

  private static String validateAuthorizationSuperuser(String superuser) {
    if (superuser.isBlank() || superuser.length() > 256 || superuser.indexOf(',') >= 0
        || superuser.codePoints().anyMatch(Character::isISOControl)) {
      throw new IllegalArgumentException("temporary HBase superuser is invalid");
    }
    return superuser;
  }
}
