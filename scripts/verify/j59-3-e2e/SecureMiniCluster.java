import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.EnumSet;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testing.TestingHBaseCluster;
import org.apache.hadoop.hbase.testing.TestingHBaseClusterOption;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.UserGroupInformation;

/** Disposable Kerberos HBase fixture. All credentials are generated for this process run. */
public final class SecureMiniCluster {
  private static final int REGION_SERVER_COUNT = 1;
  private static final long REGION_SERVER_READY_TIMEOUT_SECONDS = 60;
  private static final long REGION_SERVER_READY_POLL_MILLIS = 250;
  private static final EnumSet<PosixFilePermission> PRIVATE_FILE = EnumSet.of(
      PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);

  private SecureMiniCluster() {}

  public static void main(String[] arguments) throws Exception {
    if (arguments.length != 2) throw new IllegalArgumentException("expected fixture root and ready file");
    Path root = Path.of(arguments[0]).toAbsolutePath().normalize();
    Path ready = Path.of(arguments[1]).toAbsolutePath().normalize();
    Files.createDirectories(root);
    Path security = Files.createDirectory(root.resolve("security"));
    Path hbaseSite = root.resolve("hbase-site.xml");
    Path serviceKeytab = security.resolve("hbase.keytab");
    Path adminKeytab = security.resolve("admin.keytab");
    Path authControlKeytab = security.resolve("auth-control.keytab");
    Path backgroundKeytab = security.resolve("background.keytab");
    String servicePassword = randomPassword();
    String userPassword = randomPassword();
    String suffix = randomSuffix();
    String adminPrincipalName = "operator-" + suffix;
    String servicePrincipalName = "bootstrap-" + suffix;
    String userPrincipalName = "client-" + suffix;
    String authControlPrincipalName = "control-" + suffix;
    String backgroundPrincipalName = "background-" + suffix;
    MiniKdc kdc = null;
    TestingHBaseCluster cluster = null;
    try {
      Configuration configuration = localHBaseConfiguration();
      kdc = startKdc(security);
      String realm = kdc.getRealm();
      kdc.createPrincipal(serviceKeytab.toFile(), "hbase/localhost");
      kdc.createPrincipal(adminKeytab.toFile(), adminPrincipalName);
      kdc.createPrincipal(authControlKeytab.toFile(), authControlPrincipalName);
      kdc.createPrincipal(backgroundKeytab.toFile(), backgroundPrincipalName);
      kdc.createPrincipal(servicePrincipalName, servicePassword);
      kdc.createPrincipal(userPrincipalName, userPassword);
      configureKerberos(configuration, realm, serviceKeytab, adminPrincipalName);
      UserGroupInformation.setConfiguration(configuration);
      UserGroupInformation.loginUserFromKeytab("hbase/localhost@" + realm, serviceKeytab.toString());

      var option = TestingHBaseClusterOption.builder()
          .conf(configuration)
          .numMasters(1)
          .numRegionServers(REGION_SERVER_COUNT)
          .numDataNodes(0)
          .numZkServers(1)
          .useExternalDfs("file:///")
          .createRootDir(true)
          .createWALDir(true)
          .build();
      cluster = TestingHBaseCluster.create(option);
      cluster.start();
      try (var output = Files.newOutputStream(hbaseSite)) {
        cluster.getConf().writeXml(output);
      }
      String hbaseClusterId = hbaseClusterId(cluster.getConf(), realm, adminKeytab,
          adminPrincipalName);
      writeReadyRecord(ready, root, hbaseSite, adminKeytab, authControlKeytab,
          backgroundKeytab, kdc, realm,
          adminPrincipalName, servicePrincipalName, userPrincipalName,
          authControlPrincipalName, backgroundPrincipalName, servicePassword, userPassword,
          hbaseClusterId, cluster.getConf());
      awaitStopCommand();
    } finally {
      if (cluster != null) cluster.stop();
      if (kdc != null) kdc.stop();
      servicePassword = "";
      userPassword = "";
      deleteTree(root);
    }
  }

  private static MiniKdc startKdc(Path security) throws Exception {
    var properties = MiniKdc.createConf();
    properties.setProperty(MiniKdc.TRANSPORT, "TCP");
    properties.setProperty(MiniKdc.KDC_BIND_ADDRESS, "127.0.0.1");
    MiniKdc kdc = new MiniKdc(properties, security.resolve("kdc").toFile());
    kdc.start();
    System.setProperty("java.security.krb5.conf", kdc.getKrb5conf().getAbsolutePath());
    return kdc;
  }

  private static Configuration localHBaseConfiguration() {
    Configuration configuration = HBaseConfiguration.create();
    configuration.setInt("hbase.master.info.port", -1);
    configuration.setInt("hbase.regionserver.info.port", -1);
    configuration.set("hbase.zookeeper.quorum", "127.0.0.1");
    configuration.set("hbase.zookeeper.property.clientPortAddress", "127.0.0.1");
    configuration.set("hbase.master.hostname", "127.0.0.1");
    configuration.set("hbase.master.ipc.address", "127.0.0.1");
    configuration.set("hbase.regionserver.hostname", "127.0.0.1");
    configuration.set("hbase.regionserver.ipc.address", "127.0.0.1");
    configuration.set("hbase.client.registry.impl", "org.apache.hadoop.hbase.client.ZKConnectionRegistry");
    return configuration;
  }

  private static void configureKerberos(Configuration configuration, String realm,
      Path serviceKeytab, String adminPrincipal) {
    String servicePrincipal = "hbase/localhost@" + realm;
    configuration.set("hbase.security.authentication", "kerberos");
    configuration.set("hadoop.security.authentication", "kerberos");
    configuration.setBoolean("hbase.security.authorization", true);
    configuration.set("hbase.superuser", "hbase," + adminPrincipal);
    configuration.set("hbase.master.kerberos.principal", servicePrincipal);
    configuration.set("hbase.regionserver.kerberos.principal", servicePrincipal);
    configuration.set("hbase.master.keytab.file", serviceKeytab.toString());
    configuration.set("hbase.regionserver.keytab.file", serviceKeytab.toString());
    configuration.set("hbase.rpc.protection", "authentication");
    configuration.setBoolean("hbase.ipc.client.fallback-to-simple-auth-allowed", false);
    configuration.set("hbase.coprocessor.master.classes",
        "org.apache.hadoop.hbase.security.access.AccessController");
    configuration.set("hbase.coprocessor.regionserver.classes",
        "org.apache.hadoop.hbase.security.access.AccessController");
    configuration.setStrings("hbase.coprocessor.region.classes",
        "org.apache.hadoop.hbase.security.access.AccessController",
        "org.apache.hadoop.hbase.security.token.TokenProvider");
    configuration.setInt("hfile.format.version", 3);
  }

  private static void writeReadyRecord(Path ready, Path root, Path hbaseSite, Path adminKeytab,
      Path authControlKeytab, Path backgroundKeytab, MiniKdc kdc, String realm,
      String adminPrincipalName, String servicePrincipalName, String userPrincipalName,
      String authControlPrincipalName, String backgroundPrincipalName,
      String servicePassword, String userPassword, String hbaseClusterId,
      Configuration configuration) throws Exception {
    var record = new Properties();
    record.setProperty("root", root.toString());
    record.setProperty("hbase_site", hbaseSite.toString());
    record.setProperty("realm", realm);
    record.setProperty("hbase_quorum", configuration.get("hbase.zookeeper.quorum"));
    record.setProperty("hbase_client_port",
        Integer.toString(configuration.getInt("hbase.zookeeper.property.clientPort", -1)));
    record.setProperty("hbase_cluster_id", hbaseClusterId);
    record.setProperty("admin_principal", adminPrincipalName + "@" + realm);
    record.setProperty("admin_keytab", adminKeytab.toString());
    record.setProperty("auth_control_principal", authControlPrincipalName + "@" + realm);
    record.setProperty("auth_control_keytab", authControlKeytab.toString());
    record.setProperty("background_principal", backgroundPrincipalName + "@" + realm);
    record.setProperty("background_keytab", backgroundKeytab.toString());
    record.setProperty("krb5_conf", kdc.getKrb5conf().getAbsolutePath());
    record.setProperty("service_principal", servicePrincipalName + "@" + realm);
    record.setProperty("service_password", servicePassword);
    record.setProperty("user_principal", userPrincipalName + "@" + realm);
    record.setProperty("user_password", userPassword);
    Path pending = Files.createTempFile(ready.getParent(), "ready-", ".pending",
        PosixFilePermissions.asFileAttribute(PRIVATE_FILE));
    try {
      try (var output = Files.newOutputStream(pending)) {
        record.store(output, null);
      }
      Files.move(pending, ready, StandardCopyOption.ATOMIC_MOVE);
    } finally {
      Files.deleteIfExists(pending);
    }
    System.out.println("J59.3 temporary secure MiniCluster is ready");
  }

  private static String hbaseClusterId(Configuration configuration, String realm, Path adminKeytab,
      String adminPrincipalName) throws Exception {
    var admin = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        adminPrincipalName + "@" + realm, adminKeytab.toString());
    try (var connection = ConnectionFactory.createConnection(configuration, User.create(admin));
         var hbaseAdmin = connection.getAdmin()) {
      awaitRegionServer(hbaseAdmin);
      return hbaseAdmin.getClusterMetrics().getClusterId();
    }
  }

  private static void awaitRegionServer(Admin admin) throws Exception {
    long deadline = System.nanoTime()
        + TimeUnit.SECONDS.toNanos(REGION_SERVER_READY_TIMEOUT_SECONDS);
    while (System.nanoTime() < deadline) {
      if (admin.getRegionServers().size() >= REGION_SERVER_COUNT) return;
      try {
        Thread.sleep(REGION_SERVER_READY_POLL_MILLIS);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw interrupted;
      }
    }
    throw new IllegalStateException("secure HBase fixture has no live region server");
  }

  private static String randomPassword() {
    byte[] value = new byte[36];
    new SecureRandom().nextBytes(value);
    String password = Base64.getUrlEncoder().withoutPadding().encodeToString(value);
    java.util.Arrays.fill(value, (byte) 0);
    return password;
  }

  private static String randomSuffix() {
    byte[] value = new byte[12];
    new SecureRandom().nextBytes(value);
    String suffix = java.util.HexFormat.of().formatHex(value);
    java.util.Arrays.fill(value, (byte) 0);
    return suffix;
  }

  private static void awaitStopCommand() throws Exception {
    var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.US_ASCII));
    if (!"STOP".equals(input.readLine())) {
      throw new IllegalStateException("fixture control channel closed unexpectedly");
    }
  }

  private static void deleteTree(Path root) throws Exception {
    if (!Files.exists(root)) return;
    try (var paths = Files.walk(root)) {
      for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(path);
      }
    }
  }
}
