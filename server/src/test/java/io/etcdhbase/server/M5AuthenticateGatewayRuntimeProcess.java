package io.etcdhbase.server;

import io.etcdhbase.server.config.M3RuntimeConfigurationLoader;
import io.etcdhbase.server.config.M3RuntimeConfiguration.ActivationProfile;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.security.UserGroupInformation;

/** Independent authenticated M3 runtime controlled by its integration-test parent. */
public final class M5AuthenticateGatewayRuntimeProcess {
  private M5AuthenticateGatewayRuntimeProcess() {}

  public static void main(String[] arguments) throws Exception {
    if (arguments.length < 4 || arguments.length > 6) {
      throw new IllegalArgumentException("expected runtime, activation, HBase site, Kerberos config, and optional test profile");
    }
    Set<String> options = new HashSet<>();
    for (int index = 4; index < arguments.length; index++) {
      if (!Set.of("PUBLIC_TEST", "HOLD_AUTH_READY").contains(arguments[index])
          || !options.add(arguments[index])) {
        throw new IllegalArgumentException("unknown or duplicate runtime test option");
      }
    }
    Path runtimeFile = Path.of(arguments[0]);
    Path activationFile = Path.of(arguments[1]);
    Path hbaseSiteFile = Path.of(arguments[2]);
    System.setProperty("java.security.krb5.conf", Path.of(arguments[3]).toString());

    var hbaseConfiguration = HBaseConfiguration.create();
    hbaseConfiguration.addResource(new org.apache.hadoop.fs.Path(hbaseSiteFile.toUri()));
    UserGroupInformation.setConfiguration(hbaseConfiguration);

    var runtimeLoader = new RuntimeConfigurationLoader();
    var activationLoader = options.contains("PUBLIC_TEST")
        ? new M3RuntimeConfigurationLoader(ActivationProfile.PUBLIC_TEST)
        : new M3RuntimeConfigurationLoader();
    io.etcdhbase.server.config.RuntimeConfiguration runtimeConfiguration;
    io.etcdhbase.server.config.M3RuntimeConfiguration activation;
    try (var input = Files.newInputStream(runtimeFile)) {
      runtimeConfiguration = runtimeLoader.load(input);
    }
    try (var input = Files.newInputStream(activationFile)) {
      activation = activationLoader.load(input);
    }
    var cacheRuntime = new java.util.concurrent.atomic.AtomicReference<
        io.etcdhbase.server.commit.M3TableGroupRuntime>();
    boolean cacheEvidence = "true".equals(System.getenv("J51_3_CACHE_EVIDENCE"));
    try (var control = new BufferedReader(
             new InputStreamReader(System.in, StandardCharsets.UTF_8));
         var server = options.contains("HOLD_AUTH_READY")
             ? RuntimeServer.startM3WithStartupObserver(runtimeConfiguration, activation,
                 (group, snapshot) -> pauseAfterAuthenticationReady(
                     runtimeConfiguration, control, group, snapshot))
             : cacheEvidence
                 ? RuntimeServer.startM3ForCacheEvidence(runtimeConfiguration, activation, cacheRuntime::set)
                 : RuntimeServer.startM3(runtimeConfiguration, activation)) {
      if (!server.dataReady()) throw new IllegalStateException("M5 runtime did not recover before readiness");
      System.out.println("M5_GATEWAY_READY\t" + server.boundListeners().getFirst().port());
      System.out.flush();
      String command = control.readLine();
      while (cacheEvidence && command != null && command.matches("CACHE_HITS [0-9]+")) {
        System.out.println("M5_CACHE_HITS\t" + command.substring("CACHE_HITS ".length())
            + "\t" + cacheRuntime.get().cacheHitCount());
        System.out.flush();
        command = control.readLine();
      }
      if (!"STOP".equals(command)) {
        throw new IllegalStateException("M5 runtime process received no graceful-stop command");
      }
      server.close();
      System.out.println("M5_GATEWAY_STOPPED");
      System.out.flush();
    }
  }

  private static void pauseAfterAuthenticationReady(
      io.etcdhbase.server.config.RuntimeConfiguration configuration,
      BufferedReader control, String group, RuntimeLifecycle.Snapshot snapshot) {
    var readReadiness = snapshot.readiness(group, RuntimeLifecycle.Capability.READ);
    if (snapshot.phase() != RuntimeLifecycle.Phase.RECOVERING
        || !snapshot.authReachable(group)
        || readReadiness != RuntimeLifecycle.Readiness.RECOVERING
        || snapshot.allDataReady()) {
      throw new IllegalStateException("runtime did not reach the authenticated recovery window");
    }
    int port = configuration.listeners().stream()
        .filter(listener -> listener.tableGroupId().equals(group))
        .mapToInt(io.etcdhbase.server.config.RuntimeConfiguration.Listener::port)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("recovery group has no listener"));
    System.out.println("M5_GATEWAY_AUTH_READY\t" + port + "\t" + snapshot.phase()
        + "\t" + readReadiness);
    System.out.flush();
    try {
      if (!"RELEASE".equals(control.readLine())) {
        throw new IllegalStateException("runtime process received no startup-release command");
      }
    } catch (java.io.IOException failure) {
      throw new IllegalStateException("runtime process could not read startup-release command", failure);
    }
  }
}
