package io.etcdhbase.server;

import io.etcdhbase.server.config.M3RuntimeConfigurationLoader;
import io.etcdhbase.server.config.RuntimeConfigurationLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.security.UserGroupInformation;

/** Loads the MiniKDC HBase configuration before entering the packaged production CLI. */
public final class M5RuntimeShutdownProcess {
  private M5RuntimeShutdownProcess() { }

  public static void main(String[] arguments) throws Exception {
    if (arguments.length != 4) {
      throw new IllegalArgumentException("expected runtime, activation, HBase site, and Kerberos config");
    }
    Path runtime = Path.of(arguments[0]);
    Path activation = Path.of(arguments[1]);
    Path hbaseSite = Path.of(arguments[2]);
    Path krb5Configuration = Path.of(arguments[3]);
    System.setProperty("java.security.krb5.conf", krb5Configuration.toString());

    try (var input = Files.newInputStream(runtime)) {
      new RuntimeConfigurationLoader().load(input);
    }
    try (var input = Files.newInputStream(activation)) {
      new M3RuntimeConfigurationLoader().load(input);
    }

    Configuration hbase = HBaseConfiguration.create();
    hbase.addResource(new org.apache.hadoop.fs.Path(hbaseSite.toUri()));
    UserGroupInformation.setConfiguration(hbase);

    String shutdownBlock = System.getProperty("j56.test.shutdown.block");
    if (shutdownBlock != null) {
      Path barrier = Path.of(shutdownBlock);
      Runtime.getRuntime().addShutdownHook(new Thread(() -> awaitShutdownRelease(barrier),
          "m5-test-shutdown-barrier"));
    }

    RuntimeServer.main(new String[] {
        "--config", runtime.toString(), "--m3-config", activation.toString()
    });
  }

  private static void awaitShutdownRelease(Path barrier) {
    try {
      Files.writeString(barrier.resolve("hook-entered"), "entered\n");
      while (!Files.exists(barrier.resolve("release-shutdown"))) Thread.sleep(25);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } catch (Exception failure) {
      System.err.println("M5 test shutdown barrier failed: " + failure.getClass().getSimpleName());
    }
  }
}
