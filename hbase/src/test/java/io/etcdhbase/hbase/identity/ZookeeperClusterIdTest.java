package io.etcdhbase.hbase.identity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterId;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.shaded.org.apache.zookeeper.client.ZKClientConfig;
import org.apache.hadoop.hbase.zookeeper.ZKMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class ZookeeperClusterIdTest {
  @Test
  void rejectsOtherRegistriesAndInvalidTimeoutBeforeConnecting() {
    Configuration configuration = HBaseConfiguration.create();
    configuration.set("hbase.client.registry.impl", "other.registry");
    assertThrows(IOException.class, () -> ZookeeperClusterId.discover(configuration));
    configuration.set("hbase.client.registry.impl",
        "org.apache.hadoop.hbase.client.ZKConnectionRegistry");
    configuration.setInt("zookeeper.registry.async.get.timeout", 0);
    var called = new AtomicBoolean();
    assertThrows(IOException.class, () -> ZookeeperClusterId.discover(configuration,
        (ignoredConfiguration, ignoredClientConfig, ignoredTimeout) -> {
          called.set(true);
          return encodedClusterId("unused");
        }));
    assertFalse(called.get());
    configuration.setInt("zookeeper.registry.async.get.timeout", -1);
    assertThrows(IOException.class, () -> ZookeeperClusterId.discover(configuration));
  }

  @Test
  void retriesFailedDiscoveryAndKeepsTheIdForTheConfiguredAuthenticator() throws Exception {
    var calls = new AtomicInteger();
    HBaseAuthenticators.ClusterIdResolver discovery = () -> switch (calls.incrementAndGet()) {
      case 1 -> throw new IOException("ZooKeeper unavailable");
      case 2 -> "first-cluster";
      default -> "replacement-cluster";
    };
    var clusterId = new HBaseAuthenticators.CachedClusterId(discovery);

    assertThrows(IOException.class, clusterId::resolve);
    assertEquals("first-cluster", clusterId.resolve());
    assertEquals("first-cluster", clusterId.resolve());
    assertEquals(2, calls.get());

    var reconfigured = new HBaseAuthenticators.CachedClusterId(discovery);
    assertEquals("replacement-cluster", reconfigured.resolve());
    assertEquals(3, calls.get());
  }

  @Test
  void defaultsDiscoveryBudgetAboveKnownSlowSessionEstablishment() throws Exception {
    assertEquals(
        30_000,
        ZookeeperClusterId.discoveryTimeoutMillis(HBaseConfiguration.create()));
  }

  @Test
  void keepsExplicitDiscoveryBudgetOverride() throws Exception {
    Configuration configuration = HBaseConfiguration.create();
    configuration.setLong("zookeeper.registry.async.get.timeout", 2_000);
    assertEquals(2_000, ZookeeperClusterId.discoveryTimeoutMillis(configuration));
  }

  @Test
  void discoverPassesDefaultThirtySecondBudgetAndClientRequestBounds() throws Exception {
    Configuration configuration = HBaseConfiguration.create();
    var observedTimeout = new AtomicLong();
    var observedRequestTimeout = new AtomicLong();
    String discovered = ZookeeperClusterId.discover(configuration,
        (ignoredConfiguration, clientConfiguration, timeoutMillis) -> {
          observedTimeout.set(timeoutMillis);
          observedRequestTimeout.set(
              clientConfiguration.getLong(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT, 0));
          return encodedClusterId("cluster-default");
        });
    assertEquals("cluster-default", discovered);
    assertEquals(30_000, observedTimeout.get());
    assertEquals(1_000, observedRequestTimeout.get());
  }

  @Test
  void discoverPassesExplicitDiscoveryOverrideWithoutRaisingShortRequestTimeout() throws Exception {
    Configuration configuration = HBaseConfiguration.create();
    configuration.setLong("zookeeper.registry.async.get.timeout", 2_000);
    configuration.setLong("hbase.zookeeper.property.request.timeout", 500);
    var observedTimeout = new AtomicLong();
    var observedRequestTimeout = new AtomicLong();
    String discovered = ZookeeperClusterId.discover(configuration,
        (ignoredConfiguration, clientConfiguration, timeoutMillis) -> {
          observedTimeout.set(timeoutMillis);
          observedRequestTimeout.set(
              clientConfiguration.getLong(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT, 0));
          return encodedClusterId("cluster-override");
        });
    assertEquals("cluster-override", discovered);
    assertEquals(2_000, observedTimeout.get());
    assertEquals(500, observedRequestTimeout.get());
  }

  @Test
  void preservesShorterExplicitZooKeeperRequestTimeout() {
    Configuration configuration = HBaseConfiguration.create();
    configuration.setLong("hbase.zookeeper.property.request.timeout", 500);
    assertEquals(500, ZookeeperClusterId.discoveryClientConfiguration(configuration)
        .getLong(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT, 0));
  }

  @Test
  void capsLongExplicitZooKeeperRequestTimeoutAtCloseBound() {
    Configuration configuration = HBaseConfiguration.create();
    configuration.setLong("hbase.zookeeper.property.request.timeout", 5_000);
    assertEquals(1_000, ZookeeperClusterId.discoveryClientConfiguration(configuration)
        .getLong(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT, 0));
  }

  @Test
  @Timeout(15)
  void timesOutWhenZooKeeperDoesNotRespond() throws Exception {
    assertUnresponsiveDiscovery(false);
  }

  @Test
  @Timeout(15)
  void interruptionStopsDiscoveryAndPreservesInterruptStatus() throws Exception {
    assertUnresponsiveDiscovery(true);
  }

  private static void assertUnresponsiveDiscovery(boolean interrupt) throws Exception {
    try (var server = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))) {
      server.setSoTimeout(5_000);
      Configuration configuration = unresponsiveZooKeeper(server.getLocalPort());
      configuration.setInt("zookeeper.registry.async.get.timeout", interrupt ? 10_000 : 2_000);
      var failure = new AtomicReference<Throwable>();
      var interrupted = new AtomicBoolean();
      String workerName = "discovery-test-" + UUID.randomUUID();
      Thread worker = Thread.ofPlatform().daemon().name(workerName).start(() -> {
        try {
          ZookeeperClusterId.discover(configuration);
        } catch (Throwable caught) {
          failure.set(caught);
          interrupted.set(Thread.currentThread().isInterrupted());
        }
      });
      try (var accepted = server.accept()) {
        // The accepted connection confirms that the client was actually constructed.
        assertTrue(hasDiscoveryThreads(workerName));
        if (interrupt) worker.interrupt();
        worker.join(8_000);
        assertTrue(!worker.isAlive(), "discovery did not finish");
        if (interrupt) {
          assertInstanceOf(InterruptedException.class, failure.get());
          assertTrue(interrupted.get(), "interrupt status was lost");
        } else {
          assertInstanceOf(TimeoutException.class, failure.get());
        }
        awaitDiscoveryClientClose(workerName);
      } finally {
        worker.interrupt();
        worker.join(5_000);
      }
    }
  }

  private static Configuration unresponsiveZooKeeper(int port) {
    Configuration configuration = HBaseConfiguration.create();
    configuration.set("hbase.zookeeper.quorum", "127.0.0.1");
    configuration.setInt("hbase.zookeeper.property.clientPort", port);
    // The loopback socket exercises discovery timeouts without a ZooKeeper authentication server.
    configuration.setBoolean("hbase.zookeeper.property.sasl.client", false);
    return configuration;
  }

  private static byte[] encodedClusterId(String clusterId) {
    return ZKMetadata.appendMetaData(new byte[] {0}, new ClusterId(clusterId).toByteArray());
  }

  private static boolean hasDiscoveryThreads(String workerName) {
    return Thread.getAllStackTraces().keySet().stream().anyMatch(thread -> thread.isAlive()
        && (thread.getName().startsWith(workerName + "-SendThread")
            || thread.getName().equals(workerName + "-EventThread")));
  }

  private static void awaitDiscoveryClientClose(String workerName) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      if (!hasDiscoveryThreads(workerName)) return;
      Thread.sleep(20);
    }
    throw new AssertionError("ZooKeeper discovery client did not close");
  }
}
