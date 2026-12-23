package io.etcdhbase.hbase.identity;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterId;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.shaded.org.apache.zookeeper.KeeperException;
import org.apache.hadoop.hbase.shaded.org.apache.zookeeper.ZooKeeper;
import org.apache.hadoop.hbase.shaded.org.apache.zookeeper.client.ZKClientConfig;
import org.apache.hadoop.hbase.zookeeper.ZKConfig;
import org.apache.hadoop.hbase.zookeeper.ZKMetadata;
import org.apache.hadoop.hbase.zookeeper.ZNodePaths;

/** Reads the same cluster ID znode as the HBase 2.6 ZooKeeper connection registry. */
final class ZookeeperClusterId {
  private static final String REGISTRY = "org.apache.hadoop.hbase.client.ZKConnectionRegistry";
  private static final int CLOSE_TIMEOUT_MILLIS = 1_000;
  private static final long DEFAULT_DISCOVERY_TIMEOUT_MILLIS = 30_000;

  private ZookeeperClusterId() {}

  @FunctionalInterface
  interface ClusterIdReader {
    byte[] read(Configuration configuration, ZKClientConfig clientConfiguration, long timeoutMillis)
        throws IOException, InterruptedException, TimeoutException;
  }

  static String discover(Configuration configuration)
      throws IOException, InterruptedException, TimeoutException {
    return discover(configuration, ZookeeperClusterId::readClusterId);
  }

  static String discover(Configuration configuration, ClusterIdReader reader)
      throws IOException, InterruptedException, TimeoutException {
    if (!REGISTRY.equals(configuration.get("hbase.client.registry.impl", REGISTRY))) {
      throw new IOException("HBase cluster ID discovery requires the ZooKeeper registry");
    }
    long timeoutMillis = discoveryTimeoutMillis(configuration);
    ZKClientConfig zkConfig = discoveryClientConfiguration(configuration);
    byte[] data = reader.read(configuration, zkConfig, timeoutMillis);
    if (data == null || data.length == 0) throw new IOException("HBase cluster ID is unavailable");
    String id;
    try {
      id = ClusterId.parseFrom(ZKMetadata.removeMetaData(data)).toString();
    } catch (DeserializationException | RuntimeException failure) {
      throw new IOException("HBase cluster ID is invalid", failure);
    }
    if (id == null || id.isBlank() || id.length() > 128
        || id.codePoints().anyMatch(Character::isISOControl)) {
      throw new IOException("HBase cluster ID is invalid");
    }
    return id;
  }

  private static byte[] readClusterId(
      Configuration configuration, ZKClientConfig clientConfiguration, long timeoutMillis)
      throws IOException, InterruptedException, TimeoutException {
    String quorum = ZKConfig.getClientZKQuorumServersString(configuration);
    if (quorum == null) quorum = ZKConfig.getZKQuorumServersString(configuration);
    int sessionTimeout = configuration.getInt(HConstants.ZK_SESSION_TIMEOUT,
        HConstants.DEFAULT_ZK_SESSION_TIMEOUT);
    try (var discoveryClient = new DiscoveryClient(
        new ZooKeeper(quorum, sessionTimeout, ignored -> {}, clientConfiguration))) {
      ZooKeeper client = discoveryClient.client;
      String path = new ZNodePaths(configuration).clusterIdZNode;
      var result = new CompletableFuture<byte[]>();
      client.getData(path, false, (code, ignoredPath, ignoredContext, data, ignoredStat) -> {
        if (code == KeeperException.Code.OK.intValue()) result.complete(data);
        else result.completeExceptionally(KeeperException.create(KeeperException.Code.get(code), path));
      }, null);
      try {
        return result.get(timeoutMillis, TimeUnit.MILLISECONDS);
      } catch (ExecutionException failure) {
        throw new IOException("cannot discover HBase cluster ID", failure.getCause());
      } catch (InterruptedException failure) {
        Thread.currentThread().interrupt();
        throw failure;
      }
    }
  }

  static ZKClientConfig discoveryClientConfiguration(Configuration configuration) {
    ZKClientConfig zkConfig = ZKConfig.getZKClientConfig(configuration);
    // ZooKeeper close submits a synchronous request. Bound it on this private discovery client
    // so an unavailable server cannot leave an unbounded number of detached close operations.
    long configuredRequestTimeout = zkConfig.getLong(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT, 0);
    long closeRequestTimeout = configuredRequestTimeout > 0
        ? Math.min(configuredRequestTimeout, CLOSE_TIMEOUT_MILLIS) : CLOSE_TIMEOUT_MILLIS;
    zkConfig.setProperty(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT,
        Long.toString(closeRequestTimeout));
    return zkConfig;
  }

  static long discoveryTimeoutMillis(Configuration configuration) throws IOException {
    long timeoutMillis = configuration.getLong(
        "zookeeper.registry.async.get.timeout", DEFAULT_DISCOVERY_TIMEOUT_MILLIS);
    if (timeoutMillis <= 0) throw new IOException("invalid ZooKeeper registry timeout");
    return timeoutMillis;
  }

  private static final class DiscoveryClient implements AutoCloseable {
    private final ZooKeeper client;

    private DiscoveryClient(ZooKeeper client) {
      this.client = client;
    }

    @Override
    public void close() throws IOException {
      boolean interrupted = Thread.interrupted();
      try {
        if (!client.close(CLOSE_TIMEOUT_MILLIS)) {
          throw new IOException("ZooKeeper discovery client did not close");
        }
      } catch (InterruptedException failure) {
        interrupted = true;
        throw new IOException("ZooKeeper discovery client close was interrupted", failure);
      } finally {
        if (interrupted) Thread.currentThread().interrupt();
      }
    }
  }
}
