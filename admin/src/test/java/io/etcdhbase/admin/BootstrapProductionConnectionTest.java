package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.hbase.api.HBaseUserContext;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.security.User;
import org.junit.jupiter.api.Test;

class BootstrapProductionConnectionTest {
  @Test
  void clusterCheckTimeoutClosesConnectionAndCredentials() throws Exception {
    List<String> closed = Collections.synchronizedList(new ArrayList<>());
    HBaseUserContext user = new HBaseUserContext() {
      @Override public User user() { throw new AssertionError("unused"); }
      @Override public void close() { closed.add("user"); }
    };
    var metrics = new CompletableFuture<org.apache.hadoop.hbase.ClusterMetrics>();
    AsyncAdmin admin = (AsyncAdmin) Proxy.newProxyInstance(AsyncAdmin.class.getClassLoader(),
        new Class<?>[] {AsyncAdmin.class}, (proxy, method, arguments) -> metrics);
    AsyncConnection raw = (AsyncConnection) Proxy.newProxyInstance(AsyncConnection.class.getClassLoader(),
        new Class<?>[] {AsyncConnection.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("getAdmin")) return admin;
          if (method.getName().equals("close")) closed.add("connection");
          return null;
        });
    var owned = BootstrapOperatorConnections.ownedConnection(raw, user);
    var result = BootstrapOperatorConnections.verifyOwnedConnection(owned, "expected", Duration.ofMillis(10));
    assertThrows(ExecutionException.class, () -> result.toCompletableFuture().get(5, TimeUnit.SECONDS));
    assertEquals(List.of("connection", "user"), closed);
    assertTrue(!metrics.isCancelled());
  }

  @Test
  void lateConnectionIsClosedBeforeCredentialsAndOnlyOnce() throws Exception {
    List<String> closed = Collections.synchronizedList(new ArrayList<>());
    var credentialClosed = new CountDownLatch(1);
    HBaseUserContext user = new HBaseUserContext() {
      @Override public User user() { throw new AssertionError("unused"); }
      @Override public void close() { closed.add("user"); credentialClosed.countDown(); }
    };
    AsyncConnection raw = (AsyncConnection) Proxy.newProxyInstance(AsyncConnection.class.getClassLoader(),
        new Class<?>[] {AsyncConnection.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("close")) closed.add("connection");
          return null;
        });
    var owned = BootstrapOperatorConnections.ownedConnection(raw, user);
    var pending = new CompletableFuture<AsyncConnection>();
    assertThrows(TimeoutException.class, () -> HBaseOperationAwaiter.awaitOwned(pending, Duration.ZERO));
    pending.complete(owned);
    assertTrue(credentialClosed.await(5, TimeUnit.SECONDS));
    owned.close();
    assertEquals(List.of("connection", "user"), closed);
  }
}
