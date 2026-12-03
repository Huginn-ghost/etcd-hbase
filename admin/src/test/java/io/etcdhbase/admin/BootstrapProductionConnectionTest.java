package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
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
  void failedIdentityAssemblyClosesEveryProviderAndPreservesFailure() {
    List<String> closed = new ArrayList<>();
    var failure = new IllegalStateException("activation failed");
    var serviceFailure = new IllegalStateException("service close failed");
    var adminFailure = new IllegalStateException("admin close failed");
    var managementFailure = new IllegalStateException("management close failed");
    BootstrapProductionCommand.closeAfterFailure(failure,
        failingClose(closed, "service", serviceFailure),
        failingClose(closed, "administrator", adminFailure),
        failingClose(closed, "management", managementFailure));
    assertEquals(List.of("service", "administrator", "management"), closed);
    assertEquals(List.of(serviceFailure, adminFailure, managementFailure),
        List.of(failure.getSuppressed()));
  }

  @Test
  void normalCloseAttemptsEveryProviderAndKeepsAllCloseFailures() {
    List<String> closed = new ArrayList<>();
    var serviceFailure = new IllegalStateException("service close failed");
    var adminFailure = new IllegalStateException("admin close failed");
    var managementFailure = new IllegalStateException("management close failed");
    var actual = assertThrows(IllegalStateException.class, () ->
        BootstrapProductionCommand.closeProviders(
            failingClose(closed, "management", managementFailure),
            failingClose(closed, "administrator", adminFailure),
            failingClose(closed, "service", serviceFailure)));
    assertSame(serviceFailure, actual);
    assertEquals(List.of("service", "administrator", "management"), closed);
    assertEquals(List.of(adminFailure, managementFailure), List.of(actual.getSuppressed()));
  }

  private static AutoCloseable failingClose(List<String> closed, String name, RuntimeException failure) {
    return () -> { closed.add(name); throw failure; };
  }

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
