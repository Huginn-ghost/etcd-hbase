package io.etcdhbase.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/** Small unauthenticated liveness/readiness endpoint; it exposes no runtime details or secrets. */
final class RuntimeHealthServer implements AutoCloseable {
  private static final byte[] READY_BODY = "ready\n".getBytes(StandardCharsets.UTF_8);
  private static final byte[] NOT_READY_BODY = "not ready\n".getBytes(StandardCharsets.UTF_8);
  private static final byte[] LIVE_BODY = "live\n".getBytes(StandardCharsets.UTF_8);

  private final HttpServer server;
  private final ExecutorService executor;
  private final BooleanSupplier live;
  private final BooleanSupplier ready;
  private final AtomicBoolean closed = new AtomicBoolean();

  private RuntimeHealthServer(HttpServer server, ExecutorService executor,
      BooleanSupplier live, BooleanSupplier ready) {
    this.server = server;
    this.executor = executor;
    this.live = live;
    this.ready = ready;
  }

  static RuntimeHealthServer start(String bindHost, int port, BooleanSupplier live,
      BooleanSupplier ready) throws IOException {
    Objects.requireNonNull(bindHost, "bindHost");
    Objects.requireNonNull(live, "live");
    Objects.requireNonNull(ready, "ready");
    if (bindHost.isBlank() || port < 0 || port > 65_535) {
      throw new IllegalArgumentException("invalid health listener address");
    }
    HttpServer server = HttpServer.create(new InetSocketAddress(bindHost, port), 0);
    var executor = Executors.newVirtualThreadPerTaskExecutor();
    var health = new RuntimeHealthServer(server, executor, live, ready);
    server.createContext("/livez", exchange -> health.respond(exchange, true));
    server.createContext("/readyz", exchange -> health.respond(exchange, false));
    server.setExecutor(executor);
    try {
      server.start();
      return health;
    } catch (RuntimeException | Error failure) {
      health.close();
      throw failure;
    }
  }

  int port() {
    return server.getAddress().getPort();
  }

  private void respond(HttpExchange exchange, boolean liveness) throws IOException {
    try (exchange) {
      String method = exchange.getRequestMethod();
      if (!method.equals("GET") && !method.equals("HEAD")) {
        exchange.getResponseHeaders().set("Allow", "GET, HEAD");
        write(exchange, 405, new byte[0], method.equals("HEAD"));
        return;
      }
      boolean healthy;
      try {
        healthy = liveness ? live.getAsBoolean() : ready.getAsBoolean();
      } catch (RuntimeException failure) {
        healthy = false;
      }
      byte[] body = liveness ? LIVE_BODY : healthy ? READY_BODY : NOT_READY_BODY;
      write(exchange, healthy ? 200 : 503, body, method.equals("HEAD"));
    }
  }

  private static void write(HttpExchange exchange, int status, byte[] body, boolean head)
      throws IOException {
    exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
    exchange.sendResponseHeaders(status, head ? -1 : body.length);
    if (!head) {
      try (OutputStream output = exchange.getResponseBody()) {
        output.write(body);
      }
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) return;
    server.stop(0);
    executor.shutdownNow();
  }
}
