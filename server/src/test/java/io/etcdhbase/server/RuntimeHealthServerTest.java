package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class RuntimeHealthServerTest {
  @Test
  void separatesLivenessFromDataReadiness() throws Exception {
    var live = new AtomicBoolean(true);
    var ready = new AtomicBoolean(false);
    try (var server = RuntimeHealthServer.start("127.0.0.1", 0, live::get, ready::get)) {
      assertEquals(200, response(server, "GET", "/livez").statusCode());
      var notReady = response(server, "GET", "/readyz");
      assertEquals(503, notReady.statusCode());
      assertEquals("not ready\n", notReady.body());

      ready.set(true);
      var readyResponse = response(server, "GET", "/readyz");
      assertEquals(200, readyResponse.statusCode());
      assertEquals("ready\n", readyResponse.body());

      var head = response(server, "HEAD", "/readyz");
      assertEquals(200, head.statusCode());
      assertEquals("", head.body());

      var post = response(server, "POST", "/readyz");
      assertEquals(405, post.statusCode());
      assertEquals("GET, HEAD", post.allow());
    }
  }

  @Test
  void readinessAndLivenessFailClosedWhenTheirFactThrows() throws Exception {
    try (var server = RuntimeHealthServer.start("127.0.0.1", 0,
        () -> { throw new IllegalStateException("live failure"); },
        () -> { throw new IllegalStateException("ready failure"); })) {
      assertEquals(503, response(server, "GET", "/livez").statusCode());
      assertEquals(503, response(server, "GET", "/readyz").statusCode());
    }
  }

  @Test
  void closesIdempotentlyAndReleasesItsPort() throws Exception {
    var server = RuntimeHealthServer.start("127.0.0.1", 0, () -> true, () -> true);
    int port = server.port();
    assertTrue(port > 0);
    server.close();
    server.close();
    try (var socket = new java.net.ServerSocket()) {
      socket.setReuseAddress(true);
      socket.bind(new java.net.InetSocketAddress("127.0.0.1", port));
    }
  }

  private static Response response(RuntimeHealthServer server, String method, String path)
      throws Exception {
    HttpRequest request = HttpRequest.newBuilder(
            URI.create("http://127.0.0.1:" + server.port() + path))
        .method(method, HttpRequest.BodyPublishers.noBody())
        .build();
    HttpResponse<String> response = HttpClient.newHttpClient().send(request,
        HttpResponse.BodyHandlers.ofString());
    return new Response(response.statusCode(),
        method.equals("HEAD") ? "" : response.body(),
        response.headers().firstValue("Allow").orElse(""));
  }

  private record Response(int statusCode, String body, String allow) {}
}
