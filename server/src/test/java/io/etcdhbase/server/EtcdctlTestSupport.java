package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import etcdserverpb.Rpc;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Shared Failsafe support for tests that exercise the pinned etcdctl client. */
public final class EtcdctlTestSupport {
  private static final long COMMAND_TIMEOUT_SECONDS = 20;
  private static final String REQUIRED_PROPERTY = "j54.etcdctl.required";
  private static final String BINARY_PROPERTY = "j54.etcdctl.bin";
  private static volatile String verifiedExecutable;

  private EtcdctlTestSupport() {}

  public static String run(int port, String... arguments) throws Exception {
    List<String> command = new ArrayList<>();
    command.add(executable());
    command.add("--endpoints");
    command.add("127.0.0.1:" + port);
    command.add("--dial-timeout=5s");
    command.add("--command-timeout=15s");
    command.addAll(List.of(arguments));
    return run(command, "etcdctl " + String.join(" ", arguments));
  }

  public static void assertStatusMatches(String output, Rpc.StatusResponse expected)
      throws Exception {
    JsonNode endpoints = new ObjectMapper().readTree(output);
    assertTrue(endpoints.isArray() && !endpoints.isEmpty(), output);
    JsonNode status = endpoints.get(0).path("Status");
    JsonNode header = status.path("header");
    assertEquals(Long.toUnsignedString(expected.getHeader().getClusterId()),
        header.path("cluster_id").asText(), output);
    assertEquals(Long.toUnsignedString(expected.getHeader().getMemberId()),
        header.path("member_id").asText(), output);
    assertEquals(Long.toUnsignedString(expected.getHeader().getRevision()),
        header.path("revision").asText(), output);
    assertEquals(expected.getVersion(), status.path("version").asText(), output);
    assertUnsignedStatusField(status, "leader", expected.getLeader(), output);
    assertUnsignedStatusField(status, "raftIndex", expected.getRaftIndex(), output);
    assertUnsignedStatusField(status, "raftTerm", expected.getRaftTerm(), output);
    assertUnsignedStatusField(status, "raftAppliedIndex", expected.getRaftAppliedIndex(), output);
    assertUnsignedStatusField(status, "dbSize", expected.getDbSize(), output);
    assertUnsignedStatusField(status, "dbSizeInUse", expected.getDbSizeInUse(), output);
    JsonNode learner = status.path("isLearner");
    if (learner.isMissingNode()) {
      assertFalse(expected.getIsLearner(), output);
    } else {
      assertTrue(learner.isBoolean(), output);
      assertEquals(expected.getIsLearner(), learner.asBoolean(), output);
    }
    JsonNode errors = status.path("errors");
    assertTrue(errors.isArray(), output);
    assertEquals(expected.getErrorsCount(), errors.size(), output);
    for (int index = 0; index < expected.getErrorsCount(); index++) {
      assertEquals(expected.getErrors(index), errors.get(index).asText(), output);
    }
  }

  private static String executable() throws Exception {
    String cached = verifiedExecutable;
    if (cached != null) return cached;
    synchronized (EtcdctlTestSupport.class) {
      if (verifiedExecutable != null) return verifiedExecutable;
      String property = System.getProperty(BINARY_PROPERTY);
      String environment = System.getenv("ETCDCTL_BIN");
      String requiredValue = System.getProperty(REQUIRED_PROPERTY, "false");
      if (!requiredValue.equalsIgnoreCase("true")
          && !requiredValue.equalsIgnoreCase("false")) {
        throw new IllegalStateException("j54.etcdctl.required must be true or false");
      }
      boolean required = Boolean.parseBoolean(requiredValue);
      if (required && (blank(property) || blank(environment))) {
        throw new IllegalStateException(
            "J54 requires both -Dj54.etcdctl.bin and ETCDCTL_BIN when j54.etcdctl.required=true");
      }
      if (!blank(property) && !blank(environment)
          && !Path.of(property).toAbsolutePath().normalize()
              .equals(Path.of(environment).toAbsolutePath().normalize())) {
        throw new IllegalStateException("j54.etcdctl.bin and ETCDCTL_BIN must identify the same binary");
      }
      String configured = !blank(property) ? property : environment;
      if (blank(configured)) {
        throw new IllegalStateException("J54 integration tests require pinned etcdctl v3.5.23");
      }
      Path binary = Path.of(configured).toAbsolutePath().normalize();
      if (!Files.isRegularFile(binary) || !Files.isExecutable(binary)) {
        throw new IllegalStateException("configured etcdctl binary is missing or not executable");
      }
      String version = run(List.of(binary.toString(), "version"), "etcdctl version");
      if (!version.lines().anyMatch(line -> line.equals("etcdctl version: 3.5.23"))) {
        throw new IllegalStateException("J54 requires etcdctl v3.5.23");
      }
      verifiedExecutable = binary.toString();
      return verifiedExecutable;
    }
  }

  private static String run(List<String> command, String description) throws Exception {
    ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
    builder.environment().remove("ETCDCTL_BIN");
    Process process = builder.start();
    try {
      process.getOutputStream().close();
      CompletableFuture<byte[]> output = CompletableFuture.supplyAsync(() -> {
        try (var stream = process.getInputStream()) {
          return stream.readAllBytes();
        } catch (IOException failure) {
          throw new UncheckedIOException(failure);
        }
      });
      if (!process.waitFor(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        process.destroyForcibly();
        process.waitFor(5, TimeUnit.SECONDS);
        throw new AssertionError(description + " timed out");
      }
      String text = new String(output.get(5, TimeUnit.SECONDS), StandardCharsets.UTF_8);
      assertEquals(0, process.exitValue(), description + " failed: " + text);
      return text;
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
        process.waitFor(5, TimeUnit.SECONDS);
      }
    }
  }

  private static void assertUnsignedStatusField(
      JsonNode status, String name, long expected, String output) {
    JsonNode field = status.path(name);
    if (field.isMissingNode()) {
      assertEquals(0, expected, output);
      return;
    }
    assertTrue(field.isTextual() || field.isNumber(), output);
    assertEquals(Long.toUnsignedString(expected), field.asText(), output);
  }

  private static boolean blank(String value) {
    return value == null || value.isBlank();
  }
}
