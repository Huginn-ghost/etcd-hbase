package io.etcdhbase.server.config;

import java.nio.file.Files;
import java.nio.file.Path;

final class RuntimeConfigurationFixtures {
  private RuntimeConfigurationFixtures() {}

  static byte[] example() throws Exception {
    return Files.readAllBytes(Path.of("../config/examples/j06/server.json"));
  }
}
