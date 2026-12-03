package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

class ApplicationBuildVersionTest {
  @Test
  void loadsTheFilteredMavenVersionForStatusResponses() {
    String version = ApplicationBuildVersion.current();

    assertFalse(version.isBlank());
    assertFalse(version.contains("${"));
  }
}
