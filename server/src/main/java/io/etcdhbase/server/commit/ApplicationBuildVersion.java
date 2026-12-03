package io.etcdhbase.server.commit;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/** Reads the Maven-filtered application version bundled with the server module. */
final class ApplicationBuildVersion {
  private ApplicationBuildVersion() {}

  static String current() {
    try (InputStream resource = ApplicationBuildVersion.class.getResourceAsStream("build.properties")) {
      if (resource != null) {
        Properties properties = new Properties();
        properties.load(resource);
        String version = properties.getProperty("version", "").trim();
        if (!version.isEmpty() && !version.contains("${")) return version;
      }
    } catch (IOException ignored) {
      // The Status projection reports an unavailable build version instead of inventing one.
    }
    String packaged = ApplicationBuildVersion.class.getPackage().getImplementationVersion();
    return packaged == null ? "" : packaged.trim();
  }
}
