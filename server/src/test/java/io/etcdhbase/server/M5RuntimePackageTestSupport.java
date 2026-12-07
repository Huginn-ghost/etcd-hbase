package io.etcdhbase.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Builds a child classpath from the verified J56.1 package plus this module's test harness. */
final class M5RuntimePackageTestSupport {
  private static final Set<String> PROJECT_MODULES =
      Set.of("protocol", "spi", "core", "hbase", "grpc", "admin", "server");

  private M5RuntimePackageTestSupport() { }

  static Path runtimeDirectory() {
    String configured = System.getenv("J56_TEST_RUNTIME_DIR");
    if (configured == null || configured.isBlank()) {
      throw new IllegalStateException("J56_TEST_RUNTIME_DIR must name the J56.1 runtime package");
    }
    return Path.of(configured);
  }

  static String classpath(Path packagedRuntime) throws Exception {
    Path runtime = packagedRuntime.toRealPath();
    Path library = runtime.resolve("lib");
    Path manifestPath = runtime.resolve("runtime-dependencies.json");
    if (Files.isSymbolicLink(packagedRuntime) || Files.isSymbolicLink(runtime.resolve("lib"))
        || Files.isSymbolicLink(manifestPath) || !Files.isDirectory(library)
        || !Files.isRegularFile(manifestPath)) {
      throw new IllegalStateException("J56.1 runtime package is missing or unsafe");
    }
    library = library.toRealPath();
    var manifest = new ObjectMapper().readTree(Files.readAllBytes(manifestPath));
    var classpathOrder = manifest.path("classpath_order");
    var declaredModules = manifest.path("project_modules");
    if (!classpathOrder.isArray() || !declaredModules.isArray()) {
      throw new IllegalStateException("J56.1 runtime manifest is incomplete");
    }
    Set<String> projectModules = new HashSet<>();
    declaredModules.forEach(module -> projectModules.add(module.asText()));
    if (!projectModules.equals(PROJECT_MODULES)) {
      throw new IllegalStateException("J56.1 runtime project module inventory differs");
    }

    Path testClasses = Path.of(M5RuntimePackageTestSupport.class.getProtectionDomain()
        .getCodeSource().getLocation().toURI()).toRealPath();
    List<String> entries = new ArrayList<>();
    Set<String> packagedJars = new HashSet<>();
    for (var entry : classpathOrder) {
      String file = entry.path("file").asText();
      if (file.isBlank() || !file.endsWith(".jar") || file.contains("/") || file.contains("\\")
          || !packagedJars.add(file)) {
        throw new IllegalStateException("J56.1 runtime contains an invalid classpath entry");
      }
      Path packagedJar = library.resolve(file);
      if (Files.isSymbolicLink(packagedJar) || !Files.isRegularFile(packagedJar)) {
        throw new IllegalStateException("J56.1 runtime classpath JAR is missing or unsafe");
      }
      Path resolvedJar = packagedJar.toRealPath();
      if (!resolvedJar.startsWith(library)) {
        throw new IllegalStateException("J56.1 runtime classpath JAR escapes its package");
      }
      entries.add(resolvedJar.toString());
    }
    if (packagedJars.isEmpty() || !testClasses.endsWith(Path.of("target", "test-classes"))) {
      throw new IllegalStateException("J56.1 package or test harness classpath is incomplete");
    }
    // Put fixture entry points after package JARs so they cannot shadow production classes.
    entries.add(testClasses.toString());
    return String.join(System.getProperty("path.separator"), entries);
  }
}
