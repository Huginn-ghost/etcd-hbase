package io.etcdhbase.server;

import java.io.IOException;
import java.lang.StackWalker.StackFrame;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.platform.commons.annotation.Testable;
import org.junit.platform.commons.support.AnnotationSupport;

/** Attributes runtime coverage to the JUnit test that invoked a shared process fixture. */
final class ChildJvmCoverage {
  private ChildJvmCoverage() {}

  static void instrument(List<String> command) throws IOException {
    String agent = System.getenv("CI_CHILD_COVERAGE_AGENT");
    String output = System.getenv("CI_CHILD_COVERAGE_DIR");
    if (agent == null || agent.isBlank() || output == null) {
      return;
    }
    var test = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE)
        .walk(frames -> frames.filter(ChildJvmCoverage::isTestMethod)
            .map(StackFrame::getClassName).reduce((inner, outer) -> outer));
    if (test.isEmpty()) {
      return;
    }
    Path directory = Files.createDirectories(Path.of(output, test.orElseThrow()));
    Path execution = Files.createTempFile(directory, "child-", ".exec");
    command.add(1, "-javaagent:" + agent + "=includes=io.etcdhbase.*,destfile=" + execution);
  }

  private static boolean isTestMethod(StackFrame frame) {
    try {
      var method = frame.getDeclaringClass().getDeclaredMethod(
          frame.getMethodName(), frame.getMethodType().parameterArray());
      return AnnotationSupport.isAnnotated(method, Testable.class);
    } catch (NoSuchMethodException ignored) {
      // Stack frames for initializers do not have a reflected Method.
      return false;
    }
  }
}
