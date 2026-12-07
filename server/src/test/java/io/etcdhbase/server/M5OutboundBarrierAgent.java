package io.etcdhbase.server;

import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.matcher.ElementMatchers;

/** Test-only agent that pauses a real Put response inside gRPC message framing. */
public final class M5OutboundBarrierAgent {
  private static final AtomicBoolean ENTERED = new AtomicBoolean();

  private M5OutboundBarrierAgent() { }

  public static void premain(String arguments, Instrumentation instrumentation) {
    new AgentBuilder.Default()
        .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
        .type(ElementMatchers.named("io.grpc.internal.MessageFramer"))
        .transform((builder, type, loader, module, domain) -> builder.visit(
            Advice.to(FramingAdvice.class).on(ElementMatchers.named("writeUncompressed"))))
        .type(ElementMatchers.named("io.etcdhbase.grpc.RequestScopeInterceptor"))
        .transform((builder, type, loader, module, domain) -> builder.visit(
            Advice.to(AdmissionAdvice.class).on(ElementMatchers.named("stopAcceptingRequests"))))
        .installOn(instrumentation);
  }

  public static final class FramingAdvice {
    @Advice.OnMethodEnter
    public static void enter() throws Exception {
      M5OutboundBarrierAgent.awaitPutFraming();
    }
  }

  public static final class AdmissionAdvice {
    @Advice.OnMethodExit
    public static void exit() throws Exception {
      M5OutboundBarrierAgent.observeAdmissionStopped();
    }
  }

  public static void observeAdmissionStopped() throws Exception {
    String configured = System.getProperty("j56.test.outbound.barrier");
    if (configured == null) return;
    Path directory = Path.of(configured);
    if (Files.exists(directory.resolve("entered"))) {
      Files.writeString(directory.resolve("admission-stopped"), "stopped\n");
    }
  }

  public static void awaitPutFraming() throws Exception {
    String configured = System.getProperty("j56.test.outbound.barrier");
    if (configured == null) return;
    Path directory = Path.of(configured);
    if (!Files.exists(directory.resolve("arm")) || ENTERED.get()) return;
    boolean putResponse = StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
        frame.getClassName().equals("io.etcdhbase.grpc.protocol.PutResponseEmitter")
            && frame.getMethodName().equals("send")));
    if (!putResponse || !ENTERED.compareAndSet(false, true)) return;
    var source = Class.forName("io.etcdhbase.grpc.protocol.PutResponseEmitter")
        .getProtectionDomain().getCodeSource().getLocation();
    Files.writeString(directory.resolve("entered"), "put-framing\n" + source + "\n");
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
    while (!Files.exists(directory.resolve("release"))) {
      if (System.nanoTime() >= deadline) throw new IllegalStateException("outbound barrier timed out");
      Thread.sleep(20);
    }
  }
}
