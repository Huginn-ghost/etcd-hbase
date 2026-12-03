package io.etcdhbase.server;

import io.grpc.BindableService;
import io.grpc.HandlerRegistry;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/** Atomically replaces listener handlers as table-group services finish assembly. */
final class ReloadableHandlerRegistry extends HandlerRegistry {
  private record Handlers(List<ServerServiceDefinition> services,
      Map<String, ServerMethodDefinition<?, ?>> methods) {
    private Handlers {
      services = List.copyOf(services);
      methods = Map.copyOf(methods);
    }
  }

  private final AtomicReference<Handlers> handlers =
      new AtomicReference<>(new Handlers(List.of(), Map.of()));

  synchronized void install(BindableService... services) {
    install(List.of(services));
  }

  synchronized void install(Collection<? extends BindableService> replacements) {
    Objects.requireNonNull(replacements, "replacements");
    Map<String, ServerServiceDefinition> byService = new LinkedHashMap<>();
    for (ServerServiceDefinition current : handlers.get().services()) {
      byService.put(current.getServiceDescriptor().getName(), current);
    }
    Map<String, ServerServiceDefinition> replacementByService = new LinkedHashMap<>();
    for (BindableService replacement : replacements) {
      ServerServiceDefinition definition = Objects.requireNonNull(replacement, "service").bindService();
      String name = definition.getServiceDescriptor().getName();
      if (replacementByService.putIfAbsent(name, definition) != null) {
        throw new IllegalStateException("duplicate gRPC service name: " + name);
      }
    }
    byService.putAll(replacementByService);
    Map<String, ServerMethodDefinition<?, ?>> methods = new LinkedHashMap<>();
    for (ServerServiceDefinition service : byService.values()) {
      for (ServerMethodDefinition<?, ?> method : service.getMethods()) {
        String name = method.getMethodDescriptor().getFullMethodName();
        if (methods.putIfAbsent(name, method) != null) {
          throw new IllegalStateException("duplicate gRPC method name: " + name);
        }
      }
    }
    handlers.set(new Handlers(new ArrayList<>(byService.values()), methods));
  }

  @Override
  public List<ServerServiceDefinition> getServices() {
    return handlers.get().services();
  }

  @Override
  public ServerMethodDefinition<?, ?> lookupMethod(String methodName, String authority) {
    return handlers.get().methods().get(methodName);
  }
}
