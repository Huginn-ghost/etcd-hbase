package io.etcdhbase.server.auth;

import java.util.concurrent.CompletionStage;

/** Internal handoff of cleanup already started when a provider instance is rejected. */
public interface RejectedProviderCleanup {
  CompletionStage<Void> cleanup();
}
