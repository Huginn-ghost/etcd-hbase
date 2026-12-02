package io.etcdhbase.admin.bootstrap.registry;

import io.etcdhbase.admin.config.StrictConfigurationJson;
import java.io.InputStream;

/** Binds only the approved registry location and administrator credential references. */
public final class BootstrapRegistryConfigurationLoader {
  private final StrictConfigurationJson json = new StrictConfigurationJson();

  /** The caller owns the input stream. Parser errors do not include configuration values. */
  public BootstrapRegistryConfiguration load(InputStream input) {
    return json.bind(json.read(input), BootstrapRegistryConfiguration.class);
  }
}
