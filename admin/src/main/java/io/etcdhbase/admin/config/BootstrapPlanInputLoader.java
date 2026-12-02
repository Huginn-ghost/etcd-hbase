package io.etcdhbase.admin.config;

import java.io.InputStream;

/** Reads bounded bootstrap plan input without retaining or echoing parser diagnostics. */
public final class BootstrapPlanInputLoader {
  public static final int MAX_CONFIG_BYTES = StrictConfigurationJson.MAX_CONFIG_BYTES;

  private final StrictConfigurationJson json = new StrictConfigurationJson();

  /** The caller owns the input stream. */
  public BootstrapPlanInput load(InputStream input) {
    return json.bind(json.read(input), BootstrapPlanInput.class);
  }
}
