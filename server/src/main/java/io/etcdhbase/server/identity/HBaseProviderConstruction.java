package io.etcdhbase.server.identity;

import io.etcdhbase.hbase.api.HBaseAccessVerifier;
import io.etcdhbase.hbase.api.HBaseCredentialAuthenticator;
import java.time.Duration;
import java.util.Objects;
import org.apache.hadoop.conf.Configuration;

/** Server-owned HBase construction inputs consumed only by the built-in classpath factories. */
public record HBaseProviderConstruction(Configuration configuration,
    HBaseCredentialAuthenticator authenticator, HBaseAccessVerifier verifier,
    int maximumContexts, int authenticationWorkers, Duration timeout) {
  public HBaseProviderConstruction {
    Objects.requireNonNull(configuration, "configuration");
    Objects.requireNonNull(authenticator, "authenticator");
    Objects.requireNonNull(verifier, "verifier");
    Objects.requireNonNull(timeout, "timeout");
  }
}
