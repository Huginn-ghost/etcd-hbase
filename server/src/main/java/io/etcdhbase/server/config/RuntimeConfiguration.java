package io.etcdhbase.server.config;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HBaseProfile;
import io.etcdhbase.admin.config.InitializationConfiguration.SaltProfile;
import io.etcdhbase.admin.config.InitializationConfiguration.TableGroup;
import java.nio.file.Path;
import java.nio.file.InvalidPathException;
import java.util.List;
import java.util.Objects;

/** Service configuration reuses the exact initialization models and validation rules. */
public record RuntimeConfiguration(
    int schemaVersion,
    List<Listener> listeners,
    List<HBaseProfile> hbaseProfiles,
    List<SaltProfile> saltProfiles,
    List<TableGroup> tableGroups,
    ResourceBudgets resources,
    @JsonProperty(required = false) M3AuthenticationConfiguration authentication,
    @JsonProperty(required = false) HealthListener health) {
  public RuntimeConfiguration {
    listeners = List.copyOf(listeners);
    hbaseProfiles = List.copyOf(hbaseProfiles);
    saltProfiles = List.copyOf(saltProfiles);
    tableGroups = List.copyOf(tableGroups);
  }

  public RuntimeConfiguration(int schemaVersion, List<Listener> listeners,
      List<HBaseProfile> hbaseProfiles, List<SaltProfile> saltProfiles,
      List<TableGroup> tableGroups, ResourceBudgets resources,
      M3AuthenticationConfiguration authentication) {
    this(schemaVersion, listeners, hbaseProfiles, saltProfiles, tableGroups, resources,
        authentication, null);
  }

  /** Source-compatible constructor for pre-M5 development configurations. */
  public RuntimeConfiguration(int schemaVersion, List<Listener> listeners,
      List<HBaseProfile> hbaseProfiles, List<SaltProfile> saltProfiles,
      List<TableGroup> tableGroups, ResourceBudgets resources) {
    this(schemaVersion, listeners, hbaseProfiles, saltProfiles, tableGroups, resources, null);
  }

  public InitializationConfiguration initialization() {
    return new InitializationConfiguration(schemaVersion, hbaseProfiles, saltProfiles, tableGroups);
  }

  public record Listener(String id, String bindHost, int port, String tableGroupId,
      @JsonProperty(required = false) Tls tls) {
    public Listener(String id, String bindHost, int port, String tableGroupId) {
      this(id, bindHost, port, tableGroupId, null);
    }
  }

  public record HealthListener(@JsonProperty(required = false) String bindHost, int port) {
    public HealthListener {
      if (bindHost == null || bindHost.equals("0.0.0.0")) {
        bindHost = "0.0.0.0";
      } else if (bindHost.equals("::") || bindHost.equals("[::]")) {
        bindHost = "::";
      } else {
        bindHost = ListenerAddress.parse(bindHost).connectionName();
      }
      if (port < 1 || port > 65_535) {
        throw new IllegalArgumentException("invalid health listener port");
      }
    }
  }

  /** Server-side TLS material is mounted from a trusted secret and never embedded in JSON. */
  public record Tls(String certificateFile, String privateKeyFile) {
    public Tls {
      certificateFile = requireAbsolutePath(certificateFile, "TLS certificate");
      privateKeyFile = requireAbsolutePath(privateKeyFile, "TLS private key");
      if (certificateFile.equals(privateKeyFile)) {
        throw new IllegalArgumentException("TLS certificate and private key references must differ");
      }
    }

    private static String requireAbsolutePath(String value, String name) {
      Objects.requireNonNull(value, name);
      if (value.length() > 4096 || value.codePoints().anyMatch(Character::isISOControl)) {
        throw new IllegalArgumentException(name + " path is invalid");
      }
      try {
        Path path = Path.of(value);
        if (!path.isAbsolute()) {
          throw new IllegalArgumentException(name + " must be an absolute mounted path");
        }
        return path.normalize().toString();
      } catch (InvalidPathException | SecurityException invalidPath) {
        throw new IllegalArgumentException(name + " path is invalid");
      }
    }
  }

  /** Request admission remains unqueued; Owner mutation waiting has a separate bounded lane. */
  public record ResourceBudgets(
      int maxConfigBytes,
      int maxConcurrentRequests,
      int requestDeadlineMs,
      int maxRpcBytes,
      int maxRequestBytes,
      int maxScannersPerTable,
      int maxQueuedRequests,
      @JsonProperty(required = false) int maxQueuedOwnerMutations) {
    public static final int DEFAULT_MAX_QUEUED_OWNER_MUTATIONS = 7;
    public static final int MAX_QUEUED_OWNER_MUTATIONS = 7;

    /** Jackson uses this creator so a missing optional primitive receives its documented default. */
    @JsonCreator
    public ResourceBudgets(
        @JsonProperty("max_config_bytes") int maxConfigBytes,
        @JsonProperty("max_concurrent_requests") int maxConcurrentRequests,
        @JsonProperty("request_deadline_ms") int requestDeadlineMs,
        @JsonProperty("max_rpc_bytes") int maxRpcBytes,
        @JsonProperty("max_request_bytes") int maxRequestBytes,
        @JsonProperty("max_scanners_per_table") int maxScannersPerTable,
        @JsonProperty("max_queued_requests") int maxQueuedRequests,
        @JsonProperty(value = "max_queued_owner_mutations", required = false)
            Integer maxQueuedOwnerMutations) {
      this(maxConfigBytes, maxConcurrentRequests, requestDeadlineMs, maxRpcBytes, maxRequestBytes,
          maxScannersPerTable, maxQueuedRequests,
          maxQueuedOwnerMutations == null
              ? DEFAULT_MAX_QUEUED_OWNER_MUTATIONS
              : maxQueuedOwnerMutations);
    }

  }
}
