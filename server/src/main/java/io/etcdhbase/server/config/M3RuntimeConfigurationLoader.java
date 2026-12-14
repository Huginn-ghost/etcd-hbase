package io.etcdhbase.server.config;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.config.StrictConfigurationJson;
import io.etcdhbase.core.lease.LeaseCostAdmission;
import java.io.InputStream;

/** Loads the explicit M3 activation file without resolving credentials or contacting HBase. */
public final class M3RuntimeConfigurationLoader {
  private final StrictConfigurationJson json = new StrictConfigurationJson();
  private final M3RuntimeConfiguration.ActivationProfile activationProfile;

  /** Production is the default; only trusted test wiring may select PUBLIC_TEST. */
  public M3RuntimeConfigurationLoader() {
    this(M3RuntimeConfiguration.ActivationProfile.PRODUCTION);
  }

  public M3RuntimeConfigurationLoader(M3RuntimeConfiguration.ActivationProfile activationProfile) {
    this.activationProfile = java.util.Objects.requireNonNull(activationProfile, "activationProfile");
  }

  public M3RuntimeConfiguration load(InputStream input) {
    var tree = json.read(input);
    if (tree instanceof ObjectNode object) {
      if (object.has("activation_profile")) {
        throw new IllegalArgumentException("activation_profile is controlled by trusted runtime code");
      }
      if (!object.has("result_window_retention_ms")) {
        object.put("result_window_retention_ms", java.time.Duration.ofMinutes(30).toMillis());
      } else if (!object.path("result_window_retention_ms").isIntegralNumber()) {
        throw new IllegalArgumentException("result_window_retention_ms must be an integer");
      }
      if (!object.has("read_cache_enabled")) object.put("read_cache_enabled", false);
      else if (object.path("read_cache_enabled").isBoolean() && object.path("read_cache_enabled").booleanValue()) {
        throw new M3RuntimeConfiguration.CacheActivationUnavailable();
      }
      if (!object.has("m4_lease_api_enabled")) object.put("m4_lease_api_enabled", false);
      else if (!object.path("m4_lease_api_enabled").isBoolean()) {
        throw new IllegalArgumentException("m4_lease_api_enabled must be a boolean");
      }
      boolean m4LeaseApiEnabled = object.path("m4_lease_api_enabled").booleanValue();
      object.put("activation_profile", (m4LeaseApiEnabled
          ? activationProfile : M3RuntimeConfiguration.ActivationProfile.PRODUCTION).name());
      if (!object.has("lease_min_ttl_seconds")) {
        if (m4LeaseApiEnabled) {
          throw new IllegalArgumentException("M4 Lease activation requires lease_min_ttl_seconds");
        }
        object.put("lease_min_ttl_seconds", 1);
      }
      if (!object.has("lease_clock_uncertainty_ms")) {
        if (m4LeaseApiEnabled) {
          throw new IllegalArgumentException("M4 Lease activation requires lease_clock_uncertainty_ms");
        }
        object.put("lease_clock_uncertainty_ms", 1_000);
      }
      if (!object.has("lease_clock_max_drift_ppm")) {
        if (m4LeaseApiEnabled) {
          throw new IllegalArgumentException("M4 Lease activation requires lease_clock_max_drift_ppm");
        }
        object.put("lease_clock_max_drift_ppm", 0);
      }
      if (!object.has("lease_maximum_bindings")) {
        if (m4LeaseApiEnabled) {
          throw new IllegalArgumentException("M4 Lease activation requires lease_maximum_bindings");
        }
        object.put("lease_maximum_bindings", LeaseCostAdmission.DEFAULT_LIMITS.maximumBindings());
      }
      if (!object.has("lease_maximum_key_bytes")) {
        if (m4LeaseApiEnabled) {
          throw new IllegalArgumentException("M4 Lease activation requires lease_maximum_key_bytes");
        }
        object.put("lease_maximum_key_bytes", LeaseCostAdmission.DEFAULT_LIMITS.maximumKeyBytes());
      }
      if (!object.has("lease_maximum_revoke_cost_bytes")) {
        if (m4LeaseApiEnabled) {
          throw new IllegalArgumentException("M4 Lease activation requires lease_maximum_revoke_cost_bytes");
        }
        object.put("lease_maximum_revoke_cost_bytes",
            LeaseCostAdmission.DEFAULT_LIMITS.maximumRevokeCostBytes());
      }
    }
    normalizeMemberAdvertisements(tree);
    return json.bind(tree, M3RuntimeConfiguration.class);
  }

  private static void normalizeMemberAdvertisements(com.fasterxml.jackson.databind.JsonNode tree) {
    if (!(tree instanceof ObjectNode object)) return;
    var advertisements = object.get("member_advertisements");
    if (advertisements == null || !advertisements.isArray()) return;
    for (var value : advertisements) {
      if (!(value instanceof ObjectNode advertisement)) continue;
      if (!advertisement.has("identity_from_assertion")) {
        advertisement.put("identity_from_assertion", false);
        continue;
      }
      normalizeAssertionBackedAdvertisement(advertisement);
    }
  }

  private static void normalizeAssertionBackedAdvertisement(ObjectNode advertisement) {
    var identity = advertisement.get("identity_from_assertion");
    if (identity == null || !identity.isBoolean() || !identity.booleanValue()) return;
    if (advertisement.has("member_id") || advertisement.has("incarnation")
        || advertisement.has("instance_id")) {
      throw new IllegalArgumentException(
          "assertion-backed advertisements cannot contain self-reported member identity");
    }
    // The strict record binder requires the primitive JSON integer; zero is only an absence sentinel.
    advertisement.put("incarnation", 0);
  }
}
