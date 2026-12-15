package io.etcdhbase.server.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class M3RuntimeConfigurationTest {
  @Test
  void resultWindowDefaultsToThirtyMinutesAndAcceptsOnlyBoundedExplicitDurations() {
    assertEquals(1_800_000L, load(valid()).resultWindowRetentionMs());
    String configured = valid().replace("\"pin_lease_ms\":60000",
        "\"pin_lease_ms\":60000,\"result_window_retention_ms\":3600000");
    assertEquals(3_600_000L, load(configured).resultWindowRetentionMs());
    assertThrows(IllegalArgumentException.class,
        () -> load(configured.replace("3600000", "0")));
    assertThrows(IllegalArgumentException.class,
        () -> load(configured.replace("3600000", "2592000001")));
  }

  @Test
  void checkedInDevelopmentExamplesAgreeOnTableGroupAndPinConfiguration() throws Exception {
    Path examples = Path.of("..", "config", "examples", "m3");
    try (var input = Files.newInputStream(examples.resolve("activation.json"));
         var serverInput = Files.newInputStream(examples.resolve("server.json"));
         var initialInput = Files.newInputStream(examples.resolve("initialize.json"))) {
      var activation = new M3RuntimeConfigurationLoader().load(input);
      var server = new RuntimeConfigurationLoader().load(serverInput, Map.of());
      var initial = new io.etcdhbase.admin.config.InitializationConfigurationLoader().load(initialInput);
      var runtimePlan = io.etcdhbase.admin.TableGroupPlanFactory.create(server.initialization(), "local", null);
      var initialPlan = io.etcdhbase.admin.TableGroupPlanFactory.create(initial, "local", null);
      assertEquals(initialPlan.fingerprint(), runtimePlan.fingerprint());
      assertEquals(2, activation.pinConfiguration().shardCount());
      assertEquals(16, activation.pinConfiguration().slotsPerShard());
      assertEquals(60_000, activation.pinConfiguration().leaseMillis());
      assertEquals(1_572_864, activation.maxEtcdRequestBytes());
    }
  }

  @Test
  void m4ExampleUsesExplicitLeaseTimingInputs() throws Exception {
    Path example = Path.of("..", "config", "examples", "m4", "activation.json");
    try (var input = Files.newInputStream(example)) {
      var activation = new M3RuntimeConfigurationLoader(
          M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST).load(input);
      assertTrue(activation.m4LeaseApiEnabled());
      assertEquals(M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST, activation.activationProfile());
      assertEquals(5, activation.leaseMinTtlSeconds());
      assertEquals(1_000, activation.leaseClockUncertaintyMs());
      assertEquals(1_000, activation.leaseClockMaxDriftPpm());
      assertEquals(1_024, activation.leaseCostLimits().maximumBindings());
      assertEquals(4L << 20, activation.leaseCostLimits().maximumKeyBytes());
      assertEquals(32L << 20, activation.leaseCostLimits().maximumRevokeCostBytes());
      assertFalse(activation.readCacheEnabled());
    }
  }

  @Test
  void productionLoaderKeepsTheTrustedProfileAndCannotBeOverriddenByJson() throws Exception {
    Path example = Path.of("..", "config", "examples", "m4", "activation.json");
    String enabled = Files.readString(example);
    assertEquals(M3RuntimeConfiguration.ActivationProfile.PRODUCTION, load(enabled).activationProfile());
    assertTrue(load(enabled).m4LeaseApiEnabled());
    String selfDeclaredProfile = enabled.replace("\"m4_lease_api_enabled\": true,",
        "\"activation_profile\": \"PUBLIC_TEST\",\n  \"m4_lease_api_enabled\": true,");
    assertThrows(IllegalArgumentException.class, () -> load(selfDeclaredProfile));
  }

  @Test
  void publicTestProfileDoesNotChangeOrdinaryM3RuntimeConfiguration() throws Exception {
    Path example = Path.of("..", "config", "examples", "m3", "activation.json");
    try (var input = Files.newInputStream(example)) {
      var activation = new M3RuntimeConfigurationLoader(
          M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST).load(input);
      assertFalse(activation.m4LeaseApiEnabled());
      assertEquals(M3RuntimeConfiguration.ActivationProfile.PRODUCTION, activation.activationProfile());
    }
  }

  @Test
  void acceptsAnExplicitUnsignedStableMemberIdentityAndPinConfiguration() {
    var configuration = load(valid());
    assertFalse(configuration.readCacheEnabled());
    assertEquals(Long.MIN_VALUE, configuration.memberIdBits());
    assertEquals(2, configuration.pinConfiguration().shardCount());
    assertEquals(16, configuration.pinConfiguration().slotsPerShard());
    assertEquals(60_000, configuration.pinConfiguration().leaseMillis());
  }

  @Test
  void acceptsAssertionBackedAdvertisementWithoutSelfReportedIdentity() {
    String advertisement = "{\"table_group_id\":\"group-a\",\"client_urls\":[\"https://127.0.0.1:2379\"],"
        + "\"permissions\":[\"read\",\"write\"],\"binding_ttl_millis\":60000,"
        + "\"identity_from_assertion\":true}";
    var configured = load(dynamicOwnerConfiguration(advertisement));
    var parsed = configured.memberAdvertisements().getFirst();
    assertTrue(parsed.identityFromAssertion());
    assertNull(parsed.memberId());
    assertEquals(0L, parsed.incarnation());
    assertNull(parsed.instanceId());
    assertThrows(IllegalArgumentException.class, () -> load(dynamicOwnerConfiguration(
        advertisement.replace("\"identity_from_assertion\":true}",
            "\"identity_from_assertion\":true,\"member_id\":\"7\"}"))));
    assertThrows(IllegalArgumentException.class, () -> load(dynamicOwnerConfiguration(
        advertisement.replace(",\"identity_from_assertion\":true", ""))));
    assertThrows(IllegalArgumentException.class,
        () -> load(dynamicOwnerConfiguration(advertisement, false)));
  }

  @Test
  void acceptsStaticOwnerPeersWithoutDynamicIdentitySettings() {
    var configuration = load(staticOwnerConfiguration());

    assertEquals("owner-one", configuration.ownerInstanceId());
    assertEquals(1, configuration.ownerForwarding().peers().size());
    assertNull(configuration.ownerForwarding().identity());
  }

  @Test
  void acceptsExplicitStaticPeerMemberIdAndMatchingTlsSan() {
    String explicit = staticOwnerConfiguration().replace(
        "\"peer_identity\":\"owner-one.example\"",
        "\"peer_identity\":\"owner-one.example\",\"member_id\":\"42\"");
    var configuredPeer = load(explicit).ownerForwarding().peers().getFirst();
    assertEquals("42", configuredPeer.memberId());
    assertEquals(OptionalLong.of(42), configuredPeer.statusMemberId());

    String matchingSan = explicit.replace("owner-one.example", "m42.owner-one.example");
    assertEquals(OptionalLong.of(42), load(matchingSan)
        .ownerForwarding().peers().getFirst().statusMemberId());

    String maximumUnsignedId = explicit.replace("\"member_id\":\"42\"",
        "\"member_id\":\"18446744073709551615\"");
    assertEquals(OptionalLong.of(-1), load(maximumUnsignedId)
        .ownerForwarding().peers().getFirst().statusMemberId());
  }

  @Test
  void rejectsInvalidDuplicateAndConflictingExplicitOwnerMemberIds() {
    String explicit = staticOwnerConfiguration().replace(
        "\"peer_identity\":\"owner-one.example\"",
        "\"peer_identity\":\"owner-one.example\",\"member_id\":\"42\"");
    for (String invalidMemberId : List.of("0", "01", "18446744073709551616")) {
      String invalid = explicit.replace("\"member_id\":\"42\"",
          "\"member_id\":\"" + invalidMemberId + "\"");
      assertThrows(IllegalArgumentException.class, () -> load(invalid));
    }

    String conflictingSan = explicit.replace("owner-one.example", "m41.owner-one.example");
    assertThrows(IllegalArgumentException.class, () -> load(conflictingSan));

    var duplicateIds = List.of(
        new M3RuntimeConfiguration.OwnerPeer("owner-one", "127.0.0.1", 2380,
            "owner-one.example", "42"),
        new M3RuntimeConfiguration.OwnerPeer("owner-two", "127.0.0.2", 2381,
            "owner-two.example", "42"));
    assertThrows(IllegalArgumentException.class,
        () -> new M3RuntimeConfiguration.OwnerForwardingSettings(
            "127.0.0.1", 2380, "/owner/tls.crt", "/owner/tls.key", "/owner/ca.crt", duplicateIds));

    var sanConflict = List.of(
        new M3RuntimeConfiguration.OwnerPeer("explicit", "127.0.0.1", 2380,
            "owner-explicit.example", "42"),
        new M3RuntimeConfiguration.OwnerPeer("legacy", "127.0.0.2", 2381,
            "m42.owner-legacy.example"));
    assertThrows(IllegalArgumentException.class,
        () -> new M3RuntimeConfiguration.OwnerForwardingSettings(
            "127.0.0.1", 2380, "/owner/tls.crt", "/owner/tls.key", "/owner/ca.crt", sanConflict));
  }

  @Test
  void keepsLegacyStaticAdvertisementFieldsAndDefaultsNewIdentityFlagToFalse() {
    String advertisement = "{\"table_group_id\":\"group-a\",\"member_id\":\"7\","
        + "\"incarnation\":1,\"instance_id\":\"member-7\","
        + "\"client_urls\":[\"https://127.0.0.1:2379\"],"
        + "\"permissions\":[\"read\",\"write\"],\"binding_ttl_millis\":60000}";
    var parsed = load(withAdvertisements(advertisement)).memberAdvertisements().getFirst();
    assertFalse(parsed.identityFromAssertion());
    assertEquals("7", parsed.memberId());
    assertEquals(1L, parsed.incarnation());
    assertEquals("member-7", parsed.instanceId());
  }

  @Test
  void cacheDefaultsOffAndCannotBeEnabledWithoutIdentityLifecycleProof() {
    assertFalse(load(valid()).readCacheEnabled());
    assertFalse(load(valid()).m4LeaseApiEnabled());
    assertFalse(load(valid().replace("\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"read_cache_enabled\":false"))
        .readCacheEnabled());
    var enabled = assertThrows(M3RuntimeConfiguration.CacheActivationUnavailable.class, () -> load(valid().replace(
        "\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"read_cache_enabled\":true")));
    assertTrue(enabled.getMessage().contains("identity lifecycle"));
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(valid().replace(
        "\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"read_cache_enabled\":null")));
    assertThrows(IllegalArgumentException.class, () -> load(valid().replace(
        "\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"read_cache_enabled\":\"true\"")));
    assertThrows(IllegalArgumentException.class, () -> load(valid().replace(
        "\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"m4_lease_api_enabled\":null")));
    assertThrows(IllegalArgumentException.class, () -> load(valid().replace(
        "\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"m4_lease_api_enabled\":\"false\"")));
  }

  @Test
  void m4ActivationRequiresExplicitMinimumTtlAndClockBounds() {
    String enabled = valid().replace("\"pin_lease_ms\":60000",
        "\"pin_lease_ms\":60000,\"m4_lease_api_enabled\":true");
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(enabled));
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(enabled.replace(
        "\"m4_lease_api_enabled\":true", "\"m4_lease_api_enabled\":true,\"lease_min_ttl_seconds\":5")));
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(valid().replace(
        "\"pin_lease_ms\":60000", "\"pin_lease_ms\":60000,\"m4_lease_api_enabled\":true,"
            + "\"lease_min_ttl_seconds\":5,\"lease_clock_uncertainty_ms\":1,"
            + "\"lease_clock_max_drift_ppm\":0")));
  }

  @Test
  void m4MemoryMinimumIncludesGatewayOwnerAndRecoveryReservations() {
    long minimum = M3MemoryReservations.minimumLeaseMemory(1, 1_572_864);
    assertEquals(368_082_944L, minimum);
    String enabled = valid().replace("\"pin_lease_ms\":60000",
        "\"pin_lease_ms\":60000,\"m4_lease_api_enabled\":true,"
            + "\"lease_min_ttl_seconds\":5,\"lease_clock_uncertainty_ms\":1000,"
            + "\"lease_clock_max_drift_ppm\":1000,\"lease_maximum_bindings\":1024,"
            + "\"lease_maximum_key_bytes\":4194304,\"lease_maximum_revoke_cost_bytes\":33554432");
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(enabled.replace("536870912", "268435456")));
    assertThrows(IllegalArgumentException.class,
        () -> loadPublicTest(enabled.replace("536870912", Long.toString(minimum - 1))));
    assertEquals(minimum, loadPublicTest(enabled.replace("536870912", Long.toString(minimum))).memoryBytes());
    assertEquals(268_435_456L, load(valid().replace("536870912", "268435456")).memoryBytes());
  }

  @Test
  void m4ActivationRequiresExplicitLeaseRevocationLimits() {
    String enabled = valid().replace("\"pin_lease_ms\":60000",
        "\"pin_lease_ms\":60000,\"m4_lease_api_enabled\":true,"
            + "\"lease_min_ttl_seconds\":5,\"lease_clock_uncertainty_ms\":1000");
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(enabled));
    String withClockRate = enabled.replace("\"lease_clock_uncertainty_ms\":1000",
        "\"lease_clock_uncertainty_ms\":1000,\"lease_clock_max_drift_ppm\":1000");
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(withClockRate));
    for (String field : new String[] {"lease_maximum_bindings", "lease_maximum_key_bytes",
        "lease_maximum_revoke_cost_bytes"}) {
      String withOneLimit = withClockRate.replace("\"lease_clock_max_drift_ppm\":1000",
          "\"lease_clock_max_drift_ppm\":1000,\"" + field + "\":1");
      assertThrows(IllegalArgumentException.class, () -> loadPublicTest(withOneLimit));
    }
    assertThrows(IllegalArgumentException.class, () -> loadPublicTest(withClockRate.replace(
        "\"lease_clock_max_drift_ppm\":1000",
        "\"lease_clock_max_drift_ppm\":1000,\"lease_maximum_bindings\":1025,"
            + "\"lease_maximum_key_bytes\":4194304,\"lease_maximum_revoke_cost_bytes\":33554432")));
  }

  @Test
  void rejectsInvalidIdentityLeaseAndMemoryWithoutSupplyingDefaults() {
    for (String invalid : new String[] {
        valid().replace("9223372036854775808", "0"),
        valid().replace("9223372036854775808", "18446744073709551616"),
        valid().replace("\"heartbeat_ms\":1000", "\"heartbeat_ms\":4000"),
        valid().replace("\"memory_bytes\":536870912", "\"memory_bytes\":1"),
        valid().replace("\"pin_shards\":2", "\"pin_shards\":0"),
        valid().replace(",\"startup_timeout_ms\":30000", "")}) {
      assertThrows(IllegalArgumentException.class, () -> load(invalid));
    }
  }

  private static M3RuntimeConfiguration load(String json) {
    return new M3RuntimeConfigurationLoader()
        .load(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
  }

  private static M3RuntimeConfiguration loadPublicTest(String json) {
    return new M3RuntimeConfigurationLoader(M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST)
        .load(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
  }

  private static String valid() {
    return "{\"member_id\":\"9223372036854775808\",\"owner_lease_ms\":6000,"
        + "\"heartbeat_ms\":1000,\"startup_timeout_ms\":30000,\"shutdown_timeout_ms\":30000,"
        + "\"memory_bytes\":536870912,\"max_etcd_request_bytes\":1572864,"
        + "\"pin_shards\":2,\"pin_slots_per_shard\":16,\"pin_lease_ms\":60000}";
  }

  private static String withAdvertisements(String advertisement) {
    return valid().replace("}", ",\"member_advertisements\":[" + advertisement + "]}");
  }

  private static String dynamicOwnerConfiguration(String advertisement) {
    return dynamicOwnerConfiguration(advertisement, true);
  }

  private static String dynamicOwnerConfiguration(String advertisement, boolean includeIdentity) {
    String ownerForwarding = "\"owner_forwarding\":{\"bind_host\":\"0.0.0.0\",\"port\":2380,"
        + "\"certificate_file\":\"/owner/tls.crt\",\"private_key_file\":\"/owner/tls.key\","
        + "\"trusted_ca_file\":\"/owner/ca.crt\",\"peers\":[]"
        + (includeIdentity ? ",\"identity\":{"
            + "\"assertion_directory\":\"/owner/assertions\","
            + "\"issuer_public_key_file\":\"/issuer/issuer.pub\","
            + "\"pod_uid_environment_variable\":\"POD_UID\","
            + "\"pod_address_environment_variable\":\"POD_IP\"}" : "") + "}";
    return valid().replace("}", "," + ownerForwarding
        + ",\"member_advertisements\":[" + advertisement + "]}");
  }

  private static String staticOwnerConfiguration() {
    String ownerForwarding = "\"owner_instance_id\":\"owner-one\","
        + "\"owner_forwarding\":{\"bind_host\":\"127.0.0.1\",\"port\":2380,"
        + "\"certificate_file\":\"/owner/tls.crt\",\"private_key_file\":\"/owner/tls.key\","
        + "\"trusted_ca_file\":\"/owner/ca.crt\",\"peers\":[{"
        + "\"instance_id\":\"owner-one\",\"host\":\"127.0.0.1\",\"port\":2380,"
        + "\"peer_identity\":\"owner-one.example\"}]}";
    return valid().replace("}", "," + ownerForwarding + "}");
  }

}
