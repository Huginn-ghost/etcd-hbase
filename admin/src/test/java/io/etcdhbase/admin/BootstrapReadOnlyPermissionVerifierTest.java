package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hbase.client.security.SecurityCapability;
import org.junit.jupiter.api.Test;

class BootstrapReadOnlyPermissionVerifierTest {
  @Test
  void requiresReliableAuthorizationCapabilityEvidence() {
    List<List<SecurityCapability>> invalidEvidence =
        Arrays.asList(
            null,
            List.of(),
            List.of(SecurityCapability.SIMPLE_AUTHENTICATION),
            List.of(SecurityCapability.CELL_AUTHORIZATION),
            Arrays.asList(SecurityCapability.AUTHORIZATION, null));

    for (List<SecurityCapability> capabilities : invalidEvidence) {
      var failure =
          assertThrows(
              BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.class,
              () -> BootstrapReadOnlyPermissionVerifier.verifySecurityCapabilities(capabilities));
      assertEquals(
          BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
          failure.reason());
    }
  }

  @Test
  void continuesToRejectCellAuthorizationWhenAuthorizationIsReported() {
    var failure =
        assertThrows(
            BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.class,
            () ->
                BootstrapReadOnlyPermissionVerifier.verifySecurityCapabilities(
                    List.of(
                        SecurityCapability.AUTHORIZATION,
                        SecurityCapability.CELL_AUTHORIZATION)));

    assertEquals(
        BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
        failure.reason());
  }

  @Test
  void acceptsExplicitAuthorizationWithoutCellAuthorization() {
    assertDoesNotThrow(
        () ->
            BootstrapReadOnlyPermissionVerifier.verifySecurityCapabilities(
                List.of(SecurityCapability.AUTHORIZATION)));
  }
}
