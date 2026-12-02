package io.etcdhbase.hbase.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import org.junit.jupiter.api.Test;

class DeploymentBindingKeyCodecTest {
  @Test
  void scopesStableMemberRowsByTrustDomainGroupAndMemberId() {
    var key = new DeploymentBinding.Key("trust-a", "group-a", 42);

    assertEquals(DeploymentBindingKeyCodec.encode(key), DeploymentBindingKeyCodec.encode(
        new DeploymentBinding.Key("trust-a", "group-a", 42)));
    assertNotEquals(DeploymentBindingKeyCodec.encode(key), DeploymentBindingKeyCodec.encode(
        new DeploymentBinding.Key("trust-b", "group-a", 42)));
    assertNotEquals(DeploymentBindingKeyCodec.encode(key), DeploymentBindingKeyCodec.encode(
        new DeploymentBinding.Key("trust-a", "group-b", 42)));
    assertNotEquals(DeploymentBindingKeyCodec.encode(key), DeploymentBindingKeyCodec.encode(
        new DeploymentBinding.Key("trust-a", "group-a", 43)));
  }

  @Test
  void routesTheBindingIdentityThroughTheDedicatedSystemRecordType() {
    var key = new DeploymentBinding.Key("trust-a", "group-a", 42);
    ByteKey identity = DeploymentBindingKeyCodec.encode(key);
    var rowCodec = new SystemRecordKeyCodec(new HashSaltStrategy());
    byte[] row = rowCodec.encode(SystemRecordType.DEPLOYMENT_BINDING, identity);

    var decoded = rowCodec.decode(row);
    assertEquals(36, SystemRecordType.DEPLOYMENT_BINDING.id());
    assertEquals(SystemRecordType.DEPLOYMENT_BINDING, decoded.type());
    assertEquals(identity, decoded.identity());
    assertEquals(SystemRecordType.DEPLOYMENT_BINDING,
        SystemRecordType.fromId(SystemRecordType.DEPLOYMENT_BINDING.id()));
  }
}
