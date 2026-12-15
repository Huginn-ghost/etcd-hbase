package io.etcdhbase.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.protobuf.ByteString;
import etcdserverpb.AuthGrpc;
import etcdserverpb.KVGrpc;
import etcdserverpb.LeaseGrpc;
import etcdserverpb.WatchGrpc;
import mvccpb.Kv;
import org.junit.jupiter.api.Test;

class ProtocolDescriptorTest {
  @Test
  void preservesDefaultGrpcJavaServiceClassNames() {
    assertEquals("etcdserverpb.KV", KVGrpc.getServiceDescriptor().getName());
    assertEquals("etcdserverpb.Watch", WatchGrpc.getServiceDescriptor().getName());
    assertEquals("etcdserverpb.Lease", LeaseGrpc.getServiceDescriptor().getName());
    assertEquals("etcdserverpb.Auth", AuthGrpc.getServiceDescriptor().getName());
  }

  @Test
  void generatedKeyValueRoundTripsArbitraryBytesAndSignedInt64() throws Exception {
    var value = Kv.KeyValue.newBuilder()
        .setKey(ByteString.copyFrom(new byte[] {0, 1, -1, 42}))
        .setValue(ByteString.copyFrom(new byte[] {-128, 0, 127}))
        .setCreateRevision(Long.MAX_VALUE)
        .setModRevision(Long.MIN_VALUE + 1)
        .setVersion(7)
        .setLease(-9)
        .build();

    assertEquals(value, Kv.KeyValue.parseFrom(value.toByteArray()));
  }
}
