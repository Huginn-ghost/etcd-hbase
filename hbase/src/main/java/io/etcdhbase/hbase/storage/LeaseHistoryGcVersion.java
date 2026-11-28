package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.lease.LeaseBindingIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.codec.LeaseStateMessages;

/** A versioned Lease route; the last version at the inclusive safe sequence remains a baseline. */
record LeaseHistoryGcVersion(ByteKey route, long sequence) {
  static LeaseHistoryGcVersion decode(SystemRecordType type, SystemRecordEntry entry) {
    return switch (type) {
      case LEASE_STATE -> {
        var state = LeaseStateMessages.decode(entry.value());
        SystemRecordReferences.requireIdentity(entry.identity(),
            LeaseRecordIdentity.stateVersion(state.identity().leaseId(), state.sequence()));
        yield new LeaseHistoryGcVersion(LeaseRecordIdentity.routePrefix(state.identity().leaseId()),
            state.sequence());
      }
      case LEASE_BINDING -> {
        var binding = LeaseBindingMessages.decode(entry.value());
        var identity = new LeaseBindingIdentity(binding.identity().leaseId(), binding.identity().incarnation(),
            binding.key(), binding.sequence());
        SystemRecordReferences.requireIdentity(entry.identity(), identity.encode());
        yield new LeaseHistoryGcVersion(LeaseBindingIdentity.keyRoutePrefix(identity.leaseId(),
            identity.incarnation(), identity.key()), binding.sequence());
      }
      default -> throw new IllegalArgumentException("record is not versioned Lease history");
    };
  }
}
