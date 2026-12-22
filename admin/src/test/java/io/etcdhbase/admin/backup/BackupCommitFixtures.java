package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.request.RequestScope;
import java.util.function.UnaryOperator;

final class BackupCommitFixtures {
  private BackupCommitFixtures() {}

  static CommitState readyState(ByteKey profile) {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(profile, 7).claimOwner("owner", 10, 100)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  static void mutate(CommitControlStore control, UnaryOperator<CommitState> transition) {
    try (var scope = RequestScope.withoutDeadline()) {
      var observed = control.read(scope).join().orElseThrow();
      assertTrue(control.compareAndSet(observed, transition.apply(observed.state()), scope).join());
    }
  }
}
