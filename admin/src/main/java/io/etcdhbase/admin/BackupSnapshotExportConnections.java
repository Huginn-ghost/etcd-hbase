package io.etcdhbase.admin;

import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.hbase.api.HBaseUserContext;
import io.etcdhbase.spi.identity.AuthenticationScope;
import java.util.Objects;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.security.User;

/** Narrow package bridge to the configured management identity used by the backup command. */
public final class BackupSnapshotExportConnections {
  private BackupSnapshotExportConnections() {}

  @FunctionalInterface
  public interface Action<T> {
    T run(Connection connection, User user, Configuration configuration) throws Exception;
  }

  public static <T> T withManagementIdentity(InitializationConfiguration initialization,
      BootstrapOperatorConfiguration operator, M3TableGroupPlan plan, Action<T> action)
      throws Exception {
    Objects.requireNonNull(initialization, "initialization");
    Objects.requireNonNull(operator, "operator");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(action, "action");
    var scope = new AuthenticationScope(plan.source().tableGroupId(),
        plan.source().hbaseProfile().id());
    try (BootstrapOperatorConnections.OwnedSync owned = BootstrapOperatorConnections.openSync(
        initialization, operator, operator.management(), scope)) {
      HBaseUserContext userContext = owned.user();
      return action.run(owned.connection(), userContext.user(), owned.connection().getConfiguration());
    }
  }
}
