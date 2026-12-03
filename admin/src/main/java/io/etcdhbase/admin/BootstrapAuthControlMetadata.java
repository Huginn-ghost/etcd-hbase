package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.await;

import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.storage.HBaseAuthControlInitializer;
import io.etcdhbase.hbase.storage.HBaseAuthSessionStore;
import java.time.Duration;

/** Installs or validates the separately owned auth-control storage for bootstrap. */
final class BootstrapAuthControlMetadata {
  private static final Duration BOOTSTRAP_TIMEOUT = Duration.ofMinutes(2);

  private BootstrapAuthControlMetadata() {}

  static void initializeOrVerify(
      BootstrapAuthControlContext authControlContext, BootstrapRegistryRecord beforeAuthControl,
      RequestScope scope) throws Exception {
    if (beforeAuthControl.phase() == BootstrapRegistryPhase.METADATA_READY) {
      await(HBaseAuthControlInitializer.verifyExistingBinding(
          authControlContext.authControlAdministratorConnections(),
          authControlContext.authControlAdministratorIdentity(),
          authControlContext.binding(),
          scope), BOOTSTRAP_TIMEOUT);
    } else {
      await(HBaseAuthControlInitializer.initializeOrVerify(
          authControlContext.authControlAdministratorConnections(),
          authControlContext.authControlAdministratorIdentity(),
          authControlContext.binding(),
          scope), BOOTSTRAP_TIMEOUT);
    }
    HBaseAuthSessionStore authStore = await(HBaseAuthSessionStore.open(
        authControlContext.authControlConnections(),
        authControlContext.authControlIdentity(),
        authControlContext.binding(),
        scope), BOOTSTRAP_TIMEOUT);
    // A strong read validates the existing auth metadata without creating or resetting it.
    await(authStore.readRegistry(scope).toCompletableFuture(), BOOTSTRAP_TIMEOUT);
  }
}
