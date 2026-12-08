package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.DeploymentBindingKeyCodec;
import io.etcdhbase.hbase.codec.DeploymentBindingMessages;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Strong-read, exact-CAS adapter for the descriptor-gated deployment-binding record domain. */
public final class HBaseDeploymentBindingStore implements DeploymentBindingStore {
  private final HBaseSystemRecordStore records;
  private final String tableGroupId;

  public HBaseDeploymentBindingStore(HBaseSystemRecordStore records) {
    this.records = Objects.requireNonNull(records, "records");
    records.requireDeploymentBindings();
    this.tableGroupId = records.tableGroupId();
  }

  public static CompletableFuture<HBaseDeploymentBindingStore> open(
      HBaseConnectionFactory factory,
      AuthorizedBackendIdentity identity,
      SystemTableBinding binding,
      RequestScope scope) {
    return HBaseSystemRecordStore.open(factory, identity, binding, scope)
        .thenCombine(HBaseCommitControlStore.open(factory, identity, binding, scope),
            (records, control) -> {
              records.installBackupWriterControl(control);
              return new HBaseDeploymentBindingStore(records);
            });
  }

  @Override
  public CompletableFuture<Optional<DeploymentBinding>> read(
      DeploymentBinding.Key key, RequestScope scope) {
    requireKey(key, scope);
    ByteKey identity = DeploymentBindingKeyCodec.encode(key);
    return records.read(SystemRecordType.DEPLOYMENT_BINDING, identity, scope)
        .thenApply(value -> value.map(encoded -> decode(key, encoded)));
  }

  @Override
  public CompletableFuture<Boolean> compareAndSet(
      DeploymentBinding.Key key,
      Optional<DeploymentBinding> expected,
      DeploymentBinding replacement,
      RequestScope scope) {
    requireKey(key, scope);
    Objects.requireNonNull(expected, "expected");
    Objects.requireNonNull(replacement, "replacement");
    requireBindingKey(key, replacement);
    expected.ifPresent(binding -> requireBindingKey(key, binding));

    ByteKey identity = DeploymentBindingKeyCodec.encode(key);
    Optional<ByteKey> expectedValue = expected.map(HBaseDeploymentBindingStore::encode);
    ByteKey replacementValue = encode(replacement);
    return records.compareAndSet(SystemRecordType.DEPLOYMENT_BINDING, identity,
        expectedValue, replacementValue, scope);
  }

  private void requireKey(DeploymentBinding.Key key, RequestScope scope) {
    Objects.requireNonNull(key, "key");
    Objects.requireNonNull(scope, "scope");
    if (!tableGroupId.equals(key.tableGroupId())) {
      throw new IllegalArgumentException(
          "deployment binding key belongs to a different table group");
    }
  }

  private static void requireBindingKey(DeploymentBinding.Key key, DeploymentBinding binding) {
    if (!key.equals(binding.key())) {
      throw new IllegalArgumentException("deployment binding value does not match its key");
    }
  }

  private static DeploymentBinding decode(DeploymentBinding.Key key, ByteKey encoded) {
    DeploymentBinding binding = DeploymentBindingMessages.decode(encoded.bytes());
    requireBindingKey(key, binding);
    return binding;
  }

  private static ByteKey encode(DeploymentBinding binding) {
    return ByteKey.copyOf(DeploymentBindingMessages.encode(binding));
  }
}
