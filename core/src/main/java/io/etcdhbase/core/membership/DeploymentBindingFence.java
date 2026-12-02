package io.etcdhbase.core.membership;

import java.util.Objects;

/** Exact durable binding version for consumers that publish or withdraw a member directory. */
public record DeploymentBindingFence(
    DeploymentBinding.Key key, long incarnation, long version) {

  public DeploymentBindingFence {
    Objects.requireNonNull(key, "key");
    if (incarnation < 1 || version < 1) {
      throw new IllegalArgumentException("deployment binding fence is invalid");
    }
  }

  public static DeploymentBindingFence from(DeploymentBinding binding) {
    Objects.requireNonNull(binding, "binding");
    return new DeploymentBindingFence(binding.key(), binding.incarnation(), binding.version());
  }

  /** True only for the same member incarnation and exact persisted version. */
  public boolean matches(DeploymentBinding binding) {
    return binding != null
        && key.equals(binding.key())
        && incarnation == binding.incarnation()
        && version == binding.version();
  }

  @Override
  public String toString() {
    return "DeploymentBindingFence[key=<redacted>, incarnation=" + incarnation
        + ", version=" + version + "]";
  }
}
