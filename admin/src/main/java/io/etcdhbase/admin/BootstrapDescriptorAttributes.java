package io.etcdhbase.admin;

import org.apache.hadoop.hbase.client.TableDescriptor;

/** Shared names for the immutable J55 bootstrap identity stored in every physical descriptor. */
final class BootstrapDescriptorAttributes {
  static final String FORMAT_VERSION = "etcdhbase.bootstrap.format-version";
  static final String TARGET_PROFILE_ID = "etcdhbase.bootstrap.target-profile-id";
  static final String GENERATION = "etcdhbase.bootstrap.generation";
  static final String PLAN_DIGEST = "etcdhbase.bootstrap.plan-digest";
  static final String OPERATION_ID = "etcdhbase.bootstrap.operation-id";
  static final String CURRENT_FORMAT_VERSION = "1";

  private BootstrapDescriptorAttributes() {}

  static boolean hasAny(TableDescriptor descriptor) {
    return descriptor.getValue(FORMAT_VERSION) != null
        || descriptor.getValue(TARGET_PROFILE_ID) != null
        || descriptor.getValue(GENERATION) != null
        || descriptor.getValue(PLAN_DIGEST) != null
        || descriptor.getValue(OPERATION_ID) != null;
  }
}
