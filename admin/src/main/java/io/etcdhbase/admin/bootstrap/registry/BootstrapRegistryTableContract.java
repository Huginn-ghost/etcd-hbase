package io.etcdhbase.admin.bootstrap.registry;

/** Required descriptor contract for the externally provisioned registry table. */
public record BootstrapRegistryTableContract(
    String family, String qualifier, int maxVersions, int ttlSeconds, String durability) {
  public static final String REQUIRED_FAMILY = "b";
  public static final String REQUIRED_QUALIFIER = "r";
  public static final int REQUIRED_MAX_VERSIONS = 1;
  public static final int NO_TTL_SECONDS = -1;
  public static final String REQUIRED_DURABILITY = "SYNC_WAL";

  public BootstrapRegistryTableContract {
    if (!REQUIRED_FAMILY.equals(family)
        || !REQUIRED_QUALIFIER.equals(qualifier)
        || maxVersions != REQUIRED_MAX_VERSIONS
        || ttlSeconds != NO_TTL_SECONDS
        || !REQUIRED_DURABILITY.equals(durability)) {
      throw new IllegalArgumentException("bootstrap registry descriptor contract is fixed");
    }
  }

  public static BootstrapRegistryTableContract required() {
    return new BootstrapRegistryTableContract(
        REQUIRED_FAMILY,
        REQUIRED_QUALIFIER,
        REQUIRED_MAX_VERSIONS,
        NO_TTL_SECONDS,
        REQUIRED_DURABILITY);
  }
}
