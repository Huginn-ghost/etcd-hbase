package io.etcdhbase.hbase.storage;

import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.RegionInfo;

/** Provisions auth-control storage and verifies its persisted physical binding before use. */
public final class HBaseAuthControlInitializer {
  private HBaseAuthControlInitializer() {}

  /**
   * Fresh-only bootstrap using an independently authorized operator identity. Existing tables are
   * never adopted, rewritten, or deleted; an uncertain create result must be inspected by the
   * caller before retrying this operation.
   */
  public static CompletableFuture<Void> initializeFresh(
      HBaseConnectionFactory connections, AuthorizedBackendIdentity operatorIdentity,
      AuthControlBinding binding, RequestScope scope) {
    return initialize(connections, operatorIdentity, binding, scope, false);
  }

  /**
   * Bootstrap/re-entry initialization. An existing table or an uncertain create result is accepted
   * only after a descriptor read confirms the exact auth-control binding.
   */
  public static CompletableFuture<Void> initializeOrVerify(
      HBaseConnectionFactory connections, AuthorizedBackendIdentity operatorIdentity,
      AuthControlBinding binding, RequestScope scope) {
    return initialize(connections, operatorIdentity, binding, scope, true);
  }

  /** Verifies an existing auth-control table without creating it when it is missing. */
  public static CompletableFuture<Void> verifyExistingBinding(
      HBaseConnectionFactory connections,
      AuthorizedBackendIdentity operatorIdentity,
      AuthControlBinding binding,
      RequestScope scope) {
    Objects.requireNonNull(connections, "connections");
    Objects.requireNonNull(operatorIdentity, "operatorIdentity");
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(scope, "scope");
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, operatorIdentity)
        .thenCompose(connection -> verifyExisting(connection.getAdmin(), binding, scope));
  }

  private static CompletableFuture<Void> initialize(
      HBaseConnectionFactory connections, AuthorizedBackendIdentity operatorIdentity,
      AuthControlBinding binding, RequestScope scope, boolean acceptExisting) {
    Objects.requireNonNull(connections, "connections");
    Objects.requireNonNull(operatorIdentity, "operatorIdentity");
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(scope, "scope");
    var request = new HBaseRequestContext(scope);
    return request.borrowConnection(connections, operatorIdentity).thenCompose(connection ->
        initializeWithAdmin(connection.getAdmin(), binding, scope, acceptExisting));
  }

  private static CompletableFuture<Void> initializeWithAdmin(
      AsyncAdmin admin, AuthControlBinding binding, RequestScope scope, boolean acceptExisting) {
    return HBaseRequestCompletion.startRequest(scope, () -> admin.tableExists(binding.table()))
        .thenCompose(exists -> {
          if (exists) {
            return acceptExisting
                ? verifyExisting(admin, binding, scope)
                : CompletableFuture.failedFuture(new IllegalStateException(
                    "auth-control table already exists; fresh initialization was refused"));
          }
          return createAndVerify(admin, binding, scope, acceptExisting);
        });
  }

  private static CompletableFuture<Void> createAndVerify(
      AsyncAdmin admin, AuthControlBinding binding, RequestScope scope, boolean acceptExisting) {
    byte[][] splits = binding.splitKeys().toArray(byte[][]::new);
    CompletableFuture<Void> create = HBaseRequestCompletion.startRequest(
        scope, () -> admin.createTable(binding.descriptor(), splits));
    return create.handle((ignored, failure) -> failure).thenCompose(failure -> {
      if (failure == null) return verifyExisting(admin, binding, scope);
      if (!acceptExisting) return CompletableFuture.failedFuture(failure);
      return verifyAfterUnknownCreate(admin, binding, scope, failure);
    });
  }

  private static CompletableFuture<Void> verifyAfterUnknownCreate(
      AsyncAdmin admin, AuthControlBinding binding, RequestScope scope, Throwable failure) {
    return verifyExisting(admin, binding, scope).handle((ignored, verifyFailure) -> {
      if (verifyFailure == null) return null;
      Throwable createFailure = unwrap(failure);
      Throwable descriptorFailure = unwrap(verifyFailure);
      if (createFailure != descriptorFailure) createFailure.addSuppressed(descriptorFailure);
      throw new CompletionException(createFailure);
    });
  }

  private static CompletableFuture<Void> verifyExisting(
      AsyncAdmin admin, AuthControlBinding binding, RequestScope scope) {
    return HBaseRequestCompletion.startRequest(scope, () -> admin.tableExists(binding.table()))
        .thenCompose(exists -> {
          if (!exists) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                "auth-control table is missing after initialization"));
          }
          return verifyDescriptorAndRegions(admin, binding, scope);
        });
  }

  private static CompletableFuture<Void> verifyDescriptorAndRegions(
      AsyncAdmin admin, AuthControlBinding binding, RequestScope scope) {
    return HBaseRequestCompletion.startRequest(scope, () -> admin.getDescriptor(binding.table()))
        .thenCompose(descriptor -> {
          binding.validate(descriptor);
          return HBaseRequestCompletion.startRequest(scope, () -> admin.getRegions(binding.table()))
              .thenAccept(regions -> requireInitialRegions(binding, regions));
        });
  }

  /**
   * Requires the configured salt boundaries to remain in the primary regions. Split parents and
   * secondary replicas do not describe additional live key ranges; extra operational splits are
   * valid as long as the original salt boundaries remain present.
   */
  static void requireInitialRegions(
      AuthControlBinding binding, List<RegionInfo> regions) {
    List<RegionInfo> ordered = livePrimaryRegions(regions);
    List<byte[]> expectedStarts = new ArrayList<>();
    expectedStarts.add(new byte[0]);
    expectedStarts.addAll(binding.splitKeys());
    List<RegionInfo> uniqueRanges = contiguousUniqueRanges(ordered);
    requireCompleteRanges(uniqueRanges);
    requireSaltBoundaries(uniqueRanges, expectedStarts);
  }

  private static List<RegionInfo> livePrimaryRegions(List<RegionInfo> regions) {
    if (regions == null || regions.isEmpty()) {
      throw invalidRegions();
    }
    List<RegionInfo> ordered = new ArrayList<>(regions.size());
    for (RegionInfo region : regions) {
      if (region == null) {
        throw invalidRegions();
      }
      if (region.getReplicaId() == 0 && !region.isSplitParent()) {
        ordered.add(region);
      }
    }
    if (ordered.isEmpty()) {
      throw invalidRegions();
    }
    ordered.sort(Comparator.comparing(RegionInfo::getStartKey, Arrays::compareUnsigned));
    return ordered;
  }

  private static List<RegionInfo> contiguousUniqueRanges(List<RegionInfo> ordered) {
    List<RegionInfo> uniqueRanges = new ArrayList<>();
    for (RegionInfo region : ordered) {
      if (!uniqueRanges.isEmpty()) {
        RegionInfo previous = uniqueRanges.get(uniqueRanges.size() - 1);
        if (Arrays.equals(previous.getStartKey(), region.getStartKey())
            && Arrays.equals(previous.getEndKey(), region.getEndKey())) {
          // Duplicate entries for the same range do not add another physical boundary.
          continue;
        }
        if (previous.getEndKey().length == 0
            || !Arrays.equals(previous.getEndKey(), region.getStartKey())) {
          throw invalidRegions();
        }
      }
      uniqueRanges.add(region);
    }
    return uniqueRanges;
  }

  private static void requireCompleteRanges(List<RegionInfo> uniqueRanges) {
    if (uniqueRanges.get(0).getStartKey().length != 0
        || uniqueRanges.get(uniqueRanges.size() - 1).getEndKey().length != 0) {
      throw invalidRegions();
    }
    for (int index = 0; index < uniqueRanges.size(); index++) {
      RegionInfo region = uniqueRanges.get(index);
      byte[] start = region.getStartKey();
      byte[] end = region.getEndKey();
      if ((end.length == 0 && index + 1 < uniqueRanges.size())
          || (end.length != 0 && Arrays.compareUnsigned(start, end) >= 0)) {
        throw invalidRegions();
      }
    }
  }

  private static void requireSaltBoundaries(
      List<RegionInfo> uniqueRanges, List<byte[]> expectedStarts) {
    for (int index = 1; index < expectedStarts.size(); index++) {
      byte[] expectedStart = expectedStarts.get(index);
      if (uniqueRanges.stream().noneMatch(region ->
          Arrays.equals(region.getStartKey(), expectedStart))) {
        throw invalidRegions();
      }
    }
  }

  private static IllegalArgumentException invalidRegions() {
    return new IllegalArgumentException(
        "auth-control table regions do not match the configured salt binding");
  }

  private static Throwable unwrap(Throwable failure) {
    Throwable current = failure;
    while (current instanceof CompletionException && current.getCause() != null) {
      current = current.getCause();
    }
    return current;
  }
}
