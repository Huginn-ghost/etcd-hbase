package io.etcdhbase.core.schema;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.Function;

/** Compares a descriptor manifest with the read and write versions supported by a consumer. */
public final class SchemaCapabilityCompatibility {
  private SchemaCapabilityCompatibility() {}

  /** Read and optional write versions implemented by one consumer for a capability. */
  public record Support(String id, int readerVersion, OptionalInt writerVersion) {
    public Support {
      if (!SchemaCapability.isCapabilityId(id)) {
        throw new IllegalArgumentException("capability id must be a bounded identifier");
      }
      requirePositive(readerVersion, "readerVersion");
      Objects.requireNonNull(writerVersion, "writerVersion");
      if (writerVersion.isPresent()) {
        requirePositive(writerVersion.getAsInt(), "writerVersion");
      }
    }
  }

  /**
   * Result sets are sorted and immutable for stable diagnostics. Read and write compatibility are
   * independent; callers performing read-modify-write operations must require both.
   */
  public record Assessment(
      SortedSet<String> missingCapabilities,
      SortedSet<String> unknownCapabilities,
      SortedSet<String> mismatchedCapabilities,
      SortedSet<String> readerIncompatibleCapabilities,
      SortedSet<String> writerIncompatibleCapabilities,
      boolean malformedEvidence) {
    public Assessment {
      missingCapabilities = immutableSortedCopy(missingCapabilities);
      unknownCapabilities = immutableSortedCopy(unknownCapabilities);
      mismatchedCapabilities = immutableSortedCopy(mismatchedCapabilities);
      readerIncompatibleCapabilities = immutableSortedCopy(readerIncompatibleCapabilities);
      writerIncompatibleCapabilities = immutableSortedCopy(writerIncompatibleCapabilities);
    }

    public boolean canRead() {
      return !malformedEvidence
          && missingCapabilities.isEmpty()
          && unknownCapabilities.isEmpty()
          && mismatchedCapabilities.isEmpty()
          && readerIncompatibleCapabilities.isEmpty();
    }

    public boolean canWrite() {
      return !malformedEvidence
          && missingCapabilities.isEmpty()
          && unknownCapabilities.isEmpty()
          && mismatchedCapabilities.isEmpty()
          && writerIncompatibleCapabilities.isEmpty();
    }
  }

  /**
   * Requires the manifest identifiers to match the descriptor's category set. Missing required
   * categories, unmanifested descriptor entries, orphan declarations, ambiguous support, or
   * malformed evidence fail closed.
   */
  public static Assessment evaluate(
      Collection<String> requiredCapabilities,
      Collection<String> descriptorCategories,
      SchemaCapabilityManifest manifest,
      Collection<Support> consumerSupport) {
    Objects.requireNonNull(requiredCapabilities, "requiredCapabilities");
    Objects.requireNonNull(descriptorCategories, "descriptorCategories");
    Objects.requireNonNull(manifest, "manifest");
    Objects.requireNonNull(consumerSupport, "consumerSupport");

    Identifiers required = collectIdentifiers(requiredCapabilities);
    Identifiers actual = collectIdentifiers(descriptorCategories);
    UniqueEntries<Support> supports = collectUniqueById(consumerSupport, Support::id);
    boolean malformedEvidence = required.malformed() || actual.malformed() || supports.malformed();

    Map<String, SchemaCapability> declaredById = new HashMap<>();
    manifest.capabilities().forEach(capability -> declaredById.put(capability.id(), capability));

    SortedSet<String> missing = new TreeSet<>();
    for (String id : required.values()) {
      if (!actual.values().contains(id)) {
        missing.add(id);
      }
    }

    SortedSet<String> unknown = new TreeSet<>();
    for (String id : actual.values()) {
      if (!declaredById.containsKey(id)) {
        unknown.add(id);
      }
    }

    SortedSet<String> mismatched = new TreeSet<>();
    SortedSet<String> readerIncompatible = new TreeSet<>();
    SortedSet<String> writerIncompatible = new TreeSet<>();
    for (SchemaCapability declaration : manifest.capabilities()) {
      String id = declaration.id();
      if (!actual.values().contains(id)) {
        mismatched.add(id);
        continue;
      }
      Support support = supports.values().get(id);
      if (support == null || supports.duplicates().contains(id)) {
        unknown.add(id);
        continue;
      }
      if (support.readerVersion() < declaration.minimumReaderVersion()) {
        readerIncompatible.add(id);
      }
      if (declaration.minimumWriterVersion().isEmpty()
          || support.writerVersion().isEmpty()
          || support.writerVersion().getAsInt()
              < declaration.minimumWriterVersion().getAsInt()) {
        writerIncompatible.add(id);
      }
    }

    return new Assessment(
        missing,
        unknown,
        mismatched,
        readerIncompatible,
        writerIncompatible,
        malformedEvidence);
  }

  private static Identifiers collectIdentifiers(Collection<String> identifiers) {
    Set<String> values = new HashSet<>();
    boolean malformed = false;
    for (String id : identifiers) {
      if (!SchemaCapability.isCapabilityId(id) || !values.add(id)) {
        malformed = true;
      }
    }
    return new Identifiers(Set.copyOf(values), malformed);
  }

  private static <T> UniqueEntries<T> collectUniqueById(
      Collection<T> entries, Function<T, String> idExtractor) {
    Map<String, T> valuesById = new HashMap<>();
    Set<String> duplicates = new TreeSet<>();
    boolean malformed = false;
    for (T entry : entries) {
      if (entry == null) {
        malformed = true;
        continue;
      }
      String id = idExtractor.apply(entry);
      if (duplicates.contains(id)) {
        continue;
      }
      if (valuesById.putIfAbsent(id, entry) != null) {
        valuesById.remove(id);
        duplicates.add(id);
      }
    }
    return new UniqueEntries<>(Map.copyOf(valuesById), immutableSortedCopy(duplicates), malformed);
  }

  private static void requirePositive(int version, String field) {
    if (version < 1) {
      throw new IllegalArgumentException(field + " must be positive");
    }
  }

  private static SortedSet<String> immutableSortedCopy(Collection<String> values) {
    Objects.requireNonNull(values, "values");
    return Collections.unmodifiableSortedSet(new TreeSet<>(values));
  }

  private record Identifiers(Set<String> values, boolean malformed) {}

  private record UniqueEntries<T>(
      Map<String, T> values, SortedSet<String> duplicates, boolean malformed) {}
}
