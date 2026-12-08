package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Bounded scan result in storage order. The exclusive cursor is the last inspected identity, including
 * retired rows that have no live entry. Encoded bytes include those inspected retirement records.
 */
public record SystemRecordPage(List<SystemRecordEntry> entries,
    Optional<ByteKey> lastIdentity, boolean exhausted, long encodedBytes,
    long physicalRows, long scanRpcCalls, List<ByteKey> inspectedIdentities) {
  public SystemRecordPage(List<SystemRecordEntry> entries, Optional<ByteKey> lastIdentity,
      boolean exhausted, long encodedBytes) {
    this(entries, lastIdentity, exhausted, encodedBytes, entries.size(), 1,
        legacyInspectedIdentities(entries, lastIdentity, entries.size()));
  }

  public SystemRecordPage(List<SystemRecordEntry> entries, Optional<ByteKey> lastIdentity,
      boolean exhausted, long encodedBytes, long physicalRows, long scanRpcCalls) {
    this(entries, lastIdentity, exhausted, encodedBytes, physicalRows, scanRpcCalls,
        legacyInspectedIdentities(entries, lastIdentity, physicalRows));
  }

  private static List<ByteKey> legacyInspectedIdentities(List<SystemRecordEntry> entries,
      Optional<ByteKey> lastIdentity, long physicalRows) {
    if (physicalRows != entries.size()) return List.of();
    if (entries.isEmpty()) return List.of();
    return lastIdentity.filter(entries.getLast().identity()::equals).isPresent()
        ? entries.stream().map(SystemRecordEntry::identity).toList() : List.of();
  }

  public SystemRecordPage {
    entries = List.copyOf(entries);
    Objects.requireNonNull(lastIdentity, "lastIdentity");
    inspectedIdentities = List.copyOf(Objects.requireNonNull(inspectedIdentities, "inspectedIdentities"));
    if (encodedBytes < 0 || physicalRows < entries.size() || scanRpcCalls < 1
        || lastIdentity.isPresent() && physicalRows == 0
        || !exhausted && lastIdentity.isEmpty()
        || !entries.isEmpty() && lastIdentity.isEmpty()
        || inspectedIdentities.size() > physicalRows
        || !inspectedIdentities.isEmpty()
            && !lastIdentity.equals(Optional.of(inspectedIdentities.get(inspectedIdentities.size() - 1)))) {
      throw new IllegalArgumentException("invalid system record page");
    }
    var identities = new HashSet<ByteKey>();
    ByteKey previous = null;
    for (var identity : inspectedIdentities) {
      Objects.requireNonNull(identity, "inspected identity");
      if (identity.length() == 0 || !identities.add(identity)
          || previous != null && previous.compareTo(identity) >= 0) {
        throw new IllegalArgumentException("system record page identities are not strictly ordered");
      }
      previous = identity;
    }
    for (var entry : entries) {
      if (!inspectedIdentities.isEmpty() && !identities.contains(entry.identity())) {
        throw new IllegalArgumentException("system record entry was not inspected in its page");
      }
    }
  }
}
