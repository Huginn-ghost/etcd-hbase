package io.etcdhbase.server;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Bounded, cycle-safe cause traversal used by safe startup diagnostics. */
public final class FailureCauseChain {
  private static final int MAX_DEPTH = 8;

  private FailureCauseChain() {}

  public static List<Throwable> from(Throwable failure) {
    Objects.requireNonNull(failure, "failure");
    List<Throwable> causes = new ArrayList<>(MAX_DEPTH);
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    Throwable current = failure;
    while (current != null && causes.size() < MAX_DEPTH && visited.add(current)) {
      causes.add(current);
      current = current.getCause();
    }
    return List.copyOf(causes);
  }

  public static <T extends Throwable> T find(Throwable failure, Class<T> type) {
    for (Throwable current : from(failure)) {
      if (type.isInstance(current)) return type.cast(current);
    }
    return null;
  }

  static Throwable deepest(Throwable failure) {
    return from(failure).getLast();
  }
}
