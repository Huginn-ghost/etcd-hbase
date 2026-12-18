package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

class FailureCauseChainTest {
  @Test
  void followsWrappersAndStopsCyclesAtEightNodes() {
    var first = new IOException("first");
    var second = new ExecutionException("second", first);
    first.initCause(second);
    assertEquals(List.of(first, second), FailureCauseChain.from(first));

    List<Throwable> all = new ArrayList<>();
    Throwable current = new IllegalArgumentException("leaf");
    all.add(current);
    for (int depth = 1; depth < 12; depth++) {
      current = new IOException("wrapper-" + depth, current);
      all.add(current);
    }
    assertEquals(8, FailureCauseChain.from(current).size());
  }
}
