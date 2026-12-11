package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.ManifestMessages;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class PreparationClosurePageBudgetTest {
  private static final ByteKey DIGEST = ByteKey.copyOf(new byte[32]);

  @Test
  void physicalClosureScanContinuesAtTheActualByteBoundary() throws BackendFailure {
    var page = new HBaseMaterializationStore.BackupPageBudget();
    long rowBytes = 1L << 20;
    for (int row = 0; row < 16; row++) assertTrue(page.tryAdd(rowBytes));

    assertFalse(page.tryAdd(rowBytes), "the next complete row belongs to the next bounded page");
    assertTrue(new HBaseMaterializationStore.BackupPageBudget().tryAdd(rowBytes));
  }

  @Test
  void physicalClosureScanRejectsOneRowThatCannotFitAnyPage() {
    var page = new HBaseMaterializationStore.BackupPageBudget();

    var failure = assertThrows(BackendFailure.class, () -> page.tryAdd((16L << 20) + 1));

    assertEquals(BackendFailure.Category.RESOURCE_LIMIT, failure.category());
  }

  @Test
  void readCountBudgetIsSharedAcrossInvocationRootsAndResetsForANewPage() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var values = new HashMap<Row, ByteKey>();
      var first = emptyInvocation(values);
      var second = emptyInvocation(values);
      var reads = new AtomicInteger();
      var records = readOnlyStore(values, reads);

      var readLimitedPage = new PreparationClosureProof.PageBudget(1, 2L << 20);
      var firstResult = verify(records, readLimitedPage, first, scope);
      assertTrue(firstResult.complete());
      assertBudgetExhausted(records, readLimitedPage, second, scope);
      assertEquals(1, reads.get(), "the page read cap prevents a second root read");

      var nextPage = new PreparationClosureProof.PageBudget(1, 1L << 20);
      var retriedResult = verify(records, nextPage, second, scope);
      assertTrue(retriedResult.complete(), "a fresh checkpoint page receives a fresh budget");
      assertEquals(2, reads.get());
    }
  }

  @Test
  void maximumReadByteBudgetIsSharedAcrossInvocationRoots() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var values = new HashMap<Row, ByteKey>();
      var first = emptyInvocation(values);
      var second = emptyInvocation(values);
      var reads = new AtomicInteger();
      var records = readOnlyStore(values, reads);
      var byteLimitedPage = new PreparationClosureProof.PageBudget(2, 1L << 20);

      assertTrue(verify(records, byteLimitedPage, first, scope).complete());
      assertBudgetExhausted(records, byteLimitedPage, second, scope);
      assertEquals(1, reads.get(), "the page byte cap includes maximum record sizes");
    }
  }

  private static PreparationClosureProof.Result verify(SystemRecordStore records,
      PreparationClosureProof.PageBudget pageBudget, InvocationFixture invocation, RequestScope scope) {
    return new PreparationClosureProof(records, pageBudget)
        .verify(invocation.entry(), invocation.binding(), Optional.empty(), scope).join();
  }

  private static void assertBudgetExhausted(SystemRecordStore records,
      PreparationClosureProof.PageBudget pageBudget, InvocationFixture invocation, RequestScope scope) {
    var failure = assertThrows(java.util.concurrent.CompletionException.class,
        () -> verify(records, pageBudget, invocation, scope));
    assertInstanceOf(PreparationClosureProof.PageBudgetExhausted.class,
        CompletionFailures.unwrapCompletion(failure));
  }

  private static SystemRecordStore readOnlyStore(Map<Row, ByteKey> values, AtomicInteger reads) {
    return (SystemRecordStore) Proxy.newProxyInstance(SystemRecordStore.class.getClassLoader(),
        new Class<?>[] {SystemRecordStore.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("read")) {
            reads.incrementAndGet();
            var type = (SystemRecordType) arguments[0];
            var identity = (ByteKey) arguments[1];
            return CompletableFuture.completedFuture(Optional.ofNullable(values.get(new Row(type, identity))));
          }
          if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
              case "toString" -> "preparation-closure-read-store";
              case "hashCode" -> System.identityHashCode(proxy);
              case "equals" -> proxy == arguments[0];
              default -> throw new UnsupportedOperationException(method.getName());
            };
          }
          throw new UnsupportedOperationException(method.getName());
        });
  }

  private static InvocationFixture emptyInvocation(Map<Row, ByteKey> values) {
    var transaction = TransactionId.create();
    var invocation = InvocationId.create();
    var root = ManifestRoot.create(transaction, 1, 0, 1, 0, 0, Optional.empty());
    var binding = InvocationBinding.begin(invocation, DIGEST, DIGEST, transaction, 1, 0, 1)
        .seal(root.systemIdentity());
    values.put(new Row(SystemRecordType.MANIFEST, root.systemIdentity()),
        ByteKey.copyOf(ManifestMessages.encode(root)));
    return new InvocationFixture(new SystemRecordEntry(ByteKey.copyOf(invocation.bytes()),
        ByteKey.copyOf(InvocationMessages.encode(binding))), binding);
  }

  private record InvocationFixture(SystemRecordEntry entry, InvocationBinding binding) {}
  private record Row(SystemRecordType type, ByteKey identity) {}
}
