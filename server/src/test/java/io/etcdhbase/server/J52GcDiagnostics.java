package io.etcdhbase.server;

import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.OnlineGcCheckpointStore;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.CommitDecisionMessages;
import io.etcdhbase.hbase.codec.EventRevisionIndexMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import java.nio.ByteBuffer;
import java.util.Optional;

/** Bounded, failure-only metadata diagnostics for the synthetic J52 fixture; never prints payloads. */
final class J52GcDiagnostics {
  private static final int MAX_PAGES = 64;
  private static final int MAX_REFERENCE_SAMPLES = 16;

  private J52GcDiagnostics() {}

  static void print(SystemRecordStore records, M3TableGroupPlan plan, RequestScope scope) {
    var checkpoints = new GcCheckpointStore(records);
    var onlineCheckpoints = new OnlineGcCheckpointStore(records);
    for (var domain : SystemRecordClosure.Domain.values()) {
      for (int bucket = 0; bucket < plan.system().saltProfile().bucketCount(); bucket++) {
        printCheckpoint("j52-completion", domain, bucket,
            checkpoints.read(plan.source().tableGroupId(), domain, bucket, scope).join());
        printCheckpoint("j52-online", domain, bucket,
            onlineCheckpoints.read(plan.source().tableGroupId(), domain, bucket, scope).join());
      }
    }
    for (int bucket = 0; bucket < plan.system().saltProfile().bucketCount(); bucket++) {
      var checkpoint = checkpoints.read(plan.source().tableGroupId(), SystemRecordClosure.Domain.DECISION,
          bucket, scope).join();
      if (checkpoint.isPresent()) printDecisionReferences(records, bucket, checkpoint.orElseThrow().plan(), scope);
    }
  }

  private static void printCheckpoint(String label, SystemRecordClosure.Domain domain, int bucket,
      Optional<GcCheckpoint> checkpoint) {
    System.err.printf("%s domain=%s bucket=%d progress=%s%n", label, domain, bucket,
        checkpoint.map(value -> value.phase() + ":pages=" + value.completedPages()
            + ":sweep=" + value.sweep() + ":eof=" + value.exhausted()
            + ":safeRevision=" + value.plan().safeRevision()
            + ":safeSequence=" + value.plan().safeSequence()
            + ":cursor=" + value.position().afterIdentity().isPresent()
            + ":proof=" + value.proof().map(proof -> proof.stage().name()).orElse("none")
            + ":pending=" + value.pendingRecords() + ":complete=" + value.completion())
            .orElse("missing"));
  }

  private static void printDecisionReferences(SystemRecordStore records, int bucket,
      GcCheckpoint.Plan plan, RequestScope scope) {
    Optional<ByteKey> after = Optional.empty();
    int samples = 0;
    for (int pageNumber = 0; pageNumber < MAX_PAGES; pageNumber++) {
      var page = records.scanBucket(SystemRecordType.DECISION, bucket, after, 1024, 8L << 20, scope).join();
      for (var entry : page.entries()) {
        var decision = CommitDecisionMessages.decode(entry.value().bytes());
        long revision = decision.containsKeyChanges() || decision.revision() == Long.MAX_VALUE
            ? decision.revision() : decision.revision() + 1;
        if (revision >= plan.safeRevision() || decision.sequence() >= plan.safeSequence()) continue;
        printDecisionReference(records, bucket, entry, scope);
        if (++samples == MAX_REFERENCE_SAMPLES) return;
      }
      if (page.exhausted()) return;
      after = page.lastIdentity();
    }
    System.err.printf("j52-reference domain=DECISION bucket=%d diagnosticPageLimit=true%n", bucket);
  }

  private static void printDecisionReference(SystemRecordStore records, int bucket,
      SystemRecordEntry entry, RequestScope scope) {
    var decision = CommitDecisionMessages.decode(entry.value().bytes());
    var invocation = records.read(SystemRecordType.INVOCATION,
        ByteKey.copyOf(decision.invocationId().bytes()), scope).join()
        .map(value -> InvocationMessages.decode(value.bytes()));
    var index = records.read(SystemRecordType.EVENT_REVISION_INDEX,
        ByteKey.copyOf(ByteBuffer.allocate(Long.BYTES).putLong(decision.revision()).array()), scope).join()
        .map(value -> EventRevisionIndexMessages.decode(value.bytes()));
    System.err.printf("j52-reference domain=DECISION bucket=%d revision=%d sequence=%d "
        + "invocation=%s invocationBase=%s indexed=%s%n", bucket, decision.revision(), decision.sequence(),
        invocation.map(value -> value.state().name()).orElse("missing"),
        invocation.map(value -> value.baseRevision() + "/" + value.baseSequence()).orElse("missing"),
        index.filter(value -> value.decision().sequence() == decision.sequence()).isPresent());
  }
}
