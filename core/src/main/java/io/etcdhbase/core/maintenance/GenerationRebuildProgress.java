package io.etcdhbase.core.maintenance;

import io.etcdhbase.core.bytes.ByteKey;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Durable progress for the verified table-import portion of a generation rebuild. */
public final class GenerationRebuildProgress {
  public enum Stage {
    TARGET_VALIDATED_EMPTY,
    IMPORT_STARTED,
    DATA_IMPORTED,
    TARGET_VERIFIED
  }

  private static final byte[] TARGET_EMPTY_DOMAIN = {'E', 'H', 'G', 'V', 1};
  private static final byte[] IMPORT_INTENT_DOMAIN = {'E', 'H', 'G', 'I', 1};
  private static final int DIGEST_BYTES = 32;

  /** Read-only result of one persisted stage transition. */
  public static final class Receipt {
    private final Stage stage;
    private final ByteKey resultDigest;

    private Receipt(Stage stage, ByteKey resultDigest) {
      this.stage = Objects.requireNonNull(stage, "stage");
      requireDigest(resultDigest, "resultDigest");
      this.resultDigest = resultDigest;
    }

    public Stage stage() { return stage; }
    public ByteKey resultDigest() { return resultDigest; }

    @Override
    public boolean equals(Object other) {
      return other instanceof Receipt receipt && stage == receipt.stage
          && resultDigest.equals(receipt.resultDigest);
    }

    @Override
    public int hashCode() { return Objects.hash(stage, resultDigest); }
  }

  /** Package-private input used only by the canonical persistence decoder. */
  record EncodedReceipt(Stage stage, ByteKey resultDigest) {
    EncodedReceipt {
      Objects.requireNonNull(stage, "stage");
      requireDigest(resultDigest, "resultDigest");
    }
  }

  private final GenerationRebuildPlan plan;
  private final RestoreRoot.SourceCut sourceCut;
  private final List<Receipt> receipts;

  private GenerationRebuildProgress(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut, List<Receipt> receipts) {
    this.plan = plan;
    this.sourceCut = sourceCut;
    this.receipts = List.copyOf(receipts);
  }

  public static GenerationRebuildProgress begin(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(sourceCut, "sourceCut");
    if (sourceCut.clusterId() != plan.source().clusterId()) {
      throw new IllegalArgumentException("source cut belongs to another source cluster");
    }
    return new GenerationRebuildProgress(plan, sourceCut, List.of());
  }

  static GenerationRebuildProgress replay(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut, List<EncodedReceipt> encodedReceipts) {
    Objects.requireNonNull(encodedReceipts, "encodedReceipts");
    if (encodedReceipts.size() > Stage.values().length) {
      throw new IllegalArgumentException("too many generation rebuild receipts");
    }
    GenerationRebuildProgress progress = begin(plan, sourceCut);
    for (EncodedReceipt receipt : encodedReceipts) {
      progress = progress.append(receipt.stage(), receipt.resultDigest());
    }
    return progress;
  }

  /** Records only after the importer has strongly verified every target table is empty. */
  public GenerationRebuildProgress targetValidatedEmpty() {
    return append(Stage.TARGET_VALIDATED_EMPTY, targetEmptyDigest(plan, sourceCut));
  }

  /** Must be persisted before the first target mutation; an interrupted import stays fail-closed. */
  public GenerationRebuildProgress importStarted() {
    return append(Stage.IMPORT_STARTED, importIntentDigest(plan, sourceCut));
  }

  /** Records only the physical import proof returned after strong target readback. */
  public GenerationRebuildProgress dataImported(RestoreRoot root) {
    verifyRoot(root);
    return append(Stage.DATA_IMPORTED, root.targetPhysicalContentDigest());
  }

  /** Records the canonical restore-root after its plan and source-cut checks succeed. */
  public GenerationRebuildProgress targetVerified(RestoreRoot root) {
    verifyRoot(root);
    return append(Stage.TARGET_VERIFIED, root.digest());
  }

  public GenerationRebuildPlan plan() { return plan; }
  public RestoreRoot.SourceCut sourceCut() { return sourceCut; }
  public List<Receipt> receipts() { return receipts; }
  public long stateVersion() { return receipts.size() + 1L; }

  public Optional<Stage> completedStage() {
    return receipts.isEmpty() ? Optional.empty()
        : Optional.of(receipts.getLast().stage());
  }

  public Optional<Stage> nextStage() {
    return receipts.size() == Stage.values().length
        ? Optional.empty() : Optional.of(Stage.values()[receipts.size()]);
  }

  public Optional<ByteKey> resultDigest(Stage stage) {
    Objects.requireNonNull(stage, "stage");
    int index = stage.ordinal();
    return index < receipts.size() ? Optional.of(receipts.get(index).resultDigest())
        : Optional.empty();
  }

  public boolean isBoundTo(GenerationRebuildPlan expectedPlan,
      RestoreRoot.SourceCut expectedSourceCut) {
    return plan.digest().equals(Objects.requireNonNull(expectedPlan, "expectedPlan").digest())
        && sourceCut.equals(Objects.requireNonNull(expectedSourceCut, "expectedSourceCut"));
  }

  public boolean isDirectSuccessorOf(GenerationRebuildProgress previous) {
    Objects.requireNonNull(previous, "previous");
    return isBoundTo(previous.plan, previous.sourceCut)
        && stateVersion() == previous.stateVersion() + 1
        && previous.nextStage().equals(completedStage());
  }

  public boolean sameState(GenerationRebuildProgress other) {
    return other != null && isBoundTo(other.plan, other.sourceCut)
        && receipts.equals(other.receipts);
  }

  private GenerationRebuildProgress append(Stage stage, ByteKey resultDigest) {
    Objects.requireNonNull(stage, "stage");
    requireDigest(resultDigest, "resultDigest");
    validateStageDigest(stage, resultDigest);
    int index = stage.ordinal();
    if (index < receipts.size()) {
      Receipt existing = receipts.get(index);
      if (existing.stage() == stage && existing.resultDigest().equals(resultDigest)) return this;
      throw new IllegalArgumentException("generation rebuild receipt conflicts with recorded result");
    }
    if (index != receipts.size()) {
      throw new IllegalArgumentException("generation rebuild stage skipped or regressed");
    }
    var nextReceipts = new ArrayList<>(receipts);
    nextReceipts.add(new Receipt(stage, resultDigest));
    return new GenerationRebuildProgress(plan, sourceCut, nextReceipts);
  }

  private void verifyRoot(RestoreRoot root) {
    Objects.requireNonNull(root, "root").verify(plan, sourceCut);
  }

  private static ByteKey importIntentDigest(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(IMPORT_INTENT_DOMAIN);
        output.write(plan.digest().bytes());
        writeSourceCut(output, sourceCut);
      }
      return sha256(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode generation rebuild import intent", impossible);
    }
  }

  private static ByteKey targetEmptyDigest(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(TARGET_EMPTY_DOMAIN);
        writeBytes(output, plan.digest());
        writeSourceCut(output, sourceCut);
        writeBytes(output, plan.target().profileFingerprint());
        writeBytes(output, plan.target().descriptorDigest());
        output.writeInt(plan.tableMappings().size());
        for (GenerationRebuildPlan.TableMapping mapping : plan.tableMappings()) {
          writeString(output, mapping.tableId());
          writeBytes(output, mapping.targetPhysicalTable());
          output.writeLong(0L);
          output.writeLong(0L);
        }
      }
      return sha256(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode empty target validation", impossible);
    }
  }

  private void validateStageDigest(Stage stage, ByteKey resultDigest) {
    ByteKey expected = switch (stage) {
      case TARGET_VALIDATED_EMPTY -> targetEmptyDigest(plan, sourceCut);
      case IMPORT_STARTED -> importIntentDigest(plan, sourceCut);
      case DATA_IMPORTED, TARGET_VERIFIED -> null;
    };
    if (expected != null && !expected.equals(resultDigest)) {
      throw new IllegalArgumentException("generation rebuild stage result digest is invalid");
    }
  }

  static void writeSourceCut(DataOutputStream output, RestoreRoot.SourceCut sourceCut)
      throws IOException {
    output.writeLong(sourceCut.clusterId());
    output.writeLong(sourceCut.ownerEpoch());
    output.writeLong(sourceCut.stateVersion());
    output.writeLong(sourceCut.publishedSequence());
    output.writeLong(sourceCut.publishedRevision());
    output.writeLong(sourceCut.finalizedSequence());
    output.writeLong(sourceCut.finalizedRevision());
    output.writeLong(sourceCut.compactRevision());
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    writeBytes(output, ByteKey.copyOf(value.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
  }

  private static void writeBytes(DataOutputStream output, ByteKey value) throws IOException {
    output.writeInt(value.length());
    output.write(value.bytes());
  }

  static ByteKey sha256(byte[] bytes) {
    try {
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void requireDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != DIGEST_BYTES) {
      throw new IllegalArgumentException(name + " must be a SHA-256 digest");
    }
  }
}
