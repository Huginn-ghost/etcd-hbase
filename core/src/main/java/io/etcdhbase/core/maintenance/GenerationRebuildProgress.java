package io.etcdhbase.core.maintenance;

import io.etcdhbase.core.bytes.ByteKey;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/** Durable, resumable progress for a bounded generation rebuild import. */
public final class GenerationRebuildProgress {
  public enum Stage {
    TARGET_VALIDATED_EMPTY,
    IMPORT_STARTED,
    DATA_IMPORTED,
    TARGET_VERIFIED
  }

  private static final byte[] TARGET_EMPTY_DOMAIN = {'E', 'H', 'G', 'V', 1};
  private static final byte[] IMPORT_INTENT_DOMAIN = {'E', 'H', 'G', 'I', 1};
  private static final byte[] PAGE_STATE_DOMAIN = {'E', 'H', 'G', 'C', 1};
  private static final int DIGEST_BYTES = 32;
  public static final int MAX_PAGE_STREAMS = 96;
  public static final int MAX_CURSOR_BYTES = 32_767;
  private static final Pattern PAGE_STREAM_ID = Pattern.compile("[A-Za-z][A-Za-z0-9_.:-]{0,159}");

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

  /** Last strongly verified page boundary for one logical table or system-record stream. */
  public record PageCheckpoint(String streamId, Optional<ByteKey> lastSourceRow,
      long pageCount, long sourceRows, long sourceCells, long sourceBytes,
      ByteKey rollingDigest, boolean complete) {
    public PageCheckpoint {
      Objects.requireNonNull(streamId, "streamId");
      Objects.requireNonNull(lastSourceRow, "lastSourceRow");
      Objects.requireNonNull(rollingDigest, "rollingDigest");
      if (!PAGE_STREAM_ID.matcher(streamId).matches() || pageCount < 1 || sourceRows < 0
          || sourceCells < sourceRows || sourceBytes < 0
          || (sourceRows == 0) != lastSourceRow.isEmpty()
          || lastSourceRow.filter(row -> row.length() == 0
              || row.length() > MAX_CURSOR_BYTES).isPresent()) {
        throw new IllegalArgumentException("invalid generation rebuild page checkpoint");
      }
      requireDigest(rollingDigest, "rollingDigest");
    }
  }

  private final GenerationRebuildPlan plan;
  private final RestoreRoot.SourceCut sourceCut;
  private final List<Receipt> receipts;
  private final List<PageCheckpoint> pageCheckpoints;

  private GenerationRebuildProgress(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut, List<Receipt> receipts,
      List<PageCheckpoint> pageCheckpoints) {
    this.plan = plan;
    this.sourceCut = sourceCut;
    this.receipts = List.copyOf(receipts);
    this.pageCheckpoints = canonicalPageCheckpoints(plan, pageCheckpoints, receipts);
  }

  public static GenerationRebuildProgress begin(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(sourceCut, "sourceCut");
    if (sourceCut.clusterId() != plan.source().clusterId()) {
      throw new IllegalArgumentException("source cut belongs to another source cluster");
    }
    return new GenerationRebuildProgress(plan, sourceCut, List.of(), List.of());
  }

  static GenerationRebuildProgress replay(GenerationRebuildPlan plan,
      RestoreRoot.SourceCut sourceCut, List<EncodedReceipt> encodedReceipts,
      List<PageCheckpoint> pageCheckpoints) {
    Objects.requireNonNull(encodedReceipts, "encodedReceipts");
    Objects.requireNonNull(pageCheckpoints, "pageCheckpoints");
    if (encodedReceipts.size() > Stage.values().length) {
      throw new IllegalArgumentException("too many generation rebuild receipts");
    }
    GenerationRebuildProgress validationContext = begin(plan, sourceCut);
    List<Receipt> receipts = new ArrayList<>(encodedReceipts.size());
    for (int index = 0; index < encodedReceipts.size(); index++) {
      EncodedReceipt encodedReceipt = Objects.requireNonNull(
          encodedReceipts.get(index), "receipt");
      if (encodedReceipt.stage().ordinal() != index) {
        throw new IllegalArgumentException("generation rebuild stage skipped or regressed");
      }
      validationContext.validateStageDigest(encodedReceipt.stage(), encodedReceipt.resultDigest());
      receipts.add(new Receipt(encodedReceipt.stage(), encodedReceipt.resultDigest()));
    }
    return new GenerationRebuildProgress(plan, sourceCut, receipts, pageCheckpoints);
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
    requirePageStreamsComplete();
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
  public List<PageCheckpoint> pageCheckpoints() { return pageCheckpoints; }

  public long stateVersion() {
    long version = receipts.size() + 1L;
    for (PageCheckpoint checkpoint : pageCheckpoints) {
      version = Math.addExact(version, checkpoint.pageCount());
    }
    return version;
  }

  public Optional<PageCheckpoint> pageCheckpoint(String streamId) {
    Objects.requireNonNull(streamId, "streamId");
    return pageCheckpoints.stream().filter(checkpoint -> checkpoint.streamId().equals(streamId))
        .findFirst();
  }

  /**
   * Persists one page only after all target rows in that page were strongly read back. The cursor
   * is the last source physical row inspected, including rows intentionally excluded by the
   * import-domain policy, so a resumed scan cannot skip an unclassified gap.
   */
  public GenerationRebuildProgress pageImported(String streamId,
      Optional<ByteKey> lastSourceRow, long pageRows, long pageCells, long pageBytes,
      ByteKey pageDigest, boolean complete) {
    Objects.requireNonNull(streamId, "streamId");
    Objects.requireNonNull(lastSourceRow, "lastSourceRow");
    Objects.requireNonNull(pageDigest, "pageDigest");
    if (completedStage().orElse(null) != Stage.IMPORT_STARTED) {
      throw new IllegalStateException("page checkpoints require a started import");
    }
    if (!plan.importStreamIds().contains(streamId)) {
      throw new IllegalArgumentException("page checkpoint stream is not part of the rebuild plan");
    }
    requireDigest(pageDigest, "pageDigest");
    if (!PAGE_STREAM_ID.matcher(streamId).matches() || pageRows < 0 || pageCells < 0
        || pageBytes < 0 || (pageRows == 0 && (!complete || pageCells != 0 || pageBytes != 0))
        || (pageRows > 0 && (lastSourceRow.isEmpty() || pageCells < pageRows || pageBytes == 0))) {
      throw new IllegalArgumentException("invalid imported page evidence");
    }
    lastSourceRow.filter(row -> row.length() == 0 || row.length() > MAX_CURSOR_BYTES)
        .ifPresent(ignored -> { throw new IllegalArgumentException("page cursor exceeds its bound"); });

    PageCheckpoint previous = pageCheckpoint(streamId).orElse(null);
    if (previous != null && previous.complete()) {
      throw new IllegalStateException("completed page stream cannot advance");
    }
    if (pageRows > 0 && previous != null && previous.lastSourceRow().isPresent()
        && lastSourceRow.orElseThrow().compareTo(previous.lastSourceRow().orElseThrow()) <= 0) {
      throw new IllegalArgumentException("page cursor must advance in source row order");
    }
    if (pageRows == 0 && previous != null
        && !lastSourceRow.equals(previous.lastSourceRow())) {
      throw new IllegalArgumentException("empty completion page must retain its prior cursor");
    }

    long pageCount = Math.addExact(previous == null ? 0 : previous.pageCount(), 1);
    long sourceRows = Math.addExact(previous == null ? 0 : previous.sourceRows(), pageRows);
    long sourceCells = Math.addExact(previous == null ? 0 : previous.sourceCells(), pageCells);
    long sourceBytes = Math.addExact(previous == null ? 0 : previous.sourceBytes(), pageBytes);
    ByteKey previousDigest = previous == null ? initialPageDigest(streamId)
        : previous.rollingDigest();
    ByteKey rollingDigest = advancePageDigest(streamId, previousDigest, pageDigest,
        lastSourceRow, pageRows, pageCells, pageBytes, complete);
    var replacement = new PageCheckpoint(streamId, lastSourceRow, pageCount, sourceRows,
        sourceCells, sourceBytes, rollingDigest, complete);
    var next = new ArrayList<>(pageCheckpoints);
    next.removeIf(checkpoint -> checkpoint.streamId().equals(streamId));
    next.add(replacement);
    next.sort(Comparator.comparing(PageCheckpoint::streamId));
    return new GenerationRebuildProgress(plan, sourceCut, receipts, next);
  }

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
    if (!isBoundTo(previous.plan, previous.sourceCut)
        || stateVersion() != previous.stateVersion() + 1) return false;
    if (receipts.equals(previous.receipts)) {
      return isPageCheckpointSuccessorOf(previous);
    }
    return receipts.size() == previous.receipts.size() + 1
        && receipts.subList(0, previous.receipts.size()).equals(previous.receipts)
        && pageCheckpoints.equals(previous.pageCheckpoints)
        && previous.nextStage().equals(completedStage());
  }

  public boolean sameState(GenerationRebuildProgress other) {
    return other != null && isBoundTo(other.plan, other.sourceCut)
        && receipts.equals(other.receipts) && pageCheckpoints.equals(other.pageCheckpoints);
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
    if ((stage == Stage.DATA_IMPORTED || stage == Stage.TARGET_VERIFIED)
        && pageCheckpoints.stream().anyMatch(checkpoint -> !checkpoint.complete())) {
      throw new IllegalStateException("all persisted import page streams must be complete first");
    }
    var nextReceipts = new ArrayList<>(receipts);
    nextReceipts.add(new Receipt(stage, resultDigest));
    return new GenerationRebuildProgress(plan, sourceCut, nextReceipts, pageCheckpoints);
  }

  private boolean isPageCheckpointSuccessorOf(GenerationRebuildProgress previous) {
    if (pageCheckpoints.size() < previous.pageCheckpoints.size()
        || pageCheckpoints.size() > previous.pageCheckpoints.size() + 1) return false;
    for (PageCheckpoint prior : previous.pageCheckpoints) {
      if (pageCheckpoint(prior.streamId()).isEmpty()) return false;
    }
    int changed = 0;
    for (PageCheckpoint current : pageCheckpoints) {
      PageCheckpoint prior = previous.pageCheckpoint(current.streamId()).orElse(null);
      if (current.equals(prior)) continue;
      changed++;
      if (current.pageCount() != (prior == null ? 1 : prior.pageCount() + 1)
          || prior != null && (prior.complete() || current.sourceRows() < prior.sourceRows()
              || current.sourceCells() < prior.sourceCells()
              || current.sourceBytes() < prior.sourceBytes()
              || current.lastSourceRow().isEmpty() && current.sourceRows() > 0
              || current.lastSourceRow().isPresent() && prior.lastSourceRow().isPresent()
                  && current.lastSourceRow().orElseThrow().compareTo(
                      prior.lastSourceRow().orElseThrow()) <= 0
                  && !(current.complete() && current.sourceRows() == prior.sourceRows()
                      && current.lastSourceRow().equals(prior.lastSourceRow()))
              || current.sourceRows() == prior.sourceRows()
                  && !(current.complete() && current.lastSourceRow().equals(prior.lastSourceRow())))) {
        return false;
      }
    }
    return changed == 1;
  }

  private void requirePageStreamsComplete() {
    List<String> expectedStreams = plan.importStreamIds();
    if (pageCheckpoints.size() != expectedStreams.size()) {
      throw new IllegalStateException("cannot record import completion with missing page streams");
    }
    for (String streamId : expectedStreams) {
      PageCheckpoint checkpoint = pageCheckpoint(streamId).orElse(null);
      if (checkpoint == null || !checkpoint.complete()) {
        throw new IllegalStateException("cannot record import completion with unfinished page streams");
      }
    }
  }

  private static List<PageCheckpoint> canonicalPageCheckpoints(GenerationRebuildPlan plan,
      List<PageCheckpoint> checkpoints, List<Receipt> receipts) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(checkpoints, "pageCheckpoints");
    if (checkpoints.size() > MAX_PAGE_STREAMS
        || !checkpoints.isEmpty() && receipts.size() < 2) {
      throw new IllegalArgumentException("page checkpoints do not match the import stage");
    }
    var ordered = checkpoints.stream()
        .map(checkpoint -> Objects.requireNonNull(checkpoint, "pageCheckpoint"))
        .sorted(Comparator.comparing(PageCheckpoint::streamId)).toList();
    for (int index = 1; index < ordered.size(); index++) {
      if (ordered.get(index - 1).streamId().equals(ordered.get(index).streamId())) {
        throw new IllegalArgumentException("duplicate generation rebuild page stream");
      }
    }
    List<String> plannedStreams = plan.importStreamIds();
    if (ordered.stream().anyMatch(checkpoint -> !plannedStreams.contains(checkpoint.streamId()))) {
      throw new IllegalArgumentException("page checkpoint stream is not part of the rebuild plan");
    }
    if (receipts.size() > Stage.DATA_IMPORTED.ordinal()
        && (ordered.size() != plannedStreams.size()
            || ordered.stream().anyMatch(checkpoint -> !checkpoint.complete()))) {
      throw new IllegalArgumentException(
          "completed import progress must contain every complete planned page stream");
    }
    return ordered;
  }

  private static ByteKey initialPageDigest(String streamId) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(PAGE_STATE_DOMAIN);
        writeString(output, streamId);
      }
      return sha256(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode page stream identity", impossible);
    }
  }

  private static ByteKey advancePageDigest(String streamId, ByteKey previousDigest,
      ByteKey pageDigest, Optional<ByteKey> lastSourceRow, long pageRows, long pageCells,
      long pageBytes, boolean complete) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(PAGE_STATE_DOMAIN);
        writeString(output, streamId);
        writeBytes(output, previousDigest);
        writeBytes(output, pageDigest);
        writeBytes(output, lastSourceRow.orElse(ByteKey.copyOf(new byte[0])));
        output.writeLong(pageRows);
        output.writeLong(pageCells);
        output.writeLong(pageBytes);
        output.writeBoolean(complete);
      }
      return sha256(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode page checkpoint", impossible);
    }
  }

  private void verifyRoot(RestoreRoot root) {
    RestoreRoot checked = Objects.requireNonNull(root, "root");
    checked.verify(plan, sourceCut);
    if (!checked.pageCheckpoints().equals(pageCheckpoints)) {
      throw new IllegalArgumentException("restore root does not contain the persisted import page receipts");
    }
    ByteKey importedContentDigest = checked.targetPhysicalContentDigest();
    if (resultDigest(Stage.DATA_IMPORTED)
        .filter(receipt -> !receipt.equals(importedContentDigest)).isPresent()) {
      throw new IllegalArgumentException("restore root differs from the persisted import receipt");
    }
    if (resultDigest(Stage.TARGET_VERIFIED)
        .filter(receipt -> !receipt.equals(checked.digest())).isPresent()) {
      throw new IllegalArgumentException("restore root differs from the persisted verification receipt");
    }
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
