package io.etcdhbase.core.maintenance;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.SystemRecordType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Versioned evidence for a retained generation closure, bound to a plan and a caller-supplied
 * source cut. Physical table proofs describe the bytes observed at each side; they may differ after
 * re-keying or rebuilding derived records. Logical proofs compare retained storage records and
 * system-record domains, while page receipts bind the durable resume checkpoints to the closed
 * import. This root does not authenticate the source cut or prove that source writers were fenced.
 */
public final class RestoreRoot {
  /** Current wire format: system-record proofs use stable {@code SystemRecordType.id()} values. */
  public static final int FORMAT_VERSION = 6;
  private static final int V5_FORMAT_VERSION = 5;
  private static final int LEGACY_FORMAT_VERSION = 4;
  public static final int TRANSFORMATION_VERSION = 4;
  public static final int LOGICAL_NORMALIZATION_VERSION = 1;
  private static final byte[] MAGIC = {'E', 'H', 'R', 'R'};
  private static final int DIGEST_BYTES = 32;
  private static final int MAX_TABLES = 64;
  private static final int MAX_DERIVED_PROOFS = 8;
  /** Exact enum order written by v4. Keep this list fixed for old proofs and plan digests. */
  private static final List<SystemRecordType> LEGACY_V4_SYSTEM_RECORD_TYPES = List.of(
      SystemRecordType.CONTROL,
      SystemRecordType.INVOCATION,
      SystemRecordType.MANIFEST,
      SystemRecordType.CANDIDATE,
      SystemRecordType.EVENT,
      SystemRecordType.DECISION,
      SystemRecordType.MATERIALIZATION,
      SystemRecordType.ROW_FENCE,
      SystemRecordType.SNAPSHOT_PIN,
      SystemRecordType.RECOVERY_CHECKPOINT,
      SystemRecordType.RESULT,
      SystemRecordType.TABLE_GROUP_IDENTITY,
      SystemRecordType.WORKSET,
      SystemRecordType.LEASE_STATE,
      SystemRecordType.LEASE_ENUMERATION,
      SystemRecordType.EXPIRY_CANDIDATE,
      SystemRecordType.AUXILIARY,
      SystemRecordType.LEASE_RESULT,
      SystemRecordType.LEASE_BINDING,
      SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
      SystemRecordType.EVENT_REVISION_INDEX,
      SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
      SystemRecordType.COMPACTION,
      SystemRecordType.MAINTENANCE_ALARM,
      SystemRecordType.DEPLOYMENT_BINDING);
  /** Exact v5 proof coverage. Adding a record type requires a new wire version and fixed set. */
  private static final List<SystemRecordType> V5_SYSTEM_RECORD_TYPES = List.of(
      SystemRecordType.CONTROL,
      SystemRecordType.INVOCATION,
      SystemRecordType.MANIFEST,
      SystemRecordType.CANDIDATE,
      SystemRecordType.EVENT,
      SystemRecordType.DECISION,
      SystemRecordType.MATERIALIZATION,
      SystemRecordType.ROW_FENCE,
      SystemRecordType.SNAPSHOT_PIN,
      SystemRecordType.RECOVERY_CHECKPOINT,
      SystemRecordType.RESULT,
      SystemRecordType.TABLE_GROUP_IDENTITY,
      SystemRecordType.WORKSET,
      SystemRecordType.LEASE_STATE,
      SystemRecordType.LEASE_ENUMERATION,
      SystemRecordType.EXPIRY_CANDIDATE,
      SystemRecordType.AUXILIARY,
      SystemRecordType.LEASE_RESULT,
      SystemRecordType.LEASE_BINDING,
      SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
      SystemRecordType.EVENT_REVISION_INDEX,
      SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
      SystemRecordType.COMPACTION,
      SystemRecordType.MEMBER_DIRECTORY_ROOT,
      SystemRecordType.MEMBER_DIRECTORY_PAGE,
      SystemRecordType.MAINTENANCE_ALARM,
      SystemRecordType.DEPLOYMENT_BINDING);
  /** Exact v6 coverage includes the generation-bound ACTIVE marker. */
  private static final List<SystemRecordType> V6_SYSTEM_RECORD_TYPES = List.of(
      SystemRecordType.CONTROL,
      SystemRecordType.INVOCATION,
      SystemRecordType.MANIFEST,
      SystemRecordType.CANDIDATE,
      SystemRecordType.EVENT,
      SystemRecordType.DECISION,
      SystemRecordType.MATERIALIZATION,
      SystemRecordType.ROW_FENCE,
      SystemRecordType.SNAPSHOT_PIN,
      SystemRecordType.RECOVERY_CHECKPOINT,
      SystemRecordType.RESULT,
      SystemRecordType.TABLE_GROUP_IDENTITY,
      SystemRecordType.WORKSET,
      SystemRecordType.LEASE_STATE,
      SystemRecordType.LEASE_ENUMERATION,
      SystemRecordType.EXPIRY_CANDIDATE,
      SystemRecordType.AUXILIARY,
      SystemRecordType.LEASE_RESULT,
      SystemRecordType.LEASE_BINDING,
      SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
      SystemRecordType.EVENT_REVISION_INDEX,
      SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
      SystemRecordType.COMPACTION,
      SystemRecordType.BOOTSTRAP_ACTIVE,
      SystemRecordType.MEMBER_DIRECTORY_ROOT,
      SystemRecordType.MEMBER_DIRECTORY_PAGE,
      SystemRecordType.MAINTENANCE_ALARM,
      SystemRecordType.DEPLOYMENT_BINDING);
  private static final int MAX_SYSTEM_RECORD_TYPE_PROOFS = V6_SYSTEM_RECORD_TYPES.size();
  private static final int MAX_IDENTITY_BYTES = 256;
  private static final int MAX_TABLE_ID_BYTES = 128;
  private static final int MAX_PAGE_STREAM_ID_BYTES = 160;
  private static final int MAX_ENCODED_BYTES = 1 << 20;
  private static final Pattern TABLE_ID = Pattern.compile("[A-Za-z][A-Za-z0-9_.-]{0,127}");

  private record RootHeader(int formatVersion, int transformationVersion, ByteKey planDigest,
      long targetGenerationId, long targetClusterId, ByteKey targetProfileFingerprint,
      ByteKey targetDescriptorDigest, SourceCut sourceCut) {}

  private record DecodedRoot(RootHeader header, List<TableProof> tableProofs,
      SystemTableProof systemTableProof,
      List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints) {}

  /** Caller-supplied closed control cut; this record validates its shape, not its authenticity. */
  public record SourceCut(long clusterId, long ownerEpoch, long stateVersion,
      long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, long compactRevision) {
    public SourceCut {
      if (clusterId == 0 || ownerEpoch < 0 || stateVersion <= 0 || publishedSequence < 0
          || publishedRevision <= 0 || finalizedSequence != publishedSequence
          || finalizedRevision != publishedRevision || compactRevision < 0
          || compactRevision > finalizedRevision) {
        throw new IllegalArgumentException("source cut is not a closed, valid control state");
      }
    }
  }

  /** Exact physical evidence for a raw HBase table scan, including versions and tombstones. */
  public record PhysicalProof(long rowCount, long cellCount, long encodedBytes,
      ByteKey contentDigest) {
    public PhysicalProof {
      requireDigest(contentDigest, "physical contentDigest");
      if (rowCount < 0 || cellCount < rowCount || encodedBytes < 0) {
        throw new IllegalArgumentException("invalid physical table proof");
      }
    }
  }

  /**
   * Version 1 normalization hashes retained data by logical key and revision, decoded metadata,
   * value bytes, and Lease identity/incarnation/deadline. It excludes physical row keys, profile
   * descriptors, and rebuilt guards/indexes. Counts and digests must match across source/target.
   */
  public record LogicalProof(int normalizationVersion, long sourceRecordCount,
      long targetRecordCount, ByteKey sourceDigest, ByteKey targetDigest) {
    public LogicalProof {
      requireDigest(sourceDigest, "source logical digest");
      requireDigest(targetDigest, "target logical digest");
      if (normalizationVersion != LOGICAL_NORMALIZATION_VERSION || sourceRecordCount < 0
          || targetRecordCount != sourceRecordCount || !sourceDigest.equals(targetDigest)) {
        throw new IllegalArgumentException("source and target logical content do not match");
      }
    }
  }

  /** Rebuilt target-side guards or indexes, checked against the expected target-profile output. */
  public record DerivedProof(DerivedDomain domain, long expectedRowCount, long observedRowCount,
      long expectedCellCount, long observedCellCount, long expectedEncodedBytes,
      long observedEncodedBytes, ByteKey expectedDigest, ByteKey observedDigest) {
    public DerivedProof {
      Objects.requireNonNull(domain, "domain");
      requireDigest(expectedDigest, "expected derived digest");
      requireDigest(observedDigest, "observed derived digest");
      if (expectedRowCount < 0 || observedRowCount != expectedRowCount
          || expectedCellCount < expectedRowCount || observedCellCount != expectedCellCount
          || expectedEncodedBytes < 0 || observedEncodedBytes != expectedEncodedBytes
          || !expectedDigest.equals(observedDigest)) {
        throw new IllegalArgumentException("rebuilt target state differs from its strong readback");
      }
    }
  }

  /** Finite set of target-side materialization structures rebuilt during import. */
  public enum DerivedDomain {
    CURRENT_ROW_GUARD,
    HISTORY_ROW_GUARD,
    NATIVE_ROW_GUARD,
    EVENT_REVISION_INDEX,
    LEASE_ENUMERATION,
    LEASE_EXPIRY_CANDIDATE
  }

  /** A logical table pairing with independent physical and normalized content evidence. */
  public record TableProof(String tableId, ByteKey sourcePhysicalTable,
      ByteKey targetPhysicalTable, PhysicalProof sourcePhysical, PhysicalProof targetPhysical,
      LogicalProof logical, List<DerivedProof> derived) {
    public TableProof {
      Objects.requireNonNull(tableId, "tableId");
      requireTableId(tableId);
      requireIdentity(sourcePhysicalTable, "sourcePhysicalTable");
      requireIdentity(targetPhysicalTable, "targetPhysicalTable");
      Objects.requireNonNull(sourcePhysical, "sourcePhysical");
      Objects.requireNonNull(targetPhysical, "targetPhysical");
      Objects.requireNonNull(logical, "logical");
      if (sourcePhysicalTable.equals(targetPhysicalTable)) {
        throw new IllegalArgumentException("restore must use a fresh target table name");
      }
      derived = canonicalDerived(derived);
    }
  }

  /** Normalized per-type evidence for one raw system-record domain. */
  public record SystemRecordTypeProof(SystemRecordType type, long sourceRowCount,
      long targetRowCount, long sourceRetiredRowCount, long targetRetiredRowCount,
      ByteKey sourceDigest, ByteKey targetDigest) {
    public SystemRecordTypeProof {
      Objects.requireNonNull(type, "type");
      requireDigest(sourceDigest, "source system-record digest");
      requireDigest(targetDigest, "target system-record digest");
      if (sourceRowCount < 0 || targetRowCount < 0 || sourceRetiredRowCount < 0
          || targetRetiredRowCount < 0 || sourceRetiredRowCount > sourceRowCount
          || targetRetiredRowCount > targetRowCount) {
        throw new IllegalArgumentException("invalid system-record type proof");
      }
    }
  }

  /** Exact physical and logical evidence for the separately bound system-record table. */
  public record SystemTableProof(String tableId, ByteKey sourcePhysicalTable,
      ByteKey targetPhysicalTable, ByteKey sourceBindingFingerprint,
      ByteKey targetBindingFingerprint, int sourceKeyCodecFormat, int targetKeyCodecFormat,
      PhysicalProof sourcePhysical, PhysicalProof targetPhysical,
      List<SystemRecordTypeProof> recordTypeProofs) {
    public SystemTableProof {
      Objects.requireNonNull(tableId, "tableId");
      requireTableId(tableId);
      requireIdentity(sourcePhysicalTable, "source system physical table");
      requireIdentity(targetPhysicalTable, "target system physical table");
      if (sourcePhysicalTable.equals(targetPhysicalTable)) {
        throw new IllegalArgumentException("system restore must use a fresh target table name");
      }
      requireDigest(sourceBindingFingerprint, "source system binding fingerprint");
      requireDigest(targetBindingFingerprint, "target system binding fingerprint");
      if (sourceKeyCodecFormat <= 0 || targetKeyCodecFormat <= 0) {
        throw new IllegalArgumentException("system key codec formats must be positive");
      }
      Objects.requireNonNull(sourcePhysical, "sourcePhysical");
      Objects.requireNonNull(targetPhysical, "targetPhysical");
      recordTypeProofs = canonicalSystemRecordTypeProofs(recordTypeProofs);
      long sourceRows = sumCounts(recordTypeProofs, SystemRecordTypeProof::sourceRowCount);
      long targetRows = sumCounts(recordTypeProofs, SystemRecordTypeProof::targetRowCount);
      long sourceRetired = sumCounts(recordTypeProofs,
          SystemRecordTypeProof::sourceRetiredRowCount);
      long targetRetired = sumCounts(recordTypeProofs,
          SystemRecordTypeProof::targetRetiredRowCount);
      if (sourcePhysical.rowCount() != sourceRows || targetPhysical.rowCount() != targetRows
          || sourcePhysical.cellCount() != Math.addExact(sourceRows, sourceRetired)
          || targetPhysical.cellCount() != Math.addExact(targetRows, targetRetired)) {
        throw new IllegalArgumentException("system physical proof differs from its record-type counts");
      }
    }
  }

  private final ByteKey planDigest;
  private final int formatVersion;
  private final int transformationVersion;
  private final long targetGenerationId;
  private final long targetClusterId;
  private final ByteKey targetProfileFingerprint;
  private final ByteKey targetDescriptorDigest;
  private final SourceCut sourceCut;
  private final List<TableProof> tableProofs;
  private final SystemTableProof systemTableProof;
  private final List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints;
  private final ByteKey digest;

  private RestoreRoot(int formatVersion, int transformationVersion, ByteKey planDigest,
      long targetGenerationId, long targetClusterId,
      ByteKey targetProfileFingerprint, ByteKey targetDescriptorDigest, SourceCut sourceCut,
      List<TableProof> tableProofs, SystemTableProof systemTableProof,
      List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints, ByteKey digest) {
    if (!isSupportedFormat(formatVersion, transformationVersion)) {
      throw new IllegalArgumentException("unsupported restore-root format or transformation");
    }
    requireDigest(planDigest, "planDigest");
    requireDigest(targetProfileFingerprint, "targetProfileFingerprint");
    requireDigest(targetDescriptorDigest, "targetDescriptorDigest");
    if (targetGenerationId <= 0 || targetClusterId == 0) {
      throw new IllegalArgumentException("invalid target generation or cluster ID");
    }
    Objects.requireNonNull(sourceCut, "sourceCut");
    requireDigest(digest, "digest");
    this.formatVersion = formatVersion;
    this.transformationVersion = transformationVersion;
    this.planDigest = planDigest;
    this.targetGenerationId = targetGenerationId;
    this.targetClusterId = targetClusterId;
    this.targetProfileFingerprint = targetProfileFingerprint;
    this.targetDescriptorDigest = targetDescriptorDigest;
    this.sourceCut = sourceCut;
    this.tableProofs = canonicalProofs(tableProofs);
    this.systemTableProof = Objects.requireNonNull(systemTableProof, "systemTableProof");
    this.pageCheckpoints = Objects.requireNonNull(pageCheckpoints, "pageCheckpoints").stream()
        .map(checkpoint -> Objects.requireNonNull(checkpoint, "pageCheckpoint"))
        .sorted(java.util.Comparator.comparing(GenerationRebuildProgress.PageCheckpoint::streamId))
        .toList();
    this.digest = digest;
    if (!digest.equals(sha256(encodePayload(formatVersion, transformationVersion, planDigest,
        targetGenerationId, targetClusterId,
        targetProfileFingerprint, targetDescriptorDigest, sourceCut, this.tableProofs,
        this.systemTableProof, this.pageCheckpoints)))) {
      throw new IllegalArgumentException("restore-root digest does not match its content");
    }
  }

  public static RestoreRoot create(GenerationRebuildPlan plan, SourceCut sourceCut,
      List<TableProof> tableProofs, SystemTableProof systemTableProof,
      List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(sourceCut, "sourceCut");
    if (sourceCut.clusterId() != plan.source().clusterId()) {
      throw new IllegalArgumentException("source cut belongs to another source cluster");
    }
    List<TableProof> canonical = canonicalProofs(tableProofs);
    validateTableCoverage(plan, canonical);
    Objects.requireNonNull(systemTableProof, "systemTableProof");
    validateSystemTableCoverage(plan, systemTableProof, FORMAT_VERSION);
    List<GenerationRebuildProgress.PageCheckpoint> canonicalPages = canonicalPageCheckpoints(
        plan, canonical, systemTableProof, pageCheckpoints);
    ByteKey planDigest = plan.digest();
    long targetGenerationId = plan.target().generationId();
    long targetClusterId = plan.target().clusterId();
    ByteKey targetProfileFingerprint = plan.target().profileFingerprint();
    ByteKey targetDescriptorDigest = plan.target().descriptorDigest();
    byte[] payload = encodePayload(FORMAT_VERSION, TRANSFORMATION_VERSION, planDigest,
        targetGenerationId, targetClusterId,
        targetProfileFingerprint, targetDescriptorDigest, sourceCut, canonical,
        systemTableProof, canonicalPages);
    return new RestoreRoot(FORMAT_VERSION, TRANSFORMATION_VERSION, planDigest,
        targetGenerationId, targetClusterId,
        targetProfileFingerprint, targetDescriptorDigest, sourceCut, canonical,
        systemTableProof, canonicalPages, sha256(payload));
  }

  public static RestoreRoot decode(byte[] encoded, GenerationRebuildPlan expectedPlan) {
    Objects.requireNonNull(encoded, "encoded");
    Objects.requireNonNull(expectedPlan, "expectedPlan");
    byte[] payload = checkedPayload(encoded);
    int payloadLength = encoded.length - DIGEST_BYTES;
    ByteKey suppliedDigest = ByteKey.copyOf(
        Arrays.copyOfRange(encoded, payloadLength, encoded.length));
    try (var input = new DataInputStream(new ByteArrayInputStream(payload))) {
      DecodedRoot decoded = readRoot(input);
      RootHeader header = decoded.header();
      RestoreRoot root = new RestoreRoot(header.formatVersion(), header.transformationVersion(),
          header.planDigest(), header.targetGenerationId(),
          header.targetClusterId(), header.targetProfileFingerprint(),
          header.targetDescriptorDigest(), header.sourceCut(), decoded.tableProofs(),
          decoded.systemTableProof(), decoded.pageCheckpoints(), suppliedDigest);
      verifyCanonicalRoot(root, expectedPlan, encoded);
      return root;
    } catch (IOException malformed) {
      throw new IllegalArgumentException("invalid restore-root encoding", malformed);
    }
  }

  private static byte[] checkedPayload(byte[] encoded) {
    if (encoded.length <= DIGEST_BYTES || encoded.length > MAX_ENCODED_BYTES) {
      throw new IllegalArgumentException("invalid restore-root length");
    }
    int payloadLength = encoded.length - DIGEST_BYTES;
    byte[] payload = Arrays.copyOf(encoded, payloadLength);
    ByteKey suppliedDigest = ByteKey.copyOf(
        Arrays.copyOfRange(encoded, payloadLength, encoded.length));
    if (!MessageDigest.isEqual(sha256(payload).bytes(), suppliedDigest.bytes())) {
      throw new IllegalArgumentException("restore-root digest mismatch");
    }
    return payload;
  }

  private static DecodedRoot readRoot(DataInputStream input) throws IOException {
    RootHeader header = readRootHeader(input);
    List<TableProof> tableProofs = readTableProofs(input);
    SystemTableProof systemTableProof = readSystemTableProof(input, header.formatVersion());
    List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints = readPageCheckpoints(input);
    if (input.available() != 0) throw new IllegalArgumentException("trailing restore-root data");
    return new DecodedRoot(header, tableProofs, systemTableProof, pageCheckpoints);
  }

  private static RootHeader readRootHeader(DataInputStream input) throws IOException {
    byte[] magic = new byte[MAGIC.length];
    input.readFully(magic);
    int version = input.readInt();
    int transformationVersion = input.readInt();
    if (!Arrays.equals(magic, MAGIC) || !isSupportedFormat(version, transformationVersion)) {
      throw new IllegalArgumentException("unsupported restore-root format or transformation");
    }
    return new RootHeader(version, transformationVersion, readBytes(input, DIGEST_BYTES),
        input.readLong(), input.readLong(), readBytes(input, DIGEST_BYTES),
        readBytes(input, DIGEST_BYTES), readSourceCut(input));
  }

  private static boolean isSupportedFormat(int formatVersion, int transformationVersion) {
    return (formatVersion == LEGACY_FORMAT_VERSION || formatVersion == V5_FORMAT_VERSION
        || formatVersion == FORMAT_VERSION)
        && transformationVersion == TRANSFORMATION_VERSION;
  }

  private static List<TableProof> readTableProofs(DataInputStream input) throws IOException {
    int tableCount = input.readInt();
    if (tableCount < 1 || tableCount >= MAX_TABLES) {
      throw new IllegalArgumentException("invalid restore-root table count");
    }
    List<TableProof> proofs = new ArrayList<>(tableCount);
    for (int index = 0; index < tableCount; index++) {
      proofs.add(readTableProof(input));
    }
    return List.copyOf(proofs);
  }

  private static TableProof readTableProof(DataInputStream input) throws IOException {
    String tableId = readTableId(input);
    ByteKey source = readBytes(input, MAX_IDENTITY_BYTES);
    ByteKey target = readBytes(input, MAX_IDENTITY_BYTES);
    PhysicalProof sourcePhysical = readPhysicalProof(input);
    PhysicalProof targetPhysical = readPhysicalProof(input);
    LogicalProof logical = new LogicalProof(input.readInt(), input.readLong(), input.readLong(),
        readBytes(input, DIGEST_BYTES), readBytes(input, DIGEST_BYTES));
    return new TableProof(tableId, source, target, sourcePhysical, targetPhysical, logical,
        readDerivedProofs(input));
  }

  private static List<DerivedProof> readDerivedProofs(DataInputStream input) throws IOException {
    int derivedCount = input.readInt();
    if (derivedCount < 0 || derivedCount > MAX_DERIVED_PROOFS) {
      throw new IllegalArgumentException("invalid restore-root derived proof count");
    }
    List<DerivedProof> proofs = new ArrayList<>(derivedCount);
    for (int index = 0; index < derivedCount; index++) {
      int domainId = input.readInt();
      if (domainId < 0 || domainId >= DerivedDomain.values().length) {
        throw new IllegalArgumentException("unknown restore-root derived domain");
      }
      proofs.add(new DerivedProof(DerivedDomain.values()[domainId], input.readLong(),
          input.readLong(), input.readLong(), input.readLong(), input.readLong(),
          input.readLong(), readBytes(input, DIGEST_BYTES), readBytes(input, DIGEST_BYTES)));
    }
    return List.copyOf(proofs);
  }

  private static List<GenerationRebuildProgress.PageCheckpoint> readPageCheckpoints(
      DataInputStream input) throws IOException {
    int pageCount = input.readInt();
    if (pageCount < 1 || pageCount > GenerationRebuildProgress.MAX_PAGE_STREAMS) {
      throw new IllegalArgumentException("invalid restore-root page receipt count");
    }
    List<GenerationRebuildProgress.PageCheckpoint> checkpoints = new ArrayList<>(pageCount);
    for (int index = 0; index < pageCount; index++) {
      checkpoints.add(readPageCheckpoint(input));
    }
    return List.copyOf(checkpoints);
  }

  private static void verifyCanonicalRoot(RestoreRoot root, GenerationRebuildPlan expectedPlan,
      byte[] encoded) {
    root.verify(expectedPlan);
    if (!Arrays.equals(root.encode(), encoded)) {
      throw new IllegalArgumentException("restore-root encoding is not canonical");
    }
  }

  public int formatVersion() { return formatVersion; }
  public int transformationVersion() { return transformationVersion; }
  public ByteKey planDigest() { return planDigest; }
  public long targetGenerationId() { return targetGenerationId; }
  public long targetClusterId() { return targetClusterId; }
  public ByteKey targetProfileFingerprint() { return targetProfileFingerprint; }
  public ByteKey targetDescriptorDigest() { return targetDescriptorDigest; }
  public SourceCut sourceCut() { return sourceCut; }
  public List<TableProof> tableProofs() { return tableProofs; }
  public SystemTableProof systemTableProof() { return systemTableProof; }
  public List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints() {
    return pageCheckpoints;
  }
  public ByteKey digest() { return digest; }

  /** Aggregate of exact source physical scans, suitable as the source-side closure evidence. */
  public ByteKey sourcePhysicalClosureDigest() {
    return aggregateProofDigest((proof, output) -> writePhysicalAggregate(output,
        proof.tableId(), proof.sourcePhysicalTable(), proof.sourcePhysical()),
        (proof, output) -> writeSystemPhysicalAggregate(output, proof, true),
        new byte[] {'E', 'H', 'R', 'S', 3});
  }

  /** Aggregate of exact target physical scans, including rebuilt guards and indexes. */
  public ByteKey targetPhysicalContentDigest() {
    return aggregateProofDigest((proof, output) -> writePhysicalAggregate(output,
        proof.tableId(), proof.targetPhysicalTable(), proof.targetPhysical()),
        (proof, output) -> writeSystemPhysicalAggregate(output, proof, false),
        new byte[] {'E', 'H', 'R', 'T', 3});
  }

  /** Aggregate of the explicitly normalized logical records preserved by the import. */
  public ByteKey logicalClosureDigest() {
    return aggregateProofDigest((proof, output) -> {
      writeString(output, proof.tableId());
      output.writeInt(proof.logical().normalizationVersion());
      output.writeLong(proof.logical().sourceRecordCount());
      writeBytes(output, proof.logical().sourceDigest());
    }, (proof, output) -> {
      writeString(output, proof.tableId());
      writeBytes(output, proof.sourceBindingFingerprint());
      writeBytes(output, proof.targetBindingFingerprint());
      output.writeInt(proof.sourceKeyCodecFormat());
      output.writeInt(proof.targetKeyCodecFormat());
      output.writeInt(proof.recordTypeProofs().size());
      for (SystemRecordTypeProof typeProof : proof.recordTypeProofs()) {
        writeSystemRecordTypeIdentity(output, typeProof.type(), formatVersion);
        output.writeLong(typeProof.sourceRowCount());
        output.writeLong(typeProof.targetRowCount());
        output.writeLong(typeProof.sourceRetiredRowCount());
        output.writeLong(typeProof.targetRetiredRowCount());
        writeBytes(output, typeProof.sourceDigest());
        writeBytes(output, typeProof.targetDigest());
      }
    }, switch (formatVersion) {
      case LEGACY_FORMAT_VERSION -> new byte[] {'E', 'H', 'R', 'L', 2};
      case V5_FORMAT_VERSION -> new byte[] {'E', 'H', 'R', 'L', 3};
      case FORMAT_VERSION -> new byte[] {'E', 'H', 'R', 'L', 4};
      default -> throw new IllegalStateException("unsupported restore-root format version");
    });
  }

  /** Aggregate of target-profile guards and indexes rebuilt and then strongly read back. */
  public ByteKey targetDerivedContentDigest() {
    return aggregateProofDigest((proof, output) -> {
      writeString(output, proof.tableId());
      output.writeInt(proof.derived().size());
      for (DerivedProof derived : proof.derived()) {
        output.writeInt(derived.domain().ordinal());
        output.writeLong(derived.observedRowCount());
        output.writeLong(derived.observedCellCount());
        output.writeLong(derived.observedEncodedBytes());
        writeBytes(output, derived.observedDigest());
      }
    }, new byte[] {'E', 'H', 'R', 'D', 1});
  }

  /** Verifies the operation, exact target generation/profile/descriptors, and paired table set. */
  public void verify(GenerationRebuildPlan plan) {
    Objects.requireNonNull(plan, "plan");
    if (!plan.digest().equals(planDigest)
        || plan.source().clusterId() != sourceCut.clusterId()
        || plan.target().generationId() != targetGenerationId
        || plan.target().clusterId() != targetClusterId
        || !plan.target().profileFingerprint().equals(targetProfileFingerprint)
        || !plan.target().descriptorDigest().equals(targetDescriptorDigest)) {
      throw new IllegalArgumentException("restore root belongs to another generation plan");
    }
    validateTableCoverage(plan, tableProofs);
    validateSystemTableCoverage(plan, systemTableProof, formatVersion);
    canonicalPageCheckpoints(plan, tableProofs, systemTableProof, pageCheckpoints);
  }

  public void verify(GenerationRebuildPlan plan, SourceCut expectedSourceCut) {
    verify(plan);
    if (!sourceCut.equals(Objects.requireNonNull(expectedSourceCut, "expectedSourceCut"))) {
      throw new IllegalArgumentException("restore root belongs to another source cut");
    }
  }

  public byte[] encode() {
    byte[] payload = encodePayload(formatVersion, transformationVersion, planDigest,
        targetGenerationId, targetClusterId,
        targetProfileFingerprint, targetDescriptorDigest, sourceCut, tableProofs,
        systemTableProof, pageCheckpoints);
    byte[] encoded = Arrays.copyOf(payload, payload.length + DIGEST_BYTES);
    System.arraycopy(digest.bytes(), 0, encoded, payload.length, DIGEST_BYTES);
    return encoded;
  }

  private ByteKey aggregateProofDigest(ProofWriter writer, byte[] domain) {
    return aggregateProofDigest(writer, null, domain);
  }

  private ByteKey aggregateProofDigest(ProofWriter writer, SystemProofWriter systemWriter,
      byte[] domain) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(domain);
        output.writeInt(tableProofs.size() + (systemWriter == null ? 0 : 1));
        for (TableProof proof : tableProofs) writer.write(proof, output);
        if (systemWriter != null) systemWriter.write(systemTableProof, output);
      }
      return sha256(bytes.toByteArray());
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode restore-root aggregate digest", impossible);
    }
  }

  private static List<TableProof> canonicalProofs(List<TableProof> proofs) {
    Objects.requireNonNull(proofs, "tableProofs");
    if (proofs.isEmpty() || proofs.size() > MAX_TABLES) {
      throw new IllegalArgumentException("invalid restore-root table count");
    }
    List<TableProof> canonical = proofs.stream()
        .map(proof -> Objects.requireNonNull(proof, "tableProof"))
        .sorted(java.util.Comparator.comparing(TableProof::tableId)).toList();
    var tableIds = new HashSet<String>();
    for (TableProof proof : canonical) {
      if (!tableIds.add(proof.tableId())) {
        throw new IllegalArgumentException("duplicate restore-root table ID");
      }
    }
    return canonical;
  }

  private static List<SystemRecordTypeProof> canonicalSystemRecordTypeProofs(
      List<SystemRecordTypeProof> proofs) {
    Objects.requireNonNull(proofs, "recordTypeProofs");
    if (proofs.isEmpty() || proofs.size() > MAX_SYSTEM_RECORD_TYPE_PROOFS) {
      throw new IllegalArgumentException("restore root must cover every system-record type");
    }
    List<SystemRecordTypeProof> canonical = proofs.stream()
        .map(proof -> Objects.requireNonNull(proof, "systemRecordTypeProof"))
        .sorted(java.util.Comparator.comparingInt(proof -> proof.type().id())).toList();
    List<SystemRecordType> types = canonical.stream().map(SystemRecordTypeProof::type).toList();
    if (!types.equals(LEGACY_V4_SYSTEM_RECORD_TYPES) && !types.equals(V5_SYSTEM_RECORD_TYPES)
        && !types.equals(V6_SYSTEM_RECORD_TYPES)) {
      throw new IllegalArgumentException("restore-root system-record types are missing or duplicated");
    }
    return canonical;
  }

  private static List<SystemRecordType> systemRecordTypesForVersion(int formatVersion) {
    return switch (formatVersion) {
      case LEGACY_FORMAT_VERSION -> LEGACY_V4_SYSTEM_RECORD_TYPES;
      case V5_FORMAT_VERSION -> V5_SYSTEM_RECORD_TYPES;
      case FORMAT_VERSION -> V6_SYSTEM_RECORD_TYPES;
      default -> throw new IllegalArgumentException("unsupported restore-root format version");
    };
  }

  /** Returns the persisted v4 position without depending on the current Java enum order. */
  static int legacyV4Ordinal(SystemRecordType type) {
    int ordinal = LEGACY_V4_SYSTEM_RECORD_TYPES.indexOf(Objects.requireNonNull(type, "type"));
    if (ordinal < 0) {
      throw new IllegalArgumentException("system-record type is absent from the v4 plan format");
    }
    return ordinal;
  }

  private static void writeSystemRecordTypeIdentity(DataOutputStream output,
      SystemRecordType type, int formatVersion) throws IOException {
    output.writeInt(formatVersion == LEGACY_FORMAT_VERSION ? legacyV4Ordinal(type) : type.id());
  }

  private static long sumCounts(List<SystemRecordTypeProof> proofs,
      java.util.function.ToLongFunction<SystemRecordTypeProof> count) {
    long total = 0;
    for (SystemRecordTypeProof proof : proofs) total = Math.addExact(total, count.applyAsLong(proof));
    return total;
  }

  private static List<DerivedProof> canonicalDerived(List<DerivedProof> proofs) {
    Objects.requireNonNull(proofs, "derived");
    if (proofs.size() > MAX_DERIVED_PROOFS) {
      throw new IllegalArgumentException("too many restore-root derived proofs");
    }
    List<DerivedProof> canonical = proofs.stream()
        .map(proof -> Objects.requireNonNull(proof, "derivedProof"))
        .sorted(java.util.Comparator.comparing(DerivedProof::domain)).toList();
    for (int index = 1; index < canonical.size(); index++) {
      if (canonical.get(index - 1).domain() == canonical.get(index).domain()) {
        throw new IllegalArgumentException("duplicate restore-root derived domain");
      }
    }
    return canonical;
  }

  private static void validateTableCoverage(GenerationRebuildPlan plan, List<TableProof> proofs) {
    if (proofs.size() != plan.tableMappings().size()) {
      throw new IllegalArgumentException("restore root does not cover the planned table set");
    }
    Map<String, GenerationRebuildPlan.TableMapping> mappings = new HashMap<>();
    for (GenerationRebuildPlan.TableMapping mapping : plan.tableMappings()) {
      mappings.put(mapping.tableId(), mapping);
    }
    for (TableProof proof : proofs) {
      GenerationRebuildPlan.TableMapping mapping = mappings.remove(proof.tableId());
      if (mapping == null || !mapping.sourcePhysicalTable().equals(proof.sourcePhysicalTable())
          || !mapping.targetPhysicalTable().equals(proof.targetPhysicalTable())) {
        throw new IllegalArgumentException("restore-root table proof does not match its planned pair");
      }
      if (!new HashSet<>(mapping.requiredDerivedDomains()).equals(
          proof.derived().stream().map(DerivedProof::domain).collect(java.util.stream.Collectors.toSet()))) {
        throw new IllegalArgumentException("restore-root does not cover the planned derived domains");
      }
    }
    if (!mappings.isEmpty()) throw new IllegalArgumentException("restore root omits a planned table");
  }

  private static void validateSystemTableCoverage(GenerationRebuildPlan plan,
      SystemTableProof proof, int formatVersion) {
    GenerationRebuildPlan.SystemTableMapping mapping = plan.systemTableMapping();
    if (!mapping.tableId().equals(proof.tableId())
        || !mapping.sourcePhysicalTable().equals(proof.sourcePhysicalTable())
        || !mapping.targetPhysicalTable().equals(proof.targetPhysicalTable())
        || !mapping.sourceBindingFingerprint().equals(proof.sourceBindingFingerprint())
        || !mapping.targetBindingFingerprint().equals(proof.targetBindingFingerprint())
        || mapping.sourceKeyCodecFormat() != proof.sourceKeyCodecFormat()
        || mapping.targetKeyCodecFormat() != proof.targetKeyCodecFormat()) {
      throw new IllegalArgumentException("restore-root system table proof differs from its binding plan");
    }
    List<SystemRecordType> expectedTypes = systemRecordTypesForVersion(formatVersion);
    if (!proof.recordTypeProofs().stream().map(SystemRecordTypeProof::type).toList()
        .equals(expectedTypes)) {
      throw new IllegalArgumentException("restore-root system closure does not cover every record type");
    }
    for (SystemRecordTypeProof typeProof : proof.recordTypeProofs()) {
      boolean retained = mapping.retainedRecordTypes().contains(typeProof.type());
      if (retained) {
        if (typeProof.sourceRowCount() != typeProof.targetRowCount()
            || typeProof.sourceRetiredRowCount() != typeProof.targetRetiredRowCount()) {
          throw new IllegalArgumentException("retained system-record count differs after import");
        }
        boolean tableIdentity = typeProof.type() == SystemRecordType.TABLE_GROUP_IDENTITY;
        if (!tableIdentity || plan.source().clusterId() == plan.target().clusterId()) {
          if (!typeProof.sourceDigest().equals(typeProof.targetDigest())) {
            throw new IllegalArgumentException("retained system-record content differs after import");
          }
        }
      } else if (typeProof.targetRowCount() != 0 || typeProof.targetRetiredRowCount() != 0) {
        throw new IllegalArgumentException("excluded control or maintenance records reached the target");
      }
      if (typeProof.type() == SystemRecordType.TABLE_GROUP_IDENTITY
          && (typeProof.sourceRowCount() != 1 || typeProof.targetRowCount() != 1
              || typeProof.sourceRetiredRowCount() != 0 || typeProof.targetRetiredRowCount() != 0)) {
        throw new IllegalArgumentException("system table must preserve one live group identity record");
      }
    }
  }

  private static List<GenerationRebuildProgress.PageCheckpoint> canonicalPageCheckpoints(
      GenerationRebuildPlan plan, List<TableProof> tableProofs, SystemTableProof systemProof,
      List<GenerationRebuildProgress.PageCheckpoint> checkpoints) {
    Objects.requireNonNull(checkpoints, "pageCheckpoints");
    List<String> expectedStreams = plan.importStreamIds();
    if (checkpoints.size() != expectedStreams.size()) {
      throw new IllegalArgumentException("restore root must cover every persisted import stream");
    }
    List<GenerationRebuildProgress.PageCheckpoint> canonical = checkpoints.stream()
        .map(checkpoint -> Objects.requireNonNull(checkpoint, "pageCheckpoint"))
        .sorted(java.util.Comparator.comparing(GenerationRebuildProgress.PageCheckpoint::streamId))
        .toList();
    Map<String, GenerationRebuildProgress.PageCheckpoint> byStream = new HashMap<>();
    for (GenerationRebuildProgress.PageCheckpoint checkpoint : canonical) {
      if (byStream.put(checkpoint.streamId(), checkpoint) != null || !checkpoint.complete()) {
        throw new IllegalArgumentException("restore root contains duplicate or unfinished page receipts");
      }
    }
    if (!canonical.stream().map(GenerationRebuildProgress.PageCheckpoint::streamId).toList()
        .equals(expectedStreams)) {
      throw new IllegalArgumentException("restore root page receipts differ from the planned import streams");
    }

    Map<String, TableProof> storageProofs = new HashMap<>();
    tableProofs.forEach(proof -> storageProofs.put(proof.tableId(), proof));
    for (GenerationRebuildPlan.TableMapping mapping : plan.tableMappings()) {
      TableProof proof = storageProofs.get(mapping.tableId());
      GenerationRebuildProgress.PageCheckpoint checkpoint =
          byStream.get("storage:" + mapping.tableId());
      requirePageCounts(checkpoint, proof.sourcePhysical());
    }
    requirePageCounts(byStream.get("system:" + plan.systemTableMapping().tableId()),
        systemProof.sourcePhysical());
    return canonical;
  }

  private static void requirePageCounts(GenerationRebuildProgress.PageCheckpoint checkpoint,
      PhysicalProof proof) {
    if (checkpoint == null || checkpoint.sourceRows() != proof.rowCount()
        || checkpoint.sourceCells() != proof.cellCount()
        || checkpoint.sourceBytes() != proof.encodedBytes()) {
      throw new IllegalArgumentException("persisted page receipt differs from the closed source scan");
    }
  }

  private static byte[] encodePayload(int formatVersion, int transformationVersion,
      ByteKey planDigest, long targetGenerationId, long targetClusterId,
      ByteKey targetProfileFingerprint, ByteKey targetDescriptorDigest, SourceCut sourceCut,
      List<TableProof> proofs, SystemTableProof systemProof,
      List<GenerationRebuildProgress.PageCheckpoint> pageCheckpoints) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.write(MAGIC);
        output.writeInt(formatVersion);
        output.writeInt(transformationVersion);
        writeBytes(output, planDigest);
        output.writeLong(targetGenerationId);
        output.writeLong(targetClusterId);
        writeBytes(output, targetProfileFingerprint);
        writeBytes(output, targetDescriptorDigest);
        writeSourceCut(output, sourceCut);
        output.writeInt(proofs.size());
        for (TableProof proof : proofs) {
          writeString(output, proof.tableId());
          writeBytes(output, proof.sourcePhysicalTable());
          writeBytes(output, proof.targetPhysicalTable());
          writePhysicalProof(output, proof.sourcePhysical());
          writePhysicalProof(output, proof.targetPhysical());
          output.writeInt(proof.logical().normalizationVersion());
          output.writeLong(proof.logical().sourceRecordCount());
          output.writeLong(proof.logical().targetRecordCount());
          writeBytes(output, proof.logical().sourceDigest());
          writeBytes(output, proof.logical().targetDigest());
          output.writeInt(proof.derived().size());
          for (DerivedProof derived : proof.derived()) {
            output.writeInt(derived.domain().ordinal());
            output.writeLong(derived.expectedRowCount());
            output.writeLong(derived.observedRowCount());
            output.writeLong(derived.expectedCellCount());
            output.writeLong(derived.observedCellCount());
            output.writeLong(derived.expectedEncodedBytes());
            output.writeLong(derived.observedEncodedBytes());
            writeBytes(output, derived.expectedDigest());
            writeBytes(output, derived.observedDigest());
          }
        }
        writeSystemTableProof(output, systemProof, formatVersion);
        output.writeInt(pageCheckpoints.size());
        for (GenerationRebuildProgress.PageCheckpoint checkpoint : pageCheckpoints) {
          writePageCheckpoint(output, checkpoint);
        }
      }
      byte[] payload = bytes.toByteArray();
      if (payload.length + DIGEST_BYTES > MAX_ENCODED_BYTES) {
        throw new IllegalArgumentException("restore-root exceeds its encoded size limit");
      }
      return payload;
    } catch (IOException impossible) {
      throw new IllegalStateException("cannot encode restore root", impossible);
    }
  }

  private static void writePhysicalAggregate(DataOutputStream output, String tableId,
      ByteKey table, PhysicalProof proof) throws IOException {
    writeString(output, tableId);
    writeBytes(output, table);
    output.writeLong(proof.rowCount());
    output.writeLong(proof.cellCount());
    output.writeLong(proof.encodedBytes());
    writeBytes(output, proof.contentDigest());
  }

  private static void writeSystemPhysicalAggregate(DataOutputStream output,
      SystemTableProof proof, boolean source) throws IOException {
    writeString(output, proof.tableId());
    writeBytes(output, source ? proof.sourcePhysicalTable() : proof.targetPhysicalTable());
    writeBytes(output, source ? proof.sourceBindingFingerprint() : proof.targetBindingFingerprint());
    output.writeInt(source ? proof.sourceKeyCodecFormat() : proof.targetKeyCodecFormat());
    writePhysicalProof(output, source ? proof.sourcePhysical() : proof.targetPhysical());
  }

  private static void writeSystemTableProof(DataOutputStream output, SystemTableProof proof,
      int formatVersion) throws IOException {
    writeString(output, proof.tableId());
    writeBytes(output, proof.sourcePhysicalTable());
    writeBytes(output, proof.targetPhysicalTable());
    writeBytes(output, proof.sourceBindingFingerprint());
    writeBytes(output, proof.targetBindingFingerprint());
    output.writeInt(proof.sourceKeyCodecFormat());
    output.writeInt(proof.targetKeyCodecFormat());
    writePhysicalProof(output, proof.sourcePhysical());
    writePhysicalProof(output, proof.targetPhysical());
    output.writeInt(proof.recordTypeProofs().size());
    for (SystemRecordTypeProof typeProof : proof.recordTypeProofs()) {
      writeSystemRecordTypeIdentity(output, typeProof.type(), formatVersion);
      output.writeLong(typeProof.sourceRowCount());
      output.writeLong(typeProof.targetRowCount());
      output.writeLong(typeProof.sourceRetiredRowCount());
      output.writeLong(typeProof.targetRetiredRowCount());
      writeBytes(output, typeProof.sourceDigest());
      writeBytes(output, typeProof.targetDigest());
    }
  }

  private static SystemTableProof readSystemTableProof(DataInputStream input, int formatVersion)
      throws IOException {
    String tableId = readTableId(input);
    ByteKey sourceTable = readBytes(input, MAX_IDENTITY_BYTES);
    ByteKey targetTable = readBytes(input, MAX_IDENTITY_BYTES);
    ByteKey sourceBinding = readBytes(input, DIGEST_BYTES);
    ByteKey targetBinding = readBytes(input, DIGEST_BYTES);
    int sourceKeyCodecFormat = input.readInt();
    int targetKeyCodecFormat = input.readInt();
    PhysicalProof sourcePhysical = readPhysicalProof(input);
    PhysicalProof targetPhysical = readPhysicalProof(input);
    int typeCount = input.readInt();
    List<SystemRecordType> expectedTypes = systemRecordTypesForVersion(formatVersion);
    if (typeCount != expectedTypes.size()) {
      throw new IllegalArgumentException("invalid restore-root system record type count");
    }
    List<SystemRecordTypeProof> typeProofs = new ArrayList<>(typeCount);
    for (int index = 0; index < typeCount; index++) {
      int typeIdentity = input.readInt();
      SystemRecordType type = switch (formatVersion) {
        case LEGACY_FORMAT_VERSION -> {
          if (typeIdentity < 0 || typeIdentity >= expectedTypes.size()) {
            throw new IllegalArgumentException("unknown restore-root system record type");
          }
          yield expectedTypes.get(typeIdentity);
        }
        case V5_FORMAT_VERSION, FORMAT_VERSION -> SystemRecordType.fromId(typeIdentity);
        default -> throw new IllegalArgumentException("unsupported restore-root format version");
      };
      typeProofs.add(new SystemRecordTypeProof(type,
          input.readLong(), input.readLong(), input.readLong(), input.readLong(),
          readBytes(input, DIGEST_BYTES), readBytes(input, DIGEST_BYTES)));
    }
    return new SystemTableProof(tableId, sourceTable, targetTable, sourceBinding, targetBinding,
        sourceKeyCodecFormat, targetKeyCodecFormat, sourcePhysical, targetPhysical, typeProofs);
  }

  private static void writePageCheckpoint(DataOutputStream output,
      GenerationRebuildProgress.PageCheckpoint checkpoint) throws IOException {
    writeString(output, checkpoint.streamId());
    output.writeBoolean(checkpoint.lastSourceRow().isPresent());
    if (checkpoint.lastSourceRow().isPresent()) writeBytes(output, checkpoint.lastSourceRow().orElseThrow());
    output.writeLong(checkpoint.pageCount());
    output.writeLong(checkpoint.sourceRows());
    output.writeLong(checkpoint.sourceCells());
    output.writeLong(checkpoint.sourceBytes());
    writeBytes(output, checkpoint.rollingDigest());
    output.writeBoolean(checkpoint.complete());
  }

  private static GenerationRebuildProgress.PageCheckpoint readPageCheckpoint(DataInputStream input)
      throws IOException {
    String streamId = readUtf8(input, MAX_PAGE_STREAM_ID_BYTES);
    Optional<ByteKey> lastSourceRow = input.readBoolean()
        ? Optional.of(readBytes(input, GenerationRebuildProgress.MAX_CURSOR_BYTES))
        : Optional.empty();
    return new GenerationRebuildProgress.PageCheckpoint(streamId, lastSourceRow,
        input.readLong(), input.readLong(), input.readLong(), input.readLong(),
        readBytes(input, DIGEST_BYTES), input.readBoolean());
  }

  private static String readUtf8(DataInputStream input, int maximumLength) throws IOException {
    ByteKey encoded = readBytes(input, maximumLength);
    String value = new String(encoded.bytes(), StandardCharsets.UTF_8);
    if (!Arrays.equals(encoded.bytes(), value.getBytes(StandardCharsets.UTF_8))) {
      throw new IllegalArgumentException("invalid restore-root UTF-8 encoding");
    }
    return value;
  }

  private static void writePhysicalProof(DataOutputStream output, PhysicalProof proof)
      throws IOException {
    output.writeLong(proof.rowCount());
    output.writeLong(proof.cellCount());
    output.writeLong(proof.encodedBytes());
    writeBytes(output, proof.contentDigest());
  }

  private static PhysicalProof readPhysicalProof(DataInputStream input) throws IOException {
    return new PhysicalProof(input.readLong(), input.readLong(), input.readLong(),
        readBytes(input, DIGEST_BYTES));
  }

  private static void writeSourceCut(DataOutputStream output, SourceCut cut) throws IOException {
    output.writeLong(cut.clusterId());
    output.writeLong(cut.ownerEpoch());
    output.writeLong(cut.stateVersion());
    output.writeLong(cut.publishedSequence());
    output.writeLong(cut.publishedRevision());
    output.writeLong(cut.finalizedSequence());
    output.writeLong(cut.finalizedRevision());
    output.writeLong(cut.compactRevision());
  }

  private static SourceCut readSourceCut(DataInputStream input) throws IOException {
    return new SourceCut(input.readLong(), input.readLong(), input.readLong(), input.readLong(),
        input.readLong(), input.readLong(), input.readLong(), input.readLong());
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    writeBytes(output, ByteKey.copyOf(value.getBytes(StandardCharsets.UTF_8)));
  }

  private static void writeBytes(DataOutputStream output, ByteKey value) throws IOException {
    output.writeInt(value.length());
    output.write(value.bytes());
  }

  private static String readTableId(DataInputStream input) throws IOException {
    ByteKey bytes = readBytes(input, MAX_TABLE_ID_BYTES);
    String tableId = new String(bytes.bytes(), StandardCharsets.UTF_8);
    requireTableId(tableId);
    if (!Arrays.equals(bytes.bytes(), tableId.getBytes(StandardCharsets.UTF_8))) {
      throw new IllegalArgumentException("invalid restore-root table ID encoding");
    }
    return tableId;
  }

  private static ByteKey readBytes(DataInputStream input, int maximumLength) throws IOException {
    int length = input.readInt();
    if (length < 1 || length > maximumLength) {
      throw new IllegalArgumentException("invalid restore-root field length");
    }
    byte[] bytes = new byte[length];
    input.readFully(bytes);
    return ByteKey.copyOf(bytes);
  }

  private static void requireTableId(String value) {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    if (!TABLE_ID.matcher(value).matches() || bytes.length > MAX_TABLE_ID_BYTES) {
      throw new IllegalArgumentException("invalid restore-root table ID");
    }
  }

  private static void requireIdentity(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() < 1 || value.length() > MAX_IDENTITY_BYTES) {
      throw new IllegalArgumentException("invalid " + name);
    }
  }

  private static void requireDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != DIGEST_BYTES) {
      throw new IllegalArgumentException(name + " must be a SHA-256 digest");
    }
  }

  private static ByteKey sha256(byte[] bytes) {
    try {
      return ByteKey.copyOf(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  @FunctionalInterface
  private interface ProofWriter {
    void write(TableProof proof, DataOutputStream output) throws IOException;
  }

  @FunctionalInterface
  private interface SystemProofWriter {
    void write(SystemTableProof proof, DataOutputStream output) throws IOException;
  }
}
