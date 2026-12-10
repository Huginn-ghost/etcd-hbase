package io.etcdhbase.server.commit;

import io.etcdhbase.admin.backup.BackupClosureVerifier;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecordCodec;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitDecisionRepository;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.EventIndexBackfillCheckpoint;
import io.etcdhbase.core.commit.EventReference;
import io.etcdhbase.core.commit.EventRevisionIndex;
import io.etcdhbase.core.commit.EventRevisionIndexRepository;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.HistoryGcCheckpoint;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationRepository;
import io.etcdhbase.core.commit.ManifestCatalog;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.ResultCatalog;
import io.etcdhbase.core.commit.ResultIdentity;
import io.etcdhbase.core.commit.ResultReference;
import io.etcdhbase.core.commit.RetirementTombstone;
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.lease.ExpiryCandidateIdentity;
import io.etcdhbase.core.lease.ExpiryCandidateRecord;
import io.etcdhbase.core.lease.LeaseBindingIdentity;
import io.etcdhbase.core.lease.LeaseEnumerationPointer;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.membership.MemberDirectoryStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.CommitDecisionMessages;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.codec.DeploymentBindingMessages;
import io.etcdhbase.hbase.codec.EventRevisionIndexMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.codec.LeaseGrantResultMessages;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.codec.MaintenanceAlarmMessages;
import io.etcdhbase.hbase.codec.ManifestMessages;
import io.etcdhbase.hbase.codec.MemberDirectoryMessages;
import io.etcdhbase.hbase.codec.ResultMessages;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.hbase.codec.SystemRecordRetirementMessages;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

/** Read-only whole-group verifier assembled only from the bindings opened for this table group. */
final class TableGroupBackupClosureVerifier implements BackupClosureVerifier {
  private static final int PAGE_ROWS = 256;
  private static final long PAGE_BYTES = 4L << 20;
  private static final long MAX_ROWS = 10_000_000L;
  private static final long MAX_BYTES = 1L << 30;
  private static final int MAX_PAGES = 1_000_000;
  private static final Executor CONTINUE = new io.etcdhbase.core.concurrent.ContinuationExecutor();

  private final HBaseSystemRecordStore records;
  private final CommitControlStore control;
  private final InvocationRepository invocations;
  private final CommitDecisionRepository decisions;
  private final EventRevisionIndexRepository eventIndexes;
  private final ManifestCatalog manifests;
  private final ResultCatalog results;
  private final HBaseMaterializationStore materialization;
  private final SnapshotPinManager pins;
  private final Optional<EventHistoryPinManager> eventPins;
  private final SystemTableBinding system;
  private final StorageTableBinding primary;
  private final Optional<StorageTableBinding> current;
  private final long clusterId;

  TableGroupBackupClosureVerifier(HBaseSystemRecordStore records, CommitControlStore control,
      InvocationRepository invocations, CommitDecisionRepository decisions,
      EventRevisionIndexRepository eventIndexes, ManifestCatalog manifests, ResultCatalog results,
      HBaseMaterializationStore materialization,
      SnapshotPinManager pins, Optional<EventHistoryPinManager> eventPins,
      SystemTableBinding system, StorageTableBinding primary,
      Optional<StorageTableBinding> current, long clusterId) {
    this.records = Objects.requireNonNull(records, "records");
    this.control = Objects.requireNonNull(control, "control");
    this.invocations = Objects.requireNonNull(invocations, "invocations");
    this.decisions = Objects.requireNonNull(decisions, "decisions");
    this.eventIndexes = Objects.requireNonNull(eventIndexes, "eventIndexes");
    this.manifests = Objects.requireNonNull(manifests, "manifests");
    this.results = Objects.requireNonNull(results, "results");
    this.materialization = Objects.requireNonNull(materialization, "materialization");
    this.pins = Objects.requireNonNull(pins, "pins");
    this.eventPins = Objects.requireNonNull(eventPins, "eventPins");
    this.system = Objects.requireNonNull(system, "system");
    this.primary = Objects.requireNonNull(primary, "primary");
    this.current = Objects.requireNonNull(current, "current");
    this.clusterId = clusterId;
    if (clusterId == 0) throw new IllegalArgumentException("table-group cluster ID must not be zero");
  }

  @Override
  public CompletableFuture<ByteKey> verify(Request request, RequestScope scope) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(scope, "scope");
    return requireBoundTableGroup(request, system.tableGroupId(), system.profileFingerprint(),
        records.tableGroupId(), control.tableGroupId()).thenCompose(ignored -> readControl(request, scope))
        .thenCompose(state -> verifyWithState(request, scope, state));
  }

  private CompletableFuture<ByteKey> verifyWithState(Request request, RequestScope scope,
      CommitState state) {
    return readBoundaries(scope)
        .thenCompose(boundaries -> verifyClosure(request, scope, state, boundaries));
  }

  private CompletableFuture<ByteKey> verifyClosure(Request request, RequestScope scope,
      CommitState state, Boundaries boundaries) {
    var digest = sha256();
    digestInventory(digest, request);
    digestControl(digest, state);
    digestBoundaries(digest, boundaries);
    var walk = new Walk(request, scope, digest, state, boundaries);
    var verification = new Verification(request, scope, state, boundaries, digest, walk);
    return records.verifyBackupRowInventory(scope)
        .thenCompose(systemInventory -> verifySystemAndPhysicalClosure(verification, systemInventory));
  }

  private CompletableFuture<ByteKey> verifySystemAndPhysicalClosure(Verification verification,
      HBaseSystemRecordStore.BackupRowInventoryProof systemInventory) {
    put(verification.digest(), systemInventory.digest().bytes());
    return materialization.verifyBackupPhysicalClosure(verification.scope())
        .thenCompose(physicalDigest -> verifyRecordClosureAndStability(
            verification, systemInventory, physicalDigest));
  }

  private CompletableFuture<ByteKey> verifyRecordClosureAndStability(Verification verification,
      HBaseSystemRecordStore.BackupRowInventoryProof systemInventory, ByteKey physicalDigest) {
    put(verification.digest(), physicalDigest.bytes());
    return verification.walk().types(records.supportedRecordTypes(), 0)
        .thenCompose(ignored -> verifyWalkAndStability(verification, systemInventory));
  }

  private CompletableFuture<ByteKey> verifyWalkAndStability(Verification verification,
      HBaseSystemRecordStore.BackupRowInventoryProof systemInventory) {
    verification.walk().verifyInventoryCounts(systemInventory.rowCounts());
    return validatePinRoots(verification.boundaries(), verification.walk())
        .thenCompose(ignored -> verifyStableBoundaries(verification));
  }

  private CompletableFuture<ByteKey> verifyStableBoundaries(Verification verification) {
    return readBoundaries(verification.scope()).thenCompose(after ->
        readControl(verification.request(), verification.scope()).thenApply(afterState ->
            finishVerifiedClosure(verification, after, afterState)));
  }

  private ByteKey finishVerifiedClosure(Verification verification, Boundaries after,
      CommitState afterState) {
    if (!verification.boundaries().equals(after)
        || !sameFence(verification.state(), afterState, verification.request())) {
      throw new CompletionException(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    digestBoundaries(verification.digest(), after);
    return ByteKey.copyOf(verification.digest().digest());
  }

  private CompletableFuture<CommitState> readControl(Request request, RequestScope scope) {
    return control.readWithSize(scope).thenApply(found -> {
      CommitState state = found.value()
          .orElseThrow(() -> new CompletionException(unavailable())).state();
      BackupMaintenanceFence fence = state.backupMaintenanceFence().orElseThrow(
          () -> new CompletionException(unavailable()));
      if (!fence.operationId().equals(request.operationId())
          || fence.generation() != request.generation()
          || fence.phase() != BackupMaintenanceFence.Phase.VERIFYING_CLOSURE
          || !fence.ownerInstance().equals(request.ownerInstance())
          || fence.ownerEpoch() != request.ownerEpoch()
          || !state.profileFingerprint().equals(request.profileFingerprint())
          || !state.backupWriterTickets().isEmpty() || state.publication().isPresent()
          || state.publishedSequence() != request.sequence()
          || state.finalizedSequence() != request.sequence()
          || state.publishedRevision() != request.revision()
          || state.finalizedRevision() != request.revision()) {
        throw new CompletionException(unavailable());
      }
      return state;
    });
  }

  private CompletableFuture<Boundaries> readBoundaries(RequestScope scope) {
    return requireWatchPinRegistry(records.supportsEventRevisionIndex(), eventPins.isPresent())
        .thenCompose(ignored -> {
          CompletableFuture<SnapshotGcBoundary> kv = pins.readBoundary(scope);
          CompletableFuture<Optional<SnapshotGcBoundary>> events = eventPins
              .map(manager -> manager.readBoundary(scope).thenApply(Optional::of))
              .orElseGet(() -> CompletableFuture.completedFuture(Optional.empty()));
          return kv.thenCombine(events, Boundaries::new);
        });
  }

  static CompletableFuture<Void> requireBoundTableGroup(BackupClosureVerifier.Request request,
      String systemGroupId, ByteKey systemProfile, String recordGroupId,
      Optional<String> controlGroupId) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(systemGroupId, "systemGroupId");
    Objects.requireNonNull(systemProfile, "systemProfile");
    Objects.requireNonNull(recordGroupId, "recordGroupId");
    Objects.requireNonNull(controlGroupId, "controlGroupId");
    return request.tableGroupId().equals(systemGroupId)
        && request.profileFingerprint().equals(systemProfile)
        && request.tableGroupId().equals(recordGroupId)
        && controlGroupId.filter(request.tableGroupId()::equals).isPresent()
            ? CompletableFuture.completedFuture(null)
            : failed("backup closure request does not match the opened table-group bindings");
  }

  static CompletableFuture<Void> requireWatchPinRegistry(boolean eventIndexSupported,
      boolean eventPinRegistryBound) {
    return eventIndexSupported && !eventPinRegistryBound
        ? failed("event-index capability is present but its durable Watch pin registry is not bound")
        : CompletableFuture.completedFuture(null);
  }

  static void validatePageCursor(Optional<ByteKey> after, SystemRecordPage page) {
    Objects.requireNonNull(after, "after");
    Objects.requireNonNull(page, "page");
    if (page.inspectedIdentities().size() < page.entries().size()
        || page.physicalRows() < page.inspectedIdentities().size()
        || page.physicalRows() > page.inspectedIdentities().size() + (page.exhausted() ? 0 : 1)
        || page.physicalRows() > PAGE_ROWS + 1L || page.encodedBytes() > PAGE_BYTES
        || page.exhausted() && page.physicalRows() != page.inspectedIdentities().size()
        || page.entries().size() > PAGE_ROWS
        || !page.exhausted() && page.inspectedIdentities().isEmpty()
        || !page.exhausted() && page.lastIdentity().isEmpty()
        || !page.inspectedIdentities().isEmpty()
            && !page.lastIdentity().equals(Optional.of(
                page.inspectedIdentities().get(page.inspectedIdentities().size() - 1)))
        // The storage codec orders encoded row keys; logical identities need not share that order.
        || after.isPresent() && page.lastIdentity().filter(after.orElseThrow()::equals).isPresent()) {
      throw new IllegalStateException("system-record closure page violates its bounded cursor contract");
    }
    for (SystemRecordEntry entry : page.entries()) {
      if (!page.inspectedIdentities().contains(entry.identity())) {
        throw new IllegalStateException("system-record page entry is missing from its inspected cursor");
      }
    }
  }

  private CompletableFuture<Void> validatePinRoots(Boundaries boundaries,
      Walk walk) {
    return validatePinRoots(pinProtections(boundaries), walk.roots, walk.verifiedEventRoots);
  }

  static CompletableFuture<Void> validatePinRoots(
      List<SnapshotGcBoundary.Protection> protections,
      Map<TransactionId, Optional<EventReference>> roots,
      Map<ByteKey, ByteKey> verifiedRoots) {
    for (var protection : protections) {
      if (protection.rootIdentity().isEmpty()) continue;
      var transaction = protection.transactionId().orElseThrow();
      var root = roots.get(transaction);
      if (root == null || root.isEmpty()) {
        return failed("active pin references an event root absent from the verified table-group closure");
      }
      ByteKey identity = protection.rootIdentity().orElseThrow();
      ByteKey digest = protection.rootDigest().orElseThrow();
      if (!digest.equals(verifiedRoots.get(identity))) {
        return failed("active pin event root identity or digest was not covered by a completed closure traversal");
      }
      var reference = root.orElseThrow();
      if (!reference.identity().equals(identity) || !reference.digest().equals(digest)) {
        return failed("active pin event root differs from the sealed manifest root");
      }
    }
    return CompletableFuture.completedFuture(null);
  }

  private static List<SnapshotGcBoundary.Protection> pinProtections(Boundaries boundaries) {
    var protections = new ArrayList<SnapshotGcBoundary.Protection>(boundaries.kv().protections());
    boundaries.events().ifPresent(boundary -> protections.addAll(boundary.protections()));
    return protections;
  }

  private boolean sameFence(CommitState left, CommitState right, Request request) {
    return right.backupMaintenanceFence().filter(fence ->
        fence.operationId().equals(request.operationId())
            && fence.generation() == request.generation()
            && fence.phase() == BackupMaintenanceFence.Phase.VERIFYING_CLOSURE
            && fence.ownerInstance().equals(request.ownerInstance())
            && fence.ownerEpoch() == request.ownerEpoch()).isPresent()
        && right.backupWriterTickets().isEmpty() && right.publication().isEmpty()
        && right.publishedSequence() == request.sequence()
        && right.finalizedSequence() == request.sequence()
        && right.publishedRevision() == request.revision()
        && right.finalizedRevision() == request.revision()
        && left.profileFingerprint().equals(right.profileFingerprint());
  }

  private void digestInventory(MessageDigest digest, Request request) {
    put(digest, "J57.2a-closure-v1");
    put(digest, request.tableGroupId());
    put(digest, request.profileFingerprint().bytes());
    digest.update(ByteBuffer.allocate(32).putLong(request.generation()).putLong(request.ownerEpoch())
        .putLong(request.sequence()).putLong(request.revision()).array());
    digest.update(ByteBuffer.allocate(Long.BYTES).putLong(clusterId).array());
    digestSystemBinding(digest, system);
    digestStorageBinding(digest, primary);
    digest.update((byte) (current.isPresent() ? 1 : 0));
    current.ifPresent(binding -> digestStorageBinding(digest, binding));
    var domains = records.supportedRecordTypes();
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(domains.size()).array());
    domains.forEach(type -> digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(type.id()).array()));
  }

  private static void digestSystemBinding(MessageDigest digest, SystemTableBinding binding) {
    put(digest, binding.table().getNameAsString());
    put(digest, HexFormat.of().formatHex(binding.family()));
    var profile = binding.saltProfile();
    put(digest, profile.strategyId());
    digest.update(ByteBuffer.allocate(3 * Integer.BYTES).putInt(profile.encodingVersion())
        .putInt(profile.bucketCount()).putInt(profile.saltWidthBytes()).array());
  }

  private static void digestStorageBinding(MessageDigest digest, StorageTableBinding binding) {
    put(digest, binding.table().getNameAsString());
    put(digest, HexFormat.of().formatHex(binding.family()));
    put(digest, binding.layout().name());
    var profile = binding.codec().saltProfile();
    put(digest, profile.strategyId());
    digest.update(ByteBuffer.allocate(3 * Integer.BYTES).putInt(profile.encodingVersion())
        .putInt(profile.bucketCount()).putInt(profile.saltWidthBytes()).array());
  }

  private static void digestControl(MessageDigest digest, CommitState state) {
    byte[] encoded = CommitControlMessages.encode(state);
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(SystemRecordType.CONTROL.id()).array());
    put(digest, encoded);
  }

  private void digestBoundaries(MessageDigest digest, Boundaries boundaries) {
    put(digest, pins.registryIdentity().bytes());
    digestBoundary(digest, (byte) 1, boundaries.kv());
    boundaries.events().ifPresent(boundary -> {
      put(digest, eventPins.orElseThrow().registryIdentity().bytes());
      digestBoundary(digest, (byte) 2, boundary);
    });
  }

  private static void digestBoundary(MessageDigest digest, byte kind, SnapshotGcBoundary boundary) {
    digest.update(kind);
    digest.update(ByteBuffer.allocate(2 * Long.BYTES + Integer.BYTES)
        .putLong(boundary.safeRevision()).putLong(boundary.safeSequence())
        .putInt(boundary.protections().size()).array());
    for (var protection : boundary.protections()) {
      digest.update(ByteBuffer.allocate(4 * Integer.BYTES + 3 * Long.BYTES)
          .putInt(protection.shard()).putInt(protection.slot()).putLong(protection.generation())
          .putLong(protection.requiredRevision()).putLong(protection.requiredSequence())
          .putInt(protection.pinId().length()).array());
      put(digest, protection.pinId().bytes());
      digest.update((byte) (protection.transactionId().isPresent() ? 1 : 0));
      protection.transactionId().ifPresent(transaction -> put(digest, transaction.bytes()));
      digest.update((byte) (protection.rootIdentity().isPresent() ? 1 : 0));
      protection.rootIdentity().ifPresent(root -> put(digest, root.bytes()));
      protection.rootDigest().ifPresent(root -> put(digest, root.bytes()));
    }
  }

  private final class Walk {
    private final Request request;
    private final RequestScope scope;
    private final MessageDigest digest;
    private final CommitState state;
    private final Map<TransactionId, Optional<EventReference>> roots = new java.util.HashMap<>();
    private final Map<ByteKey, ByteKey> verifiedManifestRoots = new java.util.HashMap<>();
    private final Map<ByteKey, ByteKey> verifiedEventRoots = new java.util.HashMap<>();
    private final Set<TransactionId> pinnedTransactions = new HashSet<>();
    private final Set<ByteKey> pinnedRootIdentities = new HashSet<>();
    private final Map<SystemRecordType, Long> rowsByType = new java.util.EnumMap<>(SystemRecordType.class);
    private final io.etcdhbase.core.commit.PagedWorksetIndex.BackupRecordVerifier worksets;
    private long rows;
    private long bytes;
    private int pages;

    private Walk(Request request, RequestScope scope, MessageDigest digest, CommitState state,
        Boundaries boundaries) {
      this.request = request;
      this.scope = scope;
      this.digest = digest;
      this.state = state;
      this.worksets = io.etcdhbase.core.commit.PagedWorksetIndex.BackupRecordVerifier.open(records, scope);
      for (var protection : pinProtections(boundaries)) {
        protection.transactionId().ifPresent(pinnedTransactions::add);
        protection.rootIdentity().ifPresent(pinnedRootIdentities::add);
      }
      rowsByType.put(SystemRecordType.CONTROL, 1L);
    }

    private CompletableFuture<Void> types(List<SystemRecordType> types, int index) {
      active();
      if (index == types.size()) return CompletableFuture.completedFuture(null);
      SystemRecordType type = types.get(index);
      if (type == SystemRecordType.CONTROL) return types(types, index + 1);
      return buckets(type, 0).thenComposeAsync(ignored -> types(types, index + 1), CONTINUE);
    }

    private CompletableFuture<Void> buckets(SystemRecordType type, int bucket) {
      active();
      if (bucket == records.bucketCount()) return CompletableFuture.completedFuture(null);
      return page(type, bucket, Optional.empty(), 0).thenComposeAsync(ignored ->
          buckets(type, bucket + 1), CONTINUE);
    }

    private CompletableFuture<Void> page(SystemRecordType type, int bucket,
        Optional<ByteKey> after, int pageNumber) {
      active();
      if (++pages > MAX_PAGES || pageNumber > MAX_PAGES || rows > MAX_ROWS || bytes > MAX_BYTES) {
        return failed("backup closure scan exceeded its fixed page, row, or byte budget");
      }
      return records.scanBucket(type, bucket, after, PAGE_ROWS, PAGE_BYTES, scope)
          .thenComposeAsync(found -> {
            validatePageCursor(after, found);
            rows = Math.addExact(rows, found.inspectedIdentities().size());
            bytes = Math.addExact(bytes, found.encodedBytes());
            rowsByType.merge(type, (long) found.inspectedIdentities().size(), Math::addExact);
            if (rows > MAX_ROWS || bytes > MAX_BYTES) {
              return failed("backup closure scan exceeded its fixed row or byte budget");
            }
            return inspect(type, bucket, found, 0).thenComposeAsync(ignored ->
                found.exhausted() ? CompletableFuture.completedFuture(null)
                    : page(type, bucket, found.lastIdentity(), pageNumber + 1), CONTINUE);
          }, CONTINUE);
    }

    private void verifyInventoryCounts(Map<SystemRecordType, Long> inventoryCounts) {
      for (SystemRecordType type : records.supportedRecordTypes()) {
        long physicalRows = inventoryCounts.getOrDefault(type, 0L);
        long inspectedRows = rowsByType.getOrDefault(type, 0L);
        if (physicalRows != inspectedRows) {
          throw new IllegalStateException("typed closure scan differs from the physical system-row inventory");
        }
        digest.update(ByteBuffer.allocate(Integer.BYTES + Long.BYTES)
            .putInt(type.id()).putLong(inspectedRows).array());
      }
      if (inventoryCounts.keySet().stream().anyMatch(type -> !records.supportedRecordTypes().contains(type))) {
        throw new IllegalStateException("physical system-row inventory contains an undeclared record domain");
      }
    }

    private CompletableFuture<Void> inspect(SystemRecordType type, int bucket,
        SystemRecordPage page, int index) {
      active();
      if (index == page.inspectedIdentities().size()) return CompletableFuture.completedFuture(null);
      ByteKey identity = page.inspectedIdentities().get(index);
      if (records.bucket(type, identity) != bucket) {
        return failed("backup closure page contains a row outside its declared salt bucket");
      }
      SystemRecordEntry live = page.entries().stream()
          .filter(entry -> entry.identity().equals(identity)).findFirst().orElse(null);
      CompletableFuture<ByteKey> value = live == null
          ? records.readTombstone(type, identity, scope).thenApply(tombstone -> {
              var retired = tombstone.orElseThrow(() ->
                  new IllegalStateException("scanned retired row has no durable J52 tombstone"));
              return ByteKey.copyOf(SystemRecordRetirementMessages.encode(retired));
            })
          : CompletableFuture.completedFuture(live.value());
      return value.thenComposeAsync(encoded -> {
        digest.update(ByteBuffer.allocate(3 * Integer.BYTES).putInt(type.id()).putInt(bucket)
            .putInt(identity.length()).array());
        put(digest, identity.bytes());
        digest.update((byte) (live == null ? 0 : 1));
        put(digest, encoded.bytes());
        if (live == null) {
          var retired = SystemRecordRetirementMessages.decode(encoded.bytes());
          if (!retirementTombstoneMatches(type, identity, retired)) {
            throw new IllegalStateException("J52 tombstone differs from its scanned row");
          }
          return inspect(type, bucket, page, index + 1);
        }
        return validateLive(type, live).thenComposeAsync(ignored -> inspect(type, bucket, page, index + 1), CONTINUE);
      }, CONTINUE);
    }

    private CompletableFuture<Void> validateLive(SystemRecordType type, SystemRecordEntry entry) {
      try {
        return switch (type) {
          case INVOCATION -> validateInvocationRecord(entry);
          case DECISION -> validateDecisionRecord(entry);
          case EVENT_REVISION_INDEX -> validateEventRevisionIndex(entry);
          case MANIFEST -> validateManifest(entry);
          case CANDIDATE -> validateCandidate(entry);
          case EVENT -> validateEvent(entry);
          case RESULT -> validateResult(entry);
          case AUXILIARY -> validateAuxiliary(entry);
          case LEASE_STATE -> validateLeaseState(entry);
          case LEASE_ENUMERATION -> validateLeaseEnumeration(entry);
          case EXPIRY_CANDIDATE -> validateExpiryCandidate(entry);
          case LEASE_BINDING -> validateLeaseBinding(entry);
          case LEASE_RESULT -> validateLeaseResult(entry);
          case LEASE_EXPIRY_CHECKPOINT -> validateLeaseExpiryCheckpoint(entry);
          case EVENT_INDEX_BACKFILL_CHECKPOINT -> validateEventIndexBackfillCheckpoint(entry);
          case RECOVERY_CHECKPOINT -> validateRecoveryCheckpointRecord(entry);
          case COMPACTION -> validateCompaction(entry);
          case TABLE_GROUP_IDENTITY -> validateTableIdentityRecord(entry);
          case ROW_FENCE -> validateRowFence(entry);
          case MAINTENANCE_ALARM -> validateMaintenanceAlarm(entry);
          case DEPLOYMENT_BINDING -> validateDeploymentBinding(entry);
          case BOOTSTRAP_ACTIVE -> validateBootstrapActive(entry);
          case MEMBER_DIRECTORY_ROOT -> validateMemberDirectoryRoot(entry);
          case MEMBER_DIRECTORY_PAGE -> validateMemberDirectoryPage(entry);
          case CONTROL -> throw new IllegalStateException("control rows require the authoritative control reader");
          case SNAPSHOT_PIN -> validateSnapshotPin(entry);
          case MATERIALIZATION -> failed("materialization record has no current read-only closure decoder");
          case WORKSET -> worksets.verify(entry.identity(), entry.value());
          default -> throw new IllegalStateException("unverified system-record domain: " + type);
        };
      } catch (RuntimeException failure) {
        return CompletableFuture.failedFuture(failure);
      }
    }

    private CompletableFuture<Void> validateInvocationRecord(SystemRecordEntry entry) {
      InvocationBinding binding = InvocationMessages.decode(entry.value().bytes());
      if (!entry.identity().equals(ByteKey.copyOf(binding.invocationId().bytes()))) {
        return failed("invocation row identity differs from its payload");
      }
      return verifyInvocation(binding);
    }

    private CompletableFuture<Void> validateDecisionRecord(SystemRecordEntry entry) {
      CommitDecision decision = CommitDecisionMessages.decode(entry.value().bytes());
      if (entry.identity().length() != Long.BYTES
          || ByteBuffer.wrap(entry.identity().bytes()).getLong() != decision.sequence()) {
        return failed("decision row identity differs from its payload");
      }
      return verifyDecision(decision);
    }

    private CompletableFuture<Void> validateEventRevisionIndex(SystemRecordEntry entry) {
      EventRevisionIndex index = EventRevisionIndexMessages.decode(entry.value().bytes());
      if (entry.identity().length() != Long.BYTES
          || ByteBuffer.wrap(entry.identity().bytes()).getLong() != index.decision().revision()) {
        return failed("event index row identity differs from its payload");
      }
      return verifyEventIndex(index);
    }

    private CompletableFuture<Void> validateCandidate(SystemRecordEntry entry) {
      var candidate = ManifestMessages.decodeCandidate(entry.value().bytes());
      return candidate.systemIdentity().equals(entry.identity())
          ? CompletableFuture.completedFuture(null)
          : failed("candidate payload differs from its row identity");
    }

    private CompletableFuture<Void> validateEvent(SystemRecordEntry entry) {
      var event = ManifestMessages.decodeEvent(entry.value().bytes());
      return event.systemIdentity().equals(entry.identity())
          ? CompletableFuture.completedFuture(null)
          : failed("event payload differs from its row identity");
    }

    private CompletableFuture<Void> validateLeaseState(SystemRecordEntry entry) {
      LeaseState state = LeaseStateMessages.decode(entry.value());
      return leaseStateMatchesIdentity(entry.identity(), state)
          ? CompletableFuture.completedFuture(null)
          : failed("Lease state row identity differs from its payload");
    }

    private CompletableFuture<Void> validateLeaseEnumeration(SystemRecordEntry entry) {
      long leaseId = LeaseRecordIdentity.leaseId(entry.identity());
      if (!LeaseRecordIdentity.enumeration(leaseId).equals(entry.identity())) {
        return failed("Lease enumeration identity is not canonical");
      }
      LeaseEnumerationPointer pointer = LeaseEnumerationPointer.decode(entry.value());
      if (pointer.sequence() > request.sequence()) return CompletableFuture.completedFuture(null);
      return records.latestAtOrBefore(SystemRecordType.LEASE_STATE,
          LeaseRecordIdentity.routePrefix(leaseId), request.sequence(), scope)
          .thenCompose(found -> leaseEnumerationMatches(
              entry.identity(), pointer, request.sequence(), found.orElse(null))
              ? CompletableFuture.completedFuture(null)
              : failed("Lease pointer has no matching durable state at the cut"));
    }

    private CompletableFuture<Void> validateExpiryCandidate(SystemRecordEntry entry) {
      ExpiryCandidateIdentity.decode(entry.identity());
      ExpiryCandidateRecord.decode(entry.value());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateLeaseBinding(SystemRecordEntry entry) {
      var identity = LeaseBindingIdentity.decode(entry.identity());
      var binding = LeaseBindingMessages.decode(entry.value());
      if (identity.leaseId() != binding.identity().leaseId()
          || identity.incarnation() != binding.identity().incarnation()
          || !identity.key().equals(binding.key()) || identity.sequence() != binding.sequence()) {
        return failed("Lease binding row identity differs from its payload");
      }
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateLeaseResult(SystemRecordEntry entry) {
      LeaseGrantResultMessages.decode(entry.value());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateLeaseExpiryCheckpoint(SystemRecordEntry entry) {
      LeaseExpiryCheckpoint.decode(entry.value());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateEventIndexBackfillCheckpoint(SystemRecordEntry entry) {
      var checkpoint = EventIndexBackfillCheckpoint.decode(entry.value());
      return EventIndexBackfillCheckpoint.sequence(entry.identity()) == checkpoint.sequence()
          ? CompletableFuture.completedFuture(null)
          : failed("event backfill row identity differs from its payload");
    }

    private CompletableFuture<Void> validateRecoveryCheckpointRecord(SystemRecordEntry entry) {
      validateRecoveryCheckpoint(entry.value());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateCompaction(SystemRecordEntry entry) {
      CompactionOperation.decode(entry.value());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateTableIdentityRecord(SystemRecordEntry entry) {
      validateTableIdentity(entry);
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateRowFence(SystemRecordEntry entry) {
      RowFenceMessages.decode(entry.value().bytes());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateMaintenanceAlarm(SystemRecordEntry entry) {
      MaintenanceAlarmMessages.decode(entry.value().bytes());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateDeploymentBinding(SystemRecordEntry entry) {
      DeploymentBindingMessages.decode(entry.value().bytes());
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateBootstrapActive(SystemRecordEntry entry) {
      BootstrapRegistryRecord active = new BootstrapRegistryRecordCodec().decode(entry.value().bytes());
      return active.recordVersion() == BootstrapRegistryRecord.ACTIVE_RECORD_VERSION
          && active.phase() == BootstrapRegistryPhase.ACTIVE
          && active.targetBinding().tableGroupId().equals(system.tableGroupId())
          && BootstrapActivationStore.identity(active.targetBinding()).equals(entry.identity())
          ? CompletableFuture.completedFuture(null)
          : failed("bootstrap ACTIVE record differs from its table-group identity");
    }

    private CompletableFuture<Void> validateMemberDirectoryRoot(SystemRecordEntry entry) {
      MemberDirectoryStore.Root root = MemberDirectoryMessages.decodeRoot(entry.value().bytes());
      if (!memberDirectoryRootIdentity().equals(entry.identity())
          || !root.tableGroupId().equals(system.tableGroupId())) {
        return failed("member-directory root differs from its row or table-group identity");
      }
      return readMemberDirectoryPages(root, 0, new ArrayList<>()).thenCompose(pages ->
          memberDirectoryRootMatches(root, pages, system.tableGroupId())
              ? CompletableFuture.completedFuture(null)
              : failed("member-directory root does not cover its pages"));
    }

    private CompletableFuture<List<MemberDirectoryStore.Page>> readMemberDirectoryPages(
        MemberDirectoryStore.Root root, int pageIndex, List<MemberDirectoryStore.Page> pages) {
      if (pageIndex == root.pageCount()) return CompletableFuture.completedFuture(List.copyOf(pages));
      ByteKey identity = memberDirectoryPageIdentity(root.generation(), root.generationId(), pageIndex);
      return records.read(SystemRecordType.MEMBER_DIRECTORY_PAGE, identity, scope)
          .thenCompose(encoded -> {
            if (encoded.isEmpty()) return failed("member-directory root points to a missing page");
            MemberDirectoryStore.Page page = MemberDirectoryMessages.decodePage(encoded.orElseThrow().bytes());
            if (!memberDirectoryPageMatches(identity, page, root.tableGroupId())) {
              return failed("member-directory root page identity or generation differs");
            }
            pages.add(page);
            return readMemberDirectoryPages(root, pageIndex + 1, pages);
          });
    }

    private CompletableFuture<Void> validateMemberDirectoryPage(SystemRecordEntry entry) {
      MemberDirectoryStore.Page page = MemberDirectoryMessages.decodePage(entry.value().bytes());
      return memberDirectoryPageMatches(entry.identity(), page, system.tableGroupId())
          ? CompletableFuture.completedFuture(null)
          : failed("member-directory page differs from its row or table-group identity");
    }

    private CompletableFuture<Void> validateSnapshotPin(SystemRecordEntry entry) {
      boolean knownKv = pins.validatesBackupRecord(entry.identity(), entry.value());
      boolean knownWatch = eventPins.filter(manager ->
          manager.validatesBackupRecord(entry.identity(), entry.value())).isPresent();
      if (knownKv || knownWatch) return CompletableFuture.completedFuture(null);
      return pins.validatesAbandonedBackupRecord(entry.identity(), entry.value(), scope)
          .thenCompose(validKv -> validKv ? CompletableFuture.completedFuture(null)
              : validateAbandonedWatchPin(entry));
    }

    private CompletableFuture<Void> validateAbandonedWatchPin(SystemRecordEntry entry) {
      if (eventPins.isEmpty()) return failed("snapshot-pin row is outside witnessed KV and Watch registries");
      return eventPins.orElseThrow().validatesAbandonedBackupRecord(
              entry.identity(), entry.value(), scope)
          .thenCompose(valid -> valid ? CompletableFuture.completedFuture(null)
              : failed("snapshot-pin row is outside witnessed KV, Watch, and staging registries"));
    }

    private CompletableFuture<Void> validateManifest(SystemRecordEntry entry) {
      byte[] identity = entry.identity().bytes();
      if (identity.length < 17) return failed("manifest row has a truncated canonical identity");
      return switch (identity[16]) {
        case 1 -> {
          var page = ManifestMessages.decodePage(entry.value().bytes());
          if (!page.systemIdentity().equals(entry.identity())) yield failed("manifest page identity mismatch");
          yield CompletableFuture.completedFuture(null);
        }
        case 2 -> {
          var directory = ManifestMessages.decodeDirectory(entry.value().bytes());
          if (!directory.systemIdentity().equals(entry.identity())) yield failed("manifest directory identity mismatch");
          yield CompletableFuture.completedFuture(null);
        }
        case 3 -> {
          ManifestRoot root = ManifestMessages.decodeRoot(entry.value().bytes());
          if (!root.systemIdentity().equals(entry.identity())) yield failed("manifest root identity mismatch");
          yield CompletableFuture.completedFuture(null);
        }
        case 5 -> {
          var page = ManifestMessages.decodeEventPage(entry.value().bytes());
          if (!page.systemIdentity().equals(entry.identity())) yield failed("event page identity mismatch");
          yield CompletableFuture.completedFuture(null);
        }
        case 6 -> {
          var directory = ManifestMessages.decodeEventDirectory(entry.value().bytes());
          if (!directory.systemIdentity().equals(entry.identity())) yield failed("event directory identity mismatch");
          yield CompletableFuture.completedFuture(null);
        }
        default -> failed("unknown manifest row kind in the J52 closure scan");
      };
    }

    private CompletableFuture<Void> validateResult(SystemRecordEntry entry) {
      byte[] identity = entry.identity().bytes();
      if (identity.length < 17) throw new IllegalArgumentException("result row identity is truncated");
      switch (identity[16]) {
        case 7 -> {
          var page = ResultMessages.decodePage(entry.value().bytes());
          if (!page.systemIdentity().equals(entry.identity())) {
            throw new IllegalArgumentException("result page identity mismatch");
          }
        }
        case 8 -> {
          var directory = ResultMessages.decodeDirectory(entry.value().bytes());
          if (!directory.systemIdentity().equals(entry.identity())) {
            throw new IllegalArgumentException("result directory identity mismatch");
          }
        }
        default -> throw new IllegalArgumentException("unknown result row kind in the J52 closure scan");
      }
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> validateAuxiliary(SystemRecordEntry entry) {
      byte[] identity = entry.identity().bytes();
      if (identity.length < 17) throw new IllegalArgumentException("auxiliary row identity is truncated");
      switch (identity[16]) {
        case 9 -> {
          var record = ManifestMessages.decodeAuxiliaryRecord(entry.value().bytes());
          if (!record.systemIdentity().equals(entry.identity())) {
            throw new IllegalArgumentException("auxiliary record identity mismatch");
          }
        }
        case 10 -> {
          var page = ManifestMessages.decodeAuxiliaryPage(entry.value().bytes());
          if (!page.systemIdentity().equals(entry.identity())) {
            throw new IllegalArgumentException("auxiliary page identity mismatch");
          }
        }
        case 11 -> {
          var directory = ManifestMessages.decodeAuxiliaryDirectory(entry.value().bytes());
          if (!directory.systemIdentity().equals(entry.identity())) {
            throw new IllegalArgumentException("auxiliary directory identity mismatch");
          }
        }
        default -> throw new IllegalArgumentException("unknown auxiliary row kind in the J52 closure scan");
      }
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> verifyInvocation(InvocationBinding binding) {
      if (binding.manifestRoot().isPresent()) {
        ByteKey rootIdentity = binding.manifestRoot().orElseThrow();
        return manifests.readRoot(rootIdentity, scope).thenCompose(found -> {
          if (found.isPresent()) {
            ManifestRoot root = found.orElseThrow();
            if (!root.transactionId().equals(binding.transactionId())
                || root.ownerEpoch() != binding.preparedOwnerEpoch()
                || root.baseSequence() != binding.baseSequence()
                || root.baseRevision() != binding.baseRevision()) {
              return failed("invocation and manifest preparation identities differ");
            }
            return verifyRootGraph(root, Optional.empty()).thenCompose(ignored ->
                records.verifyPreparationClosure(binding, scope)).thenCompose(ignored ->
                    verifyInvocationResult(binding)).thenApply(ignored -> {
                  if (pinnedTransactions.contains(root.transactionId())) {
                    roots.put(root.transactionId(), root.eventDirectory());
                  }
                  return null;
                });
          }
          if (binding.state() != InvocationBinding.State.WINDOW_CLOSED
              && binding.state() != InvocationBinding.State.NOT_SELECTED) {
            return failed("live invocation references a missing sealed manifest root");
          }
          return records.verifyInvocationClosureEvidence(binding, scope).thenApply(valid -> {
            if (!valid) throw new IllegalStateException("retired invocation root lacks a valid J52 closure receipt");
            return null;
          });
        });
      }
      if (binding.state() == InvocationBinding.State.NO_CHANGES) {
        return verifyInvocationResult(binding);
      }
      return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> verifyInvocationResult(InvocationBinding binding) {
      if (binding.resultReference().isEmpty()) return CompletableFuture.completedFuture(null);
      ResultReference reference = ResultReference.fromToken(ResultIdentity.from(binding),
          binding.resultReference().orElseThrow());
      return results.verify(reference, scope).thenApply(ignored -> null);
    }

    private CompletableFuture<Void> verifyDecision(CommitDecision decision) {
      if (decision.sequence() > request.sequence() || decision.revision() > request.revision()) {
        return failed("durable decision is newer than the fenced consistent cut");
      }
      return manifests.readRoot(decision.manifestRoot(), scope).thenCompose(found -> {
        ManifestRoot root = found.orElseThrow(() ->
            new IllegalStateException("live commit decision references a missing manifest root"));
        if (!root.transactionId().equals(decision.transactionId())
            || decision.sequence() - 1 != root.baseSequence()
            || decision.baseRevision() != root.baseRevision()
            || !root.digest().equals(decision.manifestDigest())) {
          return failed("commit decision differs from its sealed manifest root");
        }
        return invocations.read(decision.invocationId(), scope).thenCompose(binding -> {
          if (binding.isPresent()) {
            InvocationBinding actual = binding.orElseThrow();
            if (!actual.transactionId().equals(decision.transactionId())
                || actual.manifestRoot().filter(decision.manifestRoot()::equals).isEmpty()
                || actual.state() != InvocationBinding.State.SELECTED
                    && actual.state() != InvocationBinding.State.WINDOW_CLOSED) {
              return failed("commit decision differs from its live invocation binding");
            }
          }
          return verifyRootGraph(root, Optional.of(decision)).thenCompose(ignored -> {
            if (!requiresRetainedEventIndex(state, decision)) {
              return CompletableFuture.completedFuture(null);
            }
            return eventIndexes.read(decision.revision(), scope).thenAccept(stored ->
                validateRetainedEventIndex(state, decision, root, stored));
          });
        }).thenApply(ignored -> {
          if (pinnedTransactions.contains(root.transactionId())) {
            roots.put(root.transactionId(), root.eventDirectory());
          }
          return null;
        });
      });
    }

    private CompletableFuture<Void> verifyEventIndex(EventRevisionIndex index) {
      return eventIndexes.read(index.decision().revision(), scope).thenCompose(stored -> {
        EventRevisionIndex actual = stored.orElseThrow(() ->
            new IllegalStateException("scanned event index disappeared during its strong read"));
        if (!actual.equals(index)) return failed("event index changed during the closure scan");
        return decisions.read(index.decision().sequence(), scope).thenCompose(found -> {
          CommitDecision selected = found.orElseThrow(() ->
              new IllegalStateException("event index references a missing durable decision"));
          if (!selected.equals(index.decision())) return failed("event index decision differs from the archive");
          return manifests.readRoot(selected.manifestRoot(), scope).thenApply(root -> {
            ManifestRoot manifest = root.orElseThrow(() ->
                new IllegalStateException("event index references a missing manifest root"));
            index.verifySelected(selected, manifest);
            return null;
          });
        });
      });
    }

    private CompletableFuture<Void> verifyRootGraph(ManifestRoot root, Optional<CommitDecision> decision) {
      if (decision.isPresent() && !decision.orElseThrow().manifestRoot().equals(root.systemIdentity())) {
        return failed("decision root identity differs from the sealed manifest");
      }
      ByteKey prior = verifiedManifestRoots.get(root.systemIdentity());
      if (prior != null) {
        return prior.equals(root.digest()) ? CompletableFuture.completedFuture(null)
            : failed("manifest root changed during the closure scan");
      }
      CompletableFuture<?> candidates = manifests.forEachCandidate(root, scope,
          ignored -> CompletableFuture.completedFuture(null));
      CompletableFuture<?> events = manifests.forEachEvent(root, scope,
          ignored -> CompletableFuture.completedFuture(null));
      CompletableFuture<?> auxiliary = manifests.forEachAuxiliary(root, scope,
          ignored -> CompletableFuture.completedFuture(null));
      CompletableFuture<?> result = root.resultReference().isPresent()
          ? results.verify(root.resultReference().orElseThrow(), scope)
          : CompletableFuture.completedFuture(null);
      return CompletableFuture.allOf(candidates, events, auxiliary, result).thenRun(() -> {
        verifiedManifestRoots.put(root.systemIdentity(), root.digest());
        root.eventDirectory().filter(reference -> pinnedRootIdentities.contains(reference.identity()))
            .ifPresent(reference -> verifiedEventRoots.put(reference.identity(), reference.digest()));
      });
    }

    private void validateRecoveryCheckpoint(ByteKey value) {
      try {
        GcCheckpoint.decode(value);
        return;
      } catch (IllegalArgumentException notSystemGcCheckpoint) {
        HistoryGcCheckpoint.decode(value);
      }
    }

    private void validateTableIdentity(SystemRecordEntry entry) {
      if (!entry.identity().equals(ByteKey.copyOf(new byte[] {'c'}))
          || entry.value().length() != 1 + Long.BYTES
          || entry.value().bytes()[0] != 1
          || ByteBuffer.wrap(entry.value().bytes(), 1, Long.BYTES).getLong() != clusterId) {
        throw new IllegalArgumentException("persisted table-group identity differs from its binding");
      }
    }

    private void active() {
      if (scope.isClosed() || scope.isCancelled() || scope.isDeadlineExceeded()) {
        throw new CompletionException(new BackendFailure(scope.isDeadlineExceeded()
            ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED));
      }
    }

  }

  static boolean requiresRetainedEventIndex(CommitState state, CommitDecision decision) {
    return state.supportsEventRevisionIndex() && decision.containsKeyChanges()
        && decision.revision() >= state.compactRevision();
  }

  static boolean leaseStateMatchesIdentity(ByteKey identity, LeaseState state) {
    try {
      return LeaseRecordIdentity.sequence(identity) == state.sequence()
          && LeaseRecordIdentity.leaseId(identity) == state.identity().leaseId();
    } catch (RuntimeException malformed) {
      return false;
    }
  }

  static boolean retirementTombstoneMatches(SystemRecordType type, ByteKey identity,
      RetirementTombstone tombstone) {
    return tombstone.type() == type && tombstone.identity().equals(identity);
  }

  static boolean leaseEnumerationMatches(ByteKey enumerationIdentity, LeaseEnumerationPointer pointer,
      long sequence, SystemRecordEntry latestState) {
    try {
      long leaseId = LeaseRecordIdentity.leaseId(enumerationIdentity);
      if (leaseId == 0 || !LeaseRecordIdentity.enumeration(leaseId).equals(enumerationIdentity)) return false;
      if (pointer.sequence() > sequence) return latestState == null;
      if (latestState == null) return false;
      LeaseState state = LeaseStateMessages.decode(latestState.value());
      return LeaseRecordIdentity.leaseId(latestState.identity()) == leaseId
          && LeaseRecordIdentity.sequence(latestState.identity()) == pointer.sequence()
          && pointer.sequence() <= sequence && state.sequence() == pointer.sequence()
          && state.identity().leaseId() == leaseId
          && leaseStateMatchesIdentity(latestState.identity(), state);
    } catch (RuntimeException malformed) {
      return false;
    }
  }

  static ByteKey memberDirectoryRootIdentity() {
    return ByteKey.copyOf(new byte[] {'R'});
  }

  static ByteKey memberDirectoryPageIdentity(long generation, ByteKey generationId, int pageIndex) {
    return ByteKey.copyOf(ByteBuffer.allocate(Byte.BYTES + Long.BYTES + 16 + Integer.BYTES)
        .put((byte) 1).putLong(generation).put(generationId.bytes()).putInt(pageIndex).array());
  }

  static boolean memberDirectoryPageMatches(ByteKey identity, MemberDirectoryStore.Page page,
      String tableGroupId) {
    return page.tableGroupId().equals(tableGroupId)
        && memberDirectoryPageIdentity(page.generation(), page.generationId(), page.pageIndex())
            .equals(identity);
  }

  static boolean memberDirectoryRootMatches(MemberDirectoryStore.Root root,
      List<MemberDirectoryStore.Page> pages, String tableGroupId) {
    if (!root.tableGroupId().equals(tableGroupId) || pages.size() != root.pageCount()) return false;
    int memberCount = 0;
    String trustDomain = null;
    long previousMemberId = 0;
    for (int pageIndex = 0; pageIndex < pages.size(); pageIndex++) {
      MemberDirectoryStore.Page page = pages.get(pageIndex);
      if (!memberDirectoryPageMatches(memberDirectoryPageIdentity(
              root.generation(), root.generationId(), pageIndex), page, tableGroupId)
          || page.pageIndex() != pageIndex || page.pageCount() != root.pageCount()) return false;
      memberCount = Math.addExact(memberCount, page.bindings().size());
      for (var binding : page.bindings()) {
        if (trustDomain != null && (!trustDomain.equals(binding.key().trustDomain())
            || Long.compareUnsigned(binding.key().memberId(), previousMemberId) <= 0)) return false;
        trustDomain = binding.key().trustDomain();
        previousMemberId = binding.key().memberId();
      }
    }
    return memberCount == root.memberCount() && memberDirectoryDigest(root, pages).equals(root.digest());
  }

  static ByteKey memberDirectoryDigest(MemberDirectoryStore.Root root,
      List<MemberDirectoryStore.Page> pages) {
    try {
      var bytes = new ByteArrayOutputStream();
      try (var output = new DataOutputStream(bytes)) {
        output.writeInt(1);
        writeDirectoryString(output, root.tableGroupId());
        output.writeLong(root.generation());
        output.write(root.generationId().bytes());
        output.writeInt(root.pageCount());
        output.writeInt(root.memberCount());
        output.writeLong(root.expiresAt().getEpochSecond());
        output.writeInt(root.expiresAt().getNano());
        output.writeInt(pages.size());
        for (MemberDirectoryStore.Page page : pages) {
          writeDirectoryString(output, page.tableGroupId());
          output.writeLong(page.generation());
          output.write(page.generationId().bytes());
          output.writeInt(page.pageIndex());
          output.writeInt(page.pageCount());
          output.writeInt(page.bindings().size());
          for (var binding : page.bindings()) {
            writeDirectoryString(output, binding.key().trustDomain());
            output.writeLong(binding.key().memberId());
            output.writeLong(binding.incarnation());
            output.writeLong(binding.version());
          }
        }
      }
      return ByteKey.copyOf(sha256().digest(bytes.toByteArray()));
    } catch (IOException impossible) {
      throw new IllegalStateException("in-memory member-directory digest failed", impossible);
    }
  }

  private static void writeDirectoryString(DataOutputStream output, String value) throws IOException {
    byte[] encoded = value.getBytes(StandardCharsets.US_ASCII);
    if (encoded.length < 1 || encoded.length > 64) {
      throw new IllegalArgumentException("member-directory identifier exceeds its bound");
    }
    output.writeShort(encoded.length);
    output.write(encoded);
  }

  static void validateRetainedEventIndex(CommitState state, CommitDecision decision,
      ManifestRoot root, Optional<EventRevisionIndex> stored) {
    Objects.requireNonNull(state, "state");
    Objects.requireNonNull(decision, "decision");
    Objects.requireNonNull(root, "root");
    Objects.requireNonNull(stored, "stored");
    if (!requiresRetainedEventIndex(state, decision)) return;
    EventRevisionIndex index = stored.orElseThrow(() ->
        new IllegalStateException("retained key-changing decision has no event revision index"));
    index.verifySelected(decision, root);
  }

  private record Verification(Request request, RequestScope scope, CommitState state,
      Boundaries boundaries, MessageDigest digest, Walk walk) {}

  private record Boundaries(SnapshotGcBoundary kv, Optional<SnapshotGcBoundary> events) {
    private Boundaries(SnapshotGcBoundary kv, SnapshotGcBoundary events) {
      this(kv, Optional.of(events));
    }
  }

  private static void digest(MessageDigest digest, int value) {
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value).array());
  }

  private static void put(MessageDigest digest, String value) {
    put(digest, value.getBytes(StandardCharsets.UTF_8));
  }

  private static void put(MessageDigest digest, byte[] value) {
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
    digest.update(value);
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static BackendFailure unavailable() {
    return new BackendFailure(BackendFailure.Category.UNAVAILABLE);
  }

  private static <T> CompletableFuture<T> failed(String message) {
    return CompletableFuture.failedFuture(new BackendFailure(
        BackendFailure.Category.UNAVAILABLE, new IllegalStateException(message)));
  }
}
