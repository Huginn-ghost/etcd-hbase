package io.etcdhbase.hbase.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.hbase.membership.proto.DeploymentBindingProtos;
import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import java.util.TreeSet;

/** Canonical, checksummed encoding for bounded durable deployment binding records. */
public final class DeploymentBindingMessages {
  public static final int MAX_RECORD_BYTES = 16 * 1024;
  private static final int FORMAT_VERSION = 1;
  private static final int OWNER_ROUTE_FORMAT_VERSION = 2;
  private static final int SHA256_BYTES = 32;

  private DeploymentBindingMessages() {}

  public static byte[] encode(DeploymentBinding binding) {
    Objects.requireNonNull(binding, "binding");
    var record = DeploymentBindingProtos.DeploymentBindingRecord.newBuilder()
        .setFormatVersion(binding.ownerRoute().isPresent()
            ? OWNER_ROUTE_FORMAT_VERSION : FORMAT_VERSION)
        .setTrustDomain(binding.trustDomain())
        .setTableGroupId(binding.tableGroupId())
        .setMemberId(binding.memberId())
        .setIncarnation(binding.incarnation())
        .setDatasetDigest(ByteString.copyFrom(binding.datasetDigest().bytes()))
        .setBackendIdentityDigest(ByteString.copyFrom(binding.backendIdentityDigest().bytes()))
        .setInstanceDigest(ByteString.copyFrom(binding.instanceDigest().bytes()))
        .setExpiresAtEpochMillis(binding.expiresAtEpochMillis())
        .setVersion(binding.version())
        .setPhase(encodePhase(binding.phase()));

    binding.ownerRoute().ifPresent(route -> record.setOwnerRoute(
        DeploymentBindingProtos.DeploymentOwnerRoute.newBuilder()
            .setEndpoint(route.endpoint().toString())
            .setTlsSan(route.tlsSan())
            .setOwnerRouteKey(route.ownerRouteKey())
            .setPodUid(route.podUid())
            .setCertificateDigest(ByteString.copyFrom(route.certificateDigest().bytes()))));

    long repeatedFieldBytes = 0;
    for (String permission : binding.permissions()) {
      repeatedFieldBytes = addBoundedStringSize(repeatedFieldBytes, 9, permission);
      record.addPermissions(permission);
    }
    for (URI clientUrl : binding.clientUrls()) {
      String value = Objects.requireNonNull(clientUrl, "clientUrl").toString();
      repeatedFieldBytes = addBoundedStringSize(repeatedFieldBytes, 10, value);
      record.addClientUrls(value);
    }

    byte[] content = record.build().toByteArray();
    if (content.length == 0 || content.length > MAX_RECORD_BYTES) throw invalid();
    byte[] encoded = DeploymentBindingProtos.DeploymentBindingEnvelope.newBuilder()
        .setContent(ByteString.copyFrom(content))
        .setSha256(ByteString.copyFrom(sha256(content)))
        .build().toByteArray();
    if (encoded.length > MAX_RECORD_BYTES) throw invalid();
    return encoded;
  }

  public static DeploymentBinding decode(byte[] encoded) {
    Objects.requireNonNull(encoded, "encoded");
    if (encoded.length == 0 || encoded.length > MAX_RECORD_BYTES) throw invalid();
    try {
      byte[] content = decodeEnvelopeContent(encoded);
      DeploymentBinding binding = decodeBindingRecord(content);
      requireCanonicalBindingEncoding(encoded, binding);
      return binding;
    } catch (InvalidProtocolBufferException | IllegalArgumentException | ArithmeticException failure) {
      throw invalid();
    }
  }

  private static byte[] decodeEnvelopeContent(byte[] encoded)
      throws InvalidProtocolBufferException {
    var envelope = DeploymentBindingProtos.DeploymentBindingEnvelope.parseFrom(encoded);
    if (!envelope.getUnknownFields().asMap().isEmpty() || !envelope.hasContent()
        || !envelope.hasSha256() || envelope.getSha256().size() != SHA256_BYTES
        || !Arrays.equals(encoded, envelope.toByteArray())) {
      throw invalid();
    }
    byte[] content = envelope.getContent().toByteArray();
    if (content.length == 0 || content.length > MAX_RECORD_BYTES
        || !MessageDigest.isEqual(sha256(content), envelope.getSha256().toByteArray())) {
      throw invalid();
    }
    return content;
  }

  private static DeploymentBinding decodeBindingRecord(byte[] content)
      throws InvalidProtocolBufferException {
    var record = DeploymentBindingProtos.DeploymentBindingRecord.parseFrom(content);
    requireSupportedCanonicalRecord(content, record);
    ClientBindingFields fields = decodeClientBindingFields(record);
    return new DeploymentBinding(record.getTrustDomain(), record.getTableGroupId(),
        record.getMemberId(), record.getIncarnation(),
        ByteKey.copyOf(record.getDatasetDigest().toByteArray()),
        ByteKey.copyOf(record.getBackendIdentityDigest().toByteArray()),
        ByteKey.copyOf(record.getInstanceDigest().toByteArray()), fields.permissions(),
        fields.clientUrls(), decodeOwnerRoute(record), record.getExpiresAtEpochMillis(), record.getVersion(),
        decodePhase(record.getPhaseValue()));
  }

  private static void requireSupportedCanonicalRecord(byte[] content,
      DeploymentBindingProtos.DeploymentBindingRecord record) {
    if (!record.getUnknownFields().asMap().isEmpty()
        || !Arrays.equals(content, record.toByteArray())
        || !record.hasFormatVersion()
        || record.getFormatVersion() != FORMAT_VERSION
            && record.getFormatVersion() != OWNER_ROUTE_FORMAT_VERSION
        || !record.hasTrustDomain() || !record.hasTableGroupId() || !record.hasMemberId()
        || !record.hasIncarnation() || !record.hasDatasetDigest()
        || !record.hasBackendIdentityDigest() || !record.hasInstanceDigest()
        || !record.hasExpiresAtEpochMillis() || !record.hasVersion() || !record.hasPhase()
        || record.getFormatVersion() == FORMAT_VERSION && record.hasOwnerRoute()
        || record.getFormatVersion() == OWNER_ROUTE_FORMAT_VERSION && !record.hasOwnerRoute()) {
      throw invalid();
    }
  }

  private static java.util.Optional<DeploymentBinding.OwnerRoute> decodeOwnerRoute(
      DeploymentBindingProtos.DeploymentBindingRecord record) {
    if (!record.hasOwnerRoute()) return java.util.Optional.empty();
    var route = record.getOwnerRoute();
    if (!route.getUnknownFields().asMap().isEmpty() || !route.hasEndpoint() || !route.hasTlsSan()
        || !route.hasOwnerRouteKey() || !route.hasPodUid() || !route.hasCertificateDigest()) {
      throw invalid();
    }
    return java.util.Optional.of(new DeploymentBinding.OwnerRoute(
        URI.create(route.getEndpoint()), route.getTlsSan(), route.getOwnerRouteKey(),
        route.getPodUid(), ByteKey.copyOf(route.getCertificateDigest().toByteArray())));
  }

  private static ClientBindingFields decodeClientBindingFields(
      DeploymentBindingProtos.DeploymentBindingRecord record) {
    var permissions = new TreeSet<String>();
    String previousPermission = null;
    long repeatedFieldBytes = 0;
    for (String permission : record.getPermissionsList()) {
      repeatedFieldBytes = addBoundedStringSize(repeatedFieldBytes, 9, permission);
      if (previousPermission != null && previousPermission.compareTo(permission) >= 0) {
        throw invalid();
      }
      permissions.add(permission);
      previousPermission = permission;
    }

    var clientUrls = new ArrayList<URI>(record.getClientUrlsCount());
    for (String clientUrl : record.getClientUrlsList()) {
      repeatedFieldBytes = addBoundedStringSize(repeatedFieldBytes, 10, clientUrl);
      clientUrls.add(URI.create(clientUrl));
    }
    return new ClientBindingFields(permissions, clientUrls);
  }

  private static void requireCanonicalBindingEncoding(byte[] encoded, DeploymentBinding binding) {
    if (!Arrays.equals(encoded, encode(binding))) throw invalid();
  }

  private record ClientBindingFields(TreeSet<String> permissions, ArrayList<URI> clientUrls) {}

  private static DeploymentBindingProtos.DeploymentBindingPhase encodePhase(
      DeploymentBinding.Phase phase) {
    return switch (phase) {
      case ACTIVE -> DeploymentBindingProtos.DeploymentBindingPhase.DEPLOYMENT_BINDING_PHASE_ACTIVE;
      case REVOKING -> DeploymentBindingProtos.DeploymentBindingPhase.DEPLOYMENT_BINDING_PHASE_REVOKING;
      case REVOKED -> DeploymentBindingProtos.DeploymentBindingPhase.DEPLOYMENT_BINDING_PHASE_REVOKED;
    };
  }

  private static DeploymentBinding.Phase decodePhase(int value) {
    return switch (value) {
      case 1 -> DeploymentBinding.Phase.ACTIVE;
      case 2 -> DeploymentBinding.Phase.REVOKING;
      case 3 -> DeploymentBinding.Phase.REVOKED;
      default -> throw invalid();
    };
  }

  private static long addBoundedStringSize(long current, int fieldNumber, String value) {
    Objects.requireNonNull(value, "record string");
    if (value.length() > MAX_RECORD_BYTES || current > MAX_RECORD_BYTES) throw invalid();
    try {
      long next = Math.addExact(current, CodedOutputStream.computeStringSize(fieldNumber, value));
      if (next > MAX_RECORD_BYTES) throw invalid();
      return next;
    } catch (ArithmeticException | IllegalArgumentException malformed) {
      throw invalid();
    }
  }

  private static byte[] sha256(byte[] value) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(value);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("deployment binding record violates its format");
  }
}
