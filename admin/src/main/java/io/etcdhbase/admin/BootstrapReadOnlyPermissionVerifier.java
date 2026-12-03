package io.etcdhbase.admin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.security.SecurityCapability;
import org.apache.hadoop.hbase.security.access.GetUserPermissionsRequest;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.TablePermission;
import org.apache.hadoop.hbase.security.access.UserPermission;

/** Verifies that a supplied bootstrap inspection identity has only its declared read scope. */
public final class BootstrapReadOnlyPermissionVerifier {
  private BootstrapReadOnlyPermissionVerifier() {}

  /**
   * Requires READ at the exact family or family/qualifier scope and rejects every other effective
   * permission on the table. The server must report authorization support before its permission
   * evidence can be trusted. HBase does not expose cell ACLs through its table permission listing,
   * so when the backend reports cell authorization this verifier cannot prove the identity is
   * read-only and fails closed. A null family and qualifier means the identity must have no table
   * permissions at all.
   */
  public static void requireReadOnlyScope(
      Admin permissionReader,
      Connection identityConnection,
      TableName table,
      byte[] allowedFamily,
      byte[] allowedQualifier)
      throws IOException {
    Objects.requireNonNull(permissionReader, "permissionReader");
    Objects.requireNonNull(identityConnection, "identityConnection");
    Objects.requireNonNull(table, "table");
    if (allowedFamily == null && allowedQualifier != null) {
      throw new IllegalArgumentException("a qualifier read-only scope requires a family");
    }
    byte[] family = allowedFamily == null ? null : allowedFamily.clone();
    byte[] qualifier = allowedQualifier == null ? null : allowedQualifier.clone();

    try (Admin identityAdmin = identityConnection.getAdmin()) {
      verifyPermissionCapabilities(permissionReader);
      verifyOwnPermissions(identityAdmin, table, family, qualifier);
      verifyEffectiveTablePermissions(permissionReader, identityAdmin, table, family, qualifier);
    } catch (ReadOnlyIdentityException failure) {
      throw failure;
    } catch (IOException unreadablePermissions) {
      throw new ReadOnlyIdentityException(
          ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
          "bootstrap inspection identity permissions could not be verified",
          unreadablePermissions);
    }
  }

  private static void verifyPermissionCapabilities(Admin permissionReader) throws IOException {
    verifySecurityCapabilities(permissionReader.getSecurityCapabilities());
  }

  static void verifySecurityCapabilities(List<SecurityCapability> capabilities)
      throws ReadOnlyIdentityException {
    if (capabilities == null || capabilities.isEmpty()) {
      throw unverifiable();
    }
    for (SecurityCapability capability : capabilities) {
      if (capability == null) {
        throw unverifiable();
      }
    }
    if (!capabilities.contains(SecurityCapability.AUTHORIZATION)) {
      throw unverifiable();
    }
    if (capabilities.contains(SecurityCapability.CELL_AUTHORIZATION)) {
      throw new ReadOnlyIdentityException(
          ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
          "bootstrap inspection cell-level permissions cannot be verified when HBase reports cell authorization support");
    }
  }

  private static void verifyOwnPermissions(
      Admin identityAdmin, TableName table, byte[] family, byte[] qualifier) throws IOException {
    List<Permission> requested = new ArrayList<>();
    if (family != null) {
      requested.add(permission(table, family, qualifier, Permission.Action.READ));
    }
    for (Permission.Action action : Permission.Action.values()) {
      requested.add(permission(table, null, null, action));
    }

    List<Boolean> grants = identityAdmin.hasUserPermissions(requested);
    if (grants == null || grants.size() != requested.size()) {
      throw unverifiable();
    }
    int firstTableScope = family == null ? 0 : 1;
    if (family != null && !Boolean.TRUE.equals(grants.getFirst())) {
      throw new ReadOnlyIdentityException(
          ReadOnlyIdentityException.Reason.REQUIRED_READ_MISSING,
          "bootstrap inspection identity lacks its required read permission");
    }
    if (grants.subList(firstTableScope, grants.size()).stream()
        .anyMatch(Boolean.TRUE::equals)) {
      throw unexpectedPermission();
    }
  }

  private static void verifyEffectiveTablePermissions(
      Admin permissionReader,
      Admin identityAdmin,
      TableName table,
      byte[] allowedFamily,
      byte[] allowedQualifier)
      throws IOException {
    List<UserPermission> tablePermissions =
        permissionReader.getUserPermissions(
            GetUserPermissionsRequest.newBuilder(table).build());
    if (tablePermissions == null) {
      throw unverifiable();
    }

    List<PermissionCandidate> candidates = new ArrayList<>();
    for (UserPermission userPermission : tablePermissions) {
      if (userPermission == null
          || !(userPermission.getPermission() instanceof TablePermission permission)
          || !table.equals(permission.getTableName())) {
        throw unverifiable();
      }
      for (Permission.Action action : permission.getActions()) {
        candidates.add(
            new PermissionCandidate(
                permissionAtSameScope(permission, action),
                isAllowedRead(permission, action, table, allowedFamily, allowedQualifier)));
      }
    }
    if (candidates.isEmpty()) {
      return;
    }

    List<Permission> permissions = candidates.stream().map(PermissionCandidate::permission).toList();
    List<Boolean> effective = identityAdmin.hasUserPermissions(permissions);
    if (effective == null || effective.size() != candidates.size()) {
      throw unverifiable();
    }
    for (int index = 0; index < candidates.size(); index++) {
      if (Boolean.TRUE.equals(effective.get(index)) && !candidates.get(index).allowedRead()) {
        throw unexpectedPermission();
      }
    }
  }

  private static Permission permission(
      TableName table, byte[] family, byte[] qualifier, Permission.Action action) {
    Permission.Builder builder = Permission.newBuilder(table);
    if (family != null) {
      builder.withFamily(family);
    }
    if (qualifier != null) {
      builder.withQualifier(qualifier);
    }
    return builder.withActions(action).build();
  }

  private static Permission permissionAtSameScope(
      TablePermission permission, Permission.Action action) {
    byte[] family = permission.hasFamily() ? permission.getFamily() : null;
    byte[] qualifier = permission.hasQualifier() ? permission.getQualifier() : null;
    return permission(permission.getTableName(), family, qualifier, action);
  }

  private static boolean isAllowedRead(
      TablePermission permission,
      Permission.Action action,
      TableName table,
      byte[] allowedFamily,
      byte[] allowedQualifier) {
    if (allowedFamily == null || action != Permission.Action.READ
        || !table.equals(permission.getTableName())) {
      return false;
    }
    return permission.hasFamily()
        && Arrays.equals(allowedFamily, permission.getFamily())
        && (allowedQualifier == null
            ? !permission.hasQualifier()
            : permission.hasQualifier() && Arrays.equals(allowedQualifier, permission.getQualifier()));
  }

  private static ReadOnlyIdentityException unverifiable() {
    return new ReadOnlyIdentityException(
        ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
        "bootstrap inspection identity permissions could not be verified");
  }

  private static ReadOnlyIdentityException unexpectedPermission() {
    return new ReadOnlyIdentityException(
        ReadOnlyIdentityException.Reason.UNEXPECTED_PERMISSION,
        "bootstrap inspection identity has permissions outside its read-only scope");
  }

  private record PermissionCandidate(Permission permission, boolean allowedRead) {}

  public static final class ReadOnlyIdentityException extends IOException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
      REQUIRED_READ_MISSING,
      UNEXPECTED_PERMISSION,
      PERMISSION_UNVERIFIABLE
    }

    private final Reason reason;

    private ReadOnlyIdentityException(Reason reason, String message) {
      super(message);
      this.reason = reason;
    }

    private ReadOnlyIdentityException(Reason reason, String message, Throwable cause) {
      super(message, cause);
      this.reason = reason;
    }

    public Reason reason() {
      return reason;
    }
  }
}
