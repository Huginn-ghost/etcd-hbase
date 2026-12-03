package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.AuthControl;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.ClientProfile;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.CredentialSource;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.Identity;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.probe.auth.PasswordDigestSaslServerFixture;
import io.etcdhbase.spi.identity.BackendCredentials;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.Permission.Action;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Exercises the production CLI with distinct credentials against real secured HBase. */
@Timeout(300)
class BootstrapProductionCommandIT {
  private static final ObjectMapper JSON = new ObjectMapper()
      .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .setSerializationInclusion(JsonInclude.Include.NON_NULL);
  @TempDir Path directory;

  @Test
  void planApplyStatusAndResumeUseRealSeparatedIdentities() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      Configuration backend = cluster.clientConfiguration();
      backend.setInt("hbase.client.retries.number", 1);
      backend.setInt("hbase.rpc.timeout", 5000);
      backend.setInt("hbase.client.operation.timeout", 15000);
      String realm = backend.get("etcdhbase.test.security.realm");
      var fixture = prepare(backend, realm);
      Result plan = run("plan", fixture, null);
      assertEquals(0, plan.code(), plan.error());
      String digest = plan.output().lines().filter(line -> line.startsWith("bootstrap_plan_digest: "))
          .findFirst().orElseThrow().substring("bootstrap_plan_digest: ".length());
      Result before = run("status", fixture, null);
      assertEquals(0, before.code(), before.error());
      assertTrue(before.output().contains("status=NEW"));
      Result prematureResume = run("resume", fixture, digest);
      assertEquals(4, prematureResume.code());
      assertFalse(prematureResume.output().contains("phase=ACTIVE"));
      Result applied = run("apply", fixture, digest);
      assertEquals(0, applied.code(), applied.error());
      assertTrue(applied.output().contains("phase=ACTIVE"));
      Result status = run("status", fixture, null);
      assertEquals(0, status.code(), status.error());
      assertTrue(status.output().contains("status=ACTIVE"));
      Result resumed = run("resume", fixture, digest);
      assertEquals(0, resumed.code(), resumed.error());
      assertTrue(resumed.output().contains("phase=ACTIVE"));
      assertWrongAuthBindingIsRejected(fixture);
      assertRevokedServiceIsRejectedAndDoesNotChangeActive(backend, realm, fixture);
    }
  }

  private static void assertWrongAuthBindingIsRejected(Fixture fixture) throws Exception {
    byte[] original = Files.readAllBytes(fixture.operator());
    try {
      ObjectNode changed = (ObjectNode) JSON.readTree(original);
      ((ObjectNode) changed.get("auth_control")).put("trust_domain", "wrong-domain");
      Files.write(fixture.operator(), JSON.writeValueAsBytes(changed));
      Result wrong = run("status", fixture, null);
      assertEquals(4, wrong.code());
      assertFalse(wrong.output().contains("status=ACTIVE"));
    } finally {
      Files.write(fixture.operator(), original);
    }
  }

  private static void assertRevokedServiceIsRejectedAndDoesNotChangeActive(
      Configuration backend, String realm, Fixture fixture) throws Exception {
    Permission permission = Permission.newBuilder("cli_auth")
        .withActions(Action.READ, Action.WRITE, Action.ADMIN).build();
    try (var user = KerberosUserContext.fromKeytab("admin@" + realm,
             Path.of(backend.get("etcdhbase.test.security.admin.keytab")));
         var connection = ConnectionFactory.createConnection(backend, user.user());
         var admin = connection.getAdmin()) {
      admin.revoke(new UserPermission("revocation-user", permission));
      awaitServicePermission(backend, realm, false);
      Result denied = run("status", fixture, null);
      assertEquals(4, denied.code(), denied.error());
      assertTrue(denied.error().contains("identity auth-service: PERMISSION"));
      assertFalse(denied.error().contains(PasswordDigestSaslServerFixture.FIXTURE_PASSWORD));
      grant(admin, "revocation-user", permission);
      awaitServicePermission(backend, realm, true);
      Result restored = run("status", fixture, null);
      assertEquals(0, restored.code(), restored.error());
      assertTrue(restored.output().contains("status=ACTIVE"));
    }
  }

  private static void awaitServicePermission(Configuration backend, String realm, boolean expected)
      throws Exception {
    try (var credentials = new BackendCredentials("revocation-user@" + realm,
             PasswordDigestSaslServerFixture.FIXTURE_PASSWORD.toCharArray());
         var user = KerberosUserContext.fromPassword(credentials);
         var connection = ConnectionFactory.createConnection(backend, user.user());
         var admin = connection.getAdmin()) {
      Permission permission = Permission.newBuilder(TableName.valueOf("cli_auth", "auth_control"))
          .withActions(Action.READ, Action.WRITE, Action.ADMIN).build();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline) {
        if (List.of(expected).equals(admin.hasUserPermissions(List.of(permission)))) return;
        Thread.sleep(50);
      }
      throw new IllegalStateException("service permission did not converge");
    }
  }

  private Fixture prepare(Configuration backend, String realm) throws Exception {
    String targetNamespace = "cli_target";
    String authNamespace = "cli_auth";
    TableName registry = TableName.valueOf("cli_registry");
    provisionBackend(backend, realm, targetNamespace, authNamespace, registry);
    Path site = writeHBaseSite(backend);
    Path secrets = writeSecrets(backend, realm);
    Path configuration = writeInitialization(backend, targetNamespace, authNamespace);
    Path input = writeBootstrapInput();
    Path operator = writeOperator(site, secrets, registry, realm);
    return new Fixture(configuration, input, operator);
  }

  private static void provisionBackend(Configuration backend, String realm, String targetNamespace,
      String authNamespace, TableName registry) throws Exception {
    try (var user = KerberosUserContext.fromKeytab("admin@" + realm,
             Path.of(backend.get("etcdhbase.test.security.admin.keytab")));
         var connection = ConnectionFactory.createConnection(backend, user.user());
         var admin = connection.getAdmin()) {
      admin.createNamespace(NamespaceDescriptor.create(targetNamespace).build());
      admin.createNamespace(NamespaceDescriptor.create(authNamespace).build());
      admin.createTable(TableDescriptorBuilder.newBuilder(registry)
          .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("b"))
              .setMaxVersions(1).setTimeToLive(HConstants.FOREVER).build())
          .setDurability(Durability.SYNC_WAL).build());
      grant(admin, "keytab-user", Permission.newBuilder(registry).withFamily(Bytes.toBytes("b"))
          .withQualifier(Bytes.toBytes("r")).withActions(Action.READ, Action.WRITE).build());
      grant(admin, "alice", Permission.newBuilder().withActions(Action.ADMIN, Action.CREATE).build());
      grant(admin, "alice", Permission.newBuilder(targetNamespace)
          .withActions(Action.READ, Action.WRITE, Action.CREATE, Action.ADMIN).build());
      grant(admin, "reader", Permission.newBuilder(targetNamespace).withActions(Action.READ, Action.WRITE, Action.CREATE).build());
      grant(admin, "denied", Permission.newBuilder(authNamespace).withActions(Action.CREATE, Action.ADMIN).build());
      grant(admin, "revocation-user", Permission.newBuilder(authNamespace)
          .withActions(Action.READ, Action.WRITE, Action.ADMIN).build());
    }
  }

  private Path writeHBaseSite(Configuration backend) throws Exception {
    Path site = directory.resolve("hbase-site.xml");
    try (var output = Files.newOutputStream(site)) { backend.writeXml(output); }
    return site;
  }

  private Path writeSecrets(Configuration backend, String realm) throws Exception {
    Path secrets = directory.resolve("secrets");
    Files.createDirectory(secrets);
    copySecret(backend.get("etcdhbase.test.security.admin.keytab"), secrets.resolve("reader"));
    copySecret(backend.get("etcdhbase.test.security.user.keytab"), secrets.resolve("writer"));
    copySecret(backend.get("etcdhbase.test.security.ticket.cache"), secrets.resolve("ddl"));
    for (String principal : List.of("reader", "denied", "revocation-user")) {
      Path secret = secrets.resolve(principal + "-password");
      Files.writeString(secret, principal + "@" + realm + "\n" + PasswordDigestSaslServerFixture.FIXTURE_PASSWORD);
      Files.setPosixFilePermissions(secret, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
    }
    return secrets;
  }

  private Path writeInitialization(Configuration backend, String targetNamespace,
      String authNamespace) throws Exception {
    ObjectNode tree = InitializationFixtures.example("native-cell-versions.json", targetNamespace);
    ObjectNode target = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    target.put("id", "target-data");
    target.put("quorum", backend.get("hbase.zookeeper.quorum"));
    target.put("client_port", backend.getInt("hbase.zookeeper.property.clientPort", -1));
    target.put("authentication_mode", "CREDENTIAL_REFERENCE");
    target.put("credential_reference", "env://RUNTIME_DATA");
    ObjectNode registryProfile = target.deepCopy();
    registryProfile.put("id", "bootstrap-registry");
    registryProfile.put("namespace", "cli_registry_namespace");
    registryProfile.put("credential_reference", "env://REGISTRY_RUNTIME");
    tree.withArray("hbase_profiles").add(registryProfile);
    ObjectNode authProfile = target.deepCopy();
    authProfile.put("id", "auth-control");
    authProfile.put("namespace", authNamespace);
    authProfile.put("credential_reference", "env://AUTH_RUNTIME");
    tree.withArray("hbase_profiles").add(authProfile);
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("hbase_profile_id", "target-data");
    group.put("identity_provider_id", "management");
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    Path configuration = directory.resolve("init.json");
    Files.write(configuration, JSON.writeValueAsBytes(tree));
    return configuration;
  }

  private Path writeBootstrapInput() throws Exception {
    Path input = directory.resolve("bootstrap.json");
    Files.writeString(input, "{\"schema_version\":1,\"request_id\":\"cli-test\",\"generation\":1}");
    return input;
  }

  private Path writeOperator(Path site, Path secrets, TableName registry, String realm) throws Exception {
    var clients = List.of(new ClientProfile("registry", "bootstrap-registry", site.toString(), "kerberos-password", null),
        new ClientProfile("target", "target-data", site.toString(), "kerberos-password", null),
        new ClientProfile("auth", "auth-control", site.toString(), "kerberos-password", null));
    var operator = new BootstrapOperatorConfiguration(1, secrets.toString(),
        new BootstrapRegistryConfiguration("bootstrap-registry", registry.getNameAsString(),
            "secret://writer", "secret://ddl", "secret://reader"), clients,
        new Identity("reader-provider", "registry", CredentialSource.KERBEROS_KEYTAB, "secret://reader", "admin@" + realm),
        new Identity("writer-provider", "registry", CredentialSource.KERBEROS_KEYTAB, "secret://writer", "keytab-user@" + realm),
        new Identity("ddl-provider", "target", CredentialSource.KERBEROS_TICKET_CACHE, "secret://ddl", "alice@" + realm),
        new Identity("management", "target", CredentialSource.CREDENTIAL_REFERENCE, "secret://reader-password", null),
        new Identity("auth-admin", "auth", CredentialSource.CREDENTIAL_REFERENCE, "secret://denied-password", null),
        new Identity("auth-service", "auth", CredentialSource.CREDENTIAL_REFERENCE, "secret://revocation-user-password", null),
        new AuthControl("auth-control", "crc32-sixteen-buckets", "auth_control", "test-domain"));
    Path operatorConfig = directory.resolve("operator.json");
    Files.write(operatorConfig, JSON.writeValueAsBytes(operator));
    return operatorConfig;
  }

  private static void copySecret(String from, Path to) throws Exception {
    Files.copy(Path.of(from), to);
    Files.setPosixFilePermissions(to, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
  }

  private static void grant(org.apache.hadoop.hbase.client.Admin admin, String user, Permission permission) throws Exception {
    admin.grant(new UserPermission(user, permission), false);
  }

  private static Result run(String action, Fixture fixture, String digest) {
    var args = new java.util.ArrayList<>(List.of("init", action, "--config", fixture.configuration().toString(),
        "--pin-registry", "2:16:60000", "--bootstrap-input", fixture.input().toString()));
    if (action.equals("plan") || action.equals("status")) {
      args.addAll(List.of("--table-group", "local"));
    } else {
      args.addAll(List.of("--confirm-table-group", "local", "--confirm-plan", digest));
    }
    if (!action.equals("plan")) args.addAll(List.of("--bootstrap-operator-config", fixture.operator().toString()));
    var output = new ByteArrayOutputStream();
    var error = new ByteArrayOutputStream();
    int code = M3InitializeTablesCommand.run(args.toArray(String[]::new), new PrintStream(output), new PrintStream(error));
    return new Result(code, output.toString(), error.toString());
  }

  private record Fixture(Path configuration, Path input, Path operator) {}
  private record Result(int code, String output, String error) {}
}
