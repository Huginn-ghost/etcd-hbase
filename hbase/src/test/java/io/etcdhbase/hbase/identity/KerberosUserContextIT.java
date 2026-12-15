package io.etcdhbase.hbase.identity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.spi.identity.BackendCredentials;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;
import java.security.PrivilegedExceptionAction;
import java.util.Map;
import javax.security.auth.Subject;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.LoginContext;
import javax.security.sasl.AuthorizeCallback;
import javax.security.sasl.Sasl;
import javax.security.sasl.SaslServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.security.provider.GssSaslClientAuthenticationProvider;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.kerby.kerberos.kerb.client.KrbClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Optional real KDC and official HBase GSSAPI handshake; enabled by its explicit IT profile. */
class KerberosUserContextIT {
  @TempDir Path temporary;

  @Test
  @Timeout(90)
  void authenticatesPasswordKeytabAndTicketCacheWithIsolatedSubjects() throws Exception {
    UserGroupInformation processUser = UserGroupInformation.getLoginUser();
    var properties = MiniKdc.createConf();
    properties.setProperty(MiniKdc.TRANSPORT, "TCP");
    var kdc = new MiniKdc(properties, temporary.resolve("kdc").toFile());
    try {
      kdc.start();
      createPrincipals(kdc);
      verifyIsolatedSubjects(kdc);
      verifyWrongPasswordRejected(kdc);
      assertSame(processUser, UserGroupInformation.getLoginUser());
    } finally {
      kdc.stop();
    }
  }

  private void createPrincipals(MiniKdc kdc) throws Exception {
    kdc.createPrincipal("alice", "fixture-password");
    kdc.createPrincipal(temporary.resolve("bob.keytab").toFile(), "bob");
    kdc.createPrincipal(temporary.resolve("hbase.keytab").toFile(), "hbase/localhost");
  }

  private void verifyIsolatedSubjects(MiniKdc kdc) throws Exception {
    String alice = "alice@" + kdc.getRealm();
    String bob = "bob@" + kdc.getRealm();
    try (var credentials = new BackendCredentials(alice, "fixture-password".toCharArray());
         var passwordUser = KerberosUserContext.fromPassword(credentials);
         var keytabUser = KerberosUserContext.fromKeytab(bob, temporary.resolve("bob.keytab"))) {
      credentials.close();
      assertEquals(alice, passwordUser.user().getName());
      assertEquals(bob, keytabUser.user().getName());
      assertTrue(passwordUser.user().getUGI().hasKerberosCredentials());
      assertTrue(keytabUser.user().getUGI().hasKerberosCredentials());
      assertNotSame(passwordUser.user().getUGI(), keytabUser.user().getUGI());
      exchangeWithOfficialHBaseClient(passwordUser, "hbase/localhost@" + kdc.getRealm(),
          temporary.resolve("hbase.keytab"));
      verifyTicketCache(kdc, alice, bob);
    }
  }

  private void verifyTicketCache(MiniKdc kdc, String alice, String bob) throws Exception {
    var krbClient = new KrbClient(kdc.getKrb5conf().getParentFile());
    krbClient.setKdcHost(kdc.getHost());
    krbClient.setKdcRealm(kdc.getRealm());
    krbClient.setKdcTcpPort(kdc.getPort());
    krbClient.init();
    Path cache = temporary.resolve("alice.ccache");
    krbClient.storeTicket(krbClient.requestTgt(alice, "fixture-password"), cache.toFile());
    try (var cacheUser = KerberosUserContext.fromTicketCache(alice, cache)) {
      assertEquals(alice, cacheUser.user().getName());
      assertTrue(cacheUser.user().getUGI().hasKerberosCredentials());
    }
    assertThrows(IOException.class, () -> KerberosUserContext.fromTicketCache(bob, cache));
  }

  private static void verifyWrongPasswordRejected(MiniKdc kdc) {
    try (var wrong = new BackendCredentials("alice@" + kdc.getRealm(),
        "wrong-fixture-password".toCharArray())) {
      var failure = assertThrows(IOException.class,
          () -> KerberosUserContext.fromPassword(wrong));
      assertFalse(failure.getMessage().contains("wrong-fixture-password"));
    }
  }

  private static void exchangeWithOfficialHBaseClient(
      KerberosUserContext user, String principal, Path serverKeytab) throws Exception {
    var serverSubject = new Subject();
    var serverLogin = createServerLogin(serverSubject, principal, serverKeytab);
    serverLogin.login();
    try {
      Map<String, String> properties = Map.of(Sasl.QOP, "auth");
      SaslServer server = Subject.callAs(serverSubject,
          () -> Sasl.createSaslServer("GSSAPI", "hbase", "localhost", properties,
              KerberosUserContextIT::authorize));
      assertNotNull(server);
      try {
        user.user().getUGI().doAs((PrivilegedExceptionAction<Void>) () -> {
          exchangeChallenges(serverSubject, server, principal, properties, user.user().getName());
          return null;
        });
      } finally {
        server.dispose();
      }
    } finally {
      serverLogin.logout();
    }
  }

  private static LoginContext createServerLogin(
      Subject subject, String principal, Path serverKeytab) throws Exception {
    Map<String, String> options = Map.of(
        "principal", principal, "useKeyTab", "true", "keyTab", serverKeytab.toString(),
        "storeKey", "true", "doNotPrompt", "true", "isInitiator", "false");
    return new LoginContext("fixture", subject, null,
        new javax.security.auth.login.Configuration() {
          @Override
          public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
            return new AppConfigurationEntry[] {
                new AppConfigurationEntry("com.sun.security.auth.module.Krb5LoginModule",
                    AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)
            };
          }
        });
  }

  private static void authorize(Callback[] callbacks) throws UnsupportedCallbackException {
    for (var callback : callbacks) {
      if (!(callback instanceof AuthorizeCallback authorization)) {
        throw new UnsupportedCallbackException(callback);
      }
      authorization.setAuthorized(
          authorization.getAuthenticationID().equals(authorization.getAuthorizationID()));
    }
  }

  private static void exchangeChallenges(Subject subject, SaslServer server,
      String principal, Map<String, String> properties, String expectedIdentity) throws Exception {
    var client = new GssSaslClientAuthenticationProvider().createClient(
        new Configuration(false), InetAddress.getLoopbackAddress(), principal, null, false,
        properties);
    assertNotNull(client);
    try {
      byte[] challenge = new byte[0];
      for (int step = 0; step < 10 && !(client.isComplete() && server.isComplete()); step++) {
        byte[] response = client.evaluateChallenge(challenge);
        if (response != null) {
          challenge = Subject.callAs(subject, () -> server.evaluateResponse(response));
        }
      }
      assertTrue(client.isComplete());
      assertTrue(server.isComplete());
      assertEquals(expectedIdentity, server.getAuthorizationID());
    } finally {
      client.dispose();
    }
  }
}
