package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import quickfix.SessionID;
import quickfix.fix44.Logon;

/** Provisions disposable test credentials and a self-signed TLS identity for socket simulators. */
final class FixTestSecurity {
  private static final String TLS_STORE_PASSWORD = UUID.randomUUID().toString();

  private FixTestSecurity() {}

  static FixSessionAccess access(String accountId, DurableIntentStore store) {
    return access(Set.of(accountId), store);
  }

  static FixSessionAccess access(Set<String> accounts, DurableIntentStore store) {
    return new FixSessionAccess(
        List.of(
            new FixCounterparty(
                new SessionID("FIX.4.4", "XTAI", "T123401").toString(),
                "test-trader",
                "test-password",
                "firm"),
            new FixCounterparty(
                new SessionID("FIX.4.4", "XTAI", "T123402").toString(),
                "test-trader",
                "test-password",
                "firm")),
        List.of(new FixClient("firm", Set.of("1234", "5678"), accounts),
            new FixClient("other-firm", Set.of("9999"),
                Set.of("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c15"))),
        store);
  }

  static Logon logon() {
    final Logon logon = new Logon();
    logon.setString(553, "test-trader");
    logon.setString(554, "test-password");
    return logon;
  }

  static Map<String, String> clientEnvironment(Path directory) throws Exception {
    final String store = tlsStore(directory).toString();
    return Map.of(
        "SIMPLEMATCH_LIVE_FIX_KEY_STORE", store,
        "SIMPLEMATCH_LIVE_FIX_KEY_STORE_PASSWORD", TLS_STORE_PASSWORD,
        "SIMPLEMATCH_LIVE_FIX_TRUST_STORE", store,
        "SIMPLEMATCH_LIVE_FIX_TRUST_STORE_PASSWORD", TLS_STORE_PASSWORD,
        "SIMPLEMATCH_LIVE_FIX_USERNAME", "test-trader",
        "SIMPLEMATCH_LIVE_FIX_PASSWORD", "test-password");
  }

  static String acceptorSettings(Path directory) throws Exception {
    return
        """
        SocketUseSSL=Y
        NeedClientAuth=Y
        KeyStoreType=PKCS12
        TrustStoreType=PKCS12
        SocketKeyStore=%1$s
        SocketKeyStorePassword=%2$s
        SocketTrustStore=%1$s
        SocketTrustStorePassword=%2$s
        LogMessageWhenSessionNotFound=N
        """
        .formatted(tlsStore(directory), TLS_STORE_PASSWORD);
  }

  static Path tlsStore(Path directory) throws IOException, InterruptedException {
    final Path store = directory.resolve("fix-test-identity.p12").toAbsolutePath();
    if (!Files.exists(store)) {
      final Process keytool =
          new ProcessBuilder(
                  Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                  "-genkeypair",
                  "-alias",
                  "fix-test",
                  "-keyalg",
                  "RSA",
                  "-keysize",
                  "2048",
                  "-validity",
                  "2",
                  "-dname",
                  "CN=localhost",
                  "-ext",
                  "SAN=dns:localhost,ip:127.0.0.1",
                  "-storetype",
                  "PKCS12",
                  "-keystore",
                  store.toString(),
                  "-storepass",
                  TLS_STORE_PASSWORD,
                  "-keypass",
                  TLS_STORE_PASSWORD,
                  "-noprompt")
              .redirectErrorStream(true)
              .start();
      final String output =
          new String(
              keytool.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
      if (keytool.waitFor() != 0) {
        throw new IOException("could not provision simulator TLS identity: " + output);
      }
    }
    return store;
  }

  static SSLContext clientContext(Path trustedServerStore, Path clientIdentity) throws Exception {
    final KeyStore trustStore = loadStore(trustedServerStore);
    final TrustManagerFactory trust =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(trustStore);
    KeyManager[] keys = new KeyManager[0];
    if (clientIdentity != null) {
      final KeyManagerFactory identity =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      identity.init(loadStore(clientIdentity), TLS_STORE_PASSWORD.toCharArray());
      keys = identity.getKeyManagers();
    }
    final SSLContext context = SSLContext.getInstance("TLS");
    context.init(keys, trust.getTrustManagers(), null);
    return context;
  }

  private static KeyStore loadStore(Path path) throws Exception {
    final KeyStore store = KeyStore.getInstance("PKCS12");
    try (var input = Files.newInputStream(path)) {
      store.load(input, TLS_STORE_PASSWORD.toCharArray());
    }
    return store;
  }
}
