package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Source-contract guard for independently authenticated Risk/Account CDC connectors. */
class CdcCredentialConfigurationTest {
  @Test
  void localConnectUsesTwoDedicatedCdcPrincipalsInsteadOfBootstrapCredentials()
      throws Exception {
    final String deployment =
        source("deploy/k8s/components/local-infra/debezium-kafka-connect-local.yaml");
    assertFalse(deployment.contains("simplematch-postgres-secrets"),
        "Critical Local Connect must never inherit the bootstrap DB secret");
    for (var owner : new String[]{"risk_service", "account_service"}) {
      for (var kind : new String[]{"user", "password"}) {
        final String environment = owner.toUpperCase(Locale.ROOT)
            + "_POSTGRES_" + kind.toUpperCase(Locale.ROOT);
        final String expression = "(?m)^\\s+- name: " + environment + "\\R"
            + "\\s+valueFrom:\\R\\s+secretKeyRef:\\R"
            + "\\s+name: simplematch-kafka-connect-secrets\\R"
            + "\\s+key: " + owner + "_postgres_" + kind + "\\s*$";
        assertTrue(Pattern.compile(expression).matcher(deployment).find(), environment);
      }
    }
  }

  @Test
  void jsonAndKubernetesConnectorsRetainDistinctLoginReferences() throws Exception {
    final String kustomization = source("deploy/k8s/base/kustomization.yaml");
    for (var owner : new String[]{"risk", "account"}) {
      final String environmentPrefix = owner.toUpperCase(Locale.ROOT)
          + "_SERVICE_POSTGRES_";
      final String connectorJson = source(
          "deploy/k8s/base/cdc/" + owner + "-service-outbox-connector.json");
      assertTrue(kustomization.contains(
          "connector.json=cdc/" + owner + "-service-outbox-connector.json"));
      for (var key : new String[]{"USER", "PASSWORD"}) {
        assertTrue(connectorJson.contains("\"database." + key.toLowerCase(Locale.ROOT)
            + "\": \"" + "$" + "{envvarprovider:" + environmentPrefix + key + "}\""));
      }
      assertFalse(connectorJson.contains("$" + "{POSTGRES_USER}"));
      assertFalse(connectorJson.contains("$" + "{POSTGRES_PASSWORD}"));
    }
  }

  @Test
  void riskAndAccountUseOnlyPrecreatedPublicationNamesWithAutocreateDisabled()
      throws Exception {
    final String kustomization = source("deploy/k8s/base/kustomization.yaml");
    for (var owner : new String[]{"risk", "account"}) {
      final String connectorJson = source("deploy/k8s/base/cdc/" + owner
          + "-service-outbox-connector.json");
      assertTrue(kustomization.contains(
          "connector.json=cdc/" + owner + "-service-outbox-connector.json"));
      assertTrue(connectorJson.contains("\"publication.autocreate.mode\": \"disabled\""),
          owner + ": connector must never create its publication");
      assertTrue(connectorJson.contains("\"publication.name\": \"dbz_" + owner
          + "_service_outbox\""), owner + ": original publication identity");
      assertTrue(connectorJson.contains("\"slot.name\": \"" + owner
          + "_service_outbox\""), owner + ": original slot identity");
      assertTrue(connectorJson.contains("\"table.include.list\": \"" + owner
          + "_service.outbox\""), owner + ": exact table boundary");
    }
  }

  private static String source(String relative) throws Exception {
    var root = Path.of(System.getProperty("user.dir")).toAbsolutePath();
    while (root != null && !Files.isRegularFile(root.resolve("AGENTS.md"))) {
      root = root.getParent();
    }
    if (root == null) {
      throw new IllegalStateException("Source checkout not found");
    }
    return Files.readString(root.resolve(relative));
  }
}
