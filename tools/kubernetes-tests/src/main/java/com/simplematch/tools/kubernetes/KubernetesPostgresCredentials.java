package com.simplematch.tools.kubernetes;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.security.SecureRandom;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;

/** Provisions disposable PostgreSQL access without sharing owner or CDC credentials. */
final class KubernetesPostgresCredentials {
  private static final SecureRandom RANDOM = new SecureRandom();
  private final String administrator;
  private final Map<Principal, String> principals;
  private final String database;

  KubernetesPostgresCredentials(String database) {
    this.database = database;
    administrator = password();
    final var issued = new EnumMap<Principal, String>(Principal.class);
    for (var principal : Principal.values()) {
      issued.put(principal, password());
    }
    principals = Map.copyOf(issued);
  }

  void createSecrets(KubernetesScenarioTarget target) throws Exception {
    target.create(KubernetesDocuments.data("Secret", "simplematch-postgres-secrets",
        Map.of("postgres_user", "simplematch", "postgres_password", administrator)));
    final var bootstrap = new HashMap<String, String>();
    bootstrap.put("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD", administrator);
    principals.forEach((principal, secret) ->
        bootstrap.put("SIMPLEMATCH_PG_" + principal.name() + "_PASSWORD", secret));
    target.create(KubernetesDocuments.data("Secret", "postgres-bootstrap-secrets", bootstrap));
    target.create(KubernetesDocuments.data("Secret", "postgres-publications-secrets",
        Map.of("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD", administrator)));

    final String riskCdc = principals.get(Principal.RISK_CDC);
    final String accountCdc = principals.get(Principal.ACCOUNT_CDC);
    target.create(KubernetesDocuments.data("Secret", "postgres-publication-readiness-secrets",
        Map.of("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD", administrator,
            "RISK_SERVICE_POSTGRES_USER", Principal.RISK_CDC.role(),
            "RISK_SERVICE_POSTGRES_PASSWORD", riskCdc,
            "ACCOUNT_SERVICE_POSTGRES_USER", Principal.ACCOUNT_CDC.role(),
            "ACCOUNT_SERVICE_POSTGRES_PASSWORD", accountCdc)));
    target.create(KubernetesDocuments.data("Secret", "simplematch-kafka-connect-secrets",
        Map.of("risk_service_postgres_user", Principal.RISK_CDC.role(),
            "risk_service_postgres_password", riskCdc,
            "account_service_postgres_user", Principal.ACCOUNT_CDC.role(),
            "account_service_postgres_password", accountCdc)));
    for (var owner : Owner.values()) {
      target.create(KubernetesDocuments.data("Secret",
          owner.serviceId() + "-owner-migration-secrets",
          Map.of("SIMPLEMATCH_OWNER_MIGRATOR_PASSWORD", principal(owner, "_MIGRATOR"),
              "SIMPLEMATCH_OWNER_RUNTIME_PASSWORD", principal(owner, "_RUNTIME"))));
    }
  }

  String runtimeDsn(Owner owner) {
    return "postgres://" + owner.runtimeRole() + ":" + principal(owner, "_RUNTIME")
        + "@postgres:5432/" + database;
  }

  private String principal(Owner owner, String suffix) {
    return principals.get(Principal.valueOf(owner.name() + suffix));
  }

  private static String password() {
    final byte[] random = new byte[24];
    RANDOM.nextBytes(random);
    return HexFormat.of().formatHex(random);
  }
}
