package com.simplematch.quickfixgateway.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.operations.GatewayOperation;
import com.simplematch.quickfixgateway.operations.OperationAudit;
import com.simplematch.quickfixgateway.operations.OperationOutcome;
import com.simplematch.quickfixgateway.operations.OperationalCommand;
import com.simplematch.quickfixgateway.operations.TradingReadiness;
import java.time.Instant;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class JdbcOperationAuditStoreTest {
  @Test
  void retainsTheOperatorCommandAndResultInTheGatewaySchema() {
    final DriverManagerDataSource dataSource = newDataSource();
    migrate(dataSource);
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    final JdbcOperationAuditStore store = new JdbcOperationAuditStore(jdbcTemplate);
    final UUID auditId = SimpleMatchUuids.uuidV7();

    store.append(new OperationAudit(
        auditId,
        new OperationalCommand(GatewayOperation.OPEN, "operator-1", "pre-open review complete"),
        new OperationAudit.Decision(
            OperationOutcome.ACCEPTED,
            AdmissionGate.State.OPEN,
            TradingReadiness.OPEN_ELIGIBLE),
        Instant.parse("2026-08-11T01:00:00Z")));

    assertThat(
            jdbcTemplate.queryForObject(
                """
                SELECT operation || ':' || actor || ':' || outcome || ':' || gate_state
                FROM quickfix_gateway.gateway_operation_audit
                WHERE audit_id = ?
                """,
                String.class,
                auditId))
        .isEqualTo("OPEN:operator-1:ACCEPTED:OPEN");
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("quickfix-gateway");
  }

  private void migrate(DriverManagerDataSource dataSource) {
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
  }
}
