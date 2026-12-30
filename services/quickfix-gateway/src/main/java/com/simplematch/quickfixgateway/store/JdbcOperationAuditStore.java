package com.simplematch.quickfixgateway.store;

import com.simplematch.quickfixgateway.operations.OperationAudit;
import com.simplematch.quickfixgateway.operations.OperationAuditStore;
import java.util.Objects;
import org.springframework.jdbc.core.JdbcTemplate;

/** Thin JDBC adapter that retains Gateway operational command outcomes in its owned schema. */
public final class JdbcOperationAuditStore implements OperationAuditStore {
  private final JdbcTemplate jdbcTemplate;

  /** Creates the Gateway-local audit persistence adapter. */
  public JdbcOperationAuditStore(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate");
  }

  /** Persists one command audit fact without owning the caller's transaction boundary. */
  @Override
  public void append(OperationAudit audit) {
    final OperationAudit requiredAudit = Objects.requireNonNull(audit, "audit");
    jdbcTemplate.update(
        """
        INSERT INTO quickfix_gateway.gateway_operation_audit
            (audit_id, operation, actor, reason, outcome, gate_state, readiness, recorded_at_unix_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        requiredAudit.auditId(),
        requiredAudit.command().operation().name(),
        requiredAudit.command().actor(),
        requiredAudit.command().reason(),
        requiredAudit.decision().outcome().name(),
        requiredAudit.decision().gateState().name(),
        requiredAudit.decision().readiness().name(),
        requiredAudit.recordedAt().toEpochMilli());
  }
}
