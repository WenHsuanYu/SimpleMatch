package com.simplematch.riskservice.store;

import com.simplematch.riskservice.admission.AdmissionCommand;
import com.simplematch.riskservice.admission.AdmissionDecision;
import com.simplematch.riskservice.admission.AdmissionFixIdentity;
import com.simplematch.riskservice.admission.AdmissionIdentity;
import com.simplematch.riskservice.admission.AdmissionJournalEntry;
import com.simplematch.riskservice.admission.AdmissionJournalRepository;
import com.simplematch.riskservice.admission.AdmissionOrder;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Thin JDBC adapter for the risk-owned durable admission journal. */
@Repository
public class JdbcAdmissionJournalRepository implements AdmissionJournalRepository {
  private static final RowMapper<AdmissionJournalEntry> MAPPER = AdmissionJournalRowMapper.MAPPER;
  private static final String SELECT =
      """
      SELECT command_id, order_id, account_id, symbol, venue_mic, side, quantity,
        limit_price_units, order_type, tif, trading_day, sender_comp_id, target_comp_id,
        cl_ord_id, routing_snapshot_id, artifact_trading_day,
        artifact_content_sha256, routing_algorithm_version, routing_partition, state,
        reason_code, reason_detail, version, created_at_unix_ms, updated_at_unix_ms
      FROM risk_service.admission_journal
      """;

  private final JdbcClient jdbcClient;

  /** Creates the journal repository over the risk-service data source. */
  public JdbcAdmissionJournalRepository(JdbcTemplate jdbcTemplate) {
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
  }

  @Override
  public Optional<AdmissionJournalEntry> findByCommandId(UUID commandId) {
    return jdbcClient
        .sql(SELECT + " WHERE command_id = :commandId")
        .param("commandId", commandId)
        .query(MAPPER)
        .optional();
  }

  @Override
  public Optional<AdmissionJournalEntry> findByBusinessKey(AdmissionCommand command) {
    return jdbcClient
        .sql(
            SELECT
                + " WHERE sender_comp_id = :senderCompId AND target_comp_id = :targetCompId"
                + " AND trading_day = :tradingDay AND cl_ord_id = :clOrdId")
        .param("senderCompId", command.fixIdentity().senderCompId().value())
        .param("targetCompId", command.fixIdentity().targetCompId().value())
        .param("tradingDay", command.order().tradingDay())
        .param("clOrdId", command.fixIdentity().clOrdId().value())
        .query(MAPPER)
        .optional();
  }

  @Override
  public boolean insert(AdmissionJournalEntry entry) {
    final AdmissionCommand command = entry.command();
    final AdmissionIdentity identity = command.identity();
    final AdmissionOrder order = command.order();
    final AdmissionOrder.Instrument instrument = order.instrument();
    final AdmissionOrder.Characteristics characteristics = order.characteristics();
    final AdmissionFixIdentity fixIdentity = command.fixIdentity();
    final AdmissionDecision decision = entry.lifecycle().decision();
    return jdbcClient
        .sql(
            """
            INSERT INTO risk_service.admission_journal (
              command_id, order_id, account_id, symbol, venue_mic, side, quantity,
              limit_price_units, order_type, tif, trading_day, sender_comp_id,
              target_comp_id, cl_ord_id, routing_snapshot_id,
              artifact_trading_day, artifact_content_sha256, routing_algorithm_version,
              routing_partition,
              state,
              reason_code, reason_detail, version,
              created_at_unix_ms, updated_at_unix_ms)
            VALUES (
              :commandId, :orderId, :accountId, :symbol, :venueMic, :side, :quantity,
              :limitPriceUnits, :orderType, :tif, :tradingDay, :senderCompId,
              :targetCompId, :clOrdId, :routingSnapshotId,
              :artifactTradingDay, :artifactContentSha256, :routingAlgorithmVersion,
              :routingPartition,
              :state,
              :reasonCode, :reasonDetail, :version,
              :createdAtUnixMs, :updatedAtUnixMs)
            ON CONFLICT DO NOTHING
            """)
        .param("commandId", identity.commandId().value())
        .param("orderId", identity.orderId().value())
        .param("accountId", identity.accountId().value())
        .param("symbol", instrument.symbol().value())
        .param("venueMic", instrument.venueMic().value())
        .param("side", characteristics.side().value())
        .param("quantity", characteristics.quantity().value())
        .param("limitPriceUnits", characteristics.limitPrice().value())
        .param("orderType", characteristics.orderType().value())
        .param("tif", characteristics.timeInForce().value())
        .param("tradingDay", order.tradingDay())
        .param("senderCompId", fixIdentity.senderCompId().value())
        .param("targetCompId", fixIdentity.targetCompId().value())
        .param("clOrdId", fixIdentity.clOrdId().value())
        .param("routingSnapshotId", command.routing().snapshotId().value())
        .param(
            "artifactTradingDay",
            entry.route().artifactIdentity() == null
                ? null
                : entry.route().artifactIdentity().tradingDay())
        .param(
            "artifactContentSha256",
            entry.route().artifactIdentity() == null
                ? null
                : entry.route().artifactIdentity().contentSha256())
        .param("routingAlgorithmVersion", entry.route().routingAlgorithmVersion())
        .param("routingPartition", entry.route().routingPartition())
        .param("state", decision.state().name())
        .param("reasonCode", decision.reasonCode())
        .param("reasonDetail", decision.reasonDetail())
        .param("version", entry.lifecycle().version())
        .param("createdAtUnixMs", entry.lifecycle().createdAtUnixMs())
        .param("updatedAtUnixMs", entry.lifecycle().updatedAtUnixMs())
        .update()
        == 1;
  }

  @Override
  public void update(AdmissionJournalEntry entry, long expectedVersion) {
    final AdmissionDecision decision = entry.lifecycle().decision();
    final int updated =
        jdbcClient
            .sql(
                """
                UPDATE risk_service.admission_journal
                SET state = :state,
                    routing_partition = :routingPartition, reason_code = :reasonCode,
                    reason_detail = :reasonDetail, version = :version,
                    updated_at_unix_ms = :updatedAtUnixMs
                WHERE command_id = :commandId AND version = :expectedVersion
                """)
            .param("state", decision.state().name())
            .param("routingPartition", entry.route().routingPartition())
            .param("reasonCode", decision.reasonCode())
            .param("reasonDetail", decision.reasonDetail())
            .param("version", entry.lifecycle().version())
            .param("updatedAtUnixMs", entry.lifecycle().updatedAtUnixMs())
            .param("commandId", entry.command().identity().commandId().value())
            .param("expectedVersion", expectedVersion)
            .update();
    if (updated != 1) {
      throw new OptimisticLockingFailureException("admission journal optimistic version conflict");
    }
  }

  @Override
  public List<AdmissionJournalEntry> findPendingBefore(Instant cutoff, int limit) {
    return jdbcClient
        .sql(
            SELECT
                + " WHERE state = 'PENDING' AND updated_at_unix_ms < :cutoff"
                + " ORDER BY updated_at_unix_ms LIMIT :limit")
        .param("cutoff", cutoff.toEpochMilli())
        .param("limit", limit)
        .query(MAPPER)
        .list();
  }

  @Override
  public boolean hasPendingAdmissions() {
    return Boolean.TRUE.equals(
        jdbcClient
            .sql("SELECT EXISTS (SELECT 1 FROM risk_service.admission_journal WHERE state = 'PENDING')")
            .query(Boolean.class)
            .single());
  }
}
