package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class QueryFlywayMigrationTest {
  private static final UUID ORDER_ID = UUID.fromString("0198a001-0000-7000-8000-000000000002");
  private static final UUID ACCOUNT_ID = UUID.fromString("0198a001-0000-7000-8000-000000000003");
  private JdbcTemplate jdbc;

  @BeforeEach
  void migrate() {
    final DriverManagerDataSource dataSource = ProjectionTestDatabase.openIsolated();
    jdbc = new JdbcTemplate(dataSource);
  }

  @ParameterizedTest
  @ValueSource(strings = {"side = 'UNKNOWN'",
      "venue_mic = 'XXXX'", "symbol = 'bad-symbol'", "symbol = 'ABCDEFGHIJKLM'",
      "source_partition_id = -1"})
  void rejectsInvalidOrderFacts(String update) {
    insertOrder();
    assertThatThrownBy(() -> jdbc.update("UPDATE query_service.order_read_model SET " + update))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"side = 'UNKNOWN'", "venue_mic = 'XXXX'", "symbol = ''",
      "source_partition_id = -1", "source_offset_value = -1",
      "cumulative_quantity_shares = 9"})
  void rejectsInvalidExecutionFacts(String update) {
    insertExecution();
    assertThatThrownBy(() -> jdbc.update("UPDATE query_service.execution_read_model SET " + update))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @Test
  void rejectsUnknownAccountLifecycleState() {
    insertAccount();
    assertThatThrownBy(() -> jdbc.update("UPDATE query_service.account_summary_read_model SET "
        + "lifecycle_state = 'UNKNOWN'")).isInstanceOf(DataIntegrityViolationException.class);
  }

  @Test
  void restrictsRecoveryStatesWithoutRejectingValidGapState() {
    jdbc.update("INSERT INTO query_service.projection_checkpoint (source_topic, partition_id, "
        + "last_processed_offset, recovery_state, updated_at_unix_ms) VALUES "
        + "('matching.events', 0, 1, 'READY', 1)");
    jdbc.update("UPDATE query_service.projection_checkpoint SET recovery_state = 'GAP_DETECTED'");
    assertThatThrownBy(() -> jdbc.update("UPDATE query_service.projection_checkpoint "
        + "SET recovery_state = 'UNKNOWN'"))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @Test
  void rejectsPinnedMatchingProgressWithoutCanonicalTopicPartitionAndEventIdentity() {
    final String insert = "INSERT INTO query_service.projection_checkpoint "
        + "(source_topic, partition_id, last_processed_offset, recovery_state, "
        + "updated_at_unix_ms, source_topic_id) VALUES (?, ?, ?, 'READY', 0, 'topic-id')";
    assertThatThrownBy(() -> jdbc.update(insert, "other.events", 0, -1))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update(insert, "matching.events", 15, -1))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update(insert, "matching.events", 0, 0))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThat(jdbc.update(insert, "matching.events", 0, -1)).isOne();
    assertThat(jdbc.update(insert, "matching.events", 14, -1)).isOne();
  }

  @Test
  void acceptsBothInboxIdentityFormsAndRequiresFullSha256() {
    insertInbox(ORDER_ID.toString(), 0);
    insertInbox("ab".repeat(32), 1);
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM query_service.projection_inbox",
        Integer.class)).isEqualTo(2);
    assertThatThrownBy(() -> jdbc.update("UPDATE query_service.projection_inbox "
        + "SET payload_sha256 = ?", new byte[31]))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update("UPDATE query_service.projection_inbox "
        + "SET payload_sha256 = ?", new byte[33]))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  private void insertOrder() {
    jdbc.update("INSERT INTO query_service.order_read_model VALUES "
        + "(?, ?, 'XTAI', '2330', 'SIDE_BUY', 'RESTING', 10, 'event', 0, 0, 1,"
        + " DATE '2026-08-11')",
        ORDER_ID, ACCOUNT_ID);
  }

  private void insertExecution() {
    jdbc.update("INSERT INTO query_service.execution_read_model VALUES "
        + "(?, ?, ?, 'XTAI', '2330', 'SIDE_BUY', 10, 100, 10, 0, 100, 'event', 0, 0, 1,"
        + " DATE '2026-08-11')",
        new byte[20], ORDER_ID, ACCOUNT_ID);
  }

  private void insertAccount() {
    jdbc.update("INSERT INTO query_service.account_summary_read_model VALUES "
        + "(?, 'ACCOUNT_LIFECYCLE_STATE_RESERVED', 100, 10, '', '', 'event', 1)", ACCOUNT_ID);
  }

  private void insertInbox(String eventId, long offset) {
    jdbc.update("INSERT INTO query_service.projection_inbox VALUES "
        + "(?, 'events', ?, 0, ?, 1)", eventId, new byte[32], offset);
  }
}
