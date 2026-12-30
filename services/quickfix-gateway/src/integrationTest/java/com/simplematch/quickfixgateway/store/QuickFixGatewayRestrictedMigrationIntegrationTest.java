package com.simplematch.quickfixgateway.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.simplematch.quickfixgateway.QuickFixGatewayApplication;
import com.simplematch.quickfixgateway.fix.CredentialRedactingFixLogFactory;
import com.simplematch.quickfixgateway.support.QuickFixGatewayTestDatabase;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import quickfix.JdbcLogFactory;
import quickfix.JdbcStoreFactory;
import quickfix.SessionID;
import quickfix.SessionSettings;

/** Verifies the current QuickFIX schema through the restricted PostgreSQL installer. */
class QuickFixGatewayRestrictedMigrationIntegrationTest {
  @Test
  void freshSchemaInstallsWithoutDatabaseCreateAndRuntimeCannotEscalate() throws Exception {
    try (var fixture = new QuickFixGatewayTestDatabase();
        var admin = fixture.administrator();
        var runtime = fixture.login(Principal.QUICKFIX_RUNTIME)) {
      try (var migrator = fixture.login(Principal.QUICKFIX_MIGRATOR)) {
        assertThat(scalar(migrator, "SELECT current_user"))
            .isEqualTo(Principal.QUICKFIX_MIGRATOR.role());
        assertThat(booleanScalar(migrator,
            "SELECT has_database_privilege(current_database(), 'CREATE')"))
            .isFalse();
      }

      fixture.install();

      assertThat(scalar(runtime, "SELECT current_user"))
          .isEqualTo(Principal.QUICKFIX_RUNTIME.role());
      assertCurrentBusinessDml(runtime);
      new JdbcTemplate(new SingleConnectionDataSource(admin, true))
          .execute("CREATE TABLE account_service.private_fixture (id INTEGER PRIMARY KEY)");
      assertDenied(runtime, "CREATE TABLE quickfix_gateway.unauthorized (id integer)");
      assertDenied(runtime, "CREATE TABLE public.unauthorized (id integer)");
      assertDenied(runtime, "SET ROLE quickfix_gateway_migrator");
      assertDenied(runtime, "SELECT * FROM quickfix_gateway.flyway_schema_history");
      assertDenied(runtime, "SELECT * FROM account_service.private_fixture");
      assertDenied(runtime, "INSERT INTO account_service.private_fixture VALUES (1)");
      assertDenied(runtime, "ALTER TABLE quickfix_gateway.messages ADD COLUMN illegal integer");
      assertDenied(runtime, "TRUNCATE quickfix_gateway.matching_event_inbox");
      assertDenied(runtime, "UPDATE quickfix_gateway.matching_event_inbox "
          + "SET received_at_unix_ms = 20");
      assertDenied(runtime, "DELETE FROM quickfix_gateway.fix_delivery_intents");
      assertDenied(runtime, "DELETE FROM quickfix_gateway.fix_command_intents");
      assertDenied(runtime, "DELETE FROM quickfix_gateway.fix_protocol_session_day");
      assertDenied(runtime, "TRUNCATE quickfix_gateway.fix_protocol_session_day");
      assertDenied(runtime,
          "UPDATE quickfix_gateway.fix_command_intents SET account_id=gen_random_uuid()");
      assertDenied(runtime, "UPDATE quickfix_gateway.event_log SET text='changed'");
      assertDenied(runtime, "DELETE FROM quickfix_gateway.messages_log");
      assertDenied(runtime, "UPDATE quickfix_gateway.gateway_operation_audit SET reason='changed'");
    }
  }

  @Test
  void runtimeReopensAndPersistsMessageInterruptedBeforeSequenceAdvance()
      throws Exception {
    try (var fixture = new QuickFixGatewayTestDatabase();
        var context = runtimeContext(fixture)) {
      final DataSource dataSource = context.getBean(DataSource.class);
      try (var connection = dataSource.getConnection()) {
        assertThat(scalar(connection, "SELECT current_user"))
            .isEqualTo(Principal.QUICKFIX_RUNTIME.role());
      }
      final var session = new SessionID("FIX.4.4", "XTAI", "T123401");
      final var otherSession = new SessionID("FIX.4.4", "XTAI", "T123402");
      final var settings = new SessionSettings();
      settings.setString(session, "PersistMessages", "Y");
      settings.setString(otherSession, "PersistMessages", "Y");
      final var factory = new JdbcStoreFactory(settings);
      factory.setDataSource(dataSource);
      final String message = "8=FIX.4.4\u000135=8\u000134=1\u000117=E-1\u0001";

      final var original = factory.create(session);
      assertThat(original.getNextSenderMsgSeqNum()).isEqualTo(1);
      assertThat(original.set(1, message)).isTrue();
      // QuickFIX/J persists the message before incrementing the sender sequence.
      final var reopened = factory.create(session);
      assertThat(reopened.getNextSenderMsgSeqNum()).isEqualTo(1);
      assertThat(reopened.set(1, message)).isTrue();
      reopened.incrNextSenderMsgSeqNum();
      reopened.setNextTargetMsgSeqNum(4);
      final var recovered = factory.create(session);
      assertThat(recovered.getNextSenderMsgSeqNum()).isEqualTo(2);
      assertThat(recovered.getNextTargetMsgSeqNum()).isEqualTo(4);
      final var messages = new ArrayList<String>();
      recovered.get(1, 1, messages);
      assertThat(messages).containsExactly(message);

      final var other = factory.create(otherSession);
      assertThat(other.getNextSenderMsgSeqNum()).isEqualTo(1);
      assertThat(other.set(1, "other-session-message")).isTrue();
      other.incrNextSenderMsgSeqNum();
      final var logFactory = new JdbcLogFactory(settings);
      logFactory.setDataSource(dataSource);
      final var log = new CredentialRedactingFixLogFactory(logFactory).create(session);
      log.onEvent("session-recovered");
      log.onOutgoing(message);
      log.onIncoming("8=FIX.4.4\u000135=0\u0001");
      try (var migrator = fixture.login(Principal.QUICKFIX_MIGRATOR)) {
        // The Runtime log permissions are insert-only: inspect durable facts independently.
        final String identity = "trim(beginstring)='FIX.4.4' AND sendercompid='XTAI' "
            + "AND targetcompid='T123401'";
        assertThat(scalar(migrator, "SELECT COUNT(*) FROM quickfix_gateway.sessions WHERE "
            + identity + " AND incoming_seqnum=4 AND outgoing_seqnum=2")).isEqualTo("1");
        assertThat(scalar(migrator, "SELECT COUNT(*) FROM quickfix_gateway.messages WHERE "
            + identity + " AND msgseqnum=1")).isEqualTo("1");
        assertThat(scalar(migrator, "SELECT text FROM quickfix_gateway.event_log WHERE "
            + identity + " AND id>0")).isEqualTo("session-recovered");
        assertThat(scalar(migrator, "SELECT COUNT(*) FROM quickfix_gateway.messages_log WHERE "
            + identity + " AND id>0")).isEqualTo("2");
      }

      recovered.reset();
      final var reset = factory.create(session);
      assertThat(reset.getNextSenderMsgSeqNum()).isEqualTo(1);
      assertThat(reset.getNextTargetMsgSeqNum()).isEqualTo(1);
      messages.clear();
      reset.get(1, 1, messages);
      assertThat(messages).isEmpty();
      final var independent = factory.create(otherSession);
      assertThat(independent.getNextSenderMsgSeqNum()).isEqualTo(2);
      independent.get(1, 1, messages);
      assertThat(messages).containsExactly("other-session-message");
    }
  }

  private static ConfigurableApplicationContext runtimeContext(
      QuickFixGatewayTestDatabase fixture) throws SQLException {
    fixture.install();
    final var source = fixture.source(Principal.QUICKFIX_RUNTIME);
    return new SpringApplicationBuilder(QuickFixGatewayApplication.class)
        .profiles("test")
        .web(WebApplicationType.NONE)
        .initializers(context -> TestPropertyValues.of(Map.of(
            "spring.datasource.url", source.getUrl(),
            "spring.datasource.username", source.getUsername(),
            "spring.datasource.password", source.getPassword(),
            "simplematch.quickfix-gateway.acceptor-enabled", "false",
            "simplematch.quickfix-gateway.data-plane-enabled", "true",
            "simplematch.quickfix-gateway.replay-enabled", "false",
            "simplematch.quickfix-gateway.operations.monitor.enabled", "false",
            "simplematch.quickfix-gateway.final-matching-events.enabled", "false",
            "spring.flyway.enabled", "false")).applyTo(context))
        .run();
  }

  private static void assertCurrentBusinessDml(Connection runtime) {
    final var db = JdbcClient.create(new SingleConnectionDataSource(runtime, true));
    assertEquals(
        1,
        db.sql(
            """
            INSERT INTO quickfix_gateway.matching_event_inbox
              (consumer_name, event_id, payload_sha256, raw_payload, received_at_unix_ms)
            VALUES ('quickfix-final-matching-events', decode(repeat('01',20),'hex'),
              decode(repeat('02',32),'hex'), decode('03','hex'), 10)
            """).update());
    assertThat(scalar(runtime, "SELECT COUNT(*) FROM quickfix_gateway.matching_event_inbox"))
        .isEqualTo("1");
    assertEquals(
        1,
        db.sql(
            """
            INSERT INTO quickfix_gateway.fix_delivery_intents (
              event_id, recipient_order_id, delivery_index, source_partition,
              source_offset, session_id, order_id, client_order_id, symbol, side, order_quantity,
              exec_id, exec_type, ord_status, last_quantity, last_price_units, cumulative_quantity,
              leaves_quantity, average_price_units, text, status, created_at_unix_ms
            ) VALUES (decode(repeat('01',20),'hex'),
              gen_random_uuid(), 0, 0, 1, 'FIX.4.4:SIMPLEMATCH->CLIENT', 'O-C1', 'C1',
              '2330', 1, 100, 'E1', '0', '0', 0, 0, 0, 100, 0, '', 'PENDING', 10)
            """).update());
    assertEquals(1, db.sql(
        "UPDATE quickfix_gateway.fix_delivery_intents "
            + "SET status='SENT', sent_at_unix_ms=11 WHERE status='PENDING'").update());
    assertEquals(
        1,
        db.sql(
            """
            INSERT INTO quickfix_gateway.matching_consumer_progress
              (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,
               source_topic_id, last_event_id)
            VALUES ('quickfix-final-matching-events', 0, 1, 11,
              'fixture-topic', decode(repeat('01',20),'hex'))
            """).update());
    assertEquals(1, db.sql(
        "UPDATE quickfix_gateway.matching_consumer_progress "
            + "SET last_processed_offset=2 WHERE partition_id=0").update());
    assertEquals(
        1,
        db.sql(
            """
            INSERT INTO quickfix_gateway.matching_consumer_quarantines
              (consumer_name, topic, partition_id, offset_value, payload_sha256, reason,
                status, quarantined_at_unix_ms)
            VALUES ('quickfix', 'matching.events', 0, 2, decode(repeat('02',32),'hex'),
              'invalid event', 'QUARANTINED', 11)
            """).update());
    assertEquals(
        1,
        db.sql(
            """
            UPDATE quickfix_gateway.matching_consumer_quarantines
            SET status='RECOVERED', recovered_at_unix_ms=12
            WHERE partition_id=0 AND offset_value=2
            """).update());
    assertEquals(
        1,
        db.sql(
            """
            INSERT INTO quickfix_gateway.gateway_operation_audit
              (audit_id, operation, actor, reason, outcome, gate_state, readiness,
                recorded_at_unix_ms)
            VALUES (gen_random_uuid(), 'OPEN', 'operator', 'ready',
              'ACCEPTED', 'OPEN', 'OPEN_ELIGIBLE', 12)
            """).update());
    assertEquals(
        1,
        db.sql(
            """
            INSERT INTO quickfix_gateway.fix_protocol_session_day
              (singleton, trading_day, initialized_at_unix_ms)
            VALUES (TRUE, DATE '2026-08-17', 12)
            """).update());
    assertEquals(
        1,
        db.sql(
            """
            UPDATE quickfix_gateway.fix_protocol_session_day
            SET trading_day = DATE '2026-08-18', initialized_at_unix_ms = 24
            WHERE singleton
            """).update());
  }

  private static String scalar(Connection connection, String query) {
    return JdbcClient.create(new SingleConnectionDataSource(connection, true))
        .sql(query)
        .query(String.class)
        .single();
  }

  private static boolean booleanScalar(Connection connection, String query) {
    return JdbcClient.create(new SingleConnectionDataSource(connection, true))
        .sql(query)
        .query(Boolean.class)
        .single();
  }

  private static void assertDenied(Connection runtime, String query) {
    assertThatThrownBy(
            () -> new JdbcTemplate(new SingleConnectionDataSource(runtime, true)).execute(query))
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }

}
