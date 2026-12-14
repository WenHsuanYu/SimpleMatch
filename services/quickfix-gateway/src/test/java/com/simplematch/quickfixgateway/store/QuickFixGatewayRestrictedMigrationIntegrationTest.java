package com.simplematch.quickfixgateway.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.simplematch.quickfixgateway.fix.CredentialRedactingFixLogFactory;
import com.simplematch.quickfixgateway.support.QuickFixGatewayTestDatabase;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;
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

      assertEquals(2, fixture.install());
      assertEquals(0, fixture.install());

      try (var migrator = fixture.login(Principal.QUICKFIX_MIGRATOR)) {
        assertThat(scalar(migrator,
            "SELECT COUNT(*) FROM quickfix_gateway.flyway_schema_history "
                + "WHERE version IN ('1', '2') AND success"))
            .isEqualTo("2");
        assertThat(scalar(migrator,
            "SELECT COUNT(*) FROM information_schema.tables "
                + "WHERE table_schema='quickfix_gateway' AND table_type='BASE TABLE'"))
            .isEqualTo("10");
      }

      assertThat(scalar(runtime, "SELECT current_user"))
          .isEqualTo(Principal.QUICKFIX_RUNTIME.role());
      assertCurrentBusinessDml(runtime);
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE TABLE account_service.private_fixture (id INTEGER PRIMARY KEY)");
      }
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
      assertDenied(runtime, "UPDATE quickfix_gateway.event_log SET text='changed'");
      assertDenied(runtime, "DELETE FROM quickfix_gateway.messages_log");
      assertDenied(runtime, "UPDATE quickfix_gateway.gateway_operation_audit SET reason='changed'");
    }
  }

  @Test
  void runtimeReopensAndPersistsMessageInterruptedBeforeSequenceAdvance() throws Exception {
    try (var fixture = new QuickFixGatewayTestDatabase()) {
      assertEquals(2, fixture.install());
      final var session = new SessionID("FIX.4.4", "SIMPLEMATCH", "SUB", "LOC",
          "CLIENT", "TARGET-SUB", "TARGET-LOC", "PRIMARY");
      final var otherSession = new SessionID("FIX.4.4", "SIMPLEMATCH", "SUB", "LOC",
          "CLIENT", "TARGET-SUB", "TARGET-LOC", "SECONDARY");
      final var settings = new SessionSettings();
      settings.setString(session, "PersistMessages", "Y");
      settings.setString(otherSession, "PersistMessages", "Y");
      final var factory = new JdbcStoreFactory(settings);
      factory.setDataSource(fixture.source(Principal.QUICKFIX_RUNTIME));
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
      logFactory.setDataSource(fixture.source(Principal.QUICKFIX_RUNTIME));
      final var log = new CredentialRedactingFixLogFactory(logFactory).create(session);
      log.onEvent("session-recovered");
      log.onOutgoing(message);
      log.onIncoming("8=FIX.4.4\u000135=0\u0001");
      try (var migrator = fixture.login(Principal.QUICKFIX_MIGRATOR)) {
        // The Runtime log permissions are insert-only: inspect durable facts independently.
        final String identity = "trim(beginstring)='FIX.4.4' AND sendercompid='SIMPLEMATCH' "
            + "AND sendersubid='SUB' AND senderlocid='LOC' AND targetcompid='CLIENT' "
            + "AND targetsubid='TARGET-SUB' AND targetlocid='TARGET-LOC' "
            + "AND session_qualifier='PRIMARY'";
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

  private static void assertCurrentBusinessDml(Connection runtime) throws SQLException {
    try (var sql = runtime.createStatement()) {
      assertEquals(
          1,
          sql.executeUpdate(
              """
              INSERT INTO quickfix_gateway.matching_event_inbox
                (consumer_name, event_id, payload_sha256, raw_payload, received_at_unix_ms)
              VALUES ('quickfix-final-matching-events', decode(repeat('01',32),'hex'),
                decode(repeat('02',32),'hex'), decode('03','hex'), 10)
              """));
      assertThat(scalar(runtime, "SELECT COUNT(*) FROM quickfix_gateway.matching_event_inbox"))
          .isEqualTo("1");
      assertEquals(
          1,
          sql.executeUpdate(
              """
              INSERT INTO quickfix_gateway.fix_delivery_intents (
                delivery_id, event_id, recipient_order_id, delivery_index, source_partition,
                source_offset, session_id, order_id, client_order_id, symbol, side, order_quantity,
                exec_id, exec_type, ord_status, last_quantity, last_price_units, cumulative_quantity,
                leaves_quantity, average_price_units, text, status, created_at_unix_ms
              ) VALUES (decode(repeat('04',32),'hex'), decode(repeat('01',32),'hex'),
                gen_random_uuid(), 0, 0, 1, 'FIX.4.4:SIMPLEMATCH->CLIENT', 'O-C1', 'C1',
                '2330', 1, 100, 'E1', '0', '0', 0, 0, 0, 100, 0, '', 'PENDING', 10)
              """));
      assertEquals(1, sql.executeUpdate(
          "UPDATE quickfix_gateway.fix_delivery_intents "
              + "SET status='SENT', sent_at_unix_ms=11 WHERE status='PENDING'"));
      assertEquals(
          1,
          sql.executeUpdate(
              """
              INSERT INTO quickfix_gateway.matching_consumer_progress
                (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms)
              VALUES ('quickfix-final-matching-events', 0, 1, 11)
              """));
      assertEquals(1, sql.executeUpdate(
          "UPDATE quickfix_gateway.matching_consumer_progress "
              + "SET last_processed_offset=2 WHERE partition_id=0"));
      assertEquals(
          1,
          sql.executeUpdate(
              """
              INSERT INTO quickfix_gateway.matching_consumer_quarantines
                (consumer_name, topic, partition_id, offset_value, payload_sha256, reason,
                  status, quarantined_at_unix_ms)
              VALUES ('quickfix', 'matching.events', 0, 2, decode(repeat('02',32),'hex'),
                'invalid event', 'QUARANTINED', 11)
              """));
      assertEquals(
          1,
          sql.executeUpdate(
              """
              UPDATE quickfix_gateway.matching_consumer_quarantines
              SET status='RECOVERED', recovered_at_unix_ms=12
              WHERE partition_id=0 AND offset_value=2
              """));
      assertEquals(
          1,
          sql.executeUpdate(
              """
              INSERT INTO quickfix_gateway.gateway_operation_audit
                (audit_id, operation, actor, reason, outcome, gate_state, readiness,
                  recorded_at_unix_ms)
              VALUES (gen_random_uuid(), 'OPEN', 'operator', 'ready',
                'ACCEPTED', 'OPEN', 'OPEN_ELIGIBLE', 12)
              """));
    }
  }

  private static String scalar(Connection connection, String query) throws SQLException {
    try (var sql = connection.createStatement(); var rows = sql.executeQuery(query)) {
      assertThat(rows.next()).isTrue();
      return rows.getString(1);
    }
  }

  private static boolean booleanScalar(Connection connection, String query) throws SQLException {
    try (var sql = connection.createStatement(); var rows = sql.executeQuery(query)) {
      assertThat(rows.next()).isTrue();
      return rows.getBoolean(1);
    }
  }

  private static void assertDenied(Connection runtime, String query) throws SQLException {
    try (var sql = runtime.createStatement()) {
      assertThat(assertThrows(SQLException.class, () -> sql.execute(query)).getSQLState())
          .isEqualTo("42501");
    }
  }

}
