package com.simplematch.accountservice.store;

import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.authority.OrderId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.ReservationStatus;
import com.simplematch.accountservice.kafka.AccountMatchingTestSource;
import com.simplematch.accountservice.matching.MatchingEventCommand;
import com.simplematch.accountservice.matching.MatchingEventOutcome;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.reservation.MatchingEventService;
import com.simplematch.accountservice.reservation.MatchingAccountEffect;
import com.simplematch.accountservice.reservation.ReleaseReservationOperation;
import com.simplematch.accountservice.reservation.ReservationIdentity;
import com.simplematch.accountservice.reservation.ReservationRequestIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.accountservice.authority.OrderSide;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Exercises Account's production schema and privileges with independent authenticated logins. */
class AccountFreshSchemaAuthorizationTest {
  @Test
  void freshAccountRuntimeCommitsReservationAndOutboxButCannotRewriteUnobservedEvent()
      throws Exception {
    try (var database = new IsolatedAccountDatabase();
        var runtime = database.login(Principal.ACCOUNT_RUNTIME)) {
      final var flyway = Flyway.configure()
          .dataSource(database.dataSource(Principal.ACCOUNT_MIGRATOR))
          .schemas("account_service").createSchemas(false)
          .locations("classpath:db/migration/account-service")
          .load();
      flyway.migrate();

      final var source = database.dataSource(Principal.ACCOUNT_RUNTIME);
      final var writer = new JdbcTemplate(source);
      final var auditor = new JdbcTemplate(database.dataSource(Principal.ACCOUNT_MIGRATOR));
      final var tx = new TransactionTemplate(new DataSourceTransactionManager(source));
      final UUID account = UUID.randomUUID();
      final UUID order = UUID.randomUUID();
      final UUID command = order;
      final Clock clock = Clock.fixed(Instant.parse("2026-12-02T02:00:00Z"), ZoneOffset.UTC);
      final var encoder = new ProtobufAccountLifecycleEventEncoder();
      final var reader = new JdbcAccountAuthorityReader(writer);
      final var service = new ReservationService(
          reader,
          new JdbcAccountAuthorityLifecycleWriter(
              writer, new JdbcAccountOutboxRepository(writer), encoder),
          clock,
          new AccountServiceProperties(8, 2, LocalDate.of(2026, 12, 2)));
      final var operation = new ReserveOperation(
          new ReservationRequestIdentity(
              new RequestId(command),
              new OrderId(order),
              new ReservationRequestIdentity.AccountId(account.toString())),
          new ReservationTerms(
              new ReservationTerms.InstrumentSymbol("2330"),
              new ReservationTerms.VenueMic("XTAI"),
              OrderSide.BUY,
              new ReservationTerms.ReservationQuantity(1),
              new ReservationTerms.LimitPrice(new BigDecimal("100"))),
          LocalDate.of(2026, 12, 2));
      tx.executeWithoutResult(ignored -> {
        service.provisionLimit(account.toString(), operation.tradingDay(), new BigDecimal("10000"));
        service.provisionPosition(account.toString(), operation.symbol());
        assertThat(service.reserve(operation).status())
            .isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
      });
      assertThat(tx.execute(ignored -> service.reserve(operation)).requestId())
          .isEqualTo(order.toString());
      assertThat(writer.queryForObject("SELECT current_user", String.class))
          .isEqualTo(Principal.ACCOUNT_RUNTIME.role());
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.account_reservations WHERE request_id = ?",
          Integer.class, command)).isOne();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.reservation_request_locks WHERE request_id = ?",
          Integer.class, command)).isOne();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox", Integer.class)).isEqualTo(3);
      final UUID event = auditor.queryForObject(
          "SELECT event_id FROM account_service.outbox "
              + "WHERE aggregate_type = 'account_reservation'", UUID.class);
      assertThat(auditor.queryForObject(
          "SELECT octet_length(payload) FROM account_service.outbox WHERE event_id = ?",
          Integer.class, event)).isPositive();

      assertDenied(runtime, "UPDATE account_service.outbox SET payload = decode('ff','hex') "
          + "WHERE event_id = ?", event);
      assertDenied(runtime, "DELETE FROM account_service.outbox WHERE event_id = ?", event);
      assertDenied(runtime, "TRUNCATE account_service.outbox", null);
      assertDenied(runtime, "ALTER TABLE account_service.outbox ADD COLUMN unauthorized int", null);
      assertDenied(runtime, "SET ROLE account_service_migrator", null);

      final UUID aborted = UUID.randomUUID();
      tx.executeWithoutResult(status -> {
        assertThat(
                writer.update(
                    """
                    INSERT INTO account_service.outbox (
                      event_id, topic, message_key, kafka_partition_id, payload, payload_type,
                      headers_json, aggregate_type, aggregate_id, created_at_unix_ms, created_at
                    ) VALUES (?, 'account.lifecycle', 'aborted', 0, decode('01','hex'), 'event', '{}',
                      'reservation', 'aborted', 1, TIMESTAMP '1970-01-01 00:00:00.001')
                    """,
                    aborted))
            .isOne();
        status.setRollbackOnly();
      });
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox WHERE event_id = ?",
          Integer.class, aborted)).isZero();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox WHERE event_id = ?",
          Integer.class, event)).isOne();

      final var inbox = new JdbcMatchingEventInbox(
          writer, tx, MatchingTopologyProfile.FIVE_PARTITIONS);
      final var handler = new MatchingEventService(inbox,
          reader, service, clock);
      try (var matching = new AccountMatchingTestSource(inbox::pinAndLoadPartitions)) {
        final UUID missingOrder = UUID.randomUUID();
        final byte[] identity = new byte[20];
        identity[0] = 1;
        final var delivery = new MatchingEventCommand(
            new MatchingEventCommand.EventId(identity),
            new MatchingEventCommand.PayloadFingerprint(new byte[32]),
            List.of(terminal(order, account), terminal(missingOrder, account)));
        final var first = matching.cursor().positionFor(matching.consumer(),
            matching.read(identity, delivery.payloadFingerprint().bytes()));
        assertThatThrownBy(() -> tx.execute(ignored -> handler.applyVerified(delivery, first)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("reservation not found");
        assertThat(auditor.queryForObject(
            "SELECT status FROM account_service.account_reservations WHERE order_id = ?",
            String.class, order)).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED.name());
        assertThat(auditor.queryForObject(
            "SELECT count(*) FROM account_service.outbox", Integer.class)).isEqualTo(3);
        assertThat(auditor.queryForObject(
            "SELECT count(*) FROM account_service.matching_event_inbox", Integer.class)).isZero();
        assertThat(inbox.loadLastProcessedOffsets()).isEmpty();

        tx.executeWithoutResult(ignored -> service.reserve(new ReserveOperation(
            new ReservationRequestIdentity(
                new RequestId(missingOrder),
                new OrderId(missingOrder),
                operation.identity().accountId()),
            operation.terms(), operation.tradingDay())));
        final MatchingEventOutcome applied =
            tx.execute(ignored -> handler.applyVerified(delivery, first));
        assertThat(applied).isEqualTo(MatchingEventOutcome.APPLIED);
        matching.cursor().acknowledged(first);
        final var replay = matching.cursor().positionFor(matching.consumer(),
            matching.read(identity, delivery.payloadFingerprint().bytes()));
        final MatchingEventOutcome replayed =
            tx.execute(ignored -> handler.applyVerified(delivery, replay));
        assertThat(replayed).isEqualTo(MatchingEventOutcome.DUPLICATE);
        matching.cursor().acknowledged(replay);
        assertThat(auditor.queryForObject(
            "SELECT status FROM account_service.account_reservations WHERE order_id = ?",
            String.class, order)).isEqualTo(ReservationStatus.RESERVATION_STATUS_RELEASED.name());
        assertThat(auditor.queryForObject(
            "SELECT count(*) FROM account_service.outbox", Integer.class)).isEqualTo(9);
        assertThat(auditor.queryForObject(
            "SELECT count(*) FROM account_service.matching_event_inbox", Integer.class)).isOne();
        assertThat(inbox.loadLastProcessedOffsets()).containsEntry(0, replay.offset());
        assertThatThrownBy(() -> inbox.pinAndLoadPartitions(first.topicId(), Set.of(5)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Unexpected Account Kafka partition");
      }
    }
  }

  private static MatchingAccountEffect.Terminal terminal(UUID order, UUID account) {
    return new MatchingAccountEffect.Terminal(
        new OrderId(order.toString()), AccountId.parse(account.toString()),
        new ReservationTerms.InstrumentSymbol("2330"),
        new ReleaseReservationOperation.ReleaseReason("IOC_REMAINDER"));
  }

  private static void assertDenied(Connection runtime, String sql, UUID eventId) {
    final var ds = new SingleConnectionDataSource(runtime, true);
    assertThatThrownBy(() -> {
      if (eventId != null) {
        JdbcClient.create(ds).sql(sql).param(eventId).update();
      } else {
        new JdbcTemplate(ds).execute(sql);
      }
    })
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .satisfies(failure ->
            assertThat(((SQLException) failure).getSQLState()).isEqualTo("42501"));
  }

  private static final class IsolatedAccountDatabase implements AutoCloseable {
    private final UUID runId = UUID.randomUUID();
    private final String name = "simplematch_run_" + runId.toString().replace("-", "");
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(name)
        .withCommand("postgres", "-c", "cluster_name=" + name, "-c", "wal_level=logical")
        .withLabel("simplematch.issue", "278")
        .withLabel("simplematch.run", runId.toString())
        .withStartupTimeout(Duration.ofSeconds(90));
    private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
    private String systemIdentifier;

    private IsolatedAccountDatabase() throws Exception {
      try {
        for (var principal : Principal.values()) {
          passwords.put(principal, ("account-test-" + UUID.randomUUID()).toCharArray());
        }
        NativePostgresFixture.prepare(postgres, passwords);
        postgres.start();
        try (var administrator = loginAdministrator()) {
          systemIdentifier =
              JdbcClient.create(new SingleConnectionDataSource(administrator, true))
                  .sql("SELECT system_identifier::text FROM pg_control_system()")
                  .query(String.class)
                  .single();
          NativePostgresFixture.run(postgres, ownership(), "bootstrap.sql");
        }
      } catch (Exception | Error failure) {
        try {
          close();
        } catch (RuntimeException cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw failure;
      }
    }

    private RunOwnership ownership() {
      return new RunOwnership(runId, name, systemIdentifier);
    }

    private Connection loginAdministrator() throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          postgres.getUsername(), postgres.getPassword());
    }

    private Connection login(Principal principal) throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          principal.role(), new String(passwords.get(principal)));
    }

    private DriverManagerDataSource dataSource(Principal principal) {
      final var source = new DriverManagerDataSource(postgres.getJdbcUrl(),
          principal.role(), new String(passwords.get(principal)));
      source.setSchema(principal.schema());
      return source;
    }

    @Override
    public void close() {
      try {
        postgres.close();
      } finally {
        passwords.values().forEach(password -> Arrays.fill(password, '\0'));
      }
    }
  }
}
