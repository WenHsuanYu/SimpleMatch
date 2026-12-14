package com.simplematch.accountservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.ReservationStatus;
import com.simplematch.accountservice.matching.FinalMatchingEventAccountApplicationService;
import com.simplematch.accountservice.matching.FinalMatchingEventAccountCommand;
import com.simplematch.accountservice.matching.FinalMatchingEventAccountOutcome;
import com.simplematch.accountservice.reservation.AccountReservationApplicationService;
import com.simplematch.accountservice.reservation.ExecutionFill;
import com.simplematch.accountservice.reservation.FinalMatchingAccountEffectApplicationService;
import com.simplematch.accountservice.reservation.MatchingAccountEffect;
import com.simplematch.accountservice.reservation.ReleaseReservationOperation;
import com.simplematch.accountservice.reservation.ReservationIdentity;
import com.simplematch.accountservice.reservation.ReservationRequestIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.tools.postgresql.AccountRuntimeGrants;
import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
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
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Exercises Account's production schema and privileges with independent authenticated logins. */
class AccountFreshSchemaAuthorizationTest {
  @Test
  void freshAccountRuntimeCommitsReservationAndOutboxButCannotRewriteUnobservedEvent()
      throws Exception {
    try (var database = new IsolatedAccountDatabase();
        var administrator = database.loginAdministrator();
        var runtime = database.login(Principal.ACCOUNT_RUNTIME)) {
      assertThat(PostgresMigration.install(administrator, database.ownership(),
          database.dataSource(Principal.ACCOUNT_MIGRATOR), runtime,
          PostgresMigration.Owner.ACCOUNT, "classpath:db/migration/account-service",
          AccountRuntimeGrants.current())).isEqualTo(2);
      assertThat(PostgresMigration.install(administrator, database.ownership(),
          database.dataSource(Principal.ACCOUNT_MIGRATOR), runtime,
          PostgresMigration.Owner.ACCOUNT, "classpath:db/migration/account-service",
          AccountRuntimeGrants.current())).isZero();

      final var source = database.dataSource(Principal.ACCOUNT_RUNTIME);
      final var writer = new JdbcTemplate(source);
      final var auditor = new JdbcTemplate(database.dataSource(Principal.ACCOUNT_MIGRATOR));
      final var tx = new TransactionTemplate(new DataSourceTransactionManager(source));
      final UUID account = UUID.randomUUID();
      final UUID command = UUID.randomUUID();
      final UUID order = UUID.randomUUID();
      final Clock clock = Clock.fixed(Instant.parse("2026-12-02T02:00:00Z"), ZoneOffset.UTC);
      final var reader = new JdbcAccountAuthorityReader(writer);
      final var service = new AccountReservationApplicationService(
          reader,
          new JdbcAccountAuthorityLifecycleWriter(writer),
          new JdbcAccountOutboxRepository(writer),
          clock);
      final var operation = new ReserveOperation(
          new ReservationRequestIdentity(
              new ReservationRequestIdentity.RequestId(command),
              new ReservationRequestIdentity.OrderId(order),
              new ReservationRequestIdentity.AccountId(account.toString())),
          new ReservationTerms(
              new ReservationTerms.InstrumentSymbol("2330"),
              new ReservationTerms.VenueMic("XTAI"),
              Side.SIDE_BUY,
              new ReservationTerms.ReservationQuantity(1),
              new ReservationTerms.LimitPrice(new BigDecimal("100"))),
          LocalDate.of(2026, 12, 2));
      tx.executeWithoutResult(ignored -> {
        service.provisionLimit(account.toString(), operation.tradingDay(), new BigDecimal("10000"));
        service.provisionPosition(account.toString(), operation.symbol());
        assertThat(service.reserve(operation).status())
            .isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
      });
      assertThat(tx.execute(ignored -> service.reserve(operation)).reservationId())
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
          "SELECT count(*) FROM account_service.outbox", Integer.class)).isOne();
      final UUID event = auditor.queryForObject(
          "SELECT event_id FROM account_service.outbox", UUID.class);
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
        assertThatThrownBy(() ->
                writer.update("DELETE FROM account_service.outbox WHERE event_id = ?", aborted))
            .rootCause()
            .isInstanceOfSatisfying(
                SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("42501"));
        status.setRollbackOnly();
      });
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox WHERE event_id = ?",
          Integer.class, aborted)).isZero();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox WHERE event_id = ?",
          Integer.class, event)).isOne();

      final var inbox = new JdbcFinalMatchingEventAccountInbox(writer);
      final var handler = new FinalMatchingEventAccountApplicationService(inbox,
          new FinalMatchingAccountEffectApplicationService(reader, service), clock);
      final var terminal = terminal(order, account);
      final byte[] failedIdentity = new byte[32];
      failedIdentity[0] = 1;
      final var failed = new FinalMatchingEventAccountCommand(
          new FinalMatchingEventAccountCommand.EventId(failedIdentity),
          new FinalMatchingEventAccountCommand.PayloadFingerprint(new byte[32]),
          List.of(terminal, terminal(UUID.randomUUID(), account)));
      assertThatThrownBy(() -> tx.execute(ignored -> handler.apply(failed, 0, 0)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("reservation not found");
      assertThat(auditor.queryForObject(
          "SELECT status FROM account_service.account_reservations WHERE order_id = ?",
          String.class, order)).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED.name());
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox", Integer.class)).isOne();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.matching_event_inbox", Integer.class)).isZero();
      assertThat(inbox.loadLastProcessedOffsets()).isEmpty();

      final var delivery = new FinalMatchingEventAccountCommand(
          new FinalMatchingEventAccountCommand.EventId(new byte[32]),
          new FinalMatchingEventAccountCommand.PayloadFingerprint(new byte[32]),
          List.of(terminal));
      final FinalMatchingEventAccountOutcome applied =
          tx.execute(ignored -> handler.apply(delivery, 0, 0));
      assertThat(applied).isEqualTo(FinalMatchingEventAccountOutcome.APPLIED);
      final FinalMatchingEventAccountOutcome replayed =
          tx.execute(ignored -> handler.apply(delivery, 0, 1));
      assertThat(replayed).isEqualTo(FinalMatchingEventAccountOutcome.DUPLICATE);
      assertThat(auditor.queryForObject(
          "SELECT status FROM account_service.account_reservations WHERE order_id = ?",
          String.class, order)).isEqualTo(ReservationStatus.RESERVATION_STATUS_RELEASED.name());
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.outbox", Integer.class)).isEqualTo(2);
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM account_service.matching_event_inbox", Integer.class)).isOne();
      assertThat(inbox.loadLastProcessedOffsets()).containsEntry(0, 1L);
      assertThatThrownBy(() -> inbox.recordProgress(5, 2L, 100L))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("between 0 and 4");
    }
  }

  private static MatchingAccountEffect.Terminal terminal(UUID order, UUID account) {
    return new MatchingAccountEffect.Terminal(
        new ExecutionFill.ExecutionId(UUID.randomUUID().toString()),
        new ReservationIdentity.OrderId(order.toString()), AccountId.parse(account.toString()),
        new ReservationTerms.InstrumentSymbol("2330"),
        new ReleaseReservationOperation.ReleaseReason("IOC_REMAINDER"));
  }

  private static void assertDenied(Connection runtime, String sql, UUID eventId)
      throws SQLException {
    try (var statement = runtime.prepareStatement(sql)) {
      if (eventId != null) {
        statement.setObject(1, eventId);
      }
      assertThatThrownBy(statement::execute)
          .isInstanceOf(SQLException.class)
          .satisfies(failure ->
              assertThat(((SQLException) failure).getSQLState()).isEqualTo("42501"));
    }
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
        postgres.start();
        for (var principal : Principal.values()) {
          passwords.put(principal, ("account-test-" + UUID.randomUUID()).toCharArray());
        }
        try (var administrator = loginAdministrator();
            var query = administrator.createStatement();
            var result = query.executeQuery(
                "SELECT system_identifier::text FROM pg_control_system()")) {
          assertThat(result.next()).isTrue();
          systemIdentifier = result.getString(1);
          PostgresBootstrap.provision(administrator, ownership(),
              principal -> passwords.get(principal).clone());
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
