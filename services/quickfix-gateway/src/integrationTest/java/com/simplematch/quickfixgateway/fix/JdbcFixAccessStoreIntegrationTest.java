package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.quickfixgateway.config.GatewayOperationsProperties;
import com.simplematch.quickfixgateway.operations.HttpFixAccessAdminController;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.web.server.ResponseStatusException;
import quickfix.IncorrectTagValue;
import quickfix.RejectLogon;
import quickfix.SessionID;
import quickfix.field.Account;
import quickfix.field.ClOrdID;
import quickfix.field.HandlInst;
import quickfix.field.OrdType;
import quickfix.field.Password;
import quickfix.field.SenderSubID;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.TransactTime;
import quickfix.field.Username;
import quickfix.fix44.Logon;
import quickfix.fix44.NewOrderSingle;

/** Verifies DB-backed FIX Client/counterparty storage, Argon2id hashing, and atomic reload. */
class JdbcFixAccessStoreIntegrationTest {
  private static final String ACCOUNT_1 = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String ACCOUNT_2 = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";
  private static final SessionID SESSION = new SessionID("FIX.4.4:XTAI->T123401");
  private static final String CONTROL_TOKEN = "control-secret";

  private JdbcTemplate jdbcTemplate;
  private JdbcFixAccessStore store;
  private FixSessionAccess access;
  private HttpFixAccessAdminController admin;

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("quickfix-gateway");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    store = new JdbcFixAccessStore(JdbcClient.create(dataSource));
    access = new FixSessionAccess(List.of(), List.of(), mock(DurableIntentStore.class));
    final var opsProps =
        new GatewayOperationsProperties(
            new GatewayOperationsProperties.Admission(
                1,
                java.time.Duration.ofSeconds(30),
                java.time.Duration.ofSeconds(5),
                java.time.Duration.ofSeconds(15)),
            new GatewayOperationsProperties.Monitor(false, 1000L),
            new GatewayOperationsProperties.Http(true, "read-secret", CONTROL_TOKEN));
    admin =
        new HttpFixAccessAdminController(
            store, access, Clock.fixed(Instant.ofEpochMilli(1000L), ZoneOffset.UTC), opsProps);
  }

  @Test
  void provisionsArgon2idCredentialsLoadsSnapshotAndRevokesActiveSessionOnReload() throws Exception {
    admin.upsertClient(
        "CLIENT-A",
        new HttpFixAccessAdminController.FixClientRequest(
            true, Set.of("1234"), Set.of(ACCOUNT_1)),
        CONTROL_TOKEN);
    admin.upsertCounterparty(
        new HttpFixAccessAdminController.FixCounterpartyRequest(
            SESSION.toString(), "CLIENT-A", "T123401", "top-secret-pw", true),
        CONTROL_TOKEN);

    // Plaintext password is never stored in PostgreSQL.
    final byte[] storedHash =
        jdbcTemplate.queryForObject(
            "SELECT password_hash FROM quickfix_gateway.fix_counterparties WHERE session_id = ?",
            byte[].class,
            SESSION.toString());
    assertThat(storedHash).hasSize(32);

    // Logon + NewOrderSingle succeed against the atomically reloaded in-memory snapshot.
    final Logon logon = new Logon();
    logon.set(new Username("T123401"));
    logon.set(new Password("top-secret-pw"));
    access.authenticate(logon, SESSION);
    assertThat(access.logon(SESSION)).isTrue();
    access.authorize(newOrder("1234", ACCOUNT_1), SESSION);

    // Cross-account order fails closed.
    assertThatThrownBy(() -> access.authorize(newOrder("1234", ACCOUNT_2), SESSION))
        .isInstanceOf(IncorrectTagValue.class);

    // Disabling the counterparty immediately evicts the active session without restart.
    admin.upsertCounterparty(
        new HttpFixAccessAdminController.FixCounterpartyRequest(
            SESSION.toString(), "CLIENT-A", "T123401", "top-secret-pw", false),
        CONTROL_TOKEN);
    assertThatThrownBy(() -> access.authorize(newOrder("1234", ACCOUNT_1), SESSION))
        .isInstanceOf(IncorrectTagValue.class);
    assertThatThrownBy(() -> access.authenticate(logon, SESSION))
        .isInstanceOf(RejectLogon.class);
  }

  @Test
  void rejectsConflictingOwnershipUnknownClientAndUnauthorizedOperator() {
    assertThatThrownBy(
            () ->
                admin.upsertClient(
                    "CLIENT-A",
                    new HttpFixAccessAdminController.FixClientRequest(
                        true, Set.of("1234"), Set.of(ACCOUNT_1)),
                    "wrong-token"))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(ex -> ((ResponseStatusException) ex).getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);

    assertThatThrownBy(
            () ->
                admin.upsertCounterparty(
                    new HttpFixAccessAdminController.FixCounterpartyRequest(
                        SESSION.toString(), "MISSING", "T123401", "pw", true),
                    CONTROL_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(ex -> ((ResponseStatusException) ex).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    admin.upsertClient(
        "CLIENT-A",
        new HttpFixAccessAdminController.FixClientRequest(
            true, Set.of("1234"), Set.of(ACCOUNT_1)),
        CONTROL_TOKEN);

    // Another Client cannot claim an already-owned broker code or account.
    assertThatThrownBy(
            () ->
                admin.upsertClient(
                    "CLIENT-B",
                    new HttpFixAccessAdminController.FixClientRequest(
                        true, Set.of("1234"), Set.of(ACCOUNT_2)),
                    CONTROL_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(ex -> ((ResponseStatusException) ex).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);
    assertThatThrownBy(
            () ->
                admin.upsertClient(
                    "CLIENT-B",
                    new HttpFixAccessAdminController.FixClientRequest(
                        true, Set.of("5678"), Set.of(ACCOUNT_1)),
                    CONTROL_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(ex -> ((ResponseStatusException) ex).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);

    // Counterparty whose session broker code is not owned by the Client fails with 409.
    assertThatThrownBy(
            () ->
                admin.upsertCounterparty(
                    new HttpFixAccessAdminController.FixCounterpartyRequest(
                        "FIX.4.4:XTAI->T999901", "CLIENT-A", "T999901", "pw", true),
                    CONTROL_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(ex -> ((ResponseStatusException) ex).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);
  }

  private static NewOrderSingle newOrder(String brokerCode, String accountId) {
    final var order =
        new NewOrderSingle(
            new ClOrdID("CL-1"),
            new Side(Side.BUY),
            new TransactTime(),
            new OrdType(OrdType.LIMIT));
    order.getHeader().setField(new SenderSubID(brokerCode));
    order.set(new HandlInst('1'));
    order.set(new Symbol("2330"));
    order.set(new Account(accountId));
    return order;
  }
}
