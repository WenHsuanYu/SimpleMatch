package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.grpc.GrpcReservationService;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class GrpcAccountReservationClientAccountIdentityTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-07-28T01:00:00Z"), ZoneOffset.UTC);
  private static final UUID ACCOUNT_ID =
      UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13");

  private JdbcTemplate jdbc;
  private Server server;
  private ManagedChannel channel;

  @BeforeEach
  void setUp() throws Exception {
    final DriverManagerDataSource dataSource = accountDataSource();
    migrateAccountService(dataSource);
    jdbc = new JdbcTemplate(dataSource);
    final ReservationService accounts = accountService(jdbc);
    accounts.provisionLimit(
        ACCOUNT_ID.toString(), LocalDate.of(2026, 7, 28), new BigDecimal("10000"));

    server =
        ServerBuilder.forPort(0)
            .addService(new GrpcReservationService(accounts))
            .build()
            .start();
  }

  @AfterEach
  void stopServer() throws InterruptedException {
    if (channel != null) {
      channel.shutdownNow();
      assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
    if (server != null) {
      server.shutdownNow();
      assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @DisplayName("Risk preserves the canonical account UUID through Account persistence")
  @Test
  void preservesCanonicalAccountIdentityAcrossGrpcBoundary() throws Exception {
    final var client = reservationClient();
    final AdmissionCommand command = command(ACCOUNT_ID);
    final ReservationOutcome outcome = client.reserve(command);
    final UUID persistedAccountId =
        jdbc.queryForObject(
            "SELECT account_id FROM account_service.account_reservations WHERE order_id = ?",
            (rows, row) -> rows.getObject("account_id", UUID.class),
            command.identity().orderId().value());
    final String outboxMessageKey =
        jdbc.queryForObject(
            "SELECT message_key FROM account_service.outbox WHERE aggregate_id = ?",
            String.class,
            command.identity().orderId().value().toString());

    assertThat(outcome.accepted()).isTrue();
    assertThat(persistedAccountId).isEqualTo(ACCOUNT_ID);
    assertThat(outboxMessageKey).isEqualTo(ACCOUNT_ID.toString());
  }

  @DisplayName("Risk replays equivalent reservations and rejects changed venue facts")
  @Test
  void replaysEquivalentReservationAndRejectsChangedVenue() throws Exception {
    final var client = reservationClient();
    final AdmissionCommand command = command(ACCOUNT_ID);
    final ReservationOutcome outcome = client.reserve(command);
    final AdmissionCommand conflicting = command(ACCOUNT_ID, "ROCO");

    assertThat(client.reserve(command)).isEqualTo(outcome);
    assertThatThrownBy(() -> client.reserve(conflicting))
        .isInstanceOf(AdmissionConflictException.class);
    assertThat(
            jdbc.queryForObject(
                "SELECT COUNT(*) FROM account_service.account_reservations", Integer.class))
        .isEqualTo(1);
  }

  private DriverManagerDataSource accountDataSource() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("account-service");
    return dataSource;
  }

  private void migrateAccountService(DriverManagerDataSource dataSource) {
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
  }

  private ReservationService accountService(JdbcTemplate jdbc) {
    final var eventEncoder = new ProtobufAccountLifecycleEventEncoder();
    return new ReservationService(
        new JdbcAccountAuthorityReader(jdbc),
        new JdbcAccountAuthorityLifecycleWriter(
            jdbc, new JdbcAccountOutboxRepository(jdbc), eventEncoder),
        CLOCK,
        new AccountServiceProperties(8, 2, LocalDate.of(2026, 7, 28)));
  }

  private GrpcAccountReservationClient reservationClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", server.getPort())
        .usePlaintext().build();
    return new GrpcAccountReservationClient(channel);
  }

  private AdmissionCommand command(UUID accountId) {
    return command(accountId, "XTAI");
  }

  private AdmissionCommand command(UUID accountId, String venueMic) {
    final UUID orderId = UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11");
    return new AdmissionCommand(
        new AdmissionIdentity(
            new AdmissionIdentity.CommandId(orderId),
            new AdmissionIdentity.OrderId(orderId),
            new AdmissionIdentity.AccountId(accountId)),
        new AdmissionOrder(
            new AdmissionOrder.Instrument(
                new AdmissionOrder.Symbol("2330"), new AdmissionOrder.VenueMic(venueMic)),
            new AdmissionOrder.Characteristics(
                new AdmissionOrder.SideCode("SIDE_BUY"),
                new AdmissionOrder.Quantity(10),
                new AdmissionOrder.LimitPriceUnits(1_000_000L),
                new AdmissionOrder.OrderTypeCode("ORDER_TYPE_LIMIT"),
                new AdmissionOrder.TimeInForceCode("TIME_IN_FORCE_ROD")),
            LocalDate.of(2026, 7, 28)),
        new AdmissionFixIdentity(
            new AdmissionFixIdentity.SenderCompId("CLIENT1"),
            new AdmissionFixIdentity.TargetCompId("SIMPLEMATCH"),
            new AdmissionFixIdentity.ClOrdId("C1")),
        new AdmissionRoutingReference(
            new AdmissionRoutingReference.RoutingSnapshotId(
                UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c15"))));
  }
}
