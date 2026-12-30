package com.simplematch.accountservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.config.EnvironmentProperties;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.account.AccountReservationServiceGrpc;
import com.simplematch.proto.v1.account.ReservationAction;
import com.simplematch.proto.v1.account.ReservationCommand;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
    properties = {
      "spring.grpc.server.port=0",
      "spring.grpc.server.ssl.enabled=true",
      "spring.grpc.server.ssl.bundle=server",
      "spring.grpc.server.ssl.client-auth=require",
      "spring.flyway.enabled=false",
      "spring.main.web-application-type=none",
      "simplematch.account-service.trading-day=2026-08-27"
    })
@ActiveProfiles("test")
class AccountServiceApplicationTest {
  private static final DriverManagerDataSource DATABASE = database();

  @TempDir private static Path certificates;

  @DynamicPropertySource
  static void databaseProperties(DynamicPropertyRegistry registry)
      throws IOException, InterruptedException {
    registry.add("spring.datasource.url", DATABASE::getUrl);
    registry.add("spring.datasource.username", DATABASE::getUsername);
    registry.add("spring.datasource.password", DATABASE::getPassword);
    identity("server", "serverAuth");
    identity("client", "clientAuth");
    identity("untrusted", "clientAuth");
    registry.add("spring.ssl.bundle.pem.server.keystore.certificate",
        () -> certificates.resolve("server.crt").toUri().toString());
    registry.add("spring.ssl.bundle.pem.server.keystore.private-key",
        () -> certificates.resolve("server.key").toUri().toString());
    registry.add("spring.ssl.bundle.pem.server.truststore.certificate",
        () -> certificates.resolve("client.crt").toUri().toString());
  }

  private static void identity(String name, String usage)
      throws IOException, InterruptedException {
    final var process = new ProcessBuilder(
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-noenc", "-days", "1",
        "-keyout", certificates.resolve(name + ".key").toString(),
        "-out", certificates.resolve(name + ".crt").toString(),
        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        "-addext", "extendedKeyUsage=" + usage)
        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
        .redirectError(ProcessBuilder.Redirect.DISCARD).start();
    try {
      assertThat(process.waitFor(15, TimeUnit.SECONDS)).isTrue();
      assertThat(process.exitValue()).isZero();
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }

  private static DriverManagerDataSource database() {
    final var source = PostgresTestDatabase.create("account-service");
    Flyway.configure().dataSource(source).schemas("account_service")
        .defaultSchema("account_service").locations("classpath:db/migration/account-service")
        .load().migrate();
    return PostgresTestDatabase.runtime(source);
  }

  private final JdbcTemplate jdbcTemplate;
  private final GrpcServerLifecycle grpcServer;
  private final ReservationService reservationService;

  @Autowired
  AccountServiceApplicationTest(
      JdbcTemplate jdbcTemplate,
      GrpcServerLifecycle grpcServer,
      ReservationService reservationService) {
    this.jdbcTemplate = jdbcTemplate;
    this.grpcServer = grpcServer;
    this.reservationService = reservationService;
  }

  @DisplayName("Account final-event consumer configures Kafka read_committed isolation")
  @Test
  void finalEventConsumerUsesReadCommittedIsolation(
      @Autowired ConsumerFactory<?, ?> consumerFactory) {
    assertThat(consumerFactory.getConfigurationProperties())
        .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
  }

  @DisplayName("Account native gRPC server requires a trusted client certificate")
  @Test
  void exposesReservationRpc(@Autowired EnvironmentProperties environmentProperties)
      throws IOException, InterruptedException {
    assertThat(environmentProperties.environment()).isEqualTo("test");
    final var channel = tlsChannel("client");
    final var anonymous = tlsChannel(null);
    final var untrusted = tlsChannel("untrusted");
    final var plaintext = ManagedChannelBuilder.forAddress("localhost", grpcServer.getPort())
        .usePlaintext().build();
    try {
      final var request = reservationRequest();
      reservationService.provisionLimit(
          request.getAccountId(), LocalDate.parse(request.getTradingDay()),
          new BigDecimal("10000"));
      final var response = AccountReservationServiceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(2, TimeUnit.SECONDS).reserve(request);
      assertThat(response.getState())
          .isEqualTo(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED);
      for (var rejected : List.of(anonymous, untrusted, plaintext)) {
        assertThatThrownBy(() -> AccountReservationServiceGrpc.newBlockingStub(rejected)
            .withDeadlineAfter(2, TimeUnit.SECONDS).reserve(request))
            .isInstanceOf(StatusRuntimeException.class)
            .extracting(failure -> Status.fromThrowable(failure).getCode())
            .isEqualTo(Status.Code.UNAVAILABLE);
      }
      assertThat(jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM account_service.account_reservations", Integer.class))
          .isEqualTo(1);
    } finally {
      for (var client : List.of(channel, anonymous, untrusted, plaintext)) {
        client.shutdownNow();
        assertThat(client.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      }
    }
  }

  private ManagedChannel tlsChannel(String identity) throws IOException {
    final var ssl = GrpcSslContexts.forClient()
        .trustManager(certificates.resolve("server.crt").toFile());
    if (identity != null) {
      ssl.keyManager(certificates.resolve(identity + ".crt").toFile(),
          certificates.resolve(identity + ".key").toFile());
    }
    return NettyChannelBuilder.forAddress("localhost", grpcServer.getPort())
        .sslContext(ssl.build()).build();
  }

  private static ReservationCommand reservationRequest() {
    final String orderId = "01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d";
    return ReservationCommand.newBuilder()
        .setMetadata(EventMetadata.newBuilder()
            .setEventId(orderId).setCreatedAtUnixMs(100L).setSourceService("risk-service")
            .setCorrelationId(orderId))
        .setCommandId(orderId).setOrderId(orderId)
        .setAccountId("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13")
        .setAction(ReservationAction.RESERVATION_ACTION_RESERVE)
        .setInstrument(VenueInstrument.newBuilder().setSymbol("2330").setVenueMic("XTAI"))
        .setSide(Side.SIDE_BUY).setQuantityShares(10)
        .setLimitPriceUnits(1_012_500)
        .setNotionalUnits(10_125_000)
        .setTradingDay("2026-08-27")
        .build();
  }

  @DisplayName("account-service connects to its restricted schema using native JDBC properties")
  @Test
  void dataSourceUsesNativeJdbcProperties() {
    assertThat(jdbcTemplate.queryForObject("SELECT CURRENT_SCHEMA()", String.class))
        .isEqualTo("account_service");
    assertThat(jdbcTemplate.queryForObject("SELECT CURRENT_USER", String.class))
        .isEqualTo("account_service_runtime");
  }
}
