package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import com.simplematch.proto.v1.matching.CloseBarrier;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OpenBarrier;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.zaxxer.hikari.HikariDataSource;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.awaitility.Awaitility;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.testcontainers.kafka.KafkaContainer;

/** Actual Kafka 4.4.0 and PostgreSQL 18.4 startup, retention and durable generation proof. */
class KafkaVerifiedSourceStartupTest {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final String IMAGE = "sha256:" + "b".repeat(64);
  private static final Duration SOURCE_TIMEOUT = Duration.ofSeconds(15);

  @Nested
  class TransactionalHistoryAndStartupProof {
    @Test
    @Timeout(180)
    void transactionalVisibleHistorySurvivesColdRestartWithoutApplyingAbortedEvents()
        throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var fixture = new MarketDataTestDatabase();
          var database = fixture.openMigratedRuntimePool();
          var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        }
        SourceGenerationBootstrap.pinIfAbsent(
            startupSource(bootstrap, generation), new DataSourceTransactionManager(database));
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "market-data-visible-history"))) {
          producer.initTransactions();
          producer.beginTransaction();
          SourceFixtures.publishEvent(producer,
              SourceFixtures.finalRestedEvent(generation, 3, 41, 0), 3, 0);
          SourceFixtures.publishEvent(producer,
              SourceFixtures.finalRestedEvent(generation, 2, 41, 0), 2, 0);
          producer.abortTransaction();
          producer.beginTransaction();
          SourceFixtures.publishEvent(producer,
              SourceFixtures.finalRestedEvent(generation, 3, 42, 1), 3, 2);
          producer.commitTransaction();
          producer.beginTransaction();
          SourceFixtures.publishEvent(producer,
              SourceFixtures.finalRestedEvent(generation, 3, 43, 2), 3, 4);
          producer.commitTransaction();
        }
        final var jdbc = new JdbcTemplate(database);
        assertUnprovedSkippedRecordRejected(bootstrap, database, generation, jdbc);
        try (var subscriptions = new SnapshotSubscriptionHub(4, 2, List::of);
            var reader = new KafkaSourceReader(
                readerSource(bootstrap, "market-data-visible-history", generation),
                new DataSourceTransactionManager(database),
                subscriptions)) {
          reader.start();
          int applied = 0;
          for (int attempt = 0; attempt < 30 && applied < 2; attempt++) {
            applied += reader.pollAndApply(Duration.ofMillis(500));
          }
          assertThat(applied).isEqualTo(2);
        }
        assertThat(jdbc.queryForList(
            "SELECT offset_value FROM market_data.market_data_source_inbox "
                + "WHERE partition_id=3 ORDER BY offset_value", Long.class))
            .containsExactly(2L, 4L);
        assertThat(jdbc.queryForObject(
            "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                + "WHERE partition_id=3", Long.class)).isEqualTo(5L);
        assertThat(jdbc.queryForObject(
            "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                + "WHERE partition_id=2", Long.class)).isZero();
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_source_inbox", Integer.class))
            .isEqualTo(2);
        assertThat(jdbc.queryForList(
            "SELECT order_id::text FROM market_data.market_data_order_book_entries",
            String.class)).containsExactlyInAnyOrder(
                MatchingEvent.parseFrom(SourceFixtures.finalRestedEvent(generation, 3, 42, 1))
                    .getOrderRested().getOrderId(),
                MatchingEvent.parseFrom(SourceFixtures.finalRestedEvent(generation, 3, 43, 2))
                    .getOrderRested().getOrderId());
        final var beforeRestart = SourceFixtures.sourceRows(jdbc);
        try (var subscriptions = new SnapshotSubscriptionHub(4, 2, List::of);
            var reader = new KafkaSourceReader(
                readerSource(bootstrap, "market-data-visible-history", generation),
                new DataSourceTransactionManager(database),
                subscriptions)) {
          reader.start();
          boolean verified = false;
          for (int attempt = 0; attempt < 30 && !verified; attempt++) {
            verified = reader.prepareVerifiedAssignment(Duration.ofMillis(500));
          }
          assertThat(verified).isTrue();
          assertThat(reader.pollAndApply(Duration.ofMillis(500))).isZero();
        }
        assertThat(SourceFixtures.sourceRows(jdbc)).isEqualTo(beforeRestart);
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          final var offsets = admin.listConsumerGroupOffsets("market-data-visible-history")
              .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
          assertThat(offsets.get(new TopicPartition(EVENTS, 3)).offset()).isEqualTo(5);
          assertThat(offsets).doesNotContainKey(new TopicPartition(EVENTS, 2));
        }
      }
    }

    private static void assertUnprovedSkippedRecordRejected(String bootstrap, DataSource database,
        Generation generation, JdbcTemplate jdbc) throws Exception {
      final var partition = new TopicPartition(EVENTS, 3);
      try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
          ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
          ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"))) {
        consumer.assign(List.of(partition));
        // Deliberately skip the real committed event at 2. This record alone is not a proof.
        consumer.seek(partition, 4);
        final var observed = new ArrayList<ConsumerRecord<byte[], byte[]>>();
        for (int attempt = 0; attempt < 30 && observed.isEmpty(); attempt++) {
          consumer.poll(Duration.ofMillis(500)).forEach(observed::add);
        }
        assertThat(observed).hasSize(1);
        assertThat(observed.getFirst().offset()).isEqualTo(4);
        final var delivery = new SourceDeliveryCoordinator(
            new DataSourceTransactionManager(database), generation,
            new BookProjectionService());
        assertThatThrownBy(() -> delivery.deliver(observed.getFirst(), () -> {
          throw new AssertionError("Unproved record must not be acknowledged");
        }))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("source offset gap");
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_source_inbox", Integer.class))
            .isZero();
      }
    }

    @Test
    @Timeout(180)
    void freshGenerationRejectsAnUnresolvedTransactionAtOffsetZero() throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var fixture = new MarketDataTestDatabase();
          var database = fixture.openMigratedRuntimePool();
          var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        }
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "market-data-unresolved-fresh-history"))) {
          producer.initTransactions();
          producer.beginTransaction();
          try {
            SourceFixtures.publishEvent(producer,
                SourceFixtures.finalRestedEvent(generation, 3, 41, 0), 3, 0);
            assertThatThrownBy(() -> SourceGenerationBootstrap.pinIfAbsent(
                startupSource(bootstrap, generation), new DataSourceTransactionManager(database)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("empty matching.events");
            assertThat(new JdbcTemplate(database).queryForObject(
                "SELECT count(*) FROM market_data.market_data_generation", Integer.class))
                .isZero();
          } finally {
            producer.abortTransaction();
          }
        }
      }
    }

    @Test
    @Timeout(180)
    void missingTlsCannotAcknowledgeBacklogAndVerifiedPreparationPreservesFirstBatch(
        @TempDir Path directory) throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var fixture = new MarketDataTestDatabase();
          var database = fixture.openMigratedRuntimePool();
          var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final var bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        }
        final var jdbc = new JdbcTemplate(database);
        SourceGenerationBootstrap.pinIfAbsent(
            startupSource(bootstrap, generation), new DataSourceTransactionManager(database));

        final byte[] raw = SourceFixtures.finalRestedEvent(generation, 3, 43, 0);
        try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
          assertThat(producer.send(new ProducerRecord<>(EVENTS, 3,
              FinalMatchingEventEnvelope.parse(raw).eventIdBytes(), raw))
              .get(30, TimeUnit.SECONDS).offset()).isZero();
        }
        final var source = new MarketDataRuntime.Source(
            new MarketDataRuntime.KafkaConnection(
                bootstrap, "market-data-absent-tls", SOURCE_TIMEOUT),
            generation, IMAGE);
        final var missing = directory.resolve("missing-identity.pem");
        final var listener = new MarketDataRuntime.Listener(
            0, new GrpcMarketDataServer.TlsIdentity(missing, missing, missing),
            new MarketDataRuntime.SubscriberBudget(4, 2));
        assertThatThrownBy(() -> MarketDataRuntime.start(
            source, listener, new DataSourceTransactionManager(database), Duration.ofSeconds(60)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("before authenticated gRPC");
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_source_inbox",
            Integer.class)).isZero();
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_order_book_entries",
            Integer.class)).isZero();
        assertThat(jdbc.queryForObject(
            "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                + "WHERE partition_id=3", Long.class)).isZero();
        try (var inspector = new KafkaConsumer<byte[], byte[]>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ConsumerConfig.GROUP_ID_CONFIG, "market-data-absent-tls",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
          assertThat(inspector.committed(Set.of(new TopicPartition(EVENTS, 3)))
              .get(new TopicPartition(EVENTS, 3))).isNull();
        }
        try (var subscriptions = new SnapshotSubscriptionHub(4, 2, List::of);
            var reader = new KafkaSourceReader(
                readerSource(bootstrap, "market-data-backlog-prepare", generation),
                new DataSourceTransactionManager(database),
                subscriptions)) {
          reader.start();
          boolean verified = false;
          for (int attempt = 0; attempt < 30 && !verified; attempt++) {
            verified = reader.prepareVerifiedAssignment(Duration.ofMillis(500));
          }
          assertThat(verified).isTrue();
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM market_data.market_data_source_inbox",
              Integer.class)).isZero();
          assertThat(jdbc.queryForObject(
              "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                  + "WHERE partition_id=3", Long.class)).isZero();
          int applied = 0;
          for (int attempt = 0; attempt < 30 && applied == 0; attempt++) {
            applied += reader.pollAndApply(Duration.ofMillis(500));
          }
          assertThat(applied).isEqualTo(1);
          assertThat(jdbc.queryForObject(
              "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                  + "WHERE partition_id=3", Long.class)).isEqualTo(1);
        }
      }
    }

    @Test
    @Timeout(120)
    void contendedFreshGenerationPinTimesOutWithoutDurablePartialState() throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final var bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        }
        final var database = PostgresTestDatabase.create("market-data-service");
        final var jdbc = new JdbcTemplate(database);

        Flyway.configure().dataSource(database).schemas("market_data")
            .defaultSchema("market_data")
            .locations("classpath:db/migration/market-data-service")
            .createSchemas(false).load().migrate();
        try (var blocker = database.getConnection()) {
          blocker.setAutoCommit(false);
          // SHARE permits the initial SELECT but blocks the fresh generation INSERT.
          new JdbcTemplate(new SingleConnectionDataSource(blocker, true))
              .execute("LOCK TABLE market_data.market_data_generation IN SHARE MODE");
          final var completed = new CompletableFuture<Throwable>();
          final var starter = Thread.ofVirtual().start(() -> {
            try {
              SourceGenerationBootstrap.pinIfAbsent(
                  startupSource(bootstrap, generation), new DataSourceTransactionManager(database));
              completed.complete(null);
            } catch (Throwable failure) {
              completed.complete(failure);
            }
          });
          try {
            assertThat(completed.get(25, TimeUnit.SECONDS))
                .rootCause().isInstanceOf(SQLException.class)
                .extracting(failure -> ((SQLException) failure).getSQLState())
                .isEqualTo("55P03");
            assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM market_data.market_data_generation", Integer.class))
                .isZero();
          } finally {
            blocker.rollback();
            starter.join(5_000);
            assertThat(starter.isAlive()).isFalse();
          }
        }
        SourceGenerationBootstrap.pinIfAbsent(
            startupSource(bootstrap, generation), new DataSourceTransactionManager(database));
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_generation", Integer.class))
            .isEqualTo(1);
      }
    }
  }

  @Nested
  class LiveRuntimeLifecycleAndRecovery {
    @Test
    @Timeout(180)
    void liveRuntimeVerifiesFivePartitionsBeforeOpeningMutualTlsAndStopsWithItsReader(
        @TempDir Path directory) throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var fixture = new MarketDataTestDatabase();
          var database = fixture.openMigratedRuntimePool();
          var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final var bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
        }
        final var jdbc = new JdbcTemplate(database);
        final var serverIdentity = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
        final var clientIdentity = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
        final var source = new MarketDataRuntime.Source(
            new MarketDataRuntime.KafkaConnection(
                bootstrap, "market-data-live-runtime", SOURCE_TIMEOUT),
            generation, IMAGE);
        final int port;
        try (var socket = new ServerSocket(0)) {
          port = socket.getLocalPort();
        }
        final var listener = new MarketDataRuntime.Listener(port,
            new GrpcMarketDataServer.TlsIdentity(
                serverIdentity.certificate(), serverIdentity.privateKey(),
                clientIdentity.certificate()),
            new MarketDataRuntime.SubscriberBudget(4, 2));
        final long cancelledAt = System.nanoTime();
        assertThatThrownBy(() -> MarketDataRuntime.start(
            source, listener, new DataSourceTransactionManager(database), Duration.ofMillis(200)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("before authenticated gRPC");
        assertThat(Duration.ofNanos(System.nanoTime() - cancelledAt))
            .isLessThan(Duration.ofSeconds(5));
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_generation",
            Integer.class)).isZero();
        SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        final var env =
            new LiveRuntimeFixture(source, listener, database, serverIdentity, clientIdentity);
        RuntimeChecks.assertAssignmentRevocation(env);
        RuntimeChecks.assertSameGenerationRestart(env);
        final var staleGeneration = new Generation(UUID.randomUUID(),
            generation.tradingSessionId(), generation.artifactDay(), generation.artifactSha256(),
            generation.routingAlgorithmVersion(), generation.partitionCount());
        for (var stale : List.of(
            new MarketDataRuntime.Source(
                new MarketDataRuntime.KafkaConnection(bootstrap, source.groupId(), SOURCE_TIMEOUT),
                staleGeneration, IMAGE),
            new MarketDataRuntime.Source(
                new MarketDataRuntime.KafkaConnection(bootstrap, source.groupId(), SOURCE_TIMEOUT),
                generation, "sha256:" + "c".repeat(64)))) {
          RuntimeChecks.assertRejectedAssignment(
              env.withSource(stale), "Requested generation or Matching image is fenced");
        }
        try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
          // Corrupt retained backlog must fail before a listener or new ACK exists.
          assertThat(producer.send(new ProducerRecord<>(EVENTS, 3, new byte[32],
              SourceFixtures.finalRestedEvent(generation, 3, 44, 1)))
              .get(30, TimeUnit.SECONDS).offset()).isEqualTo(1);
        }
        RuntimeChecks.assertRejectedAssignment(
            env, "Invalid retained Matching Event wire identity");
      }
    }

    @Test
    @Timeout(120)
    void fatalErrorAfterListenerReadinessMustNotReportCleanRuntimeTermination(
        @TempDir Path directory) throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var fixture = new MarketDataTestDatabase();
          var database = fixture.openMigratedRuntimePool();
          var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final var bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        }
        final var errorOnCheckout = new AtomicBoolean();
        final DataSource injectedPool = new DelegatingDataSource(database) {
          @Override
          public Connection getConnection() throws SQLException {
            if (errorOnCheckout.get()) {
              throw new AssertionError("injected fatal PostgreSQL checkout");
            }
            return super.getConnection();
          }
        };
        final var server = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
        final var client = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
        final var source = new MarketDataRuntime.Source(
            new MarketDataRuntime.KafkaConnection(
                bootstrap, "market-data-fatal-error", SOURCE_TIMEOUT),
            generation, IMAGE);
        final var listener = new MarketDataRuntime.Listener(0,
            new GrpcMarketDataServer.TlsIdentity(
                server.certificate(), server.privateKey(), client.certificate()),
            new MarketDataRuntime.SubscriberBudget(4, 2));
        try (var runtime = MarketDataRuntime.start(
            source, listener,
                new DataSourceTransactionManager(injectedPool), Duration.ofSeconds(60));
            var producer = SourceFixtures.sourceProducer(bootstrap)) {
          errorOnCheckout.set(true);
          SourceFixtures.publishEvent(
              producer, SourceFixtures.finalRestedEvent(generation, 3, 43, 0), 3, 0);
          final var result = CompletableFuture.supplyAsync(() -> {
            try {
              runtime.awaitTermination();
              return null;
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              return interrupted;
            } catch (IllegalStateException failure) {
              return failure;
            }
          }).get(20, TimeUnit.SECONDS);
          assertThat(result).isInstanceOf(IllegalStateException.class)
              .hasRootCauseInstanceOf(AssertionError.class);
        }
      }
    }

    @Test
    @Timeout(180)
    void realKafkaCommitAfterDurablePostgresAndCrashBeforeAckReplaysWithoutBookDuplication()
        throws Exception {
      final Generation generation = new Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
        }
        final var database = PostgresTestDatabase.create("market-data-service");
        final var jdbc = new JdbcTemplate(database);

        Flyway.configure().dataSource(database).schemas("market_data")
            .defaultSchema("market_data")
            .locations("classpath:db/migration/market-data-service")
            .createSchemas(false).load().migrate();
        // Fresh pinning precedes the full retained proof at assignment.
        SourceGenerationBootstrap.pinIfAbsent(
            startupSource(bootstrap, generation), new DataSourceTransactionManager(database));

        final int partition = 3;
        final byte[] raw = SourceFixtures.finalRestedEvent(generation, partition, 43, 0);
        final var eventId = FinalMatchingEventEnvelope.parse(raw).eventIdBytes();
        try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
          assertThat(producer.send(new ProducerRecord<>(EVENTS, partition, eventId, raw))
              .get(30, TimeUnit.SECONDS).offset()).isZero();
        }
        final var topicPartition = new TopicPartition(EVENTS, partition);
        RuntimeChecks.assertCrashBeforeAck(bootstrap, database, generation, topicPartition);
        // Simulated process loss after PG commit and before Kafka ACK. A second
        // source event must not be skipped while the reader reconciles offsets.
        final byte[] next = SourceFixtures.finalRestedEvent(generation, partition, 44, 1);
        try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
          assertThat(producer.send(new ProducerRecord<>(EVENTS, partition,
              FinalMatchingEventEnvelope.parse(next).eventIdBytes(), next))
              .get(30, TimeUnit.SECONDS).offset()).isEqualTo(1);
        }
        // On restart, nonempty retained Kafka history must be proved against the same PG pin.
        RuntimeChecks.assertReplayPublishesLatest(bootstrap, database, generation);
        try (var inspector = new KafkaConsumer<byte[], byte[]>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ConsumerConfig.GROUP_ID_CONFIG, "market-data-source-ack-regression",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
          assertThat(inspector.committed(Set.of(topicPartition)).get(topicPartition)
              .offset()).isEqualTo(2);
        }
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_order_book_entries",
            Integer.class)).isEqualTo(2);
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_source_inbox",
            Integer.class)).isEqualTo(2);
        // No PG checkpoint + nonempty retained Kafka cannot invent a new source baseline.
        final var unpinned = PostgresTestDatabase.create("market-data-service");
        final var unpinnedJdbc = new JdbcTemplate(unpinned);

        Flyway.configure().dataSource(unpinned).schemas("market_data")
            .defaultSchema("market_data")
            .locations("classpath:db/migration/market-data-service")
            .createSchemas(false).load().migrate();
        assertThatThrownBy(() -> SourceGenerationBootstrap.pinIfAbsent(
            startupSource(bootstrap, generation), new DataSourceTransactionManager(unpinned)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("empty matching.events");
        assertThat(unpinnedJdbc.queryForObject(
            "SELECT count(*) FROM market_data.market_data_generation",
            Integer.class)).isZero();
      }
    }

    @Test
    @Timeout(240)
    void stoppedRuntimeResumesRetainedBacklogInTheSameGeneration(
        @TempDir Path directory) throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var fixture = new MarketDataTestDatabase();
          var kafka = SourceFixtures.isolatedKafka()) {
        fixture.install();
        kafka.start();
        final var bootstrap = kafka.getBootstrapServers();
        final var source = new MarketDataRuntime.Source(
            new MarketDataRuntime.KafkaConnection(
                bootstrap, "market-data-restart-runtime", SOURCE_TIMEOUT),
            generation, IMAGE);
        final var server = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
        final var client = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
        final int port;
        try (var socket = new ServerSocket(0)) {
          port = socket.getLocalPort();
        }
        final var listener = new MarketDataRuntime.Listener(port,
            new GrpcMarketDataServer.TlsIdentity(
                server.certificate(), server.privateKey(), client.certificate()),
            new MarketDataRuntime.SubscriberBudget(8, 2));
        final var request = SubscribeMarketDataRequest.newBuilder()
            .addInstruments(
                VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330")).build();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
            var producer = SourceFixtures.sourceProducer(bootstrap)) {
          SourceFixtures.createSourceTopics(admin);
          final var session = new RestartRuntime(source, listener, fixture, server, client, request);
          RestartChecks.assertBootDeniesUnverifiedSource(session, Principal.MARKET_DATA_MIGRATOR,
              "Market Data requires its dedicated non-migrator runtime principal");
          RestartChecks.assertBootDeniesUnverifiedSource(session, Principal.MARKET_DATA_RUNTIME,
              "Initial matching.commands Open Barrier is missing or not fully retained");
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          RestartChecks.assertActiveRuntimeStops(session, producer, admin);
          RestartChecks.publishRetainedBacklog(producer, generation);
          RestartChecks.assertRestartAndReconnect(session, producer, admin);
          RestartChecks.assertRecoveredFailedUpdate(session, admin);
        }
      }
    }
  }

  private static MarketDataRuntime.Source startupSource(String bootstrap, Generation generation) {
    return readerSource(bootstrap, "startup", generation);
  }

  private static MarketDataRuntime.Source readerSource(
      String bootstrap, String groupId, Generation generation) {
    return new MarketDataRuntime.Source(
        new MarketDataRuntime.KafkaConnection(bootstrap, groupId, SOURCE_TIMEOUT),
        generation, IMAGE);
  }

  private record LiveRuntimeFixture(
      MarketDataRuntime.Source source,
      MarketDataRuntime.Listener listener,
      HikariDataSource database,
      DisposableGrpcIdentity server,
      DisposableGrpcIdentity client) {
    LiveRuntimeFixture withSource(MarketDataRuntime.Source replacement) {
      return new LiveRuntimeFixture(replacement, listener, database, server, client);
    }

    JdbcTemplate jdbc() {
      return new JdbcTemplate(database);
    }
  }

  private record LiveKafkaClients(KafkaProducer<byte[], byte[]> producer, Admin admin) {}

  private record RestartRuntime(MarketDataRuntime.Source source,
                                MarketDataRuntime.Listener listener,
                                MarketDataTestDatabase fixture,
                                DisposableGrpcIdentity server,
                                DisposableGrpcIdentity client,
                                SubscribeMarketDataRequest request) {}

  private static final class RuntimeChecks {
    private static void assertAssignmentRevocation(LiveRuntimeFixture env) throws Exception {
      final var source = env.source();
      final var listener = env.listener();
      final var database = env.database();
      final var serverIdentity = env.server();
      final var clientIdentity = env.client();
      final var jdbc = env.jdbc();
      final var bootstrap = source.bootstrap();
      final var generation = source.generation();
      try (var runtime = MarketDataRuntime.start(
          source, listener, new DataSourceTransactionManager(database), Duration.ofSeconds(60))) {
        final var channel = RestartChecks.authenticatedChannel(
            runtime.port(), serverIdentity, clientIdentity);
        try {
          final var observed = new ArrayBlockingQueue<MarketDataSnapshot>(2);
          final var error = new ArrayBlockingQueue<Throwable>(1);
          MarketDataServiceGrpc.newStub(channel).subscribeMarketDataSnapshots(
              SubscribeMarketDataRequest.newBuilder()
                  .addInstruments(
                      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330")).build(),
              new StreamObserver<>() {
                @Override
                public void onNext(MarketDataSnapshot value) {
                  observed.add(value);
                }

                @Override
                public void onError(Throwable cause) {
                  error.add(cause);
                }

                @Override
                public void onCompleted() {}
              });
          final byte[] raw = SourceFixtures.finalRestedEvent(generation, 3, 43, 0);
          try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
            assertThat(producer.send(new ProducerRecord<>(EVENTS, 3,
                FinalMatchingEventEnvelope.parse(raw).eventIdBytes(), raw))
                .get(30, TimeUnit.SECONDS).offset()).isZero();
          }
          final var snapshot = observed.poll(20, TimeUnit.SECONDS);
          assertThat(snapshot).isNotNull();
          assertThat(snapshot.getInstrumentSequence()).isEqualTo(1);
          assertThat(snapshot.getBids(0).getQuantityShares()).isEqualTo(100);
          assertThat(error).isEmpty();
          assertThat(jdbc.queryForObject(
              "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                  + "WHERE partition_id=3", Long.class)).isEqualTo(1);
          // A second group member cannot split the sole service writer into partial ownership.
          try (var intruder = new KafkaConsumer<byte[], byte[]>(Map.of(
              ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
              ConsumerConfig.GROUP_ID_CONFIG, "market-data-live-runtime",
              ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
              ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
              ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
            intruder.subscribe(List.of(EVENTS));
            final var terminated = CompletableFuture.runAsync(() -> {
              try {
                runtime.awaitTermination();
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
              }
            });
            for (int attempt = 0; attempt < 15 && !terminated.isDone(); attempt++) {
              intruder.poll(Duration.ofSeconds(1));
            }
            assertThatThrownBy(() -> terminated.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
            assertThat(error.poll(5, TimeUnit.SECONDS)).isNotNull();
          }
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }

    @SuppressWarnings("try")
    private static void assertSameGenerationRestart(LiveRuntimeFixture env) throws Exception {
      final var source = env.source();
      final var listener = env.listener();
      final var database = env.database();
      final var serverIdentity = env.server();
      final var clientIdentity = env.client();
      final var jdbc = env.jdbc();
      final var before = SourceFixtures.sourceRows(jdbc);
      try (var runtime = MarketDataRuntime.start(
          source, listener, new DataSourceTransactionManager(database), Duration.ofSeconds(60))) {
        final var channel = RestartChecks.authenticatedChannel(
            runtime.port(), serverIdentity, clientIdentity);
        try {
          final var request = SubscribeMarketDataRequest.newBuilder()
                  .addInstruments(
                      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330")).build();
          final var stream = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(20, TimeUnit.SECONDS).subscribeMarketDataSnapshots(request);
          assertThat(stream.next().getInstrumentSequence()).isEqualTo(1);
          runtime.close();
          runtime.awaitTermination();
          try {
            assertThat(stream.hasNext()).isFalse();
          } catch (StatusRuntimeException terminated) {
            assertThat(terminated.getStatus().getCode()).isIn(
                Status.Code.CANCELLED, Status.Code.UNAVAILABLE,
                Status.Code.UNKNOWN);
          }
          assertThatThrownBy(() -> MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(5, TimeUnit.SECONDS).subscribeMarketDataSnapshots(request)
              .hasNext()).isInstanceOf(StatusRuntimeException.class)
              .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
                  .getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
          assertThat(SourceFixtures.sourceRows(jdbc)).isEqualTo(before);
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }

    private static void assertRejectedAssignment(LiveRuntimeFixture env, String expected)
        throws Exception {
      final var source = env.source();
      final var listener = env.listener();
      final var database = env.database();
      final var server = env.server();
      final var client = env.client();
      final var jdbc = env.jdbc();
      final var before = SourceFixtures.sourceRows(jdbc);
      try (var admin = Admin.create(Map.of("bootstrap.servers", source.bootstrap()))) {
        final var offsets = admin.listConsumerGroupOffsets(source.groupId())
            .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> {
          try (var runtime = MarketDataRuntime.start(source, listener,
              new DataSourceTransactionManager(database), Duration.ofSeconds(60))) {
            assertThat(runtime.port()).isPositive();
          }
        }).isInstanceOf(IllegalStateException.class).hasStackTraceContaining(expected);
        assertThat(SourceFixtures.sourceRows(jdbc)).isEqualTo(before);
        assertThat(admin.listConsumerGroupOffsets(source.groupId())
            .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS)).isEqualTo(offsets);
      }
      final var channel = RestartChecks.authenticatedChannel(listener.port(), server, client);
      try {
        assertThatThrownBy(() -> MarketDataServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(SubscribeMarketDataRequest.getDefaultInstance())
            .hasNext()).isInstanceOf(StatusRuntimeException.class)
            .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
                .getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
      } finally {
        channel.shutdownNow();
        assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      }
    }

    private static void assertCrashBeforeAck(String bootstrap, DataSource database,
        Generation generation, TopicPartition topicPartition) throws Exception {
      final var jdbc = new JdbcTemplate(database);
      try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ConsumerConfig.GROUP_ID_CONFIG, "market-data-source-ack-regression",
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
          ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
          ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"))) {
        consumer.assign(List.of(topicPartition));
        consumer.seek(topicPartition, 0);
        ConsumerRecord<byte[], byte[]> record = null;
        for (int attempt = 0; attempt < 30 && record == null; attempt++) {
          for (var observed : consumer.poll(Duration.ofMillis(500))) {
            record = observed;
          }
        }
        assertThat(record).isNotNull();
        final var delivery = new SourceDeliveryCoordinator(
            new DataSourceTransactionManager(database), generation,
            new BookProjectionService());
        final var retained = record;
        final var attempted = new AtomicReference<BookSnapshot>();
        assertThatThrownBy(() -> delivery.deliver(retained, attempted::set, () -> {
          assertThat(attempted.get()).isNotNull();
          assertThat(attempted.get().instrumentSequence()).isEqualTo(1);
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM market_data.market_data_order_book_entries",
              Integer.class)).isEqualTo(1);
          throw new IllegalStateException("Simulated crash before Kafka offset ACK");
        })).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("before Kafka offset ACK");
        assertThat(attempted.get()).isNotNull();
        assertThat(consumer.committed(Set.of(topicPartition)).get(topicPartition))
            .isNull();
      }
    }

    private static void assertReplayPublishesLatest(String bootstrap, DataSource database,
        Generation generation) throws Exception {
      final var delivered = new ArrayBlockingQueue<MarketDataSnapshot>(4);
      try (var subscriptions = new SnapshotSubscriptionHub(4, 2,
              new JdbcBookSnapshotStore(database, generation)::loadCommitted);
          var reader = new KafkaSourceReader(
              readerSource(bootstrap, "market-data-source-ack-regression", generation),
              new DataSourceTransactionManager(database),
              subscriptions)) {
        final var server = ServerBuilder.forPort(0)
            .addService(new GrpcMarketDataService(subscriptions)).build().start();
        final var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort())
            .usePlaintext().build();
        try {
          MarketDataServiceGrpc.newStub(channel).subscribeMarketDataSnapshots(
              SubscribeMarketDataRequest.newBuilder()
                  .addInstruments(
                      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330")).build(),
              new StreamObserver<>() {
                @Override
                public void onNext(MarketDataSnapshot value) {
                  delivered.add(value);
                }

                @Override
                public void onError(Throwable cause) {
                  // The test observes committed data before closing its own channel.
                }

                @Override
                public void onCompleted() {}
              });
          assertThat(delivered.poll(5, TimeUnit.SECONDS).getInstrumentSequence()).isEqualTo(1);
          reader.start();
          int applied = 0;
          for (int attempt = 0; attempt < 30 && applied == 0; attempt++) {
            applied += reader.pollAndApply(Duration.ofMillis(500));
          }
          assertThat(applied).isEqualTo(1);
          final var published = delivered.poll(5, TimeUnit.SECONDS);
          assertThat(published).isNotNull();
          assertThat(published.getInstrumentSequence()).isEqualTo(2);
          assertThat(published.getBids(0).getQuantityShares()).isEqualTo(200);
        } finally {
          channel.shutdownNow();
          server.shutdownNow();
          assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }
  }

  private static final class RestartChecks {
    private static ConfigurableApplicationContext startBoot(RestartRuntime session,
        Principal principal) {
      final var generation = session.source().generation();
      final var listener = session.listener();
      final var properties = new HashMap<>(session.fixture().connectionProperties(principal));
      properties.putAll(Map.ofEntries(
          Map.entry("SIMPLEMATCH_MDS_KAFKA_BOOTSTRAP", session.source().bootstrap()),
          Map.entry("SIMPLEMATCH_MDS_KAFKA_GROUP_ID", session.source().groupId()),
          Map.entry("SIMPLEMATCH_MDS_GENERATION_ID", generation.id().toString()),
          Map.entry("SIMPLEMATCH_TRADING_SESSION_ID", generation.tradingSessionId()),
          Map.entry("SIMPLEMATCH_TRADING_DAY", generation.artifactDay().toString()),
          Map.entry("SIMPLEMATCH_MARKET_REFERENCE_SHA256", generation.artifactSha256()),
          Map.entry("SIMPLEMATCH_ROUTING_ALGORITHM_VERSION", generation.routingAlgorithmVersion()),
          Map.entry("SIMPLEMATCH_MATCHING_IMAGE_DIGEST", IMAGE),
          Map.entry("SIMPLEMATCH_MDS_GRPC_PORT", listener.port()),
          Map.entry("SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED", true),
          Map.entry("SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH",
              listener.tls().certificate().toString()),
          Map.entry("SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH",
              listener.tls().privateKey().toString()),
          Map.entry("SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH",
              listener.tls().trustCertificate().toString())));
      return new SpringApplicationBuilder(MarketDataApplication.class)
          .profiles("local").properties(properties).run();
    }

    private static void assertBootDeniesUnverifiedSource(RestartRuntime session,
        Principal principal, String expected) throws Exception {
      assertThatThrownBy(() -> {
        try (var context = startBoot(session, principal)) {
          assertThat(context.isActive()).isFalse();
        }
      }).hasRootCauseMessage(expected);
      try (var connection = session.fixture().connect(Principal.MARKET_DATA_RUNTIME)) {
        final int count =
            JdbcClient.create(new SingleConnectionDataSource(connection, true))
                .sql("SELECT count(*) FROM market_data.market_data_generation")
                .query(Integer.class)
                .single();
        assertThat(count).isZero();
      }
    }

    @SuppressWarnings("try")
    private static void assertActiveRuntimeStops(RestartRuntime session,
        KafkaProducer<byte[], byte[]> producer, Admin admin) throws Exception {
      try (var context = startBoot(session, Principal.MARKET_DATA_RUNTIME)) {
        final var runtime = context.getBean(MarketDataRuntime.class);
        final var pool = context.getBean(HikariDataSource.class);
        try (var connection = pool.getConnection()) {
          MarketDataApplication.requireRuntimePrincipal(connection);
          assertThat(connection.getSchema()).isEqualTo("market_data");
        }
        final var channel = authenticatedChannel(
            runtime.port(), session.server(), session.client());
        try {
          final var stream = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(session.request());
          SourceFixtures.publishEvent(producer,
              SourceFixtures.finalRestedEvent(session.source().generation(), 3, 43, 0), 3, 0);
          assertThat(stream.next().getBids(0).getQuantityShares()).isEqualTo(100);
          Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
              assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
                  .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                  .containsEntry(new TopicPartition(EVENTS, 3), new OffsetAndMetadata(1)));
          final long stoppingAt = System.nanoTime();
          context.close();
          runtime.awaitTermination();
          assertThat(Duration.ofNanos(System.nanoTime() - stoppingAt))
              .isLessThan(Duration.ofSeconds(30));
          assertThat(pool.isClosed()).isTrue();
          try {
            assertThat(stream.hasNext()).isFalse();
          } catch (StatusRuntimeException terminated) {
            assertThat(terminated.getStatus().getCode()).isIn(Status.Code.CANCELLED,
                Status.Code.UNAVAILABLE, Status.Code.UNKNOWN);
          }
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }

    private static void publishRetainedBacklog(KafkaProducer<byte[], byte[]> producer,
        Generation original) throws Exception {
      // The original writer is terminated. Four independent instruments and a
      // second event for 2330 remain in Kafka but are not committed to PostgreSQL.
      for (int partition = 0; partition < 5; partition++) {
        final boolean sameInstrument = partition == 3;
        final var event = MatchingEvent.parseFrom(SourceFixtures.finalRestedEvent(
            original, partition, 50 + partition, sameInstrument ? 1 : 0));
        final var payload = sameInstrument ? event : event.toBuilder().setOrderRested(
            event.getOrderRested().toBuilder().setInstrument(VenueInstrument.newBuilder()
                .setVenueMic("XTAI").setSymbol("TEST" + partition))).build();
        SourceFixtures.publishEvent(
            producer, payload.toByteArray(), partition, sameInstrument ? 1 : 0);
      }
      // Retained, nonvisible IOC terminal events advance every physical partition
      // without changing any visible Book. They exercise replay beyond the short
      // all-visible fixture without inventing an oversized production benchmark.
      for (int partition = 0; partition < 5; partition++) {
        for (int index = partition == 3 ? 2 : 1; index < (partition == 3 ? 7 : 6);
            index++) {
          SourceFixtures.publishEvent(producer,
              SourceFixtures.nonvisibleIocEvent(original, partition, index), partition, index);
        }
      }
    }

    @SuppressWarnings("try")
    private static void assertRestartAndReconnect(RestartRuntime session,
        KafkaProducer<byte[], byte[]> producer, Admin admin)
        throws Exception {
      try (var context = startBoot(session, Principal.MARKET_DATA_RUNTIME)) {
        final var runtime = context.getBean(MarketDataRuntime.class);
        final var database = context.getBean(DataSource.class);
        final var jdbc = new JdbcTemplate(database);
        final var expectedOffsets = Map.of(new TopicPartition(EVENTS, 0), new OffsetAndMetadata(6),
            new TopicPartition(EVENTS, 1), new OffsetAndMetadata(6),
            new TopicPartition(EVENTS, 2), new OffsetAndMetadata(6),
            new TopicPartition(EVENTS, 3), new OffsetAndMetadata(7),
            new TopicPartition(EVENTS, 4), new OffsetAndMetadata(6));
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
            assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                .containsAllEntriesOf(expectedOffsets));
        assertThat(jdbc.queryForObject("SELECT generation_id FROM "
            + "market_data.market_data_generation", UUID.class))
            .isEqualTo(session.source().generation().id());
        assertThat(jdbc.queryForList("SELECT expected_next_offset FROM "
            + "market_data.market_data_partition_progress ORDER BY partition_id", Long.class))
            .containsExactly(6L, 6L, 6L, 7L, 6L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM "
            + "market_data.market_data_source_inbox", Integer.class)).isEqualTo(31);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM "
            + "market_data.market_data_order_book_entries", Integer.class)).isEqualTo(6);
        assertThat(new JdbcBookSnapshotStore(database, session.source().generation())
            .loadCommitted()).hasSize(5);
        assertLiveAndFailedUpdate(session, runtime, jdbc, new LiveKafkaClients(producer, admin));
      }
    }

    private static void assertLiveAndFailedUpdate(
        RestartRuntime session,
        MarketDataRuntime runtime,
        JdbcTemplate jdbc,
        LiveKafkaClients kafka) throws Exception {
      final var producer = kafka.producer();
      final var admin = kafka.admin();
      final var channel = authenticatedChannel(runtime.port(), session.server(), session.client());
      try {
        final var stream = MarketDataServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(20, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(session.request());
        final var latest = stream.next();
        assertThat(latest.getInstrumentSequence()).isEqualTo(2);
        assertThat(latest.getBids(0).getQuantityShares()).isEqualTo(200);
        assertThat(latest.getBids(0).getOrderCount()).isEqualTo(2);
        assertThat(latest.getTotalBidQuantityShares()).isEqualTo(200);
        assertThat(latest.getTotalBidOrderCount()).isEqualTo(2);
        SourceFixtures.publishEvent(producer,
            SourceFixtures.finalRestedEvent(session.source().generation(), 3, 107, 7), 3, 7);
        final var live = stream.next();
        assertThat(live.getInstrumentSequence()).isEqualTo(3);
        assertThat(live.getBids(0).getQuantityShares()).isEqualTo(300);
        assertThat(live.getBids(0).getOrderCount()).isEqualTo(3);
        var previous = live;
        for (int offset = 8; offset <= 12; offset++) {
          final var rested = MatchingEvent.parseFrom(SourceFixtures.finalRestedEvent(
              session.source().generation(), 3, 100 + offset, offset));
          final var deeper = rested.toBuilder().setOrderRested(rested.getOrderRested().toBuilder()
              .setRestingPriceUnits(1_000_000 - (offset - 7) * 100L)).build();
          SourceFixtures.publishEvent(producer, deeper.toByteArray(), 3, offset);
          final var depth = stream.next();
          assertThat(depth.getInstrumentSequence()).isEqualTo(offset - 4L);
          assertThat(depth.getTotalBidQuantityShares()).isEqualTo((offset - 4L) * 100);
          assertThat(depth.getTotalBidOrderCount()).isEqualTo(offset - 4L);
          if (offset == 12) {
            assertThat(depth.getBidsList()).hasSize(5).isEqualTo(previous.getBidsList());
          }
          previous = depth;
        }
        final var partition = new TopicPartition(EVENTS, 3);
        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
            assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                .containsEntry(partition, new OffsetAndMetadata(13)));
        final var before = SourceFixtures.sourceRows(jdbc);
        // Actual PG permission error during Book mutation after source ledger append.
        try (var administrator = session.fixture().connectAdministrator()) {
          final var adminJdbc =
              new JdbcTemplate(new SingleConnectionDataSource(administrator, true));
          adminJdbc.execute("REVOKE INSERT ON market_data.market_data_order_book_entries "
              + "FROM market_data_runtime");
          try {
            SourceFixtures.publishEvent(producer,
                SourceFixtures.finalRestedEvent(session.source().generation(), 3, 113, 13), 3, 13);
            assertThatThrownBy(runtime::awaitTermination).isInstanceOf(IllegalStateException.class)
                .rootCause().isInstanceOf(SQLException.class)
                .extracting(failure -> ((SQLException) failure).getSQLState()).isEqualTo("42501");
            assertThatThrownBy(stream::hasNext).isInstanceOf(StatusRuntimeException.class)
                .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
                    .getStatus().getCode()).isIn(
                        Status.Code.UNKNOWN, Status.Code.UNAVAILABLE, Status.Code.CANCELLED));
            assertThat(SourceFixtures.sourceRows(jdbc)).isEqualTo(before);
            assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                .containsEntry(partition, new OffsetAndMetadata(13));
          } finally {
            adminJdbc.execute("GRANT INSERT ON market_data.market_data_order_book_entries "
                + "TO market_data_runtime");
          }
        }
      } finally {
        channel.shutdownNow();
        assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      }
    }

    private static void assertRecoveredFailedUpdate(RestartRuntime session, Admin admin)
        throws Exception {
      try (var context = startBoot(session, Principal.MARKET_DATA_RUNTIME)) {
        final var runtime = context.getBean(MarketDataRuntime.class);
        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
            assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                .containsEntry(new TopicPartition(EVENTS, 3), new OffsetAndMetadata(14)));
        final var channel = authenticatedChannel(
            runtime.port(), session.server(), session.client());
        try {
          final var latest = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(20, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(session.request()).next();
          assertThat(latest.getInstrumentSequence()).isEqualTo(9);
          assertThat(latest.getBids(0).getQuantityShares()).isEqualTo(400);
          assertThat(latest.getBids(0).getOrderCount()).isEqualTo(4);
          assertThat(latest.getTotalBidQuantityShares()).isEqualTo(900);
          assertThat(latest.getTotalBidOrderCount()).isEqualTo(9);
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }

    private static ManagedChannel authenticatedChannel(int port,
        DisposableGrpcIdentity server, DisposableGrpcIdentity client) throws Exception {
      return NettyChannelBuilder.forAddress("localhost", port)
          .sslContext(GrpcSslContexts.forClient().trustManager(server.certificate().toFile())
              .keyManager(client.certificate().toFile(), client.privateKey().toFile()).build())
          .build();
    }
  }

  /** Physical history, retention and source identity verification. */
  @Nested
  class RetainedSourceVerification {
    @Test
    @Timeout(150)
    void fivePhysicalOpenBarriersAuthorizeEmptyEventGenerationAndRetentionLossFailsClosed()
        throws Exception {
      final Generation generation = new Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        final KafkaRetainedSourceVerifier verifier = new KafkaRetainedSourceVerifier();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          admin.createTopics(List.of(
              new NewTopic(COMMANDS, 5, (short) 1),
              new NewTopic(EVENTS, 5, (short) 1)))
              .all().get(30, TimeUnit.SECONDS);

          assertThatThrownBy(() -> verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("Open Barrier");
          try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
              ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
              ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
              ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
              ProducerConfig.ACKS_CONFIG, "all"))) {
            for (int partition = 0; partition < 5; partition++) {
              final String id = UUID.randomUUID().toString();
              producer.send(new ProducerRecord<>(COMMANDS, partition,
                  id.getBytes(StandardCharsets.UTF_8),
                  SourceFixtures.openBarrier(generation, id, partition, IMAGE).toByteArray()))
                  .get(30, TimeUnit.SECONDS);
            }
            // A valid Close Barrier is a legitimate second command while matching.events is empty.
            final String closeId = UUID.randomUUID().toString();
            producer.send(new ProducerRecord<>(COMMANDS, 0,
                closeId.getBytes(StandardCharsets.UTF_8),
                SourceFixtures.openBarrier(generation, closeId, 0, IMAGE).toBuilder()
                    .setCloseBarrier(CloseBarrier.getDefaultInstance()).build().toByteArray()))
                .get(30, TimeUnit.SECONDS);
          }
          assertThatThrownBy(() -> verifier.verify(bootstrap, generation, "sha256:" + "c".repeat(64), SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("identity");

          // Kafka proof finishes before the PostgreSQL transaction is even acquired.
          final VerifiedSourceBoundary proof =
              verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          assertThat(proof.openBarrierOffsets()).containsExactly(0, 0, 0, 0, 0);
          final var source = PostgresTestDatabase.create("market-data-service");
          final var jdbc = new JdbcTemplate(source);

          Flyway.configure().dataSource(source)
              .schemas("market_data").defaultSchema("market_data")
              .locations("classpath:db/migration/market-data-service")
              .createSchemas(false).load().migrate();
          final var ledger = new JdbcSourceLedger();
          try (var transaction = source.getConnection()) {
            transaction.setAutoCommit(false);
            ledger.pin(transaction, proof);
            for (int partition = 0; partition < 5; partition++) {
              final var checkpoint = ledger.verifyCheckpoint(transaction, partition);
              assertThat(checkpoint.expectedNextOffset()).isZero();
              assertThat(checkpoint.generationId()).isEqualTo(generation.id());
              assertThat(checkpoint.prefixSha256()).containsOnly((byte) 0);
              assertThat(checkpoint.sourceProvenanceSha256()).containsOnly((byte) 0);
            }
            transaction.commit();
          }
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM market_data.market_data_partition_progress",
              Integer.class)).isEqualTo(5);
          assertThat(jdbc.queryForObject(
              "SELECT matching_image_digest FROM market_data.market_data_generation",
              String.class)).isEqualTo(IMAGE);

          try (var transaction = source.getConnection()) {
            transaction.setAutoCommit(false);
            assertThatThrownBy(() -> ledger.pin(transaction,
                new VerifiedSourceBoundary(
                    generation,
                    "sha256:" + "c".repeat(64),
                    new VerifiedSourceBoundary.TopicInstances(
                        proof.commandsTopicId(), proof.eventsTopicId()),
                    new VerifiedSourceBoundary.OpenBarrierProof(
                        new long[5], proof.openBarriersSha256()))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fenced");
            transaction.rollback();
          }
          admin.deleteRecords(Map.of(
              new TopicPartition(COMMANDS, 0), RecordsToDelete.beforeOffset(1L)))
              .all().get(30, TimeUnit.SECONDS);
          assertThatThrownBy(() -> verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("retained");
        }
      }
    }

    @Test
    @Timeout(120)
    void crossPartitionRepeatedOpenBarrierIdentityFailsSourceProof() throws Exception {
      final Generation generation = new Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          admin.createTopics(List.of(
              new NewTopic(COMMANDS, 5, (short) 1),
              new NewTopic(EVENTS, 5, (short) 1)))
              .all().get(30, TimeUnit.SECONDS);
        }
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.ACKS_CONFIG, "all"))) {
          final String repeatedId = UUID.randomUUID().toString();
          for (int partition = 0; partition < 5; partition++) {
            final String id = partition < 2 ? repeatedId : UUID.randomUUID().toString();
            producer.send(new ProducerRecord<>(COMMANDS, partition,
                id.getBytes(StandardCharsets.UTF_8),
                SourceFixtures.openBarrier(generation, id, partition, IMAGE).toByteArray()))
                .get(30, TimeUnit.SECONDS);
          }
        }
        assertThatThrownBy(() -> new KafkaRetainedSourceVerifier().verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Duplicate Open Barrier");
      }
    }

    @Test
    @Timeout(150)
    void recreatingBothKafkaTopicsWithIdenticalBarrierBytesCannotRepinTheGeneration()
        throws Exception {
      final Generation generation = new Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          final var verifier = new KafkaRetainedSourceVerifier();
          final VerifiedSourceBoundary original =
              verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          final var database = PostgresTestDatabase.create("market-data-service");

          Flyway.configure().dataSource(database)
              .schemas("market_data").defaultSchema("market_data")
              .locations("classpath:db/migration/market-data-service")
              .createSchemas(false).load().migrate();
          final var ledger = new JdbcSourceLedger();
          try (var transaction = database.getConnection()) {
            transaction.setAutoCommit(false);
            ledger.pin(transaction, original);
            transaction.commit();
          }

          // Same names, offsets, source session, image and byte-identical Barriers;
          // only the broker-owned topic instances changed.
          admin.deleteTopics(List.of(COMMANDS, EVENTS)).all().get(30, TimeUnit.SECONDS);
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          final VerifiedSourceBoundary replaced =
              verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          try (var transaction = database.getConnection()) {
            transaction.setAutoCommit(false);
            assertThatThrownBy(() -> ledger.pin(transaction, replaced))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fenced");
            transaction.rollback();
          }
        }
      }
    }

    @Test
    @Timeout(180)
    void fiveNonemptyRetainedEventPrefixesMatchDurableDualHashesAndRejectCorruption()
        throws Exception {
      final Generation generation = new Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          final VerifiedSourceBoundary proof = new KafkaRetainedSourceVerifier().verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          final var database = PostgresTestDatabase.create("market-data-service");
          final var jdbc = new JdbcTemplate(database);

          Flyway.configure().dataSource(database)
              .schemas("market_data").defaultSchema("market_data")
              .locations("classpath:db/migration/market-data-service")
              .createSchemas(false).load().migrate();
          final var ledger = new JdbcSourceLedger();
          try (var tx = database.getConnection()) {
            tx.setAutoCommit(false);
            ledger.pin(tx, proof);
            tx.commit();
          }

          final byte[][] rawEvents = new byte[5][];
          try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
            for (int partition = 0; partition < 5; partition++) {
              rawEvents[partition] = SourceFixtures.finalRestedEvent(
                  generation, partition, 41 + partition, 0);
              final var envelope = FinalMatchingEventEnvelope.parse(rawEvents[partition]);
              final var metadata = producer.send(new ProducerRecord<>(EVENTS, partition,
                  envelope.eventIdBytes(), rawEvents[partition])).get(30, TimeUnit.SECONDS);
              assertThat(metadata.partition()).isEqualTo(partition);
              assertThat(metadata.offset()).isZero();
            }
            // Kafka physical offset one is not Matching source-command input offset 51.
            final byte[] suffix = SourceFixtures.finalRestedEvent(generation, 4, 51, 1);
            final var suffixEnvelope = FinalMatchingEventEnvelope.parse(suffix);
            assertThat(producer.send(new ProducerRecord<>(EVENTS, 4,
                suffixEnvelope.eventIdBytes(), suffix)).get(30, TimeUnit.SECONDS).offset())
                .isEqualTo(1);
          }

          try (var tx = database.getConnection()) {
            tx.setAutoCommit(false);
            for (int partition = 0; partition < 5; partition++) {
              final var envelope = FinalMatchingEventEnvelope.parse(rawEvents[partition]);
              FinalMatchingEventTransportValidator.requireKafkaRecord(
                  envelope.eventIdBytes(), partition, envelope, 5);
              assertThat(ledger.append(tx, new JdbcSourceLedger.SourceRecord(
                  generation,
                  new JdbcSourceLedger.PhysicalOffset(
                      partition, 0, envelope.event().getSourceInputOffset(), 100),
                  new JdbcSourceLedger.EventFingerprint(
                      envelope.eventIdBytes(), envelope.payloadSha256())))).isEqualTo(
                      JdbcSourceLedger.Outcome.APPENDED);
            }
            tx.commit();
          }
          final var verifier = new KafkaRetainedHistoryVerifier();
          verifier.verify(bootstrap, new DataSourceTransactionManager(database), SOURCE_TIMEOUT);
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM market_data.market_data_source_inbox", Integer.class))
              .isEqualTo(5);
          assertThat(jdbc.queryForObject(
              "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
                  + "WHERE partition_id=4", Long.class)).isEqualTo(1L);

          final byte[] originalProvenance = jdbc.queryForObject(
              "SELECT source_provenance_sha256 "
                  + "FROM market_data.market_data_partition_progress WHERE partition_id=0",
              (rows, index) -> rows.getBytes(1));
          jdbc.update("UPDATE market_data.market_data_partition_progress "
              + "SET source_provenance_sha256=? WHERE partition_id=0", new byte[32]);
          assertThatThrownBy(() -> verifier.verify(bootstrap, new DataSourceTransactionManager(database), SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class);
          jdbc.update("UPDATE market_data.market_data_partition_progress "
              + "SET source_provenance_sha256=? WHERE partition_id=0", originalProvenance);

          try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
            final byte[] extra = SourceFixtures.finalRestedEvent(generation, 0, 71, 1);
            assertThat(producer.send(new ProducerRecord<>(EVENTS, 0, new byte[32], extra))
                .get(30, TimeUnit.SECONDS).offset()).isEqualTo(1);
          }
          assertThatThrownBy(() -> verifier.verify(bootstrap, new DataSourceTransactionManager(database), SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class);

          admin.deleteRecords(Map.of(
              new TopicPartition(EVENTS, 2), RecordsToDelete.beforeOffset(1L)))
              .all().get(30, TimeUnit.SECONDS);
          assertThatThrownBy(() -> verifier.verify(bootstrap, new DataSourceTransactionManager(database), SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("truncated");
        }
      }
    }
  }

  private static final class SourceFixtures {
    private static List<List<String>> sourceRows(JdbcTemplate jdbc) {
      return List.of("market_data_generation", "market_data_partition_progress",
          "market_data_source_inbox",
          "market_data_order_book_entries", "market_data_instrument_latest").stream()
          .map(table -> jdbc.queryForList(
              "SELECT to_jsonb(row_data)::text FROM market_data."
                  + table + " row_data ORDER BY 1", String.class))
          .toList();
    }

    private static void publishEvent(KafkaProducer<byte[], byte[]> producer, byte[] raw,
        int partition, long offset) throws Exception {
      assertThat(producer.send(new ProducerRecord<>(EVENTS, partition,
          FinalMatchingEventEnvelope.parse(raw).eventIdBytes(), raw))
          .get(30, TimeUnit.SECONDS).offset()).isEqualTo(offset);
    }

    private static byte[] finalRestedEvent(
        Generation generation, int partition, long sourceInputOffset, int outputIndex) {
      final UUID commandId = UUID.nameUUIDFromBytes(
          ("nonempty-source-command:" + partition).getBytes(StandardCharsets.UTF_8));
      return MatchingEvent.newBuilder()
          .setSchemaVersion(1)
          .setEventId(ByteString.copyFrom(MatchingEventKey.encode(commandId, outputIndex)))
          .setTradingSessionId(generation.tradingSessionId())
          .setPartitionId(partition)
          .setSourceCommandId(commandId.toString())
          .setSourceInputOffset(sourceInputOffset)
          .setOutputIndex(outputIndex)
          .setArtifactIdentity(ArtifactIdentity.newBuilder()
              .setTradingDay(generation.artifactDay().toString())
              .setContentSha256(generation.artifactSha256()))
          .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion())
          .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
          .setOrderRested(OrderRested.newBuilder()
              .setOrderId(UUID.nameUUIDFromBytes(
                  ("resting-order:" + partition + ":" + outputIndex)
                      .getBytes(StandardCharsets.UTF_8)).toString())
              .setAccountId("0198a001-0000-7000-8000-000000000003")
              .setInstrument(VenueInstrument.newBuilder()
                  .setVenueMic("XTAI").setSymbol("2330"))
              .setSide(Side.SIDE_BUY)
              .setLeavesQuantityShares(100)
              .setRestingPriceUnits(1_000_000))
          .build()
          .toByteArray();
    }

    private static byte[] nonvisibleIocEvent(Generation generation, int partition, int index)
        throws Exception {
      final var event = MatchingEvent.parseFrom(
          finalRestedEvent(generation, partition, 100 + index, index));
      return event.toBuilder()
          .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
          .setOrderCancelled(OrderTerminal.newBuilder()
              .setOrderId(UUID.nameUUIDFromBytes(("unrested-ioc:" + partition + ":" + index)
                  .getBytes(StandardCharsets.UTF_8)).toString())
              .setAccountId("0198a001-0000-7000-8000-000000000003")
              .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
              .setSide(Side.SIDE_BUY)
              .setLeavesQuantityShares(1)
              .setReason(CancellationReason.CANCELLATION_REASON_IOC_REMAINDER))
          .build().toByteArray();
    }

    private static KafkaProducer<byte[], byte[]> sourceProducer(String bootstrap) {
      return new KafkaProducer<>(Map.of(
          ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
          ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
          ProducerConfig.ACKS_CONFIG, "all"));
    }

    private static void createSourceTopics(Admin admin) throws Exception {
      admin.createTopics(List.of(
          new NewTopic(COMMANDS, 5, (short) 1),
          new NewTopic(EVENTS, 5, (short) 1)))
          .all().get(30, TimeUnit.SECONDS);
    }

    private static void publishIdenticalBarriers(String bootstrap, Generation generation)
        throws Exception {
      try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
          ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
          ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
          ProducerConfig.ACKS_CONFIG, "all"))) {
        for (int partition = 0; partition < 5; partition++) {
          final String id = UUID.nameUUIDFromBytes(
              ("verified-recreated-barrier:" + partition).getBytes(StandardCharsets.UTF_8))
              .toString();
          producer.send(new ProducerRecord<>(COMMANDS, partition,
              id.getBytes(StandardCharsets.UTF_8),
              openBarrier(generation, id, partition, IMAGE).toByteArray()))
              .get(30, TimeUnit.SECONDS);
        }
      }
    }

    private static KafkaContainer isolatedKafka() {
      return new KafkaContainer("apache/kafka:4.4.0")
          .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
          .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
          .withStartupTimeout(Duration.ofSeconds(90))
          .withLabel("simplematch.issue", "282")
          .withLabel("simplematch.test", "market-data-source-startup");
    }

    private static MatchingCommand openBarrier(Generation generation, String id,
        int partition, String matchingImageDigest) {
      return MatchingCommand.newBuilder()
          .setHeader(CommandHeader.newBuilder()
              .setCommandId(id)
              .setTradingSessionId(generation.tradingSessionId())
              .setPartitionId(partition)
              .setArtifactIdentity(ArtifactIdentity.newBuilder()
                  .setTradingDay(generation.artifactDay().toString())
                  .setContentSha256(generation.artifactSha256()))
              .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion()))
          .setOpenBarrier(OpenBarrier.newBuilder()
              .setExpectedPartitionCount(5)
              .setEventSchemaVersion(1)
              .setMatchingImageDigest(matchingImageDigest))
          .build();
    }
  }
}
