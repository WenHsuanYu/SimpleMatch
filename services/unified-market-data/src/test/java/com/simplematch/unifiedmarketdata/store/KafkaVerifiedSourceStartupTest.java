package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CancellationReason;
import com.simplematch.contracts.matching.runtime.v1.CloseBarrier;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import com.zaxxer.hikari.HikariDataSource;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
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
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.awaitility.Awaitility;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.util.PSQLException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.kafka.KafkaContainer;

/** Actual Kafka 4.4.0 and PostgreSQL 18.4 startup, retention and durable generation proof. */
class KafkaVerifiedSourceStartupTest {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final String IMAGE = "sha256:" + "b".repeat(64);
  private static final Duration SOURCE_TIMEOUT = Duration.ofSeconds(15);

  @Test
  @Timeout(180)
  void transactionalVisibleHistorySurvivesColdRestartWithoutApplyingAbortedEvents(
      @TempDir Path directory)
      throws Exception {
    final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var database = fixture.openMigratedRuntimePool(fixture.jdbcDsn(Principal.UNIFIED_RUNTIME));
        var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        SourceFixtures.createSourceTopics(admin);
        SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
      }
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
      try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
          ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
          ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
          ProducerConfig.TRANSACTIONAL_ID_CONFIG, "unified-visible-history"))) {
        producer.initTransactions();
        producer.beginTransaction();
        SourceFixtures.publishRebuildEvent(producer,
            SourceFixtures.finalRestedEvent(generation, 3, 41, 0), 3, 0);
        SourceFixtures.publishRebuildEvent(producer,
            SourceFixtures.finalRestedEvent(generation, 2, 41, 0), 2, 0);
        producer.abortTransaction();
        producer.beginTransaction();
        SourceFixtures.publishRebuildEvent(producer,
            SourceFixtures.finalRestedEvent(generation, 3, 42, 1), 3, 2);
        producer.commitTransaction();
        producer.beginTransaction();
        SourceFixtures.publishRebuildEvent(producer,
            SourceFixtures.finalRestedEvent(generation, 3, 43, 2), 3, 4);
        producer.commitTransaction();
      }
      final var jdbc = new JdbcTemplate(database);
      assertUnprovedSkippedRecordRejected(bootstrap, database, generation, jdbc);
      try (var subscriptions = new UnifiedSnapshotSubscriptions(4, 2, List::of);
          var reader = new UnifiedKafkaSourceReader(bootstrap, "unified-visible-history",
              database, generation, SOURCE_TIMEOUT, subscriptions)) {
        reader.start();
        int applied = 0;
        for (int attempt = 0; attempt < 30 && applied < 2; attempt++) {
          applied += reader.pollAndApply(Duration.ofMillis(500));
        }
        assertThat(applied).isEqualTo(2);
      }
      assertThat(jdbc.queryForList(
          "SELECT offset_value FROM unified_market_data.unified_source_inbox "
              + "WHERE partition_id=3 ORDER BY offset_value", Long.class))
          .containsExactly(2L, 4L);
      assertThat(jdbc.queryForObject(
          "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
              + "WHERE partition_id=3", Long.class)).isEqualTo(5L);
      assertThat(jdbc.queryForObject(
          "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
              + "WHERE partition_id=2", Long.class)).isZero();
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_source_inbox", Integer.class))
          .isEqualTo(2);
      assertThat(jdbc.queryForList(
          "SELECT order_id::text FROM unified_market_data.unified_order_book_entries",
          String.class)).containsExactlyInAnyOrder(
              MatchingEvent.parseFrom(SourceFixtures.finalRestedEvent(generation, 3, 42, 1))
                  .getOrderRested().getOrderId(),
              MatchingEvent.parseFrom(SourceFixtures.finalRestedEvent(generation, 3, 43, 2))
                  .getOrderRested().getOrderId());
      new KafkaRetainedHistoryVerifier().verify(bootstrap, database, SOURCE_TIMEOUT);
      try (var subscriptions = new UnifiedSnapshotSubscriptions(4, 2, List::of);
          var reader = new UnifiedKafkaSourceReader(bootstrap, "unified-visible-history",
              database, generation, SOURCE_TIMEOUT, subscriptions)) {
        reader.start();
        boolean verified = false;
        for (int attempt = 0; attempt < 30 && !verified; attempt++) {
          verified = reader.prepareVerifiedAssignment(Duration.ofMillis(500));
        }
        assertThat(verified).isTrue();
        assertThat(reader.pollAndApply(Duration.ofMillis(500))).isZero();
      }
      assertSparseRebuild(fixture, bootstrap, generation, jdbc, directory);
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
      final var delivery = new UnifiedSourceDelivery(database, generation,
          new UnifiedBookApplication());
      assertThatThrownBy(() -> delivery.deliver(observed.getFirst(),
          () -> {
            throw new AssertionError("Unproved record must not be acknowledged");
          }))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("source offset gap");
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_source_inbox", Integer.class))
          .isZero();
    }
  }

  private static void assertSparseRebuild(UnifiedMarketDataTestDatabase fixture, String bootstrap,
      Generation generation, JdbcTemplate jdbc, Path directory) throws Exception {
    final String bookQuery = "SELECT (to_jsonb(row_data)-'generation_id')::text "
        + "FROM unified_market_data.unified_order_book_entries row_data ORDER BY 1";
    final String latestQuery = "SELECT (to_jsonb(row_data)-'generation_id')::text "
        + "FROM unified_market_data.unified_instrument_latest row_data ORDER BY 1";
    final var beforeBook = jdbc.queryForList(bookQuery, String.class);
    final var beforeLatest = jdbc.queryForList(latestQuery, String.class);
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      final var offsets = admin.listConsumerGroupOffsets("unified-visible-history")
          .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
      assertThat(offsets.get(new TopicPartition(EVENTS, 3)).offset()).isEqualTo(5);
      assertThat(offsets).doesNotContainKey(new TopicPartition(EVENTS, 2));
      final var evidence = UnifiedGenerationRebuild.rebuildConfirmed(fixture.migratorSource(),
          bootstrap, SOURCE_TIMEOUT, directory, 65536, Duration.ofSeconds(30),
          RebuildChecks.rebuildTarget(fixture, generation));
      assertThat(evidence.records()).isEqualTo(2);
      assertThat(evidence.generation().id()).isNotEqualTo(generation.id());
      assertThat(jdbc.queryForList(bookQuery, String.class)).isEqualTo(beforeBook);
      assertThat(jdbc.queryForList(latestQuery, String.class)).isEqualTo(beforeLatest);
      assertThat(admin.listConsumerGroupOffsets("unified-visible-history")
          .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)).isEqualTo(offsets);
      try (var files = Files.list(directory)) {
        assertThat(files.count()).isZero();
      }
    }
  }

  @Test
  @Timeout(180)
  void freshGenerationRejectsAnUnresolvedTransactionAtOffsetZero() throws Exception {
    final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var database = fixture.openMigratedRuntimePool(fixture.jdbcDsn(Principal.UNIFIED_RUNTIME));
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
          ProducerConfig.TRANSACTIONAL_ID_CONFIG, "unified-unresolved-fresh-history"))) {
        producer.initTransactions();
        producer.beginTransaction();
        try {
          SourceFixtures.publishRebuildEvent(producer,
              SourceFixtures.finalRestedEvent(generation, 3, 41, 0), 3, 0);
          assertThatThrownBy(() -> UnifiedSourceStartup.verifyOrPin(
              bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("empty matching.events");
          assertThat(new JdbcTemplate(database).queryForObject(
              "SELECT count(*) FROM unified_market_data.unified_generation", Integer.class))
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
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var database = fixture.openMigratedRuntimePool(fixture.jdbcDsn(Principal.UNIFIED_RUNTIME));
        var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        SourceFixtures.createSourceTopics(admin);
        SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
      }
      final var jdbc = new JdbcTemplate(database);
      try (var pooled = database.getConnection();
          var direct = database.getDataSource().getConnection()) {
        UnifiedMarketDataApplication.requireRuntimePrincipal(pooled);
        UnifiedMarketDataApplication.requireRuntimePrincipal(direct);
        assertThat(pooled.getCatalog()).isEqualTo(direct.getCatalog());
      }
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);

      final byte[] raw = SourceFixtures.finalRestedEvent(generation, 3, 43, 0);
      try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
        assertThat(producer.send(new ProducerRecord<>(EVENTS, 3,
            FinalMatchingEventEnvelope.parse(raw).eventIdBytes(), raw))
            .get(30, TimeUnit.SECONDS).offset()).isZero();
      }
      final var source = new UnifiedMarketDataRuntime.Source(
          bootstrap, "unified-absent-tls", generation, IMAGE, SOURCE_TIMEOUT);
      final var missing = directory.resolve("missing-identity.pem");
      final var listener = new UnifiedMarketDataRuntime.Listener(
          0, missing, missing, missing, 4, 2);
      assertThatThrownBy(() -> UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofSeconds(60)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("before authenticated gRPC");
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_source_inbox",
          Integer.class)).isZero();
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_order_book_entries",
          Integer.class)).isZero();
      assertThat(jdbc.queryForObject(
          "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
              + "WHERE partition_id=3", Long.class)).isZero();
      try (var inspector = new KafkaConsumer<byte[], byte[]>(Map.of(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ConsumerConfig.GROUP_ID_CONFIG, "unified-absent-tls",
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
        assertThat(inspector.committed(Set.of(new TopicPartition(EVENTS, 3)))
            .get(new TopicPartition(EVENTS, 3))).isNull();
      }
      try (var subscriptions = new UnifiedSnapshotSubscriptions(4, 2, List::of);
          var reader = new UnifiedKafkaSourceReader(bootstrap,
              "unified-backlog-prepare", database, generation, SOURCE_TIMEOUT, subscriptions)) {
        reader.start();
        boolean verified = false;
        for (int attempt = 0; attempt < 30 && !verified; attempt++) {
          verified = reader.prepareVerifiedAssignment(Duration.ofMillis(500));
        }
        assertThat(verified).isTrue();
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM unified_market_data.unified_source_inbox",
            Integer.class)).isZero();
        assertThat(jdbc.queryForObject(
            "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
                + "WHERE partition_id=3", Long.class)).isZero();
        int applied = 0;
        for (int attempt = 0; attempt < 30 && applied == 0; attempt++) {
          applied += reader.pollAndApply(Duration.ofMillis(500));
        }
        assertThat(applied).isEqualTo(1);
        assertThat(jdbc.queryForObject(
            "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
                + "WHERE partition_id=3", Long.class)).isEqualTo(1);
      }
    }
  }

  @Test
  @Timeout(120)
  void contendedFreshGenerationPinTimesOutWithoutDurablePartialState() throws Exception {
    final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        SourceFixtures.createSourceTopics(admin);
        SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
      }
      final var database = PostgresTestDatabase.create("unified-market-data");
      final var jdbc = new JdbcTemplate(database);
      jdbc.execute("CREATE SCHEMA unified_market_data");
      Flyway.configure().dataSource(database).schemas("unified_market_data")
          .defaultSchema("unified_market_data")
          .locations("classpath:db/migration/unified-market-data")
          .createSchemas(false).baselineOnMigrate(false).load().migrate();
      try (var blocker = database.getConnection()) {
        blocker.setAutoCommit(false);
        try (var lock = blocker.createStatement()) {
          // SHARE permits the initial SELECT but blocks the fresh generation INSERT.
          lock.execute("LOCK TABLE unified_market_data.unified_generation IN SHARE MODE");
        }
        final var completed = new CompletableFuture<Throwable>();
        final var starter = Thread.ofVirtual().start(() -> {
          try {
            UnifiedSourceStartup.verifyOrPin(
                bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
            completed.complete(null);
          } catch (Throwable failure) {
            completed.complete(failure);
          }
        });
        try {
          assertThat(completed.get(25, TimeUnit.SECONDS))
              .isInstanceOf(SQLException.class)
              .satisfies(failure -> assertThat(((SQLException) failure).getSQLState())
                  .isEqualTo("55P03"));
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM unified_market_data.unified_generation", Integer.class))
              .isZero();
        } finally {
          blocker.rollback();
          starter.join(5_000);
          assertThat(starter.isAlive()).isFalse();
        }
      }
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_generation", Integer.class))
          .isEqualTo(1);
    }
  }

  @Test
  @Timeout(180)
  void liveRuntimeVerifiesFivePartitionsBeforeOpeningMutualTlsAndStopsWithItsReader(
      @TempDir Path directory) throws Exception {
    final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var database = fixture.openMigratedRuntimePool(fixture.uriDsn(Principal.UNIFIED_RUNTIME));
        var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        SourceFixtures.createSourceTopics(admin);
      }
      final var jdbc = new JdbcTemplate(database);
      try (var pooled = database.getConnection();
          var direct = database.getDataSource().getConnection()) {
        UnifiedMarketDataApplication.requireRuntimePrincipal(pooled);
        UnifiedMarketDataApplication.requireRuntimePrincipal(direct);
        assertThat(pooled.getCatalog()).isEqualTo(direct.getCatalog());
      }
      final var serverIdentity = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
      final var clientIdentity = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
      final var source = new UnifiedMarketDataRuntime.Source(
          bootstrap, "unified-live-runtime", generation, IMAGE, SOURCE_TIMEOUT);
      final var listener = new UnifiedMarketDataRuntime.Listener(0,
          serverIdentity.certificate(), serverIdentity.privateKey(),
          clientIdentity.certificate(), 4, 2);
      final long cancelledAt = System.nanoTime();
      assertThatThrownBy(() -> UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofMillis(200)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("before authenticated gRPC");
      assertThat(Duration.ofNanos(System.nanoTime() - cancelledAt))
          .isLessThan(Duration.ofSeconds(5));
      assertThatThrownBy(() -> UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofSeconds(30)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("before authenticated gRPC");
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_generation",
          Integer.class)).isZero();
      SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
      RuntimeChecks.assertCompetingWriterAndRevocation(source, listener, database,
          serverIdentity, clientIdentity, jdbc);
      RuntimeChecks.assertSameGenerationQuiescence(source, listener, database,
          serverIdentity, clientIdentity, jdbc);
      RuntimeChecks.assertOwnershipLoss(source, listener, database, jdbc);
    }
  }

  @Test
  @Timeout(120)
  void fatalErrorAfterListenerReadinessMustNotReportCleanRuntimeTermination(
      @TempDir Path directory) throws Exception {
    final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var database = fixture.openMigratedRuntimePool(fixture.jdbcDsn(Principal.UNIFIED_RUNTIME));
        var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        SourceFixtures.createSourceTopics(admin);
        SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
      }
      final var errorOnCheckout = new AtomicBoolean();
      try (var injectedPool = new HikariDataSource() {
        @Override
        public DataSource getDataSource() {
          return database.getDataSource();
        }

        @Override
        public Connection getConnection() throws SQLException {
          if (errorOnCheckout.get()) {
            throw new AssertionError("injected fatal PostgreSQL checkout");
          }
          return database.getConnection();
        }
      }) {
        final var server = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
        final var client = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
        final var source = new UnifiedMarketDataRuntime.Source(
            bootstrap, "unified-fatal-error", generation, IMAGE, SOURCE_TIMEOUT);
        final var listener = new UnifiedMarketDataRuntime.Listener(0, server.certificate(),
            server.privateKey(), client.certificate(), 4, 2);
        try (var runtime = UnifiedMarketDataRuntime.start(
            source, listener, injectedPool, Duration.ofSeconds(60));
            var producer = SourceFixtures.sourceProducer(bootstrap)) {
          errorOnCheckout.set(true);
          SourceFixtures.publishRebuildEvent(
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
              .hasCauseInstanceOf(AssertionError.class);
          assertThatThrownBy(runtime::quiesceForRebuild)
              .isInstanceOf(IllegalStateException.class).hasMessageContaining("quiescence");
        }
      }
    }
  }

  @Test
  @Timeout(180)
  void realKafkaCommitAfterDurablePostgresAndCrashBeforeAckReplaysWithoutBookDuplication()
      throws Exception {
    final Generation generation = new Generation(
        UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
        "a".repeat(64), "stable-least-loaded-v1");
    try (var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        SourceFixtures.createSourceTopics(admin);
        SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
      }
      final var database = PostgresTestDatabase.create("unified-market-data");
      final var jdbc = new JdbcTemplate(database);
      jdbc.execute("CREATE SCHEMA unified_market_data");
      Flyway.configure().dataSource(database).schemas("unified_market_data")
          .defaultSchema("unified_market_data")
          .locations("classpath:db/migration/unified-market-data")
          .createSchemas(false).baselineOnMigrate(false).load().migrate();
      // The startup Interface performs proof and fresh pinning before a source can be ACKed.
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
      assertThatThrownBy(() -> UnifiedSourceStartup.verifyOrPin(bootstrap, database,
          generation, "sha256:" + "c".repeat(64), SOURCE_TIMEOUT))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Matching image");

      final int partition = 3;
      final byte[] raw = SourceFixtures.finalRestedEvent(generation, partition, 43, 0);
      final var eventId = FinalMatchingEventEnvelope.parse(raw).eventIdBytes();
      try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
        assertThat(producer.send(new ProducerRecord<>(EVENTS, partition, eventId, raw))
            .get(30, TimeUnit.SECONDS).offset()).isZero();
      }
      final var topicPartition = new TopicPartition(EVENTS, partition);
      RuntimeChecks.assertCrashBeforeAck(bootstrap, database, generation, jdbc, topicPartition);
      // Simulated process loss after PG commit and before Kafka ACK. A second
      // source event must not be skipped while the reader reconciles offsets.
      final byte[] next = SourceFixtures.finalRestedEvent(generation, partition, 44, 1);
      try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
        assertThat(producer.send(new ProducerRecord<>(EVENTS, partition,
            FinalMatchingEventEnvelope.parse(next).eventIdBytes(), next))
            .get(30, TimeUnit.SECONDS).offset()).isEqualTo(1);
      }
      // On restart, nonempty retained Kafka history must be proved against the same PG pin.
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
      RuntimeChecks.assertReplayPublishesLatest(bootstrap, database, generation);
      try (var inspector = new KafkaConsumer<byte[], byte[]>(Map.of(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ConsumerConfig.GROUP_ID_CONFIG, "unified-source-ack-regression",
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
        assertThat(inspector.committed(Set.of(topicPartition)).get(topicPartition)
            .offset()).isEqualTo(2);
      }
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_order_book_entries",
          Integer.class)).isEqualTo(2);
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_source_inbox",
          Integer.class)).isEqualTo(2);
      // No PG checkpoint + nonempty retained Kafka cannot invent a new source baseline.
      final var unpinned = PostgresTestDatabase.create("unified-market-data");
      final var unpinnedJdbc = new JdbcTemplate(unpinned);
      unpinnedJdbc.execute("CREATE SCHEMA unified_market_data");
      Flyway.configure().dataSource(unpinned).schemas("unified_market_data")
          .defaultSchema("unified_market_data")
          .locations("classpath:db/migration/unified-market-data")
          .createSchemas(false).baselineOnMigrate(false).load().migrate();
      assertThatThrownBy(() -> UnifiedSourceStartup.verifyOrPin(
          bootstrap, unpinned, generation, IMAGE, SOURCE_TIMEOUT))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("empty matching.events");
      assertThat(unpinnedJdbc.queryForObject(
          "SELECT count(*) FROM unified_market_data.unified_generation",
          Integer.class)).isZero();
    }
  }

  @Test
  @Timeout(240)
  void stoppedRuntimeRebuildsRetainedBookAtomicallyWithoutAcknowledgingKafka(
      @TempDir Path directory) throws Exception {
    final var original = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var database = fixture.openMigratedRuntimePool(fixture.uriDsn(Principal.UNIFIED_RUNTIME));
        var kafka = SourceFixtures.isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      final var migrator = fixture.migratorSource();
      final var jdbc = new JdbcTemplate(database);
      final var source = new UnifiedMarketDataRuntime.Source(
          bootstrap, "unified-rebuild-runtime", original, IMAGE, SOURCE_TIMEOUT);
      final var target = RebuildChecks.rebuildTarget(fixture, original);
      final var environment = RebuildChecks.rebuildEnvironment(fixture, original, bootstrap);
      final var ownership = fixture.ownership();
      final var confirmation = "rebuild "
          + ownership.database() + " " + ownership.systemIdentifier()
          + " " + original.id() + "\n";
      final var server = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
      final var client = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
      final var listener = new UnifiedMarketDataRuntime.Listener(0, server.certificate(),
          server.privateKey(), client.certificate(), 8, 2);
      final var request = SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build();
      final var replayDirectory = Files.createDirectory(directory.resolve("replay"));
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
          var producer = SourceFixtures.sourceProducer(bootstrap)) {
        SourceFixtures.createSourceTopics(admin);
        SourceFixtures.publishIdenticalBarriers(bootstrap, original);
        final var session = new RebuildRuntime(source, listener, database, server, client, request);
        RebuildChecks.assertActiveRuntimeStops(session, producer, admin, environment, confirmation);
        final var committed = admin.listConsumerGroupOffsets(source.groupId())
            .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
        final var beforeRebuild = SourceFixtures.rebuildSourceRows(jdbc);
        RebuildFailures.assertRejectedTargets(fixture, database, jdbc, environment, confirmation,
            bootstrap, replayDirectory, target, beforeRebuild);
        RebuildChecks.publishRetainedBacklog(producer, original);
        final var unrelatedGroup = "unified-rebuild-critical-offset-sentinel";
        final var unrelatedOffsets = Map.of(new TopicPartition(EVENTS, 0), new OffsetAndMetadata(1),
            new TopicPartition(EVENTS, 3), new OffsetAndMetadata(1));
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ConsumerConfig.GROUP_ID_CONFIG, unrelatedGroup,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
          consumer.assign(unrelatedOffsets.keySet());
          consumer.commitSync(unrelatedOffsets);
        }
        assertThat(admin.listConsumerGroupOffsets(unrelatedGroup).partitionsToOffsetAndMetadata()
            .get(30, TimeUnit.SECONDS)).isEqualTo(unrelatedOffsets);
        RebuildFailures.assertTimeoutAndCleanupRollback(migrator, bootstrap, replayDirectory,
            jdbc, beforeRebuild, target);
        assertThat(admin.listConsumerGroupOffsets(source.groupId()).partitionsToOffsetAndMetadata()
            .get(30, TimeUnit.SECONDS)).isEqualTo(committed);
        assertThat(admin.listConsumerGroupOffsets(unrelatedGroup).partitionsToOffsetAndMetadata()
            .get(30, TimeUnit.SECONDS)).isEqualTo(unrelatedOffsets);
        try (var files = Files.list(replayDirectory)) {
          assertThat(files.count()).isZero();
        }
        final var replacement = RebuildChecks.rebuildAndReconnect(session, admin, committed,
            jdbc, environment, confirmation);
        final var persistedAfterOutputFailure = RebuildFailures.assertLostResultOutput(
            fixture, original, replacement, bootstrap, jdbc);
        RebuildFailures.assertLateReplayRollback(producer, original, migrator, bootstrap,
            replayDirectory, fixture, persistedAfterOutputFailure, jdbc);
        assertThat(admin.listConsumerGroupOffsets(source.groupId()).partitionsToOffsetAndMetadata()
            .get(30, TimeUnit.SECONDS)).isEqualTo(committed);
        assertThat(admin.listConsumerGroupOffsets(unrelatedGroup).partitionsToOffsetAndMetadata()
            .get(30, TimeUnit.SECONDS)).isEqualTo(unrelatedOffsets);
        try (var files = Files.list(replayDirectory)) {
          assertThat(files.count()).isZero();
        }
      }
    }
  }

  private record RebuildRuntime(UnifiedMarketDataRuntime.Source source,
                                UnifiedMarketDataRuntime.Listener listener,
                                HikariDataSource database, DisposableGrpcIdentity server,
                                DisposableGrpcIdentity client,
                                SubscribeMarketDataRequest request) {}

  private static final class RuntimeChecks {
    private static void assertCompetingWriterAndRevocation(UnifiedMarketDataRuntime.Source source,
        UnifiedMarketDataRuntime.Listener listener, HikariDataSource database,
        DisposableGrpcIdentity serverIdentity, DisposableGrpcIdentity clientIdentity,
        JdbcTemplate jdbc) throws Exception {
      final var bootstrap = source.bootstrap();
      final var generation = source.generation();
      try (var runtime = UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofSeconds(60))) {
        // A distinct Kafka group is not permission to start another Unified runtime
        // against the same database. The lifetime ownership gate precedes source startup.
        final var competingSource = new UnifiedMarketDataRuntime.Source(
            bootstrap, "unified-competing-runtime", generation, IMAGE, SOURCE_TIMEOUT);
        assertThatThrownBy(() -> {
          try (var competing = UnifiedMarketDataRuntime.start(
              competingSource, listener, database, Duration.ofSeconds(30))) {
            assertThat(competing.port()).isPositive();
          }
        }).isInstanceOf(IllegalStateException.class)
            .hasRootCauseMessage("Unified runtime or operator already owns this database");
        final var channel = NettyChannelBuilder.forAddress("localhost", runtime.port())
            .sslContext(GrpcSslContexts.forClient()
                .trustManager(serverIdentity.certificate().toFile())
                .keyManager(clientIdentity.certificate().toFile(),
                    clientIdentity.privateKey().toFile()).build())
            .build();
        try {
          final var observed = new ArrayBlockingQueue<MarketDataSnapshot>(2);
          final var error = new ArrayBlockingQueue<Throwable>(1);
          MarketDataServiceGrpc.newStub(channel).subscribeMarketDataSnapshots(
              SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build(),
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
              "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
                  + "WHERE partition_id=3", Long.class)).isEqualTo(1);
          // A second group member cannot split the sole service writer into partial ownership.
          try (var intruder = new KafkaConsumer<byte[], byte[]>(Map.of(
              ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
              ConsumerConfig.GROUP_ID_CONFIG, "unified-live-runtime",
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
            assertThatThrownBy(runtime::quiesceForRebuild)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("quiescence");
          }
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }

    private static void assertSameGenerationQuiescence(UnifiedMarketDataRuntime.Source source,
        UnifiedMarketDataRuntime.Listener listener, HikariDataSource database,
        DisposableGrpcIdentity serverIdentity, DisposableGrpcIdentity clientIdentity,
        JdbcTemplate jdbc) throws Exception {
      // A healthy restart is still the same generation; operator quiescence must close
      // an authenticated active stream and the sole writer before authorizing replacement.
      try (var runtime = UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofSeconds(60))) {
        final var channel = NettyChannelBuilder.forAddress("localhost", runtime.port())
            .sslContext(GrpcSslContexts.forClient()
                .trustManager(serverIdentity.certificate().toFile())
                .keyManager(clientIdentity.certificate().toFile(),
                    clientIdentity.privateKey().toFile()).build())
            .build();
        try {
          final var request = SubscribeMarketDataRequest.newBuilder()
              .addSymbols("XTAI:2330").build();
          final var stream = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(20, TimeUnit.SECONDS).subscribeMarketDataSnapshots(request);
          assertThat(stream.next().getInstrumentSequence()).isEqualTo(1);
          final var before = SourceFixtures.rebuildSourceRows(jdbc);
          runtime.quiesceForRebuild();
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
          assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(before);
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }

    private static void assertOwnershipLoss(UnifiedMarketDataRuntime.Source source,
        UnifiedMarketDataRuntime.Listener listener, HikariDataSource database,
        JdbcTemplate jdbc) throws Exception {
      // Lose exactly the ownership session in this test-owned database. A released
      // database lock must not be mistaken for a clean termination of the runtime.
      try (var runtime = UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofSeconds(60))) {
        final var ownedSessions = jdbc.queryForList(
            """
            SELECT pid FROM pg_locks
            WHERE locktype='advisory' AND granted
              AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            """, Integer.class);
        assertThat(ownedSessions).hasSize(1);
        assertThat(jdbc.queryForObject("SELECT pg_terminate_backend(?)", Boolean.class,
            ownedSessions.getFirst())).isTrue();
        final var terminated = CompletableFuture.runAsync(() -> {
          try {
            runtime.awaitTermination();
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
          }
        });
        assertThatThrownBy(() -> terminated.get(10, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .hasRootCauseMessage("Unified runtime ownership session was lost");
        assertThatThrownBy(runtime::quiesceForRebuild)
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("quiescence");
      }
    }

    private static void assertCrashBeforeAck(String bootstrap, DataSource database,
        Generation generation, JdbcTemplate jdbc, TopicPartition topicPartition) throws Exception {
      try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ConsumerConfig.GROUP_ID_CONFIG, "unified-source-ack-regression",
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
        final var delivery = new UnifiedSourceDelivery(database, generation,
            new UnifiedBookApplication());
        final var retained = record;
        final var attempted = new AtomicReference<MarketDataSnapshot>();
        assertThatThrownBy(() -> delivery.deliver(retained, attempted::set, () -> {
          assertThat(attempted.get()).isNotNull();
          assertThat(attempted.get().getInstrumentSequence()).isEqualTo(1);
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM unified_market_data.unified_order_book_entries",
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
      try (var subscriptions = new UnifiedSnapshotSubscriptions(4, 2,
              new UnifiedCommittedSnapshots(database, generation)::load);
          var reader = new UnifiedKafkaSourceReader(bootstrap,
              "unified-source-ack-regression", database, generation, SOURCE_TIMEOUT,
              subscriptions)) {
        final var server = ServerBuilder.forPort(0)
            .addService(new UnifiedMarketDataGrpcService(subscriptions)).build().start();
        final var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort())
            .usePlaintext().build();
        try {
          MarketDataServiceGrpc.newStub(channel).subscribeMarketDataSnapshots(
              SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build(),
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

  private static final class RebuildChecks {
    private static void assertActiveRuntimeStops(RebuildRuntime session,
        KafkaProducer<byte[], byte[]> producer, Admin admin, Map<String, String> environment,
        String confirmation) throws Exception {
      try (var runtime = UnifiedMarketDataRuntime.start(
          session.source(), session.listener(), session.database(), Duration.ofSeconds(60))) {
        final var channel = authenticatedChannel(
            runtime, session.server(), session.client());
        try {
          final var stream = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(session.request());
          SourceFixtures.publishRebuildEvent(producer,
              SourceFixtures.finalRestedEvent(session.source().generation(), 3, 43, 0), 3, 0);
          assertThat(stream.next().getBids(0).getQuantityShares()).isEqualTo(100);
          Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
              assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
                  .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS))
                  .containsEntry(new TopicPartition(EVENTS, 3), new OffsetAndMetadata(1)));
          try (var output = new PrintStream(new ByteArrayOutputStream())) {
            assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
                environment, new StringReader(confirmation), output))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already owns");
          }
          runtime.quiesceForRebuild();
          runtime.awaitTermination();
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
        SourceFixtures.publishRebuildEvent(
            producer, payload.toByteArray(), partition, sameInstrument ? 1 : 0);
      }
      // Retained, nonvisible IOC terminal events advance every physical partition
      // without changing any visible Book. They exercise replay beyond the short
      // all-visible fixture without inventing an oversized production benchmark.
      for (int partition = 0; partition < 5; partition++) {
        for (int index = partition == 3 ? 2 : 1; index < (partition == 3 ? 7 : 6);
            index++) {
          SourceFixtures.publishRebuildEvent(producer,
              SourceFixtures.nonvisibleIocEvent(original, partition, index), partition, index);
        }
      }
    }

    private static Generation rebuildAndReconnect(RebuildRuntime session, Admin admin,
        Map<TopicPartition, OffsetAndMetadata> committed, JdbcTemplate jdbc,
        Map<String, String> environment, String confirmation) throws Exception {
      final var original = session.source().generation();
      final var outputBytes = new ByteArrayOutputStream();
      try (var output = new PrintStream(outputBytes)) {
        UnifiedMarketDataApplication.run(new String[]{"rebuild"}, environment,
            new StringReader(confirmation), output);
      }
      final var replacement = new Generation(jdbc.queryForObject(
          "SELECT generation_id FROM unified_market_data.unified_generation", UUID.class),
          original.tradingSessionId(), original.artifactDay(), original.artifactSha256(),
          original.routingAlgorithmVersion());
      assertThat(outputBytes.toString(StandardCharsets.UTF_8))
          .contains("new_generation=" + replacement.id())
          .contains("records=31 bytes=").contains("proof_ms=").contains("replay_ms=");
      assertThat(replacement.id()).isNotEqualTo(original.id());
      assertThat(replacement.tradingSessionId()).isEqualTo(original.tradingSessionId());
      assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
          .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)).isEqualTo(committed);
      assertThatThrownBy(() -> new UnifiedCommittedSnapshots(session.database(), original).load())
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("generation");
      try (var transaction = session.database().getConnection()) {
        transaction.setAutoCommit(false);
        try {
          final var book = new UnifiedBookApplication();
          final byte[] raw = SourceFixtures.finalRestedEvent(original, 3, 43, 0);
          assertThatThrownBy(() -> book.apply(transaction, book.validate(
              FinalMatchingEventEnvelope.parse(raw).eventIdBytes(), raw, 3, 0, 100, original)))
              .isInstanceOf(IllegalStateException.class).hasMessageContaining("fenced");
        } finally {
          transaction.rollback();
        }
      }
      assertThat(jdbc.queryForObject("SELECT count(*) FROM "
          + "unified_market_data.unified_source_inbox", Integer.class)).isEqualTo(31);
      assertThat(new UnifiedCommittedSnapshots(session.database(), replacement).load()).hasSize(5);
      final var rebuiltSource = new UnifiedMarketDataRuntime.Source(
          session.source().bootstrap(), session.source().groupId(), replacement,
          IMAGE, SOURCE_TIMEOUT);
      try (var runtime = UnifiedMarketDataRuntime.start(
          rebuiltSource, session.listener(), session.database(), Duration.ofSeconds(60))) {
        final var channel = authenticatedChannel(
            runtime, session.server(), session.client());
        try {
          final var latest = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(20, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(session.request()).next();
          assertThat(latest.getInstrumentSequence()).isEqualTo(2);
          assertThat(latest.getBids(0).getQuantityShares()).isEqualTo(200);
          runtime.quiesceForRebuild();
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
      assertThat(admin.listConsumerGroupOffsets(session.source().groupId())
          .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)).isEqualTo(committed);
      return replacement;
    }

    private static UnifiedGenerationRebuild.Target rebuildTarget(
        UnifiedMarketDataTestDatabase fixture, Generation generation) {
      final var ownership = fixture.ownership();
      return new UnifiedGenerationRebuild.Target(ownership.runId(), ownership.database(),
          ownership.systemIdentifier(), generation, IMAGE);
    }

    private static ManagedChannel authenticatedChannel(UnifiedMarketDataRuntime runtime,
        DisposableGrpcIdentity server, DisposableGrpcIdentity client) throws Exception {
      return NettyChannelBuilder.forAddress("localhost", runtime.port())
          .sslContext(GrpcSslContexts.forClient().trustManager(server.certificate().toFile())
              .keyManager(client.certificate().toFile(), client.privateKey().toFile()).build())
          .build();
    }

    private static Map<String, String> rebuildEnvironment(
        UnifiedMarketDataTestDatabase fixture, Generation generation, String bootstrap) {
      final var ownership = fixture.ownership();
      return Map.ofEntries(
          Map.entry("SPRING_PROFILES_ACTIVE", "local"),
          Map.entry("SIMPLEMATCH_POSTGRES_DSN", fixture.jdbcDsn(Principal.UNIFIED_MIGRATOR)),
          Map.entry("SIMPLEMATCH_BOOTSTRAP_RUN_ID", ownership.runId().toString()),
          Map.entry("SIMPLEMATCH_BOOTSTRAP_DATABASE", ownership.database()),
          Map.entry("SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER", ownership.systemIdentifier()),
          Map.entry("SIMPLEMATCH_UNIFIED_GENERATION_ID", generation.id().toString()),
          Map.entry("SIMPLEMATCH_TRADING_SESSION_ID", generation.tradingSessionId()),
          Map.entry("SIMPLEMATCH_TRADING_DAY", generation.artifactDay().toString()),
          Map.entry("SIMPLEMATCH_MARKET_REFERENCE_SHA256", generation.artifactSha256()),
          Map.entry("SIMPLEMATCH_ROUTING_ALGORITHM_VERSION", generation.routingAlgorithmVersion()),
          Map.entry("SIMPLEMATCH_MATCHING_IMAGE_DIGEST", IMAGE),
          Map.entry("SIMPLEMATCH_UNIFIED_KAFKA_BOOTSTRAP", bootstrap),
          Map.entry("SIMPLEMATCH_UNIFIED_KAFKA_GROUP_ID", "unified-rebuild-runtime"));
    }
  }

  private static final class RebuildFailures {
    private static void assertRejectedTargets(UnifiedMarketDataTestDatabase fixture,
        HikariDataSource database, JdbcTemplate jdbc, Map<String, String> environment,
        String confirmation, String bootstrap, Path replayDirectory,
        UnifiedGenerationRebuild.Target target, List<List<String>> beforeRebuild)
        throws Exception {
      try (var output = new PrintStream(new ByteArrayOutputStream())) {
        assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
            environment, new StringReader("reject\n"), output))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("confirmation");
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
        final var wrongImage = new HashMap<>(environment);
        wrongImage.put("SIMPLEMATCH_MATCHING_IMAGE_DIGEST", "sha256:" + "c".repeat(64));
        assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
            wrongImage, new StringReader(confirmation), output))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("source");
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
        final var wrongInstance = new HashMap<>(environment);
        wrongInstance.put("SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER", "9".repeat(20));
        assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
            wrongInstance, new StringReader(confirmation), output))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("Local database");
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
        final var wrongRun = new HashMap<>(environment);
        wrongRun.put("SIMPLEMATCH_BOOTSTRAP_RUN_ID", UUID.randomUUID().toString());
        assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
            wrongRun, new StringReader(confirmation), output))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("Local database");
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
        try (var brokenOutput = new PrintStream(new OutputStream() {
          @Override
          public void write(int value) throws IOException {
            throw new IOException("injected operator display failure");
          }
        })) {
          assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
              environment, new StringReader(confirmation), brokenOutput))
              .isInstanceOf(IllegalStateException.class).hasMessageContaining("operator output");
          assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
        }
        final var wrongRole = new HashMap<>(environment);
        wrongRole.put("SIMPLEMATCH_POSTGRES_DSN", fixture.jdbcDsn(Principal.UNIFIED_RUNTIME));
        assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
            wrongRole, new StringReader(confirmation), output))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("restricted");
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
      }
      assertThatThrownBy(() -> UnifiedGenerationRebuild.rebuildConfirmed(
          (PGSimpleDataSource) database.getDataSource(), bootstrap,
          SOURCE_TIMEOUT, replayDirectory, 65536, Duration.ofSeconds(30), target))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("dedicated migrator");
      assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
    }

    private static void assertTimeoutAndCleanupRollback(PGSimpleDataSource migrator,
        String bootstrap, Path replayDirectory, JdbcTemplate jdbc, List<List<String>> beforeRebuild,
        UnifiedGenerationRebuild.Target target) throws Exception {
      // Stall a real replay write after the old projection has been cleared.
      // The dedicated migrator must time out and preserve the prior durable state.
      try (var maintenance = migrator.getConnection(); var sql = maintenance.createStatement()) {
        sql.execute(
            """
            CREATE FUNCTION unified_market_data.test_stall_rebuild() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(3); RETURN NEW; END; $$
            """);
        sql.execute(
            """
            CREATE TRIGGER test_stall_rebuild AFTER INSERT
            ON unified_market_data.unified_order_book_entries FOR EACH ROW
            EXECUTE FUNCTION unified_market_data.test_stall_rebuild()
            """);
        assertThatThrownBy(() -> UnifiedGenerationRebuild.rebuildConfirmed(migrator, bootstrap,
            SOURCE_TIMEOUT, replayDirectory, 65536, Duration.ofSeconds(1), target))
            .isInstanceOf(SQLException.class)
            .satisfies(failure -> assertThat(((SQLException) failure).getSQLState())
                .isEqualTo("25P04"));
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeRebuild);
        assertCleanupFailureRollsBack(migrator, bootstrap, replayDirectory, jdbc,
            beforeRebuild, target);
        // Remove the fault only for the recovery path. The enclosing run-owned fixture
        // disposes the database on failure, without masking the primary assertion.
        sql.execute("DROP TRIGGER test_stall_rebuild ON "
            + "unified_market_data.unified_order_book_entries");
        sql.execute("DROP FUNCTION unified_market_data.test_stall_rebuild()");
      }
    }

    private static Generation assertLostResultOutput(UnifiedMarketDataTestDatabase fixture,
        Generation original, Generation replacement, String bootstrap, JdbcTemplate jdbc)
        throws Exception {
      final var ownership = fixture.ownership();
      final var secondConfirmation = "rebuild " + ownership.database() + " "
          + ownership.systemIdentifier() + " " + replacement.id() + "\n";
      try (var failedResult = outputLostAfterCommit()) {
        assertThatThrownBy(() -> UnifiedMarketDataApplication.run(new String[]{"rebuild"},
            RebuildChecks.rebuildEnvironment(fixture, replacement, bootstrap),
            new StringReader(secondConfirmation), failedResult))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("output failed after commit");
      }
      final var persistedAfterOutputFailure = new Generation(jdbc.queryForObject(
          "SELECT generation_id FROM unified_market_data.unified_generation", UUID.class),
          original.tradingSessionId(), original.artifactDay(), original.artifactSha256(),
          original.routingAlgorithmVersion());
      assertThat(persistedAfterOutputFailure.id()).isNotEqualTo(replacement.id());
      assertThat(jdbc.queryForObject("SELECT count(*) FROM "
          + "unified_market_data.unified_source_inbox", Integer.class)).isEqualTo(31);
      return persistedAfterOutputFailure;
    }

    private static void assertLateReplayRollback(KafkaProducer<byte[], byte[]> producer,
        Generation original, PGSimpleDataSource migrator, String bootstrap, Path replayDirectory,
        UnifiedMarketDataTestDatabase fixture, Generation persistedAfterOutputFailure,
        JdbcTemplate jdbc) throws Exception {
      final var beforeFailure = SourceFixtures.rebuildSourceRows(jdbc);
      // A new transport-valid EventID reuses an already resident order ID.
      // Its semantic INSERT fails only after replay has reconstructed a prefix.
      final var duplicateOrder = MatchingEvent.parseFrom(
          SourceFixtures.finalRestedEvent(original, 3, 54, 7));
      final var priorOrder = MatchingEvent.parseFrom(
          SourceFixtures.finalRestedEvent(original, 3, 43, 0));
      final var invalid = duplicateOrder.toBuilder().setOrderRested(
          duplicateOrder.getOrderRested().toBuilder()
              .setOrderId(priorOrder.getOrderRested().getOrderId())).build();
      SourceFixtures.publishRebuildEvent(producer, invalid.toByteArray(), 3, 7);
      assertThatThrownBy(() -> UnifiedGenerationRebuild.rebuildConfirmed(migrator, bootstrap,
          SOURCE_TIMEOUT, replayDirectory, 65536, Duration.ofSeconds(30),
          RebuildChecks.rebuildTarget(fixture, persistedAfterOutputFailure)))
          .isInstanceOf(PSQLException.class)
          .satisfies(failure -> {
            final var sql = (PSQLException) failure;
            assertThat(sql.getSQLState()).isEqualTo("23505");
            assertThat(sql.getServerErrorMessage().getConstraint())
                .isEqualTo("unified_order_book_entries_pkey");
          });
      assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(beforeFailure);
    }

    private static void assertCleanupFailureRollsBack(
        PGSimpleDataSource migrator, String bootstrap, Path replayDirectory,
        JdbcTemplate jdbc, List<List<String>> originalRows,
        UnifiedGenerationRebuild.Target target) throws Exception {
      final var originalPermissions = Files.getPosixFilePermissions(replayDirectory);
      final var denyDeletion = CompletableFuture.runAsync(() -> {
        Awaitility.await().atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofMillis(10)).until(() -> {
              try (var entries = Files.list(replayDirectory)) {
                return entries.findAny().isPresent();
              }
            });
        try {
          Files.setPosixFilePermissions(replayDirectory,
              PosixFilePermissions.fromString("r-x------"));
        } catch (IOException failure) {
          throw new UncheckedIOException(failure);
        }
      });
      try {
        // The existing PG trigger stalls a real replay write long enough to make
        // the captured file undeletable. The cleanup exception must abort commit.
        assertThatThrownBy(() -> UnifiedGenerationRebuild.rebuildConfirmed(migrator, bootstrap,
            SOURCE_TIMEOUT, replayDirectory, 65536, Duration.ofSeconds(30), target))
            .isInstanceOf(AccessDeniedException.class)
            .hasMessageContaining(replayDirectory.toString());
      } finally {
        try {
          denyDeletion.get(30, TimeUnit.SECONDS);
        } finally {
          Files.setPosixFilePermissions(replayDirectory, originalPermissions);
          try (var files = Files.list(replayDirectory)) {
            for (var ownedSpool : files.toList()) {
              Files.deleteIfExists(ownedSpool);
            }
          }
        }
      }
      assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(originalRows);
    }

    private static PrintStream outputLostAfterCommit() {
      return new PrintStream(new OutputStream() {
        private final StringBuilder recent = new StringBuilder();

        @Override
        public void write(int value) throws IOException {
          recent.append((char) value);
          if (recent.length() > 32) {
            recent.delete(0, recent.length() - 32);
          }
          if (recent.toString().endsWith("new_generation=")) {
            throw new IOException("injected missing committed generation output");
          }
        }
      });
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
          "a".repeat(64), "stable-least-loaded-v1");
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
          assertThatThrownBy(() -> verifier.verify(bootstrap, generation,
              "sha256:" + "c".repeat(64), SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("identity");

          // Kafka proof finishes before the PostgreSQL transaction is even acquired.
          final VerifiedSourceBoundary proof =
              verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          assertThat(proof.openBarrierOffsets()).containsExactly(0, 0, 0, 0, 0);
          final var source = PostgresTestDatabase.create("unified-market-data");
          final var jdbc = new JdbcTemplate(source);
          jdbc.execute("CREATE SCHEMA unified_market_data");
          Flyway.configure().dataSource(source)
              .schemas("unified_market_data").defaultSchema("unified_market_data")
              .locations("classpath:db/migration/unified-market-data")
              .createSchemas(false).baselineOnMigrate(false).load().migrate();
          final var ledger = new JdbcUnifiedSourceLedger();
          try (var transaction = source.getConnection()) {
            transaction.setAutoCommit(false);
            ledger.pinVerifiedGeneration(transaction, proof);
            for (int partition = 0; partition < 5; partition++) {
              final var checkpoint = ledger.checkpoint(transaction, partition);
              assertThat(checkpoint.expectedNextOffset()).isZero();
              assertThat(checkpoint.generationId()).isEqualTo(generation.id());
              assertThat(checkpoint.prefixSha256()).containsOnly((byte) 0);
              assertThat(checkpoint.sourceProvenanceSha256()).containsOnly((byte) 0);
            }
            transaction.commit();
          }
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM unified_market_data.unified_partition_progress",
              Integer.class)).isEqualTo(5);
          assertThat(jdbc.queryForObject(
              "SELECT matching_image_digest FROM unified_market_data.unified_generation",
              String.class)).isEqualTo(IMAGE);

          try (var transaction = source.getConnection()) {
            transaction.setAutoCommit(false);
            assertThatThrownBy(() -> ledger.pinVerifiedGeneration(transaction,
                new VerifiedSourceBoundary(generation, "sha256:" + "c".repeat(64),
                    new long[5], proof.commandsTopicId(), proof.eventsTopicId(),
                    proof.openBarriersSha256())))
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
          "a".repeat(64), "stable-least-loaded-v1");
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
        assertThatThrownBy(() -> new KafkaRetainedSourceVerifier()
            .verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT))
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
          "a".repeat(64), "stable-least-loaded-v1");
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          final var verifier = new KafkaRetainedSourceVerifier();
          final VerifiedSourceBoundary original =
              verifier.verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          final var database = PostgresTestDatabase.create("unified-market-data");
          final var jdbc = new JdbcTemplate(database);
          jdbc.execute("CREATE SCHEMA unified_market_data");
          Flyway.configure().dataSource(database)
              .schemas("unified_market_data").defaultSchema("unified_market_data")
              .locations("classpath:db/migration/unified-market-data")
              .createSchemas(false).baselineOnMigrate(false).load().migrate();
          final var ledger = new JdbcUnifiedSourceLedger();
          try (var transaction = database.getConnection()) {
            transaction.setAutoCommit(false);
            ledger.pinVerifiedGeneration(transaction, original);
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
            assertThatThrownBy(() -> ledger.pinVerifiedGeneration(transaction, replaced))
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
          "a".repeat(64), "stable-least-loaded-v1");
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          final VerifiedSourceBoundary proof = new KafkaRetainedSourceVerifier()
              .verify(bootstrap, generation, IMAGE, SOURCE_TIMEOUT);
          final var database = PostgresTestDatabase.create("unified-market-data");
          final var jdbc = new JdbcTemplate(database);
          jdbc.execute("CREATE SCHEMA unified_market_data");
          Flyway.configure().dataSource(database)
              .schemas("unified_market_data").defaultSchema("unified_market_data")
              .locations("classpath:db/migration/unified-market-data")
              .createSchemas(false).baselineOnMigrate(false).load().migrate();
          final var ledger = new JdbcUnifiedSourceLedger();
          try (var tx = database.getConnection()) {
            tx.setAutoCommit(false);
            ledger.pinVerifiedGeneration(tx, proof);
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
              assertThat(ledger.append(tx, new JdbcUnifiedSourceLedger.SourceRecord(
                  generation, partition, 0, envelope.eventIdBytes(), envelope.payloadSha256(),
                  envelope.event().getSourceInputOffset(), 100))).isEqualTo(
                      JdbcUnifiedSourceLedger.Outcome.APPENDED);
            }
            tx.commit();
          }
          final var verifier = new KafkaRetainedHistoryVerifier();
          verifier.verify(bootstrap, database, SOURCE_TIMEOUT);
          assertThat(jdbc.queryForObject(
              "SELECT count(*) FROM unified_market_data.unified_source_inbox", Integer.class))
              .isEqualTo(5);
          assertThat(jdbc.queryForObject(
              "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
                  + "WHERE partition_id=4", Long.class)).isEqualTo(1L);

          final byte[] originalProvenance = jdbc.queryForObject(
              "SELECT source_provenance_sha256 "
                  + "FROM unified_market_data.unified_partition_progress WHERE partition_id=0",
              (rows, index) -> rows.getBytes(1));
          jdbc.update("UPDATE unified_market_data.unified_partition_progress "
              + "SET source_provenance_sha256=? WHERE partition_id=0", new byte[32]);
          assertThatThrownBy(() -> verifier.verify(bootstrap, database, SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class);
          jdbc.update("UPDATE unified_market_data.unified_partition_progress "
              + "SET source_provenance_sha256=? WHERE partition_id=0", originalProvenance);

          try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
            final byte[] extra = SourceFixtures.finalRestedEvent(generation, 0, 71, 1);
            assertThat(producer.send(new ProducerRecord<>(EVENTS, 0, new byte[32], extra))
                .get(30, TimeUnit.SECONDS).offset()).isEqualTo(1);
          }
          assertThatThrownBy(() -> verifier.verify(bootstrap, database, SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class);

          admin.deleteRecords(Map.of(
              new TopicPartition(EVENTS, 2), RecordsToDelete.beforeOffset(1L)))
              .all().get(30, TimeUnit.SECONDS);
          assertThatThrownBy(() -> verifier.verify(bootstrap, database, SOURCE_TIMEOUT))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("truncated");
        }
      }
    }

    @Test
    @Timeout(180)
    void verifiedReplayCapturesFivePhysicalHistoriesAndOriginalTimestampsWithoutAck(
        @TempDir Path directory) throws Exception {
      final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
          LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
      try (var kafka = SourceFixtures.isolatedKafka()) {
        kafka.start();
        final String bootstrap = kafka.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
          SourceFixtures.createSourceTopics(admin);
          SourceFixtures.publishIdenticalBarriers(bootstrap, generation);
          final var database = PostgresTestDatabase.create("unified-market-data");
          final var jdbc = new JdbcTemplate(database);
          jdbc.execute("CREATE SCHEMA unified_market_data");
          Flyway.configure().dataSource(database).schemas("unified_market_data")
              .defaultSchema("unified_market_data")
              .locations("classpath:db/migration/unified-market-data")
              .createSchemas(false).baselineOnMigrate(false).load().migrate();
          UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
          final byte[][] payloads = new byte[5][];
          final long timestamp = System.currentTimeMillis();
          try (var producer = SourceFixtures.sourceProducer(bootstrap)) {
            for (int partition = 0; partition < 5; partition++) {
              payloads[partition] = SourceFixtures.finalRestedEvent(
                  generation, partition, 41 + partition, 0);
              final var envelope = FinalMatchingEventEnvelope.parse(payloads[partition]);
              assertThat(producer.send(new ProducerRecord<>(EVENTS, partition,
                  timestamp + partition, envelope.eventIdBytes(), payloads[partition]))
                  .get(30, TimeUnit.SECONDS).offset()).isZero();
            }
          }
          final var verifier = new KafkaRetainedHistoryVerifier();
          // One committed prefix and four uncommitted histories must both be captured.
          final var first = FinalMatchingEventEnvelope.parse(payloads[0]);
          try (var tx = database.getConnection()) {
            tx.setAutoCommit(false);
            final var book = new UnifiedBookApplication();
            book.apply(tx, book.validate(first.eventIdBytes(), payloads[0], 0, 0, timestamp,
                generation));
            tx.commit();
          }
          final var originalRows = SourceFixtures.rebuildSourceRows(jdbc);
          assertThat(admin.listGroups().all().get(30, TimeUnit.SECONDS)).isEmpty();
          try (var replay = verifier.capture(
              bootstrap, database, SOURCE_TIMEOUT, directory, 65536)) {
            ReplayChecks.assertCaptureAndCorruption(replay, generation, payloads, timestamp,
                jdbc, originalRows, directory);
          }
          try (var files = Files.list(directory)) {
            assertThat(files.count()).isZero();
          }
          assertThatThrownBy(() ->
              verifier.capture(bootstrap, database, SOURCE_TIMEOUT, directory, 1))
              .isInstanceOf(IllegalStateException.class).hasMessageContaining("budget");
          try (var files = Files.list(directory)) {
            assertThat(files.count()).isZero();
          }
          admin.deleteRecords(Map.of(
              new TopicPartition(EVENTS, 2), RecordsToDelete.beforeOffset(1L)))
              .all().get(30, TimeUnit.SECONDS);
          assertThatThrownBy(() ->
              verifier.capture(bootstrap, database, SOURCE_TIMEOUT, directory, 65536))
              .isInstanceOf(IllegalStateException.class).hasMessageContaining("truncated");
          assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(originalRows);
          assertThat(admin.listGroups().all().get(30, TimeUnit.SECONDS)).isEmpty();
          try (var files = Files.list(directory)) {
            assertThat(files.count()).isZero();
          }
        }
      }
    }

    private static final class ReplayChecks {
      private static void assertCaptureAndCorruption(VerifiedRetainedReplay replay,
          Generation generation, byte[][] payloads, long timestamp, JdbcTemplate jdbc,
          List<List<String>> originalRows, Path directory) throws Exception {
        final var observed = new ArrayList<ConsumerRecord<byte[], byte[]>>();
        assertThat(replay.original().boundary().generation()).isEqualTo(generation);
        for (int partition = 0; partition < 5; partition++) {
          assertThat(replay.checkpoint(partition).expectedNextOffset()).isEqualTo(1);
          assertThat(replay.original().checkpoint(partition).expectedNextOffset())
              .isEqualTo(partition == 0 ? 1L : 0L);
          final var envelope = FinalMatchingEventEnvelope.parse(payloads[partition]);
          final var digest = MessageDigest.getInstance("SHA-256");
          digest.update(new byte[32]);
          digest.update(new byte[Long.BYTES]);
          digest.update(envelope.eventIdBytes());
          digest.update(envelope.payloadSha256());
          assertThat(replay.checkpoint(partition).prefixSha256()).isEqualTo(digest.digest());
          digest.update(new byte[32]);
          digest.update(new byte[Long.BYTES]);
          digest.update(envelope.eventIdBytes());
          digest.update(envelope.payloadSha256());
          digest.update(ByteBuffer.allocate(Long.BYTES).putLong(41L + partition).array());
          assertThat(replay.checkpoint(partition).sourceProvenanceSha256())
              .isEqualTo(digest.digest());
        }
        replay.replay(observed::add);
        assertThat(observed).hasSize(5);
        for (var record : observed) {
          assertThat(record.offset()).isZero();
          assertThat(record.timestamp()).isEqualTo(timestamp + record.partition());
          assertThat(record.timestampType())
              .isEqualTo(TimestampType.CREATE_TIME);
          assertThat(record.value()).isEqualTo(payloads[record.partition()]);
          assertThat(record.key()).isEqualTo(
              FinalMatchingEventEnvelope.parse(record.value()).eventIdBytes());
        }
        assertThat(SourceFixtures.rebuildSourceRows(jdbc)).isEqualTo(originalRows);
        // The spool hash also covers timestamp metadata, not only EventID and value.
        final Path spool;
        try (var files = Files.list(directory)) {
          spool = files.findFirst().orElseThrow();
        }
        final byte[] corrupted = Files.readAllBytes(spool);
        corrupted[Integer.BYTES + 2 * Long.BYTES - 1] ^= 1;
        Files.write(spool, corrupted);
        assertThatThrownBy(() -> replay.replay(ignored -> {}))
            .isInstanceOf(IOException.class).hasMessageContaining("fingerprint");
      }
    }
  }

  private static final class SourceFixtures {
    private static List<List<String>> rebuildSourceRows(JdbcTemplate jdbc) {
      return List.of("unified_generation", "unified_partition_progress", "unified_source_inbox",
          "unified_order_book_entries", "unified_instrument_latest").stream()
          .map(table -> jdbc.queryForList(
              "SELECT to_jsonb(row_data)::text FROM unified_market_data."
                  + table + " row_data ORDER BY 1", String.class))
          .toList();
    }

    private static void publishRebuildEvent(KafkaProducer<byte[], byte[]> producer, byte[] raw,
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
          .setIdentityVersion(1)
          .setEventId(ByteString.copyFrom(MatchingEventIdentityV1.eventId(
              generation.tradingSessionId(), partition, commandId, outputIndex)))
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
          .withLabel("simplematch.test", "unified-source-startup");
    }

    private static MatchingCommand openBarrier(Generation generation, String id,
        int partition, String matchingImageDigest) {
      return MatchingCommand.newBuilder()
          .setHeader(CommandHeader.newBuilder()
              .setSchemaVersion(1)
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
              .setEventIdentityVersion(1)
              .setMatchingImageDigest(matchingImageDigest))
          .build();
    }
  }
}
