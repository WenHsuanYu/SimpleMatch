package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.CloseBarrier;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.kafka.KafkaContainer;
import io.grpc.stub.StreamObserver;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.io.TempDir;

/** Actual Kafka 4.4.0 and PostgreSQL 18.4 startup, retention and durable generation proof. */
class KafkaVerifiedSourceStartupTest {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final String IMAGE = "sha256:" + "b".repeat(64);
  private static final Duration SOURCE_TIMEOUT = Duration.ofSeconds(15);

  @Test
  @Timeout(180)
  void missingTlsCannotAcknowledgeBacklogAndVerifiedPreparationPreservesFirstBatch(
      @TempDir Path directory) throws Exception {
    final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
        LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1");
    try (var kafka = isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createSourceTopics(admin);
        publishIdenticalBarriers(bootstrap, generation);
      }
      final var database = PostgresTestDatabase.create("unified-market-data");
      final var jdbc = new JdbcTemplate(database);
      jdbc.execute("CREATE SCHEMA unified_market_data");
      Flyway.configure().dataSource(database).schemas("unified_market_data")
          .defaultSchema("unified_market_data")
          .locations("classpath:db/migration/unified-market-data")
          .createSchemas(false).baselineOnMigrate(false).load().migrate();
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);

      final byte[] raw = finalRestedEvent(generation, 3, 43, 0);
      try (var producer = sourceProducer(bootstrap)) {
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
        assertThat(inspector.committed(java.util.Set.of(new TopicPartition(EVENTS, 3)))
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
    try (var kafka = isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createSourceTopics(admin);
        publishIdenticalBarriers(bootstrap, generation);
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
    try (var kafka = isolatedKafka()) {
      kafka.start();
      final var bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createSourceTopics(admin);
      }
      final var database = PostgresTestDatabase.create("unified-market-data");
      final var jdbc = new JdbcTemplate(database);
      jdbc.execute("CREATE SCHEMA unified_market_data");
      Flyway.configure().dataSource(database).schemas("unified_market_data")
          .defaultSchema("unified_market_data")
          .locations("classpath:db/migration/unified-market-data")
          .createSchemas(false).baselineOnMigrate(false).load().migrate();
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
      publishIdenticalBarriers(bootstrap, generation);
      try (var runtime = UnifiedMarketDataRuntime.start(
          source, listener, database, Duration.ofSeconds(60))) {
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
                  error.offer(cause);
                }

                @Override
                public void onCompleted() {}
              });
          final byte[] raw = finalRestedEvent(generation, 3, 43, 0);
          try (var producer = sourceProducer(bootstrap)) {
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
          }
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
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
    try (var kafka = isolatedKafka()) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createSourceTopics(admin);
        publishIdenticalBarriers(bootstrap, generation);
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
      final byte[] raw = finalRestedEvent(generation, partition, 43, 0);
      final var eventId = FinalMatchingEventEnvelope.parse(raw).eventIdBytes();
      try (var producer = sourceProducer(bootstrap)) {
        assertThat(producer.send(new ProducerRecord<>(EVENTS, partition, eventId, raw))
            .get(30, TimeUnit.SECONDS).offset()).isZero();
      }
      final var topicPartition = new TopicPartition(EVENTS, partition);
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
        org.apache.kafka.clients.consumer.ConsumerRecord<byte[], byte[]> record = null;
        for (int attempt = 0; attempt < 30 && record == null; attempt++) {
          for (var observed : consumer.poll(Duration.ofMillis(500))) {
            record = observed;
          }
        }
        assertThat(record).isNotNull();
        final var delivery = new UnifiedSourceDelivery(database, generation,
            new UnifiedBookApplication());
        final var retained = record;
        final var attempted = new java.util.concurrent.atomic.AtomicReference<MarketDataSnapshot>();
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
        assertThat(consumer.committed(java.util.Set.of(topicPartition)).get(topicPartition))
            .isNull();
      }
      // Simulated process loss after PG commit and before Kafka ACK. A second
      // source event must not be skipped while the reader reconciles offsets.
      final byte[] next = finalRestedEvent(generation, partition, 44, 1);
      try (var producer = sourceProducer(bootstrap)) {
        assertThat(producer.send(new ProducerRecord<>(EVENTS, partition,
            FinalMatchingEventEnvelope.parse(next).eventIdBytes(), next))
            .get(30, TimeUnit.SECONDS).offset()).isEqualTo(1);
      }
      // On restart, nonempty retained Kafka history must be proved against the same PG pin.
      UnifiedSourceStartup.verifyOrPin(bootstrap, database, generation, IMAGE, SOURCE_TIMEOUT);
      final var delivered = new ArrayBlockingQueue<MarketDataSnapshot>(4);
      try (var subscriptions = new UnifiedSnapshotSubscriptions(4, 2,
              new UnifiedCommittedSnapshots(database, generation)::load);
          var reader = new UnifiedKafkaSourceReader(bootstrap,
              "unified-source-ack-regression", database, generation, SOURCE_TIMEOUT,
              subscriptions)) {
        final var server = ServerBuilder.forPort(0)
            .addService(new UnifiedMarketDataGrpcService(subscriptions)).build().start();
        final var channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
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
      try (var inspector = new KafkaConsumer<byte[], byte[]>(Map.of(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
          ConsumerConfig.GROUP_ID_CONFIG, "unified-source-ack-regression",
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"))) {
        assertThat(inspector.committed(java.util.Set.of(topicPartition)).get(topicPartition)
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
  @Timeout(150)
  void fivePhysicalOpenBarriersAuthorizeEmptyEventGenerationAndRetentionLossFailsClosed()
      throws Exception {
    final Generation generation = new Generation(
        UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
        "a".repeat(64), "stable-least-loaded-v1");
    try (var kafka = isolatedKafka()) {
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
                openBarrier(generation, id, partition, IMAGE).toByteArray()))
                .get(30, TimeUnit.SECONDS);
          }
          // A valid Close Barrier is a legitimate second command while matching.events is empty.
          final String closeId = UUID.randomUUID().toString();
          producer.send(new ProducerRecord<>(COMMANDS, 0,
              closeId.getBytes(StandardCharsets.UTF_8),
              openBarrier(generation, closeId, 0, IMAGE).toBuilder()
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
    try (var kafka = isolatedKafka()) {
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
              openBarrier(generation, id, partition, IMAGE).toByteArray()))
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
    try (var kafka = isolatedKafka()) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createSourceTopics(admin);
        publishIdenticalBarriers(bootstrap, generation);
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
        createSourceTopics(admin);
        publishIdenticalBarriers(bootstrap, generation);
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
    try (var kafka = isolatedKafka()) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createSourceTopics(admin);
        publishIdenticalBarriers(bootstrap, generation);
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
        try (var producer = sourceProducer(bootstrap)) {
          for (int partition = 0; partition < 5; partition++) {
            rawEvents[partition] = finalRestedEvent(generation, partition, 41 + partition, 0);
            final var envelope = FinalMatchingEventEnvelope.parse(rawEvents[partition]);
            final var metadata = producer.send(new ProducerRecord<>(EVENTS, partition,
                envelope.eventIdBytes(), rawEvents[partition])).get(30, TimeUnit.SECONDS);
            assertThat(metadata.partition()).isEqualTo(partition);
            assertThat(metadata.offset()).isZero();
          }
          // Kafka physical offset one is not Matching source-command input offset 51.
          final byte[] suffix = finalRestedEvent(generation, 4, 51, 1);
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

        try (var producer = sourceProducer(bootstrap)) {
          final byte[] extra = finalRestedEvent(generation, 0, 71, 1);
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
