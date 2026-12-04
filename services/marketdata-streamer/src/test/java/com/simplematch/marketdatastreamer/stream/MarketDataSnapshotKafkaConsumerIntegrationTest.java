package com.simplematch.marketdatastreamer.stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.PriceLevel;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import com.simplematch.marketdatastreamer.config.MarketdataStreamerConfiguration;
import io.grpc.Context;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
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
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Exercises durable acceptance at the public Kafka consumer seam with real dependencies. */
class MarketDataSnapshotKafkaConsumerIntegrationTest {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(MarketDataSnapshotKafkaConsumerIntegrationTest.class);
  private static final String TOPIC = "marketdata.events";
  private static final String KEY = "XTAI:2330";
  private static final String GROUP = "marketdata-streamer";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
  private static final Duration TIMEOUT = Duration.ofSeconds(30);
  private static final String INTERRUPTION = "controlled interruption before fan-out and ACK";

  @Test
  void retainsAcceptedSnapshotsAcrossAnInterruptedPublicationAndStorageFailure() throws Exception {
    final String run = UUID.randomUUID().toString();
    try (var postgres = postgres(run); var kafka = kafka(run)) {
      postgres.start();
      if (LOGGER.isInfoEnabled()) {
        LOGGER.info(
            "Streamer acceptance run {} PostgreSQL container {}", run, postgres.getContainerId());
      }
      kafka.start();
      if (LOGGER.isInfoEnabled()) {
        LOGGER.info("Streamer acceptance run {} Kafka container {}", run, kafka.getContainerId());
      }
      final var source = new DriverManagerDataSource(
          postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
      Flyway.configure()
          .dataSource(source)
          .schemas("marketdata_streamer")
          .defaultSchema("marketdata_streamer")
          .locations("classpath:db/migration/marketdata-streamer")
          .load()
          .migrate();
      createTopic(kafka.getBootstrapServers());
      final var first = snapshot(1, 1000);
      final var interrupted = snapshot(3, 2000);
      final var stale = snapshot(2, 3000);
      final var conflict = interrupted.toBuilder()
          .setBids(0, PriceLevel.newBuilder().setPriceUnits(100_000).setQuantityShares(999))
          .build();
      final var duplicate = interrupted.toBuilder().setGeneratedAtUnixMs(4000).build();
      final var higher = snapshot(5, 500);
      final var retry = snapshot(6, 600);
      final List<MarketDataSnapshot> visible = new ArrayList<>();
      try (var producer = producer(kafka.getBootstrapServers())) {
        assertThat(send(producer, first)).isZero();
        assertThat(send(producer, interrupted)).isEqualTo(1);
        interruptAfterPersistence(kafka.getBootstrapServers(), source, visible, first, interrupted);
        assertReconnect(kafka.getBootstrapServers(), source, interrupted, 1);

        assertThat(send(producer, stale)).isEqualTo(2);
        assertThat(send(producer, conflict)).isEqualTo(3);
        assertThat(send(producer, duplicate)).isEqualTo(4);
        assertThat(send(producer, higher)).isEqualTo(5);
        assertThat(send(producer, retry)).isEqualTo(6);
        resumeAndRejectOlderVersions(
            kafka.getBootstrapServers(), source, visible, interrupted, higher);
        rejectStorageFailure(kafka.getBootstrapServers(), source, visible, higher);
        try (var consumer = consumer(kafka.getBootstrapServers())) {
          accept(consumer, listener(source, visible::add), 6);
          assertCommitted(consumer, 7);
          assertRetained(source, retry);
          assertThat(visible).containsExactly(first, higher, retry);
        }
        retriesThroughSpringListenerWithoutSkipping(kafka.getBootstrapServers(), source, producer,
            retry);
        rejectHistoricalIdentityReuse(kafka.getBootstrapServers(), source, producer, first, stale);
        rejectIdentityStorageFailure(kafka.getBootstrapServers(), source, producer);
        assertReconnect(kafka.getBootstrapServers(), source, snapshot(10, 1000), 15);
      }
    }
    LOGGER.info("Streamer acceptance run {} closed its PostgreSQL and Kafka containers", run);
  }

  /** A new gRPC client receives the durable version without a new Kafka delivery. */
  private static void assertReconnect(
      String bootstrap, DriverManagerDataSource source, MarketDataSnapshot retained,
      long committedOffset) {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(MarketdataStreamerConfiguration.class)
        .withBean(DataSource.class, () -> source)
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + bootstrap,
            "simplematch.marketdata-streamer.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var grpc = context.getBean(MarketDataGrpcService.class);
          final var loopback = InetAddress.getLoopbackAddress();
          final var server =
              NettyServerBuilder.forAddress(new InetSocketAddress(loopback, 0))
                  .addService(grpc)
                  .build()
                  .start();
          try {
            final var channel =
                NettyChannelBuilder.forAddress(loopback.getHostAddress(), server.getPort())
                    .usePlaintext()
                    .build();
            try (var call = Context.current().withCancellation();
                var inspector = consumer(bootstrap)) {
              final var received =
                  call.call(() ->
                      MarketDataServiceGrpc.newBlockingStub(channel)
                          .withDeadlineAfter(5, TimeUnit.SECONDS)
                          .subscribeMarketDataSnapshots(
                              SubscribeMarketDataRequest.newBuilder().addSymbols(KEY).build())
                          .next());
              assertThat(received).isEqualTo(retained);
              assertCommitted(inspector, committedOffset);
            } finally {
              channel.shutdownNow();
              assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
          } finally {
            server.shutdownNow();
            assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
          }
        });
  }

  /** Reusing an older identity cannot make a conflicting snapshot a new accepted version. */
  private static void rejectHistoricalIdentityReuse(
      String bootstrap,
      DriverManagerDataSource source,
      KafkaProducer<String, byte[]> producer,
      MarketDataSnapshot first,
      MarketDataSnapshot stale) throws Exception {
    final var retained = snapshot(8, 800);
    final var reusedAccepted = first.toBuilder().setInstrumentSequence(9).build();
    final var reusedStale = stale.toBuilder().setInstrumentSequence(10).build();
    final var changedOlder = first.toBuilder()
        .setBids(0, PriceLevel.newBuilder().setPriceUnits(100_000).setQuantityShares(999))
        .build();
    final var fresh = snapshot(9, 900);
    assertThat(send(producer, reusedAccepted)).isEqualTo(9);
    assertThat(send(producer, reusedStale)).isEqualTo(10);
    assertThat(send(producer, first.toBuilder().setGeneratedAtUnixMs(9999).build()))
        .isEqualTo(11);
    assertThat(send(producer, changedOlder)).isEqualTo(12);
    assertThat(send(producer, fresh)).isEqualTo(13);
    final List<MarketDataSnapshot> published = new ArrayList<>();
    try (var consumer = consumer(bootstrap)) {
      final var recovered = listener(source, published::add);
      for (long offset = 9; offset <= 12; offset++) {
        accept(consumer, recovered, offset);
        assertCommitted(consumer, offset + 1);
        assertRetained(source, retained);
        assertThat(published).isEmpty();
      }
      accept(consumer, recovered, 13);
      assertCommitted(consumer, 14);
      assertRetained(source, fresh);
      assertThat(published).containsExactly(fresh);
    }
  }

  /** A receipt write failure must roll back acceptance and leave the record retryable. */
  private static void rejectIdentityStorageFailure(
      String bootstrap,
      DriverManagerDataSource source,
      KafkaProducer<String, byte[]> producer) throws Exception {
    final var retained = snapshot(9, 900);
    final var next = snapshot(10, 1000);
    final var jdbc = new JdbcTemplate(source);
    final List<MarketDataSnapshot> published = new ArrayList<>();
    jdbc.execute("ALTER TABLE marketdata_streamer.snapshot_identity_fingerprint "
        + "ADD CONSTRAINT fixture_reject_identity CHECK (event_id <> decode('"
        + next.getEventId() + "', 'hex')) NOT VALID");
    assertThat(send(producer, next)).isEqualTo(14);
    try (var consumer = consumer(bootstrap)) {
      assertCommitted(consumer, 14);
      assertThatThrownBy(() -> accept(consumer, listener(source, published::add), 14))
          .isInstanceOf(DataAccessException.class);
      assertCommitted(consumer, 14);
      assertRetained(source, retained);
      assertThat(published).isEmpty();
    }
    jdbc.execute("ALTER TABLE marketdata_streamer.snapshot_identity_fingerprint "
        + "DROP CONSTRAINT fixture_reject_identity");
    try (var consumer = consumer(bootstrap)) {
      accept(consumer, listener(source, published::add), 14);
      assertCommitted(consumer, 15);
      assertRetained(source, next);
      assertThat(published).containsExactly(next);
    }
  }

  /** Exercises the real Spring listener configuration through a retryable PostgreSQL constraint. */
  private static void retriesThroughSpringListenerWithoutSkipping(
      String bootstrap,
      DriverManagerDataSource source,
      KafkaProducer<String, byte[]> producer,
      MarketDataSnapshot retained) throws Exception {
    final var rejected = snapshot(7, 700);
    final var later = snapshot(8, 800);
    final var gate = new JdbcTemplate(source);
    gate.setQueryTimeout(5);
    installRetryGate(gate);
    final var yaml = new YamlPropertySourceLoader().load(
        "streamer-application", new ClassPathResource("application.yaml"));
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(MarketdataStreamerConfiguration.class)
        .withBean(DataSource.class, () -> source)
        .withInitializer(
            context -> yaml.forEach(context.getEnvironment().getPropertySources()::addLast))
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + bootstrap,
            "simplematch.marketdata-streamer.enabled=true")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var registry = context.getBean(KafkaListenerEndpointRegistry.class);
          assertThat(registry.getListenerContainers()).hasSize(1);
          final var container = registry.getListenerContainers().iterator().next();
          final var visible = new RecordingSubscriber();
          final var broadcaster = context.getBean(MarketDataSnapshotBroadcaster.class);
          try (var subscription = broadcaster.subscribe(Set.of(KEY), visible);
              var inspector = consumer(bootstrap)) {
            assertThat(visible.updates.poll(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                .isEqualTo(retained);
            assertCommitted(inspector, 7);
            assertThat(send(producer, rejected)).isEqualTo(7);
            assertThat(send(producer, later)).isEqualTo(8);
            awaitRetryAttempts(gate, inspector, container, visible);
            assertCommitted(inspector, 7);
            assertRetained(source, retained);
            assertThat(visible.updates).isEmpty();
            assertThat(visible.failure.get()).isNull();

            // Remove only the test-owned constraint; the running listener must recover unaided.
            gate.execute(
                "ALTER TABLE marketdata_streamer.accepted_market_data_snapshot "
                    + "DROP CONSTRAINT fixture_reject_sequence");
            assertThat(visible.updates.poll(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                .isEqualTo(rejected);
            assertThat(visible.updates.poll(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                .isEqualTo(later);
            awaitCommitted(inspector, 9);
            assertRetained(source, later);
            assertThat(visible.updates).isEmpty();
            assertThat(visible.failure.get()).isNull();
            assertThat(container.isRunning()).isTrue();
          }
        });
  }

  /** Counts attempted writes even when PostgreSQL rolls back the rejected transaction. */
  private static void installRetryGate(JdbcTemplate jdbc) {
    jdbc.execute("CREATE SEQUENCE marketdata_streamer.fixture_retry_attempts");
    jdbc.execute(
        """
        CREATE FUNCTION marketdata_streamer.fixture_accept_sequence(sequence_value bigint)
        RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
        BEGIN
          IF sequence_value = 7 THEN
            PERFORM nextval('marketdata_streamer.fixture_retry_attempts');
            RETURN false;
          END IF;
          RETURN true;
        END;
        $$
        """);
    jdbc.execute(
        """
        ALTER TABLE marketdata_streamer.accepted_market_data_snapshot
        ADD CONSTRAINT fixture_reject_sequence
        CHECK (marketdata_streamer.fixture_accept_sequence(instrument_sequence)) NOT VALID
        """);
  }

  private static void awaitRetryAttempts(
      JdbcTemplate gate,
      KafkaConsumer<String, byte[]> inspector,
      MessageListenerContainer container,
      RecordingSubscriber visible) throws InterruptedException {
    final long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      final Long attempts = gate.queryForObject(
          "SELECT CASE WHEN is_called THEN last_value ELSE 0 END "
              + "FROM marketdata_streamer.fixture_retry_attempts", Long.class);
      final var committed = inspector.committed(Set.of(PARTITION), Duration.ofSeconds(5))
          .get(PARTITION);
      assertThat(committed).isEqualTo(new OffsetAndMetadata(7));
      assertThat(container.isRunning()).isTrue();
      assertThat(visible.updates).isEmpty();
      assertThat(visible.failure.get()).isNull();
      // Twelve failed database writes exceed one initial delivery plus nine default retries.
      if (attempts != null && attempts >= 12) {
        LOGGER.info("Spring listener still blocks offset 7 after {} failed writes", attempts);
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("Spring listener did not retry the rejected record twelve times");
  }

  private static void awaitCommitted(KafkaConsumer<String, byte[]> inspector, long expected)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      final var actual =
          inspector.committed(Set.of(PARTITION), Duration.ofSeconds(5)).get(PARTITION);
      if (new OffsetAndMetadata(expected).equals(actual)) {
        LOGGER
            .atInfo()
            .addArgument(() -> actual.offset())
            .log("Spring listener committed next offset {} after recovery");
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("Spring listener did not commit the recovered records");
  }

  private static final class RecordingSubscriber implements StreamObserver<MarketDataSnapshot> {
    private final ArrayBlockingQueue<MarketDataSnapshot> updates = new ArrayBlockingQueue<>(4);
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    @Override
    public void onNext(MarketDataSnapshot snapshot) {
      updates.add(snapshot);
    }

    @Override
    public void onError(Throwable error) {
      failure.set(error);
    }

    @Override
    public void onCompleted() {}
  }

  /** Uses a synchronous publisher gate to model an interruption without killing the JVM. */
  private static void interruptAfterPersistence(
      String bootstrap,
      DriverManagerDataSource source,
      List<MarketDataSnapshot> visible,
      MarketDataSnapshot first,
      MarketDataSnapshot interrupted) {
    try (var consumer = consumer(bootstrap)) {
      assertThat(consumer.committed(Set.of(PARTITION), TIMEOUT).get(PARTITION)).isNull();
      final var initialListener = listener(source, snapshot -> {
        assertRetained(source, first);
        assertThat(consumer.committed(Set.of(PARTITION), TIMEOUT).get(PARTITION)).isNull();
        visible.add(snapshot);
      });
      accept(consumer, initialListener, 0);
      assertCommitted(consumer, 1);
      final var interruptedListener = listener(source, snapshot -> {
        assertThat(snapshot).isEqualTo(interrupted);
        assertRetained(source, interrupted);
        assertCommitted(consumer, 1);
        throw new IllegalStateException(INTERRUPTION);
      });
      assertThatThrownBy(() -> accept(consumer, interruptedListener, 1))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(INTERRUPTION);
      assertRetained(source, interrupted);
      assertCommitted(consumer, 1);
      assertThat(visible).containsExactly(first);
    }
  }

  private static void resumeAndRejectOlderVersions(
      String bootstrap,
      DriverManagerDataSource source,
      List<MarketDataSnapshot> visible,
      MarketDataSnapshot interrupted,
      MarketDataSnapshot higher) {
    try (var consumer = consumer(bootstrap)) {
      assertCommitted(consumer, 1);
      final var recovered = listener(source, visible::add);
      // The first delivery must be the same physical record that was never acknowledged.
      for (long offset = 1; offset <= 4; offset++) {
        accept(consumer, recovered, offset);
        assertCommitted(consumer, offset + 1);
        assertRetained(source, interrupted);
        assertThat(visible).hasSize(1);
      }
      final var newerListener = listener(source, snapshot -> {
        assertRetained(source, higher);
        assertCommitted(consumer, 5);
        visible.add(snapshot);
      });
      accept(consumer, newerListener, 5);
      assertCommitted(consumer, 6);
      assertRetained(source, higher);
      assertThat(visible).hasSize(2).endsWith(higher);
    }
  }

  /** Uses PostgreSQL's read-only transaction mode to reject real persistence writes. */
  private static void rejectStorageFailure(
      String bootstrap,
      DriverManagerDataSource source,
      List<MarketDataSnapshot> visible,
      MarketDataSnapshot higher) {
    final var readOnly = new DriverManagerDataSource(
        source.getUrl(), source.getUsername(), source.getPassword());
    final var properties = new Properties();
    properties.setProperty("options", "-c default_transaction_read_only=on");
    readOnly.setConnectionProperties(properties);
    assertThat(
            new JdbcTemplate(readOnly).queryForObject("SHOW transaction_read_only", String.class))
        .isEqualTo("on");
    try (var consumer = consumer(bootstrap)) {
      assertCommitted(consumer, 6);
      final var unavailable = listener(readOnly, visible::add);
      assertThatThrownBy(() -> accept(consumer, unavailable, 6))
          .isInstanceOf(DataAccessException.class);
      assertCommitted(consumer, 6);
      assertRetained(source, higher);
      assertThat(visible).hasSize(2).endsWith(higher);
    }
  }

  private static MarketDataSnapshotKafkaConsumer listener(
      DriverManagerDataSource source, MarketDataSnapshotPublisher publisher) {
    return new MarketDataSnapshotKafkaConsumer(
        publisher, new MarketDataSnapshotAcceptanceService(source));
  }

  /** Reads exact retained bytes on a separate connection, outside the listener transaction. */
  private static void assertRetained(DriverManagerDataSource source, MarketDataSnapshot expected) {
    // A distinct DataSource cannot reuse the listener's thread-bound transaction connection.
    final var jdbc = new JdbcTemplate(new DriverManagerDataSource(
        source.getUrl(), source.getUsername(), source.getPassword()));
    assertThat(jdbc.queryForObject(
        "SELECT instrument_sequence FROM marketdata_streamer.accepted_market_data_snapshot "
            + "WHERE venue_mic = ? AND symbol = ?",
        Long.class, "XTAI", "2330")).isEqualTo(expected.getInstrumentSequence());
    assertThat(
            jdbc.queryForObject(
                "SELECT snapshot_payload FROM marketdata_streamer.accepted_market_data_snapshot "
                    + "WHERE venue_mic = ? AND symbol = ?",
                byte[].class,
                "XTAI",
                "2330"))
        .containsExactly(expected.toByteArray());
    if (LOGGER.isInfoEnabled()) {
      LOGGER.info(
          "Retained exact payload at instrument sequence {}", expected.getInstrumentSequence());
    }
  }

  /** Adapts the public acknowledgment seam to a synchronous broker group-offset commit. */
  private static void accept(
      KafkaConsumer<String, byte[]> consumer,
      MarketDataSnapshotKafkaConsumer listener,
      long offset) {
    final ConsumerRecord<String, byte[]> record = nextRecord(consumer);
    assertThat(record.offset()).isEqualTo(offset);
    assertThat(record.key()).isEqualTo(KEY);
    listener.accept(record, () -> consumer.commitSync(
        Map.of(PARTITION, new OffsetAndMetadata(record.offset() + 1)), TIMEOUT));
  }

  private static ConsumerRecord<String, byte[]> nextRecord(KafkaConsumer<String, byte[]> consumer) {
    final Instant deadline = Instant.now().plus(TIMEOUT);
    while (Instant.now().isBefore(deadline)) {
      final var records = consumer.poll(Duration.ofMillis(250)).records(PARTITION);
      if (!records.isEmpty()) {
        assertThat(records).hasSize(1);
        return records.getFirst();
      }
    }
    throw new AssertionError("Timed out awaiting a Kafka record");
  }

  private static void assertCommitted(KafkaConsumer<String, byte[]> consumer, long nextOffset) {
    final var actual = consumer.committed(Set.of(PARTITION), TIMEOUT).get(PARTITION);
    assertThat(actual).isEqualTo(new OffsetAndMetadata(nextOffset));
    LOGGER
        .atInfo()
        .addArgument(GROUP)
        .addArgument(() -> actual.offset())
        .log("Broker group {} committed next offset {}");
  }

  private static KafkaConsumer<String, byte[]> consumer(String bootstrap) {
    final var consumer = new KafkaConsumer<String, byte[]>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.GROUP_ID_CONFIG, GROUP,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
        ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000));
    consumer.assign(List.of(PARTITION));
    return consumer;
  }

  private static KafkaProducer<String, byte[]> producer(String bootstrap) {
    return new KafkaProducer<>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.ACKS_CONFIG, "all",
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
  }

  private static long send(KafkaProducer<String, byte[]> producer, MarketDataSnapshot snapshot)
      throws Exception {
    final var record = new ProducerRecord<>(TOPIC, 0, KEY, snapshot.toByteArray());
    record
        .headers()
        .add("id", Base64.getEncoder().encode(HexFormat.of().parseHex(snapshot.getEventId())));
    return producer.send(record).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS).offset();
  }

  private static MarketDataSnapshot snapshot(long sequence, long generatedAt) {
    final String source = HexFormat.of().toHexDigits(sequence).repeat(4);
    final String identity = HexFormat.of().formatHex(
        DeterministicTextIdentity.sha256("market-data-snapshot-v1", source, "XTAI", "2330"));
    return MarketDataSnapshot.newBuilder()
        .setSchemaVersion(1)
        .setEventId(identity)
        .setSourceMatchingEventId(source)
        .setTradingSessionId("2026-08-17-regular")
        .setVenueMic("XTAI")
        .setSymbol("2330")
        .setInstrumentSequence(sequence)
        .setSourcePartitionId(0)
        .setSourceKafkaOffset(sequence)
        .setGeneratedAtUnixMs(generatedAt)
        .setIsSnapshot(true)
        .addBids(PriceLevel.newBuilder().setPriceUnits(100_000).setQuantityShares(sequence * 100))
        .build();
  }

  private static void createTopic(String bootstrap) throws Exception {
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1)))
          .all().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }
  }

  private static PostgreSQLContainer postgres(String run) {
    return new PostgreSQLContainer("postgres:18.4")
        .withLabel("simplematch.test", "marketdata-streamer-acceptance")
        .withLabel("simplematch.run", run)
        .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(768L << 20))
        .withStartupTimeout(Duration.ofSeconds(90));
  }

  private static KafkaContainer kafka(String run) {
    return new KafkaContainer("apache/kafka:4.4.0")
        .withLabel("simplematch.test", "marketdata-streamer-acceptance")
        .withLabel("simplematch.run", run)
        .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(1024L << 20))
        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
        .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .withStartupTimeout(Duration.ofMinutes(2));
  }
}
