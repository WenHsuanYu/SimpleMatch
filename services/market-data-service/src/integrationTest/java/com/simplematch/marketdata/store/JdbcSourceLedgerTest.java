package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketdata.store.JdbcSourceLedger.Outcome;
import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.common.Uuid;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.TransactionSystemException;

/** Actual PostgreSQL source-ledger contract, independent of Kafka and public gRPC transport. */
class JdbcSourceLedgerTest {
  private DataSource dataSource;
  private JdbcTemplate jdbc;
  private final JdbcSourceLedger ledger = new JdbcSourceLedger();
  private boolean pinned;
  private final Generation generation = new Generation(
      UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
      "a".repeat(64), "stable-least-loaded-v1", 5);

  @BeforeEach
  void migrateFreshOwnerSchema() {
    dataSource = PostgresTestDatabase.create("market-data-service");
    jdbc = new JdbcTemplate(dataSource);

    Flyway.configure().dataSource(dataSource)
        .schemas("market_data")
        .defaultSchema("market_data")
        .locations("classpath:db/migration/market-data-service")
        .createSchemas(false)
        .load().migrate();
  }

  @Nested
  class SourceCommitContract {
    @Test
    void emptySchemaDoesNotPretendToHaveProvenInitialSourceBoundary() throws Exception {
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.verifyCheckpoint(connection, 0))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("generation");
      }
    }

    @Test
    void appendingBeforeVerifiedSourcePinMustNotCreateGeneration() throws Exception {
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.append(connection, record(0, 0, 1, 0)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("verified");
        connection.rollback();
      }
      assertThat(count("market_data_generation")).isZero();
      assertThat(count("market_data_source_inbox")).isZero();
    }

    @Test
    void allFivePhysicalPartitionsCommitContiguousOffsetsAndExactSourcePrefixes() throws Exception {
      for (int partition = 0; partition < 5; partition++) {
        final int physicalPartition = partition;
        final SourceRecord first = record(physicalPartition, 0, 1, 0);
        final SourceRecord second = record(physicalPartition, 1, 2, 1);
        assertThat(committed(first)).isEqualTo(Outcome.APPENDED);
        assertThat(committed(second)).isEqualTo(Outcome.APPENDED);
        assertThat(committed(first)).isEqualTo(Outcome.PHYSICAL_REPLAY);
        final byte[] expectedPrefix = prefix(prefix(new byte[32], first), second);
        final byte[] expectedProvenance =
            provenance(provenance(new byte[32], first), second);
        try (var connection = transaction()) {
          final var checkpoint = ledger.verifyCheckpoint(connection, physicalPartition);
          assertThat(checkpoint.expectedNextOffset()).isEqualTo(2);
          assertThat(checkpoint.generationId()).isEqualTo(generation.id());
          assertThat(checkpoint.prefixSha256()).isEqualTo(expectedPrefix);
          assertThat(checkpoint.sourceProvenanceSha256()).isEqualTo(expectedProvenance);
        }
      }
      assertThat(count("market_data_source_inbox")).isEqualTo(10);
      assertThat(count("market_data_partition_progress")).isEqualTo(5);
      assertThat(count("market_data_generation")).isEqualTo(1);
    }

    @Test
    void sameEventAtNewPositionIsBusinessDuplicateButChangedIdentityAndGapsFailClosed()
        throws Exception {
      final SourceRecord first = record(0, 0, 7, 17);
      assertThat(committed(first)).isEqualTo(Outcome.APPENDED);
      assertThat(committed(record(0, 1, 7, 17))).isEqualTo(Outcome.BUSINESS_REPLAY);
      assertThat(committed(record(0, 2, 8, 18))).isEqualTo(Outcome.APPENDED);
      for (var rejected : new SourceRecord[] {
          record(0, 0, 9, 17),
          record(0, 1, 7, 19),
          record(0, 3, 7, 19),
          record(0, 5, 10, 20),
          record(4, 1, 11, 21)
      }) {
        assertThatThrownBy(() -> committed(rejected))
            .isInstanceOf(IllegalStateException.class);
      }
      final Generation conflicting = new Generation(
          UUID.randomUUID(), generation.tradingSessionId(),
          generation.artifactDay(), generation.artifactSha256(),
          generation.routingAlgorithmVersion(), generation.partitionCount());
      assertThatThrownBy(() -> committed(new SourceRecord(
          conflicting,
          new JdbcSourceLedger.PhysicalOffset(0, 3, 19, 101),
          new JdbcSourceLedger.EventFingerprint(eventKey(10), hash(20)))))
          .isInstanceOf(IllegalStateException.class);
      try (var connection = transaction()) {
        assertThat(ledger.verifyCheckpoint(connection, 0).expectedNextOffset()).isEqualTo(3);
        assertThat(ledger.verifyCheckpoint(connection, 4).expectedNextOffset()).isZero();
      }
      assertThat(count("market_data_source_inbox")).isEqualTo(3);
    }

    @Test
    void failedBookMutationRollsBackSourceInboxGenerationAndCheckpoint() throws Exception {
      try (var connection = transaction()) {
        ledger.pin(connection, sourceProof());
        assertThat(ledger.append(connection, record(0, 0, 1, 0))).isEqualTo(Outcome.APPENDED);
        final var txJdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
        assertThatThrownBy(() -> txJdbc.execute(
            "INSERT INTO market_data.market_data_order_book_entries(order_id) "
                + "VALUES ('00000000-0000-0000-0000-000000000001')"))
            .isInstanceOf(DataAccessException.class)
            .rootCause()
            .isInstanceOf(SQLException.class);
        connection.rollback();
      }
      assertThat(count("market_data_source_inbox")).isZero();
      assertThat(count("market_data_partition_progress")).isZero();
      assertThat(count("market_data_generation")).isZero();
      assertThat(committed(record(0, 0, 1, 0))).isEqualTo(Outcome.APPENDED);
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
      assertThatThrownBy(() -> {
        try (var connection = dataSource.getConnection()) {
          ledger.append(connection, record(0, 1, 2, 1));
        }
      }).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void coldSourceSnapshotRejectsContendedProgressTableAndRecoversAfterUnlock()
        throws Exception {
      assertThat(committed(record(0, 0, 1, 0))).isEqualTo(Outcome.APPENDED);
      try (var blocker = transaction()) {
        new JdbcTemplate(new SingleConnectionDataSource(blocker, true))
            .execute(
                "LOCK TABLE market_data.market_data_partition_progress "
                    + "IN ACCESS EXCLUSIVE MODE");
        final var read = new FutureTask<>(() -> JdbcPinnedSourceSnapshot.read(new DataSourceTransactionManager(dataSource), Duration.ofSeconds(15)));
        final var worker = Thread.ofVirtual().start(read);
        try {
          assertThatThrownBy(() -> read.get(5, TimeUnit.SECONDS))
              .isInstanceOf(ExecutionException.class)
              .rootCause().isInstanceOf(SQLException.class)
              .extracting(failure -> ((SQLException) failure).getSQLState())
              .isEqualTo("55P03");
          // A shorter whole-transaction budget takes precedence over lock_timeout.
          assertThatThrownBy(() -> JdbcPinnedSourceSnapshot.read(new DataSourceTransactionManager(dataSource), Duration.ofSeconds(1)))
              .isInstanceOfSatisfying(TransactionSystemException.class, failure ->
                  assertThat(failure.getOriginalException()).rootCause()
                      .isInstanceOf(SQLException.class)
                      .extracting(cause -> ((SQLException) cause).getSQLState())
                      .isEqualTo("25P04"));
        } finally {
          blocker.rollback();
          worker.join(5_000);
          assertThat(worker.isAlive()).isFalse();
        }
      }
      final var recovered = JdbcPinnedSourceSnapshot.read(new DataSourceTransactionManager(dataSource), Duration.ofSeconds(15));
      assertThat(recovered.boundary().generation()).isEqualTo(generation);
      assertThat(recovered.checkpoint(0).expectedNextOffset()).isEqualTo(1);
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
    }
  }

  @Nested
  class DurableProgressIntegrity {
    @Test
    void checkpointRefusesRewrittenInboxInsteadOfTrustingProgress() throws Exception {
      assertThat(committed(record(0, 0, 1, 0))).isEqualTo(Outcome.APPENDED);
      jdbc.update(
          """
          UPDATE market_data.market_data_source_inbox
          SET payload_sha256 = ? WHERE partition_id=0 AND offset_value=0
          """, hash(99));
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.verifyCheckpoint(connection, 0))
            .isInstanceOf(IllegalStateException.class);
      }
      assertThat(count("market_data_partition_progress")).isEqualTo(5);
    }

    @Test
    void checkpointRejectsRewrittenSourceInputOffset() throws Exception {
      assertThat(committed(record(0, 0, 1, 17))).isEqualTo(Outcome.APPENDED);
      jdbc.update(
          """
          UPDATE market_data.market_data_source_inbox
          SET source_input_offset = 18 WHERE partition_id = 0 AND offset_value = 0
          """);
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.verifyCheckpoint(connection, 0))
            .isInstanceOf(IllegalStateException.class);
      }
    }

    @Test
    void pinnedGenerationNeverSynthesizesMissingDurablePartitionProgress() throws Exception {
      final VerifiedSourceBoundary proof = sourceProof();
      try (var connection = transaction()) {
        ledger.pin(connection, proof);
        assertThat(ledger.append(connection, record(0, 0, 1, 17)))
            .isEqualTo(Outcome.APPENDED);
        connection.commit();
      }
      jdbc.update("DELETE FROM market_data.market_data_partition_progress "
          + "WHERE partition_id = 4");
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.verifyCheckpoint(connection, 4))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("progress");
      }
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.pin(connection, proof))
            .isInstanceOf(IllegalStateException.class);
        connection.rollback();
      }
      jdbc.update("DELETE FROM market_data.market_data_partition_progress "
          + "WHERE partition_id = 0");
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.append(connection, record(0, 1, 2, 18)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("progress");
        connection.rollback();
      }
      try (var connection = transaction()) {
        assertThatThrownBy(() -> ledger.pin(connection, proof))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("progress");
        connection.rollback();
      }
    }
  }

  private Outcome committed(SourceRecord record) throws Exception {
    try (var connection = transaction()) {
      try {
        if (!pinned) {
          ledger.pin(connection, sourceProof());
        }
        final Outcome result = ledger.append(connection, record);
        connection.commit();
        pinned = true;
        return result;
      } catch (Exception failure) {
        connection.rollback();
        throw failure;
      }
    }
  }

  private VerifiedSourceBoundary sourceProof() {
    return new VerifiedSourceBoundary(
        generation,
        "sha256:" + "b".repeat(64),
        new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
        new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32]));
  }

  private Connection transaction() throws SQLException {
    final Connection connection = dataSource.getConnection();
    connection.setAutoCommit(false);
    return connection;
  }

  private int count(String table) {
    return Objects.requireNonNull(jdbc.queryForObject(
        "SELECT count(*) FROM market_data." + table, Integer.class),
        "PostgreSQL count query must return a row");
  }

  private SourceRecord record(int partition, long offset, int id, long sourceInputOffset) {
    final int physicalIdentity = id + partition * 30;
    return new SourceRecord(
        generation,
        new JdbcSourceLedger.PhysicalOffset(partition, offset, sourceInputOffset, 100L + offset),
        new JdbcSourceLedger.EventFingerprint(
            eventKey(physicalIdentity), hash(physicalIdentity + 40)));
  }

  private static byte[] eventKey(int value) {
    final byte[] key = new byte[20];
    Arrays.fill(key, (byte) value);
    return key;
  }

  private static byte[] hash(int value) {
    final byte[] digest = new byte[32];
    Arrays.fill(digest, (byte) value);
    return digest;
  }

  private static byte[] prefix(byte[] previous, SourceRecord record) throws Exception {
    final MessageDigest digest = MessageDigest.getInstance("SHA-256");
    digest.update(previous);
    digest.update(ByteBuffer.allocate(Long.BYTES).putLong(record.offset()).array());
    digest.update(record.eventId());
    digest.update(record.payloadSha256());
    return digest.digest();
  }

  private static byte[] provenance(byte[] previous, SourceRecord record) throws Exception {
    final MessageDigest digest = MessageDigest.getInstance("SHA-256");
    digest.update(previous);
    digest.update(ByteBuffer.allocate(Long.BYTES).putLong(record.offset()).array());
    digest.update(record.eventId());
    digest.update(record.payloadSha256());
    digest.update(ByteBuffer.allocate(Long.BYTES).putLong(record.sourceInputOffset()).array());
    return digest.digest();
  }
}
