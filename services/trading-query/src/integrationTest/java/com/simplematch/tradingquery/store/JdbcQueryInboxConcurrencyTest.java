package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Real PostgreSQL conflict arbitration under two independent application transactions. */
class JdbcQueryInboxConcurrencyTest {
  @Test
  @Timeout(value = 1, unit = TimeUnit.MINUTES)
  void concurrentSameEventClaimsRemainQueryableInTheLosingTransaction() throws Exception {
    try (var database = new QueryRuntimeTestDatabase()) {
      database.install();
      final var runtime = database.source(Principal.QUERY_RUNTIME);
      final var migrator = new JdbcTemplate(database.source(Principal.QUERY_MIGRATOR));
      final var jdbc = new JdbcTemplate(runtime);
      final var state = new JdbcProjectionState(jdbc);
      final var source = new ProjectionSource("account.lifecycle", 0, 0L, 100L);
      final var transactions = new TransactionTemplate(new DataSourceTransactionManager(runtime));
      migrator.update(
          "INSERT INTO query_service.projection_checkpoint (source_topic, partition_id, "
              + "last_processed_offset, recovery_state, updated_at_unix_ms) "
              + "VALUES ('account.lifecycle', 0, 0, 'READY', 100)");

      try (Connection gate = database.login(Principal.QUERY_MIGRATOR)) {
        gate.setAutoCommit(false);
        new JdbcTemplate(new SingleConnectionDataSource(gate, true))
            .execute("LOCK TABLE query_service.projection_inbox IN SHARE MODE");
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
          final Callable<Boolean> claim = () -> transactions.execute(
              ignored -> state.claimInbox(
                  "0198a001-0000-7000-8000-000000000001", new byte[32], source));
          final var first = workers.submit(claim);
          final var second = workers.submit(claim);
          try {
            awaitBothClaimsBlocked(migrator);
          } finally {
            gate.rollback();
          }
          assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)))
              .containsExactlyInAnyOrder(true, false);
        }
      }
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM query_service.projection_inbox", Integer.class)).isOne();
      assertThatThrownBy(() -> transactions.execute(ignored ->
          state.claimInbox("0198a001-0000-7000-8000-000000000002", new byte[32], source)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("conflicting INSERT");
      assertThat(jdbc.queryForObject(
          "SELECT count(*) FROM query_service.projection_inbox", Integer.class)).isOne();
    }
  }

  private static void awaitBothClaimsBlocked(JdbcTemplate observer) throws InterruptedException {
    final long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      final Integer waiting = observer.queryForObject(
          "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'relation' "
              + "AND relation = 'query_service.projection_inbox'::regclass", Integer.class);
      if (waiting != null && waiting >= 2) {
        return;
      }
      Thread.sleep(25);
    }
    throw new AssertionError("Both Query inbox claims did not reach the PostgreSQL insert");
  }
}
