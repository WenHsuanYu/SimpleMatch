package com.simplematch.marketdata.store;

import java.time.Duration;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Pins the first legal retained Kafka source in PostgreSQL.
 *
 * <p>A new generation may be pinned only after all selected retained Open Barriers are verified
 * and every matching.events partition is empty. Restart never creates a new generation,
 * clears progress, or infers a missing Kafka boundary from existing business events.
 */
final class SourceGenerationBootstrap {
  private SourceGenerationBootstrap() {}

  /** Pins an absent generation using default DB and verification poll timeouts. */
  static void pinIfAbsent(
      MarketDataRuntime.Source source, DataSourceTransactionManager manager) {
    pinIfAbsent(
        source,
        manager,
        JdbcTransactionDeadline.DEFAULT,
        JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);
  }

  /** Pins an absent generation; the reader proves every assignment before seeking. */
  static void pinIfAbsent(
      MarketDataRuntime.Source source,
      DataSourceTransactionManager manager,
      JdbcTransactionDeadline transactionDeadline,
      Duration queryTimeout) {
    if (!hasPinnedGeneration(manager, queryTimeout)) {
      final var verified = new KafkaRetainedSourceVerifier(source.polling().verificationPollTimeout()).verify(source.bootstrap(), source.generation(), source.matchingImage(), source.proofTimeout());
      pinFresh(manager, verified, transactionDeadline);
    }
  }

  private static boolean hasPinnedGeneration(
      DataSourceTransactionManager manager, Duration queryTimeout) {
    return JdbcClient.create(manager.getDataSource())
        .sql("SELECT EXISTS (SELECT 1 FROM market_data.market_data_generation WHERE singleton=TRUE)")
        .withQueryTimeout(JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout))
        .query(Boolean.class)
        .single();
  }

  private static void pinFresh(DataSourceTransactionManager manager,
      VerifiedSourceBoundary verified, JdbcTransactionDeadline transactionDeadline) {
    final var jdbc = new JdbcTemplate(manager.getDataSource());
    final var transaction = new TransactionTemplate(manager);
    transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    transaction.executeWithoutResult(status ->
        jdbc.execute((ConnectionCallback<Void>) connection -> {
          transactionDeadline.apply(connection);
          new JdbcSourceLedger().pin(connection, verified);
          return null;
        }));
  }
}
