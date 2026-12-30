package com.simplematch.tradingquery.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.simplematch.tradingquery.TradingQueryApplication;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionTestDatabase;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.json.JsonMapper;

/** PostgreSQL snapshot evidence only; this does not prove immediate ownership-change revocation. */
@SpringBootTest(classes = TradingQueryApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.MOCK,
    properties = "spring.main.web-application-type=servlet")
@ActiveProfiles("test")
@Import(QueryAccountSummaryHttpTest.DatabaseConfiguration.class)
class QueryExecutionsSnapshotHttpTest {
  @Autowired private WebApplicationContext context;
  @Autowired private ProjectionApplicationService projections;
  @Autowired private JdbcQuerySecurityStore securityStore;
  @Autowired private JdbcTemplate jdbc;
  @Autowired private QueryReadTestDataSource dataSource;
  private MockMvc http;

  @DynamicPropertySource
  static void provisionDay(DynamicPropertyRegistry registry) {
    QueryOrderHttpFixtures.registerDay(registry);
  }

  @BeforeEach
  void prepareOwnedFixtures() {
    http = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
    dataSource.resetControls();
    ProjectionTestDatabase.clear();
    QueryOrderHttpFixtures.POLICY.seed(securityStore);
    QueryAccountHttpFixtures.projectAccounts(projections);
    QueryOrderHttpFixtures.seed(jdbc);
  }

  @AfterEach
  void clearOwnedFixtures() {
    dataSource.resetControls();
    ProjectionTestDatabase.clear();
  }

  @Test
  void concurrentParentAndExecutionUpdateCannotMixOwnershipPayloadOrDiagnostics() throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    final var newOwner = QueryOrderHttpFixtures.Y_EXECUTED.accountId();
    completeReadAcrossWrite(false, writer -> {
      writer.update("UPDATE query_service.order_read_model SET account_id = ? WHERE order_id = ?",
          newOwner, parent.orderId());
      writer.update("UPDATE query_service.execution_read_model SET account_id = ?, "
          + "fill_quantity_shares = 6, cumulative_quantity_shares = 6 WHERE order_id = ?",
          newOwner, parent.orderId());
      writer.update("UPDATE query_service.projection_checkpoint SET recovery_state = 'GAP_DETECTED'"
          + ", updated_at_unix_ms = 2000 WHERE source_topic = 'matching.events'");
    });
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isNotFound()).andExpect(content().string(""));
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-b")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data[0].order.accountId").value(newOwner.toString()))
        .andExpect(jsonPath("$.data[0].fill.fillQuantityShares").value(6))
        .andExpect(jsonPath("$.freshness.projectionState").value("RECOVERY_REQUIRED"));
  }

  @Test
  void parentDeletionAfterCollectionReadCannotMixNewDiagnosticsIntoOldData() throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    completeReadAcrossWrite(
        true,
        writer -> {
          writer.update(
              "DELETE FROM query_service.execution_read_model WHERE order_id = ?",
              parent.orderId());
          writer.update(
              "DELETE FROM query_service.order_read_model WHERE order_id = ?", parent.orderId());
          writer.update("UPDATE query_service.projection_checkpoint "
              + "SET recovery_state = 'GAP_DETECTED', updated_at_unix_ms = 2000 "
              + "WHERE source_topic = 'matching.events'");
        });
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isNotFound()).andExpect(content().string(""));
  }

  private void completeReadAcrossWrite(boolean pauseAfterExecutions, Consumer<JdbcTemplate> write)
      throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    final CountDownLatch pausedRead = new CountDownLatch(1);
    final CountDownLatch committed = new CountDownLatch(1);
    final Runnable pause = () -> {
      pausedRead.countDown();
      awaitWriter(committed);
    };
    if (pauseAfterExecutions) {
      dataSource.afterExecutionsRead(pause);
    } else {
      dataSource.afterOrderRead(pause);
    }
    try (var executor = Executors.newSingleThreadExecutor()) {
      final var inFlight = executor.submit(() -> http.perform(
          get("/api/v1/orders/{id}/executions", parent.orderId())
              .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
          .andExpect(status().isOk()).andReturn());
      try {
        assertThat(pausedRead.await(3, TimeUnit.SECONDS)).isTrue();
        final var owner = ProjectionTestDatabase.migrator();
        final TransactionTemplate writer =
            new TransactionTemplate(new DataSourceTransactionManager(owner));
        writer.setTimeout(5);
        writer.executeWithoutResult(status -> write.accept(new JdbcTemplate(owner)));
      } finally {
        committed.countDown();
      }
      final var body = inFlight.get(5, TimeUnit.SECONDS).getResponse().getContentAsString();
      final var json = JsonMapper.builder().build().readTree(body);
      assertThat(json.at("/data").size()).isEqualTo(1);
      assertThat(json.at("/data/0/order/orderId").asString()).isEqualTo(parent.orderId().toString());
      assertThat(json.at("/data/0/order/accountId").asString()).isEqualTo(parent.accountId().toString());
      assertThat(json.at("/data/0/fill/fillQuantityShares").asLong()).isEqualTo(5);
      assertThat(json.at("/freshness/projectionState").asString()).isEqualTo("NO_GAP_RECORDED");
      assertThat(json.at("/freshness").size()).isEqualTo(1);
    }
  }

  private static void awaitWriter(CountDownLatch committed) {
    try {
      if (!committed.await(3, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Concurrent test writer did not finish");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Concurrent execution probe was interrupted", interrupted);
    }
  }
}
