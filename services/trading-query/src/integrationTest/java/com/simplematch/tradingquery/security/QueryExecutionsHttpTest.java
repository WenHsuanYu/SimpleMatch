package com.simplematch.tradingquery.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.simplematch.tradingquery.TradingQueryApplication;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionStore;
import com.simplematch.tradingquery.store.ProjectionTestDatabase;
import java.util.HexFormat;
import java.util.UUID;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(classes = TradingQueryApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.MOCK,
    properties = "spring.main.web-application-type=servlet")
@ActiveProfiles("test")
@Import(QueryAccountSummaryHttpTest.DatabaseConfiguration.class)
class QueryExecutionsHttpTest {
  @Autowired private WebApplicationContext context;
  @Autowired private ProjectionStore store;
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
    assertThat(store.findOrder(QueryOrderHttpFixtures.MISSING_PARENT.toString())).isEmpty();
  }

  @AfterEach
  void clearOwnedFixtures() {
    dataSource.resetControls();
    ProjectionTestDatabase.clear();
  }

  @Test
  void historySurvivesParentRemovalAndAppliesAccountDayInstrumentSideAndPage()
      throws Exception {
    final var x = QueryOrderHttpFixtures.X_EXECUTED;
    final String first = "00".repeat(19) + "01";
    final String second = "00".repeat(19) + "02";
    final var owner = new JdbcTemplate(ProjectionTestDatabase.migrator());
    owner.update(
        "UPDATE query_service.execution_read_model SET trading_day = DATE '2026-08-10' "
            + "WHERE trade_id = ? AND order_id = ?", x.tradeIdBytes(), x.orderId());
    addExecution(x, second, x.accountId());
    addExecution(x, first, x.accountId());
    owner.update(
        "UPDATE query_service.execution_read_model SET trading_day = DATE '2026-08-11' "
            + "WHERE trade_id IN (?, ?)",
        HexFormat.of().parseHex(first), HexFormat.of().parseHex(second));
    owner.update("DELETE FROM query_service.order_read_model WHERE order_id = ?", x.orderId());
    final String path = "/api/v1/accounts/" + x.accountId() + "/executions";
    final String bearer = "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a");
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("venueMic", "XTAI").param("symbol", "2330").param("side", "SIDE_BUY")
            .param("size", "1").header("Authorization", bearer))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.length()").value(1))
        .andExpect(jsonPath("$.data[0].tradeId").value(first))
        .andExpect(jsonPath("$.data[0].source.tradingDay").value("2026-08-11"));
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("size", "1").param("page", "1").header("Authorization", bearer))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.length()").value(1))
        .andExpect(jsonPath("$.data[0].tradeId").value(second));
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("size", "1").param("page", "2").header("Authorization", bearer))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.length()").value(1))
        .andExpect(jsonPath("$.data[0].tradeId").value(x.tradeId()))
        .andExpect(jsonPath("$.data[0].source.tradingDay").value("2026-08-10"));
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-10")
            .header("Authorization", bearer))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.length()").value(1))
        .andExpect(jsonPath("$.data[0].tradeId").value(x.tradeId()));
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("venueMic", "XTAI").param("symbol", "2317").header("Authorization", bearer))
        .andExpect(status().isOk()).andExpect(jsonPath("$.data").isEmpty());
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("venueMic", "ROCO").param("symbol", "2330").header("Authorization", bearer))
        .andExpect(status().isOk()).andExpect(jsonPath("$.data").isEmpty());
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-10")
            .param("side", "SIDE_SELL").header("Authorization", bearer))
        .andExpect(status().isOk()).andExpect(jsonPath("$.data").isEmpty());
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-b")))
        .andExpect(status().isNotFound()).andExpect(content().string(""));
  }

  @Test
  void rejectsInvalidHistoryRangeInstrumentAndPage() throws Exception {
    final String path = "/api/v1/accounts/" + QueryOrderHttpFixtures.X_EXECUTED.accountId()
        + "/executions";
    final String bearer = "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a");
    http.perform(get(path).param("from", "2026-08-11").param("to", "2026-08-10")
            .header("Authorization", bearer)).andExpect(status().isBadRequest());
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("symbol", "2330").header("Authorization", bearer))
        .andExpect(status().isBadRequest());
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("size", "101").header("Authorization", bearer))
        .andExpect(status().isBadRequest());
    http.perform(get(path).param("from", "2026-08-10").param("to", "2026-08-11")
            .param("page", "-1").header("Authorization", bearer))
        .andExpect(status().isBadRequest());
  }

  @Test
  void grantedParentDisclosesOnlyItsExecutions() throws Exception {
    final var order = QueryOrderHttpFixtures.X_EXECUTED;
    http.perform(get("/api/v1/orders/{id}/executions", order.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.length()").value(1))
        .andExpect(jsonPath("$.data[0].tradeId").value(order.tradeId()))
        .andExpect(jsonPath("$.data[0].order.orderId").value(order.orderId().toString()))
        .andExpect(jsonPath("$.data[0].order.accountId").value(order.accountId().toString()))
        .andExpect(jsonPath("$.data[0].fill.fillQuantityShares").value(5))
        .andExpect(jsonPath("$.freshness.projectionState").value("NO_GAP_RECORDED"));
  }

  @ParameterizedTest
  @CsvSource({
    "client-a,X-with-executions,200", "client-a,X-empty,200",
    "client-a,Y-with-executions,404", "client-a,Y-empty,404",
    "client-b,X-with-executions,404", "client-b,X-empty,404",
    "client-b,Y-with-executions,200", "client-b,Y-empty,200",
    "client-c,X-with-executions,200", "client-c,X-empty,200",
    "client-c,Y-with-executions,200", "client-c,Y-empty,200",
    "operations,X-with-executions,404", "operations,X-empty,404",
    "operations,Y-with-executions,404", "operations,Y-empty,404",
    "client-d,X-with-executions,404", "client-d,X-empty,404",
    "client-d,Y-with-executions,404", "client-d,Y-empty,404"
  })
  void appliesGrantsBeforeReturningAnEmptyOrNonemptyCollection(
      String principal, String name, int expected) throws Exception {
    final var order = QueryOrderHttpFixtures.named(name);
    final var result = http.perform(get("/api/v1/orders/{id}/executions", order.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token(principal)))
        .andExpect(status().is(expected))
        .andExpect(header().string("Cache-Control", Matchers.containsString("no-store")));
    if (expected == 200) {
      result.andExpect(jsonPath("$.data.length()").value(order.tradeId() == null ? 0 : 1))
          .andExpect(jsonPath("$.freshness.partitions").doesNotExist());
      if (order.tradeId() != null) {
        result.andExpect(jsonPath("$.data[0].tradeId").value(order.tradeId()))
            .andExpect(jsonPath("$.data[0].order.orderId").value(order.orderId().toString()))
            .andExpect(jsonPath("$.data[0].order.accountId").value(order.accountId().toString()));
      }
    } else {
      result.andExpect(content().string(""));
    }
  }

  @Test
  void missingParentCannotBeAnAuthorizedEmptyCollection() throws Exception {
    http.perform(get("/api/v1/orders/{id}/executions", QueryOrderHttpFixtures.MISSING_PARENT)
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-c")))
        .andExpect(status().isNotFound()).andExpect(content().string(""));
    http.perform(get("/api/v1/orders/{id}/executions", QueryOrderHttpFixtures.Y_EMPTY.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isNotFound()).andExpect(content().string(""));
  }

  @ParameterizedTest
  @ValueSource(strings = {"not-a-uuid", "1-1-1-1-1", "0198A001-0000-7000-8000-000000000002"})
  void authenticatesBeforeValidatingTheParentUuid(String supplied) throws Exception {
    http.perform(get("/api/v1/orders/{id}/executions", supplied))
        .andExpect(status().isUnauthorized()).andExpect(content().string(""))
        .andExpect(header().string("WWW-Authenticate", "Bearer realm=\"query\""));
    http.perform(
            get("/api/v1/orders/{id}/executions", supplied)
                .header("Authorization", "Bearer " + new QuerySecurityFixtures().token("client-a")))
        .andExpect(status().isUnauthorized())
        .andExpect(
            header().string("WWW-Authenticate", "Bearer realm=\"query\", error=\"invalid_token\""));
    http.perform(get("/api/v1/orders/{id}/executions", supplied)
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isBadRequest()).andExpect(content().string(""));
  }

  @Test
  void forgedClientSelectorsCannotReplaceParentOwnership() throws Exception {
    http.perform(get("/api/v1/orders/{id}/executions", QueryOrderHttpFixtures.Y_EXECUTED.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a"))
        .header("X-Principal", QueryOrderHttpFixtures.POLICY.principalId("client-b"))
        .header("X-Account-Id", QueryAccountHttpFixtures.X)
        .queryParam("accountId", QueryAccountHttpFixtures.X))
        .andExpect(status().isNotFound()).andExpect(content().string(""));
  }

  @Test
  void unavailableOwnershipFailsClosed() throws Exception {
    final var order = QueryOrderHttpFixtures.X_EXECUTED;
    dataSource.unavailable(true);
    http.perform(get("/api/v1/orders/{id}/executions", order.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isServiceUnavailable()).andExpect(content().string(""));
  }

  @Test
  void mismatchedParentIdentityCannotAuthorizeItsCollection() throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    dataSource.returnedOrderIdentity(
        QueryOrderHttpFixtures.Y_EXECUTED.orderId(), parent.accountId());
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-c")))
        .andExpect(status().isServiceUnavailable()).andExpect(content().string(""));
  }

  @Test
  void rejectsAnEntireMixedAccountCollectionRatherThanFilteringForeignRows() throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    addExecution(parent, "00".repeat(19) + "11", QueryOrderHttpFixtures.Y_EXECUTED.accountId());
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-c")))
        .andExpect(status().isServiceUnavailable()).andExpect(content().string(""));
  }

  @Test
  void rejectsAnEntireMixedOrderReplyEvenWhenBothAccountsAreGranted() throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    final String secondTrade = "00".repeat(19) + "12";
    addExecution(parent, secondTrade, parent.accountId());
    dataSource.returnedExecutionIdentity(secondTrade,
        QueryOrderHttpFixtures.X_EMPTY.orderId(), parent.accountId());
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-c")))
        .andExpect(status().isServiceUnavailable()).andExpect(content().string(""));
  }

  @Test
  void preservesDeterministicSourceOrderingForValidMultirowCollection() throws Exception {
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    final String laterTrade = "00".repeat(19) + "13";
    addExecution(parent, laterTrade, parent.accountId());
    http.perform(
            get("/api/v1/orders/{id}/executions", parent.orderId())
                .header(
                    "Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.length()").value(2))
        .andExpect(jsonPath("$.data[0].tradeId").value(parent.tradeId()))
        .andExpect(jsonPath("$.data[1].tradeId").value(laterTrade))
        .andExpect(
            jsonPath("$.data[*].order.orderId")
                .value(Matchers.everyItem(Matchers.is(parent.orderId().toString()))))
        .andExpect(
            jsonPath("$.data[*].order.accountId")
                .value(Matchers.everyItem(Matchers.is(parent.accountId().toString()))));
  }

  @ParameterizedTest
  @ValueSource(strings = {"HEAD", "OPTIONS", "POST", "PUT", "DELETE"})
  void deniesUnapprovedExecutionMethods(String method) throws Exception {
    http.perform(request(HttpMethod.valueOf(method),
        "/api/v1/orders/" + QueryOrderHttpFixtures.X_EMPTY.orderId() + "/executions")
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isForbidden());
  }

  @Test
  void businessDiagnosticsNeverExposeFullCheckpointsOrClaimAnAsOfTime() throws Exception {
    jdbc.update("UPDATE query_service.projection_checkpoint SET recovery_state = 'GAP_DETECTED'"
        + ", updated_at_unix_ms = 2000 WHERE source_topic = 'matching.events'");
    http.perform(get("/api/v1/orders/{id}/executions", QueryOrderHttpFixtures.X_EXECUTED.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.freshness.projectionState").value("RECOVERY_REQUIRED"))
        .andExpect(jsonPath("$.freshness.partitions").doesNotExist());
    new JdbcTemplate(ProjectionTestDatabase.migrator())
        .update("DELETE FROM query_service.projection_checkpoint");
    http.perform(get("/api/v1/orders/{id}/executions", QueryOrderHttpFixtures.X_EMPTY.orderId())
        .header("Authorization", "Bearer " + QueryOrderHttpFixtures.POLICY.token("client-a")))
        .andExpect(status().isOk()).andExpect(jsonPath("$.data").isEmpty())
        .andExpect(jsonPath("$.freshness.projectionState").value("UNKNOWN"))
        .andExpect(jsonPath("$.freshness.asOf").doesNotExist());
  }

  private void addExecution(QueryOrderHttpFixtures.Order parent, String tradeId, UUID accountId) {
    jdbc.update(
        "INSERT INTO query_service.execution_read_model (trade_id, order_id, account_id,"
            + " venue_mic, symbol, side, fill_quantity_shares, fill_price_units,"
            + " cumulative_quantity_shares, leaves_quantity_shares, average_price_units,"
            + " source_event_id, source_partition_id, source_offset_value, executed_at_unix_ms,"
            + " trading_day)"
            + " SELECT ?, order_id, ?, venue_mic, symbol, side, fill_quantity_shares,"
            + " fill_price_units, cumulative_quantity_shares, leaves_quantity_shares,"
            + " average_price_units, source_event_id, source_partition_id, source_offset_value,"
            + " executed_at_unix_ms + 1, trading_day "
            + "FROM query_service.execution_read_model WHERE trade_id = ? AND order_id = ?",
        HexFormat.of().parseHex(tradeId),
        accountId,
        parent.tradeIdBytes(),
        parent.orderId());
  }
}
