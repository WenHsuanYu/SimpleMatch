package com.simplematch.queryservice.security;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.simplematch.queryservice.QueryServiceApplication;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.runtime.QueryProjectionRebuildService;
import com.simplematch.queryservice.store.QueryProjectionStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

/** Tests a separately activated V2 snapshot, not deployment convergence or effective revocation. */
@SpringBootTest(classes = QueryServiceApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.MOCK,
    properties = "spring.main.web-application-type=servlet")
@ActiveProfiles("test")
@Import(QueryAccountSummaryHttpTest.DatabaseConfiguration.class)
class QueryAccountPolicySnapshotHttpTest {
  private static final QuerySecurityFixtures V2 =
      new QuerySecurityFixtures(QueryAccountHttpFixtures.POLICY)
          .property("policy-version", "2")
          .withoutProperty("principals[2].account-grants[1]")
          .property("principals[4].status", "DISABLED");

  @Autowired private WebApplicationContext context;
  @Autowired private QueryProjectionStore store;
  @Autowired private QueryProjectionApplicationService projections;
  @Autowired private QueryProjectionRebuildService rebuild;
  @Autowired private JdbcTemplate jdbc;
  private MockMvc http;

  @DynamicPropertySource
  static void provisionV2Policy(DynamicPropertyRegistry registry) {
    V2.register(registry);
  }

  @BeforeEach
  void prepareOwnedFixture() {
    http = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
    store.resetForReplay();
    QueryAccountHttpFixtures.projectAccounts(projections);
  }

  @AfterEach
  void clearOwnedFixture() {
    store.resetForReplay();
  }

  @Test
  void revokedGrantDoesNotDisableAnotherClientsGrant() throws Exception {
    http.perform(get("/api/v1/accounts/{id}/summary", QueryAccountHttpFixtures.Y)
        .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isNotFound()).andExpect(content().string(""))
        .andExpect(header().string("X-SimpleMatch-Query-Policy-Version", "2"));
    http.perform(get("/api/v1/accounts/{id}/summary", QueryAccountHttpFixtures.X)
        .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.accountId").value(QueryAccountHttpFixtures.X));
    http.perform(get("/api/v1/accounts/{id}/summary", QueryAccountHttpFixtures.Y)
        .header("Authorization", "Bearer " + V2.token("client-b")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.accountId").value(QueryAccountHttpFixtures.Y));
  }

  @Test
  void disabledPrincipalCannotAuthenticate() throws Exception {
    http.perform(get("/api/v1/accounts/{id}/summary", QueryAccountHttpFixtures.X)
        .header("Authorization", "Bearer " + V2.token("client-d")))
        .andExpect(status().isUnauthorized()).andExpect(content().string(""));
  }

  @Test
  void revokedAccountGrantDeniesOrder() throws Exception {
    QueryOrderHttpFixtures.seed(jdbc);
    final var y = QueryOrderHttpFixtures.Y_EXECUTED;
    http.perform(get("/api/v1/orders/{id}", y.orderId())
        .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isNotFound()).andExpect(content().string(""))
        .andExpect(header().string("X-SimpleMatch-Query-Policy-Version", "2"));
    http.perform(get("/api/v1/orders/{id}", QueryOrderHttpFixtures.X_EXECUTED.orderId())
        .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.accountId").value(QueryAccountHttpFixtures.X));
    http.perform(get("/api/v1/orders/{id}", y.orderId())
        .header("Authorization", "Bearer " + V2.token("client-b")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.accountId").value(QueryAccountHttpFixtures.Y));
  }

  @Test
  void disabledIdentityCannotReadOrder() throws Exception {
    QueryOrderHttpFixtures.seed(jdbc);
    final var order = QueryOrderHttpFixtures.X_EXECUTED;
    http.perform(get("/api/v1/orders/{id}", order.orderId())
        .header("Authorization", "Bearer " + V2.token("client-d")))
        .andExpect(status().isUnauthorized()).andExpect(content().string(""));
  }

  @Test
  void revokedGrantDoesNotAlterAuthorizedExecutionsAccess() throws Exception {
    QueryOrderHttpFixtures.seed(jdbc);
    final var x = QueryOrderHttpFixtures.X_EXECUTED;
    final var y = QueryOrderHttpFixtures.Y_EXECUTED;
    http.perform(get("/api/v1/orders/{id}/executions", y.orderId())
        .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isNotFound()).andExpect(content().string(""))
        .andExpect(header().string("X-SimpleMatch-Query-Policy-Version", "2"));
    http.perform(
            get("/api/v1/orders/{id}/executions", x.orderId())
                .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data[0].orderId").value(x.orderId().toString()))
        .andExpect(jsonPath("$.data[0].accountId").value(QueryAccountHttpFixtures.X));
    http.perform(
            get("/api/v1/orders/{id}/executions", y.orderId())
                .header("Authorization", "Bearer " + V2.token("client-b")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data[0].orderId").value(y.orderId().toString()))
        .andExpect(jsonPath("$.data[0].accountId").value(QueryAccountHttpFixtures.Y));
  }

  @Test
  void disabledIdentityCannotReadExecutions() throws Exception {
    QueryOrderHttpFixtures.seed(jdbc);
    final var parent = QueryOrderHttpFixtures.X_EXECUTED;
    http.perform(get("/api/v1/orders/{id}/executions", parent.orderId())
        .header("Authorization", "Bearer " + V2.token("client-d")))
        .andExpect(status().isUnauthorized()).andExpect(content().string(""));
  }

  @Test
  void disabledPrincipalCannotReadMarket() throws Exception {
    QueryMarketHttpFixtures.install(rebuild);
    http.perform(get("/api/v1/market-reference/{day}/XTAI/2330", QueryMarketHttpFixtures.DAY)
        .header("Authorization", "Bearer " + V2.token("client-d")))
        .andExpect(status().isUnauthorized()).andExpect(content().string(""));
  }

  @Test
  void removingAnAccountGrantDoesNotRemoveIndependentMarketPermission() throws Exception {
    final var artifact = QueryMarketHttpFixtures.install(rebuild);
    http.perform(get("/api/v1/market-reference/{day}/XTAI/2330", QueryMarketHttpFixtures.DAY)
        .header("Authorization", "Bearer " + V2.token("client-c")))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.data.artifactId").value(artifact.identity().value()));
  }
}
