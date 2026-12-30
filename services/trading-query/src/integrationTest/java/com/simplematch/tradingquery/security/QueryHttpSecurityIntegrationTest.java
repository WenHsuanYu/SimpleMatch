package com.simplematch.tradingquery.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.simplematch.tradingquery.TradingQueryApplication;
import com.simplematch.tradingquery.store.ProjectionTestDatabase;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import javax.sql.DataSource;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@AutoConfigureMetrics
@SpringBootTest(
    classes = TradingQueryApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.MOCK,
    properties = {
      "spring.main.web-application-type=servlet",
      "management.server.port=",
      "management.endpoints.web.exposure.include=health,prometheus"
    })
@ActiveProfiles("test")
@Import(QueryHttpSecurityIntegrationTest.DatabaseConfiguration.class)
class QueryHttpSecurityIntegrationTest {
  private static final QuerySecurityFixtures FIXTURES =
      new QuerySecurityFixtures()
          // Disabled D is an isolated authentication-negative variant of the approved
          // five-principal matrix.
          .status("client-d", QueryPrincipalStatus.DISABLED)
          .credential("operations-expired", "operations", true, Instant.EPOCH)
          .credential("operations-disabled", "operations", false, Instant.now().plusSeconds(3600));

  @Autowired private WebApplicationContext context;
  @Autowired private FaultInjectingDataSource dataSource;
  @Autowired private JdbcQuerySecurityStore securityStore;
  private MockMvc http;

  @BeforeEach
  void configureHttp() {
    http = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
    ProjectionTestDatabase.clear();
    FIXTURES.seed(securityStore);
    new JdbcTemplate(dataSource).update("INSERT INTO query_service.projection_checkpoint "
        + "(source_topic, partition_id, last_processed_offset, recovery_state, updated_at_unix_ms)"
        + " VALUES ('matching.events', 0, 16, 'GAP_DETECTED', 1000)");
  }

  @AfterEach
  void clearOwnedHttpFixture() {
    dataSource.unavailable = false;
    ProjectionTestDatabase.clear();
  }

  @Test
  void requiresAuthenticationBeforeReadingOperationalFreshness() throws Exception {
    http.perform(get("/api/v1/freshness"))
        .andExpect(status().isUnauthorized())
        .andExpect(header().string("WWW-Authenticate", "Bearer realm=\"query\""))
        .andExpect(header().string("Cache-Control", Matchers.containsString("no-store")));
    http.perform(get("/api/v1/freshness").param("access_token", FIXTURES.token("operations")))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void operationsPrincipalReadsDurableFreshnessWithoutAccountGrants() throws Exception {
    http.perform(authenticated(get("/api/v1/freshness"), "operations"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.partitions[0].sourceTopic").value("matching.events"))
        .andExpect(jsonPath("$.partitions[0].lastProcessedOffset").value(16))
        .andExpect(jsonPath("$.partitions[0].recoveryState").value("GAP_DETECTED"))
        .andExpect(header().string("X-SimpleMatch-Query-Policy-Version", "1"))
        .andExpect(header().string("Cache-Control", Matchers.containsString("no-store")))
        .andExpect(header().doesNotExist("Set-Cookie"))
        .andDo(
            result ->
                assertThat(
                        result
                            .getResponse()
                            .getContentAsString()
                            .contains(FIXTURES.token("operations")))
                    .isFalse());
  }

  @Test
  void accountGrantDoesNotImplyOperationsReadPermission() throws Exception {
    http.perform(authenticated(get("/api/v1/freshness"), "client-a"))
        .andExpect(status().isForbidden())
        .andExpect(header().string("Cache-Control", Matchers.containsString("no-store")))
        .andDo(
            result ->
                assertThat(result.getResponse().getContentAsString())
                    .doesNotContain("matching.events"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"client-d", "operations-expired", "operations-disabled"})
  void inactiveIdentityAndCredentialVariantsCannotAuthenticate(String alias) throws Exception {
    http.perform(authenticated(get("/api/v1/freshness"), alias))
        .andExpect(status().isUnauthorized())
        .andExpect(
            header().string("WWW-Authenticate", "Bearer realm=\"query\", error=\"invalid_token\""));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"Bearer short", "Basic untrusted", "Bearer", "Bearer a,b", "Bearer \tinvalid"})
  void rejectsMalformedOrUnsupportedAuthenticationSchemes(String supplied) throws Exception {
    http.perform(get("/api/v1/freshness").header("Authorization", supplied))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void rejectsDuplicateAuthorizationHeaders() throws Exception {
    http.perform(
            get("/api/v1/freshness")
                .header(
                    "Authorization",
                    "Bearer " + FIXTURES.token("operations"),
                    "Bearer " + FIXTURES.token("client-a")))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void forgedIdentityHeadersCannotEstablishPrincipal() throws Exception {
    http.perform(
            get("/api/v1/freshness")
                .header("X-Principal", FIXTURES.principalId("operations"))
                .header("X-Account-Id", "untrusted-account")
                .header("X-Client-Cert", "untrusted-certificate"))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void explicitAuthenticationDoesNotCreateSessionOrAuthorizeTheNextRequest() throws Exception {
    http.perform(authenticated(get("/api/v1/freshness"), "operations"))
        .andExpect(status().isOk())
        .andExpect(header().doesNotExist("Set-Cookie"));
    http.perform(get("/api/v1/freshness")).andExpect(status().isUnauthorized());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "/api/v1/market-reference/2026-10-23/XTAI/2330",
        "/api/v1/market-reference/2026-10-23/XTAI/2330/extra",
        "/api/v1/unknown",
        "/actuator/metrics",
        "/actuator/info",
        "/actuator/health",
        "/login"
      })
  void convertedIdentityCannotEnableUnknownBusinessOrManagementRoutes(String path)
      throws Exception {
    http.perform(authenticated(get(path), "operations")).andExpect(status().isForbidden());
  }

  @ParameterizedTest
  @ValueSource(strings = {"HEAD", "OPTIONS", "POST", "PUT", "DELETE"})
  void deniesUnapprovedMethodsOnFreshness(String method) throws Exception {
    http.perform(
            authenticated(request(HttpMethod.valueOf(method), "/api/v1/freshness"), "operations"))
        .andExpect(status().isForbidden());
  }

  @ParameterizedTest
  @ValueSource(strings = {"/actuator/health/liveness", "/actuator/health/readiness"})
  void permitsOnlyMinimalInfrastructureHealth(String path) throws Exception {
    http.perform(get(path))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("UP"))
        .andExpect(jsonPath("$.components").doesNotExist())
        .andExpect(jsonPath("$.details").doesNotExist());
  }

  @Test
  void permitsOnlyReadOnlyExposedPrometheusScrape() throws Exception {
    http.perform(get("/actuator/prometheus"))
        .andExpect(status().isOk())
        .andDo(result -> assertThat(result.getResponse().getContentAsString())
            .contains("jvm_memory_used_bytes"));
    http.perform(authenticated(post("/actuator/prometheus"), "operations"))
        .andExpect(status().isForbidden());
    http.perform(authenticated(get("/actuator/prometheus/extra"), "operations"))
        .andExpect(status().isForbidden());
  }

  @Test
  void unregisteredCredentialAndFixSessionHeadersDoNotCreateQueryIdentity() throws Exception {
    final String foreignCredential = new QuerySecurityFixtures().token("client-a");
    http.perform(
            get("/api/v1/freshness")
                .header("Authorization", "Bearer " + foreignCredential)
                .header("X-FIX-Session", "FIX.4.4:SIMCLIENT->SIMPLEMATCH"))
        .andExpect(status().isUnauthorized());
  }

  private MockHttpServletRequestBuilder authenticated(
      MockHttpServletRequestBuilder request, String alias) {
    return request.header("Authorization", "Bearer " + FIXTURES.token(alias));
  }

  @Test
  void unavailableDurableFreshnessFailsClosedWithSanitizedServiceUnavailable() throws Exception {
    dataSource.unavailable = true;
    try {
      http.perform(authenticated(get("/api/v1/freshness"), "operations"))
          .andExpect(status().isServiceUnavailable())
          .andExpect(header().string("Cache-Control", Matchers.containsString("no-store")))
          .andDo(result -> assertThat(result.getResponse().getContentAsString()).isEmpty());
    } finally {
      dataSource.unavailable = false;
    }
  }

  static final class FaultInjectingDataSource extends DelegatingDataSource {
    private boolean unavailable;

    FaultInjectingDataSource(DataSource delegate) {
      super(delegate);
    }

    @Override
    public Connection getConnection() throws SQLException {
      requireAvailable();
      return super.getConnection();
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
      requireAvailable();
      return super.getConnection(username, password);
    }

    private void requireAvailable() throws SQLException {
      if (unavailable) {
        throw new SQLException("The test database is unavailable (injected failure)");
      }
    }
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class DatabaseConfiguration {
    @Bean
    FaultInjectingDataSource queryHttpTestDataSource() {
      return new FaultInjectingDataSource(ProjectionTestDatabase.open());
    }
  }
}
