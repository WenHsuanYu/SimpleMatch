package com.simplematch.tradingquery.security;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.simplematch.tradingquery.TradingQueryApplication;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionTestDatabase;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(
    classes = TradingQueryApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.MOCK,
    properties = {
      "spring.main.web-application-type=servlet",
      "simplematch.trading-query.operator-token=test-query-operator-token"
    })
@ActiveProfiles("test")
@Import(QueryHttpSecurityIntegrationTest.DatabaseConfiguration.class)
class HttpQuerySecurityAdminControllerTest {
  private static final String OPERATOR_TOKEN = "test-query-operator-token";

  @Autowired private WebApplicationContext context;
  @Autowired private ProjectionApplicationService projections;
  private MockMvc http;

  @BeforeEach
  void setUp() {
    http = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
    ProjectionTestDatabase.clear();
  }

  @AfterEach
  void tearDown() {
    ProjectionTestDatabase.clear();
  }

  @Test
  void requiresOperatorTokenAndIsolatesAdminFromQueryBearerTokens() throws Exception {
    final var fixtures = new QuerySecurityFixtures();
    final String body =
        """
        {"status":"ACTIVE","operationsRead":true,"accountGrants":[]}
        """;
    http.perform(
            put("/internal/security/principals/p1")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isUnauthorized());
    http.perform(
            put("/internal/security/principals/p1")
                .header("Authorization", "Bearer " + fixtures.token("operations"))
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isUnauthorized());
    http.perform(
            get("/api/v1/freshness")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void provisionsPrincipalAndCredentialAndAppliesLiveRevocationWithoutRestart() throws Exception {
    final var fixtures = new QuerySecurityFixtures();
    final String token = fixtures.token("client-a");
    final String sha256 = QuerySecurityFixtures.sha256Hex(token);
    final String accountId = UUID.randomUUID().toString();
    final String expiry = Instant.now().plusSeconds(3600).toString();
    QueryAccountHttpFixtures.projectAccount(projections, accountId, 1000, 0);

    http.perform(
            put("/internal/security/principals/client-live")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {"status":"ACTIVE","operationsRead":true,"accountGrants":["%s"]}
                    """
                        .formatted(accountId)))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.policyVersion").value(1));

    http.perform(
            put("/internal/security/credentials/cred-live")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {"principalId":"client-live","sha256":"%s","enabled":true,"expiresAt":"%s"}
                    """
                        .formatted(sha256, expiry)))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.credentialId").value("cred-live"));

    http.perform(
            get("/api/v1/accounts/{id}/summary", accountId)
                .header("Authorization", "Bearer " + token))
        .andExpect(status().isOk())
        .andExpect(header().string("X-SimpleMatch-Query-Policy-Version", "1"));

    // Live grant revocation takes effect immediately without restart.
    http.perform(
            put("/internal/security/principals/client-live")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"status":"ACTIVE","operationsRead":true,"accountGrants":[]}
                    """))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.policyVersion").value(2));

    http.perform(
            get("/api/v1/accounts/{id}/summary", accountId)
                .header("Authorization", "Bearer " + token))
        .andExpect(status().isNotFound())
        .andExpect(header().string("X-SimpleMatch-Query-Policy-Version", "2"));

    // Live disablement takes effect immediately.
    http.perform(
            put("/internal/security/principals/client-live")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"status":"DISABLED","operationsRead":false,"accountGrants":[]}
                    """))
        .andExpect(status().isOk());

    http.perform(get("/api/v1/freshness").header("Authorization", "Bearer " + token))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void rejectsInvalidInputsUnknownPrincipalAndDuplicateVerifier() throws Exception {
    final var fixtures = new QuerySecurityFixtures();
    final String sha256 = QuerySecurityFixtures.sha256Hex(fixtures.token("client-a"));
    final String expiry = Instant.now().plusSeconds(3600).toString();

    http.perform(
            put("/internal/security/principals/bad")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {"status":"DISABLED","operationsRead":false,"accountGrants":["%s"]}
                    """
                        .formatted(UUID.randomUUID())))
        .andExpect(status().isBadRequest());

    http.perform(
            put("/internal/security/credentials/c-missing")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {"principalId":"unknown","sha256":"%s","enabled":true,"expiresAt":"%s"}
                    """
                        .formatted(sha256, expiry)))
        .andExpect(status().isNotFound());

    http.perform(
            put("/internal/security/principals/p1")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"status":"ACTIVE","operationsRead":false,"accountGrants":[]}
                    """))
        .andExpect(status().isOk());
    http.perform(
            put("/internal/security/credentials/c1")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {"principalId":"p1","sha256":"%s","enabled":true,"expiresAt":"%s"}
                    """
                        .formatted(sha256, expiry)))
        .andExpect(status().isOk());
    http.perform(
            put("/internal/security/credentials/c2")
                .header(QueryHttpSecurityConfiguration.OPERATOR_TOKEN_HEADER, OPERATOR_TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {"principalId":"p1","sha256":"%s","enabled":true,"expiresAt":"%s"}
                    """
                        .formatted(sha256, expiry)))
        .andExpect(status().isConflict());
  }
}
