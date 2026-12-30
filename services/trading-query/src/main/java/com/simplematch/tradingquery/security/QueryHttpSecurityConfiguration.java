package com.simplematch.tradingquery.security;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.security.autoconfigure.actuate.web.servlet.EndpointRequest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.security.web.authentication.AuthenticationEntryPointFailureHandler;
import org.springframework.security.web.authentication.AuthenticationFilter;
import org.springframework.security.web.context.NullSecurityContextRepository;
import org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher;
import org.springframework.security.web.util.matcher.AndRequestMatcher;
import org.springframework.security.web.util.matcher.NegatedRequestMatcher;
import org.springframework.security.web.util.matcher.OrRequestMatcher;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.web.filter.OncePerRequestFilter;

/** Owns Query HTTP authentication, admin provisioning auth, and explicit route policy. */
@Configuration(proxyBeanMethods = false)
@EnableWebSecurity
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class QueryHttpSecurityConfiguration {
  static final String OPERATOR_TOKEN_HEADER = "X-SimpleMatch-Operator-Token";

  /** Creates the PostgreSQL-backed store for Query principals, grants, and credentials. */
  @Bean
  JdbcQuerySecurityStore querySecurityStore(JdbcClient jdbcClient) {
    return new JdbcQuerySecurityStore(jdbcClient);
  }

  /** Creates the live DB-backed Bearer authentication policy. */
  @Bean
  QuerySecurityPolicy querySecurityPolicy(JdbcQuerySecurityStore store, Clock queryServiceClock) {
    return new QuerySecurityPolicy(store, queryServiceClock);
  }

  /**
   * Establishes registered Query identity without creating framework-generated user credentials.
   */
  @Bean
  AuthenticationManager queryAuthenticationManager(QuerySecurityPolicy policy) {
    return authentication -> {
      if (!(authentication.getCredentials() instanceof String token)) {
        throw new BadCredentialsException("Query credential is invalid");
      }
      final QueryPrincipal principal = policy.authenticate(token);
      final var authorities =
          principal.operationsRead()
              ? List.of(new SimpleGrantedAuthority(QueryPrincipal.OPERATIONS_READ))
              : List.<SimpleGrantedAuthority>of();
      return UsernamePasswordAuthenticationToken.authenticated(principal, null, authorities);
    };
  }

  /** Returns 503 when the backing store is down, otherwise an HTTP Bearer 401 challenge. */
  @Bean
  AuthenticationEntryPoint queryAuthenticationEntryPoint() {
    return (request, response, failure) -> {
      if (failure instanceof AuthenticationServiceException) {
        response.setHeader(HttpHeaders.CACHE_CONTROL, "no-store");
        response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
        return;
      }
      final String challenge =
          failure instanceof BadCredentialsException
              ? "Bearer realm=\"query\", error=\"invalid_token\""
              : "Bearer realm=\"query\"";
      response.setHeader(HttpHeaders.WWW_AUTHENTICATE, challenge);
      response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
    };
  }

  /** Protects internal security provisioning endpoints exclusively with the operator token. */
  @Bean
  @Order(1)
  SecurityFilterChain querySecurityAdminFilterChain(
      HttpSecurity http,
      @Value("${simplematch.trading-query.operator-token:}") String operatorToken)
      throws Exception {
    final byte[] expected =
        operatorToken == null || operatorToken.isBlank()
            ? null
            : operatorToken.getBytes(StandardCharsets.UTF_8);
    final var paths = PathPatternRequestMatcher.withDefaults();
    return http.securityMatcher(paths.matcher("/internal/security/**"))
        .csrf(AbstractHttpConfigurer::disable)
        .httpBasic(AbstractHttpConfigurer::disable)
        .formLogin(AbstractHttpConfigurer::disable)
        .logout(AbstractHttpConfigurer::disable)
        .requestCache(AbstractHttpConfigurer::disable)
        .securityContext(
            context -> context.securityContextRepository(new NullSecurityContextRepository()))
        .sessionManagement(
            session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .addFilterBefore(new OperatorTokenFilter(expected), AnonymousAuthenticationFilter.class)
        .exceptionHandling(
            errors ->
                errors
                    .authenticationEntryPoint(
                        (request, response, ex) ->
                            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED))
                    .accessDeniedHandler(
                        (request, response, ex) ->
                            response.setStatus(HttpServletResponse.SC_FORBIDDEN)))
        .authorizeHttpRequests(
            routes ->
                routes
                    .requestMatchers(HttpMethod.PUT, "/internal/security/principals/{principalId}")
                    .hasRole("OPERATOR")
                    .requestMatchers(
                        HttpMethod.PUT, "/internal/security/credentials/{credentialId}")
                    .hasRole("OPERATOR")
                    .anyRequest()
                    .denyAll())
        .build();
  }

  /**
   * Allows only reviewed routes; all accepted authentication uses explicit headers, never cookies.
   * CSRF is disabled for this single stateless read-only chain.
   */
  @Bean
  @Order(2)
  SecurityFilterChain queryHttpSecurityFilterChain(
      HttpSecurity http,
      AuthenticationManager queryAuthenticationManager,
      AuthenticationEntryPoint queryAuthenticationEntryPoint)
      throws Exception {
    final var paths = PathPatternRequestMatcher.withDefaults();
    final RequestMatcher scrape =
        new AndRequestMatcher(
            EndpointRequest.to("prometheus").withHttpMethod(HttpMethod.GET),
            paths.matcher(HttpMethod.GET, "/actuator/prometheus"));
    final RequestMatcher probes =
        new OrRequestMatcher(
            paths.matcher(HttpMethod.GET, "/actuator/health/liveness"),
            paths.matcher(HttpMethod.GET, "/actuator/health/readiness"),
            scrape);
    final AuthenticationFilter bearer =
        new AuthenticationFilter(
            queryAuthenticationManager, new QueryBearerAuthenticationConverter());
    bearer.setRequestMatcher(new NegatedRequestMatcher(probes));
    bearer.setSecurityContextRepository(new NullSecurityContextRepository());
    final var failureHandler =
        new AuthenticationEntryPointFailureHandler(queryAuthenticationEntryPoint);
    failureHandler.setRethrowAuthenticationServiceException(false);
    bearer.setFailureHandler(failureHandler);
    bearer.setSuccessHandler(
        (request, response, authentication) -> {
          if (!(authentication.getPrincipal() instanceof QueryPrincipal principal)) {
            throw new BadCredentialsException("Query principal is invalid");
          }
          response.setHeader(
              "X-SimpleMatch-Query-Policy-Version", Long.toString(principal.policyVersion()));
        });
    return http.csrf(AbstractHttpConfigurer::disable)
        .httpBasic(AbstractHttpConfigurer::disable)
        .formLogin(AbstractHttpConfigurer::disable)
        .logout(AbstractHttpConfigurer::disable)
        .requestCache(AbstractHttpConfigurer::disable)
        .securityContext(
            context -> context.securityContextRepository(new NullSecurityContextRepository()))
        .sessionManagement(
            session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .exceptionHandling(
            errors ->
                errors
                    .authenticationEntryPoint(queryAuthenticationEntryPoint)
                    .accessDeniedHandler(
                        (request, response, denied) ->
                            response.setStatus(HttpServletResponse.SC_FORBIDDEN)))
        .addFilterBefore(bearer, AnonymousAuthenticationFilter.class)
        .authorizeHttpRequests(
            routes ->
                routes
                    .dispatcherTypeMatchers(DispatcherType.ERROR)
                    .permitAll()
                    .requestMatchers(probes)
                    .permitAll()
                    .requestMatchers(HttpMethod.GET, "/api/v1/freshness")
                    .hasAuthority(QueryPrincipal.OPERATIONS_READ)
                    .requestMatchers(HttpMethod.GET, "/api/v1/accounts/{accountId}/summary",
                        "/api/v1/accounts/{accountId}/capacity")
                    .authenticated()
                    .requestMatchers(HttpMethod.GET, "/api/v1/accounts/{accountId}/executions")
                    .authenticated()
                    .requestMatchers(HttpMethod.GET, "/api/v1/orders/{orderId}")
                    .authenticated()
                    .requestMatchers(HttpMethod.GET, "/api/v1/orders/{orderId}/executions")
                    .authenticated()
                    .anyRequest()
                    .denyAll())
        .build();
  }

  private static final class OperatorTokenFilter extends OncePerRequestFilter {
    private final byte[] expectedToken;

    private OperatorTokenFilter(byte[] expectedToken) {
      this.expectedToken = expectedToken;
    }

    @Override
    protected void doFilterInternal(
        HttpServletRequest request, HttpServletResponse response, FilterChain chain)
        throws ServletException, IOException {
      if (expectedToken != null) {
        final String supplied = request.getHeader(OPERATOR_TOKEN_HEADER);
        if (supplied != null
            && MessageDigest.isEqual(expectedToken, supplied.getBytes(StandardCharsets.UTF_8))) {
          SecurityContextHolder.getContext()
              .setAuthentication(
                  UsernamePasswordAuthenticationToken.authenticated(
                      "query-operator",
                      null,
                      List.of(new SimpleGrantedAuthority("ROLE_OPERATOR"))));
        }
      }
      chain.doFilter(request, response);
    }
  }
}
