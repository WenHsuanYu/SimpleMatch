package com.simplematch.queryservice.security;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.util.Enumeration;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationConverter;
import org.springframework.security.web.authentication.AuthenticationConverter;

/**
 * Accepts exactly one explicit Bearer header, without cookie, query-string or identity fallback.
 */
final class QueryBearerAuthenticationConverter implements AuthenticationConverter {
  private final BearerTokenAuthenticationConverter delegate =
      new BearerTokenAuthenticationConverter();

  /**
   * Rejects ambiguous credentials before any protected controller or UUID conversion is reached.
   */
  @Override
  public Authentication convert(HttpServletRequest request) {
    final Enumeration<String> headers = request.getHeaders(HttpHeaders.AUTHORIZATION);
    if (!headers.hasMoreElements()) {
      return null;
    }
    final String supplied = headers.nextElement();
    if (supplied == null || supplied.length() > 128 || headers.hasMoreElements()) {
      throw new BadCredentialsException("Query credential is invalid");
    }
    // Preserve the existing RFC 6750 1*SP boundary; delegate token parsing to Spring.
    final String normalized = supplied.replaceFirst("(?i)^Bearer +", "Bearer ");
    final var normalizedRequest = new HttpServletRequestWrapper(request) {
      @Override
      public String getHeader(String name) {
        return HttpHeaders.AUTHORIZATION.equalsIgnoreCase(name)
            ? normalized : super.getHeader(name);
      }
    };
    try {
      final Authentication authentication = delegate.convert(normalizedRequest);
      if (authentication != null) {
        return authentication;
      }
    } catch (OAuth2AuthenticationException failure) {
      throw new BadCredentialsException("Query credential is invalid");
    }
    // An explicitly supplied unsupported scheme is invalid, not missing authentication.
    throw new BadCredentialsException("Query credential is invalid");
  }
}
