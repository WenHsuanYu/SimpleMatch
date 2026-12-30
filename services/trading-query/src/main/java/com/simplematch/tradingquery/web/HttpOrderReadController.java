package com.simplematch.tradingquery.web;

import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.model.QueryOrderView;
import com.simplematch.tradingquery.runtime.AuthorizedReadService;
import com.simplematch.tradingquery.runtime.QueryReadResponse;
import com.simplematch.tradingquery.security.QueryPrincipal;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Exposes Order reads through trusted durable ownership and explicit Account Grants. */
@RestController
@RequestMapping("/api/v1/orders")
public final class HttpOrderReadController {
  private final AuthorizedReadService reads;

  /** Creates the HTTP adapter without a response-cache dependency. */
  public HttpOrderReadController(AuthorizedReadService reads) {
    this.reads = reads;
  }

  /** Returns an Order only when the authenticated principal is entitled to its durable owner. */
  @GetMapping("/{orderId}")
  public ResponseEntity<QueryReadResponse<QueryOrderView>> order(
      @PathVariable String orderId, @AuthenticationPrincipal QueryPrincipal principal) {
    final var canonicalOrderId = QueryResourceIds.canonical(orderId);
    if (canonicalOrderId.isEmpty()) {
      return ResponseEntity.badRequest().build();
    }
    return reads.order(principal, canonicalOrderId.orElseThrow())
        .map(ResponseEntity::ok)
        .orElseGet(() -> ResponseEntity.notFound().build());
  }

  /** Returns the complete execution collection only for an authorized existing parent Order. */
  @GetMapping("/{orderId}/executions")
  public ResponseEntity<QueryReadResponse<List<QueryExecutionView>>> executions(
      @PathVariable String orderId, @AuthenticationPrincipal QueryPrincipal principal) {
    final var canonicalOrderId = QueryResourceIds.canonical(orderId);
    if (canonicalOrderId.isEmpty()) {
      return ResponseEntity.badRequest().build();
    }
    return reads.executions(principal, canonicalOrderId.orElseThrow())
        .map(ResponseEntity::ok)
        .orElseGet(() -> ResponseEntity.notFound().build());
  }
}
