package com.simplematch.tradingquery.web;

import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.tradingquery.model.QueryAccountCapacityView;
import com.simplematch.tradingquery.model.QueryAccountSummaryView;
import com.simplematch.tradingquery.model.QueryExecutionHistory;
import com.simplematch.tradingquery.model.QueryExecutionSide;
import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.runtime.AuthorizedReadService;
import com.simplematch.tradingquery.runtime.QueryReadResponse;
import com.simplematch.tradingquery.security.QueryPrincipal;
import java.time.LocalDate;
import java.util.List;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Exposes account reads through the authorized PostgreSQL application module. */
@RestController
@RequestMapping("/api/v1/accounts")
public final class HttpAccountReadController {
  private final AuthorizedReadService reads;

  /** Creates the HTTP adapter without a cache dependency. */
  public HttpAccountReadController(AuthorizedReadService reads) {
    this.reads = reads;
  }

  /** Returns an explicitly authorized reservation-related account projection. */
  @GetMapping("/{accountId}/summary")
  public ResponseEntity<QueryReadResponse<QueryAccountSummaryView>> accountSummary(
      @PathVariable String accountId, @AuthenticationPrincipal QueryPrincipal principal) {
    final var canonicalAccountId = QueryResourceIds.canonical(accountId);
    if (canonicalAccountId.isEmpty()) {
      return ResponseEntity.badRequest().build();
    }
    return reads.accountSummary(principal, canonicalAccountId.orElseThrow())
        .map(ResponseEntity::ok)
        .orElseGet(() -> ResponseEntity.notFound().build());
  }

  /** Returns the latest projected daily buy capacity for the authorized Account. */
  @GetMapping("/{accountId}/capacity")
  public ResponseEntity<QueryReadResponse<QueryAccountCapacityView>> accountCapacity(
      @PathVariable String accountId, @AuthenticationPrincipal QueryPrincipal principal) {
    final var canonicalAccountId = QueryResourceIds.canonical(accountId);
    if (canonicalAccountId.isEmpty()) {
      return ResponseEntity.badRequest().build();
    }
    return reads.accountCapacity(principal, canonicalAccountId.orElseThrow())
        .map(ResponseEntity::ok)
        .orElseGet(() -> ResponseEntity.notFound().build());
  }

  /** Returns one bounded page of authorized execution history, inclusive of both dates. */
  @GetMapping("/{accountId}/executions")
  public ResponseEntity<QueryReadResponse<List<QueryExecutionView>>> executionHistory(
      @PathVariable String accountId,
      @ModelAttribute ExecutionQuery query,
      @ModelAttribute PageQuery paging,
      @AuthenticationPrincipal QueryPrincipal principal) {
    final var canonicalAccountId = QueryResourceIds.canonical(accountId);
    if (canonicalAccountId.isEmpty()) {
      return ResponseEntity.badRequest().build();
    }
    final var filter = query.toHistory(paging);
    return reads.executionHistory(principal, canonicalAccountId.orElseThrow(), filter)
        .map(ResponseEntity::ok)
        .orElseGet(() -> ResponseEntity.notFound().build());
  }

  /** Date-range and optional instrument/side filters for account execution history. */
  public record ExecutionQuery(
      @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate from,
      @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate to,
      String venueMic,
      String symbol,
      QueryExecutionSide side) {
    QueryExecutionHistory toHistory(PageQuery paging) {
      if (from == null || to == null || (venueMic == null) != (symbol == null)) {
        throw new IllegalArgumentException("Invalid execution history query");
      }
      return new QueryExecutionHistory(
          from,
          to,
          venueMic == null ? null : new InstrumentRef(venueMic, symbol),
          side,
          paging.pageOrDefault(),
          paging.sizeOrDefault());
    }
  }

  /** Zero-based paging query parameters with bounded defaults. */
  public record PageQuery(Integer page, Integer size) {
    int pageOrDefault() {
      return page == null ? 0 : page;
    }

    int sizeOrDefault() {
      return size == null ? 50 : size;
    }
  }
}
