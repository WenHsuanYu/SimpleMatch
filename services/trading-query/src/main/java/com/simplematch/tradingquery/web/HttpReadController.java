package com.simplematch.tradingquery.web;

import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.runtime.AuthorizedReadService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Exposes restricted operational checkpoints from PostgreSQL. */
@RestController
@RequestMapping("/api/v1")
public final class HttpReadController {
  private final AuthorizedReadService reads;

  /** Creates the query API through the read application service boundary. */
  public HttpReadController(AuthorizedReadService reads) {
    this.reads = reads;
  }

  /** Returns source checkpoints and explicit gap/replay state. */
  @GetMapping("/freshness")
  public ResponseEntity<QueryFreshness> freshness() {
    return ResponseEntity.ok(reads.freshness());
  }
}
