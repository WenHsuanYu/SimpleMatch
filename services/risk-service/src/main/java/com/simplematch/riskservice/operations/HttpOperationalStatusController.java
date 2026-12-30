package com.simplematch.riskservice.operations;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Internal HTTP adapter for Risk's verified daily operational identity. */
@RestController
@RequestMapping("/internal/operational-status")
public final class HttpOperationalStatusController {
  private final OperationalStatusProvider provider;

  /** Creates the HTTP adapter over Risk-owned operational facts. */
  public HttpOperationalStatusController(OperationalStatusProvider provider) {
    this.provider = provider;
  }

  /** Returns a fresh Risk observation. */
  @GetMapping
  public OperationalStatus status() {
    return provider.current();
  }
}
