package com.simplematch.quickfixgateway.wal;

/** Durable identity and provenance for one gateway-local command. */
public record WalMetadata(String recordId, long createdAtUnixMs, String sourceService) {
  /** Requires complete durable provenance. */
  public WalMetadata {
    recordId = WalValidation.requiredText(recordId, "record_id");
    if (createdAtUnixMs < 0) {
      throw new IllegalArgumentException("created_at_unix_ms must not be negative");
    }
    sourceService = WalValidation.requiredText(sourceService, "source_service");
  }
}
