package com.simplematch.tradingquery.web;

import com.simplematch.marketreference.MarketReferenceValidationException;
import java.time.format.DateTimeParseException;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Keeps validation, projection, and transaction failures consistent across Query HTTP routes. */
@RestControllerAdvice(
    assignableTypes = {
      HttpReadController.class, HttpAccountReadController.class, HttpOrderReadController.class
    })
public final class QueryReadFailureHandler {
  /** Rejects malformed path or query parameters centrally without controller try-catch blocks. */
  @ExceptionHandler({
    IllegalArgumentException.class,
    DateTimeParseException.class,
    MarketReferenceValidationException.class
  })
  public ResponseEntity<Void> invalidRequest() {
    return ResponseEntity.badRequest().build();
  }

  /** Fails closed without disclosing resource identifiers, SQL or connection details. */
  @ExceptionHandler({DataAccessException.class, TransactionException.class})
  public ResponseEntity<Void> unavailableProjection() {
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
  }
}
