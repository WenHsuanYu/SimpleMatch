package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.FixCommandIntent;
import java.time.Instant;
import java.util.Objects;

/** Represents one validated new order ready for durable admission. */
record PreparedNewOrder(FixCommandIntent intent, Instant preparedAt) {
  PreparedNewOrder {
    Objects.requireNonNull(intent, "intent");
    Objects.requireNonNull(preparedAt, "preparedAt");
  }
}
