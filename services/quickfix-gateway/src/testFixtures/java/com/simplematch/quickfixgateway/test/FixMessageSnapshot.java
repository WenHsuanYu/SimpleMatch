package com.simplematch.quickfixgateway.test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.stream.Collectors;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.field.MsgType;
import quickfix.field.TransactTime;

/** Produces deterministic, normalized FIX field snapshots for test assertions. */
public final class FixMessageSnapshot {
  private static final DateTimeFormatter FIX_TIMESTAMP =
      DateTimeFormatter.ofPattern("yyyyMMdd-HH:mm:ss.SSS");

  private FixMessageSnapshot() {}

  /**
   * Returns selected FIX fields in the requested order after stable value normalization.
   *
   * @param message the FIX message to inspect
   * @param tags FIX field tags in output order
   * @return pipe-delimited normalized field/value pairs
   */
  public static String snapshot(Message message, int... tags) {
    return Arrays.stream(tags)
        .mapToObj(tag -> tag + "=" + normalize(tag, value(message, tag)))
        .collect(Collectors.joining("|"));
  }

  private static String value(Message message, int tag) {
    try {
      if (tag == MsgType.FIELD) {
        return message.getHeader().getString(tag);
      }
      return message.getString(tag);
    } catch (FieldNotFound exception) {
      throw new AssertionError("missing FIX field " + tag, exception);
    }
  }

  private static String normalize(int tag, String value) {
    if (tag == TransactTime.FIELD) {
      return LocalDateTime.parse(value, FIX_TIMESTAMP).toInstant(ZoneOffset.UTC).toString();
    }
    if (tag == 6 || tag == 14 || tag == 31 || tag == 32 || tag == 151) {
      return new BigDecimal(value).stripTrailingZeros().toPlainString();
    }
    return value;
  }
}
