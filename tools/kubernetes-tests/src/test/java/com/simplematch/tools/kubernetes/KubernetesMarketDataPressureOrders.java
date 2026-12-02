package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Verifies that a seller's real order and reservation identities change only by expected IOCs. */
final class KubernetesMarketDataPressureOrders {
  private static final String CENSUS =
      """
      SELECT json_build_object(
        'admissions', (SELECT COALESCE(json_agg(json_build_object(
          'clOrdId', cl_ord_id, 'orderId', order_id, 'commandId', command_id)), '[]'::json)
          FROM risk_service.admission_journal WHERE account_id = :'seller'::uuid),
        'reservations', (SELECT COALESCE(json_agg(json_build_object(
          'orderId', order_id, 'reservationId', reservation_id)), '[]'::json)
          FROM account_service.account_reservations WHERE account_id = :'seller'))::text;
      """;
  private final CensusReader reader;
  private final String runId;
  private final Path evidence;
  private final ObjectMapper json = new ObjectMapper();
  private final JsonNode baseline;
  private final List<JsonNode> submitted = new ArrayList<>();

  KubernetesMarketDataPressureOrders(
      KubernetesPostgres postgres, UUID seller, String runId, Path evidence) throws Exception {
    this(() -> new ObjectMapper().readTree(
        postgres.execute(CENSUS, Map.of("seller", seller.toString()))), runId, evidence);
  }

  KubernetesMarketDataPressureOrders(CensusReader reader, String runId, Path evidence)
      throws Exception {
    this.reader = reader;
    this.runId = runId;
    this.evidence = evidence;
    baseline = census();
    requireExact(baseline, baseline, List.of());
    Files.write(evidence.resolve("orders-baseline.json"), json.writeValueAsBytes(baseline));
  }

  void verify(String phase, JsonNode admission) throws Exception {
    assertEquals("MD252-" + phase + "-" + runId, required(admission, "clOrdId"));
    submitted.add(admission.deepCopy());
    final var actual = census();
    Files.write(evidence.resolve("orders-" + phase + ".json"), json.writeValueAsBytes(actual));
    requireExact(baseline, actual, submitted);
  }

  private JsonNode census() throws Exception {
    return reader.read();
  }

  void verifyBoundary(String phase) throws Exception {
    final var current = census();
    Files.write(evidence.resolve("orders-boundary-" + phase + ".json"),
        json.writeValueAsBytes(current));
    requireExact(baseline, current, submitted);
  }

  @FunctionalInterface
  interface CensusReader {
    JsonNode read() throws Exception;
  }

  /** A row-count match cannot substitute for exact, duplicate-free business identities. */
  static void requireExact(JsonNode baseline, JsonNode actual, List<JsonNode> accepted) {
    final var expectedAdmissions = new HashSet<>(admissions(baseline));
    final var expectedReservations = new HashSet<>(reservations(baseline));
    assertEquals(expectedAdmissions.size(), baseline.required("admissions").size());
    assertEquals(expectedReservations.size(), baseline.required("reservations").size());
    for (var entry : accepted) {
      assertTrue(
          expectedAdmissions.add(
              new Admission(
                  required(entry, "clOrdId"),
                  required(entry, "orderId"),
                  required(entry, "commandId"))),
          "Duplicate or reused phase admission identity");
      assertTrue(
          expectedReservations.add(
              new Reservation(required(entry, "orderId"), required(entry, "reservationId"))),
          "Duplicate or reused phase reservation identity");
    }
    final var observedAdmissions = admissions(actual);
    final var observedReservations = reservations(actual);
    assertEquals(
        actual.required("admissions").size(),
        observedAdmissions.size(),
        "Duplicate seller admission row");
    assertEquals(
        actual.required("reservations").size(),
        observedReservations.size(),
        "Duplicate seller reservation row");
    assertEquals(expectedAdmissions, observedAdmissions,
        () -> "Seller admissions " + identityMismatch(expectedAdmissions, observedAdmissions));
    assertEquals(expectedReservations, observedReservations,
        () -> "Seller reservations "
            + identityMismatch(expectedReservations, observedReservations));
  }

  private static <T> String identityMismatch(Set<T> expected, Set<T> actual) {
    final boolean missing = !actual.containsAll(expected);
    final boolean unexpected = !expected.containsAll(actual);
    if (missing && unexpected) {
      return "contain missing and unexpected identities";
    }
    return missing ? "are missing expected identities" : "contain unexpected identities";
  }

  private static Set<Admission> admissions(JsonNode census) {
    final var rows = census.required("admissions");
    assertTrue(rows.isArray(), "Seller admission census must be an array");
    final var result = new HashSet<Admission>();
    for (var row : rows) {
      result.add(
          new Admission(
              required(row, "clOrdId"), required(row, "orderId"), required(row, "commandId")));
    }
    return result;
  }

  private static Set<Reservation> reservations(JsonNode census) {
    final var rows = census.required("reservations");
    assertTrue(rows.isArray(), "Seller reservation census must be an array");
    final var result = new HashSet<Reservation>();
    for (var row : rows) {
      result.add(new Reservation(required(row, "orderId"), required(row, "reservationId")));
    }
    return result;
  }

  private static String required(JsonNode value, String field) {
    final var result = value.required(field);
    assertTrue(
        result.isTextual() && !result.asText().isBlank(),
        "Missing seller census identity: " + field);
    return result.asText();
  }

  private record Admission(String clOrdId, String orderId, String commandId) {}

  private record Reservation(String orderId, String reservationId) {}
}
