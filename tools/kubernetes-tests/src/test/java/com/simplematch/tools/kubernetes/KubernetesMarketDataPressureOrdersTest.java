package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KubernetesMarketDataPressureOrdersTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void rejectsUnexpectedOrderWithSameSellerCounts() throws Exception {
    final var original = census("base", "original", "cmd-base", "reserve-base");
    final var expected = admission("phase", "expected", "cmd-expected", "reserve-expected");
    final var actual = census("unexpected", "wrong", "cmd-wrong", "reserve-wrong", original);
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPressureOrders.requireExact(original, actual, List.of(expected)));
  }

  @Test
  void rejectsMissingReservationOrDuplicateAdmission() throws Exception {
    final var baseline =
        JSON.readTree(
            """
            {"admissions":[],"reservations":[]}
            """);
    final var expected = admission("phase", "order", "cmd", "reserve");
    final var missing =
        JSON.readTree(
            """
            {"admissions":[{"clOrdId":"phase","orderId":"order","commandId":"cmd"}],
             "reservations":[]}
            """);
    final var duplicate =
        JSON.readTree(
            """
            {"admissions":[{"clOrdId":"phase","orderId":"order","commandId":"cmd"},
              {"clOrdId":"phase","orderId":"order","commandId":"cmd"}],
             "reservations":[{"orderId":"order","reservationId":"reserve"}]}
            """);
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPressureOrders.requireExact(baseline, missing, List.of(expected)));
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPressureOrders.requireExact(
                baseline, duplicate, List.of(expected)));
  }

  @Test
  void describesMissingReservationWithoutInventingUnexpectedIdentity() throws Exception {
    final var empty =
        JSON.readTree(
            """
            {"admissions":[],"reservations":[]}
            """);
    final var accepted = admission("phase", "order", "cmd", "reserve");
    final var missing =
        JSON.readTree(
            """
            {"admissions":[{"clOrdId":"phase","orderId":"order","commandId":"cmd"}],
             "reservations":[]}
            """);
    final var failure = assertThrows(AssertionError.class,
        () -> KubernetesMarketDataPressureOrders.requireExact(empty, missing, List.of(accepted)));
    assertTrue(failure.getMessage().contains("missing"), failure.getMessage());
  }

  @Test
  void describesMixedMissingAndUnexpectedAdmissionIdentities() throws Exception {
    final var empty =
        JSON.readTree(
            """
            {"admissions":[],"reservations":[]}
            """);
    final var accepted = admission("phase", "expected", "cmd-expected", "reserve");
    final var actual = census("phase", "unexpected", "cmd-other", "reserve");
    final var failure = assertThrows(AssertionError.class,
        () -> KubernetesMarketDataPressureOrders.requireExact(empty, actual, List.of(accepted)));
    assertTrue(failure.getMessage().contains("missing and unexpected"), failure.getMessage());
  }

  @Test
  void acceptsOnlyExactSellerAdmissionAndReservationIdentities() throws Exception {
    final var baseline =
        JSON.readTree(
            """
            {"admissions":[],"reservations":[]}
            """);
    final var accepted = admission("phase", "order", "cmd", "reserve");
    final var actual = census("phase", "order", "cmd", "reserve");
    assertDoesNotThrow(
        () -> KubernetesMarketDataPressureOrders.requireExact(baseline, actual, List.of(accepted)));
  }

  @Test
  void rejectsLateUnexpectedAdmissionAtFinalBoundary(@TempDir Path temp) throws Exception {
    final var initial = census("base", "original", "cmd-base", "reserve-base");
    final var accepted =
        admission("MD252-phase-run", "expected", "cmd-expected", "reserve-expected");
    final var current = new AtomicReference<>(initial);
    final var orders = new KubernetesMarketDataPressureOrders(current::get, "run", temp);
    current.set(census("MD252-phase-run", "expected", "cmd-expected", "reserve-expected", initial));
    orders.verify("phase", accepted);
    current.set(census("late", "unexpected", "cmd-late", "reserve-late", current.get()));
    assertThrows(AssertionError.class, () -> orders.verifyBoundary("final"));
  }

  private static JsonNode admission(String clOrdId, String order, String command, String reserve)
      throws Exception {
    return JSON.createObjectNode()
        .put("clOrdId", clOrdId)
        .put("orderId", order)
        .put("commandId", command)
        .put("reservationId", reserve);
  }

  private static JsonNode census(String clOrdId, String order, String command, String reserve)
      throws Exception {
    final var admission =
        JSON.createObjectNode()
            .put("clOrdId", clOrdId)
            .put("orderId", order)
            .put("commandId", command);
    final var reservation =
        JSON.createObjectNode().put("orderId", order).put("reservationId", reserve);
    final var result = JSON.createObjectNode();
    result.putArray("admissions").add(admission);
    result.putArray("reservations").add(reservation);
    return result;
  }

  private static JsonNode census(
      String clOrdId, String order, String command, String reserve, JsonNode prior)
      throws Exception {
    final ObjectNode result = (ObjectNode) census(clOrdId, order, command, reserve);
    final ArrayNode admissions = (ArrayNode) result.path("admissions");
    final ArrayNode reservations = (ArrayNode) result.path("reservations");
    admissions.insert(0, prior.path("admissions").get(0));
    reservations.insert(0, prior.path("reservations").get(0));
    return result;
  }
}
