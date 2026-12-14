package com.simplematch.tools.recovery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Exercises the publication and outbox APIs used by live CDC tests. */
class CdcPublicationVerifierTest {
  private final ObjectMapper mapper = new ObjectMapper();
  private ObjectNode probe;
  private ObjectNode record;
  private ObjectNode baseline;

  @BeforeEach
  void fixture() throws Exception {
    probe = read("probe.json");
    record = read("record.json");
    baseline = mapper.createObjectNode().put("0", 5).put("1", 2);
  }

  @Test
  void exactPostBaselinePublicationProducesTheExistingEvidenceContract() {
    final var evidence = verify();
    assertEquals(2, evidence.path("schema_version").intValue());
    assertEquals("PASS", evidence.path("status").textValue());
    assertEquals(1, evidence.path("partition").intValue());
    assertEquals(2, evidence.path("offset").longValue());
    assertEquals(7, evidence.path("observed").path("header_count").intValue());
    assertTrue(evidence.path("verification").path("payload_exact").booleanValue());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void headerBytesPreserveValidUtf8AndRejectReplacementCollisions(boolean malformed) {
    final String headers = "{\"note\":\"" + (char) 0xFFFD + "\"}";
    probe.put("headers_json", headers);
    final String encoded = HexFormat.of().formatHex(headers.getBytes(StandardCharsets.UTF_8));
    ((ObjectNode) record.path("headers").get(1))
        .put("value_hex", malformed ? encoded.replace("efbfbd", "ff") : encoded);
    if (malformed) {
      assertThrows(IllegalArgumentException.class, this::verify);
    } else {
      assertEquals("PASS", verify().path("status").textValue());
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
    "topic|\"wrong.topic\"", "partition|0", "offset|1",
    "timestamp_unix_ms|2001", "timestamp_unix_ms|2000.5",
    "key_hex|\"616c7465726564\"", "payload_hex|\"73656e736974697665\"",
    "partitions|[0]", "partitions|[0,1,2]", "partitions|[0,1,1]",
    "headers|[]", "offset|-1", "offset|9223372036854775808", "key_hex|\"zz\""
  })
  void changedPhysicalFactsAreRejected(String field, String value) throws Exception {
    record.set(field, mapper.readTree(value));
    final var failure = assertThrows(IllegalArgumentException.class, this::verify);
    assertFalse(failure.getMessage().contains("account-payload-v2"));
    assertFalse(failure.getMessage().contains("73656e736974697665"));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
    "0|00000000-0000-0000-0000-000000000043", "1|private-wrong-headers",
    "2|wrong.Type", "3|", "4|1", "5|mysql", "6|not-a-uuid"
  })
  void eachRequiredHeaderMustMatchItsKnownContract(int index, String value) {
    ((ObjectNode) record.path("headers").get(index)).put("value_hex",
        HexFormat.of().formatHex((value == null ? "" : value).getBytes(StandardCharsets.UTF_8)));
    final var failure = assertThrows(IllegalArgumentException.class, this::verify);
    assertFalse(failure.getMessage().contains("private-wrong-headers"));
  }

  @Test
  void duplicateAndUnexpectedHeadersFailEvenWhenTheCountRemainsSeven() {
    final var header = (ObjectNode) record.path("headers").get(6);
    header.put("name", "id");
    assertThrows(IllegalArgumentException.class, this::verify);
    header.put("name", "private-unexpected");
    assertThrows(IllegalArgumentException.class, this::verify);
  }

  @ParameterizedTest
  @ValueSource(strings = {"{}", "{\"0\":-1,\"1\":2}", "{\"0\":5,\"01\":2}",
      "{\"0\":9223372036854775808,\"1\":2}", "{\"0\":5}"})
  void malformedBaselineCannotProducePassingResult(String value) throws Exception {
    baseline = (ObjectNode) mapper.readTree(value);
    assertThrows(IllegalArgumentException.class, this::verify);
  }

  @ParameterizedTest
  @ValueSource(strings = {"event_id", "business_identity", "message_key", "topic",
      "payload_hex", "payload_type", "headers_json", "payload_sha256", "created_at_unix_ms"})
  void incompleteDurableFactsCannotPass(String field) {
    probe.remove(field);
    assertThrows(IllegalArgumentException.class, this::verify);
  }

  @ParameterizedTest
  @ValueSource(strings = {"event_id", "business_identity", "reservation_id", "account_id",
      "message_key", "topic", "payload_type", "headers_json", "aggregate_type",
      "explicit_partition", "created_at_unix_ms", "payload_hex"})
  void recoveryCannotChangeAnyDurableProbeFact(String field) {
    final var observed = probe.deepCopy();
    CdcPublicationVerifier.sameProbe(probe, observed);
    switch (field) {
      case "event_id" -> observed.put(field, "00000000-0000-0000-0000-000000000043");
      case "explicit_partition" -> observed.put(field, 0);
      case "created_at_unix_ms" -> observed.put(field, 2001);
      case "payload_hex" -> {
        observed.put(field, "6368616e676564");
        observed.put("payload_sha256",
            CdcPublicationVerifier.hash("changed".getBytes(StandardCharsets.UTF_8)));
      }
      default -> observed.put(field, "changed-private-value");
    }
    final var failure = assertThrows(IllegalArgumentException.class,
        () -> CdcPublicationVerifier.sameProbe(probe, observed));
    assertFalse(failure.getMessage().contains("changed-private-value"));
  }

  @Test
  void historicalOutboxRowsRequireAnExactScopedBaselineAndOneNewEvent() {
    final var current = probe.deepCopy();
    current.remove(List.of("business_identity", "reservation_id", "account_id", "payload_sha256"));
    current.put("aggregate_id", "reservation-42");
    final var old = current.deepCopy().put("event_id", "00000000-0000-0000-0000-000000000041");
    final var request = mapper.createObjectNode().put("schema", "account_service")
        .put("aggregate_type", "account_reservation").put("aggregate_id", "reservation-42");
    final var rows = request.putArray("rows").add(old).add(current);
    final var scopedBaseline = request.putObject("baseline").put("schema_version", 1)
        .put("schema", "account_service").put("aggregate_type", "account_reservation")
        .put("aggregate_id", "reservation-42");
    scopedBaseline.putArray("event_ids").add(old.path("event_id").textValue());
    assertEquals("00000000-0000-0000-0000-000000000042",
        CdcOutboxProbe.select(request).path("event_id").textValue());
    rows.add(current.deepCopy().put("event_id", "00000000-0000-0000-0000-000000000043"));
    assertThrows(IllegalArgumentException.class, () -> CdcOutboxProbe.select(request));
    rows.remove(2);
    scopedBaseline.put("aggregate_id", "different-reservation");
    assertThrows(IllegalArgumentException.class, () -> CdcOutboxProbe.select(request));
  }

  private ObjectNode read(String name) throws Exception {
    try (var input = getClass().getResourceAsStream("/cdc/" + name)) {
      return (ObjectNode) mapper.readTree(input);
    }
  }

  private JsonNode verify() {
    return CdcPublicationVerifier.verify(probe, baseline, record);
  }
}
