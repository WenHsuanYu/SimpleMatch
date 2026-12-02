package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.tools.riskmatchinge2e.KafkaObservationSession.CloseBarrierExpectation;
import java.time.Duration;
import java.util.Map;

/** Bounded journal queries independent of the matching command observation lifecycle. */
abstract class KubernetesMatchingEventQueries {
  private final ObjectMapper json = new ObjectMapper();

  abstract KubernetesMatchingObserverTransport transport();

  JsonNode positions() throws Exception {
    return transport().request("log-end-positions", "", Duration.ofSeconds(35));
  }

  JsonNode positions(Duration budget) throws Exception {
    return transport().request("log-end-positions", "", budget);
  }

  JsonNode closeBarriers(CloseBarrierExpectation expectation) throws Exception {
    return transport().request("close-barriers", json.writeValueAsString(expectation),
        Duration.ofSeconds(60));
  }

  /** Reads independent physical offset-zero matching.commands Open Barrier evidence. */
  JsonNode initialOpenBarriers() throws Exception {
    return transport().request("initial-open-barriers", "", Duration.ofSeconds(60));
  }

  /** Reads one bounded physical Matching Event page from the selected observer Pod. */
  JsonNode eventPage(int partition, long startOffset, long endOffset, int maxRecords)
      throws Exception {
    if (partition < 0 || partition >= 5 || startOffset < 0 || endOffset < startOffset
        || maxRecords < 1 || maxRecords > 128) {
      throw new IllegalArgumentException(
          "Local Matching Event pages require partition 0 through 4 and non-negative startOffset. "
              + "endOffset must not precede startOffset. maxRecords must be between 1 and 128.");
    }
    return transport().request("matching-events-page", json.writeValueAsString(Map.of(
        "partition", partition, "startOffset", startOffset, "endOffset", endOffset,
        "maxRecords", maxRecords)), Duration.ofSeconds(40));
  }
}
