package com.simplematch.tools.riskmatchinge2e;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.contracts.orders.v2.NewOrderCommand;
import com.simplematch.tools.riskmatchinge2e.RiskAdmissionProbe.AdmissionObservation;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Encodes one business observation for the native RM-1 Job log. */
final class VerificationEvidenceWriter {
  private final ObjectMapper json;
  private final ObjectNode observation;

  VerificationEvidenceWriter(ObjectMapper json) {
    this.json = Objects.requireNonNull(json, "JSON mapper is required");
    observation = json.createObjectNode();
  }

  void writeSelectedInstrument(RiskMatchingScenario.Scenario scenario) {
    final RiskMatchingScenario.RunIdentity run = scenario.run();
    final RiskMatchingScenario.MarketExpectation market = scenario.market();
    final RiskMatchingScenario.CommandIdentity command = scenario.command();
    final Map<String, Object> evidence = new LinkedHashMap<>();
    evidence.put("runId", run.runId());
    evidence.put("tradingDay", run.tradingDay().toString());
    evidence.put("artifactContentSha256", market.artifactContentSha256());
    evidence.put("routingAlgorithmVersion", market.routingAlgorithmVersion());
    evidence.put("expectedPartition", market.expectedPartition());
    evidence.put("venueMic", market.instrument().instrument().venueMic());
    evidence.put("symbol", market.instrument().instrument().symbol());
    evidence.put("marketRuleId", market.instrument().marketRuleId());
    evidence.put("boardLotShares", market.rule().boardLotShares());
    evidence.put("referencePriceUnits", market.instrument().referencePriceUnits());
    evidence.put("lowerPriceLimitUnits", market.instrument().lowerPriceLimitUnits());
    evidence.put("upperPriceLimitUnits", market.instrument().upperPriceLimitUnits());
    evidence.put("commandId", command.commandId().toString());
    evidence.put("orderId", command.orderId().toString());
    evidence.put("accountId", run.accountId().toString());
    write("selected", evidence);
  }

  void writeRequest(NewOrderCommand request) {
    final Map<String, Object> evidence = new LinkedHashMap<>();
    evidence.put("commandId", request.getCommandId());
    evidence.put("orderId", request.getOrderId());
    evidence.put("accountId", request.getAccountId());
    evidence.put("venueMic", request.getInstrument().getVenueMic());
    evidence.put("symbol", request.getInstrument().getSymbol());
    evidence.put("side", request.getSide().name());
    evidence.put("quantityShares", request.getQuantity().getShares());
    evidence.put("limitPriceUnits", request.getLimitPrice().getUnits());
    evidence.put("orderType", request.getOrderType().name());
    evidence.put("timeInForce", request.getTif().name());
    evidence.put("currency", request.getCurrency().name());
    evidence.put("tradingDay", request.getTradingDay().getIsoDate());
    evidence.put("sessionState", request.getSessionState().name());
    evidence.put("senderCompId", request.getSenderCompId());
    evidence.put("targetCompId", request.getTargetCompId());
    evidence.put("clOrdId", request.getClOrdId());
    write("request", evidence);
  }

  void writeAdmissionOutcome(AdmissionObservation outcome) {
    final Map<String, Object> evidence = new LinkedHashMap<>();
    evidence.put("path", outcome.path().name());
    evidence.put("commandId", outcome.commandId());
    evidence.put("orderId", outcome.orderId());
    evidence.put("accountId", outcome.accountId());
    evidence.put("pendingObserved", outcome.pendingObserved());
    evidence.put("reconciliationAttempts", outcome.reconciliationAttempts());
    evidence.put("elapsedMs", outcome.elapsedMillis());
    evidence.put("initialGrpcCode", outcome.initialGrpcCode().name());
    evidence.put("terminalStatus", outcome.terminalStatus());
    write("outcome", evidence);
  }

  void writeRecord(KafkaMatchingCommandProbe.ProbeResult observed) {
    final Map<String, Object> evidence = new LinkedHashMap<>();
    evidence.put("partition", observed.partition());
    evidence.put("offset", observed.offset());
    evidence.put("timestamp", observed.timestamp());
    evidence.put("physicalDeliveryCount", observed.physicalDeliveryCount());
    evidence.put("key", observed.key());
    evidence.put("payloadSha256", observed.payloadSha256());
    evidence.put("payloadBase64", observed.payloadBase64());
    write("record", evidence);
  }

  String encode() throws IOException {
    return json.writeValueAsString(Map.of("rm1Observation", observation));
  }

  private void write(String field, Object value) {
    observation.set(field, json.valueToTree(value));
  }
}
