package com.simplematch.tools.kubernetes;

import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.MarketRule;
import com.simplematch.marketreference.RoutingAssignment;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Shared FIX submission inputs for deployed scenarios. */
final class KubernetesFixFixture {
  private KubernetesFixFixture() {}

  static Map<String, String> clientEnvironment(
      Path fix, KubernetesFixCredentials credentials, Order order, int port) {
    final var values = new HashMap<>(credentials.clientEnvironment());
    values.put("SIMPLEMATCH_LIVE_FIX_HOST", "127.0.0.1");
    values.put("SIMPLEMATCH_LIVE_FIX_PORT", Integer.toString(port));
    values.put("SIMPLEMATCH_LIVE_FIX_ACCOUNT_ID", order.account().toString());
    values.put("SIMPLEMATCH_LIVE_FIX_CL_ORD_ID", order.clOrdId());
    values.put("SIMPLEMATCH_LIVE_FIX_SYMBOL", order.instrument().instrument().symbol());
    values.put("SIMPLEMATCH_LIVE_FIX_QUANTITY", Long.toString(order.rule().boardLotShares()));
    values.put(
        "SIMPLEMATCH_LIVE_FIX_PRICE",
        BigDecimal.valueOf(order.instrument().referencePriceUnits(), 4).toPlainString());
    values.put("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS", "300");
    values.put("SIMPLEMATCH_RETAINED_FIX_STATE_DIR", fix.resolve("client-state").toString());
    return Map.copyOf(values);
  }

  record Order(
      UUID account,
      String clOrdId,
      ArtifactInstrument instrument,
      MarketRule rule,
      RoutingAssignment route) {}
}
