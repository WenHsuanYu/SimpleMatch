package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingAssignment;
import com.simplematch.marketreference.RoutingPolicy;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Verifies that Risk resolves each admission only from its one verified daily artifact. */
class ArtifactRoutingPolicyResolverTest {
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 11);

  @DisplayName("persists the artifact identity and declared route for an eligible instrument")
  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void resolvesArtifactRoute(MatchingTopologyProfile profile) throws IOException {
    final MarketReferenceArtifactCodec codec = new MarketReferenceArtifactCodec();
    final MarketReferenceArtifact base = codec.read(
        resource("/market-reference/market_reference_local.json"));
    final int partition = profile.partitionCount() - 1;
    final MarketReferenceArtifact routed = new MarketReferenceArtifact(
        base.metadata(), base.marketRules(), base.marketSnapshot(),
        new RoutingPolicy(base.routingPolicy().algorithmVersion(), profile.partitionCount(),
            List.of(new RoutingAssignment(base.marketSnapshot().instruments().getFirst()
                .instrument(), partition))));
    final VerifiedMarketReferenceArtifact artifact = new MarketReferenceArtifactValidator()
        .verifyStartup(codec.write(routed), TRADING_DAY, profile);
    final ArtifactRoutingPolicyResolver resolver =
        new ArtifactRoutingPolicyResolver(artifact);

    assertThat(
            resolver.resolve(command("2330", TRADING_DAY), Instant.parse("2026-08-11T01:00:00Z")))
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(
                artifact.identity(), "stable-least-loaded-v1", partition));
  }

  @DisplayName("fails closed when an admission carries a different trading day")
  @Test
  void rejectsDifferentTradingDay() throws IOException {
    final ArtifactRoutingPolicyResolver resolver =
        new ArtifactRoutingPolicyResolver(artifact());

    assertThatThrownBy(
            () ->
                resolver.resolve(command("2330", TRADING_DAY.plusDays(1)), Instant.parse("2026-08-11T01:00:00Z")))
        .isInstanceOf(AdmissionValidationException.class)
        .extracting(error -> ((AdmissionValidationException) error).reasonCode())
        .isEqualTo("ROUTING_POLICY_UNAVAILABLE");
  }

  @DisplayName("fails closed rather than inventing a route for an unknown instrument")
  @Test
  void rejectsUnknownInstrument() throws IOException {
    final ArtifactRoutingPolicyResolver resolver =
        new ArtifactRoutingPolicyResolver(artifact());

    assertThatThrownBy(
            () ->
                resolver.resolve(command("9999", TRADING_DAY), Instant.parse("2026-08-11T01:00:00Z")))
        .isInstanceOf(AdmissionValidationException.class)
        .extracting(error -> ((AdmissionValidationException) error).reasonCode())
        .isEqualTo("ROUTING_INSTRUMENT_NOT_ASSIGNED");
  }

  private static VerifiedMarketReferenceArtifact artifact() throws IOException {
    final MarketReferenceArtifactValidator validator =
        new MarketReferenceArtifactValidator();
    return validator.verifyStartup(
        resource("/market-reference/market_reference_local.json"),
        TRADING_DAY);
  }

  private static byte[] resource(String path) throws IOException {
    return ArtifactRoutingPolicyResolverTest.class.getResourceAsStream(path).readAllBytes();
  }

  private static AdmissionCommand command(String symbol, LocalDate tradingDay) {
    return new AdmissionCommand(
        new AdmissionIdentity(
            new AdmissionIdentity.CommandId(UUID.randomUUID()),
            new AdmissionIdentity.OrderId(UUID.randomUUID()),
            new AdmissionIdentity.AccountId(UUID.randomUUID())),
        new AdmissionOrder(
            new AdmissionOrder.Instrument(
                new AdmissionOrder.Symbol(symbol), new AdmissionOrder.VenueMic("XTAI")),
            new AdmissionOrder.Characteristics(
                new AdmissionOrder.SideCode("SIDE_BUY"),
                new AdmissionOrder.Quantity(1_000),
                new AdmissionOrder.LimitPriceUnits(1_000_000L),
                new AdmissionOrder.OrderTypeCode("ORDER_TYPE_LIMIT"),
                new AdmissionOrder.TimeInForceCode("TIME_IN_FORCE_ROD")),
            tradingDay),
        new AdmissionFixIdentity(
            new AdmissionFixIdentity.SenderCompId("SENDER"),
            new AdmissionFixIdentity.TargetCompId("TARGET"),
            new AdmissionFixIdentity.ClOrdId("CL-1")),
        new AdmissionRoutingReference(new AdmissionRoutingReference.RoutingSnapshotId(null)));
  }
}
