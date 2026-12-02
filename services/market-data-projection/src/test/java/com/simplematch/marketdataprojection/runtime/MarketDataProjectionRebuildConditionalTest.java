package com.simplematch.marketdataprojection.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.simplematch.marketdataprojection.config.MarketDataProjectionProperties;
import com.simplematch.marketdataprojection.unified.rebuild.UnifiedMarketDataRebuildController;
import com.simplematch.marketdataprojection.unified.rebuild.UnifiedMarketDataRebuildService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Prevents the retired reset endpoint from bypassing Unified retention and generation fencing. */
class MarketDataProjectionRebuildConditionalTest {
  private final ApplicationContextRunner runner = new ApplicationContextRunner()
      .withUserConfiguration(
          MarketDataProjectionRebuildController.class,
          UnifiedMarketDataRebuildController.class)
      .withBean(MarketDataProjectionRebuildService.class,
          () -> mock(MarketDataProjectionRebuildService.class))
      .withBean(UnifiedMarketDataRebuildService.class,
          () -> mock(UnifiedMarketDataRebuildService.class))
      .withBean(MarketDataProjectionConsumerControl.class,
          () -> mock(MarketDataProjectionConsumerControl.class))
      .withBean(MarketDataProjectionProperties.class,
          () -> new MarketDataProjectionProperties(null, null, null,
              new MarketDataProjectionProperties.Rebuild(true, "operator-token")));

  @Test
  void unifiedHttpRebuildCannotRegisterLegacyResetEndpoint() {
    runner.withPropertyValues(
            "simplematch.market-data-projection.unified.enabled=true",
            "simplematch.market-data-projection.rebuild.http-enabled=true")
        .run(context -> {
          assertThat(context).doesNotHaveBean(MarketDataProjectionRebuildController.class);
          assertThat(context).hasSingleBean(UnifiedMarketDataRebuildController.class);
        });
  }

  @Test
  void standardLegacyRebuildRemainsAvailableWhenEnabled() {
    runner.withPropertyValues(
            "simplematch.market-data-projection.unified.enabled=false",
            "simplematch.market-data-projection.rebuild.http-enabled=true")
        .run(context -> {
          assertThat(context).hasSingleBean(MarketDataProjectionRebuildController.class);
          assertThat(context).doesNotHaveBean(UnifiedMarketDataRebuildController.class);
        });
    runner.withPropertyValues("simplematch.market-data-projection.rebuild.http-enabled=true")
        .run(context -> assertThat(context)
            .hasSingleBean(MarketDataProjectionRebuildController.class));
  }

  @Test
  void disabledHttpRebuildRegistersNeitherEndpoint() {
    runner.withPropertyValues(
            "simplematch.market-data-projection.unified.enabled=true",
            "simplematch.market-data-projection.rebuild.http-enabled=false")
        .run(context -> {
          assertThat(context).doesNotHaveBean(MarketDataProjectionRebuildController.class);
          assertThat(context).doesNotHaveBean(UnifiedMarketDataRebuildController.class);
        });
  }
}
