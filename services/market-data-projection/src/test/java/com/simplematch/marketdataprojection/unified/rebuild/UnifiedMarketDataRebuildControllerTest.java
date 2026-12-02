package com.simplematch.marketdataprojection.unified.rebuild;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.simplematch.marketdataprojection.config.MarketDataProjectionProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

class UnifiedMarketDataRebuildControllerTest {
  private static final String TOKEN = "separately-provisioned-token";

  @Test
  void unauthenticatedRequestCannotBeginAnyRebuildWork() {
    final UnifiedMarketDataRebuildService service = mock(UnifiedMarketDataRebuildService.class);
    final UnifiedMarketDataRebuildController controller = new UnifiedMarketDataRebuildController(
        service, new MarketDataProjectionProperties(
            null, null, null, new MarketDataProjectionProperties.Rebuild(true, TOKEN)));

    assertThatThrownBy(() -> controller.rebuild(null))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(error -> ((ResponseStatusException) error).getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
    assertThatThrownBy(() -> controller.rebuild("invalid"))
        .isInstanceOf(ResponseStatusException.class)
        .extracting(error -> ((ResponseStatusException) error).getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
    verifyNoInteractions(service);
  }

  @Test
  void endpointIsCreatedOnlyWhenUnifiedAndOperatorHttpAreBothEnabled() {
    final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withBean(UnifiedMarketDataRebuildService.class,
            () -> mock(UnifiedMarketDataRebuildService.class))
        .withBean(MarketDataProjectionProperties.class,
            () -> new MarketDataProjectionProperties(
                null, null, null, new MarketDataProjectionProperties.Rebuild(true, TOKEN)))
        .withUserConfiguration(UnifiedMarketDataRebuildController.class);

    runner.withPropertyValues("simplematch.market-data-projection.unified.enabled=false",
            "simplematch.market-data-projection.rebuild.http-enabled=true")
        .run(context -> assertThat(context)
            .doesNotHaveBean(UnifiedMarketDataRebuildController.class));
    runner.withPropertyValues("simplematch.market-data-projection.unified.enabled=true",
            "simplematch.market-data-projection.rebuild.http-enabled=false")
        .run(context -> assertThat(context)
            .doesNotHaveBean(UnifiedMarketDataRebuildController.class));
    runner.withPropertyValues("simplematch.market-data-projection.unified.enabled=true",
            "simplematch.market-data-projection.rebuild.http-enabled=true")
        .run(context -> assertThat(context)
            .hasSingleBean(UnifiedMarketDataRebuildController.class));
  }
}
