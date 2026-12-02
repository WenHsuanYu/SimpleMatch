package com.simplematch.marketdataprojection.unified.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.simplematch.config.GrpcProperties;
import com.simplematch.marketdatastreamer.stream.MarketDataGrpcService;
import io.grpc.Server;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

/** A generation reset is forbidden until the old public transport has really terminated. */
class UnifiedMarketDataGrpcShutdownTest {
  @Test
  void timeoutKeepsOldGenerationReferenceAndForbidsReopening() throws Exception {
    final UnifiedMarketDataGrpcServer endpoint = endpoint();
    final Server previous = mock(Server.class);
    when(previous.awaitTermination(5L, TimeUnit.SECONDS)).thenReturn(false);
    when(previous.isShutdown()).thenReturn(true);
    when(previous.isTerminated()).thenReturn(false);
    ReflectionTestUtils.setField(endpoint, "server", previous);

    assertThatThrownBy(endpoint::stop)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("did not terminate");
    verify(previous).shutdownNow();
    assertThatThrownBy(endpoint::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("previous Unified Market Data gRPC server");
  }

  @Test
  void provenTerminationClearsOldGenerationReference() throws Exception {
    final UnifiedMarketDataGrpcServer endpoint = endpoint();
    final Server previous = mock(Server.class);
    when(previous.awaitTermination(5L, TimeUnit.SECONDS)).thenReturn(true);
    when(previous.isTerminated()).thenReturn(true);
    ReflectionTestUtils.setField(endpoint, "server", previous);

    endpoint.stop();

    verify(previous).shutdownNow();
    assertThat(endpoint.boundPort()).isEqualTo(-1);
  }

  private static UnifiedMarketDataGrpcServer endpoint() {
    return new UnifiedMarketDataGrpcServer(
        0, new GrpcProperties(null), mock(MarketDataGrpcService.class));
  }
}
