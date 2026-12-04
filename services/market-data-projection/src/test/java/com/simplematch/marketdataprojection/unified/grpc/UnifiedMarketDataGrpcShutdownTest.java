package com.simplematch.marketdataprojection.unified.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.simplematch.config.GrpcProperties;
import com.simplematch.marketdatastreamer.stream.MarketDataGrpcService;
import io.grpc.Server;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A generation reset is forbidden until the old public transport has really terminated. */
class UnifiedMarketDataGrpcShutdownTest {
  @Test
  void timeoutKeepsOldGenerationReferenceAndForbidsReopening() throws Exception {
    final Server previous = mock(Server.class);
    final UnifiedMarketDataGrpcServer endpoint = endpoint(() -> previous);
    when(previous.awaitTermination(5L, TimeUnit.SECONDS)).thenReturn(false);
    when(previous.isShutdown()).thenReturn(true);
    when(previous.isTerminated()).thenReturn(false);
    when(previous.getPort()).thenReturn(43127);
    endpoint.start();

    assertThatThrownBy(endpoint::stop)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("did not terminate");
    verify(previous).shutdownNow();
    assertThat(endpoint.boundPort()).isEqualTo(43127);
    assertThatThrownBy(endpoint::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("previous Unified Market Data gRPC server");
  }

  @Test
  void provenTerminationClearsOldGenerationReference() throws Exception {
    final Server previous = mock(Server.class);
    final UnifiedMarketDataGrpcServer endpoint = endpoint(() -> previous);
    when(previous.awaitTermination(5L, TimeUnit.SECONDS)).thenReturn(true);
    when(previous.isTerminated()).thenReturn(true);
    endpoint.start();

    endpoint.stop();

    verify(previous).shutdownNow();
    assertThat(endpoint.boundPort()).isEqualTo(-1);
  }

  @Test
  void verifiedShutdownAllowsNextGenerationToPublishItsPort() throws Exception {
    final Server previous = mock(Server.class);
    final Server next = mock(Server.class);
    final var starts = new AtomicInteger();
    final UnifiedMarketDataGrpcServer endpoint = endpoint(
        () -> starts.getAndIncrement() == 0 ? previous : next);
    when(previous.awaitTermination(5L, TimeUnit.SECONDS)).thenReturn(true);
    when(previous.isTerminated()).thenReturn(true);
    when(next.getPort()).thenReturn(43128);

    endpoint.start();
    endpoint.stop();
    endpoint.start();

    assertThat(starts.get()).isEqualTo(2);
    assertThat(endpoint.isRunning()).isTrue();
    assertThat(endpoint.boundPort()).isEqualTo(43128);
  }

  @Test
  @Timeout(15)
  void readersRemainNonblockingWhileShutdownAwaitsTermination() throws Exception {
    final Server previous = mock(Server.class);
    final UnifiedMarketDataGrpcServer endpoint = endpoint(() -> previous);
    final var awaitingTermination = new CountDownLatch(1);
    final var releaseTermination = new CountDownLatch(1);
    when(previous.getPort()).thenReturn(43127);
    when(previous.isShutdown()).thenReturn(true);
    when(previous.isTerminated()).thenReturn(true);
    when(previous.awaitTermination(5L, TimeUnit.SECONDS)).thenAnswer(call -> {
      awaitingTermination.countDown();
      return releaseTermination.await(5, TimeUnit.SECONDS);
    });
    endpoint.start();

    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final var stopping = executor.submit(() -> endpoint.stop());
      assertThat(awaitingTermination.await(5, TimeUnit.SECONDS)).isTrue();
      try {
        assertThat(endpoint.isRunning()).isFalse();
        assertThat(endpoint.boundPort()).isEqualTo(43127);
      } finally {
        releaseTermination.countDown();
      }
      stopping.get(5, TimeUnit.SECONDS);
    }
    assertThat(endpoint.boundPort()).isEqualTo(-1);
  }

  private static UnifiedMarketDataGrpcServer endpoint(
      UnifiedMarketDataGrpcServer.ServerStarter starter) {
    return new UnifiedMarketDataGrpcServer(
        0, new GrpcProperties(null), mock(MarketDataGrpcService.class), starter);
  }
}
