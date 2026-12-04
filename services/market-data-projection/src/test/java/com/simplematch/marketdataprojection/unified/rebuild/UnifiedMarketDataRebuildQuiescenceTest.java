package com.simplematch.marketdataprojection.unified.rebuild;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.marketdataprojection.unified.grpc.UnifiedMarketDataGrpcServer;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotBroadcaster;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class UnifiedMarketDataRebuildQuiescenceTest {
  private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
  private final MarketDataSnapshotBroadcaster broadcaster =
      mock(MarketDataSnapshotBroadcaster.class);
  private final UnifiedMarketDataGrpcServer grpcServer = mock(UnifiedMarketDataGrpcServer.class);

  @Test
  void refusesToContinueWhenTheListenerNeverConfirmsStop() {
    final MessageListenerContainer listener = mock(MessageListenerContainer.class);
    when(listener.isRunning()).thenReturn(true);
    assertThatThrownBy(() -> UnifiedMarketDataRebuildQuiescence.stopListener(
        listener, Duration.ofMillis(1)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "The stop callback for the Unified source listener did not run before the deadline");
  }

  @Test
  void waitsForConfirmedListenerStopBeforeClosingOldStreams() throws Exception {
    final MessageListenerContainer listener = mock(MessageListenerContainer.class);
    final AtomicBoolean running = new AtomicBoolean(true);
    final var stopping = new ArrayBlockingQueue<Runnable>(1);
    when(registry.getListenerContainer("unified-market-data")).thenReturn(listener);
    when(listener.isRunning()).thenAnswer(ignored -> running.get());
    doAnswer(invocation -> {
      stopping.put(invocation.getArgument(0));
      return null;
    }).when(listener).stop(any(Runnable.class));
    final var quiescence =
        new UnifiedMarketDataRebuildQuiescence(registry, broadcaster, grpcServer);

    final CompletableFuture<Void> call = CompletableFuture.runAsync(quiescence::quiesce);
    final Runnable confirmation = stopping.poll(2, TimeUnit.SECONDS);
    assertThat(confirmation).isNotNull();
    assertThat(call).isNotDone();
    verifyNoInteractions(broadcaster, grpcServer);
    running.set(false);
    confirmation.run();
    call.get(2, TimeUnit.SECONDS);

    inOrder(listener, broadcaster, grpcServer).verify(listener).stop(any(Runnable.class));
    inOrder(broadcaster, grpcServer).verify(broadcaster).close();
    inOrder(broadcaster, grpcServer).verify(grpcServer).stop();
  }
}
