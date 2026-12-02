package com.simplematch.marketdataprojection.unified.rebuild;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.simplematch.marketdataprojection.unified.source.UnifiedSourceBoundaryVerifier;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import java.util.Properties;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.ConsumerFactory;

@ExtendWith(MockitoExtension.class)
class UnifiedMarketDataRebuildSourceProofTest {
  @Mock private ConsumerFactory<Object, Object> factory;
  @Mock private Consumer<Object, Object> commands;
  @Mock private Consumer<Object, Object> events;

  @Test
  void refusesToAdoptAReplacedSessionEvenWhenFreshOpenBarriersAreInternallyConsistent() {
    final UnifiedSourceBoundaryVerifier verifier = mock(UnifiedSourceBoundaryVerifier.class);
    final VerifiedUnifiedSourceBoundary initial = mock(VerifiedUnifiedSourceBoundary.class);
    final VerifiedUnifiedSourceBoundary current = mock(VerifiedUnifiedSourceBoundary.class);
    when(factory.createConsumer(eq("unified-rebuild-verify-commands"),
        isNull(), isNull(), any(Properties.class))).thenReturn(commands);
    when(factory.createConsumer(eq("unified-rebuild-verify-events"),
        isNull(), isNull(), any(Properties.class))).thenReturn(events);
    when(verifier.verify(commands, events)).thenReturn(current);
    when(initial.tradingSessionId()).thenReturn("2026-08-17-regular");
    when(current.tradingSessionId()).thenReturn("2026-08-18-regular");
    final var sourceProof =
        new UnifiedMarketDataRebuildSourceProof(factory, verifier, initial);

    assertThatThrownBy(sourceProof::verify)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("initially pinned Open Barriers");
    final ArgumentCaptor<Properties> options = ArgumentCaptor.forClass(Properties.class);
    verify(factory).createConsumer(eq("unified-rebuild-verify-events"),
        isNull(), isNull(), options.capture());
    assertThat(options.getValue().get(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG))
        .isEqualTo(ByteArrayDeserializer.class);
    verify(commands).close();
    verify(events).close();
  }
}
