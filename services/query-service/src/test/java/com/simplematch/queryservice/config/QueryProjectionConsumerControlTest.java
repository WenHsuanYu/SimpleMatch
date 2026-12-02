package com.simplematch.queryservice.config;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.simplematch.queryservice.kafka.QueryProjectionKafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class QueryProjectionConsumerControlTest {
  @Test
  void missingMatchingListenerFailsBeforeStoppingTheRegisteredAccountListener() {
    final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    final MessageListenerContainer account = mock(MessageListenerContainer.class);
    when(registry.getListenerContainer(QueryProjectionKafkaConsumer.ACCOUNT_LISTENER_ID))
        .thenReturn(account);

    assertThatThrownBy(
            new QueryProjectionConsumerConfiguration()
                .queryProjectionConsumerControl(registry)::stop)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(QueryProjectionKafkaConsumer.MATCHING_LISTENER_ID);

    verify(account, never()).stop();
  }

  @Test
  void missingAccountListenerFailsBeforeStoppingTheRegisteredMatchingListener() {
    final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    final MessageListenerContainer matching = mock(MessageListenerContainer.class);
    when(registry.getListenerContainer(QueryProjectionKafkaConsumer.MATCHING_LISTENER_ID))
        .thenReturn(matching);

    assertThatThrownBy(
            new QueryProjectionConsumerConfiguration()
                .queryProjectionConsumerControl(registry)::stop)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(QueryProjectionKafkaConsumer.ACCOUNT_LISTENER_ID);

    verify(matching, never()).stop();
  }
}
