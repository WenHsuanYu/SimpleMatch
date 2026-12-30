package com.simplematch.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Independently bindable Kafka connectivity and topic names. */
@ConfigurationProperties("simplematch.kafka")
public record KafkaProperties(String brokers, TopicsProperties topics) {
  /** Applies default broker and topic settings when omitted. */
  public KafkaProperties {
    brokers = brokers == null || brokers.isBlank() ? "localhost:9092" : brokers;
    topics = topics == null ? new TopicsProperties(null, null) : topics;
  }

  /** Kafka topic names for Matching Engine commands and events. */
  public record TopicsProperties(String matchingCommands, String matchingEvents) {
    /** Applies default command and event topic names when omitted. */
    public TopicsProperties {
      matchingCommands = matchingCommands == null || matchingCommands.isBlank()
          ? "matching.commands" : matchingCommands;
      matchingEvents = matchingEvents == null || matchingEvents.isBlank()
          ? "matching.events" : matchingEvents;
    }
  }
}
