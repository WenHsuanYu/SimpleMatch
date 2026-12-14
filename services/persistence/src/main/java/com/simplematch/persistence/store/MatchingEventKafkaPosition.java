package com.simplematch.persistence.store;

import com.simplematch.marketreference.MatchingTopologyProfile;

/** Validated Kafka position and observed time for one final Matching Event. */
record MatchingEventKafkaPosition(int partition, long offset, long receivedAtUnixMs) {
  MatchingEventKafkaPosition {
    if (partition < 0 || partition >= MatchingTopologyProfile.LOCAL_5_400.partitionCount()
        || offset < 0 || receivedAtUnixMs < 0) {
      throw new IllegalArgumentException(
          "Matching Event Kafka position has an invalid partition, offset, or receive timestamp");
    }
  }
}
