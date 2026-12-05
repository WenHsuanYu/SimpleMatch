#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <future>
#include <limits>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "checked_optional.hpp"
#include "simplematch/matching/disruptor/disruptor.hpp"
#include "simplematch/matching/disruptor/spsc_channel.hpp"

namespace simplematch::matching::disruptor {
namespace {
constexpr int kFourSlotCapacity = 4;
constexpr int kTwoSlotCapacity = 2;
constexpr int kMaximumFramesPerCommand = 3;
constexpr int kOutputCountCycle = 3;
constexpr int kFastConsumerLastSequence = 3;
constexpr int kStageResultMultiplier = 2;

constexpr auto kWraparoundCycles = 100;
constexpr auto kSecondPublishedValue = 11;
constexpr auto kFirstPublishedValue = 10;
constexpr auto kConcurrentRingCapacity = 8;
constexpr auto kPartialStageOutput = 42;

constexpr auto kExpectedSlotsPerCycle = 4;
constexpr auto kExpectedOutputCountCycle = 3;
constexpr auto kExpectedRetainedSlots = 4;

TEST(DisruptorSequencingTest, SpscChannelPreservesWrapAndCapacity) {
  DisruptorSpscChannel<int> channel(kFourSlotCapacity);
  EXPECT_EQ(channel.capacity(), 4U);
  EXPECT_EQ(channel.size(), 0U);
  EXPECT_EQ(channel.available_to_write(), 4U);
  for (int cycle = 0; cycle < kWraparoundCycles; ++cycle) {
    for (int index = 0; index < kFourSlotCapacity; ++index) {
      ASSERT_TRUE(channel.try_push((cycle * 4) + index));
    }
    EXPECT_EQ(channel.available_to_write(), 0U);
    EXPECT_FALSE(channel.try_push(-1));
    for (int index = 0; index < kExpectedSlotsPerCycle; ++index) {
      ASSERT_EQ(channel.try_pop(), (cycle * 4) + index);
    }
    EXPECT_EQ(channel.size(), 0U);
    EXPECT_EQ(channel.available_to_write(), 4U);
  }
  EXPECT_FALSE(channel.try_pop().has_value());
}

TEST(DisruptorSequencingTest, SpscChannelPublishesCompletedObjects) {
  DisruptorSpscChannel<std::array<int, 3>> channel(1);
  std::array<int, 3> observed{};
  std::atomic<bool> completed{};
  std::jthread consumer([&](const std::stop_token& stop) {
    while (!stop.stop_requested()) {
      if (auto value = channel.try_pop()) {
        observed = *value;
        completed.store(true, std::memory_order_release);
        return;
      }
      std::this_thread::yield();
    }
  });
  ASSERT_TRUE(channel.try_push({1, 2, 3}));
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!completed.load(std::memory_order_acquire) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  consumer.request_stop();
  consumer.join();
  ASSERT_TRUE(completed.load());
  EXPECT_EQ(observed, (std::array<int, 3>{1, 2, 3}));
}

TEST(DisruptorSequencingTest, TerminalConsumerClearsSlotBeforeReleasingIt) {
  Sequence consumed;
  const std::array<const Sequence*, 1> gates{&consumed};
  RingBuffer<int, SingleProducerSequencer> ring(1, gates);
  ASSERT_TRUE(ring.try_publish(42));
  const auto value = ring.take_for_consumer(0);
  ASSERT_TRUE(value.has_value());
  EXPECT_EQ(test_support::checked_optional(value), 42);
  EXPECT_FALSE(ring.has_event(0));
  consumed.store(0);
  EXPECT_TRUE(ring.try_publish(43));
}

// Exercise the transport's bounded concurrent progress independently of Core.
class ConcurrentFrameTransfer {
 public:
  explicit ConcurrentFrameTransfer(int commands) : commands_(commands) {}

  void submit() {
    for (int sequence = 0; sequence < commands_; ++sequence) {
      if (!retry({}, [&] {
            return input_.try_push(
                Input{sequence, sequence % kOutputCountCycle});
          })) {
        return;
      }
    }
  }

  void write(const std::stop_token& stop) {
    for (int sequence = 0; sequence < commands_; ++sequence) {
      std::optional<Input> command;
      if (!retry(stop, [&] {
            if (output_.available_to_write() < kMaximumFramesPerCommand) {
              return false;
            }
            command = input_.try_pop();
            return command.has_value();
          })) {
        return;
      }
      const auto& received = test_support::checked_optional(command);
      if (received.sequence != sequence ||
          received.output_count != sequence % kExpectedOutputCountCycle ||
          !write_frame(received)) {
        failed_.store(true);
        return;
      }
    }
  }

  void read(const std::stop_token& stop) {
    for (int sequence = 0; sequence < commands_; ++sequence) {
      const int expected_count = sequence % kExpectedOutputCountCycle;
      for (int index = 0; index <= expected_count; ++index) {
        std::optional<Output> next;
        if (!retry(stop, [&] {
              next = output_.try_pop();
              return next.has_value();
            })) {
          return;
        }
        if (next != Output{sequence, index, index == expected_count}) {
          failed_.store(true);
          return;
        }
      }
    }
  }

  [[nodiscard]] bool failed() const { return failed_.load(); }
  [[nodiscard]] std::size_t pending_inputs() const { return input_.size(); }
  [[nodiscard]] std::size_t pending_outputs() const { return output_.size(); }

 private:
  struct Input {
    int sequence;
    int output_count;
  };

  struct Output {
    int sequence;
    int index;
    bool end;

    bool operator==(const Output&) const = default;
  };

  bool retry(const std::stop_token& stop, const auto& attempt) {
    while (!stop.stop_requested() && !failed_.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline_) {
      if (attempt()) {
        return true;
      }
      std::this_thread::yield();
    }
    failed_.store(true);
    return false;
  }

  bool write_frame(const Input& command) {
    for (int index = 0; index < command.output_count; ++index) {
      if (!output_.try_push(Output{command.sequence, index, false})) {
        return false;
      }
    }
    return output_.try_push(
        Output{command.sequence, command.output_count, true});
  }

  const int commands_;
  DisruptorSpscChannel<Input> input_{kTwoSlotCapacity};
  DisruptorSpscChannel<Output> output_{kFourSlotCapacity};
  std::atomic<bool> failed_{false};
  const std::chrono::steady_clock::time_point deadline_ =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
};

TEST(DisruptorSequencingTest,
     TwoRingChannelsPreserveZeroOneManyFramesConcurrently) {
  constexpr int kCommands = 300;
  ConcurrentFrameTransfer transfer(kCommands);
  std::jthread writer([&](const std::stop_token& stop) { transfer.write(stop); });
  std::jthread publisher([&](const std::stop_token& stop) { transfer.read(stop); });
  transfer.submit();
  writer.join();
  publisher.join();
  EXPECT_FALSE(transfer.failed());
  EXPECT_EQ(transfer.pending_inputs(), 0U);
  EXPECT_EQ(transfer.pending_outputs(), 0U);
}

TEST(DisruptorSequencingTest, SingleProducerRespectsSlowestGatingConsumer) {
  Sequence fast;
  Sequence slow;
  const std::array<const Sequence*, 2> gates{&fast, &slow};
  RingBuffer<int, SingleProducerSequencer> ring(kFourSlotCapacity, gates);

  for (int value = 0; value != kFourSlotCapacity; ++value) {
    ASSERT_TRUE(ring.try_publish(value));
  }
  EXPECT_FALSE(ring.try_publish(4));
  EXPECT_EQ(ring.sequencer().highest_contiguous_published(0), 3);
  for (std::int64_t sequence = 0; sequence != kExpectedRetainedSlots; ++sequence) {
    EXPECT_EQ(ring.at(sequence), sequence);
  }

  fast.store(kFastConsumerLastSequence);
  EXPECT_FALSE(ring.try_publish(4));
  slow.store(0);
  EXPECT_TRUE(ring.try_publish(4));
  EXPECT_EQ(ring.at(4), 4);
  EXPECT_EQ(ring.sequencer().highest_contiguous_published(1), 4);
}

TEST(DisruptorSequencingTest, OutputCapacityPreflightTracksSlowConsumer) {
  Sequence consumer;
  const std::array<const Sequence*, 1> gates{&consumer};
  RingBuffer<int, SingleProducerSequencer> ring(kFourSlotCapacity, gates);
  EXPECT_EQ(ring.available_to_write(), 4U);
  ASSERT_TRUE(ring.try_publish(10));
  ASSERT_TRUE(ring.try_publish(11));
  EXPECT_EQ(ring.available_to_write(), 2U);
  ASSERT_TRUE(ring.try_publish(12));
  ASSERT_TRUE(ring.try_publish(13));
  EXPECT_EQ(ring.available_to_write(), 0U);
  consumer.store(1);
  EXPECT_EQ(ring.available_to_write(), 2U);
  ASSERT_TRUE(ring.try_publish(14));
  EXPECT_EQ(ring.available_to_write(), 1U);
}

TEST(DisruptorSequencingTest, CapacityPreflightStopsAtSequenceExhaustion) {
  constexpr auto maximum = std::numeric_limits<SequenceNumber>::max();
  EXPECT_EQ(detail::remaining_capacity(-1, -1, 4), 4U);
  EXPECT_EQ(detail::remaining_capacity(maximum - 2, maximum - 2, 4), 2U);
  EXPECT_EQ(detail::remaining_capacity(maximum - 1, maximum - 1, 4), 1U);
  EXPECT_EQ(detail::remaining_capacity(maximum, maximum, 4), 0U);
}

TEST(DisruptorSequencingTest, OutOfOrderMultiProducerPublishCannotExposeAHole) {
  const Sequence consumer;
  const std::array<const Sequence*, 1> gates{&consumer};
  RingBuffer<int, MultiProducerSequencer> ring(kFourSlotCapacity, gates);
  auto first = ring.try_claim();
  auto second = ring.try_claim();
  ASSERT_TRUE(first.has_value());
  ASSERT_TRUE(second.has_value());
  ASSERT_EQ(test_support::checked_optional(first).sequence(), 0);
  ASSERT_EQ(test_support::checked_optional(second).sequence(), 1);

  test_support::checked_optional(second).publish(kSecondPublishedValue);
  EXPECT_EQ(ring.sequencer().highest_contiguous_published(0), -1);
  test_support::checked_optional(first).publish(kFirstPublishedValue);
  EXPECT_EQ(ring.sequencer().highest_contiguous_published(0), 1);
  EXPECT_EQ(ring.at(0), 10);
  EXPECT_EQ(ring.at(1), 11);
}

TEST(DisruptorSequencingTest, MultiProducerNeverOverwritesUnconsumedSlots) {
  Sequence consumer;
  const std::array<const Sequence*, 1> gates{&consumer};
  RingBuffer<int, MultiProducerSequencer> ring(kConcurrentRingCapacity, gates);
  constexpr int kThreads = 4;
  constexpr int kEventsPerThread = 50;
  std::vector<std::jthread> producers;
  producers.reserve(kThreads);
  for (int thread = 0; thread < kThreads; ++thread) {
    producers.emplace_back([&ring, thread](const std::stop_token& stop) {
      for (int count = 0; count < kEventsPerThread; ++count) {
        while (!ring.try_publish((thread * kEventsPerThread) + count)) {
          if (stop.stop_requested()) {
            return;
          }
          std::this_thread::yield();
        }
      }
    });
  }

  std::array<bool, static_cast<std::size_t>(kThreads) * kEventsPerThread> seen{};
  bool completed = true;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  for (int count = 0; count < kThreads * kEventsPerThread; ++count) {
    while (ring.sequencer().highest_contiguous_published(count) < count) {
      if (std::chrono::steady_clock::now() >= deadline) {
        completed = false;
        break;
      }
      std::this_thread::yield();
    }
    if (!completed) {
      break;
    }
    const int value = ring.at(count);
    if (value < 0 || std::cmp_greater_equal(value, seen.size())) {
      ADD_FAILURE() << "Out-of-range multi-producer payload: " << value;
      completed = false;
      break;
    }
    EXPECT_FALSE(seen.at(static_cast<std::size_t>(value)));
    seen.at(static_cast<std::size_t>(value)) = true;
    consumer.store(count);
  }
  for (auto& producer : producers) {
    producer.request_stop();
    producer.join();
  }
  ASSERT_TRUE(completed) << "Multi-producer publication stalled";
  for (const bool value : seen) {
    EXPECT_TRUE(value);
  }
}

TEST(DisruptorSequencingTest, DependentStagesPreserveOrderAndTerminalGating) {
  Sequence first_done;
  Sequence second_done;
  const std::array<const Sequence*, 1> gates{&second_done};
  RingBuffer<int, SingleProducerSequencer> ring(kTwoSlotCapacity, gates);
  const std::array<const Sequence*, 1> dependencies{&first_done};
  SequenceBarrier first_barrier(ring.sequencer(), {});
  SequenceBarrier second_barrier(ring.sequencer(), dependencies);
  std::vector<int> seen_first;
  std::vector<int> seen_second;
  BatchEventProcessor first(
      ring, first_barrier, first_done,
      [&](const int& value, SequenceNumber) { seen_first.push_back(value); });
  BatchEventProcessor second(
      ring, second_barrier, second_done,
      [&](const int& value, SequenceNumber) { seen_second.push_back(value); });
  ASSERT_TRUE(ring.try_publish(10));
  ASSERT_TRUE(ring.try_publish(11));
  EXPECT_EQ(second.poll(2), 0U);
  EXPECT_EQ(first.poll(2), 2U);
  EXPECT_FALSE(ring.try_publish(12));
  ASSERT_EQ(second.poll(1), 1U);
  EXPECT_TRUE(ring.try_publish(12));
  EXPECT_FALSE(ring.try_publish(13));
  EXPECT_EQ(second.poll(2), 1U);
  EXPECT_EQ(seen_first, (std::vector<int>{10, 11}));
  EXPECT_EQ(seen_second, (std::vector<int>{10, 11}));
  EXPECT_EQ(second_done.load(), 1);
}

TEST(DisruptorSequencingTest,
     ConcurrentSingleRingStagesPublishOnlyCompletedResults) {
  struct StageFrame {
    int input;
    int result;
  };
  constexpr int kEvents = 200;
  constexpr int kProcessorBatchSize = 4;
  Sequence matched;
  Sequence published;
  const std::array<const Sequence*, 1> gates{&published};
  const std::array<const Sequence*, 1> dependencies{&matched};
  RingBuffer<StageFrame, SingleProducerSequencer> ring(kFourSlotCapacity, gates);
  PipelineFailure failure;
  SequenceBarrier matching_barrier(ring.sequencer(), {}, &failure);
  SequenceBarrier publishing_barrier(ring.sequencer(), dependencies, &failure);
  BatchEventProcessor matching(
      ring, matching_barrier, matched,
      [&](const StageFrame& frame, SequenceNumber sequence) {
        ring.at_for_stage(sequence).result = frame.input * kStageResultMultiplier;
      },
      &failure);
  std::vector<int> observed;
  observed.reserve(kEvents);
  BatchEventProcessor publisher(
      ring, publishing_barrier, published,
      [&](const StageFrame& frame, SequenceNumber) {
        observed.push_back(frame.result);
      },
      &failure);

  std::jthread matching_thread([&](std::stop_token stop) {
    matching.run(std::move(stop), WaitStrategy::kBlocking, kProcessorBatchSize);
  });
  std::jthread publishing_thread([&](std::stop_token stop) {
    publisher.run(std::move(stop), WaitStrategy::kBlocking, kProcessorBatchSize);
  });
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  bool submitted = true;
  for (int value = 0; value < kEvents; ++value) {
    while (!ring.try_publish(StageFrame{.input = value, .result = -1})) {
      if (std::chrono::steady_clock::now() >= deadline || failure.failed()) {
        submitted = false;
        break;
      }
      std::this_thread::yield();
    }
    if (!submitted) {
      break;
    }
  }
  while (submitted && published.load() != kEvents - 1 &&
         std::chrono::steady_clock::now() < deadline && !failure.failed()) {
    std::this_thread::yield();
  }
  const bool drained = published.load() == kEvents - 1;
  matching_thread.request_stop();
  publishing_thread.request_stop();
  matching_barrier.alert();
  publishing_barrier.alert();
  matching_thread.join();
  publishing_thread.join();
  EXPECT_TRUE(submitted) << "Single-ring producer stalled";
  EXPECT_TRUE(drained) << "Single-ring publisher stalled";
  EXPECT_FALSE(failure.failed());
  ASSERT_EQ(observed.size(), static_cast<std::size_t>(kEvents));
  for (int value = 0; value < kEvents; ++value) {
    EXPECT_EQ(observed[static_cast<std::size_t>(value)], value * 2);
  }
}

TEST(DisruptorSequencingTest, FanOutWaitsForBothIndependentConsumers) {
  Sequence first_done;
  Sequence second_done;
  const std::array<const Sequence*, 2> gates{&first_done, &second_done};
  RingBuffer<int, SingleProducerSequencer> ring(kTwoSlotCapacity, gates);
  SequenceBarrier first_barrier(ring.sequencer(), {});
  SequenceBarrier second_barrier(ring.sequencer(), {});
  std::vector<int> first_values;
  std::vector<int> second_values;
  BatchEventProcessor first(
      ring, first_barrier, first_done,
      [&](const int& value, SequenceNumber) { first_values.push_back(value); });
  BatchEventProcessor second(ring, second_barrier, second_done,
                             [&](const int& value, SequenceNumber) {
                               second_values.push_back(value);
                             });
  ASSERT_TRUE(ring.try_publish(17));
  ASSERT_TRUE(ring.try_publish(18));
  EXPECT_FALSE(ring.try_publish(19));
  EXPECT_EQ(first.poll(2), 2U);
  EXPECT_FALSE(ring.try_publish(19));
  EXPECT_EQ(second.poll(1), 1U);
  EXPECT_TRUE(ring.try_publish(19));
  EXPECT_EQ(first.poll(1), 1U);
  EXPECT_EQ(second.poll(2), 2U);
  EXPECT_EQ(first_values, (std::vector<int>{17, 18, 19}));
  EXPECT_EQ(second_values, (std::vector<int>{17, 18, 19}));
}

TEST(DisruptorSequencingTest, HandlerFailureDoesNotAcknowledgeItsEvent) {
  Sequence consumed;
  const std::array<const Sequence*, 1> gates{&consumed};
  RingBuffer<int, SingleProducerSequencer> ring(kTwoSlotCapacity, gates);
  SequenceBarrier barrier(ring.sequencer(), {});
  BatchEventProcessor processor(ring, barrier, consumed,
                                [](const int&, SequenceNumber) {
                                  throw std::runtime_error("handler failed");
                                });
  ASSERT_TRUE(ring.try_publish(1));
  EXPECT_EQ(processor.poll(1), 0U);
  EXPECT_EQ(consumed.load(), kInitialSequence);
  EXPECT_TRUE(processor.failed());
  EXPECT_TRUE(processor.failure() != nullptr);
  EXPECT_EQ(processor.poll(1), 0U);
}

TEST(DisruptorSequencingTest,
     SharedPipelineFailureDuringHandlerDoesNotAcknowledgeEvent) {
  Sequence consumed;
  const std::array<const Sequence*, 1> gates{&consumed};
  RingBuffer<int, SingleProducerSequencer> ring(kTwoSlotCapacity, gates);
  PipelineFailure failure;
  SequenceBarrier barrier(ring.sequencer(), {}, &failure);
  BatchEventProcessor processor(
      ring, barrier, consumed,
      [&](const int&, SequenceNumber) {
        failure.fail(std::make_exception_ptr(
            std::runtime_error("upstream stopped during processing")));
      },
      &failure);
  ASSERT_TRUE(ring.try_publish(17));
  EXPECT_EQ(processor.poll(1), 0U);
  EXPECT_EQ(consumed.load(), kInitialSequence);
  EXPECT_TRUE(failure.failed());
  EXPECT_EQ(processor.poll(1), 0U);
}

TEST(DisruptorSequencingTest,
     AbandonedClaimFailsClosedWithoutHangingFollowers) {
  Sequence consumed;
  const std::array<const Sequence*, 1> gates{&consumed};
  RingBuffer<int, MultiProducerSequencer> ring(kFourSlotCapacity, gates);
  {
    auto abandoned = ring.try_claim();
    ASSERT_TRUE(abandoned.has_value());
    EXPECT_EQ(test_support::checked_optional(abandoned).sequence(), 0);
  }
  ASSERT_TRUE(ring.try_publish(42));
  SequenceBarrier barrier(ring.sequencer(), {});
  BatchEventProcessor processor(ring, barrier, consumed,
                                [](const int&, SequenceNumber) {
                                  FAIL() << "Abandoned claim was visible";
                                });
  EXPECT_EQ(ring.sequencer().highest_contiguous_published(0), 1);
  EXPECT_THROW(static_cast<void>(ring.at(0)), std::logic_error);
  EXPECT_EQ(processor.poll(4), 0U);
  EXPECT_EQ(consumed.load(), kInitialSequence);
  EXPECT_TRUE(processor.failed());
}

TEST(DisruptorSequencingTest, SingleProducerCannotPublishClaimsOutOfOrder) {
  const Sequence consumed;
  const std::array<const Sequence*, 1> gates{&consumed};
  RingBuffer<int, SingleProducerSequencer> ring(kFourSlotCapacity, gates);
  auto first = ring.try_claim();
  ASSERT_TRUE(first.has_value());
  EXPECT_FALSE(ring.try_claim().has_value());
  test_support::checked_optional(first).publish(kFirstPublishedValue);
  auto second = ring.try_claim();
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(test_support::checked_optional(second).sequence(), 1);
  test_support::checked_optional(second).publish(kSecondPublishedValue);
  EXPECT_EQ(ring.sequencer().highest_contiguous_published(0), 1);
}

TEST(DisruptorSequencingTest, UpstreamFailureStopsDependentConsumer) {
  Sequence upstream_done;
  Sequence downstream_done;
  const std::array<const Sequence*, 1> gates{&downstream_done};
  RingBuffer<int, SingleProducerSequencer> ring(kTwoSlotCapacity, gates);
  PipelineFailure failure;
  const std::array<const Sequence*, 1> dependencies{&upstream_done};
  SequenceBarrier upstream_barrier(ring.sequencer(), {}, &failure);
  SequenceBarrier downstream_barrier(ring.sequencer(), dependencies, &failure);
  BatchEventProcessor upstream(
      ring, upstream_barrier, upstream_done,
      [](const int&, SequenceNumber) {
        throw std::runtime_error("upstream failure");
      },
      &failure);
  BatchEventProcessor downstream(
      ring, downstream_barrier, downstream_done,
      [](const int&, SequenceNumber) {
        FAIL() << "Must not consume failed event";
      },
      &failure);
  ASSERT_TRUE(ring.try_publish(7));
  EXPECT_EQ(downstream.poll(1), 0U);
  EXPECT_EQ(upstream.poll(1), 0U);
  EXPECT_TRUE(failure.failed());
  EXPECT_FALSE(
      downstream_barrier.wait_for(0, WaitStrategy::kBusySpin).has_value());
  EXPECT_EQ(downstream.poll(1), 0U);
  EXPECT_EQ(upstream_done.load(), kInitialSequence);
  EXPECT_EQ(downstream_done.load(), kInitialSequence);
}

TEST(DisruptorSequencingTest,
     FailedSingleRingMutationNeverReachesDependentPublisher) {
  struct StageFrame {
    int input;
    int output;
  };
  Sequence matched;
  Sequence published;
  const std::array<const Sequence*, 1> gates{&published};
  const std::array<const Sequence*, 1> dependencies{&matched};
  RingBuffer<StageFrame, SingleProducerSequencer> ring(kTwoSlotCapacity, gates);
  PipelineFailure failure;
  SequenceBarrier matching_barrier(ring.sequencer(), {}, &failure);
  SequenceBarrier publishing_barrier(ring.sequencer(), dependencies, &failure);
  BatchEventProcessor matching(
      ring, matching_barrier, matched,
      [&](const StageFrame&, SequenceNumber sequence) {
        ring.at_for_stage(sequence).output = kPartialStageOutput;
        throw std::runtime_error(
            "Matching stage failed after partial mutation");
      },
      &failure);
  std::size_t publisher_calls = 0;
  BatchEventProcessor publisher(
      ring, publishing_barrier, published,
      [&](const StageFrame&, SequenceNumber) { ++publisher_calls; }, &failure);
  ASSERT_TRUE(ring.try_publish(StageFrame{7, -1}));
  EXPECT_EQ(publisher.poll(1), 0U);
  EXPECT_EQ(matching.poll(1), 0U);
  EXPECT_TRUE(failure.failed());
  EXPECT_EQ(matched.load(), kInitialSequence);
  EXPECT_EQ(published.load(), kInitialSequence);
  EXPECT_FALSE(
      publishing_barrier.wait_for(0, WaitStrategy::kBlocking).has_value());
  EXPECT_EQ(publisher.poll(1), 0U);
  EXPECT_EQ(publisher_calls, 0U);
}

TEST(DisruptorSequencingTest, BarrierCanWaitAndHaltWithoutPublishing) {
  const Sequence consumer;
  const std::array<const Sequence*, 1> gates{&consumer};
  const RingBuffer<int, SingleProducerSequencer> ring(4, gates);
  SequenceBarrier barrier(ring.sequencer(), {});
  std::promise<bool> stopped;
  auto future = stopped.get_future();
  std::jthread waiter([&](std::stop_token stop) {
    stopped.set_value(
        !barrier.wait_for(0, WaitStrategy::kBlocking, std::move(stop)).has_value());
  });
  barrier.alert();
  const auto ready = future.wait_for(std::chrono::seconds(3));
  if (ready != std::future_status::ready) {
    waiter.request_stop();
  }
  waiter.join();
  ASSERT_EQ(ready, std::future_status::ready);
  EXPECT_TRUE(future.get());
  EXPECT_FALSE(barrier.wait_for(0, WaitStrategy::kBusySpin).has_value());
}

TEST(DisruptorSequencingTest, BlockingBarrierWakesForPublishedInput) {
  const Sequence consumer;
  const std::array<const Sequence*, 1> gates{&consumer};
  RingBuffer<int, SingleProducerSequencer> ring(kFourSlotCapacity, gates);
  SequenceBarrier barrier(ring.sequencer(), {});
  std::promise<std::optional<SequenceNumber>> result;
  auto future = result.get_future();
  std::jthread waiter([&](std::stop_token stop) {
    result.set_value(barrier.wait_for(0, WaitStrategy::kBlocking, std::move(stop)));
  });
  EXPECT_TRUE(ring.try_publish(7));
  const auto ready = future.wait_for(std::chrono::seconds(3));
  if (ready != std::future_status::ready) {
    barrier.alert();
    waiter.request_stop();
  }
  waiter.join();
  ASSERT_EQ(ready, std::future_status::ready);
  EXPECT_EQ(future.get(), std::optional<SequenceNumber>{0});
}

TEST(DisruptorSequencingTest, RejectsInvalidCapacityAndMissingGates) {
  const Sequence consumer;
  const std::array<const Sequence*, 1> gates{&consumer};
  EXPECT_THROW((RingBuffer<int, SingleProducerSequencer>(3, gates)),
               std::invalid_argument);
  EXPECT_THROW((RingBuffer<int, MultiProducerSequencer>(0, gates)),
               std::invalid_argument);
  EXPECT_THROW((RingBuffer<int, SingleProducerSequencer>(4, {})),
               std::invalid_argument);
}

}  // namespace
}  // namespace simplematch::matching::disruptor
