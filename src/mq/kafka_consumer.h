#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

namespace RdKafka {
class KafkaConsumer;
}

/// Blocking-style Kafka consumer. Used by the persistence worker binary
/// (`im-consumer`) — not by the reactor, so a thread-per-consumer model
/// is fine here.
///
/// Flow:
///   KafkaConsumer c({brokers, groupId, topic});
///   c.start([](string_view key, string_view value) { ... });  // blocks
///   c.stop();                                                  // from signal
class KafkaConsumer {
public:
    struct Config {
        std::string brokers{"127.0.0.1:9092"};
        std::string groupId{"im-persistence"};
        std::string topic{"im_messages"};
        int         pollTimeoutMs{1000};
        /// Start from earliest if no committed offset exists yet.
        std::string autoOffsetReset{"earliest"};
    };

    using Handler = std::function<void(std::string_view key,
                                       std::string_view value)>;

    explicit KafkaConsumer(Config cfg);
    ~KafkaConsumer();

    KafkaConsumer(const KafkaConsumer&) = delete;
    KafkaConsumer& operator=(const KafkaConsumer&) = delete;

    /// Enter the consume loop. Blocks until stop() is called or the thread
    /// is interrupted. Returns total messages processed.
    uint64_t start(Handler handler);

    /// Signal the loop to exit. Safe to call from another thread.
    void stop();

    [[nodiscard]] bool isReady() const { return consumer_ != nullptr; }

private:
    Config cfg_;
    std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
    std::atomic<bool> stop_{false};
};
