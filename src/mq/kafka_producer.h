#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

namespace RdKafka {
class Producer;
class Topic;
class DeliveryReportCb;
}  // namespace RdKafka

/// Thin async Kafka producer wrapper around librdkafka (C++ binding).
///
/// Design notes:
///   * Fire-and-forget: produce() enqueues the record in librdkafka's buffer
///     and returns immediately. A background poller thread drains delivery
///     callbacks so we never block the reactor.
///   * Degrades gracefully: if the broker is unreachable the record is
///     buffered (up to queue.buffering.max.messages) and eventually dropped
///     via a delivery-report error. produce() still returns true in that
///     case — callers should treat Kafka as best-effort.
///   * Optional: compiled only when HAVE_KAFKA is defined; the header is
///     still includable without the library so callers can declare
///     std::shared_ptr<KafkaProducer> unconditionally.
class KafkaProducer {
public:
    struct Config {
        std::string brokers{"127.0.0.1:9092"};
        std::string topic{"im_messages"};
        int         flushTimeoutMs{3000};
        /// librdkafka internal poll period; keep small so delivery-report
        /// callbacks fire quickly.
        int         pollIntervalMs{100};
    };

    explicit KafkaProducer(Config cfg);
    ~KafkaProducer();

    KafkaProducer(const KafkaProducer&) = delete;
    KafkaProducer& operator=(const KafkaProducer&) = delete;

    /// Enqueue a record. `key` controls partitioning (messages with the
    /// same key land on the same partition → preserve per-user ordering).
    /// Returns false only for a synchronous enqueue failure (e.g. queue
    /// full after a forced block). Delivery errors surface via the DR cb.
    bool produce(std::string_view key, std::string_view value);

    /// Block until all buffered messages are delivered or `flushTimeoutMs`
    /// elapses. Called automatically on destruction.
    void flush();

    [[nodiscard]] bool isReady() const { return producer_ != nullptr; }
    [[nodiscard]] uint64_t sent()   const { return sent_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint64_t failed() const { return failed_.load(std::memory_order_relaxed); }

private:
    void pollLoop();

    Config cfg_;
    std::unique_ptr<RdKafka::Producer>        producer_;
    std::unique_ptr<RdKafka::DeliveryReportCb> drCb_;

    std::thread       pollThread_;
    std::atomic<bool> stop_{false};

    std::atomic<uint64_t> sent_{0};
    std::atomic<uint64_t> failed_{0};
};
