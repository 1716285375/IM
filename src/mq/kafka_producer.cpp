#include "mq/kafka_producer.h"
#include "common/logger.h"

#ifdef HAVE_KAFKA

#include <librdkafka/rdkafkacpp.h>

#include <chrono>
#include <stdexcept>

namespace {

/// Delivery-report callback — invoked by librdkafka's poll thread when a
/// record is confirmed or permanently failed.
class DeliveryReportCb : public RdKafka::DeliveryReportCb {
public:
    DeliveryReportCb(std::atomic<uint64_t>& sent,
                     std::atomic<uint64_t>& failed)
        : sent_(sent), failed_(failed) {}

    void dr_cb(RdKafka::Message& msg) override {
        if (msg.err()) {
            failed_.fetch_add(1, std::memory_order_relaxed);
            LOG_WARN("Kafka delivery failed: ", msg.errstr(),
                     " key=", msg.key() ? *msg.key() : std::string(""));
        } else {
            sent_.fetch_add(1, std::memory_order_relaxed);
        }
    }

private:
    std::atomic<uint64_t>& sent_;
    std::atomic<uint64_t>& failed_;
};

}  // namespace

KafkaProducer::KafkaProducer(Config cfg) : cfg_(std::move(cfg)) {
    std::string errstr;
    auto conf = std::unique_ptr<RdKafka::Conf>(
        RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    auto set = [&](const std::string& k, const std::string& v) {
        if (conf->set(k, v, errstr) != RdKafka::Conf::CONF_OK) {
            throw std::runtime_error("Kafka conf [" + k + "]: " + errstr);
        }
    };
    set("bootstrap.servers",       cfg_.brokers);
    set("client.id",               "im-server");
    set("message.send.max.retries", "3");
    set("retry.backoff.ms",        "200");
    // Avoid dropping records if the broker is briefly unreachable.
    set("queue.buffering.max.ms",  "50");

    drCb_ = std::make_unique<DeliveryReportCb>(sent_, failed_);
    if (conf->set("dr_cb", drCb_.get(), errstr) != RdKafka::Conf::CONF_OK) {
        throw std::runtime_error("Kafka dr_cb: " + errstr);
    }

    producer_.reset(RdKafka::Producer::create(conf.get(), errstr));
    if (!producer_) {
        throw std::runtime_error("Kafka producer create failed: " + errstr);
    }

    stop_.store(false, std::memory_order_release);
    pollThread_ = std::thread([this] { pollLoop(); });

    LOG_INFO("KafkaProducer: brokers=", cfg_.brokers,
             " topic=", cfg_.topic);
}

KafkaProducer::~KafkaProducer() {
    stop_.store(true, std::memory_order_release);
    if (pollThread_.joinable()) pollThread_.join();
    if (producer_) {
        producer_->flush(cfg_.flushTimeoutMs);
        // producer_ is a unique_ptr<Producer>; reset triggers destruction.
        producer_.reset();
    }
    LOG_INFO("KafkaProducer: shutdown. sent=", sent_.load(),
             " failed=", failed_.load());
}

bool KafkaProducer::produce(std::string_view key, std::string_view value) {
    if (!producer_) return false;

    auto err = producer_->produce(
        cfg_.topic,
        RdKafka::Topic::PARTITION_UA,
        RdKafka::Producer::RK_MSG_COPY,  // librdkafka copies the payload
        const_cast<char*>(value.data()), value.size(),
        key.data(), key.size(),
        0 /* timestamp = now */,
        nullptr /* msg_opaque */);

    if (err != RdKafka::ERR_NO_ERROR) {
        LOG_WARN("Kafka produce enqueue failed: ", RdKafka::err2str(err));
        failed_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    // Wake the poll thread immediately so DR callbacks fire without the
    // full pollIntervalMs delay under bursty load.
    producer_->poll(0);
    return true;
}

void KafkaProducer::flush() {
    if (producer_) producer_->flush(cfg_.flushTimeoutMs);
}

void KafkaProducer::pollLoop() {
    while (!stop_.load(std::memory_order_acquire)) {
        if (producer_) producer_->poll(cfg_.pollIntervalMs);
    }
}

#else  // !HAVE_KAFKA — stub so the rest of the codebase compiles unchanged.

KafkaProducer::KafkaProducer(Config cfg) : cfg_(std::move(cfg)) {
    LOG_WARN("KafkaProducer: built without librdkafka — producing is a no-op");
}
KafkaProducer::~KafkaProducer() = default;
bool KafkaProducer::produce(std::string_view, std::string_view) { return false; }
void KafkaProducer::flush() {}
void KafkaProducer::pollLoop() {}

#endif
