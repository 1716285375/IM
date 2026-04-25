#include "mq/kafka_consumer.h"
#include "common/logger.h"

#ifdef HAVE_KAFKA

#include <librdkafka/rdkafkacpp.h>

#include <stdexcept>
#include <vector>

KafkaConsumer::KafkaConsumer(Config cfg) : cfg_(std::move(cfg)) {
    std::string errstr;
    auto conf = std::unique_ptr<RdKafka::Conf>(
        RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    auto set = [&](const std::string& k, const std::string& v) {
        if (conf->set(k, v, errstr) != RdKafka::Conf::CONF_OK) {
            throw std::runtime_error("KafkaConsumer conf [" + k + "]: " + errstr);
        }
    };
    set("bootstrap.servers",  cfg_.brokers);
    set("group.id",           cfg_.groupId);
    set("auto.offset.reset",  cfg_.autoOffsetReset);
    set("enable.auto.commit", "true");
    set("client.id",          "im-consumer");

    consumer_.reset(RdKafka::KafkaConsumer::create(conf.get(), errstr));
    if (!consumer_) {
        throw std::runtime_error("KafkaConsumer create failed: " + errstr);
    }

    std::vector<std::string> topics{cfg_.topic};
    auto err = consumer_->subscribe(topics);
    if (err != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error("KafkaConsumer subscribe: " +
                                 RdKafka::err2str(err));
    }

    LOG_INFO("KafkaConsumer: brokers=", cfg_.brokers,
             " topic=", cfg_.topic, " group=", cfg_.groupId);
}

KafkaConsumer::~KafkaConsumer() {
    if (consumer_) {
        consumer_->close();
        consumer_.reset();
    }
}

uint64_t KafkaConsumer::start(Handler handler) {
    if (!consumer_) return 0;
    uint64_t processed = 0;

    while (!stop_.load(std::memory_order_acquire)) {
        std::unique_ptr<RdKafka::Message> msg(
            consumer_->consume(cfg_.pollTimeoutMs));
        if (!msg) continue;

        switch (msg->err()) {
            case RdKafka::ERR__TIMED_OUT:
                // No messages in the polling window — fine.
                break;
            case RdKafka::ERR_NO_ERROR: {
                std::string_view key;
                if (msg->key()) key = *msg->key();
                std::string_view value(
                    static_cast<const char*>(msg->payload()),
                    msg->len());
                if (handler) handler(key, value);
                ++processed;
                break;
            }
            case RdKafka::ERR__PARTITION_EOF:
                // No more messages in this partition right now — normal.
                break;
            default:
                LOG_WARN("KafkaConsumer error: ", msg->errstr());
                break;
        }
    }

    LOG_INFO("KafkaConsumer: exiting after ", processed, " message(s)");
    return processed;
}

void KafkaConsumer::stop() {
    stop_.store(true, std::memory_order_release);
}

#else  // !HAVE_KAFKA stub

KafkaConsumer::KafkaConsumer(Config cfg) : cfg_(std::move(cfg)) {
    LOG_WARN("KafkaConsumer: built without librdkafka — consumer is inert");
}
KafkaConsumer::~KafkaConsumer() = default;
uint64_t KafkaConsumer::start(Handler) { return 0; }
void KafkaConsumer::stop() { stop_.store(true, std::memory_order_release); }

#endif
