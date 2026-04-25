#include "metrics/metrics.h"

#include <sstream>

Metrics& Metrics::instance() {
    static Metrics m;
    return m;
}

void Metrics::setSessionCountProvider(SessionCountProvider p) {
    std::lock_guard<std::mutex> lk(providerMu_);
    sessionCountProvider_ = std::move(p);
}

std::string Metrics::renderPrometheus() const {
    // One pass, Prometheus text exposition format:
    //   # HELP <name> <description>
    //   # TYPE <name> counter|gauge
    //   <name> <value>
    //
    // Snapshot every atomic once so the body is internally consistent for
    // this single scrape.  We deliberately don't take a lock — counters are
    // eventually consistent and that's fine for /metrics.
    std::ostringstream os;

    auto writeCounter = [&](const char* name, const char* help, uint64_t v) {
        os << "# HELP " << name << ' ' << help << "\n"
           << "# TYPE " << name << " counter\n"
           << name << ' ' << v << "\n";
    };
    auto writeGauge = [&](const char* name, const char* help, int64_t v) {
        os << "# HELP " << name << ' ' << help << "\n"
           << "# TYPE " << name << " gauge\n"
           << name << ' ' << v << "\n";
    };

    writeCounter("im_connections_total",
                 "Total number of accepted TCP connections.",
                 connectionsTotal.load(std::memory_order_relaxed));
    writeCounter("im_messages_sent_single_total",
                 "Total number of single-chat messages assigned a server id.",
                 messagesSentSingle.load(std::memory_order_relaxed));
    writeCounter("im_messages_sent_group_total",
                 "Total number of group-chat messages assigned a server id.",
                 messagesSentGroup.load(std::memory_order_relaxed));
    writeCounter("im_read_receipts_total",
                 "Total number of MsgRead events handled by the server.",
                 readReceiptsTotal.load(std::memory_order_relaxed));
    writeCounter("im_offline_queued_total",
                 "Total number of entries LPUSH'd into a per-user offline queue.",
                 offlineQueuedTotal.load(std::memory_order_relaxed));
    writeCounter("im_kafka_published_total",
                 "Total number of ChatEvent records published to Kafka.",
                 kafkaPublishedTotal.load(std::memory_order_relaxed));
    writeCounter("im_backpressure_disconnects_total",
                 "Connections force-closed because their send buffer exceeded the high-water mark.",
                 backpressureDisconnectsTotal.load(std::memory_order_relaxed));
    writeCounter("im_retry_attempts_total",
                 "Total number of retry resends issued by RetryTracker while "
                 "waiting for a 'delivered' ack.",
                 retryAttemptsTotal.load(std::memory_order_relaxed));
    writeCounter("im_retry_gave_up_total",
                 "Total number of messages whose retries exhausted and were "
                 "pushed to the offline queue instead.",
                 retryGaveUpTotal.load(std::memory_order_relaxed));

    writeGauge("im_connections_current",
               "Number of currently active TCP connections.",
               connectionsCurrent.load(std::memory_order_relaxed));

    // Snapshot the provider under the mutex so we never invoke a half-written
    // std::function if someone ever re-installs it mid-scrape.
    SessionCountProvider provider;
    {
        std::lock_guard<std::mutex> lk(providerMu_);
        provider = sessionCountProvider_;
    }
    int64_t sessions = 0;
    if (provider) {
        sessions = static_cast<int64_t>(provider());
    }
    writeGauge("im_sessions_current",
               "Number of currently authenticated sessions.",
               sessions);

    return os.str();
}
