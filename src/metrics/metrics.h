#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

/// Process-wide metrics counters and gauges.
///
/// Designed to be hot-path cheap: each counter is a single std::atomic, and
/// render() composes a Prometheus-text body lazily (called only on scrape).
///
/// Gauges that are owned by another module (e.g. active sessions live in
/// SessionManager) are wired in via setSessionCountProvider() so this header
/// stays dependency-free — otherwise `net` → `metrics` → `session` → `net`
/// would form a link cycle.  When no provider is registered the sessions
/// gauge renders as 0.
class Metrics {
public:
    static Metrics& instance();

    // ---- Counters (monotonic) ----
    std::atomic<uint64_t> connectionsTotal{0};            // accepts
    std::atomic<uint64_t> messagesSentSingle{0};          // server-assigned ids
    std::atomic<uint64_t> messagesSentGroup{0};
    std::atomic<uint64_t> readReceiptsTotal{0};           // MsgRead events handled
    std::atomic<uint64_t> offlineQueuedTotal{0};          // LPUSH into offline:<uid>
    std::atomic<uint64_t> kafkaPublishedTotal{0};         // ChatEvent events sent
    std::atomic<uint64_t> backpressureDisconnectsTotal{0};// force-closed on buffer overflow
    std::atomic<uint64_t> retryAttemptsTotal{0};          // RetryTracker resends
    std::atomic<uint64_t> retryGaveUpTotal{0};            // RetryTracker giveUps (→ offline)

    // ---- Gauges ----
    std::atomic<int64_t>  connectionsCurrent{0};

    /// Register a callback that supplies the current authenticated-session
    /// count. Called once from main() before the metrics HTTP server starts.
    /// Passing nullptr clears it; the gauge then renders as 0.
    using SessionCountProvider = std::function<uint64_t()>;
    void setSessionCountProvider(SessionCountProvider p);

    /// Render metrics in Prometheus text exposition format.
    /// Caller owns the resulting string; no shared state is exposed.
    [[nodiscard]] std::string renderPrometheus() const;

private:
    Metrics() = default;
    ~Metrics() = default;
    Metrics(const Metrics&) = delete;
    Metrics& operator=(const Metrics&) = delete;

    // The provider is installed once from main() and invoked from the
    // metrics scrape thread.  A mutex guarantees the std::function read
    // sees a fully-published target regardless of TOCTOU.
    mutable std::mutex   providerMu_;
    SessionCountProvider sessionCountProvider_;
};
