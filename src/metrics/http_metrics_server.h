#pragma once

#include <atomic>
#include <cstdint>
#include <thread>

/// Tiny blocking-accept HTTP server that serves Prometheus-text metrics
/// from the Metrics singleton.  Intentionally self-contained so it doesn't
/// share an EventLoop with the chat traffic — scrapes are cheap and
/// infrequent (tens of seconds apart) and we want them isolated from
/// application hot paths.
///
/// Supports exactly two routes:
///   GET /metrics  → 200 text/plain; Prometheus body
///   anything else → 404
///
/// The server is intentionally single-threaded: it serialises each scrape
/// request, which is fine because Prometheus only ever has one outstanding
/// request per instance.
class HttpMetricsServer {
public:
    explicit HttpMetricsServer(uint16_t port);
    ~HttpMetricsServer();

    HttpMetricsServer(const HttpMetricsServer&) = delete;
    HttpMetricsServer& operator=(const HttpMetricsServer&) = delete;

    /// Bind, listen, and spawn the accept thread.  Throws std::runtime_error
    /// if the socket cannot be bound (e.g. port already in use).
    void start();

    /// Stop the accept thread and close the listening socket.  Idempotent.
    void stop();

private:
    void run();
    static void handleClient(int fd);

    uint16_t          port_;
    int               listenFd_{-1};
    std::atomic<bool> running_{false};
    std::thread       thread_;
};
