#include "metrics/http_metrics_server.h"
#include "metrics/metrics.h"
#include "common/logger.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <stdexcept>
#include <string>

HttpMetricsServer::HttpMetricsServer(uint16_t port) : port_(port) {}

HttpMetricsServer::~HttpMetricsServer() {
    stop();
}

void HttpMetricsServer::start() {
    listenFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listenFd_ < 0) {
        throw std::runtime_error(std::string("metrics: socket(): ") + std::strerror(errno));
    }

    int yes = 1;
    ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);  // metrics are for local scraping
    addr.sin_port        = htons(port_);

    if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        int err = errno;
        ::close(listenFd_);
        listenFd_ = -1;
        throw std::runtime_error(
            "metrics: bind(127.0.0.1:" + std::to_string(port_) + "): " + std::strerror(err));
    }
    if (::listen(listenFd_, /*backlog*/ 8) < 0) {
        int err = errno;
        ::close(listenFd_);
        listenFd_ = -1;
        throw std::runtime_error(std::string("metrics: listen(): ") + std::strerror(err));
    }

    running_.store(true, std::memory_order_release);
    thread_ = std::thread([this] { run(); });
    LOG_INFO("Metrics server listening on 127.0.0.1:", port_, "/metrics");
}

void HttpMetricsServer::stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) return;

    // Break the accept() blocking call by closing the listening fd.  The
    // accept() in run() will return EBADF / ECONNABORTED and the thread
    // will exit cleanly.
    if (listenFd_ >= 0) {
        ::shutdown(listenFd_, SHUT_RDWR);
        ::close(listenFd_);
        listenFd_ = -1;
    }
    if (thread_.joinable()) thread_.join();
}

void HttpMetricsServer::run() {
    while (running_.load(std::memory_order_acquire)) {
        sockaddr_in peer{};
        socklen_t   len = sizeof(peer);
        int fd = ::accept(listenFd_, reinterpret_cast<sockaddr*>(&peer), &len);
        if (fd < 0) {
            if (!running_.load(std::memory_order_acquire)) return;
            if (errno == EINTR) continue;
            LOG_WARN("metrics: accept() err=", std::strerror(errno));
            continue;
        }
        handleClient(fd);
        ::close(fd);
    }
}

// Read up to 4KB or the end-of-headers marker, whichever comes first.
// That's plenty for any sane scrape request (we only look at the request
// line anyway).
static std::string readRequest(int fd) {
    std::string buf;
    buf.reserve(512);
    char tmp[1024];
    while (buf.size() < 4096) {
        ssize_t n = ::recv(fd, tmp, sizeof(tmp), 0);
        if (n <= 0) break;
        buf.append(tmp, static_cast<size_t>(n));
        if (buf.find("\r\n\r\n") != std::string::npos) break;
    }
    return buf;
}

static void sendAll(int fd, const std::string& data) {
    const char* p = data.data();
    size_t remaining = data.size();
    while (remaining > 0) {
        ssize_t n = ::send(fd, p, remaining, MSG_NOSIGNAL);
        if (n <= 0) return;  // client closed early; nothing to do
        p += n;
        remaining -= static_cast<size_t>(n);
    }
}

void HttpMetricsServer::handleClient(int fd) {
    std::string req = readRequest(fd);

    // We only care about the first line: "GET /path HTTP/1.1"
    // Anything else gets a 404 so misconfigured clients fail loud.
    bool wantsMetrics = (req.compare(0, 12, "GET /metrics") == 0);

    if (wantsMetrics) {
        std::string body = Metrics::instance().renderPrometheus();
        std::string response =
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
            "Content-Length: " + std::to_string(body.size()) + "\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body;
        sendAll(fd, response);
    } else {
        static const std::string notFound =
            "HTTP/1.1 404 Not Found\r\n"
            "Content-Length: 9\r\n"
            "Connection: close\r\n"
            "\r\n"
            "not found";
        sendAll(fd, notFound);
    }
}
