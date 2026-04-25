#pragma once

#include "net/callbacks.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

class TcpConnection;

/// Represents a user session bound to a TcpConnection.
/// Uses weak_ptr to avoid circular reference with TcpConnection.
class Session {
public:
    using Clock     = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    Session(uint64_t userId, const TcpConnectionPtr& conn);

    [[nodiscard]] uint64_t userId()   const { return userId_; }
    [[nodiscard]] bool     isAuthed() const { return authed_; }
    [[nodiscard]] TimePoint createTime() const { return createTime_; }

    void setAuthed(bool v) { authed_ = v; }

    /// Get the connection (may return nullptr if connection is gone).
    [[nodiscard]] TcpConnectionPtr connection() const { return conn_.lock(); }

    /// Update last-active timestamp (thread-safe, uses atomic).
    void updateActivity() {
        lastActiveMs_.store(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                Clock::now().time_since_epoch()).count(),
            std::memory_order_relaxed);
    }

    [[nodiscard]] int64_t lastActiveMs() const {
        return lastActiveMs_.load(std::memory_order_relaxed);
    }

    /// Check if this session has been idle for more than `timeout`.
    [[nodiscard]] bool isIdle(std::chrono::milliseconds timeout) const {
        auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now().time_since_epoch()).count();
        return (nowMs - lastActiveMs()) > timeout.count();
    }

private:
    uint64_t                        userId_;
    std::weak_ptr<TcpConnection>    conn_;
    bool                            authed_ = false;
    TimePoint                       createTime_;
    std::atomic<int64_t>            lastActiveMs_;
};
