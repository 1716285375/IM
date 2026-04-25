#pragma once

#include "session/session.h"
#include "net/callbacks.h"

#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

/// Thread-safe session manager.
/// Maps userId -> Session and fd -> Session for O(1) lookup.
class SessionManager {
public:
    static SessionManager& instance();

    /// Bind a user to a connection. Returns the new Session.
    std::shared_ptr<Session> addSession(uint64_t userId,
                                        const TcpConnectionPtr& conn);

    /// Remove session by userId.
    void removeSession(uint64_t userId);

    /// Remove session by fd (called on connection close).
    void removeSessionByFd(int fd);

    /// Lookup session by userId.
    [[nodiscard]] std::shared_ptr<Session> getSession(uint64_t userId) const;

    /// Lookup session by fd.
    [[nodiscard]] std::shared_ptr<Session> getSessionByFd(int fd) const;

    /// Scan all sessions and return those idle beyond `timeout`.
    [[nodiscard]] std::vector<std::shared_ptr<Session>>
        getIdleSessions(std::chrono::milliseconds timeout) const;

    /// Snapshot every currently bound user ID. Useful on shutdown to flag
    /// each user offline in Redis without locking out the add/remove paths
    /// for the full duration of the teardown.
    [[nodiscard]] std::vector<uint64_t> getAllUserIds() const;

    [[nodiscard]] size_t sessionCount() const;

private:
    SessionManager() = default;
    ~SessionManager() = default;
    SessionManager(const SessionManager&) = delete;
    SessionManager& operator=(const SessionManager&) = delete;

    mutable std::shared_mutex mutex_;
    std::unordered_map<uint64_t, std::shared_ptr<Session>> userSessions_;
    std::unordered_map<int,      std::shared_ptr<Session>> fdSessions_;
};
