#include "session/session_manager.h"
#include "net/tcp_connection.h"
#include "common/logger.h"

SessionManager& SessionManager::instance() {
    static SessionManager mgr;
    return mgr;
}

std::shared_ptr<Session> SessionManager::addSession(
    uint64_t userId, const TcpConnectionPtr& conn)
{
    auto session = std::make_shared<Session>(userId, conn);

    {
        std::unique_lock lock(mutex_);

        // Kick old session for same userId if exists
        if (auto it = userSessions_.find(userId); it != userSessions_.end()) {
            auto oldSession = it->second;
            if (auto oldConn = oldSession->connection()) {
                LOG_WARN("Kicking old session for userId=", userId,
                         " conn=", oldConn->name());
                // Remove old fd mapping
                for (auto fit = fdSessions_.begin(); fit != fdSessions_.end(); ++fit) {
                    if (fit->second == oldSession) {
                        fdSessions_.erase(fit);
                        break;
                    }
                }
                oldConn->forceClose();
            }
            userSessions_.erase(it);
        }

        userSessions_[userId] = session;
    }

    LOG_INFO("Session added: userId=", userId);
    return session;
}

void SessionManager::removeSession(uint64_t userId) {
    std::unique_lock lock(mutex_);

    auto it = userSessions_.find(userId);
    if (it == userSessions_.end()) return;

    auto session = it->second;
    userSessions_.erase(it);

    // Remove fd mapping
    for (auto fit = fdSessions_.begin(); fit != fdSessions_.end(); ++fit) {
        if (fit->second == session) {
            fdSessions_.erase(fit);
            break;
        }
    }

    LOG_INFO("Session removed: userId=", userId);
}

void SessionManager::removeSessionByFd(int fd) {
    std::unique_lock lock(mutex_);

    auto fit = fdSessions_.find(fd);
    if (fit == fdSessions_.end()) return;

    auto session = fit->second;
    uint64_t uid = session->userId();
    fdSessions_.erase(fit);
    userSessions_.erase(uid);

    LOG_INFO("Session removed by fd=", fd, " userId=", uid);
}

std::shared_ptr<Session> SessionManager::getSession(uint64_t userId) const {
    std::shared_lock lock(mutex_);
    auto it = userSessions_.find(userId);
    return (it != userSessions_.end()) ? it->second : nullptr;
}

std::shared_ptr<Session> SessionManager::getSessionByFd(int fd) const {
    std::shared_lock lock(mutex_);
    auto it = fdSessions_.find(fd);
    return (it != fdSessions_.end()) ? it->second : nullptr;
}

std::vector<std::shared_ptr<Session>> SessionManager::getIdleSessions(
    std::chrono::milliseconds timeout) const
{
    std::shared_lock lock(mutex_);
    std::vector<std::shared_ptr<Session>> result;

    for (const auto& [uid, session] : userSessions_) {
        if (session->isIdle(timeout)) {
            result.push_back(session);
        }
    }
    return result;
}

std::vector<uint64_t> SessionManager::getAllUserIds() const {
    std::shared_lock lock(mutex_);
    std::vector<uint64_t> out;
    out.reserve(userSessions_.size());
    for (const auto& [uid, _session] : userSessions_) {
        out.push_back(uid);
    }
    return out;
}

size_t SessionManager::sessionCount() const {
    std::shared_lock lock(mutex_);
    return userSessions_.size();
}
