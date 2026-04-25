#pragma once

#include "net/callbacks.h"
#include "session/session_manager.h"

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

class MysqlPool;
class RedisClient;

/// Handles LOGIN_REQ / LOGOUT_REQ frames.
/// Registration:
///   MessageDispatcher::instance().registerHandler(
///       LOGIN_REQ, AuthHandler::onLoginReq);
class AuthHandler {
public:
    /// Must be called once at startup before any I/O.
    static void init(std::shared_ptr<MysqlPool>   db,
                     std::shared_ptr<RedisClient>  redis);

    /// Handler for LOGIN_REQ frames.
    static void onLoginReq(const TcpConnectionPtr& conn,
                           uint32_t seqId,
                           std::string_view body);

    /// Handler for LOGOUT_REQ frames.
    static void onLogoutReq(const TcpConnectionPtr& conn,
                            uint32_t seqId,
                            std::string_view body);

    /// Handler for HEARTBEAT frames — updates session activity.
    static void onHeartbeat(const TcpConnectionPtr& conn,
                            uint32_t seqId,
                            std::string_view body);

private:
    /// Look up a user in MySQL by username. Returns uid on success.
    static bool verifyCredentials(const std::string& username,
                                  const std::string& password,
                                  uint64_t& outUid);

    /// Generate a random token and store it in Redis (TTL = 7200s).
    static std::string issueToken(uint64_t uid);

    /// Validate a token from Redis. Returns uid on success.
    static bool validateToken(const std::string& token, uint64_t& outUid);

    static std::shared_ptr<MysqlPool>   db_;
    static std::shared_ptr<RedisClient> redis_;
};
