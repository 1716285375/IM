#pragma once

#include <hiredis/hiredis.h>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

/// RAII Redis client backed by hiredis.
/// Wraps a single redisContext with automatic reconnect on errors.
/// For high-concurrency use, wrap in a pool the same way as MysqlPool.
class RedisClient {
public:
    struct Config {
        std::string host{"127.0.0.1"};
        int         port{6379};
        int         connectTimeoutMs{3000};
    };

    explicit RedisClient(Config cfg);
    ~RedisClient();

    RedisClient(const RedisClient&) = delete;
    RedisClient& operator=(const RedisClient&) = delete;

    // --- string ---
    bool set(const std::string& key, const std::string& value);
    bool setex(const std::string& key, int ttlSeconds, const std::string& value);
    [[nodiscard]] std::optional<std::string> get(const std::string& key);
    bool del(const std::string& key);
    bool exists(const std::string& key);

    // --- hash ---
    bool hset(const std::string& key, const std::string& field,
              const std::string& value);
    [[nodiscard]] std::optional<std::string> hget(const std::string& key,
                                                   const std::string& field);
    bool hdel(const std::string& key, const std::string& field);

    // --- set ---
    bool sadd(const std::string& key, const std::string& member);
    bool srem(const std::string& key, const std::string& member);
    [[nodiscard]] bool sismember(const std::string& key,
                                  const std::string& member);
    [[nodiscard]] std::vector<std::string> smembers(const std::string& key);

    // --- list (used for offline message queue) ---
    /// LPUSH key value — push to head; returns new length, or -1 on error.
    long long lpush(const std::string& key, const std::string& value);
    /// RPOP key — pop from tail; returns the value (or nullopt if empty).
    [[nodiscard]] std::optional<std::string> rpop(const std::string& key);
    /// LRANGE key start stop — return elements in [start, stop].
    [[nodiscard]] std::vector<std::string> lrange(const std::string& key,
                                                   long long start,
                                                   long long stop);
    /// LLEN key — current length, or 0 on error.
    [[nodiscard]] long long llen(const std::string& key);

    /// INCR key — atomic increment, returns new value (or -1 on error).
    long long incr(const std::string& key);

    /// Reconnect if the connection was lost. Thread-safe.
    bool reconnect();
    [[nodiscard]] bool isConnected() const {
        std::lock_guard<std::mutex> lk(mu_);
        return ctx_ != nullptr;
    }

private:
    /// Execute a command and return the reply (nullptr on error).
    /// Caller must NOT hold mu_.
    std::unique_ptr<redisReply, decltype(&freeReplyObject)>
    command(const char* fmt, ...);

    bool checkReply(redisReply* reply, const char* op);

    /// Same as reconnect() but caller already holds mu_.
    bool reconnectLocked();

    Config            cfg_;
    redisContext*     ctx_ = nullptr;
    mutable std::mutex mu_;   // serialises all hiredis ctx_ access
};
