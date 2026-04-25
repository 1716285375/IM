#include "cache/redis_client.h"
#include "common/logger.h"

#include <cstdarg>
#include <stdexcept>

RedisClient::RedisClient(Config cfg) : cfg_(std::move(cfg)) {
    if (!reconnect()) {
        throw std::runtime_error("RedisClient: cannot connect to " +
                                 cfg_.host + ":" +
                                 std::to_string(cfg_.port));
    }
}

RedisClient::~RedisClient() {
    if (ctx_) {
        redisFree(ctx_);
        ctx_ = nullptr;
    }
}

// Internal: caller already holds mu_.
bool RedisClient::reconnectLocked() {
    if (ctx_) { redisFree(ctx_); ctx_ = nullptr; }

    struct timeval tv{};
    tv.tv_sec  = cfg_.connectTimeoutMs / 1000;
    tv.tv_usec = (cfg_.connectTimeoutMs % 1000) * 1000;

    ctx_ = redisConnectWithTimeout(cfg_.host.c_str(), cfg_.port, tv);
    if (!ctx_ || ctx_->err) {
        LOG_ERROR("Redis connect failed: ",
                  ctx_ ? ctx_->errstr : "allocation error");
        if (ctx_) { redisFree(ctx_); ctx_ = nullptr; }
        return false;
    }
    LOG_INFO("Redis connected to ", cfg_.host, ":", cfg_.port);
    return true;
}

// Public: acquire lock, then delegate to reconnectLocked().
bool RedisClient::reconnect() {
    std::lock_guard<std::mutex> lk(mu_);
    return reconnectLocked();
}

// --- private helpers ---

std::unique_ptr<redisReply, decltype(&freeReplyObject)>
RedisClient::command(const char* fmt, ...) {
    std::lock_guard<std::mutex> lk(mu_);

    va_list args;
    va_start(args, fmt);
    auto* raw = static_cast<redisReply*>(redisvCommand(ctx_, fmt, args));
    va_end(args);

    if (!raw) {
        LOG_WARN("Redis command error (null reply) — reconnecting");
        reconnectLocked();   // already holds mu_; use the lock-free variant
    }
    return { raw, freeReplyObject };
}

bool RedisClient::checkReply(redisReply* reply, const char* op) {
    if (!reply) {
        LOG_ERROR("Redis [", op, "] null reply");
        return false;
    }
    if (reply->type == REDIS_REPLY_ERROR) {
        LOG_ERROR("Redis [", op, "] error: ", reply->str);
        return false;
    }
    return true;
}

// --- string ---

bool RedisClient::set(const std::string& key, const std::string& value) {
    auto r = command("SET %s %s", key.c_str(), value.c_str());
    return checkReply(r.get(), "SET");
}

bool RedisClient::setex(const std::string& key, int ttl,
                        const std::string& value) {
    auto r = command("SETEX %s %d %s", key.c_str(), ttl, value.c_str());
    return checkReply(r.get(), "SETEX");
}

std::optional<std::string> RedisClient::get(const std::string& key) {
    auto r = command("GET %s", key.c_str());
    if (!r || r->type == REDIS_REPLY_NIL) return std::nullopt;
    if (r->type == REDIS_REPLY_STRING)
        return std::string(r->str, r->len);
    return std::nullopt;
}

bool RedisClient::del(const std::string& key) {
    auto r = command("DEL %s", key.c_str());
    return checkReply(r.get(), "DEL");
}

bool RedisClient::exists(const std::string& key) {
    auto r = command("EXISTS %s", key.c_str());
    if (!r || r->type != REDIS_REPLY_INTEGER) return false;
    return r->integer > 0;
}

// --- hash ---

bool RedisClient::hset(const std::string& key, const std::string& field,
                       const std::string& value) {
    auto r = command("HSET %s %s %s", key.c_str(), field.c_str(), value.c_str());
    return checkReply(r.get(), "HSET");
}

std::optional<std::string> RedisClient::hget(const std::string& key,
                                              const std::string& field) {
    auto r = command("HGET %s %s", key.c_str(), field.c_str());
    if (!r || r->type == REDIS_REPLY_NIL) return std::nullopt;
    if (r->type == REDIS_REPLY_STRING)
        return std::string(r->str, r->len);
    return std::nullopt;
}

bool RedisClient::hdel(const std::string& key, const std::string& field) {
    auto r = command("HDEL %s %s", key.c_str(), field.c_str());
    return checkReply(r.get(), "HDEL");
}

// --- set ---

bool RedisClient::sadd(const std::string& key, const std::string& member) {
    auto r = command("SADD %s %s", key.c_str(), member.c_str());
    return checkReply(r.get(), "SADD");
}

bool RedisClient::srem(const std::string& key, const std::string& member) {
    auto r = command("SREM %s %s", key.c_str(), member.c_str());
    return checkReply(r.get(), "SREM");
}

bool RedisClient::sismember(const std::string& key,
                             const std::string& member) {
    auto r = command("SISMEMBER %s %s", key.c_str(), member.c_str());
    if (!r || r->type != REDIS_REPLY_INTEGER) return false;
    return r->integer == 1;
}

std::vector<std::string> RedisClient::smembers(const std::string& key) {
    auto r = command("SMEMBERS %s", key.c_str());
    std::vector<std::string> result;
    if (!r || r->type != REDIS_REPLY_ARRAY) return result;
    for (size_t i = 0; i < r->elements; ++i) {
        if (r->element[i]->type == REDIS_REPLY_STRING) {
            result.emplace_back(r->element[i]->str, r->element[i]->len);
        }
    }
    return result;
}

// --- list ---

long long RedisClient::lpush(const std::string& key, const std::string& value) {
    auto r = command("LPUSH %s %s", key.c_str(), value.c_str());
    if (!r || r->type != REDIS_REPLY_INTEGER) return -1;
    return r->integer;
}

std::optional<std::string> RedisClient::rpop(const std::string& key) {
    auto r = command("RPOP %s", key.c_str());
    if (!r || r->type == REDIS_REPLY_NIL) return std::nullopt;
    if (r->type == REDIS_REPLY_STRING)
        return std::string(r->str, r->len);
    return std::nullopt;
}

std::vector<std::string> RedisClient::lrange(const std::string& key,
                                              long long start,
                                              long long stop) {
    auto r = command("LRANGE %s %lld %lld", key.c_str(), start, stop);
    std::vector<std::string> result;
    if (!r || r->type != REDIS_REPLY_ARRAY) return result;
    for (size_t i = 0; i < r->elements; ++i) {
        if (r->element[i]->type == REDIS_REPLY_STRING) {
            result.emplace_back(r->element[i]->str, r->element[i]->len);
        }
    }
    return result;
}

long long RedisClient::llen(const std::string& key) {
    auto r = command("LLEN %s", key.c_str());
    if (!r || r->type != REDIS_REPLY_INTEGER) return 0;
    return r->integer;
}

long long RedisClient::incr(const std::string& key) {
    auto r = command("INCR %s", key.c_str());
    if (!r || r->type != REDIS_REPLY_INTEGER) return -1;
    return r->integer;
}
