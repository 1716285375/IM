#include "auth/auth_handler.h"
#include "db/mysql_pool.h"
#include "cache/redis_client.h"
#include "codec/codec.h"
#include "net/tcp_connection.h"
#include "session/session.h"
#include "offline/offline_handler.h"
#include "common/logger.h"
#include "proto/im_message.pb.h"

#include <chrono>
#include <random>
#include <sstream>
#include <iomanip>

// ---- Static members ----
std::shared_ptr<MysqlPool>   AuthHandler::db_;
std::shared_ptr<RedisClient> AuthHandler::redis_;

void AuthHandler::init(std::shared_ptr<MysqlPool>   db,
                       std::shared_ptr<RedisClient>  redis)
{
    db_    = std::move(db);
    redis_ = std::move(redis);
}

// ---- Token helpers ----

static std::string generateToken() {
    std::random_device rd;
    std::mt19937_64 gen(rd());
    std::uniform_int_distribution<uint64_t> dis;

    std::ostringstream oss;
    oss << std::hex << std::setfill('0')
        << std::setw(16) << dis(gen)
        << std::setw(16) << dis(gen);
    return oss.str();
}

std::string AuthHandler::issueToken(uint64_t uid) {
    std::string token = generateToken();
    std::string key   = "token:" + token;
    redis_->setex(key, 7200, std::to_string(uid));
    return token;
}

bool AuthHandler::validateToken(const std::string& token, uint64_t& outUid) {
    auto val = redis_->get("token:" + token);
    if (!val) return false;
    try {
        outUid = std::stoull(*val);
        return true;
    } catch (...) {
        return false;
    }
}

bool AuthHandler::verifyCredentials(const std::string& username,
                                    const std::string& password,
                                    uint64_t& outUid)
{
    if (!db_) return false;
    ScopedConn conn(*db_);
    if (!conn.valid()) return false;

    std::string safeUser = conn->escape(username);
    std::string safePass = conn->escape(password);

    // NOTE: In production use bcrypt; here we use plain comparison
    // to keep the example dependency-free.
    std::string sql = "SELECT uid FROM t_user WHERE username='"
                    + safeUser + "' AND password='"
                    + safePass + "' AND status=1 LIMIT 1";

    auto* res = conn->queryResult(sql);
    if (!res) return false;

    MYSQL_ROW row = ::mysql_fetch_row(res);
    bool ok = (row != nullptr);
    if (ok) outUid = std::stoull(row[0]);
    ::mysql_free_result(res);
    return ok;
}

// ---- Handler implementations ----

void AuthHandler::onLoginReq(const TcpConnectionPtr& conn,
                              uint32_t seqId,
                              std::string_view body)
{
    im::LoginReq req;
    if (!req.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
        LOG_WARN("AuthHandler: bad LoginReq proto from [", conn->name(), "]");
        return;
    }
    const std::string& username = req.username();
    // Token takes precedence over password when both are set.
    const std::string credential =
        !req.token().empty() ? req.token() : req.password();

    uint64_t uid = 0;
    bool ok = false;
    std::string newToken;
    std::string reason;

    // Try token first, then password
    if (!credential.empty() && validateToken(credential, uid)) {
        ok = true;
        LOG_INFO("AuthHandler: token login ok uid=", uid,
                 " conn=[", conn->name(), "]");
    } else if (!db_) {
        // No DB configured — accept any login for testing
        uid = std::hash<std::string>{}(username) & 0xFFFFFFFF;
        newToken = issueToken(uid);
        ok = true;
        LOG_WARN("AuthHandler: no DB — test login uid=", uid);
    } else {
        ok = verifyCredentials(username, credential, uid);
        if (ok) {
            newToken = issueToken(uid);
            LOG_INFO("AuthHandler: password login ok uid=", uid,
                     " conn=[", conn->name(), "]");
        } else {
            reason = "invalid credentials";
            LOG_WARN("AuthHandler: login failed for username=", username);
        }
    }

    // Build LoginRsp
    im::LoginRsp rsp;
    rsp.set_success(ok);
    rsp.set_uid(ok ? uid : 0);
    rsp.set_token(newToken);
    rsp.set_reason(reason);
    std::string rspBytes;
    (void)rsp.SerializeToString(&rspBytes);

    if (ok) {
        // Bind session + mark online in Redis
        auto session = SessionManager::instance().addSession(uid, conn);
        session->setAuthed(true);
        conn->setContext(session);
        redis_->sadd("online_users", std::to_string(uid));
        redis_->hset("user_status:" + std::to_string(uid),
                     "status", "online");
    }

    conn->send(Codec::encodeToString(2, seqId, rspBytes));

    if (ok) {
        // Auto-flush any offline messages queued while this user was away.
        size_t flushed = OfflineHandler::flushForUser(conn, uid);
        if (flushed > 0) {
            LOG_INFO("AuthHandler: flushed ", flushed,
                     " offline msg(s) to uid=", uid);
        }
    }
}

void AuthHandler::onLogoutReq(const TcpConnectionPtr& conn,
                               uint32_t seqId,
                               std::string_view /*body*/)
{
    if (!conn->getContext().has_value()) return;

    try {
        auto session = std::any_cast<std::shared_ptr<Session>>(
            conn->getContext());

        uint64_t uid = session->userId();
        SessionManager::instance().removeSession(uid);
        redis_->srem("online_users", std::to_string(uid));
        redis_->del("user_status:" + std::to_string(uid));

        LOG_INFO("AuthHandler: logout uid=", uid);

        // ACK the logout
        conn->send(Codec::encodeToString(2, seqId, "logout:ok"));
        conn->shutdown();
    } catch (...) {}
}

void AuthHandler::onHeartbeat(const TcpConnectionPtr& conn,
                               uint32_t /*seqId*/,
                               std::string_view /*body*/)
{
    if (!conn->getContext().has_value()) return;
    try {
        auto session = std::any_cast<std::shared_ptr<Session>>(
            conn->getContext());
        session->updateActivity();
        LOG_DEBUG("Heartbeat: uid=", session->userId());
    } catch (...) {}
}
