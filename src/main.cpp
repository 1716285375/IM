#include "common/logger.h"
#include "common/config.h"
#include "net/event_loop.h"
#include "net/tcp_server.h"
#include "net/tcp_connection.h"
#include "net/buffer.h"
#include "net/inet_address.h"
#include "codec/codec.h"
#include "codec/message_dispatcher.h"
#include "session/session.h"
#include "session/session_manager.h"
#include "auth/auth_handler.h"
#include "chat/chat_handler.h"
#include "chat/retry_tracker.h"
#include "offline/offline_handler.h"
#include "proto/im_message.pb.h"
#include "db/mysql_pool.h"
#include "cache/redis_client.h"
#include "mq/kafka_producer.h"
#include "metrics/metrics.h"
#include "metrics/http_metrics_server.h"

#include <atomic>
#include <chrono>
#include <csignal>
#include <memory>

using namespace std::chrono_literals;

// Message type IDs (mirrors im_message.proto MsgType enum)
enum MsgType : uint16_t {
    kLoginReq        = 1,
    kLoginRsp        = 2,
    kLogoutReq       = 3,
    kHeartbeat       = 4,
    kSingleChat      = 10,
    kGroupChat       = 11,
    kMsgAck          = 20,
    kMsgRead         = 21,
    kPullOfflineReq  = 30,
    kPullOfflineRsp  = 31,
};

// ---- Signal-driven clean shutdown ----
// The main EventLoop pointer is published here so the SIGINT/SIGTERM handler
// can post a quit() into the reactor thread. We keep this async-signal-safe
// by only touching an atomic pointer and calling EventLoop::quit, which
// wakes the loop via the existing eventfd.
static std::atomic<EventLoop*> g_mainLoop{nullptr};

static void handleSignal(int sig) {
    if (auto* loop = g_mainLoop.load(std::memory_order_acquire)) {
        // quit() is safe to call from a signal handler: it just flips a flag
        // and writes 1 byte to the wakeup fd.
        loop->quit();
    }
    // If the loop has already exited we'll just fall through — libc will
    // re-deliver the signal on next press and the default action kills us.
    (void)sig;
}

int main(int argc, char** argv) {
    const char* configPath = (argc > 1) ? argv[1] : "config.json";

    // ---- Config ----
    Config::instance().load(configPath);
    Logger::instance().setLogFile(
        Config::instance().get<std::string>("log.file"));
    Logger::instance().setLevel(LogLevel::DEBUG);

    auto port      = Config::instance().get<uint16_t>("server.port");
    auto threadNum = Config::instance().get<int>("server.thread_num");

    // ---- DB / Cache ----
    std::shared_ptr<MysqlPool>   db;
    std::shared_ptr<RedisClient> redis;

    try {
        MysqlPool::Config dbCfg;
        dbCfg.host     = Config::instance().get<std::string>("mysql.host");
        dbCfg.port     = Config::instance().get<uint16_t>("mysql.port");
        dbCfg.user     = Config::instance().get<std::string>("mysql.user");
        dbCfg.password = Config::instance().get<std::string>("mysql.password");
        dbCfg.database = Config::instance().get<std::string>("mysql.database");
        dbCfg.poolSize = Config::instance().get<int>("mysql.pool_size");
        db = std::make_shared<MysqlPool>(dbCfg);
    } catch (const std::exception& e) {
        LOG_WARN("MySQL not available (", e.what(), ") — running without DB");
    }

    try {
        RedisClient::Config redisCfg;
        redisCfg.host = Config::instance().get<std::string>("redis.host");
        redisCfg.port = Config::instance().get<int>("redis.port");
        redis = std::make_shared<RedisClient>(redisCfg);
    } catch (const std::exception& e) {
        LOG_WARN("Redis not available (", e.what(), ") — running without cache");
    }

    // ---- Kafka (optional) ----
    std::shared_ptr<KafkaProducer> kafka;
    try {
        KafkaProducer::Config kcfg;
        kcfg.brokers = Config::instance().get<std::string>("kafka.brokers");
        kcfg.topic   = Config::instance().get<std::string>("kafka.topic");
        kafka = std::make_shared<KafkaProducer>(kcfg);
    } catch (const std::exception& e) {
        LOG_WARN("Kafka not available (", e.what(), ") — running without mq");
    }

    AuthHandler::init(db, redis);
    ChatHandler::init(db, redis, kafka);
    OfflineHandler::init(redis);

    // Retry tracker — wire the Redis fallback store now; the live send +
    // failed-ack notify hooks are installed further below, once the
    // TcpServer + Codec are built so we can route frames to sessions.
    RetryTracker::instance().init(redis);

    // ---- Message dispatcher ----
    auto& disp = MessageDispatcher::instance();
    disp.registerHandler(kLoginReq,       AuthHandler::onLoginReq);
    disp.registerHandler(kLogoutReq,      AuthHandler::onLogoutReq);
    disp.registerHandler(kHeartbeat,      AuthHandler::onHeartbeat);
    disp.registerHandler(kSingleChat,     ChatHandler::onSingleChat);
    disp.registerHandler(kGroupChat,      ChatHandler::onGroupChat);
    disp.registerHandler(kMsgAck,         ChatHandler::onMsgAck);
    disp.registerHandler(kMsgRead,        ChatHandler::onMsgRead);
    disp.registerHandler(kPullOfflineReq, OfflineHandler::onPullOfflineReq);

    // ---- Codec ----
    Codec codec([&disp](const TcpConnectionPtr& conn,
                         uint16_t type, uint32_t seq,
                         std::string_view body) {
        disp.dispatch(conn, type, seq, body);
    });

    // ---- TCP Server ----
    EventLoop mainLoop;
    TcpServer server(&mainLoop, InetAddress(port), "im-server");
    server.setThreadNum(threadNum);

    server.setConnectionCallback([](const TcpConnectionPtr& conn) {
        if (conn->connected()) {
            Metrics::instance().connectionsTotal.fetch_add(
                1, std::memory_order_relaxed);
            Metrics::instance().connectionsCurrent.fetch_add(
                1, std::memory_order_relaxed);
            LOG_INFO("Connection UP: ", conn->peerAddress().toIpPort(),
                     " [", conn->name(), "]");
        } else {
            Metrics::instance().connectionsCurrent.fetch_sub(
                1, std::memory_order_relaxed);
            LOG_INFO("Connection DOWN: ", conn->peerAddress().toIpPort(),
                     " [", conn->name(), "]");
            // Clean up session on disconnect
            if (conn->getContext().has_value()) {
                try {
                    auto session = std::any_cast<std::shared_ptr<Session>>(
                        conn->getContext());
                    SessionManager::instance().removeSession(session->userId());
                } catch (...) {}
            }
        }
    });

    server.setMessageCallback(
        [&codec](const TcpConnectionPtr& conn, Buffer& buf) {
            codec.onMessage(conn, buf);
        });

    server.start();

    // ---- Metrics HTTP server (optional — off when metrics_port == 0) ----
    // Runs on 127.0.0.1:<metrics_port> with a single GET /metrics endpoint.
    // Kept on its own thread so Prometheus scrapes never contend with the
    // chat reactor.
    //
    // Wire the session count provider before starting the scrape server so
    // the first scrape already sees a live gauge.  The metrics library
    // deliberately doesn't link to `session` (it would create a
    // net→metrics→session→net cycle), so the main binary is the only
    // place that knows about both.
    Metrics::instance().setSessionCountProvider([] {
        return static_cast<uint64_t>(SessionManager::instance().sessionCount());
    });

    std::unique_ptr<HttpMetricsServer> metrics;
    uint16_t metricsPort = Config::instance().get<uint16_t>(
        "server.metrics_port", uint16_t{0});
    if (metricsPort != 0) {
        try {
            metrics = std::make_unique<HttpMetricsServer>(metricsPort);
            metrics->start();
        } catch (const std::exception& e) {
            LOG_WARN("Metrics server disabled: ", e.what());
            metrics.reset();
        }
    }

    // ---- Retry tracker wiring ----
    // The tracker keeps pending single-chat deliveries until the receiver
    // replies with MsgAck(status="delivered"). It needs two live hooks:
    //   * SendFn: "push this encoded frame to to_uid" — resolves the
    //     current TcpConnection via SessionManager; returns false if the
    //     recipient went offline between track() and sweep().
    //   * NotifyFailedFn: "tell from_uid we've given up on msg_id" —
    //     sends a MsgAck(status="failed") over the sender's live session;
    //     silently drops if the sender themselves went offline.
    RetryTracker::instance().setSendFn(
        [](uint64_t toUid, const std::string& frame) {
            auto s = SessionManager::instance().getSession(toUid);
            if (!s) return false;
            auto c = s->connection();
            if (!c || !c->connected()) return false;
            c->send(frame);
            return true;
        });
    RetryTracker::instance().setNotifyFailedFn(
        [](uint64_t fromUid, uint64_t msgId, const std::string& clientMsgId) {
            auto s = SessionManager::instance().getSession(fromUid);
            if (!s) return;
            auto c = s->connection();
            if (!c || !c->connected()) return;
            im::MsgAck ack;
            ack.set_msg_id(msgId);
            ack.set_from_uid(fromUid);
            ack.set_client_msg_id(clientMsgId);
            ack.set_status("failed");
            std::string bytes;
            (void)ack.SerializeToString(&bytes);
            c->send(Codec::encodeToString(kMsgAck, 0, bytes));
        });

    // Drive RetryTracker::sweep() from the main loop thread. 500 ms is
    // the finest backoff step — any faster wastes CPU on idle sweeps,
    // any slower and the first retry misses its 500 ms deadline.
    mainLoop.runEvery(500ms, [] {
        RetryTracker::instance().sweep();
    });

    // ---- Heartbeat scanner (every 10s, idle timeout = 90s) ----
    mainLoop.runEvery(10s, [redis] {
        auto idle = SessionManager::instance().getIdleSessions(90000ms);
        for (const auto& s : idle) {
            if (auto conn = s->connection()) {
                LOG_WARN("Heartbeat timeout uid=", s->userId(),
                         " conn=", conn->name());
                if (redis) {
                    redis->srem("online_users", std::to_string(s->userId()));
                    redis->del("user_status:" + std::to_string(s->userId()));
                }
                conn->forceClose();
            }
            SessionManager::instance().removeSession(s->userId());
        }
        LOG_DEBUG("Heartbeat: ", SessionManager::instance().sessionCount(),
                  " active session(s)");
    });

    LOG_INFO("im-server started: port=", port,
             " threads=", threadNum,
             " db=", db ? "ok" : "off",
             " redis=", redis ? "ok" : "off",
             " kafka=", kafka ? "ok" : "off");

    // ---- Install signal handlers for clean shutdown ----
    // Publish the loop pointer first so the handler has something to do if
    // a signal arrives between sigaction() and loop().
    g_mainLoop.store(&mainLoop, std::memory_order_release);
    struct sigaction sa {};
    sa.sa_handler = handleSignal;
    sigemptyset(&sa.sa_mask);
    // Don't set SA_RESTART — we want blocking syscalls (epoll_wait) to
    // return EINTR so the loop can re-check the quit flag promptly.
    sa.sa_flags = 0;
    ::sigaction(SIGINT,  &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);
    // Ignore SIGPIPE — writes to a closed socket surface as EPIPE instead.
    ::signal(SIGPIPE, SIG_IGN);

    mainLoop.loop();

    // ---- Graceful teardown ----
    g_mainLoop.store(nullptr, std::memory_order_release);
    LOG_INFO("im-server: shutdown requested, draining sessions…");

    // Stop the metrics server first so Prometheus scrapes don't see the
    // process mid-teardown (counters dropping, session count flapping, etc.).
    if (metrics) metrics->stop();

    // Flag every still-connected user as offline so a subsequent connection
    // from a different process sees a consistent view.
    if (redis) {
        for (uint64_t uid : SessionManager::instance().getAllUserIds()) {
            redis->srem("online_users", std::to_string(uid));
            redis->del("user_status:" + std::to_string(uid));
        }
    }

    // KafkaProducer dtor will flush outstanding records (best-effort, bounded
    // by flushTimeoutMs). Resetting the shared_ptrs here ensures flush runs
    // before main() returns.
    kafka.reset();
    redis.reset();
    db.reset();

    LOG_INFO("im-server: clean exit");
    return 0;
}
