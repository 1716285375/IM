#include "common/config.h"
#include "common/logger.h"
#include "db/mysql_pool.h"
#include "mq/kafka_consumer.h"
#include "proto/im_message.pb.h"

#include <atomic>
#include <csignal>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>

// ---- signal handling for clean shutdown ----
static std::atomic<KafkaConsumer*> g_consumer{nullptr};

static void handleSignal(int) {
    if (auto* c = g_consumer.load(std::memory_order_acquire)) {
        c->stop();
    }
}

// ---- event parsing ----
// Wire format: a serialized im::ChatEvent produced by ChatHandler on each
// single/group chat send or MsgRead receipt published to Kafka.
struct Event {
    std::string kind;          // "single" | "group" | "read"
    uint64_t    from{0};       // original sender
    uint64_t    peer{0};       // toUid (single) / groupId (group); 0 on read
    uint64_t    readerUid{0};  // populated on kind="read"
    uint64_t    msgId{0};
    int64_t     epochMs{0};
    std::string text;          // empty on kind="read"
    bool        valid{false};
};

static Event parseEvent(std::string_view value) {
    Event ev;
    im::ChatEvent pb;
    if (!pb.ParseFromArray(value.data(), static_cast<int>(value.size()))) {
        return ev;
    }
    // msg_id == 0 is a sentinel that ChatHandler never emits, so we use it
    // to reject zero-filled / unknown payloads up front.
    if (pb.msg_id() == 0) {
        return ev;
    }
    switch (pb.kind()) {
        case im::ChatEvent::GROUP: ev.kind = "group"; break;
        case im::ChatEvent::READ:  ev.kind = "read";  break;
        default:                   ev.kind = "single"; break;
    }
    ev.from      = pb.from_uid();
    ev.peer      = pb.peer_id();
    ev.readerUid = pb.reader_uid();
    ev.msgId     = pb.msg_id();
    ev.epochMs   = pb.epoch_ms();
    ev.text      = pb.content();
    ev.valid     = true;
    return ev;
}

// ---- persistence ----
//
// Schema (see sql/schema.sql):
//   CREATE TABLE t_message (
//     msg_id      BIGINT UNSIGNED PRIMARY KEY,
//     kind        ENUM('single','group') NOT NULL,
//     from_uid    BIGINT UNSIGNED NOT NULL,
//     peer_id     BIGINT UNSIGNED NOT NULL,   -- toUid or groupId
//     epoch_ms    BIGINT NOT NULL,
//     content     TEXT NOT NULL,
//     INDEX idx_peer_time (peer_id, epoch_ms),
//     INDEX idx_from      (from_uid)
//   ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
//
// We use INSERT IGNORE so re-delivered Kafka messages don't create duplicates.
static bool persistMessage(MysqlPool& pool, const Event& ev) {
    ScopedConn conn(pool);
    if (!conn.valid()) {
        LOG_ERROR("im-consumer: no MySQL connection available");
        return false;
    }

    std::string safeText = conn->escape(ev.text);
    std::string sql = "INSERT IGNORE INTO t_message "
                      "(msg_id, kind, from_uid, peer_id, epoch_ms, content) "
                      "VALUES ("
                    + std::to_string(ev.msgId) + ",'"
                    + ev.kind + "',"
                    + std::to_string(ev.from) + ","
                    + std::to_string(ev.peer) + ","
                    + std::to_string(ev.epochMs) + ",'"
                    + safeText + "')";
    return conn->query(sql);
}

// Read-receipt persistence.  Composite PK (msg_id, reader_uid) + INSERT
// IGNORE makes repeated delivery of the same read event a no-op.
static bool persistRead(MysqlPool& pool, const Event& ev) {
    ScopedConn conn(pool);
    if (!conn.valid()) {
        LOG_ERROR("im-consumer: no MySQL connection available");
        return false;
    }
    std::string sql = "INSERT IGNORE INTO t_message_read "
                      "(msg_id, reader_uid, read_at_ms) VALUES ("
                    + std::to_string(ev.msgId) + ","
                    + std::to_string(ev.readerUid) + ","
                    + std::to_string(ev.epochMs) + ")";
    return conn->query(sql);
}

static bool persist(MysqlPool& pool, const Event& ev) {
    return (ev.kind == "read") ? persistRead(pool, ev)
                               : persistMessage(pool, ev);
}

int main(int argc, char** argv) {
    const char* configPath = (argc > 1) ? argv[1] : "config.json";

    Config::instance().load(configPath);
    Logger::instance().setLogFile(
        Config::instance().get<std::string>("log.file"));
    Logger::instance().setLevel(LogLevel::DEBUG);

    // ---- MySQL pool ----
    std::shared_ptr<MysqlPool> db;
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
        LOG_ERROR("im-consumer: MySQL required but not available: ", e.what());
        return 2;
    }

    // ---- Kafka consumer ----
    KafkaConsumer::Config kcfg;
    kcfg.brokers = Config::instance().get<std::string>("kafka.brokers");
    kcfg.topic   = Config::instance().get<std::string>("kafka.topic");

    std::unique_ptr<KafkaConsumer> consumer;
    try {
        consumer = std::make_unique<KafkaConsumer>(kcfg);
    } catch (const std::exception& e) {
        LOG_ERROR("im-consumer: Kafka not available: ", e.what());
        return 3;
    }

    g_consumer.store(consumer.get(), std::memory_order_release);
    std::signal(SIGINT,  handleSignal);
    std::signal(SIGTERM, handleSignal);

    LOG_INFO("im-consumer started: brokers=", kcfg.brokers,
             " topic=", kcfg.topic);

    uint64_t ok = 0, bad = 0;
    consumer->start([&](std::string_view key, std::string_view value) {
        Event ev = parseEvent(value);
        if (!ev.valid) {
            ++bad;
            LOG_WARN("im-consumer: bad event (key=", std::string(key),
                     " len=", value.size(), ")");
            return;
        }
        if (persist(*db, ev)) {
            ++ok;
            if ((ok % 100) == 0) {
                LOG_INFO("im-consumer: persisted ", ok, " msg(s)");
            }
        } else {
            ++bad;
        }
    });

    LOG_INFO("im-consumer: exiting. ok=", ok, " bad=", bad);
    return 0;
}
