#include "chat/chat_handler.h"
#include "chat/retry_tracker.h"
#include "codec/codec.h"
#include "net/tcp_connection.h"
#include "session/session.h"
#include "session/session_manager.h"
#include "cache/redis_client.h"
#include "db/mysql_pool.h"
#include "mq/kafka_producer.h"
#include "metrics/metrics.h"
#include "common/logger.h"
#include "proto/im_message.pb.h"

#include <atomic>
#include <chrono>

// ---- Message type IDs (mirrors enum in main.cpp / im_message.proto) ----
static constexpr uint16_t kSingleChat = 10;
static constexpr uint16_t kGroupChat  = 11;
static constexpr uint16_t kMsgAck     = 20;

static constexpr size_t kOfflineQueueCap = 1000;

// ---- Static members ----
std::shared_ptr<MysqlPool>     ChatHandler::db_;
std::shared_ptr<RedisClient>   ChatHandler::redis_;
std::shared_ptr<KafkaProducer> ChatHandler::kafka_;

void ChatHandler::init(std::shared_ptr<MysqlPool>     db,
                       std::shared_ptr<RedisClient>   redis,
                       std::shared_ptr<KafkaProducer> kafka)
{
    db_    = std::move(db);
    redis_ = std::move(redis);
    kafka_ = std::move(kafka);
}

void ChatHandler::publishEvent(std::string_view key, std::string_view event) {
    if (!kafka_) return;
    kafka_->produce(key, event);
    Metrics::instance().kafkaPublishedTotal.fetch_add(
        1, std::memory_order_relaxed);
}

static int64_t nowEpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

// ---- Helpers ----

uint64_t ChatHandler::requireAuthedUid(const TcpConnectionPtr& conn) {
    if (!conn->getContext().has_value()) {
        LOG_WARN("ChatHandler: unauthenticated frame from [", conn->name(), "]");
        return 0;
    }
    try {
        auto session = std::any_cast<std::shared_ptr<Session>>(conn->getContext());
        if (!session || !session->isAuthed()) {
            LOG_WARN("ChatHandler: session not authed for [", conn->name(), "]");
            return 0;
        }
        session->updateActivity();
        return session->userId();
    } catch (const std::bad_any_cast&) {
        LOG_ERROR("ChatHandler: bad context on [", conn->name(), "]");
        return 0;
    }
}

uint64_t ChatHandler::nextMsgId() {
    // Prefer Redis-backed monotonic id (survives restarts / scales across nodes).
    if (redis_) {
        long long v = redis_->incr("msg_id_seq");
        if (v > 0) return static_cast<uint64_t>(v);
    }
    // Fallback: in-process counter seeded by epoch millis so independent
    // instances don't immediately collide.
    static std::atomic<uint64_t> counter{
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count())
        << 20};
    return counter.fetch_add(1, std::memory_order_relaxed);
}

void ChatHandler::pushOffline(uint64_t toUid, const std::string& envelope) {
    if (!redis_) return;
    std::string key = "offline:" + std::to_string(toUid);
    long long len = redis_->lpush(key, envelope);
    if (len > static_cast<long long>(kOfflineQueueCap)) {
        // Drop oldest entry (from the tail, since we LPUSH to head).
        (void)redis_->rpop(key);
    }
    Metrics::instance().offlineQueuedTotal.fetch_add(
        1, std::memory_order_relaxed);
}

// ---- Handlers ----

void ChatHandler::onSingleChat(const TcpConnectionPtr& conn,
                                uint32_t seqId,
                                std::string_view body)
{
    uint64_t fromUid = requireAuthedUid(conn);
    if (fromUid == 0) return;

    im::SingleChatMsg req;
    if (!req.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
        LOG_WARN("SingleChat: bad proto from uid=", fromUid);
        return;
    }
    const uint64_t    toUid       = req.to_uid();
    const std::string clientMsgId = req.client_msg_id();
    const std::string& text       = req.content();
    const int32_t     contentType = req.content_type();

    const uint64_t serverMsgId = nextMsgId();
    const int64_t  ts          = nowEpochMs();
    Metrics::instance().messagesSentSingle.fetch_add(
        1, std::memory_order_relaxed);

    // Envelope pushed to recipient (and stashed offline if needed).
    im::SingleChatMsg push;
    push.set_msg_id(serverMsgId);
    push.set_from_uid(fromUid);
    push.set_to_uid(toUid);
    push.set_content(text);
    push.set_content_type(contentType);
    push.set_timestamp(ts);
    std::string envelope;
    (void)push.SerializeToString(&envelope);

    std::string offlineBlob;
    {
        im::OfflineMessage omsg;
        *omsg.mutable_single() = push;
        (void)omsg.SerializeToString(&offlineBlob);
    }

    // Persistence event to Kafka (best-effort, fire-and-forget).
    {
        im::ChatEvent ev;
        ev.set_kind(im::ChatEvent::SINGLE);
        ev.set_msg_id(serverMsgId);
        ev.set_from_uid(fromUid);
        ev.set_peer_id(toUid);
        ev.set_epoch_ms(ts);
        ev.set_content(text);
        std::string evBytes;
        (void)ev.SerializeToString(&evBytes);
        publishEvent(std::to_string(toUid), evBytes);
    }

    // Try online delivery first; fall back to offline queue.
    std::string status = "failed";
    if (auto toSession = SessionManager::instance().getSession(toUid)) {
        if (auto toConn = toSession->connection(); toConn && toConn->connected()) {
            auto encodedPush = Codec::encodeToString(kSingleChat, 0, envelope);
            toConn->send(encodedPush);
            status = "sent";
            LOG_INFO("SingleChat: ", fromUid, " -> ", toUid,
                     " msgId=", serverMsgId, " (online)");
            // Hand off to the retry tracker. If the receiver doesn't
            // confirm delivery within the backoff window the tracker
            // will resend the exact same frame up to kMaxAttempts times
            // and then fall the message into the offline queue.
            RetryTracker::instance().track(
                serverMsgId, fromUid, toUid,
                std::move(encodedPush), offlineBlob, clientMsgId);
        }
    }
    if (status == "failed") {
        pushOffline(toUid, offlineBlob);
        status = "stored";
        LOG_INFO("SingleChat: ", fromUid, " -> ", toUid,
                 " msgId=", serverMsgId, " (offline-stored)");
    }

    // ACK back to sender.
    im::MsgAck ack;
    ack.set_msg_id(serverMsgId);
    ack.set_from_uid(fromUid);
    ack.set_client_msg_id(clientMsgId);
    ack.set_status(status);
    std::string ackBytes;
    (void)ack.SerializeToString(&ackBytes);
    conn->send(Codec::encodeToString(kMsgAck, seqId, ackBytes));
}

void ChatHandler::onGroupChat(const TcpConnectionPtr& conn,
                               uint32_t seqId,
                               std::string_view body)
{
    uint64_t fromUid = requireAuthedUid(conn);
    if (fromUid == 0) return;

    im::GroupChatMsg req;
    if (!req.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
        LOG_WARN("GroupChat: bad proto from uid=", fromUid);
        return;
    }
    const uint64_t    groupId     = req.group_id();
    const std::string clientMsgId = req.client_msg_id();
    const std::string& text       = req.content();
    const int32_t     contentType = req.content_type();

    const uint64_t serverMsgId = nextMsgId();
    const int64_t  ts          = nowEpochMs();
    Metrics::instance().messagesSentGroup.fetch_add(
        1, std::memory_order_relaxed);

    im::GroupChatMsg push;
    push.set_msg_id(serverMsgId);
    push.set_from_uid(fromUid);
    push.set_group_id(groupId);
    push.set_content(text);
    push.set_content_type(contentType);
    push.set_timestamp(ts);
    std::string envelope;
    (void)push.SerializeToString(&envelope);

    std::string offlineBlob;
    {
        im::OfflineMessage omsg;
        *omsg.mutable_group() = push;
        (void)omsg.SerializeToString(&offlineBlob);
    }

    // Kafka persistence event
    {
        im::ChatEvent ev;
        ev.set_kind(im::ChatEvent::GROUP);
        ev.set_msg_id(serverMsgId);
        ev.set_from_uid(fromUid);
        ev.set_peer_id(groupId);
        ev.set_epoch_ms(ts);
        ev.set_content(text);
        std::string evBytes;
        (void)ev.SerializeToString(&evBytes);
        publishEvent(std::to_string(groupId), evBytes);
    }

    // Fan-out: look up group members from Redis set "group_members:<gid>"
    std::vector<std::string> members;
    if (redis_) {
        members = redis_->smembers("group_members:" + std::to_string(groupId));
    }

    auto buildAck = [&](const std::string& status) {
        im::MsgAck ack;
        ack.set_msg_id(serverMsgId);
        ack.set_from_uid(fromUid);
        ack.set_client_msg_id(clientMsgId);
        ack.set_status(status);
        std::string ackBytes;
        (void)ack.SerializeToString(&ackBytes);
        return Codec::encodeToString(kMsgAck, seqId, ackBytes);
    };

    if (members.empty()) {
        LOG_WARN("GroupChat: group ", groupId, " has no members (or no redis)");
        conn->send(buildAck("failed"));
        return;
    }

    size_t onlineCount = 0;
    size_t offlineCount = 0;
    auto frame = Codec::encodeToString(kGroupChat, 0, envelope);

    for (const auto& memberStr : members) {
        uint64_t memberUid = 0;
        try { memberUid = std::stoull(memberStr); } catch (...) { continue; }
        if (memberUid == fromUid) continue;  // don't echo to sender

        auto memberSession = SessionManager::instance().getSession(memberUid);
        if (memberSession) {
            if (auto mconn = memberSession->connection(); mconn && mconn->connected()) {
                mconn->send(frame);
                ++onlineCount;
                continue;
            }
        }
        pushOffline(memberUid, offlineBlob);
        ++offlineCount;
    }

    LOG_INFO("GroupChat: uid=", fromUid, " gid=", groupId,
             " msgId=", serverMsgId,
             " online=", onlineCount, " offline=", offlineCount);

    conn->send(buildAck(onlineCount > 0 ? "sent" : "stored"));
}

void ChatHandler::onMsgAck(const TcpConnectionPtr& conn,
                            uint32_t /*seqId*/,
                            std::string_view body)
{
    uint64_t uid = requireAuthedUid(conn);
    if (uid == 0) return;

    im::MsgAck ack;
    if (!ack.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
        LOG_DEBUG("MsgAck: uid=", uid, " (unparsable, ", body.size(), " bytes)");
        return;
    }
    LOG_DEBUG("MsgAck: uid=", uid, " msgId=", ack.msg_id(),
              " status=", ack.status());

    // A "delivered" ack from the receiver closes out the server-side
    // retry loop started by `onSingleChat`. Anything else (the client
    // echoing back a "sent" / "stored" / "read" ack, a malformed status,
    // etc.) is purely informational and ignored.
    if (ack.status() == "delivered" && ack.msg_id() != 0) {
        RetryTracker::instance().onAck(ack.msg_id());
    }
}

void ChatHandler::onMsgRead(const TcpConnectionPtr& conn,
                             uint32_t /*seqId*/,
                             std::string_view body)
{
    uint64_t readerUid = requireAuthedUid(conn);
    if (readerUid == 0) return;

    im::MsgRead req;
    if (!req.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
        LOG_WARN("MsgRead: bad proto from uid=", readerUid);
        return;
    }
    const uint64_t fromUid = req.from_uid();
    const uint64_t msgIdU  = req.msg_id();
    const int64_t  readTs  = nowEpochMs();
    Metrics::instance().readReceiptsTotal.fetch_add(
        1, std::memory_order_relaxed);

    // Persist the read-receipt to Kafka regardless of whether the sender is
    // online right now — the consumer will write it to t_message_read so
    // it survives the sender logging back in later.  Key by sender so all
    // of a user's receipts land in the same partition.
    {
        im::ChatEvent ev;
        ev.set_kind(im::ChatEvent::READ);
        ev.set_msg_id(msgIdU);
        ev.set_from_uid(fromUid);
        ev.set_reader_uid(readerUid);
        ev.set_epoch_ms(readTs);
        std::string evBytes;
        (void)ev.SerializeToString(&evBytes);
        publishEvent(std::to_string(fromUid), evBytes);
    }

    // Notify the original sender if they're online: reuse kMsgAck type with a
    // "read" status so the client can distinguish from delivery acks.
    auto senderSession = SessionManager::instance().getSession(fromUid);
    if (senderSession) {
        if (auto sconn = senderSession->connection(); sconn && sconn->connected()) {
            im::MsgAck ack;
            ack.set_msg_id(msgIdU);
            ack.set_from_uid(fromUid);
            ack.set_status("read");
            ack.set_reader_uid(readerUid);
            std::string ackBytes;
            (void)ack.SerializeToString(&ackBytes);
            sconn->send(Codec::encodeToString(kMsgAck, 0, ackBytes));
            LOG_DEBUG("MsgRead: uid=", readerUid, " -> ", fromUid,
                      " msgId=", msgIdU, " (notified)");
            return;
        }
    }
    LOG_DEBUG("MsgRead: uid=", readerUid, " -> ", fromUid,
              " msgId=", msgIdU, " (sender offline, receipt queued)");
}
