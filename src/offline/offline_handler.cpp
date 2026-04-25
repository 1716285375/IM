#include "offline/offline_handler.h"
#include "codec/codec.h"
#include "net/tcp_connection.h"
#include "session/session.h"
#include "cache/redis_client.h"
#include "common/logger.h"
#include "proto/im_message.pb.h"

#include <any>
#include <vector>

static constexpr uint16_t kPullOfflineRsp = 31;

// Cap per-pull to avoid sending a 100k-message frame at once
static constexpr size_t kMaxPerPull = 500;

std::shared_ptr<RedisClient> OfflineHandler::redis_;

void OfflineHandler::init(std::shared_ptr<RedisClient> redis) {
    redis_ = std::move(redis);
}

static uint64_t authedUid(const TcpConnectionPtr& conn) {
    if (!conn->getContext().has_value()) return 0;
    try {
        auto session = std::any_cast<std::shared_ptr<Session>>(conn->getContext());
        if (!session || !session->isAuthed()) return 0;
        return session->userId();
    } catch (...) { return 0; }
}

/// Drain up to `cap` stored envelopes from "offline:<uid>" (tail first =
/// oldest first). Returns raw bytes for each entry.
static std::vector<std::string> drainRaw(RedisClient& redis,
                                         uint64_t uid,
                                         size_t cap) {
    const std::string key = "offline:" + std::to_string(uid);
    std::vector<std::string> out;
    out.reserve(16);
    for (size_t i = 0; i < cap; ++i) {
        auto entry = redis.rpop(key);
        if (!entry) break;
        out.push_back(std::move(*entry));
    }
    return out;
}

/// Encode a batch of offline entries into a serialized im::PullOfflineRsp
/// whose `messages` field holds each stored im::OfflineMessage.
static std::string encodeBatch(const std::vector<std::string>& entries) {
    im::PullOfflineRsp rsp;
    for (const auto& raw : entries) {
        im::OfflineMessage* msg = rsp.add_messages();
        if (!msg->ParseFromArray(raw.data(), static_cast<int>(raw.size()))) {
            LOG_WARN("OfflineHandler: discarding malformed entry (",
                     raw.size(), " bytes)");
            rsp.mutable_messages()->RemoveLast();
        }
    }
    rsp.set_has_more(false);
    std::string bytes;
    (void)rsp.SerializeToString(&bytes);
    return bytes;
}

void OfflineHandler::onPullOfflineReq(const TcpConnectionPtr& conn,
                                       uint32_t seqId,
                                       std::string_view /*body*/)
{
    uint64_t uid = authedUid(conn);
    if (uid == 0) {
        LOG_WARN("OfflineHandler: unauthed pull from [", conn->name(), "]");
        return;
    }
    std::vector<std::string> entries;
    if (redis_) entries = drainRaw(*redis_, uid, kMaxPerPull);

    std::string payload = encodeBatch(entries);
    conn->send(Codec::encodeToString(kPullOfflineRsp, seqId, payload));
    LOG_INFO("OfflineHandler: flushed uid=", uid,
             " count=", entries.size(),
             " bytes=", payload.size());
}

size_t OfflineHandler::flushForUser(const TcpConnectionPtr& conn, uint64_t uid) {
    if (!redis_ || !conn || !conn->connected() || uid == 0) return 0;

    auto entries = drainRaw(*redis_, uid, kMaxPerPull);
    if (entries.empty()) return 0;

    std::string payload = encodeBatch(entries);
    // seqId=0 for server-initiated push (client distinguishes by msgType).
    conn->send(Codec::encodeToString(kPullOfflineRsp, 0, payload));
    return entries.size();
}
