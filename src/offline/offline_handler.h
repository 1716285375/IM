#pragma once

#include "net/callbacks.h"

#include <cstdint>
#include <memory>
#include <string_view>

class RedisClient;

/// Offline message pull/flush.
///
/// Queue layout in Redis (matches ChatHandler::pushOffline):
///   key  = "offline:<uid>"
///   type = list (LPUSH to head, oldest at tail — RPOP drains oldest first)
///   item = serialized im::OfflineMessage bytes (one per list entry). Each
///          entry's oneof payload carries either a SingleChatMsg or a
///          GroupChatMsg so the original sender/content/timestamp are
///          preserved across the queue.
///
/// Protocol (wire types mirror im_message.proto MsgType enum):
///   kPullOfflineReq (30): body = serialized im::PullOfflineReq (uid is
///                         informational — the authed session is the true
///                         recipient).
///   kPullOfflineRsp (31): body = serialized im::PullOfflineRsp whose
///                         `messages` repeats each drained OfflineMessage
///                         and `has_more` flags when the queue exceeded the
///                         per-pull cap (kMaxPerPull = 500).
class OfflineHandler {
public:
    static void init(std::shared_ptr<RedisClient> redis);

    /// Handles kPullOfflineReq frames: drains the user's offline queue.
    static void onPullOfflineReq(const TcpConnectionPtr& conn,
                                  uint32_t seqId,
                                  std::string_view body);

    /// Called from AuthHandler after successful login to push any queued
    /// messages to the user immediately (so clients don't need to issue an
    /// explicit pull). Returns number of messages flushed.
    static size_t flushForUser(const TcpConnectionPtr& conn, uint64_t uid);

private:
    static std::shared_ptr<RedisClient> redis_;
};
