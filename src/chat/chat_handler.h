#pragma once

#include "net/callbacks.h"

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

class MysqlPool;
class RedisClient;
class KafkaProducer;

/// Handles chat-related frames: single chat, group chat, ACKs, read receipts.
///
/// All bodies are protobuf-serialized im::* types (see proto/im_message.proto):
///
///   kSingleChat   (10): im::SingleChatMsg        client → server outgoing
///                                                 server → recipient delivery
///   kGroupChat    (11): im::GroupChatMsg          same, for group fan-out
///   kMsgAck       (20): im::MsgAck                client → server delivery ack
///                                                 server → sender with
///                                                   status ∈ {sent,stored,failed,read}
///   kMsgRead      (21): im::MsgRead               client → server read receipt;
///                                                 forwarded to the original
///                                                 sender as a MsgAck with
///                                                 status="read".
///
/// Server-initiated delivery reuses the inbound type IDs (kSingleChat /
/// kGroupChat) with seqId=0 so the client can distinguish push frames from
/// its own request/response pairs.
class ChatHandler {
public:
    /// Must be called once at startup before any I/O.
    /// `kafka` may be null — publishing degrades to a no-op.
    static void init(std::shared_ptr<MysqlPool>     db,
                     std::shared_ptr<RedisClient>   redis,
                     std::shared_ptr<KafkaProducer> kafka = {});

    static void onSingleChat(const TcpConnectionPtr& conn,
                             uint32_t seqId,
                             std::string_view body);

    static void onGroupChat(const TcpConnectionPtr& conn,
                            uint32_t seqId,
                            std::string_view body);

    static void onMsgAck(const TcpConnectionPtr& conn,
                         uint32_t seqId,
                         std::string_view body);

    static void onMsgRead(const TcpConnectionPtr& conn,
                          uint32_t seqId,
                          std::string_view body);

private:
    /// Require an authed session on this connection. Returns 0 and logs if
    /// no session is bound. Otherwise returns the uid.
    static uint64_t requireAuthedUid(const TcpConnectionPtr& conn);

    /// Allocate a monotonic server-side message id (uses Redis INCR
    /// "msg_id_seq" when available, otherwise falls back to an in-process
    /// atomic counter seeded by wall-clock time).
    static uint64_t nextMsgId();

    /// Push an envelope string into the offline queue for `uid` in Redis
    /// (key: "offline:<uid>"). Caps the queue at 1000 entries.
    static void pushOffline(uint64_t toUid, const std::string& envelope);

    /// Publish a chat event to Kafka for persistence/audit/fan-out.
    /// Silent no-op when Kafka isn't wired up.
    static void publishEvent(std::string_view key, std::string_view event);

    static std::shared_ptr<MysqlPool>     db_;
    static std::shared_ptr<RedisClient>   redis_;
    static std::shared_ptr<KafkaProducer> kafka_;
};
