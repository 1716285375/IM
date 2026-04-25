#pragma once

#include "net/buffer.h"
#include "net/callbacks.h"

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

/// Wire-format:
///   +----------+----------+-----------+-----------+
///   | totalLen  | msgType  |  seqId    | protobuf  |
///   | (4 bytes) | (2 bytes)| (4 bytes) |   body    |
///   +----------+----------+-----------+-----------+
///   totalLen = sizeof(totalLen) + sizeof(msgType) + sizeof(seqId) + bodyLen
///            = 10 + bodyLen

class Codec {
public:
    static constexpr size_t kHeaderLen = 10;  // 4 + 2 + 4

    struct Header {
        uint32_t totalLen;
        uint16_t msgType;
        uint32_t seqId;
    };

    using MessageCallback = std::function<void(const TcpConnectionPtr&,
                                               uint16_t msgType,
                                               uint32_t seqId,
                                               std::string_view body)>;

    explicit Codec(MessageCallback cb) : messageCallback_(std::move(cb)) {}

    /// Decode callback — called when data arrives on a TcpConnection.
    /// Handles framing: extracts complete packets from the input buffer,
    /// calls messageCallback_ for each one. Handles both half-packets
    /// (wait for more data) and multiple packets (sticky-packet).
    void onMessage(const TcpConnectionPtr& conn, Buffer& buf);

    /// Encode a message into a Buffer, ready to send.
    static void encode(Buffer& buf, uint16_t msgType, uint32_t seqId,
                       std::string_view body);

    /// Convenience: encode directly into a string.
    [[nodiscard]] static std::string encodeToString(uint16_t msgType,
                                                     uint32_t seqId,
                                                     std::string_view body);

private:
    MessageCallback messageCallback_;
};
