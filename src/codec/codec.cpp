#include "codec/codec.h"
#include "net/tcp_connection.h"
#include "common/logger.h"

#include <arpa/inet.h>
#include <cassert>
#include <cstring>

// --- internal helpers for network byte order ---

static void writeUint32(char* dst, uint32_t val) {
    uint32_t be = htonl(val);
    std::memcpy(dst, &be, sizeof(be));
}

static void writeUint16(char* dst, uint16_t val) {
    uint16_t be = htons(val);
    std::memcpy(dst, &be, sizeof(be));
}

static uint32_t readUint32(const char* src) {
    uint32_t be = 0;
    std::memcpy(&be, src, sizeof(be));
    return ntohl(be);
}

static uint16_t readUint16(const char* src) {
    uint16_t be = 0;
    std::memcpy(&be, src, sizeof(be));
    return ntohs(be);
}

// --- Codec ---

void Codec::onMessage(const TcpConnectionPtr& conn, Buffer& buf) {
    // Loop to handle sticky packets (multiple messages in one read)
    while (buf.readableBytes() >= kHeaderLen) {
        // Peek at the total length (first 4 bytes)
        uint32_t totalLen = readUint32(buf.peek());

        if (totalLen < kHeaderLen || totalLen > 64 * 1024 * 1024) {
            LOG_ERROR("Codec: invalid totalLen=", totalLen, " — closing");
            conn->forceClose();
            return;
        }

        if (buf.readableBytes() < totalLen) {
            // Half packet — wait for more data
            break;
        }

        // We have a complete packet
        const char* data = buf.peek();
        uint16_t msgType = readUint16(data + 4);
        uint32_t seqId   = readUint32(data + 6);

        std::string_view body(data + kHeaderLen, totalLen - kHeaderLen);

        buf.retrieve(totalLen);

        if (messageCallback_) {
            messageCallback_(conn, msgType, seqId, body);
        }
    }
}

void Codec::encode(Buffer& buf, uint16_t msgType, uint32_t seqId,
                   std::string_view body)
{
    uint32_t totalLen = static_cast<uint32_t>(kHeaderLen + body.size());

    // Build header
    char header[kHeaderLen];
    writeUint32(header,     totalLen);
    writeUint16(header + 4, msgType);
    writeUint32(header + 6, seqId);

    buf.append(header, kHeaderLen);
    buf.append(body.data(), body.size());
}

std::string Codec::encodeToString(uint16_t msgType, uint32_t seqId,
                                   std::string_view body)
{
    uint32_t totalLen = static_cast<uint32_t>(kHeaderLen + body.size());
    std::string result(totalLen, '\0');

    writeUint32(result.data(),     totalLen);
    writeUint16(result.data() + 4, msgType);
    writeUint32(result.data() + 6, seqId);

    if (!body.empty()) {
        std::memcpy(result.data() + kHeaderLen, body.data(), body.size());
    }
    return result;
}
