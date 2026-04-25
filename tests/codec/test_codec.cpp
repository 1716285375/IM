#include "codec/codec.h"
#include "net/buffer.h"
#include "net/tcp_connection.h"  // for TcpConnectionPtr typedef

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace {

struct DecodedFrame {
    uint16_t    msgType;
    uint32_t    seqId;
    std::string body;
};

/// Build a codec that records every decoded frame into `out`.  Uses a
/// nullptr TcpConnectionPtr — fine for happy-path tests because the codec
/// only touches the connection on framing errors (invalid totalLen).
auto makeRecordingCodec(std::vector<DecodedFrame>& out) {
    return Codec([&out](const TcpConnectionPtr& /*conn*/,
                         uint16_t type, uint32_t seq,
                         std::string_view body) {
        out.push_back({type, seq, std::string(body)});
    });
}

}  // namespace

TEST(Codec, EncodeThenDecodeRoundTrip) {
    std::string raw = Codec::encodeToString(42, 7, "hello world");
    // totalLen = 10 + 11 = 21; sanity-check the first 4 bytes (big-endian).
    ASSERT_EQ(21u, raw.size());
    EXPECT_EQ(0, static_cast<uint8_t>(raw[0]));
    EXPECT_EQ(0, static_cast<uint8_t>(raw[1]));
    EXPECT_EQ(0, static_cast<uint8_t>(raw[2]));
    EXPECT_EQ(21, static_cast<uint8_t>(raw[3]));

    std::vector<DecodedFrame> decoded;
    Codec codec = makeRecordingCodec(decoded);
    Buffer buf;
    buf.append(raw);
    codec.onMessage(nullptr, buf);

    ASSERT_EQ(1u, decoded.size());
    EXPECT_EQ(42u, decoded[0].msgType);
    EXPECT_EQ(7u,  decoded[0].seqId);
    EXPECT_EQ("hello world", decoded[0].body);
    EXPECT_EQ(0u, buf.readableBytes());
}

TEST(Codec, StickyPacketsInOneRead) {
    std::string a = Codec::encodeToString(10, 1, "first");
    std::string b = Codec::encodeToString(10, 2, "second");
    std::string c = Codec::encodeToString(11, 3, "");  // empty body

    std::vector<DecodedFrame> decoded;
    Codec codec = makeRecordingCodec(decoded);
    Buffer buf;
    buf.append(a);
    buf.append(b);
    buf.append(c);

    codec.onMessage(nullptr, buf);

    ASSERT_EQ(3u, decoded.size());
    EXPECT_EQ("first",  decoded[0].body);
    EXPECT_EQ(2u,       decoded[1].seqId);
    EXPECT_EQ("second", decoded[1].body);
    EXPECT_EQ(11u,      decoded[2].msgType);
    EXPECT_EQ("",       decoded[2].body);
    EXPECT_EQ(0u, buf.readableBytes());
}

TEST(Codec, HalfPacketWaitsForMore) {
    std::string raw = Codec::encodeToString(20, 9, "needs two reads");

    std::vector<DecodedFrame> decoded;
    Codec codec = makeRecordingCodec(decoded);
    Buffer buf;

    // Feed the first half — codec should decode nothing yet.
    buf.append(raw.data(), raw.size() / 2);
    codec.onMessage(nullptr, buf);
    EXPECT_TRUE(decoded.empty());

    // Feed the rest — codec should now emit exactly one frame.
    buf.append(raw.data() + raw.size() / 2, raw.size() - raw.size() / 2);
    codec.onMessage(nullptr, buf);
    ASSERT_EQ(1u, decoded.size());
    EXPECT_EQ("needs two reads", decoded[0].body);
}

TEST(Codec, HeaderOnlyIsHalfPacket) {
    // A read that contains only the 10-byte header is a half packet.
    std::string raw = Codec::encodeToString(5, 1, "X");

    std::vector<DecodedFrame> decoded;
    Codec codec = makeRecordingCodec(decoded);
    Buffer buf;
    buf.append(raw.data(), Codec::kHeaderLen);
    codec.onMessage(nullptr, buf);
    EXPECT_TRUE(decoded.empty());
    // Buffer still holds the 10 header bytes waiting for the body.
    EXPECT_EQ(Codec::kHeaderLen, buf.readableBytes());
}

TEST(Codec, EncodeIntoBufferMatchesEncodeToString) {
    // Buffer::append path and std::string path should produce identical bytes.
    Buffer buf;
    Codec::encode(buf, 77, 101, "payload");

    std::string via_string = Codec::encodeToString(77, 101, "payload");
    EXPECT_EQ(via_string,
              std::string(buf.peek(), buf.readableBytes()));
}
