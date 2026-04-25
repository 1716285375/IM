#include "codec/message_dispatcher.h"
#include "net/tcp_connection.h"  // for TcpConnectionPtr

#include <gtest/gtest.h>

#include <string>

namespace {

// MessageDispatcher::instance() is process-wide.  A dedicated msgType range
// (0xFF00+) keeps these tests from colliding with production registrations
// pulled in by any other linked translation unit.
constexpr uint16_t kTestTypeBase = 0xFF00;

}  // namespace

TEST(MessageDispatcher, RegisteredHandlerReceivesBody) {
    auto& disp = MessageDispatcher::instance();

    std::string captured;
    uint32_t    capturedSeq = 0;
    disp.registerHandler(kTestTypeBase + 1,
        [&](const TcpConnectionPtr&, uint32_t seqId, std::string_view body) {
            captured    = std::string(body);
            capturedSeq = seqId;
        });

    disp.dispatch(nullptr, kTestTypeBase + 1, 123, "payload-bytes");

    EXPECT_EQ("payload-bytes", captured);
    EXPECT_EQ(123u, capturedSeq);
}

TEST(MessageDispatcher, UnknownTypeIsIgnoredNotFatal) {
    auto& disp = MessageDispatcher::instance();
    // No handler registered for kTestTypeBase + 99 — must not crash.
    EXPECT_NO_FATAL_FAILURE(
        disp.dispatch(nullptr, kTestTypeBase + 99, 1, "ignored"));
}

TEST(MessageDispatcher, LastRegistrationWins) {
    auto& disp = MessageDispatcher::instance();

    int firstCalls  = 0;
    int secondCalls = 0;
    disp.registerHandler(kTestTypeBase + 2,
        [&](const TcpConnectionPtr&, uint32_t, std::string_view) {
            ++firstCalls;
        });
    disp.registerHandler(kTestTypeBase + 2,
        [&](const TcpConnectionPtr&, uint32_t, std::string_view) {
            ++secondCalls;
        });

    disp.dispatch(nullptr, kTestTypeBase + 2, 0, "");
    EXPECT_EQ(0, firstCalls);
    EXPECT_EQ(1, secondCalls);
}

TEST(MessageDispatcher, MultipleTypesRouteIndependently) {
    auto& disp = MessageDispatcher::instance();

    std::string bodyA, bodyB;
    disp.registerHandler(kTestTypeBase + 10,
        [&](const TcpConnectionPtr&, uint32_t, std::string_view body) {
            bodyA = std::string(body);
        });
    disp.registerHandler(kTestTypeBase + 11,
        [&](const TcpConnectionPtr&, uint32_t, std::string_view body) {
            bodyB = std::string(body);
        });

    disp.dispatch(nullptr, kTestTypeBase + 10, 0, "to-A");
    disp.dispatch(nullptr, kTestTypeBase + 11, 0, "to-B");

    EXPECT_EQ("to-A", bodyA);
    EXPECT_EQ("to-B", bodyB);
}
