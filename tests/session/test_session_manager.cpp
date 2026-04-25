#include "session/session_manager.h"
#include "net/tcp_connection.h"  // for TcpConnectionPtr

#include <gtest/gtest.h>

#include <chrono>
#include <thread>

namespace {

// SessionManager::instance() is process-wide; use a high uid range so these
// tests don't collide with any sessions created elsewhere in the test binary
// (none today, but cheap insurance).
constexpr uint64_t kTestUidBase = 0xFFFFFFFF0000ull;

/// Clear out any test-range sessions that a failing test might have left
/// behind. Safe to call at the start and end of every test.
void clearTestSessions() {
    auto& mgr = SessionManager::instance();
    for (uint64_t uid : mgr.getAllUserIds()) {
        if (uid >= kTestUidBase) {
            mgr.removeSession(uid);
        }
    }
}

class SessionManagerTest : public ::testing::Test {
protected:
    void SetUp() override    { clearTestSessions(); }
    void TearDown() override { clearTestSessions(); }
};

}  // namespace

TEST_F(SessionManagerTest, AddThenLookupByUid) {
    auto& mgr = SessionManager::instance();
    const uint64_t uid = kTestUidBase + 1;

    auto s = mgr.addSession(uid, /*conn*/ TcpConnectionPtr{});
    ASSERT_TRUE(s);
    EXPECT_EQ(uid, s->userId());

    auto found = mgr.getSession(uid);
    ASSERT_TRUE(found);
    EXPECT_EQ(uid, found->userId());
    EXPECT_EQ(s.get(), found.get());
}

TEST_F(SessionManagerTest, LookupUnknownUidReturnsNull) {
    auto& mgr = SessionManager::instance();
    EXPECT_FALSE(mgr.getSession(kTestUidBase + 9999));
}

TEST_F(SessionManagerTest, LookupUnknownFdReturnsNull) {
    // addSession() never populates the fd->session map (that's tied to the
    // live TcpConnection elsewhere). So an fd lookup should always miss here.
    auto& mgr = SessionManager::instance();
    (void)mgr.addSession(kTestUidBase + 2, TcpConnectionPtr{});
    EXPECT_FALSE(mgr.getSessionByFd(12345));
}

TEST_F(SessionManagerTest, RemoveSessionErasesLookup) {
    auto& mgr = SessionManager::instance();
    const uint64_t uid = kTestUidBase + 3;

    (void)mgr.addSession(uid, TcpConnectionPtr{});
    ASSERT_TRUE(mgr.getSession(uid));

    mgr.removeSession(uid);
    EXPECT_FALSE(mgr.getSession(uid));
}

TEST_F(SessionManagerTest, RemoveUnknownSessionIsNoOp) {
    auto& mgr = SessionManager::instance();
    // Baseline — no test sessions should exist after SetUp.
    const auto before = mgr.getAllUserIds();
    mgr.removeSession(kTestUidBase + 12345);  // unknown
    const auto after = mgr.getAllUserIds();
    EXPECT_EQ(before.size(), after.size());
}

TEST_F(SessionManagerTest, ReAddKicksOldSession) {
    // Adding the same uid twice should replace the old entry in-place.
    // (With a null connection the kick path skips forceClose(), but the
    // map replacement still happens.)
    auto& mgr = SessionManager::instance();
    const uint64_t uid = kTestUidBase + 4;

    auto first  = mgr.addSession(uid, TcpConnectionPtr{});
    auto second = mgr.addSession(uid, TcpConnectionPtr{});
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_NE(first.get(), second.get());

    auto found = mgr.getSession(uid);
    ASSERT_TRUE(found);
    EXPECT_EQ(second.get(), found.get());
}

TEST_F(SessionManagerTest, GetAllUserIdsReturnsSnapshot) {
    auto& mgr = SessionManager::instance();
    (void)mgr.addSession(kTestUidBase + 100, TcpConnectionPtr{});
    (void)mgr.addSession(kTestUidBase + 101, TcpConnectionPtr{});
    (void)mgr.addSession(kTestUidBase + 102, TcpConnectionPtr{});

    auto ids = mgr.getAllUserIds();

    int seen = 0;
    for (uint64_t uid : ids) {
        if (uid == kTestUidBase + 100) ++seen;
        if (uid == kTestUidBase + 101) ++seen;
        if (uid == kTestUidBase + 102) ++seen;
    }
    EXPECT_EQ(3, seen);
}

TEST_F(SessionManagerTest, GetIdleSessionsRespectsTimeout) {
    auto& mgr = SessionManager::instance();
    const uint64_t uid = kTestUidBase + 200;
    (void)mgr.addSession(uid, TcpConnectionPtr{});

    // A brand-new session should NOT be idle under a generous timeout.
    auto fresh = mgr.getIdleSessions(std::chrono::hours(1));
    for (const auto& s : fresh) {
        EXPECT_NE(uid, s->userId()) << "fresh session wrongly flagged idle";
    }

    // After a short sleep, a tiny timeout should trip.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    auto idle = mgr.getIdleSessions(std::chrono::milliseconds(5));
    bool found = false;
    for (const auto& s : idle) {
        if (s->userId() == uid) { found = true; break; }
    }
    EXPECT_TRUE(found) << "session should be idle after 20ms with 5ms timeout";
}

TEST_F(SessionManagerTest, UpdateActivityResetsIdle) {
    auto& mgr = SessionManager::instance();
    const uint64_t uid = kTestUidBase + 300;
    auto s = mgr.addSession(uid, TcpConnectionPtr{});

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    s->updateActivity();

    // With a 10ms timeout immediately after updateActivity, it should not
    // appear in the idle set.
    auto idle = mgr.getIdleSessions(std::chrono::milliseconds(10));
    for (const auto& x : idle) {
        EXPECT_NE(uid, x->userId()) << "updateActivity() did not reset idle clock";
    }
}

TEST_F(SessionManagerTest, AuthFlagRoundTrips) {
    auto& mgr = SessionManager::instance();
    auto s = mgr.addSession(kTestUidBase + 400, TcpConnectionPtr{});
    EXPECT_FALSE(s->isAuthed());
    s->setAuthed(true);
    EXPECT_TRUE(s->isAuthed());
}
