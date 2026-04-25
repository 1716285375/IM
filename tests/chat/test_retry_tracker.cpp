#include "chat/retry_tracker.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace {

// Test harness — captures every (to_uid, frame) pair the tracker tries to
// push, and every "failed" notification it emits. Lives on the stack of
// each test, registered into the singleton via setSendFn / setNotifyFailedFn.
struct Harness {
    std::vector<std::pair<uint64_t, std::string>> sent;     // every retry attempt
    std::vector<uint64_t>                          failed;  // msg_ids given up on
    // If to_uid appears here, send() reports the user is offline so the
    // tracker records the retry attempt but no delivery happens.
    std::unordered_map<uint64_t, bool> offlineUids;
};

class RetryTrackerTest : public ::testing::Test {
protected:
    void SetUp() override {
        RetryTracker::instance().clearForTest();
        RetryTracker::instance().init(nullptr);  // no redis in tests
        RetryTracker::instance().setSendFn(
            [this](uint64_t toUid, const std::string& frame) {
                h_.sent.emplace_back(toUid, frame);
                auto it = h_.offlineUids.find(toUid);
                return it == h_.offlineUids.end() || !it->second;
            });
        RetryTracker::instance().setNotifyFailedFn(
            [this](uint64_t /*fromUid*/, uint64_t msgId,
                   const std::string& /*clientMsgId*/) {
                h_.failed.push_back(msgId);
            });
    }
    void TearDown() override {
        RetryTracker::instance().clearForTest();
    }

    Harness h_;
};

constexpr uint64_t kFromUid = 100;
constexpr uint64_t kToUid   = 200;

}  // namespace

// track() alone doesn't immediately resend — the initial push is done by
// the caller. Only sweep() after the deadline passes should hit SendFn.
TEST_F(RetryTrackerTest, TrackDoesNotImmediatelyResend) {
    RetryTracker::instance().track(
        /*msg_id*/ 1, kFromUid, kToUid,
        /*encoded*/ "frame-1",
        /*offline_blob*/ "blob-1",
        /*client_msg_id*/ "cli-1");
    RetryTracker::instance().sweep();  // sweep immediately — nothing is due yet
    EXPECT_TRUE(h_.sent.empty());
    EXPECT_EQ(1u, RetryTracker::instance().pendingCount());
}

// onAck() before the deadline should wipe the pending entry so no retry
// ever fires — the happy path.
TEST_F(RetryTrackerTest, AckBeforeExpiryPreventsRetries) {
    RetryTracker::instance().track(10, kFromUid, kToUid, "frame-10", "blob-10", "cli-10");
    RetryTracker::instance().onAck(10);
    RetryTracker::instance().forceExpireAllForTest();
    RetryTracker::instance().sweep();
    EXPECT_TRUE(h_.sent.empty());
    EXPECT_TRUE(h_.failed.empty());
    EXPECT_EQ(0u, RetryTracker::instance().pendingCount());
}

// After 4 sweeps with no ack, the tracker must have resent the frame
// exactly kMaxAttempts times and then notified the sender of failure.
TEST_F(RetryTrackerTest, ExhaustsRetriesThenGivesUp) {
    constexpr uint64_t msgId = 42;
    RetryTracker::instance().track(msgId, kFromUid, kToUid,
                                    "frame-42", "blob-42", "cli-42");

    // Drive four retry sweeps — each forceExpire + sweep() pair simulates
    // "the next_deadline just passed".
    for (int i = 0; i < RetryTracker::kMaxAttempts; ++i) {
        RetryTracker::instance().forceExpireAllForTest();
        RetryTracker::instance().sweep();
    }
    EXPECT_EQ(static_cast<size_t>(RetryTracker::kMaxAttempts), h_.sent.size());
    for (const auto& [uid, frame] : h_.sent) {
        EXPECT_EQ(kToUid, uid);
        EXPECT_EQ("frame-42", frame);
    }
    // One more sweep crosses the giveUp threshold.
    RetryTracker::instance().forceExpireAllForTest();
    RetryTracker::instance().sweep();
    ASSERT_EQ(1u, h_.failed.size());
    EXPECT_EQ(msgId, h_.failed[0]);
    EXPECT_EQ(0u, RetryTracker::instance().pendingCount());

    // Subsequent sweeps are no-ops — no extra retries, no extra failure
    // notifications.
    RetryTracker::instance().forceExpireAllForTest();
    RetryTracker::instance().sweep();
    EXPECT_EQ(static_cast<size_t>(RetryTracker::kMaxAttempts), h_.sent.size());
    EXPECT_EQ(1u, h_.failed.size());
}

// A mid-retry ack should still stop further resends.
TEST_F(RetryTrackerTest, AckMidRetryStopsFurtherResends) {
    constexpr uint64_t msgId = 7;
    RetryTracker::instance().track(msgId, kFromUid, kToUid,
                                    "frame-7", "blob-7", "cli-7");
    RetryTracker::instance().forceExpireAllForTest();
    RetryTracker::instance().sweep();          // 1 resend
    ASSERT_EQ(1u, h_.sent.size());
    RetryTracker::instance().onAck(msgId);     // client confirms
    RetryTracker::instance().forceExpireAllForTest();
    RetryTracker::instance().sweep();          // should be no-op
    EXPECT_EQ(1u, h_.sent.size());
    EXPECT_TRUE(h_.failed.empty());
    EXPECT_EQ(0u, RetryTracker::instance().pendingCount());
}

// An offline recipient still gets attempted (SendFn returns false), and
// after kMaxAttempts the sender is notified of failure just the same.
TEST_F(RetryTrackerTest, OfflineRecipientFallsThroughToGiveUp) {
    constexpr uint64_t msgId = 55;
    h_.offlineUids[kToUid] = true;
    RetryTracker::instance().track(msgId, kFromUid, kToUid,
                                    "frame-55", "blob-55", "cli-55");
    for (int i = 0; i <= RetryTracker::kMaxAttempts; ++i) {
        RetryTracker::instance().forceExpireAllForTest();
        RetryTracker::instance().sweep();
    }
    EXPECT_EQ(static_cast<size_t>(RetryTracker::kMaxAttempts), h_.sent.size());
    ASSERT_EQ(1u, h_.failed.size());
    EXPECT_EQ(msgId, h_.failed[0]);
}

// Zero msg_ids are silently ignored — nextMsgId() never returns 0 in
// production, but this is a defensive guard worth locking in.
TEST_F(RetryTrackerTest, ZeroMsgIdIsRejected) {
    RetryTracker::instance().track(0, kFromUid, kToUid, "x", "x", "x");
    EXPECT_EQ(0u, RetryTracker::instance().pendingCount());
}
