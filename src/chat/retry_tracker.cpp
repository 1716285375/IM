#include "chat/retry_tracker.h"
#include "cache/redis_client.h"
#include "metrics/metrics.h"
#include "common/logger.h"

#include <utility>
#include <vector>

namespace {
// Cap per-uid offline list depth (mirrors ChatHandler::kOfflineQueueCap).
// Sized to the same value for consistency; if tuning changes there,
// update both sites or factor into a shared constant.
constexpr size_t kOfflineQueueCap = 1000;
}  // namespace

RetryTracker& RetryTracker::instance() {
    static RetryTracker t;
    return t;
}

void RetryTracker::init(std::shared_ptr<RedisClient> redis) {
    std::lock_guard<std::mutex> lk(mu_);
    redis_ = std::move(redis);
}

void RetryTracker::setSendFn(SendFn fn) {
    std::lock_guard<std::mutex> lk(mu_);
    sendFn_ = std::move(fn);
}

void RetryTracker::setNotifyFailedFn(NotifyFn fn) {
    std::lock_guard<std::mutex> lk(mu_);
    notifyFailedFn_ = std::move(fn);
}

std::chrono::milliseconds RetryTracker::backoffFor(int attempts) {
    // The caller of `track()` has already done attempt 0 (the initial
    // live send). Attempt 1 happens after 500 ms, attempt 2 after a
    // further 1 s, attempt 3 after 2 s, attempt 4 after 4 s. Anything
    // beyond `kMaxAttempts` is treated as giveUp.
    switch (attempts) {
        case 0: return std::chrono::milliseconds(500);
        case 1: return std::chrono::milliseconds(1000);
        case 2: return std::chrono::milliseconds(2000);
        default: return std::chrono::milliseconds(4000);
    }
}

size_t RetryTracker::pendingCount() const {
    std::lock_guard<std::mutex> lk(mu_);
    return pending_.size();
}

void RetryTracker::clearForTest() {
    std::lock_guard<std::mutex> lk(mu_);
    pending_.clear();
}

void RetryTracker::forceExpireAllForTest() {
    auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& kv : pending_) {
        kv.second.next_deadline = now;
    }
}

void RetryTracker::track(uint64_t msg_id,
                          uint64_t from_uid,
                          uint64_t to_uid,
                          std::string encoded,
                          std::string offline_blob,
                          std::string client_msg_id) {
    if (msg_id == 0) {
        // Tracking a zero id would collide with "unassigned" everywhere
        // else — defensively skip. Shouldn't happen because nextMsgId()
        // never returns 0.
        return;
    }
    std::lock_guard<std::mutex> lk(mu_);
    PendingEntry e;
    e.msg_id       = msg_id;
    e.from_uid     = from_uid;
    e.to_uid       = to_uid;
    e.encoded      = std::move(encoded);
    e.offline_blob = std::move(offline_blob);
    e.client_msg_id = std::move(client_msg_id);
    e.attempts     = 0;
    e.next_deadline = std::chrono::steady_clock::now() + backoffFor(0);
    pending_[msg_id] = std::move(e);
}

void RetryTracker::onAck(uint64_t msg_id) {
    std::lock_guard<std::mutex> lk(mu_);
    pending_.erase(msg_id);
}

void RetryTracker::sweep() {
    auto now = std::chrono::steady_clock::now();

    // Move ready entries out of the map under the lock so subsequent I/O
    // (TcpConnection::send, Redis LPUSH) runs without holding `mu_`.
    std::vector<PendingEntry> toRetry;
    std::vector<PendingEntry> toGiveUp;

    SendFn   send;
    NotifyFn notify;
    std::shared_ptr<RedisClient> redis;

    {
        std::lock_guard<std::mutex> lk(mu_);
        send   = sendFn_;
        notify = notifyFailedFn_;
        redis  = redis_;

        for (auto it = pending_.begin(); it != pending_.end(); ) {
            if (it->second.next_deadline > now) { ++it; continue; }

            // This entry is due. Bump attempts first so the next_deadline
            // reflects the retry we're about to do.
            it->second.attempts += 1;
            if (it->second.attempts > kMaxAttempts) {
                toGiveUp.push_back(std::move(it->second));
                it = pending_.erase(it);
            } else {
                it->second.next_deadline =
                    now + backoffFor(it->second.attempts);
                toRetry.push_back(it->second);   // copy for I/O outside lock
                ++it;
            }
        }
    }

    // ---- Retries ----
    for (const auto& e : toRetry) {
        bool sent = false;
        if (send) sent = send(e.to_uid, e.encoded);
        Metrics::instance().retryAttemptsTotal.fetch_add(
            1, std::memory_order_relaxed);
        LOG_INFO("RetryTracker: retry msg_id=", e.msg_id,
                 " to_uid=", e.to_uid,
                 " attempt=", e.attempts,
                 " live=", sent ? "yes" : "no");
    }

    // ---- GiveUps: push to offline queue + notify original sender ----
    for (const auto& e : toGiveUp) {
        Metrics::instance().retryGaveUpTotal.fetch_add(
            1, std::memory_order_relaxed);
        LOG_WARN("RetryTracker: giving up msg_id=", e.msg_id,
                 " to_uid=", e.to_uid,
                 " after ", kMaxAttempts, " attempts — ",
                 "falling back to offline queue");

        if (redis) {
            const std::string key = "offline:" + std::to_string(e.to_uid);
            long long len = redis->lpush(key, e.offline_blob);
            if (len > static_cast<long long>(kOfflineQueueCap)) {
                (void)redis->rpop(key);
            }
            Metrics::instance().offlineQueuedTotal.fetch_add(
                1, std::memory_order_relaxed);
        }
        if (notify) notify(e.from_uid, e.msg_id, e.client_msg_id);
    }
}
