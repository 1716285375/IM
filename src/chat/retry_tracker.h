#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

class RedisClient;

/// Per-message retry bookkeeping for online single-chat delivery.
///
/// The receiver acknowledges delivery with `MsgAck(status="delivered",
/// msg_id=<server id>)`. Until that ack comes back the server keeps the
/// encoded push frame so it can re-send on a schedule, and — if the
/// receiver never confirms after `kMaxAttempts` retries — falls the
/// message back into the recipient's offline Redis list and tells the
/// original sender with `MsgAck(status="failed")`.
///
/// Thread model:
///   * `track()` / `onAck()` are called from worker-thread `ChatHandler`
///     paths and take `mu_`.
///   * `sweep()` is invoked every 500 ms from the main `EventLoop`
///     timer (see `src/main.cpp`). It moves ready entries out of the
///     map under `mu_` then does all I/O (TcpConnection::send is itself
///     thread-safe, and the RedisClient is used the same way
///     ChatHandler already does) outside the lock so retries can't
///     stall track()/onAck().
///
/// Backoff schedule (ms): 500, 1000, 2000, 4000 — totalling ~7.5 s
/// before the receiver is declared unreachable.
class RetryTracker {
public:
    // ---- send/notify hooks (production wired by init(); tests inject stubs) ----

    /// "Deliver `encoded_frame` to `to_uid`." Returns true on success
    /// (connection was alive), false if the user is now offline.
    using SendFn = std::function<bool(uint64_t to_uid,
                                       const std::string& encoded_frame)>;

    /// "Tell `from_uid` that msg `msg_id` ultimately failed." The
    /// notifier builds and sends a `MsgAck(status="failed",
    /// client_msg_id=...)` over whatever transport the caller chooses.
    using NotifyFn = std::function<void(uint64_t from_uid,
                                         uint64_t msg_id,
                                         const std::string& client_msg_id)>;

    static RetryTracker& instance();

    /// Wire up the offline-fallback store. Called once from `main()`
    /// after RedisClient is constructed. `redis` may be null — giveUp
    /// will then just log without persisting.
    void init(std::shared_ptr<RedisClient> redis);

    /// Install live wiring. Called once from `main()` after SessionManager
    /// is ready. Tests call this with stubs.
    void setSendFn(SendFn fn);
    void setNotifyFailedFn(NotifyFn fn);

    /// Record that `encoded` (a SINGLE_CHAT push frame) has just been
    /// sent to `to_uid`. The next retry is scheduled 500 ms from now.
    /// `from_uid` and `client_msg_id` are needed for the giveUp-time
    /// `MsgAck(status="failed")` sent back to the original sender.
    /// `offline_blob` is the serialized `im::OfflineMessage` used if
    /// retries exhaust and we fall back to the offline queue.
    void track(uint64_t msg_id,
               uint64_t from_uid,
               uint64_t to_uid,
               std::string encoded,
               std::string offline_blob,
               std::string client_msg_id);

    /// The receiver confirmed delivery — drop `msg_id` from the pending
    /// map so `sweep()` stops retrying it. No-op on an unknown id.
    void onAck(uint64_t msg_id);

    /// Invoked by the main-loop timer every 500 ms. Resends any entry
    /// whose `next_deadline` has passed, and falls back to offline +
    /// a failed-ack to the sender after `kMaxAttempts` retries.
    void sweep();

    /// Pending-entry count snapshot (used by the unit test).
    [[nodiscard]] size_t pendingCount() const;

    /// Test hook: wipe all pending entries. Production code should never
    /// need this — the reactor calls `sweep()` on its own cadence.
    void clearForTest();

    /// Test hook: let a unit test drive the sweep/retry/giveUp path
    /// without waiting for wall-clock time. Sets every pending entry's
    /// deadline to `now()` so the very next `sweep()` fires them all.
    void forceExpireAllForTest();

    // Max number of retry attempts (attempts beyond this trigger giveUp).
    static constexpr int kMaxAttempts = 4;

private:
    struct PendingEntry {
        uint64_t msg_id;
        uint64_t from_uid;
        uint64_t to_uid;
        std::string encoded;        // SINGLE_CHAT push frame (resend as-is)
        std::string offline_blob;   // im::OfflineMessage bytes (fallback)
        std::string client_msg_id;  // echoed back in the failed ack
        int attempts;               // 0 before the first retry
        std::chrono::steady_clock::time_point next_deadline;
    };

    static std::chrono::milliseconds backoffFor(int attempts);

    RetryTracker() = default;
    RetryTracker(const RetryTracker&) = delete;
    RetryTracker& operator=(const RetryTracker&) = delete;

    mutable std::mutex mu_;
    std::unordered_map<uint64_t, PendingEntry> pending_;

    // Configured via init() / setSendFn() / setNotifyFailedFn().
    std::shared_ptr<RedisClient> redis_;
    SendFn   sendFn_;
    NotifyFn notifyFailedFn_;
};
