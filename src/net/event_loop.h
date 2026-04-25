#pragma once

#include "net/callbacks.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

class Channel;
class Epoller;
class TimerQueue;

/// One-loop-per-thread event loop.
/// Owns an Epoller, dispatches Channel events, and executes
/// cross-thread pending functors via eventfd wakeup.
class EventLoop {
public:
    EventLoop();
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    /// Start the event loop (blocks until quit() is called).
    void loop();

    /// Signal the loop to stop after the current iteration.
    void quit();

    /// Run cb in the loop thread. If called from the loop thread,
    /// executes immediately; otherwise queues and wakes up.
    void runInLoop(Functor cb);

    /// Always queues cb into pendingFunctors_.
    void queueInLoop(Functor cb);

    // --- Channel management (delegated to Epoller) ---
    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);
    [[nodiscard]] bool hasChannel(Channel* channel) const;

    // --- Timer API ---
    using TimePoint = std::chrono::steady_clock::time_point;
    using Duration  = std::chrono::steady_clock::duration;

    /// Run cb at time `when`. Returns timer id.
    uint64_t runAt(TimePoint when, TimerCallback cb);

    /// Run cb after `delay`. Returns timer id.
    uint64_t runAfter(Duration delay, TimerCallback cb);

    /// Run cb every `interval`, starting after `interval`. Returns timer id.
    uint64_t runEvery(Duration interval, TimerCallback cb);

    /// Cancel a timer by id.
    void cancelTimer(uint64_t timerId);

    /// Assert that the caller is in the loop's owning thread.
    void assertInLoopThread() const;
    [[nodiscard]] bool isInLoopThread() const {
        return threadId_ == std::this_thread::get_id();
    }

private:
    void wakeup();
    void handleRead();           // drain eventfd
    void doPendingFunctors();

    std::atomic<bool>              looping_{false};
    std::atomic<bool>              quit_{false};
    const std::thread::id          threadId_;

    std::unique_ptr<Epoller>       epoller_;
    std::unique_ptr<TimerQueue>    timerQueue_;
    int                            wakeupFd_;
    std::unique_ptr<Channel>       wakeupChannel_;

    std::vector<Channel*>          activeChannels_;

    std::mutex                     mutex_;
    std::vector<Functor>           pendingFunctors_;   // guarded by mutex_
    std::atomic<bool>              callingPendingFunctors_{false};

    static constexpr int kPollTimeoutMs = 10000;   // 10 s
};
