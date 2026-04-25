#pragma once

#include "net/callbacks.h"
#include "net/channel.h"

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <atomic>

class EventLoop;

/// A single timer entry.
struct Timer {
    using Clock     = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration  = Clock::duration;

    TimerCallback callback;
    TimePoint     expiration;
    Duration      interval;     // zero = one-shot
    bool          repeat;
    uint64_t      id;

    Timer(TimerCallback cb, TimePoint when, Duration interval_);
    void run() const { callback(); }
    void restart(TimePoint now);
};

/// Manages timers using a timerfd integrated into the EventLoop's Epoller.
/// Timers are stored in a sorted multimap keyed by expiration time.
class TimerQueue {
public:
    using TimePoint = Timer::TimePoint;

    explicit TimerQueue(EventLoop* loop);
    ~TimerQueue();

    TimerQueue(const TimerQueue&) = delete;
    TimerQueue& operator=(const TimerQueue&) = delete;

    /// Schedule a timer. Thread-safe (posts to loop thread).
    /// Returns a unique timer id.
    uint64_t addTimer(TimerCallback cb,
                      TimePoint when,
                      Timer::Duration interval = Timer::Duration::zero());

    /// Cancel a timer by id. Thread-safe.
    void cancel(uint64_t timerId);

private:
    using Entry    = std::pair<TimePoint, std::shared_ptr<Timer>>;
    using TimerMap = std::multimap<TimePoint, std::shared_ptr<Timer>>;

    void handleRead();                              // timerfd readable
    void addTimerInLoop(std::shared_ptr<Timer> timer);
    void cancelInLoop(uint64_t timerId);

    std::vector<Entry> getExpired(TimePoint now);   // extract expired timers
    void reset(const std::vector<Entry>& expired, TimePoint now);
    bool insert(std::shared_ptr<Timer> timer);      // returns true if earliest changed
    void resetTimerFd(TimePoint expiration);

    EventLoop*  loop_;
    int         timerFd_;
    Channel     timerChannel_;
    TimerMap    timers_;

    static std::atomic<uint64_t> s_nextId_;
};
