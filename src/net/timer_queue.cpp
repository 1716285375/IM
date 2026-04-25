#include "net/timer_queue.h"
#include "net/event_loop.h"
#include "common/logger.h"

#include <sys/timerfd.h>
#include <unistd.h>
#include <cstring>
#include <cassert>

// ----- Timer -----

static std::atomic<uint64_t> s_nextId_{0};

Timer::Timer(TimerCallback cb, TimePoint when, Duration interval_)
    : callback(std::move(cb)),
      expiration(when),
      interval(interval_),
      repeat(interval_ > Duration::zero()),
      id(s_nextId_.fetch_add(1, std::memory_order_relaxed)) {}

void Timer::restart(TimePoint now) {
    if (repeat) {
        expiration = now + interval;
    } else {
        expiration = TimePoint{};
    }
}

// ----- helpers -----

static int createTimerFd() {
    int fd = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (fd < 0) {
        LOG_FATAL("timerfd_create() failed: ", std::strerror(errno));
    }
    return fd;
}

static struct timespec toTimeSpec(Timer::TimePoint when) {
    auto dur = when - Timer::Clock::now();
    auto secs = std::chrono::duration_cast<std::chrono::seconds>(dur);
    auto ns   = std::chrono::duration_cast<std::chrono::nanoseconds>(dur - secs);

    struct timespec ts{};
    ts.tv_sec  = (secs.count() > 0) ? secs.count() : 0;
    ts.tv_nsec = (ns.count() > 0)   ? ns.count()   : 0;
    // Ensure at least 100us so the timer actually fires
    if (ts.tv_sec == 0 && ts.tv_nsec < 100000) {
        ts.tv_nsec = 100000;
    }
    return ts;
}

// ----- TimerQueue -----

std::atomic<uint64_t> TimerQueue::s_nextId_{0};

TimerQueue::TimerQueue(EventLoop* loop)
    : loop_(loop),
      timerFd_(createTimerFd()),
      timerChannel_(loop, timerFd_)
{
    timerChannel_.setReadCallback([this] { handleRead(); });
    timerChannel_.enableReading();
}

TimerQueue::~TimerQueue() {
    timerChannel_.disableAll();
    timerChannel_.remove();
    ::close(timerFd_);
}

uint64_t TimerQueue::addTimer(TimerCallback cb,
                              TimePoint when,
                              Timer::Duration interval) {
    auto timer = std::make_shared<Timer>(std::move(cb), when, interval);
    uint64_t id = timer->id;

    loop_->runInLoop([this, t = std::move(timer)]() mutable {
        addTimerInLoop(std::move(t));
    });
    return id;
}

void TimerQueue::cancel(uint64_t timerId) {
    loop_->runInLoop([this, timerId] { cancelInLoop(timerId); });
}

void TimerQueue::addTimerInLoop(std::shared_ptr<Timer> timer) {
    loop_->assertInLoopThread();
    bool earliestChanged = insert(std::move(timer));
    if (earliestChanged) {
        resetTimerFd(timers_.begin()->first);
    }
}

void TimerQueue::cancelInLoop(uint64_t timerId) {
    loop_->assertInLoopThread();
    for (auto it = timers_.begin(); it != timers_.end(); ++it) {
        if (it->second->id == timerId) {
            timers_.erase(it);
            return;
        }
    }
}

void TimerQueue::handleRead() {
    loop_->assertInLoopThread();

    // Drain the timerfd
    uint64_t howmany = 0;
    ssize_t n = ::read(timerFd_, &howmany, sizeof(howmany));
    if (n != sizeof(howmany)) {
        LOG_ERROR("TimerQueue::handleRead() reads ", n, " bytes");
    }

    auto now = Timer::Clock::now();
    auto expired = getExpired(now);

    for (const auto& [tp, timer] : expired) {
        timer->run();
    }

    reset(expired, now);
}

std::vector<TimerQueue::Entry> TimerQueue::getExpired(TimePoint now) {
    std::vector<Entry> expired;
    auto it = timers_.upper_bound(now);
    std::move(timers_.begin(), it, std::back_inserter(expired));
    timers_.erase(timers_.begin(), it);
    return expired;
}

void TimerQueue::reset(const std::vector<Entry>& expired, TimePoint now) {
    for (const auto& [tp, timer] : expired) {
        if (timer->repeat) {
            timer->restart(now);
            insert(timer);
        }
    }

    if (!timers_.empty()) {
        resetTimerFd(timers_.begin()->first);
    }
}

bool TimerQueue::insert(std::shared_ptr<Timer> timer) {
    bool earliestChanged = false;
    auto when = timer->expiration;

    if (timers_.empty() || when < timers_.begin()->first) {
        earliestChanged = true;
    }

    timers_.emplace(when, std::move(timer));
    return earliestChanged;
}

void TimerQueue::resetTimerFd(TimePoint expiration) {
    struct itimerspec newValue{};
    newValue.it_value = toTimeSpec(expiration);

    if (::timerfd_settime(timerFd_, 0, &newValue, nullptr) < 0) {
        LOG_ERROR("timerfd_settime error: ", std::strerror(errno));
    }
}
