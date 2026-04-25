#include "net/event_loop.h"
#include "net/channel.h"
#include "net/epoller.h"
#include "net/timer_queue.h"
#include "common/logger.h"

#include <sys/eventfd.h>
#include <unistd.h>
#include <cassert>
#include <cerrno>
#include <cstring>

static int createEventFd() {
    int fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        LOG_FATAL("eventfd() failed: ", std::strerror(errno));
    }
    return fd;
}

EventLoop::EventLoop()
    : threadId_(std::this_thread::get_id()),
      epoller_(std::make_unique<Epoller>()),
      timerQueue_(std::make_unique<TimerQueue>(this)),
      wakeupFd_(createEventFd()),
      wakeupChannel_(std::make_unique<Channel>(this, wakeupFd_))
{
    LOG_DEBUG("EventLoop created in thread ", std::this_thread::get_id());
    wakeupChannel_->setReadCallback([this] { handleRead(); });
    wakeupChannel_->enableReading();
}

EventLoop::~EventLoop() {
    wakeupChannel_->disableAll();
    wakeupChannel_->remove();
    ::close(wakeupFd_);
}

void EventLoop::loop() {
    assert(!looping_);
    looping_ = true;
    quit_    = false;

    LOG_INFO("EventLoop ", this, " start looping");

    while (!quit_) {
        activeChannels_.clear();
        epoller_->poll(kPollTimeoutMs, activeChannels_);

        for (auto* channel : activeChannels_) {
            channel->handleEvent();
        }

        doPendingFunctors();
    }

    LOG_INFO("EventLoop ", this, " stop looping");
    looping_ = false;
}

void EventLoop::quit() {
    quit_ = true;
    if (!isInLoopThread()) {
        wakeup();
    }
}

void EventLoop::runInLoop(Functor cb) {
    if (isInLoopThread()) {
        cb();
    } else {
        queueInLoop(std::move(cb));
    }
}

void EventLoop::queueInLoop(Functor cb) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pendingFunctors_.push_back(std::move(cb));
    }
    // Wake up if we're not in the loop thread, or if we're
    // currently executing pending functors (to avoid missing the
    // newly queued one).
    if (!isInLoopThread() || callingPendingFunctors_) {
        wakeup();
    }
}

void EventLoop::updateChannel(Channel* channel) {
    assert(channel->ownerLoop() == this);
    epoller_->updateChannel(channel);
}

void EventLoop::removeChannel(Channel* channel) {
    assert(channel->ownerLoop() == this);
    epoller_->removeChannel(channel);
}

bool EventLoop::hasChannel(Channel* channel) const {
    assert(channel->ownerLoop() == this);
    return epoller_->hasChannel(channel);
}

void EventLoop::assertInLoopThread() const {
    if (!isInLoopThread()) {
        LOG_FATAL("EventLoop::assertInLoopThread - EventLoop ",
                  this, " was created in thread ", threadId_,
                  ", current thread is ", std::this_thread::get_id());
    }
}

void EventLoop::wakeup() {
    uint64_t one = 1;
    ssize_t n = ::write(wakeupFd_, &one, sizeof(one));
    if (n != sizeof(one)) {
        LOG_ERROR("EventLoop::wakeup() writes ", n, " bytes instead of 8");
    }
}

void EventLoop::handleRead() {
    uint64_t one = 0;
    ssize_t n = ::read(wakeupFd_, &one, sizeof(one));
    if (n != sizeof(one)) {
        LOG_ERROR("EventLoop::handleRead() reads ", n, " bytes instead of 8");
    }
}

void EventLoop::doPendingFunctors() {
    std::vector<Functor> functors;
    callingPendingFunctors_ = true;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        functors.swap(pendingFunctors_);
    }

    for (auto& fn : functors) {
        fn();
    }
    callingPendingFunctors_ = false;
}

// ---------- Timer convenience ----------

uint64_t EventLoop::runAt(TimePoint when, TimerCallback cb) {
    return timerQueue_->addTimer(std::move(cb), when);
}

uint64_t EventLoop::runAfter(Duration delay, TimerCallback cb) {
    return runAt(std::chrono::steady_clock::now() + delay, std::move(cb));
}

uint64_t EventLoop::runEvery(Duration interval, TimerCallback cb) {
    auto when = std::chrono::steady_clock::now() + interval;
    return timerQueue_->addTimer(std::move(cb), when, interval);
}

void EventLoop::cancelTimer(uint64_t timerId) {
    timerQueue_->cancel(timerId);
}
