#include "net/event_loop_thread_pool.h"
#include "net/event_loop.h"
#include "net/event_loop_thread.h"
#include "common/logger.h"

EventLoopThreadPool::EventLoopThreadPool(EventLoop* baseLoop, std::string name)
    : baseLoop_(baseLoop), name_(std::move(name)) {}

EventLoopThreadPool::~EventLoopThreadPool() = default;

void EventLoopThreadPool::start() {
    started_ = true;

    for (int i = 0; i < numThreads_; ++i) {
        auto threadName = name_ + "-" + std::to_string(i);
        auto t = std::make_unique<EventLoopThread>(std::move(threadName));
        loops_.push_back(t->startLoop());
        threads_.push_back(std::move(t));
    }

    LOG_INFO("EventLoopThreadPool [", name_, "] started with ",
             numThreads_, " sub-reactor thread(s)");
}

EventLoop* EventLoopThreadPool::getNextLoop() {
    EventLoop* loop = baseLoop_;

    if (!loops_.empty()) {
        loop = loops_[next_];
        next_ = (next_ + 1) % static_cast<int>(loops_.size());
    }

    return loop;
}
