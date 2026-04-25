#include "net/event_loop_thread.h"
#include "net/event_loop.h"

EventLoopThread::EventLoopThread(std::string name)
    : name_(std::move(name)) {}

EventLoopThread::~EventLoopThread() {
    if (loop_) {
        loop_->quit();
    }
    if (thread_.joinable()) {
        thread_.join();
    }
}

EventLoop* EventLoopThread::startLoop() {
    thread_ = std::thread([this] { threadFunc(); });

    EventLoop* loop = nullptr;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        cond_.wait(lock, [this] { return loop_ != nullptr; });
        loop = loop_;
    }
    return loop;
}

void EventLoopThread::threadFunc() {
    EventLoop loop;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        loop_ = &loop;
        cond_.notify_one();
    }

    loop.loop();   // blocks until quit

    std::lock_guard<std::mutex> lock(mutex_);
    loop_ = nullptr;
}
