#pragma once

#include <condition_variable>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

class EventLoop;

/// Creates a dedicated thread that runs an EventLoop.
/// getLoop() blocks until the loop is fully initialised.
class EventLoopThread {
public:
    explicit EventLoopThread(std::string name = "");
    ~EventLoopThread();

    EventLoopThread(const EventLoopThread&) = delete;
    EventLoopThread& operator=(const EventLoopThread&) = delete;

    /// Start the thread and return a pointer to its EventLoop.
    /// Blocks until the loop is created inside the thread.
    [[nodiscard]] EventLoop* startLoop();

private:
    void threadFunc();

    EventLoop*              loop_ = nullptr;
    std::thread             thread_;
    std::mutex              mutex_;
    std::condition_variable cond_;
    std::string             name_;
};
