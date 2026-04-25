#pragma once

#include <memory>
#include <string>
#include <vector>

class EventLoop;
class EventLoopThread;

/// Pool of EventLoopThreads. Distributes connections round-robin.
/// If numThreads == 0, the baseLoop handles everything (single-thread mode).
class EventLoopThreadPool {
public:
    EventLoopThreadPool(EventLoop* baseLoop, std::string name);
    ~EventLoopThreadPool();

    EventLoopThreadPool(const EventLoopThreadPool&) = delete;
    EventLoopThreadPool& operator=(const EventLoopThreadPool&) = delete;

    void setThreadNum(int numThreads) { numThreads_ = numThreads; }

    /// Create threads and start their loops.
    void start();

    /// Round-robin: return the next EventLoop.
    [[nodiscard]] EventLoop* getNextLoop();

    [[nodiscard]] bool started() const { return started_; }

private:
    EventLoop*                                    baseLoop_;
    std::string                                   name_;
    bool                                          started_ = false;
    int                                           numThreads_ = 0;
    int                                           next_ = 0;
    std::vector<std::unique_ptr<EventLoopThread>> threads_;
    std::vector<EventLoop*>                       loops_;
};
