#pragma once

#include <functional>
#include <cstdint>

class EventLoop;

/// Binds an fd to its interested events and dispatch callbacks.
/// Does NOT own the fd — the owner (Socket / TcpConnection / Acceptor)
/// is responsible for closing it.
class Channel {
public:
    using EventCallback = std::function<void()>;

    Channel(EventLoop* loop, int fd);
    ~Channel();

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    // --- event dispatch ---
    void handleEvent();

    // --- callback setters ---
    void setReadCallback(EventCallback cb)  { readCallback_  = std::move(cb); }
    void setWriteCallback(EventCallback cb) { writeCallback_ = std::move(cb); }
    void setCloseCallback(EventCallback cb) { closeCallback_ = std::move(cb); }
    void setErrorCallback(EventCallback cb) { errorCallback_ = std::move(cb); }

    // --- interest management ---
    void enableReading()  { events_ |=  kReadEvent;  update(); }
    void disableReading() { events_ &= ~kReadEvent;  update(); }
    void enableWriting()  { events_ |=  kWriteEvent; update(); }
    void disableWriting() { events_ &= ~kWriteEvent; update(); }
    void disableAll()     { events_ = kNoneEvent;    update(); }

    [[nodiscard]] bool isWriting()  const { return events_ & kWriteEvent; }
    [[nodiscard]] bool isReading()  const { return events_ & kReadEvent; }
    [[nodiscard]] bool isNoneEvent() const { return events_ == kNoneEvent; }

    // --- accessors ---
    [[nodiscard]] int      fd()     const { return fd_; }
    [[nodiscard]] uint32_t events() const { return events_; }
    [[nodiscard]] EventLoop* ownerLoop() const { return loop_; }

    void setRevents(uint32_t revt) { revents_ = revt; }

    // --- index for Epoller (kNew / kAdded / kDeleted) ---
    [[nodiscard]] int index() const { return index_; }
    void setIndex(int idx) { index_ = idx; }

    /// Remove this channel from its EventLoop's poller.
    void remove();

private:
    void update();

    static constexpr uint32_t kNoneEvent  = 0;
    static constexpr uint32_t kReadEvent  = 0x001 | 0x2000;  // EPOLLIN | EPOLLET
    static constexpr uint32_t kWriteEvent = 0x004;             // EPOLLOUT

    EventLoop* loop_;
    const int  fd_;
    uint32_t   events_  = kNoneEvent;
    uint32_t   revents_ = 0;
    int        index_   = -1;   // -1 = kNew (not yet added to epoll)

    EventCallback readCallback_;
    EventCallback writeCallback_;
    EventCallback closeCallback_;
    EventCallback errorCallback_;
};
