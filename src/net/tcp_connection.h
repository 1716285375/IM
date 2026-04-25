#pragma once

#include "net/buffer.h"
#include "net/callbacks.h"
#include "net/inet_address.h"

#include <any>
#include <atomic>
#include <memory>
#include <string>
#include <string_view>

class Channel;
class EventLoop;
class Socket;

/// Represents one TCP connection.  Managed via shared_ptr lifecycle:
/// TcpServer keeps a shared_ptr; Channel callbacks capture shared_ptr
/// from shared_from_this() to prevent premature destruction.
class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
public:
    // If the per-connection output buffer grows beyond this many bytes the
    // connection is force-closed and Metrics::backpressureDisconnectsTotal
    // is bumped.  4 MB is generous for an IM fan-out (tens of thousands of
    // small frames) but low enough to contain a runaway slow consumer
    // before it becomes a memory risk.
    static constexpr size_t kOutputHighWaterMark = 4ull * 1024 * 1024;

    TcpConnection(EventLoop* loop,
                  std::string name,
                  Socket socket,
                  const InetAddress& localAddr,
                  const InetAddress& peerAddr);
    ~TcpConnection();

    TcpConnection(const TcpConnection&) = delete;
    TcpConnection& operator=(const TcpConnection&) = delete;

    // --- accessors ---
    [[nodiscard]] EventLoop*          getLoop()     const { return loop_; }
    [[nodiscard]] const std::string&  name()        const { return name_; }
    [[nodiscard]] const InetAddress&  localAddress() const { return localAddr_; }
    [[nodiscard]] const InetAddress&  peerAddress()  const { return peerAddr_; }
    [[nodiscard]] bool connected() const { return state_ == kConnected; }

    // --- user callbacks ---
    void setConnectionCallback(ConnectionCallback cb)     { connectionCallback_ = std::move(cb); }
    void setMessageCallback(MessageCallback cb)           { messageCallback_ = std::move(cb); }
    void setWriteCompleteCallback(WriteCompleteCallback cb){ writeCompleteCallback_ = std::move(cb); }
    void setCloseCallback(CloseCallback cb)               { closeCallback_ = std::move(cb); }

    // --- context (for business-layer data, e.g. Session) ---
    void setContext(std::any ctx) { context_ = std::move(ctx); }
    [[nodiscard]] const std::any& getContext() const { return context_; }
    [[nodiscard]] std::any& getMutableContext() { return context_; }

    // --- send data (thread-safe) ---
    void send(std::string_view message);
    void send(const void* data, size_t len);

    // --- shutdown / force close ---
    void shutdown();
    void forceClose();

    // --- called by TcpServer ---
    void connectEstablished();   // first call after creation
    void connectDestroyed();     // final call before destruction

    void setTcpNoDelay(bool on);

private:
    enum State { kDisconnected, kConnecting, kConnected, kDisconnecting };

    void setState(State s) { state_ = s; }

    void handleRead();
    void handleWrite();
    void handleClose();
    void handleError();

    void sendInLoop(const void* data, size_t len);
    void shutdownInLoop();
    void forceCloseInLoop();

    EventLoop*                loop_;
    const std::string         name_;
    std::atomic<State>        state_{kConnecting};

    std::unique_ptr<Socket>   socket_;
    std::unique_ptr<Channel>  channel_;
    const InetAddress         localAddr_;
    const InetAddress         peerAddr_;

    ConnectionCallback        connectionCallback_;
    MessageCallback           messageCallback_;
    WriteCompleteCallback     writeCompleteCallback_;
    CloseCallback             closeCallback_;

    Buffer                    inputBuffer_;
    Buffer                    outputBuffer_;

    std::any                  context_;
};
