#pragma once

#include "net/callbacks.h"
#include "net/inet_address.h"
#include "net/socket.h"

#include <atomic>
#include <memory>
#include <string>
#include <unordered_map>

class Acceptor;
class EventLoop;
class EventLoopThreadPool;

/// Top-level server class. Owns:
///   - Acceptor (main reactor, accepts new connections)
///   - EventLoopThreadPool (sub reactors, handle I/O)
///   - All active TcpConnection objects (shared_ptr)
class TcpServer {
public:
    TcpServer(EventLoop* loop,
              const InetAddress& listenAddr,
              std::string name,
              bool reusePort = true);
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    void setThreadNum(int numThreads);

    /// Start listening (idempotent).
    void start();

    // --- user-facing callbacks ---
    void setConnectionCallback(ConnectionCallback cb)      { connectionCallback_ = std::move(cb); }
    void setMessageCallback(MessageCallback cb)            { messageCallback_ = std::move(cb); }
    void setWriteCompleteCallback(WriteCompleteCallback cb) { writeCompleteCallback_ = std::move(cb); }

    [[nodiscard]] EventLoop*         getLoop()  const { return loop_; }
    [[nodiscard]] const std::string& name()     const { return name_; }

private:
    /// Called by Acceptor when a new connection is accepted.
    void newConnection(Socket connSock, const InetAddress& peerAddr);

    /// Called by TcpConnection on close.
    void removeConnection(const TcpConnectionPtr& conn);
    void removeConnectionInLoop(const TcpConnectionPtr& conn);

    EventLoop*                                   loop_;        // main reactor
    const std::string                            name_;
    const std::string                            ipPort_;
    std::unique_ptr<Acceptor>                    acceptor_;
    std::unique_ptr<EventLoopThreadPool>         threadPool_;

    ConnectionCallback                           connectionCallback_;
    MessageCallback                              messageCallback_;
    WriteCompleteCallback                        writeCompleteCallback_;

    std::atomic<int>                             started_{0};
    int                                          nextConnId_ = 1;
    std::unordered_map<std::string, TcpConnectionPtr> connections_;
};
