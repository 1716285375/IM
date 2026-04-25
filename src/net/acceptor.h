#pragma once

#include "net/channel.h"
#include "net/socket.h"
#include "net/inet_address.h"

#include <functional>

class EventLoop;

/// Runs in the main reactor loop. Listens on a port and accepts
/// new connections, handing them off via a callback.
class Acceptor {
public:
    using NewConnectionCallback =
        std::function<void(Socket connSock, const InetAddress& peerAddr)>;

    Acceptor(EventLoop* loop, const InetAddress& listenAddr, bool reusePort);
    ~Acceptor();

    Acceptor(const Acceptor&) = delete;
    Acceptor& operator=(const Acceptor&) = delete;

    void setNewConnectionCallback(NewConnectionCallback cb) {
        newConnectionCallback_ = std::move(cb);
    }

    void listen();
    [[nodiscard]] bool listening() const { return listening_; }

private:
    void handleRead();   // accept loop (ET mode — drain all pending)

    EventLoop*            loop_;
    Socket                listenSocket_;
    Channel               listenChannel_;
    NewConnectionCallback newConnectionCallback_;
    bool                  listening_ = false;
};
