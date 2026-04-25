#include "net/tcp_server.h"
#include "net/acceptor.h"
#include "net/event_loop.h"
#include "net/event_loop_thread_pool.h"
#include "net/tcp_connection.h"
#include "net/socket.h"
#include "common/logger.h"

#include <cassert>

TcpServer::TcpServer(EventLoop* loop,
                     const InetAddress& listenAddr,
                     std::string name,
                     bool reusePort)
    : loop_(loop),
      name_(std::move(name)),
      ipPort_(listenAddr.toIpPort()),
      acceptor_(std::make_unique<Acceptor>(loop, listenAddr, reusePort)),
      threadPool_(std::make_unique<EventLoopThreadPool>(loop, name_))
{
    acceptor_->setNewConnectionCallback(
        [this](Socket sock, const InetAddress& addr) {
            newConnection(std::move(sock), addr);
        });
}

TcpServer::~TcpServer() {
    loop_->assertInLoopThread();
    LOG_INFO("TcpServer::~TcpServer [", name_, "]");

    for (auto& [connName, conn] : connections_) {
        TcpConnectionPtr c(conn);
        conn.reset();
        c->getLoop()->runInLoop([c] { c->connectDestroyed(); });
    }
}

void TcpServer::setThreadNum(int numThreads) {
    assert(numThreads >= 0);
    threadPool_->setThreadNum(numThreads);
}

void TcpServer::start() {
    if (started_++ == 0) {
        threadPool_->start();
        loop_->runInLoop([this] { acceptor_->listen(); });
    }
}

void TcpServer::newConnection(Socket connSock, const InetAddress& peerAddr) {
    loop_->assertInLoopThread();

    // Pick a sub-reactor via round-robin
    EventLoop* ioLoop = threadPool_->getNextLoop();

    std::string connName = name_ + "-" + ipPort_ + "#"
                         + std::to_string(nextConnId_++);

    LOG_INFO("TcpServer::newConnection [", connName,
             "] from ", peerAddr.toIpPort(),
             " -> ioLoop ", ioLoop);

    // Determine local address
    sockaddr_in localSa{};
    socklen_t addrLen = sizeof(localSa);
    ::getsockname(connSock.fd(),
                  reinterpret_cast<sockaddr*>(&localSa), &addrLen);
    InetAddress localAddr(localSa);

    auto conn = std::make_shared<TcpConnection>(
        ioLoop, connName, std::move(connSock), localAddr, peerAddr);

    connections_[connName] = conn;

    conn->setConnectionCallback(connectionCallback_);
    conn->setMessageCallback(messageCallback_);
    conn->setWriteCompleteCallback(writeCompleteCallback_);
    conn->setCloseCallback([this](const TcpConnectionPtr& c) {
        removeConnection(c);
    });

    ioLoop->runInLoop([conn] { conn->connectEstablished(); });
}

void TcpServer::removeConnection(const TcpConnectionPtr& conn) {
    loop_->runInLoop([this, conn] { removeConnectionInLoop(conn); });
}

void TcpServer::removeConnectionInLoop(const TcpConnectionPtr& conn) {
    loop_->assertInLoopThread();
    LOG_INFO("TcpServer::removeConnectionInLoop [", conn->name(), "]");

    connections_.erase(conn->name());

    EventLoop* ioLoop = conn->getLoop();
    ioLoop->runInLoop([conn] { conn->connectDestroyed(); });
}
