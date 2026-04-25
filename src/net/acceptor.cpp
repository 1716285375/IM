#include "net/acceptor.h"
#include "net/event_loop.h"
#include "common/logger.h"

Acceptor::Acceptor(EventLoop* loop, const InetAddress& listenAddr, bool reusePort)
    : loop_(loop),
      listenSocket_(Socket::createTcp()),
      listenChannel_(loop, listenSocket_.fd())
{
    listenSocket_.setReuseAddr(true);
    if (reusePort) {
        listenSocket_.setReusePort(true);
    }
    listenSocket_.bind(listenAddr);

    listenChannel_.setReadCallback([this] { handleRead(); });
}

Acceptor::~Acceptor() {
    listenChannel_.disableAll();
    listenChannel_.remove();
}

void Acceptor::listen() {
    loop_->assertInLoopThread();
    listening_ = true;
    listenSocket_.listen();
    listenSocket_.setNonBlocking();
    listenChannel_.enableReading();
    LOG_INFO("Acceptor listening on fd=", listenSocket_.fd());
}

void Acceptor::handleRead() {
    loop_->assertInLoopThread();

    // ET mode: drain all pending connections
    while (true) {
        auto result = listenSocket_.tryAccept();
        if (!result) break;  // EAGAIN — no more pending

        auto& [connSock, peerAddr] = *result;
        if (newConnectionCallback_) {
            newConnectionCallback_(std::move(connSock), peerAddr);
        } else {
            LOG_WARN("Acceptor: no newConnectionCallback, dropping connection");
            // connSock destructor closes the fd
        }
    }
}
