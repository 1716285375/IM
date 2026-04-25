#include "net/tcp_connection.h"
#include "net/channel.h"
#include "net/event_loop.h"
#include "net/socket.h"
#include "common/logger.h"
#include "metrics/metrics.h"

#include <cassert>
#include <cerrno>
#include <cstring>
#include <unistd.h>

TcpConnection::TcpConnection(EventLoop* loop,
                             std::string name,
                             Socket socket,
                             const InetAddress& localAddr,
                             const InetAddress& peerAddr)
    : loop_(loop),
      name_(std::move(name)),
      socket_(std::make_unique<Socket>(std::move(socket))),
      channel_(std::make_unique<Channel>(loop, socket_->fd())),
      localAddr_(localAddr),
      peerAddr_(peerAddr)
{
    channel_->setReadCallback([this]  { handleRead();  });
    channel_->setWriteCallback([this] { handleWrite(); });
    channel_->setCloseCallback([this] { handleClose(); });
    channel_->setErrorCallback([this] { handleError(); });

    LOG_DEBUG("TcpConnection::ctor [", name_, "] fd=", socket_->fd());
    socket_->setTcpNoDelay(true);
}

TcpConnection::~TcpConnection() {
    LOG_DEBUG("TcpConnection::dtor [", name_, "] fd=", socket_->fd(),
              " state=", static_cast<int>(state_.load()));
}

// ---------- send (thread-safe) ----------

void TcpConnection::send(std::string_view message) {
    send(message.data(), message.size());
}

void TcpConnection::send(const void* data, size_t len) {
    if (state_ != kConnected) return;

    if (loop_->isInLoopThread()) {
        sendInLoop(data, len);
    } else {
        // Copy the data because it may go out of scope
        auto msg = std::make_shared<std::string>(
            static_cast<const char*>(data), len);
        loop_->runInLoop([this, msg] {
            sendInLoop(msg->data(), msg->size());
        });
    }
}

void TcpConnection::sendInLoop(const void* data, size_t len) {
    loop_->assertInLoopThread();
    if (state_ == kDisconnected) return;

    ssize_t nwrote = 0;
    size_t remaining = len;
    bool faultError = false;

    // If output buffer is empty, try writing directly
    if (!channel_->isWriting() && outputBuffer_.readableBytes() == 0) {
        nwrote = ::write(socket_->fd(), data, len);
        if (nwrote >= 0) {
            remaining -= static_cast<size_t>(nwrote);
            if (remaining == 0 && writeCompleteCallback_) {
                loop_->queueInLoop([self = shared_from_this()] {
                    self->writeCompleteCallback_(self);
                });
            }
        } else {
            nwrote = 0;
            if (errno != EWOULDBLOCK) {
                LOG_ERROR("TcpConnection::sendInLoop write error");
                if (errno == EPIPE || errno == ECONNRESET) {
                    faultError = true;
                }
            }
        }
    }

    // If we have remaining data, buffer it and watch EPOLLOUT — but only if
    // the buffer won't blow past the high-water mark.  A slow or stuck peer
    // would otherwise let outputBuffer_ grow without bound under fan-out.
    if (!faultError && remaining > 0) {
        const size_t projected = outputBuffer_.readableBytes() + remaining;
        if (projected > kOutputHighWaterMark) {
            Metrics::instance().backpressureDisconnectsTotal.fetch_add(
                1, std::memory_order_relaxed);
            LOG_WARN("TcpConnection::sendInLoop [", name_,
                     "] outputBuffer would exceed high-water (",
                     projected, " > ", kOutputHighWaterMark,
                     " bytes) — force-closing");
            // Drop the remainder and tear the connection down.  handleClose
            // will clean up the session on the main loop via the close
            // callback.
            outputBuffer_.retrieveAll();
            handleClose();
            return;
        }
        outputBuffer_.append(
            static_cast<const char*>(data) + nwrote, remaining);
        if (!channel_->isWriting()) {
            channel_->enableWriting();
        }
    }
}

// ---------- shutdown ----------

void TcpConnection::shutdown() {
    if (state_ == kConnected) {
        setState(kDisconnecting);
        loop_->runInLoop([this] { shutdownInLoop(); });
    }
}

void TcpConnection::shutdownInLoop() {
    loop_->assertInLoopThread();
    if (!channel_->isWriting()) {
        socket_->shutdownWrite();
    }
}

void TcpConnection::forceClose() {
    if (state_ == kConnected || state_ == kDisconnecting) {
        setState(kDisconnecting);
        loop_->queueInLoop([self = shared_from_this()] {
            self->forceCloseInLoop();
        });
    }
}

void TcpConnection::forceCloseInLoop() {
    loop_->assertInLoopThread();
    if (state_ == kConnected || state_ == kDisconnecting) {
        handleClose();
    }
}

// ---------- TcpServer lifecycle hooks ----------

void TcpConnection::connectEstablished() {
    loop_->assertInLoopThread();
    assert(state_ == kConnecting);
    setState(kConnected);

    channel_->enableReading();

    if (connectionCallback_) {
        connectionCallback_(shared_from_this());
    }
}

void TcpConnection::connectDestroyed() {
    loop_->assertInLoopThread();
    if (state_ == kConnected) {
        setState(kDisconnected);
        channel_->disableAll();
        if (connectionCallback_) {
            connectionCallback_(shared_from_this());
        }
    }
    channel_->remove();
}

void TcpConnection::setTcpNoDelay(bool on) {
    socket_->setTcpNoDelay(on);
}

// ---------- Channel event handlers ----------

void TcpConnection::handleRead() {
    loop_->assertInLoopThread();
    int savedErrno = 0;
    ssize_t n = inputBuffer_.readFd(socket_->fd(), savedErrno);

    if (n > 0) {
        if (messageCallback_) {
            messageCallback_(shared_from_this(), inputBuffer_);
        }
    } else if (n == 0) {
        handleClose();
    } else {
        errno = savedErrno;
        LOG_ERROR("TcpConnection::handleRead [", name_, "] errno=", savedErrno);
        handleError();
    }
}

void TcpConnection::handleWrite() {
    loop_->assertInLoopThread();

    if (channel_->isWriting()) {
        int savedErrno = 0;
        ssize_t n = outputBuffer_.writeFd(socket_->fd(), savedErrno);

        if (n > 0) {
            if (outputBuffer_.readableBytes() == 0) {
                channel_->disableWriting();
                if (writeCompleteCallback_) {
                    loop_->queueInLoop([self = shared_from_this()] {
                        self->writeCompleteCallback_(self);
                    });
                }
                if (state_ == kDisconnecting) {
                    shutdownInLoop();
                }
            }
        } else {
            LOG_ERROR("TcpConnection::handleWrite [", name_, "] error");
        }
    }
}

void TcpConnection::handleClose() {
    loop_->assertInLoopThread();
    LOG_INFO("TcpConnection::handleClose [", name_, "] fd=", socket_->fd());

    setState(kDisconnected);
    channel_->disableAll();

    TcpConnectionPtr guard(shared_from_this());
    if (connectionCallback_) {
        connectionCallback_(guard);
    }
    if (closeCallback_) {
        closeCallback_(guard);
    }
}

void TcpConnection::handleError() {
    int optval = 0;
    socklen_t optlen = sizeof(optval);
    int err = 0;

    if (::getsockopt(socket_->fd(), SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0) {
        err = errno;
    } else {
        err = optval;
    }
    LOG_ERROR("TcpConnection::handleError [", name_, "] SO_ERROR=", err,
              " ", std::strerror(err));
}
