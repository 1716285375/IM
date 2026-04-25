#include "socket.h"

#include <unistd.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <stdexcept>
#include <cstring>

Socket Socket::createTcp() {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        throw std::runtime_error(
            std::string("socket() failed: ") + std::strerror(errno)
        );
    }
    return Socket(fd);
}

Socket::Socket(int fd) : fd_(fd) {}

Socket::~Socket() {
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

Socket::Socket(Socket&& other) noexcept : fd_ (other.fd_) {
    other.fd_ = -1;
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        if (fd_ >= 0) {
            ::close(fd_);
        }
        fd_ = other.fd_;
        other.fd_ = -1;
    }
    return *this;
}

void Socket::bind(const InetAddress& addr) {
    const auto& sa = addr.getSockAddr();
    if (::bind(fd_, reinterpret_cast<const sockaddr*>(&sa), sizeof(sa)) < 0) {
        throw std::runtime_error(
            std::string("bind() failed: ") + std::strerror(errno)
        );
    }
}

void Socket::listen(int backing) {
    if (::listen(fd_, backing) < 0) {
        throw std::runtime_error(
            std::string("listen() failed: ") + std::strerror(errno)
        );
    }
}

std::pair<Socket, InetAddress> Socket::accept() {
    sockaddr_in peerAddr{};
    socklen_t addrLen = sizeof(peerAddr);

    int connfd = ::accept4(fd_, reinterpret_cast<sockaddr*>(&peerAddr), &addrLen,
                           SOCK_NONBLOCK | SOCK_CLOEXEC);

    if (connfd < 0) {
        throw std::runtime_error(
            std::string("accept4() failed: ") + std::strerror(errno)
        );
    }

    return { Socket(connfd), InetAddress{peerAddr}};
}

std::optional<std::pair<Socket, InetAddress>> Socket::tryAccept() {
    sockaddr_in peerAddr{};
    socklen_t addrLen = sizeof(peerAddr);

    int connfd = ::accept4(fd_, reinterpret_cast<sockaddr*>(&peerAddr), &addrLen,
                           SOCK_NONBLOCK | SOCK_CLOEXEC);

    if (connfd < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return std::nullopt;
        }
        throw std::runtime_error(
            std::string("accept4() failed: ") + std::strerror(errno)
        );
    }

    return std::pair{Socket(connfd), InetAddress(peerAddr)};
}

void Socket::connect(const InetAddress& addr) {
    const auto& sa = addr.getSockAddr();
    if (::connect(fd_, reinterpret_cast<const sockaddr*>(&sa), sizeof(sa)) < 0) {
        throw std::runtime_error(
            std::string("connect() failed: ") + std::strerror(errno)
        );
    }
}

void Socket::setReuseAddr(bool on) {
    int val = on ? 1 : 0;
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &val, sizeof(val));
}

void Socket::setReusePort(bool on) {
    int val = on ? 1 : 0;
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEPORT, &val, sizeof(val));
}

void Socket::setTcpNoDelay(bool on) {
    int val = on ? 1 : 0;
    ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &val, sizeof(val));
}

void Socket::setNonBlocking() {
    int flags = ::fcntl(fd_, F_GETFL, 0);
    ::fcntl(fd_, F_SETFL, flags | O_NONBLOCK);
}

void Socket::shutdownWrite() {
    ::shutdown(fd_, SHUT_WR);
}