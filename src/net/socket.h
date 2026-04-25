#pragma once

#include "inet_address.h"
#include <utility>
#include <optional>

class Socket {
    public:
        [[nodiscard]] static Socket createTcp();

        explicit Socket(int fd);

        ~Socket();

        Socket(const Socket&) = delete;
        Socket& operator=(const Socket&) = delete;

        Socket(Socket&& other) noexcept;
        Socket& operator=(Socket&& other) noexcept;

        [[nodiscard]] int fd() const { return fd_; }

        void bind(const InetAddress& addr);
        void listen(int backing = SOMAXCONN);
        [[nodiscard]] std::pair<Socket, InetAddress> accept();
        [[nodiscard]] std::optional<std::pair<Socket, InetAddress>> tryAccept();

        void connect(const InetAddress& addr);

        void setReuseAddr(bool on);
        void setReusePort(bool on);
        void setTcpNoDelay(bool on);
        void setNonBlocking();

        void shutdownWrite();
    private:
        int fd_;
};