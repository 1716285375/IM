#pragma once

#include <string>
#include <string_view>
#include <cstdint>
#include <netinet/in.h>

class InetAddress {
    public:
        explicit InetAddress(uint16_t port);

        InetAddress(std::string_view ip, uint16_t port);

        explicit InetAddress(const sockaddr_in& addr);

        [[nodiscard]] std::string toIp() const;
        [[nodiscard]] uint16_t toPort() const;
        [[nodiscard]] std::string toIpPort() const;

        [[nodiscard]] const sockaddr_in& getSockAddr() const { return addr_; }

    private:
        sockaddr_in addr_{};
};