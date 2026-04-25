#include "inet_address.h"

#include <arpa/inet.h>
#include <stdexcept>
#include <string>

InetAddress::InetAddress(uint16_t port) {
    addr_.sin_family = AF_INET;
    addr_.sin_addr.s_addr = htonl(INADDR_ANY);
    addr_.sin_port = htons(port);
}

InetAddress::InetAddress(std::string_view ip, uint16_t port) {
    addr_.sin_family = AF_INET;
    addr_.sin_port = htons(port);
    std::string ipStr(ip);
    if(::inet_pton(AF_INET, ipStr.c_str(), &addr_.sin_addr) <= 0) {
        throw std::invalid_argument("Invalid IP address: " + ipStr);
    }
}

InetAddress::InetAddress(const sockaddr_in& addr) : addr_(addr) {}

std::string InetAddress::toIp() const {
    char buf[INET_ADDRSTRLEN]{};
    ::inet_ntop(AF_INET, &addr_.sin_addr, buf, sizeof(buf));
    return buf;
}

uint16_t InetAddress::toPort() const {
    return ntohs(addr_.sin_port);
}

std::string InetAddress::toIpPort() const {
    return toIp() + ":" + std::to_string(toPort());
}