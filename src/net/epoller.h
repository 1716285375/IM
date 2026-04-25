#pragma once

#include <vector>
#include <unordered_map>
#include <cstdint>
#include <sys/epoll.h>

class Channel;

/// Epoll wrapper that works with Channel objects.
/// Each Channel is tracked by its fd in a map.
class Epoller {
public:
    Epoller();
    ~Epoller();

    Epoller(const Epoller&) = delete;
    Epoller& operator=(const Epoller&) = delete;

    /// Wait for events and fill activeChannels.
    void poll(int timeoutMs, std::vector<Channel*>& activeChannels);

    /// Add / modify a channel in epoll (called by Channel::update).
    void updateChannel(Channel* channel);

    /// Remove a channel from epoll (called by Channel::remove).
    void removeChannel(Channel* channel);

    [[nodiscard]] bool hasChannel(Channel* channel) const;

private:
    void fillActiveChannels(int numEvents,
                            std::vector<Channel*>& activeChannels) const;

    void epollCtl(int op, Channel* channel);

    // Channel index states
    static constexpr int kNew     = -1;
    static constexpr int kAdded   =  1;
    static constexpr int kDeleted =  2;

    int epollFd_;
    std::vector<epoll_event> eventBuf_;
    std::unordered_map<int, Channel*> channels_;   // fd -> Channel*

    static constexpr int kInitBufSize = 16;
};
