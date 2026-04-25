#include "net/epoller.h"
#include "net/channel.h"
#include "common/logger.h"

#include <unistd.h>
#include <cstring>
#include <cassert>

Epoller::Epoller()
    : epollFd_(::epoll_create1(EPOLL_CLOEXEC)),
      eventBuf_(kInitBufSize)
{
    if (epollFd_ < 0) {
        LOG_FATAL("epoll_create1() failed: ", std::strerror(errno));
    }
}

Epoller::~Epoller() {
    ::close(epollFd_);
}

void Epoller::poll(int timeoutMs, std::vector<Channel*>& activeChannels) {
    int numEvents = ::epoll_wait(epollFd_,
                                 eventBuf_.data(),
                                 static_cast<int>(eventBuf_.size()),
                                 timeoutMs);
    if (numEvents < 0) {
        if (errno != EINTR) {
            LOG_ERROR("epoll_wait() error: ", std::strerror(errno));
        }
        return;
    }

    fillActiveChannels(numEvents, activeChannels);

    // Dynamic expand: if all slots are used, double the buffer
    if (numEvents == static_cast<int>(eventBuf_.size())) {
        eventBuf_.resize(eventBuf_.size() * 2);
    }
}

void Epoller::fillActiveChannels(int numEvents,
                                  std::vector<Channel*>& activeChannels) const
{
    for (int i = 0; i < numEvents; ++i) {
        auto* ch = static_cast<Channel*>(eventBuf_[i].data.ptr);
        ch->setRevents(eventBuf_[i].events);
        activeChannels.push_back(ch);
    }
}

void Epoller::updateChannel(Channel* channel) {
    const int idx = channel->index();

    if (idx == kNew || idx == kDeleted) {
        // New or previously deleted channel — add to epoll
        int fd = channel->fd();
        if (idx == kNew) {
            assert(channels_.find(fd) == channels_.end());
            channels_[fd] = channel;
        } else {
            // kDeleted: already in map, just re-add to epoll
            assert(channels_.find(fd) != channels_.end());
            assert(channels_[fd] == channel);
        }
        channel->setIndex(kAdded);
        epollCtl(EPOLL_CTL_ADD, channel);
    } else {
        // Already added — modify or delete
        assert(channels_.find(channel->fd()) != channels_.end());
        assert(channels_[channel->fd()] == channel);
        if (channel->isNoneEvent()) {
            epollCtl(EPOLL_CTL_DEL, channel);
            channel->setIndex(kDeleted);
        } else {
            epollCtl(EPOLL_CTL_MOD, channel);
        }
    }
}

void Epoller::removeChannel(Channel* channel) {
    int fd = channel->fd();
    assert(channels_.find(fd) != channels_.end());
    assert(channels_[fd] == channel);
    assert(channel->isNoneEvent());

    int idx = channel->index();
    if (idx == kAdded) {
        epollCtl(EPOLL_CTL_DEL, channel);
    }
    channels_.erase(fd);
    channel->setIndex(kNew);
}

bool Epoller::hasChannel(Channel* channel) const {
    auto it = channels_.find(channel->fd());
    return it != channels_.end() && it->second == channel;
}

void Epoller::epollCtl(int op, Channel* channel) {
    epoll_event ev{};
    ev.events   = channel->events();
    ev.data.ptr = channel;

    if (::epoll_ctl(epollFd_, op, channel->fd(), &ev) < 0) {
        if (op == EPOLL_CTL_DEL) {
            LOG_ERROR("epoll_ctl DEL fd=", channel->fd(),
                      " error: ", std::strerror(errno));
        } else {
            LOG_FATAL("epoll_ctl op=", op, " fd=", channel->fd(),
                      " error: ", std::strerror(errno));
        }
    }
}
