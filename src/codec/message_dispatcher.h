#pragma once

#include "net/callbacks.h"

#include <cstdint>
#include <functional>
#include <string_view>
#include <unordered_map>

/// Routes decoded messages to registered handlers by msgType.
/// Thread-safe: handlers are registered at startup before any I/O.
class MessageDispatcher {
public:
    using Handler = std::function<void(const TcpConnectionPtr&,
                                       uint32_t seqId,
                                       std::string_view body)>;

    static MessageDispatcher& instance();

    /// Register a handler for a specific message type.
    void registerHandler(uint16_t msgType, Handler handler);

    /// Dispatch a decoded message to the appropriate handler.
    /// Called by the Codec's messageCallback.
    void dispatch(const TcpConnectionPtr& conn,
                  uint16_t msgType,
                  uint32_t seqId,
                  std::string_view body) const;

private:
    MessageDispatcher() = default;
    ~MessageDispatcher() = default;
    MessageDispatcher(const MessageDispatcher&) = delete;
    MessageDispatcher& operator=(const MessageDispatcher&) = delete;

    std::unordered_map<uint16_t, Handler> handlers_;
};
