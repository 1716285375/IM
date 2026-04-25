#include "codec/message_dispatcher.h"
#include "common/logger.h"

MessageDispatcher& MessageDispatcher::instance() {
    static MessageDispatcher disp;
    return disp;
}

void MessageDispatcher::registerHandler(uint16_t msgType, Handler handler) {
    handlers_[msgType] = std::move(handler);
}

void MessageDispatcher::dispatch(const TcpConnectionPtr& conn,
                                  uint16_t msgType,
                                  uint32_t seqId,
                                  std::string_view body) const
{
    auto it = handlers_.find(msgType);
    if (it != handlers_.end()) {
        it->second(conn, seqId, body);
    } else {
        LOG_WARN("MessageDispatcher: no handler for msgType=", msgType,
                 " seqId=", seqId, " bodyLen=", body.size());
    }
}
