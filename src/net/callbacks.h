#pragma once

#include <functional>
#include <memory>

class TcpConnection;
class Buffer;

using TcpConnectionPtr   = std::shared_ptr<TcpConnection>;
using ConnectionCallback  = std::function<void(const TcpConnectionPtr&)>;
using MessageCallback     = std::function<void(const TcpConnectionPtr&, Buffer&)>;
using WriteCompleteCallback = std::function<void(const TcpConnectionPtr&)>;
using CloseCallback       = std::function<void(const TcpConnectionPtr&)>;
using TimerCallback       = std::function<void()>;
using Functor             = std::function<void()>;
