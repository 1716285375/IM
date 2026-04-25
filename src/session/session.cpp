#include "session/session.h"

Session::Session(uint64_t userId, const TcpConnectionPtr& conn)
    : userId_(userId),
      conn_(conn),
      createTime_(Clock::now())
{
    updateActivity();
}
