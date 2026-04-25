#include "db/mysql_pool.h"
#include "common/logger.h"

#include <stdexcept>
#include <cstring>

// --- MysqlConn ---

bool MysqlConn::query(const std::string& sql) {
    if (::mysql_query(conn_, sql.c_str()) != 0) {
        LOG_ERROR("MySQL query error: ", ::mysql_error(conn_), " SQL: ", sql);
        return false;
    }
    return true;
}

MYSQL_RES* MysqlConn::queryResult(const std::string& sql) {
    if (!query(sql)) return nullptr;
    return ::mysql_store_result(conn_);
}

std::string MysqlConn::escape(const std::string& s) const {
    std::string out(s.size() * 2 + 1, '\0');
    unsigned long len = ::mysql_real_escape_string(conn_, out.data(),
                                                    s.c_str(), s.size());
    out.resize(len);
    return out;
}

bool MysqlConn::ping() {
    if (::mysql_ping(conn_) == 0) return true;
    LOG_WARN("MySQL ping failed: ", ::mysql_error(conn_));
    return false;
}

// --- MysqlPool ---

MysqlPool::MysqlPool(Config cfg) : cfg_(std::move(cfg)) {
    for (int i = 0; i < cfg_.poolSize; ++i) {
        pool_.push(createConnection());
    }
    LOG_INFO("MysqlPool created with ", cfg_.poolSize, " connections to ",
             cfg_.host, ":", cfg_.port, "/", cfg_.database);
}

MysqlPool::~MysqlPool() {
    std::lock_guard lock(mutex_);
    while (!pool_.empty()) pool_.pop();   // unique_ptr dtors close each conn
}

std::unique_ptr<MysqlConn> MysqlPool::createConnection() const {
    MYSQL* conn = ::mysql_init(nullptr);
    if (!conn) throw std::runtime_error("mysql_init() failed");

    // Enable auto-reconnect
    bool reconnect = true;
    ::mysql_options(conn, MYSQL_OPT_RECONNECT, &reconnect);
    unsigned int connectTimeout = 5;
    ::mysql_options(conn, MYSQL_OPT_CONNECT_TIMEOUT, &connectTimeout);

    if (!::mysql_real_connect(conn,
                              cfg_.host.c_str(),
                              cfg_.user.c_str(),
                              cfg_.password.c_str(),
                              cfg_.database.c_str(),
                              cfg_.port,
                              nullptr, 0))
    {
        std::string err = ::mysql_error(conn);
        ::mysql_close(conn);
        throw std::runtime_error("mysql_real_connect() failed: " + err);
    }

    // Set UTF-8 charset
    ::mysql_set_character_set(conn, "utf8mb4");
    return std::make_unique<MysqlConn>(conn);
}

std::unique_ptr<MysqlConn> MysqlPool::acquire(
    std::chrono::milliseconds timeout)
{
    std::unique_lock lock(mutex_);
    if (!cond_.wait_for(lock, timeout, [this] { return !pool_.empty(); })) {
        LOG_ERROR("MysqlPool::acquire() timed out");
        return nullptr;
    }

    auto conn = std::move(pool_.front());
    pool_.pop();

    // Ping to verify liveness; replace if dead
    if (!conn->ping()) {
        LOG_WARN("MySQL connection dead, replacing");
        try { conn = createConnection(); }
        catch (const std::exception& e) {
            LOG_ERROR("Failed to replace dead MySQL connection: ", e.what());
            return nullptr;
        }
    }
    return conn;
}

void MysqlPool::release(std::unique_ptr<MysqlConn> conn) {
    if (!conn) return;
    {
        std::lock_guard lock(mutex_);
        pool_.push(std::move(conn));
    }
    cond_.notify_one();
}

size_t MysqlPool::available() const {
    std::lock_guard lock(mutex_);
    return pool_.size();
}
