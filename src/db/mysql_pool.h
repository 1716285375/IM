#pragma once

#include <mysql/mysql.h>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <string>

/// RAII wrapper around a raw MYSQL connection.
class MysqlConn {
public:
    explicit MysqlConn(MYSQL* conn) : conn_(conn) {}
    ~MysqlConn() { if (conn_) ::mysql_close(conn_); }

    MysqlConn(const MysqlConn&) = delete;
    MysqlConn& operator=(const MysqlConn&) = delete;
    MysqlConn(MysqlConn&& o) noexcept : conn_(o.conn_) { o.conn_ = nullptr; }

    [[nodiscard]] MYSQL* raw() const { return conn_; }

    /// Execute a query. Returns true on success.
    bool query(const std::string& sql);

    /// Execute and return result (caller must mysql_free_result).
    [[nodiscard]] MYSQL_RES* queryResult(const std::string& sql);

    /// Escape a string value for safe inclusion in SQL.
    [[nodiscard]] std::string escape(const std::string& s) const;

    /// Ping to check liveness; reconnects if needed. Returns false if dead.
    bool ping();

private:
    MYSQL* conn_;
};

/// Thread-safe connection pool.
class MysqlPool {
public:
    struct Config {
        std::string host;
        uint16_t    port{3306};
        std::string user;
        std::string password;
        std::string database;
        int         poolSize{8};
    };

    explicit MysqlPool(Config cfg);
    ~MysqlPool();

    MysqlPool(const MysqlPool&) = delete;
    MysqlPool& operator=(const MysqlPool&) = delete;

    /// Acquire a connection from the pool (blocks until available).
    /// Use ScopedConn for automatic release.
    [[nodiscard]] std::unique_ptr<MysqlConn> acquire(
        std::chrono::milliseconds timeout = std::chrono::seconds(5));

    /// Return a connection to the pool.
    void release(std::unique_ptr<MysqlConn> conn);

    [[nodiscard]] size_t available() const;

private:
    [[nodiscard]] std::unique_ptr<MysqlConn> createConnection() const;

    Config                              cfg_;
    mutable std::mutex                  mutex_;
    std::condition_variable             cond_;
    std::queue<std::unique_ptr<MysqlConn>> pool_;
};

/// RAII helper: acquires on construction, returns on destruction.
class ScopedConn {
public:
    ScopedConn(MysqlPool& pool,
               std::chrono::milliseconds timeout = std::chrono::seconds(5))
        : pool_(pool), conn_(pool.acquire(timeout)) {}

    ~ScopedConn() { if (conn_) pool_.release(std::move(conn_)); }

    ScopedConn(const ScopedConn&) = delete;
    ScopedConn& operator=(const ScopedConn&) = delete;

    [[nodiscard]] bool valid() const { return conn_ != nullptr; }
    MysqlConn* operator->() { return conn_.get(); }
    MysqlConn& operator*()  { return *conn_; }

private:
    MysqlPool&                  pool_;
    std::unique_ptr<MysqlConn>  conn_;
};
