#pragma once

#include <string>
#include <string_view>
#include <fstream>
#include <mutex>
#include <sstream>
#include <chrono>
#include <thread>
#include <iostream>
#include <iomanip>

enum class LogLevel {
    DEBUG,
    INFO,
    WARN,
    ERROR,
    FATAL
};

class Logger {
    public:
        static Logger& instance();

        void setLevel(LogLevel level);

        void setLogFile(const std::string& filepath);

        template<typename... Args>
        void log(LogLevel level, const char* file, int line, Args&&... args) {
            if (level < level_) { return ;}

            std::ostringstream msgStream;
            (msgStream << ... << std::forward<Args>(args));

            std::string logLine = formatLogLine(level, file, line, msgStream.str());

            {
                std::lock_guard<std::mutex> lock(mutex_);
                std::cout << logLine;
                if (fileStream_.is_open()) {
                    fileStream_ << logLine;
                    fileStream_.flush();
                }
            }

            if (level == LogLevel::FATAL) {
                std::abort();
            }
        }
    private:
        Logger() = default;
        ~Logger();
        Logger(const Logger&) = delete;
        Logger& operator=(const Logger&) = delete;

        std::string_view levelToString(LogLevel level);
        std::string formatLogLine(LogLevel level, const char* file, int line, std::string_view msg);

        std::string getCurrentTime();

        LogLevel level_ = LogLevel::DEBUG;
        std::ofstream fileStream_;
        std::mutex mutex_;
};

#define LOG_DEBUG(fmt, ...) \
    Logger::instance().log(LogLevel::DEBUG, __FILE__, __LINE__, fmt, ##__VA_ARGS__)
#define LOG_INFO(fmt, ...) \
    Logger::instance().log(LogLevel::INFO, __FILE__, __LINE__, fmt, ##__VA_ARGS__)
#define LOG_WARN(fmt, ...) \
    Logger::instance().log(LogLevel::WARN, __FILE__, __LINE__, fmt, ##__VA_ARGS__)
#define LOG_ERROR(fmt, ...) \
    Logger::instance().log(LogLevel::ERROR, __FILE__, __LINE__, fmt, ##__VA_ARGS__)
#define LOG_FATAL(fmt, ...) Logger::instance().log(LogLevel::FATAL, __FILE__, __LINE__, fmt, ##__VA_ARGS__)