#include "logger.h"

#include <cstdarg>
#include <ctime>
#include <iostream>
#include <thread>
#include <sstream>

Logger& Logger::instance() {
    static Logger logger;
    return logger;
}

Logger::~Logger() {
    if (fileStream_.is_open()) {
        fileStream_.close();
    }
}

void Logger::setLevel(LogLevel level) {
    level_ = level;
}

void Logger::setLogFile(const std::string& filepath) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fileStream_.is_open()) {
        fileStream_.close();
    }
    fileStream_.open(filepath, std::ios::app);
    if (!fileStream_.is_open()) {
        std::cerr << "Failed to open log file: " << filepath << std::endl;
    }
}

std::string_view Logger::levelToString(LogLevel level) {
    switch (level) {
        case LogLevel::DEBUG:   return "DEBUG";
        case LogLevel::INFO:    return "INFO";
        case LogLevel::WARN:    return "WARN";
        case LogLevel::ERROR:   return "ERROR";
        case LogLevel::FATAL:   return "FATAL";
        default:                return "UNKN";
    }
}

std::string Logger::getCurrentTime() {
    auto now = std::chrono::system_clock::now();
    auto timeT = std::chrono::system_clock::to_time_t(now);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;

    std::tm tmInfo{};
    localtime_r(&timeT, &tmInfo);

    std::ostringstream oss;
    oss << std::put_time(&tmInfo, "%Y-%m-%d %H:%M:%S") << '.' << std::setfill('0') << std::setw(3) << ms.count();

    return oss.str();
}

std::string Logger::formatLogLine(LogLevel level, const char* file, int line, std::string_view msg) {
    std::ostringstream oss;
    oss << '[' << getCurrentTime() << "] "
        << '[' << levelToString(level) << "] "
        << '[' << file << ':' << line << "] "
        << "[tid:" << std::this_thread::get_id() << "] "
        << msg << '\n';

    return oss.str();
}