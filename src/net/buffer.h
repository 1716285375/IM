#pragma once

#include <vector>
#include <string>
#include <string_view>
#include <cstddef>
#include <algorithm>
#include <cassert>

/// Application-layer read/write buffer with prepend area.
///
/// Layout:
///   +-------------------+------------------+------------------+
///   | prependable bytes |  readable bytes  |  writable bytes  |
///   +-------------------+------------------+------------------+
///   0      <=      readerIndex   <=   writerIndex    <=     size
///
/// The first kPrependSize bytes are reserved for writing message
/// length headers without copying the entire payload.

class Buffer {
public:
    static constexpr size_t kPrependSize = 8;
    static constexpr size_t kInitialSize = 1024;

    explicit Buffer(size_t initialSize = kInitialSize);

    // --- capacity queries ---

    [[nodiscard]] size_t readableBytes()    const { return writerIndex_ - readerIndex_; }
    [[nodiscard]] size_t writableBytes()    const { return buffer_.size() - writerIndex_; }
    [[nodiscard]] size_t prependableBytes() const { return readerIndex_; }

    // --- peek / read pointer ---

    [[nodiscard]] const char* peek()       const { return begin() + readerIndex_; }
    [[nodiscard]] std::string_view toStringView() const {
        return { peek(), readableBytes() };
    }

    // --- retrieve (consume readable data) ---

    void retrieve(size_t len);
    void retrieveAll();
    [[nodiscard]] std::string retrieveAsString(size_t len);
    [[nodiscard]] std::string retrieveAllAsString();

    // --- append (write data into buffer) ---

    void append(std::string_view data);
    void append(const char* data, size_t len);

    // --- prepend (write into prependable area) ---

    void prepend(const void* data, size_t len);

    // --- I/O helpers ---

    /// Read from fd using readv (scatter read with 64 KB stack extra buffer).
    /// Returns bytes read; sets savedErrno on error.
    ssize_t readFd(int fd, int& savedErrno);

    /// Write readable data to fd. Returns bytes written; sets savedErrno on error.
    ssize_t writeFd(int fd, int& savedErrno);

    void ensureWritable(size_t len);

    char*       beginWrite()       { return begin() + writerIndex_; }
    const char* beginWrite() const { return begin() + writerIndex_; }

    void hasWritten(size_t len) {
        assert(len <= writableBytes());
        writerIndex_ += len;
    }

private:
    char*       begin()       { return buffer_.data(); }
    const char* begin() const { return buffer_.data(); }

    void makeSpace(size_t len);

    std::vector<char> buffer_;
    size_t readerIndex_;
    size_t writerIndex_;
};
