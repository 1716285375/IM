#include "net/buffer.h"

#include <sys/uio.h>
#include <unistd.h>
#include <cerrno>


Buffer::Buffer(size_t initialSize)
    : buffer_(kPrependSize + initialSize),
      readerIndex_(kPrependSize),
      writerIndex_(kPrependSize) {}

// --- retrieve ---

void Buffer::retrieve(size_t len) {
    assert(len <= readableBytes());
    if (len < readableBytes()) {
        readerIndex_ += len;
    } else {
        retrieveAll();
    }
}

void Buffer::retrieveAll() {
    readerIndex_ = kPrependSize;
    writerIndex_ = kPrependSize;
}

std::string Buffer::retrieveAsString(size_t len) {
    assert(len <= readableBytes());
    std::string result(peek(), len);
    retrieve(len);
    return result;
}

std::string Buffer::retrieveAllAsString() {
    return retrieveAsString(readableBytes());
}

// --- append ---

void Buffer::append(std::string_view data) {
    append(data.data(), data.size());
}

void Buffer::append(const char* data, size_t len) {
    ensureWritable(len);
    std::copy_n(data, len, beginWrite());
    writerIndex_ += len;
}

// --- prepend ---

void Buffer::prepend(const void* data, size_t len) {
    assert(len <= prependableBytes());
    readerIndex_ -= len;
    auto src = static_cast<const char*>(data);
    std::copy_n(src, len, begin() + readerIndex_);
}

// --- capacity ---

void Buffer::ensureWritable(size_t len) {
    if (writableBytes() < len) {
        makeSpace(len);
    }
    assert(writableBytes() >= len);
}

void Buffer::makeSpace(size_t len) {
    // If reclaiming prependable space is enough, move readable data forward
    if (writableBytes() + prependableBytes() - kPrependSize < len) {
        // Not enough even after compaction — resize
        buffer_.resize(writerIndex_ + len);
    } else {
        // Compact: move readable data to the front
        size_t readable = readableBytes();
        std::copy(begin() + readerIndex_,
                  begin() + writerIndex_,
                  begin() + kPrependSize);
        readerIndex_ = kPrependSize;
        writerIndex_ = readerIndex_ + readable;
    }
}

// --- I/O ---

ssize_t Buffer::readFd(int fd, int& savedErrno) {
    // Use readv with a 64 KB stack extra buffer to minimise
    // sys-calls while avoiding a huge heap pre-allocation.
    constexpr size_t kExtraBufSize = 65536;
    char extraBuf[kExtraBufSize];

    struct iovec vec[2];
    const size_t writable = writableBytes();

    vec[0].iov_base = beginWrite();
    vec[0].iov_len  = writable;
    vec[1].iov_base = extraBuf;
    vec[1].iov_len  = kExtraBufSize;

    // If writable space is already >= 64 KB, skip the extra buffer
    const int iovcnt = (writable < kExtraBufSize) ? 2 : 1;
    const ssize_t n = ::readv(fd, vec, iovcnt);

    if (n < 0) {
        savedErrno = errno;
    } else if (static_cast<size_t>(n) <= writable) {
        writerIndex_ += static_cast<size_t>(n);
    } else {
        writerIndex_ = buffer_.size();
        append(extraBuf, static_cast<size_t>(n) - writable);
    }
    return n;
}

ssize_t Buffer::writeFd(int fd, int& savedErrno) {
    ssize_t n = ::write(fd, peek(), readableBytes());
    if (n < 0) {
        savedErrno = errno;
    } else {
        retrieve(static_cast<size_t>(n));
    }
    return n;
}
