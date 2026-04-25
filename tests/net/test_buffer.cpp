#include "net/buffer.h"

#include <gtest/gtest.h>

#include <cstring>
#include <string>

TEST(Buffer, StartsEmpty) {
    Buffer b;
    EXPECT_EQ(0u, b.readableBytes());
    EXPECT_EQ(Buffer::kInitialSize, b.writableBytes());
    EXPECT_EQ(Buffer::kPrependSize, b.prependableBytes());
}

TEST(Buffer, AppendAndRetrieve) {
    Buffer b;
    b.append("hello", 5);
    EXPECT_EQ(5u, b.readableBytes());
    EXPECT_EQ("hello", std::string(b.peek(), b.readableBytes()));

    auto s = b.retrieveAsString(5);
    EXPECT_EQ("hello", s);
    EXPECT_EQ(0u, b.readableBytes());
    // retrieve() resets reader/writer indices back to kPrependSize when it
    // drains everything (muduo-style optimisation), so prependableBytes
    // returns to the initial value rather than kPrependSize + 5.
    EXPECT_EQ(Buffer::kPrependSize, b.prependableBytes());
}

TEST(Buffer, AppendStringView) {
    Buffer b;
    b.append(std::string_view("abc"));
    b.append(std::string_view("def"));
    EXPECT_EQ("abcdef", b.retrieveAllAsString());
    EXPECT_EQ(0u, b.readableBytes());
}

TEST(Buffer, PartialRetrieveKeepsRest) {
    Buffer b;
    b.append("abcdef", 6);
    b.retrieve(2);
    EXPECT_EQ(4u, b.readableBytes());
    EXPECT_EQ("cdef", b.retrieveAllAsString());
}

TEST(Buffer, Prepend) {
    Buffer b;
    b.append("body", 4);
    uint32_t header = 0x01020304;
    b.prepend(&header, sizeof(header));
    EXPECT_EQ(4u + sizeof(header), b.readableBytes());
    // The prepended bytes now sit in front of the body.
    EXPECT_EQ(0, std::memcmp(b.peek(), &header, sizeof(header)));
    EXPECT_EQ("body", std::string(b.peek() + 4, 4));
}

TEST(Buffer, EnsureWritableGrows) {
    Buffer b(16);
    EXPECT_EQ(16u, b.writableBytes());
    std::string big(100, 'x');
    b.append(big);
    EXPECT_EQ(100u, b.readableBytes());
    EXPECT_EQ(big, b.retrieveAllAsString());
}

TEST(Buffer, RetrieveAllResetsIndicesToPrepend) {
    Buffer b;
    b.append("xxxx", 4);
    b.retrieveAll();
    EXPECT_EQ(0u, b.readableBytes());
    // After retrieveAll the prependable area should be back to its initial
    // kPrependSize — writes into Buffer don't permanently consume it.
    EXPECT_EQ(Buffer::kPrependSize, b.prependableBytes());
}

TEST(Buffer, ReuseAfterRetrieve) {
    // Simulate the Codec's read/process/repeat loop: append a message,
    // consume it, append another; the buffer should be reusable without
    // growing unnecessarily.
    Buffer b(64);
    const size_t capBefore = b.writableBytes();
    for (int i = 0; i < 10; ++i) {
        b.append("frame", 5);
        ASSERT_EQ("frame", b.retrieveAllAsString());
    }
    EXPECT_EQ(capBefore, b.writableBytes());
}
