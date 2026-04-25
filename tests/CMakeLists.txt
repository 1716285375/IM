# Unit tests via GoogleTest (fetched at configure time so the main build
# stays dependency-free for users who don't run `ctest`).

include(FetchContent)

# Pin to a known-good release. 1.14.0 is the last one with the pre-C++20
# GTEST_USE_OWN_TR1_TUPLE hygiene we want on Ubuntu 24.04's GCC 13.
FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz
    URL_HASH SHA256=8ad598c73ad796e0d8280b082cebd82a630d73e73cd3c70057938a6501bba5d7
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
)
# Don't install gtest, don't build gmock (we only need gtest).
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
set(BUILD_GMOCK    OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

# Convenience helper: register a single-file test binary and wire it into
# ctest.  The test name (passed to add_test / CTEST) matches the target.
function(im_add_test name)
    add_executable(${name} ${ARGN})
    target_link_libraries(${name} PRIVATE GTest::gtest_main)
    # Each test target picks up whatever production libs it needs via its
    # own target_link_libraries call below — keep this helper minimal.
    add_test(NAME ${name} COMMAND ${name})
endfunction()

im_add_test(test_buffer           net/test_buffer.cpp)
target_link_libraries(test_buffer PRIVATE net)

im_add_test(test_codec            codec/test_codec.cpp)
target_link_libraries(test_codec PRIVATE codec net)

im_add_test(test_dispatcher       codec/test_dispatcher.cpp)
target_link_libraries(test_dispatcher PRIVATE codec net)

im_add_test(test_session_manager  session/test_session_manager.cpp)
target_link_libraries(test_session_manager PRIVATE session net)

im_add_test(test_retry_tracker    chat/test_retry_tracker.cpp)
target_link_libraries(test_retry_tracker PRIVATE chat)
