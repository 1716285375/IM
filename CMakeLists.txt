cmake_minimum_required(VERSION 3.20)
project(im-server LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_compile_options(-Wall -Wextra -O2 -g)

# --- common library (logger, config) ---
add_library(common STATIC
    src/common/logger.cpp
    src/common/config.cpp
)
target_include_directories(common PUBLIC src third_party)

# --- net library (Reactor network model) ---
add_library(net STATIC
    src/net/inet_address.cpp
    src/net/socket.cpp
    src/net/epoller.cpp
    src/net/buffer.cpp
    src/net/channel.cpp
    src/net/event_loop.cpp
    src/net/event_loop_thread.cpp
    src/net/event_loop_thread_pool.cpp
    src/net/acceptor.cpp
    src/net/tcp_connection.cpp
    src/net/tcp_server.cpp
    src/net/timer_queue.cpp
)

target_include_directories(net PUBLIC src)
# metrics is a leaf library (see note below) — tcp_connection bumps
# `backpressureDisconnectsTotal` on high-water force-close.
target_link_libraries(net PUBLIC common metrics pthread)

# --- session library (session management) ---
add_library(session STATIC
    src/session/session.cpp
    src/session/session_manager.cpp
)
target_include_directories(session PUBLIC src)
target_link_libraries(session PUBLIC net)

# --- metrics library (Prometheus-text counters + tiny HTTP scrape server) ---
# Deliberately a leaf module: any link into `session` would collide with
# `net → metrics` (tcp_connection increments counters on backpressure
# disconnect), forming a net→metrics→session→net cycle.  The session-count
# gauge is populated via a callback registered from main().
add_library(metrics STATIC
    src/metrics/metrics.cpp
    src/metrics/http_metrics_server.cpp
)
target_include_directories(metrics PUBLIC src)
target_link_libraries(metrics PUBLIC common pthread)

# --- protobuf + codec library ---
# Protobuf is a hard requirement (wire format is proto-serialized).
# Prefer the user-local install (~/.local) that ships the 34.1 C++ runtime
# matching `protoc --version`; fall back to system package on other hosts.
list(APPEND CMAKE_PREFIX_PATH "$ENV{HOME}/.local")
find_package(protobuf CONFIG QUIET)
if(NOT protobuf_FOUND)
    find_package(Protobuf REQUIRED)   # legacy module fallback — errors if missing
endif()
message(STATUS "Protobuf found: ${protobuf_VERSION}${Protobuf_VERSION}")

add_library(proto_gen STATIC
    src/proto/im_message.pb.cc
)
target_include_directories(proto_gen PUBLIC src/proto)
target_link_libraries(proto_gen PUBLIC protobuf::libprotobuf)

add_library(codec STATIC
    src/codec/codec.cpp
    src/codec/message_dispatcher.cpp
)
target_include_directories(codec PUBLIC src)
target_link_libraries(codec PUBLIC net proto_gen)

# --- MySQL connection pool ---
find_library(MYSQLCLIENT_LIB mysqlclient HINTS /usr/lib/x86_64-linux-gnu)
find_path(MYSQLCLIENT_INCLUDE mysql/mysql.h HINTS /usr/include)
if(MYSQLCLIENT_LIB AND MYSQLCLIENT_INCLUDE)
    message(STATUS "MySQL client found: ${MYSQLCLIENT_LIB}")
    add_library(db STATIC src/db/mysql_pool.cpp)
    target_include_directories(db PUBLIC src ${MYSQLCLIENT_INCLUDE})
    target_link_libraries(db PUBLIC common ${MYSQLCLIENT_LIB})
    target_compile_definitions(db PUBLIC HAVE_MYSQL)
else()
    message(STATUS "MySQL client not found — db module disabled")
    add_library(db INTERFACE)
endif()

# --- Redis (hiredis) client ---
find_library(HIREDIS_LIB hiredis HINTS /usr/lib/x86_64-linux-gnu)
find_path(HIREDIS_INCLUDE hiredis/hiredis.h HINTS /usr/include)
if(HIREDIS_LIB AND HIREDIS_INCLUDE)
    message(STATUS "hiredis found: ${HIREDIS_LIB}")
    add_library(cache STATIC src/cache/redis_client.cpp)
    target_include_directories(cache PUBLIC src ${HIREDIS_INCLUDE})
    target_link_libraries(cache PUBLIC common ${HIREDIS_LIB})
    target_compile_definitions(cache PUBLIC HAVE_REDIS)
else()
    message(STATUS "hiredis not found — cache module disabled")
    add_library(cache INTERFACE)
endif()

# --- Kafka producer (librdkafka C++ binding) ---
find_library(RDKAFKAPP_LIB NAMES rdkafka++ HINTS /usr/local/lib /usr/lib/x86_64-linux-gnu)
find_library(RDKAFKA_LIB   NAMES rdkafka   HINTS /usr/local/lib /usr/lib/x86_64-linux-gnu)
find_path(RDKAFKA_INCLUDE librdkafka/rdkafkacpp.h HINTS /usr/local/include /usr/include)
if(RDKAFKAPP_LIB AND RDKAFKA_LIB AND RDKAFKA_INCLUDE)
    message(STATUS "librdkafka found: ${RDKAFKAPP_LIB}")
    add_library(mq STATIC
        src/mq/kafka_producer.cpp
        src/mq/kafka_consumer.cpp
    )
    target_include_directories(mq PUBLIC src ${RDKAFKA_INCLUDE})
    target_link_libraries(mq PUBLIC common ${RDKAFKAPP_LIB} ${RDKAFKA_LIB})
    target_compile_definitions(mq PUBLIC HAVE_KAFKA)
else()
    message(STATUS "librdkafka not found — mq module built as no-op stub")
    add_library(mq STATIC
        src/mq/kafka_producer.cpp
        src/mq/kafka_consumer.cpp
    )
    target_include_directories(mq PUBLIC src)
    target_link_libraries(mq PUBLIC common)
endif()

# --- offline message library ---
add_library(offline STATIC src/offline/offline_handler.cpp)
target_include_directories(offline PUBLIC src)
target_link_libraries(offline PUBLIC codec session cache net)

# --- auth library ---
add_library(auth STATIC src/auth/auth_handler.cpp)
target_include_directories(auth PUBLIC src)
target_link_libraries(auth PUBLIC codec session db cache net offline)

# --- chat library ---
add_library(chat STATIC
    src/chat/chat_handler.cpp
    src/chat/retry_tracker.cpp
)
target_include_directories(chat PUBLIC src)
# chat_handler bumps messagesSent{Single,Group}, offlineQueuedTotal,
# kafkaPublishedTotal, readReceiptsTotal → needs metrics.
# retry_tracker additionally bumps retryAttemptsTotal / retryGaveUpTotal.
target_link_libraries(chat PUBLIC codec session db cache net mq metrics)

# --- main executable ---
add_executable(im-server src/main.cpp)
target_link_libraries(im-server PRIVATE auth chat offline codec session mq net metrics common)

# --- persistence consumer ---
add_executable(im-consumer src/consumer_main.cpp)
target_link_libraries(im-consumer PRIVATE mq db common codec)

# --- unit tests (GoogleTest via FetchContent) ---
# Off by default so production builds stay lean; CI and `-DBUILD_TESTING=ON`
# turn it on.  See tests/CMakeLists.txt for the individual test targets.
option(BUILD_TESTING "Build unit tests" OFF)
if(BUILD_TESTING)
    enable_testing()
    add_subdirectory(tests)
endif()
