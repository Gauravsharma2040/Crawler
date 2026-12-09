cmake_minimum_required(VERSION 3.15)
project(high_perf_crawler LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Compiler optimizations
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    # -O3 for maximum optimization
    # -flto for Link Time Optimization
    # -march=native to optimize for the host CPU
    set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -O3 -flto -march=native -DNDEBUG")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -flto")
elseif(MSVC)
    set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} /O2 /GL")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} /LTCG")
endif()

# Find required packages
# CURL_NO_CURL_CMAKE: skip CURLConfig.cmake (prevents MSYS2/Windows config from
# being picked up in WSL) and fall back to CMake's built-in FindCURL module.
set(CURL_NO_CURL_CMAKE ON)
find_package(CURL REQUIRED)
find_package(Threads REQUIRED)
find_package(ZLIB REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(SQLite3)

find_path(HIREDIS_INCLUDE_DIR hiredis/hiredis.h)
find_library(HIREDIS_LIBRARY NAMES hiredis)

include_directories(include src)

set(CRAWLER_SOURCES
    src/main.cpp
    src/net/multi_http_client.cpp
    src/core/sha256.cpp
    src/coordination/etcd_peer_directory.cpp
    src/discovery/common_crawl_source.cpp
)

if(HIREDIS_LIBRARY AND HIREDIS_INCLUDE_DIR)
    list(APPEND CRAWLER_SOURCES
        src/frontier/redis_task_store.cpp
        src/frontier/redis_frontier_drainer.cpp
        src/frontier/redis_lease_reaper.cpp
    )
endif()

if(SQLite3_FOUND)
    list(APPEND CRAWLER_SOURCES src/frontier/sqlite_task_journal.cpp)
endif()

add_executable(crawler ${CRAWLER_SOURCES})

target_link_libraries(crawler PRIVATE CURL::libcurl Threads::Threads ZLIB::ZLIB OpenSSL::Crypto)

if(HIREDIS_LIBRARY AND HIREDIS_INCLUDE_DIR)
    target_include_directories(crawler PRIVATE ${HIREDIS_INCLUDE_DIR})
    target_link_libraries(crawler PRIVATE ${HIREDIS_LIBRARY})
    target_compile_definitions(crawler PRIVATE CRAWLER_HAS_REDIS=1)
endif()

if(SQLite3_FOUND)
    target_link_libraries(crawler PRIVATE SQLite3::SQLite3)
    target_compile_definitions(crawler PRIVATE CRAWLER_HAS_SQLITE=1)
endif()
