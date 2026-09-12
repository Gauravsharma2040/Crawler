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

include_directories(include src)

add_executable(crawler
    src/main.cpp
    src/net/multi_http_client.cpp
)

target_link_libraries(crawler PRIVATE CURL::libcurl Threads::Threads)
