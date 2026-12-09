# Crawler Architecture

This document provides a high-level overview of the major components in the crawler's architecture. The project is designed for ultra-low latency and high-throughput web scraping, leveraging modern C++ features and concurrent programming techniques.

## Major Components

### 1. `RingBufferQueue` (MPMC Lock-Free Queue)
Location: `src/core/lock_free_queue.hpp`

The `RingBufferQueue` is a high-performance, bounded Multi-Producer Multi-Consumer (MPMC) lock-free queue. It is the core communication channel between components, primarily used to store the queue of URLs waiting to be fetched.
- **Design**: It uses a statically sized array (`Capacity = 1048576`) to avoid dynamic memory allocation overhead.
- **Lock-Free Mechanics**: It utilizes `std::atomic` variables for the `head` and `tail` pointers. When pushing or popping, threads use a `compare_exchange_weak` (CAS) loop to acquire a slot. 
- **Backoff Strategy**: Instead of suspending the OS thread with a mutex when contention is high or the queue is full/empty, it politely yields the CPU pipeline using the `_mm_pause()` intrinsic.
- **False Sharing Prevention**: The `Slot` struct and atomic pointers are padded and aligned (`alignas(64)`) to match the size of a typical CPU cache line. This prevents "false sharing," where multiple threads unnecessarily invalidate each other's L1/L2 caches when modifying adjacent memory locations.

### 2. `ShardedSet` (Uniqueness Constraint)
Location: `src/core/sharded_set.hpp`

The `ShardedSet` is a highly concurrent data structure used to maintain a globally unique set of "seen URLs", preventing the crawler from visiting the same page multiple times or falling into infinite loops.
- **Sharding Mechanism**: Instead of using a single global `std::unordered_set` protected by a single mutex (which would become a massive bottleneck), it uses an array of `NumShards` (default 64) separate sets.
- **Hashing**: When a URL is inserted, its hash is calculated. The modulo of the hash determines which shard the URL belongs to (`hash_val % NumShards`).
- **Mutex Granularity**: Each shard has its own independent `std::mutex`. When a thread wants to check or insert a URL, it only locks the mutex for that specific shard. This means up to 64 threads can access the `ShardedSet` simultaneously with zero lock contention, provided their URLs hash to different shards.
- **Memory Alignment**: Similar to the queue, each `Shard` is `alignas(64)` to prevent false sharing of the mutexes across CPU cache lines.

### 3. `MultiHttpClient` (Async Networking)
Location: `src/net/multi_http_client.hpp`

The networking layer wraps `libcurl`'s multi-interface, allowing asynchronous, non-blocking HTTP requests.
- Instead of using a thread-per-connection model, it utilizes `curl_multi_poll` (backed by `epoll` or `kqueue`) to handle dozens of concurrent connections within a single thread.
- It provides a `fetch_stream` API that dynamically pulls new URLs from a callback (connected to the `RingBufferQueue`) whenever an in-flight request finishes, keeping the connection pool fully saturated without waiting for batch completion.

### 4. `ThreadPool`
Location: `src/core/thread_pool.hpp`

A custom 3-bucket priority thread pool is used to execute background tasks.
- It spawns a fixed number of worker threads on initialization.
- Uses three instances of the `RingBufferQueue` for high, medium, and low-priority tasks.
- Workers continuously pull from these queues, ensuring high-priority tasks are executed before lower-priority ones.

### 5. `Parser` (HTML Scraper)
Location: `src/scraper/parser.hpp`

A lightweight, custom HTML scanner used to extract links and evaluate keyword frequency. It has been built for raw speed to match the high throughput of the async networking layer, replacing heavier DOM-based parsers like Gumbo.
