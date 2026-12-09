# High‑Performance C++ Crawler & Scraper

Ultra-fast, multi-threaded web crawler and lightweight HTML scraper in modern C++. Page fetches use the **libcurl multi** interface; discovery uses robots.txt, sitemaps, and link extraction from fetched pages.

## Features
- **Async HTTP** — `CURLM` event loops with configurable in-flight connections per fetch worker (`--batch-size`).
- **Discovery pipeline** — explicit seeds, optional keyword search URLs (`--search-seeds`), sitemap expansion, robots.txt checks.
- **Sharding** — `--shard-id` / `--total-shards` for deterministic host partitioning across processes.
- **Logical nodes** — `--nodes` simulates multiple host-affine frontiers in one process (see `distributed-crawler-plan.md`).
- **NDJSON output** — one JSON object per successful fetch on stdout.
- **Core structures** — lock-free MPMC `RingBufferQueue`, sharded URL dedupe (`ShardedSet`).
- **Thread pool** — `src/core/thread_pool.hpp` is available for background tasks; fetch/discovery use dedicated worker threads today.

## Build
```bash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build .
```

## Usage
```bash
# Crawl from seeds (recommended)
./build/crawler --seed https://example.com --threads 8 --max-fetches 100 > output.jsonl

# Multiple seeds or a seed file
./build/crawler --seed-file urls.txt --threads 16 --batch-size 32

# Optional keyword-based search URLs (opt-in; respect site terms)
./build/crawler --keywords electronics,deals --search-seeds --max-fetches 50
```

Common flags: `--threads`, `--nodes`, `--batch-size`, `--max-fetches`, `--url-limit`, `--sitemap-limit`, `--shard-id`, `--total-shards`, `--host-max-inflight`, `--host-interval-ms`, `--redis-url`, `--redis-lease-sec`, `--metrics-interval-ms`, `--state-db`, `--member-file`, `--etcd-endpoints`.

### URL generator (feeds the async crawler)

The fetch layer is rarely the bottleneck — **URL supply** is. The crawler uses a **`UrlGeneratorPipeline`** (`src/discovery/url_generator_pipeline.hpp`) that can run several sources in parallel:

| Source | Flags | Role |
|--------|-------|------|
| **Common Crawl CDX index** | `--cc-index auto`, `--cc-pattern 'example.com/*'`, `--cc-limit` | Open [Common Crawl](https://index.commoncrawl.org/) index — millions of historical URLs per host pattern (recommended high-volume generator). |
| **Sitemap bootstrap** | default on; `--no-sitemap-bootstrap` to disable | Parallel `CURLM` fetch of `/sitemap.xml` per seed host. |
| **Streaming URL list** | `--seed-file` | Line-by-line files of any size. |
| **Path wordlist** | `--path-wordlist config/paths-small.example` | Expands each seed origin with paths (DirBuster-style). |
| **Seeds / search queries** | `--seed`, `--search-seeds` | Same as before. |

Links from fetched pages still append via the parser (push-side).

**Example (high volume):**
```bash
./build/crawler --seed https://example.com \
  --cc-index auto --cc-pattern 'example.com/*' --cc-limit 20000 \
  --path-wordlist config/paths-small.example \
  --threads 32 --max-fetches 5000
```

**Durable frontier (optional):** with Redis/Valkey running locally, pass `--redis-url 127.0.0.1:6379` to persist the task queue and seen-set in Redis. Tasks use **leases** (`--redis-lease-sec`, default 60): claim → fetch → complete, with a reaper that requeues expired leases. Drainer threads claim leased work and refill the in-process frontier for `CURLM` fetchers.

### Stream metrics

Operational NDJSON metrics are written to **stderr** every `--metrics-interval-ms` (default `2000`, set `0` to disable):

```json
{"type":"metric","ts_ms":1733740800000,"redis_enqueued":10,"redis_claimed":8,"redis_completed":7,"redis_leases_reclaimed":0,"urls_fetched":7,"pending_urls":2,"pending_parse":0}
```

Fields include Redis lease counters (`redis_*`), discovery duplicates, queue-full backpressure, and live queue depths. Crawl results remain on **stdout** as NDJSON (`{"url":...}`).

**Membership (Phase 2):** `--member-file config/membership.example` or `--etcd-endpoints 127.0.0.1:2379` with the same text blob in etcd key `crawl/membership` (refreshed every 5s). Use `--node-id` to select this process’s shard from the file. Optional `owner <node-id>` marks the cluster owner instance (same machine today; orchestration hooks later).

### Multi-process cluster (same machine)

Run **multiple OS processes** that share one Redis frontier and partition fetch work by membership shard. Discovery on any instance can enqueue URLs for **all** shards (`crawl:global:seen` dedupe); each process only **claims** work on its own shard lists.

```bash
# Terminal A
./build/crawler --cluster --redis-url 127.0.0.1:6379 \
  --member-file config/membership-local-2.example --node-id crawler-a \
  --seed http://books.toscrape.com/ --threads 4 --max-fetches 100

# Terminal B
./build/crawler --cluster --redis-url 127.0.0.1:6379 \
  --member-file config/membership-local-2.example --node-id crawler-b \
  --seed http://books.toscrape.com/ --threads 4 --max-fetches 100
```

Or use `scripts/run-local-cluster.sh` (logs under `/tmp/crawler-cluster/`). Metrics include `instance_id`, `machine_id`, `pid`, and `cluster_owner`. In-process `--nodes` remains host-affine scheduling **within** one process; `--cluster` is **across** processes/machines.

**Upper-bound / all instances fetching:** hostname sharding assigns each host to one shard, so three processes with `membership-local-3.example` only fetch **books.toscrape** on shard `crawler-c`. For combined throughput tests use either:

- **`CRAWLER_LAYOUT=cooperative`** — `membership-local-3-books-coshard.example` (all members on shard 2) + shared `books-toscrape-depth-seeds.txt`; all processes compete on the same Redis frontier (`scripts/run-local-cluster-3-books.sh`).
- **`CRAWLER_LAYOUT=partitioned`** — per-shard seeds: `benchmark-shard0-seeds.txt` (httpbin), `benchmark-shard1-quotes-seeds.txt`, `books-toscrape-depth-seeds.txt`.

The cluster summary reports **combined_rps_wall** = total successful stdout lines ÷ wall clock across all processes.

**Local durability:** `--state-db crawl-state.db` journals queued/fetched URLs in SQLite for restart recovery.

Build dependencies on Fedora: `sudo dnf install libcurl-devel zlib-devel openssl-devel hiredis-devel sqlite-devel`.

### Throughput reference (books.toscrape.com)

Use this site to stress the **fetch/parse** path when the URL generator is not the limiter:

```bash
./benchmark-books-toscrape.sh 48 64 300 128
# stderr: ~70–80 successful RPS (single host), max_in_flight ~150, threads×batch_size = 3072 slots
```

| Limit | Typical value (this repo today) |
|-------|----------------------------------|
| Connection slots | `threads × batch-size` (e.g. 48×64 = **3072**) |
| Per-host in flight | `--host-max-inflight` (**dominant cap** on one site) |
| Observed peak RPS | **~76 RPS** @ 300 fetches, `host-max-inflight=128` |
| Homepage-only seed | Discovery/robots-limited — can stall throughput; prefer `config/books-toscrape-catalogue-seeds.txt` |

Multi-host crawls scale roughly with distinct hosts until CPU, Redis, or NIC bound.

Architecture overview: `architecture.md`. Distributed roadmap: `distributed-crawler-plan.md`.

## License
MIT