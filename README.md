# High‑Performance C++ Crawler & Scraper

Ultra-fast, multi-threaded web crawler and lightweight HTML scraper in modern C++. Page fetches use **libcurl multi**; discovery uses robots, sitemaps, link extraction, and pluggable URL sources (including Common Crawl).

## Architecture (current)

```text
UrlGeneratorPipeline → candidate_queue → TaskStore (local or Redis)
                              ↑                    ↓
                        Parser ← parse_queue ← MultiHttpClient ← LocalNodeFrontier
                                                        ↑
                                              HostGovernor + NodeFrontierScheduler
```

| Layer | Packages / flags |
|-------|------------------|
| **Discovery** | `src/discovery/` — seeds, files, sitemaps, wordlist, Common Crawl |
| **Frontier** | `src/frontier/` — ownership, governor, `LocalNodeTaskStore`, optional `RedisTaskStore` + drainer/reaper |
| **Coordination** | `src/coordination/` — membership file/etcd, `--cluster`, `InstanceIdentity` |
| **Fetch / parse** | `src/net/`, `src/scraper/` — one `CURLM` per thread, parse off hot path |
| **Output** | NDJSON stdout (`AsyncJsonlSink`); metrics + logs on stderr |

**Single process:** `--shard-id` / `--total-shards`, optional `--redis-url`, `--nodes` for multiple logical frontiers in one OS process.  
**Multi-process:** `--cluster` + Redis + `--member-file` (or etcd) + `--node-id`; hostname FNV sharding with cross-shard enqueue and `crawl:global:seen`.

Full diagram and tables: **`architecture.md`**. Roadmap and phase status: **`distributed-crawler-plan.md`**. Benchmarks: **`docs/benchmarks.md`**.

## Features

- **Async HTTP** — configurable in-flight per worker (`--batch-size`, `--threads`).
- **URL generator** — high-volume sources (Common Crawl CDX), sitemap bootstrap, path wordlists, streaming seed files.
- **Durable frontier** — Redis/Valkey leases and reclaim; optional SQLite `--state-db`.
- **Multi-process cluster** — shared Redis, cooperative or partitioned benchmark layouts (see below).
- **NDJSON output** + periodic **stream metrics** (`instance_id`, `machine_id`, `redis_*`, queue depths).

## Build

```bash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build .
```

Fedora deps: `libcurl-devel openssl-devel hiredis-devel sqlite-devel`.

## Usage

```bash
./build/crawler --seed https://example.com --threads 8 --max-fetches 100 > output.jsonl
./build/crawler --seed-file urls.txt --threads 16 --batch-size 32
```

Common flags: `--threads`, `--nodes`, `--batch-size`, `--max-fetches`, `--url-limit`, `--host-max-inflight`, `--redis-url`, `--member-file`, `--node-id`, `--cluster`, `--etcd-endpoints`, `--state-db`, `--cc-index`, `--cc-pattern`, `--path-wordlist`.

### URL generator

| Source | Flags |
|--------|--------|
| Common Crawl | `--cc-index auto --cc-pattern 'example.com/*' --cc-limit` |
| Sitemap bootstrap | default; `--no-sitemap-bootstrap` to disable |
| Seed file | `--seed-file` |
| Path wordlist | `--path-wordlist` |

### Multi-process cluster

```bash
# Two processes, disjoint shards (books.toscrape fetches only on owning shard)
./scripts/run-local-cluster.sh

# Three processes — combined books.toscrape upper bound (cooperative shard)
CRAWLER_LAYOUT=cooperative CRAWLER_MAX_FETCHES=300 \
  ./scripts/run-local-cluster-3-books.sh
# → summary: combined_rps_wall in /tmp/crawler-cluster-3books/summary.txt
```

Layouts for `run-local-cluster-3-books.sh`:

| `CRAWLER_LAYOUT` | Use |
|------------------|-----|
| `cooperative` | All instances on books shard; **~99 combined RPS** (200 fetches/instance, see `docs/benchmarks.md`) |
| `partitioned` | httpbin / quotes / books per shard |
| `books` | Legacy 3-shard; only one instance fetches books |

### Throughput reference

| Scenario | Approx. result |
|----------|----------------|
| Single process, catalogue seeds | **~76 RPS** @ `host-max-inflight=128` (`benchmark-books-toscrape.sh`) |
| 3 processes, cooperative books | **~99 combined RPS** (600 fetches / ~6 s wall) |
| 3 processes, default books shard | **~42 combined RPS** (one owner) |

Depth seeds (genres + LOTR): `config/books-toscrape-depth-seeds.txt`.  
Membership examples: `config/membership-local-3.example`, `config/membership-local-3-books-coshard.example`.

## License

MIT