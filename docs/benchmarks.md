# Benchmark results

Recorded on **2026-12-09** (Linux, `books.toscrape.com` / sandbox hosts). Reproduce with the scripts cited below; numbers vary with CPU, Redis, and network.

## Single process — books.toscrape fetch ceiling

**Script:** `benchmark-books-toscrape.sh`  
**Seeds:** `config/books-toscrape-catalogue-seeds.txt` (catalogue pages, no homepage discovery bottleneck)  
**Flags (typical):** `--threads 48 --batch-size 64 --max-fetches 300 --host-max-inflight 128 --no-sitemap-bootstrap`

| Metric | Value |
|--------|--------|
| Successful RPS | **~76** |
| `max_in_flight` | ~148–150 |
| Limiting factor | `--host-max-inflight` on one hostname |

Homepage-only seeds can stall on robots/sitemap; prefer catalogue or depth seed files.

## Multi-process cluster — three OS instances (shared Redis)

**Script:** `scripts/run-local-cluster-3-books.sh`  
**Requires:** Valkey/Redis, `build/crawler` with hiredis, `--cluster --redis-url … --member-file … --node-id …`

### Layout: default `books` (distinct shards 0/1/2)

**Membership:** `config/membership-local-3.example`  
**Seeds:** `config/books-toscrape-depth-seeds.txt` (genres + LOTR anchors)  
**Run:** `CRAWLER_MAX_FETCHES=300 CRAWLER_THREADS=12 CRAWLER_HOST_INFLIGHT=96`

| Instance | Shard | Fetches | RPS |
|----------|-------|---------|-----|
| crawler-a | 0 | 0 | 0 |
| crawler-b | 1 | 0 | 0 |
| crawler-c | 2 | 300 | ~42 |

**Combined wall RPS:** **~42** (only shard 2 owns `books.toscrape.com`).  
Non-owner processes emit seeds then idle-exit once local frontier is empty.

### Layout: `cooperative` (all instances on books shard)

**Membership:** `config/membership-local-3-books-coshard.example` (all members `shard_id 2`)  
**Seeds:** same depth file on every process  
**Run:** `CRAWLER_LAYOUT=cooperative CRAWLER_MAX_FETCHES=200 CRAWLER_THREADS=10 CRAWLER_HOST_INFLIGHT=64`

| Instance | Fetches | Per-process RPS |
|----------|---------|-----------------|
| crawler-a | 200 | 33 |
| crawler-b | 200 | 33 |
| crawler-c | 200 | 33 |

| Combined | Value |
|----------|--------|
| Total successful fetches | **600** |
| Wall time | **~6.0 s** |
| **`combined_rps_wall`** | **~99** |

`combined_rps_wall` is defined in the script summary as *(sum of stdout NDJSON lines) / (wall clock from first start to last exit)*. Use this for multi-process upper-bound tests on one host.

### Layout: `partitioned` (one owned host per shard)

**Membership:** `config/membership-local-3.example`  
**Per-instance seeds:** `benchmark-shard0-seeds.txt` (httpbin), `benchmark-shard1-quotes-seeds.txt`, `books-toscrape-depth-seeds.txt`  
**Run:** `CRAWLER_LAYOUT=partitioned CRAWLER_MAX_FETCHES=150 CRAWLER_THREADS=8`

| Instance | Host focus | Fetches | RPS | Notes |
|----------|------------|---------|-----|--------|
| crawler-a | httpbin.org | ~10 | — | Stalled with `pending_candidates` backlog; needs better shard-0 seeds or enqueue tuning |
| crawler-b | quotes.toscrape.com | 150 | ~37 | OK |
| crawler-c | books.toscrape.com | 150 | ~37 | OK |

**Combined (partial):** ~310 fetches when shard 0 is fixed; wall RPS not meaningful until all three complete.

## Depth seeds (books)

**File:** `config/books-toscrape-depth-seeds.txt`  
Genre listing pages (fantasy, mystery, fiction, …), catalogue page 28, product pages for *The Hobbit* and *The Fellowship of the Ring*. No site homepage.

## Reproduce cooperative upper bound

```bash
CRAWLER_LAYOUT=cooperative \
CRAWLER_FLUSH_REDIS=1 \
CRAWLER_MAX_FETCHES=300 \
CRAWLER_THREADS=12 \
CRAWLER_HOST_INFLIGHT=96 \
./scripts/run-local-cluster-3-books.sh
```

Summary written to `${CRAWLER_LOG_DIR:-/tmp/crawler-cluster-3books}/summary.txt`.