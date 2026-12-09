# Crawler architecture

High-performance C++ crawler: libcurl-multi fetch loops, bounded queues between stages, hostname-sharded ownership, and optional Redis-backed task state for multi-process clusters.

## End-to-end pipeline

```mermaid
flowchart LR
  subgraph discovery [Discovery]
    UGP[UrlGeneratorPipeline]
    Cand[candidate_queue]
    UGP --> Cand
    ParseLinks[Parser link extract]
    ParseLinks --> Cand
  end

  subgraph frontier [Frontier]
    TS[TaskStore]
    Redis[(Redis optional)]
    LNF[LocalNodeFrontier]
    HG[HostGovernor]
    NFS[NodeFrontierScheduler]
    Cand --> TS
    TS --- Redis
    Redis --> Drainer[RedisFrontierDrainer]
    Drainer --> LNF
    NFS --> LNF
    HG --> LNF
  end

  subgraph fetch [Fetch and parse]
    MHC[MultiHttpClient per thread]
    PQ[parse_queue]
    LNF --> MHC
    MHC --> PQ
    PQ --> Parser[Parser]
    Parser --> Cand
  end

  subgraph output [Output]
    JSONL[AsyncJsonlSink stdout]
    Log[AsyncLogSink stderr]
    Met[StreamMetricsReporter]
  end

  Parser --> JSONL
  MHC --> Met
```

1. **URL generator** (`UrlGeneratorPipeline`) pushes canonical candidates into a lock-free `candidate_queue`.
2. **Candidate workers** apply robots, optional sitemap enqueue, and call `TaskStore::enqueue`.
3. **Task store** — in-process (`LocalNodeTaskStore`) or **Redis** (`RedisTaskStore`) with SHA-256 URL fingerprints, leases, and a global seen set in cluster mode.
4. **Redis drainer** (optional) claims leased URLs from Redis and refills per-logical-node deques inside `LocalNodeFrontier`.
5. **HostGovernor** enforces per-host max in-flight and optional min interval before `pop_for_fetch`.
6. **Fetch workers** — one `MultiHttpClient` / `CURLM` per thread — stream URLs until `max_fetches` or shutdown.
7. **Parse workers** extract links and write NDJSON to **stdout**; metrics and logs on **stderr**.

Parsing and JSONL emission are off the curl completion path (bounded `parse_queue`).

## Major components

### Core (`src/core/`)

| Component | Role |
|-----------|------|
| `RingBufferQueue` | Bounded MPMC lock-free queue between stages |
| `ShardedSet` | In-process URL / candidate dedupe (sharded mutexes) |
| `stable_hash.hpp` | FNV-1a 64-bit for routing (cross-process stable) |
| `canonical_fingerprint.hpp` + `sha256` | Redis task IDs and dedupe keys |
| `thread_pool.hpp` | Priority thread pool (available; hot path uses dedicated threads) |

### Networking (`src/net/`)

`MultiHttpClient` drives `curl_multi_poll`, keeps up to `--batch-size` transfers in flight per worker, and invokes a short callback that enqueues `ParseJob`s.

### Frontier (`src/frontier/`)

| Type | Purpose |
|------|---------|
| `OwnershipRouter` / `FixedShardOwnershipRouter` | `hostname → shard_id` and `hostname → logical node` |
| `LocalNodeFrontier` | Per-node bounded queues for ready-to-fetch URLs |
| `HostGovernor` | Per-host concurrency and rate spacing |
| `NodeFrontierScheduler` | Moves deferred URLs to ready when governor allows |
| `TaskStore` | `enqueue` / ownership / dedupe abstraction |
| `LocalNodeTaskStore` | Single-process enqueue into local frontier |
| `RedisTaskStore` | Durable queue, leases, cluster cross-shard `enqueue_on_shard` |
| `RedisFrontierDrainer` | Claim from Redis → local frontier |
| `RedisLeaseReaper` | Requeue expired leases |
| `SqliteTaskJournal` | Optional local durability when `--state-db` is set |

### Coordination (`src/coordination/`)

| Type | Purpose |
|------|---------|
| `PeerDirectory` | Membership epoch and shard assignments |
| `FixedPeerDirectory` | Text file (`config/membership*.example`) |
| `EtcdPeerDirectory` | Poll etcd for same membership blob |
| `ClusterCoordinator` | Validates `--cluster` (Redis, ≥2 members, `--node-id`) |
| `InstanceIdentity` | `instance_id`, `machine_id` (hostname), `pid` for metrics |

**Process vs machine:** `--node-id` is the logical instance (membership line). `machine_id` is the OS hostname — intended for future multi-host clusters where one machine may run the **cluster owner** (`owner` line in membership).

**Cluster mode (`--cluster`):** requires Redis; discovery may enqueue any URL; `RedisTaskStore` forwards non-owned hosts to the target shard and uses `crawl:global:seen` for cross-process dedupe. Only the owning shard’s processes claim and fetch that host’s Redis lists.

**Cooperative benchmark:** multiple processes with the **same** `shard_id` in membership share one Redis key prefix and compete as fetchers (see `membership-local-3-books-coshard.example`).

### Discovery (`src/discovery/`)

Pluggable `UrlSource` implementations: seeds, `StreamingFileSource`, `SearchQuerySource`, `SitemapBootstrapSource`, `PathWordlistUrlSource`, `CommonCrawlUrlSource` (background thread). Orchestrated by `UrlGeneratorPipeline`.

### Output & metrics (`src/output/`, `src/metrics/`)

- **stdout:** `AsyncJsonlSink` — one JSON object per successful fetch.
- **stderr:** `AsyncLogSink` + periodic NDJSON `type=metric` via `StreamMetricsReporter` (`redis_*`, queue depths, `instance_id`, `cluster_owner`, …).

## Configuration model

| Knob | Scope |
|------|--------|
| `--threads` × `--batch-size` | Max connection slots per process |
| `--nodes` | Logical host-affine frontiers **inside** one OS process |
| `--shard-id` / membership | Which hostname hash bucket this process owns |
| `--cluster` | Multi-process shared Redis + cross-shard enqueue |
| `--host-max-inflight` | Dominant cap for single-host saturation tests |

## Single-node vs multi-process

| Mode | Task store | Ownership |
|------|------------|-----------|
| Default | In-memory `LocalNodeTaskStore` | `--shard-id` / `--total-shards` only |
| `--redis-url` | `RedisTaskStore` + drainer | Same; durable + leases |
| `--cluster` | Redis required | Membership file or etcd; optional `owner` for orchestration hooks |

## Related docs

- Roadmap and phase status: `distributed-crawler-plan.md`
- Stored benchmark numbers: `docs/benchmarks.md`
- Operator entrypoint: `README.md`