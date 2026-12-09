# Distributed Crawler Implementation Plan

## Goal

Evolve this C++ crawler from a single-process crawler with manually assigned
shards into a fault-tolerant distributed crawler. Fetching should remain
asynchronous, and independent fetch, parse, and coordination workers should
make progress without waiting on one another's network operations.

The rollout is incremental: first simulate multiple host-affine nodes inside
one process and make the local frontier reliable, then add multi-process
coordination, and only then consider a distributed hash table (DHT). A DHT is
a control and ownership layer; it is not itself a work queue or a substitute
for durable URL-task storage. Fixed ownership with a durable frontier may be
sufficient without a DHT.

## Current baseline and gaps

- `src/main.cpp` owns the frontier, deduplication, shard assignment, URL
  discovery, fetch completion, parsing, and output in one process. The local
  simulation now has `--nodes` logical owners, each with a separate bounded
  MPMC queue and deduplication set; fetch threads are distributed across
  those owners.
- Each fetch worker owns a `MultiHttpClient` and its libcurl multi handle.
  Requests are non-blocking within that worker, but the completion callback
  parses HTML and emits output inline, so parsing/output can stall that
  worker's network event loop.
- `--shard-id` / `--total-shards` partition work using a deterministic site
  hash, and `--nodes` routes accepted URLs to a logical owner in this process.
  This makes local ownership behavior reproducible, but it is still static
  configuration, not peer discovery, durable ownership, or a DHT. Use a
  cryptographic ownership hash and versioned membership before relying on
  persisted or cross-version routing.
- `RingBufferQueue` and `ShardedSet` are in-memory and disappear on restart.
  Queue insertion results are not consistently handled; a full queue must
  never silently lose discovered URLs.
- Seed generation currently enumerates keyword combinations and builds URLs
  for a hard-coded list of search providers. It is not a general, extensible
  source of crawl URLs.
- The implementation has no cross-process deduplication, task leases,
  membership changes, retry persistence, or host-wide politeness enforcement.

## Target architecture

### Node process

Each crawler node runs a small set of bounded, independently progressing
components:

1. **Peer/DHT service** — handles membership, routing, ownership lookups,
   replicated metadata, and health information. It does not perform page
   fetches or parse HTML.
2. **Frontier and scheduler** — claims durable URL tasks owned by this node,
   applies depth, priority, retry, robots, and per-host rate-limit rules, and
   submits ready work to fetch loops.
3. **Fetch event loops** — each loop owns one `CURLM` handle and its in-flight
   requests. Keep completion callbacks short: record the response and enqueue
   parse work rather than parsing or writing output inline.
4. **Parse workers** — consume bounded parse jobs, extract links/content, and
   send discovered URLs and results to their respective queues.
5. **Storage/output sinks** — persist task state and results separately from
   the network event loops. Use an output queue or sink interface so slow
   storage does not block fetch I/O.

Use bounded queues between stages. When a downstream queue reaches its high
water mark, the upstream stage stops admitting additional work and resumes
when capacity returns; it must not busy-spin, silently drop work, or hold a
global lock while waiting. Network waits use the libcurl event loop. Queue
capacity and per-host limits provide explicit backpressure. A worker failure
should affect only its in-flight work, which is retried from durable state.

“Non-blocking between workers” means no worker waits for another worker's
network request or holds shared locks during I/O. Short bounded queue
operations and local state transitions are acceptable; avoid unbounded waits
and central mutexes on the hot path.

### DHT and ownership model

If dynamic decentralized membership is required, use a Kademlia-style DHT for
peer routing and distributed ownership discovery. It is optional after fixed
membership and durable ownership are proven:

- Give every node a stable node ID and every ownership key a deterministic
  cryptographic hash (for example SHA-256). Do not use `std::hash` for
  cross-node or persisted keys.
- Use XOR-distance routing to find the peers responsible for a key. Replicate
  ownership/metadata to a small configurable number of closest peers.
- Make the **normalized hostname** the primary ownership key. This keeps a
  host's politeness state, robots rules, and request rate under one owner.
  The owner stores and schedules URL tasks for that host; URLs for the same
  host do not get concurrently scheduled by unrelated nodes.
- Store task state durably at the owner, with replicated recovery metadata:
  `queued`, `leased`, `fetched`, `failed`, retry time, attempt count, and
  lease expiry. Lease claims must be atomic at the owner. A node that crashes
  releases its work through lease expiry rather than permanently losing it.
- DHT lookups and writes need timeouts, bounded retries, idempotency keys,
  and explicit failure reporting. Replication is not a replacement for
  durable storage or a consistency protocol.
- On membership changes, use a membership epoch and controlled key handoff:
  transfer task state, verify the new owner, then retire the old copy. Do not
  silently remap active leases or lose queued tasks.
- Bootstrap peers through a configured seed-peer list. Use authenticated,
  encrypted peer communication and validate messages before accepting task or
  membership updates.

The first distributed milestone should use fixed membership and explicit
owner routing, while keeping the DHT-facing interfaces small. Add automatic
membership churn and rebalancing only after task leasing, retry, and recovery
are proven. Keep the DHT implementation behind interfaces such as
`PeerDirectory`, `OwnershipRouter`, and `TaskStore`, so the local mode remains
usable and DHT internals do not leak into the parser or fetcher.

### URL discovery and generation

Replace the current hard-coded seed-generation function with a pluggable
`UrlSource` pipeline. Sources should include:

- Explicit seed URLs and files.
- Links discovered from fetched pages.
- `robots.txt`-advertised sitemaps, sitemap indexes, and optionally feeds.
- Search/query providers only when explicitly configured and permitted by
  their terms and access policies.
- Future domain-specific sources through a small source interface.

Before deduplication and routing, canonicalize and validate URLs: resolve
relative references against the effective response URL; allow only configured
schemes (normally HTTP/HTTPS); normalize host casing, default ports, and
fragments; apply a documented query-parameter policy without removing
potentially meaningful parameters; and reject malformed or over-limit URLs.
Use a stable canonical URL key for deduplication while retaining the requested
URL and final redirect URL for provenance.

Each source should apply configurable limits and emit provenance (source,
discovery time, parent URL, depth, and optional source score). Apply domain
allow/deny lists, crawl depth and URL budgets, robots rules, per-host
concurrency/rate limits, and a clear user-agent. Do not assume generated
search URLs or keyword permutations are valid, accessible, or permitted.

## Delivery phases

### Phase 0 — Define behavior and measurements

- Specify URL canonicalization, crawl scope, task states, retry policy,
  shutdown behavior, and host politeness defaults.
- Add baseline measurements for throughput, latency, queue depth, memory,
  duplicate rate, failed requests, and per-host request rate.
- Define a local reproducible crawl fixture and failure scenarios.

**Exit criteria:** documented task lifecycle and crawl limits; baseline tests
and metrics can distinguish lost work, duplicate work, and stalled workers.

### Phase 1 — Reliable single-node pipeline

- Add an in-process multi-node simulation: one bounded URL queue and local
  dedupe state per logical node; route seeds and discovered URLs by a stable
  site key; distribute the configured fetch threads across node owners.
- Ensure each site key maps to one logical owner so node simulations cannot
  independently fetch the same site's URL set. Keep this explicitly distinct
  from cross-process coordination or durable task ownership.

- Separate frontier, scheduler, fetch, parse, and output responsibilities
  behind narrow interfaces.
- Keep one libcurl multi handle confined to each fetch event-loop thread.
- Move parsing and output off fetch callbacks into bounded queues.
- Make full-queue behavior explicit with backpressure and surfaced errors;
  remove unchecked enqueue outcomes and idle busy polling.
- Add URL canonicalization and a configurable `UrlSource` interface. Preserve
  explicit seeds; keep search-query sources opt-in and configurable.
- Persist frontier/task state locally, including leases or recoverable
  in-progress work, and make retries idempotent.
- Add tests for shutdown/drain, queue saturation, duplicate discoveries,
  redirects, relative links, and worker exceptions.

**Exit criteria:** a local crawl can saturate fetch connections while parse
workers run independently; it resumes after process restart without silently
losing queued work.

### Phase 2 — Multi-process workers with fixed ownership

- Add node identity, configuration-based peer membership, and stable
  hostname-to-owner mapping using a cryptographic hash.
- Introduce a peer transport and owner APIs for enqueue, claim/lease, renew,
  complete, and retry. Start with fixed membership; do not yet support
  automatic rebalancing.
- Keep per-host politeness decisions at the hostname owner and enforce
  idempotent task IDs across retries and network reconnects.
- Add a local single-node implementation of the same ownership/task-store
  interfaces.

**Exit criteria:** multiple processes crawl disjoint host partitions, recover
leases after a worker is stopped, and do not lose or permanently strand URLs
during peer disconnection.

### Phase 3 — Optional DHT-backed routing and replicated metadata

- Implement or integrate the Kademlia-style peer directory and routing table.
- Add bootstrap, peer health checks, bounded lookup retries, metadata
  replication, and membership epochs.
- Route hostname ownership and task operations through DHT-discovered owners.
- Add replicated state handoff and recovery for node departure/failure.
- Test partition, restart, node addition/removal, stale owner, duplicate
  message, and concurrent lease-claim scenarios.

**Exit criteria:** ownership survives the agreed failure model; no queued task
is lost during tested membership changes; duplicate fetching is bounded and
observable.

### Phase 4 — Production hardening and adaptive scaling

- Add authentication, transport encryption, authorization, message/schema
  versioning, quotas, and protection against malformed or excessive peer
  traffic.
- Add operational dashboards/alerts for DHT health, ownership imbalance,
  leases, queue backpressure, retries, host throttling, and crawl progress.
- Tune worker counts, in-flight limits, queue capacities, and replication
  through representative benchmarks rather than fixed assumptions.
- Add graceful rolling upgrades and compatibility tests for persisted tasks
  and peer messages.

**Exit criteria:** operators can observe and recover from overload, node
failure, and rebalancing without manual task reconstruction.

## Validation strategy

- **Correctness:** canonical URL fixtures, duplicate/race tests, exact lease
  ownership, retry idempotency, and queue-full behavior.
- **Isolation:** deliberately slow parsing/output and confirm fetch event
  loops continue until configured backpressure is reached; block one peer and
  confirm unrelated owners keep processing.
- **Fault recovery:** kill a fetch worker, owner, and peer; restart nodes;
  interrupt peer communication; verify lease expiry and task recovery.
- **Politeness:** verify robots decisions, per-host concurrency, and minimum
  request intervals across all workers assigned to the same hostname.
- **Performance:** compare single-node throughput and resource use to the
  baseline, then measure scale-out efficiency, tail latency, duplicate rate,
  and DHT overhead at increasing node counts.

## Key design guardrails

- Keep network I/O, parsing, DHT operations, and output off one another's
  critical paths; use bounded queues and explicit backpressure.
- Never treat a process-local queue, set, or hash as distributed durable
  state.
- Prefer at-least-once task delivery with idempotent processing over claiming
  exactly-once network fetching.
- Enforce politeness by hostname ownership and shared scheduling state, not
  independently in each fetch thread.
- Preserve a single-node mode and test it through the same interfaces used by
  distributed mode.
