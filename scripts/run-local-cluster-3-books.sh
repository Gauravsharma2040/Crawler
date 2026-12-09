#!/usr/bin/env bash
# 3-process cluster benchmarks with shared Redis.
#
# CRAWLER_LAYOUT:
#   cooperative — all instances on books shard (2); same seeds; combined books.toscrape RPS
#   partitioned — shard 0/1/2 each get owned hosts (httpbin, quotes, books depth)
#   books       — legacy 1-host sharding (only shard 2 fetches; not for upper-bound)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${CRAWLER_BIN:-$ROOT/build/crawler}"
REDIS_URL="${CRAWLER_REDIS_URL:-127.0.0.1:6379}"
LAYOUT="${CRAWLER_LAYOUT:-cooperative}"
MAX_FETCHES="${CRAWLER_MAX_FETCHES:-300}"
THREADS="${CRAWLER_THREADS:-12}"
BATCH="${CRAWLER_BATCH:-32}"
HOST_INFLIGHT="${CRAWLER_HOST_INFLIGHT:-96}"
NODES="${CRAWLER_NODES:-2}"
METRICS_MS="${CRAWLER_METRICS_MS:-2000}"

case "$LAYOUT" in
  cooperative)
    MEMBERS="${CRAWLER_MEMBERS:-$ROOT/config/membership-local-3-books-coshard.example}"
    SEED_A="$ROOT/config/books-toscrape-depth-seeds.txt"
    SEED_B="$ROOT/config/books-toscrape-depth-seeds.txt"
    SEED_C="$ROOT/config/books-toscrape-depth-seeds.txt"
    ;;
  partitioned)
    MEMBERS="${CRAWLER_MEMBERS:-$ROOT/config/membership-local-3.example}"
    SEED_A="$ROOT/config/benchmark-shard0-seeds.txt"
    SEED_B="$ROOT/config/benchmark-shard1-quotes-seeds.txt"
    SEED_C="$ROOT/config/books-toscrape-depth-seeds.txt"
    ;;
  books)
    MEMBERS="${CRAWLER_MEMBERS:-$ROOT/config/membership-local-3.example}"
    SEED_A="$ROOT/config/books-toscrape-depth-seeds.txt"
    SEED_B="$ROOT/config/books-toscrape-depth-seeds.txt"
    SEED_C="$ROOT/config/books-toscrape-depth-seeds.txt"
    ;;
  *)
    echo "Unknown CRAWLER_LAYOUT=$LAYOUT (use cooperative|partitioned|books)" >&2
    exit 1
    ;;
esac

if [[ ! -x "$BIN" ]]; then
  echo "Build first: cmake -B build && cmake --build build" >&2
  exit 1
fi

if [[ "${CRAWLER_FLUSH_REDIS:-1}" == "1" ]]; then
  redis-cli FLUSHDB >/dev/null 2>&1 || valkey-cli FLUSHDB >/dev/null 2>&1 || true
fi

LOG_DIR="${CRAWLER_LOG_DIR:-/tmp/crawler-cluster-3books}"
rm -rf "$LOG_DIR"
mkdir -p "$LOG_DIR"

WALL_START=$(date +%s.%N)

start_one() {
  local id=$1
  local seed_file=$2
  echo "Starting $id (seeds: $seed_file) -> $LOG_DIR/$id.{stdout,stderr}" >&2
  "$BIN" \
    --cluster \
    --redis-url "$REDIS_URL" \
    --member-file "$MEMBERS" \
    --node-id "$id" \
    --seed-file "$seed_file" \
    --no-sitemap-bootstrap \
    --max-fetches "$MAX_FETCHES" \
    --threads "$THREADS" \
    --batch-size "$BATCH" \
    --nodes "$NODES" \
    --host-max-inflight "$HOST_INFLIGHT" \
    --host-interval-ms 0 \
    --url-limit 250000 \
    --metrics-interval-ms "$METRICS_MS" \
    >"$LOG_DIR/$id.stdout" 2>"$LOG_DIR/$id.stderr" &
}

start_one crawler-a "$SEED_A"
PID_A=$!
start_one crawler-b "$SEED_B"
PID_B=$!
start_one crawler-c "$SEED_C"
PID_C=$!

echo "layout=$LAYOUT members=$MEMBERS" >&2
echo "PIDs: crawler-a=$PID_A crawler-b=$PID_B crawler-c=$PID_C logs=$LOG_DIR" >&2

wait "$PID_A" "$PID_B" "$PID_C"
WALL_END=$(date +%s.%N)

SUMMARY="$LOG_DIR/summary.txt"
python3 - "$LOG_DIR" "$LAYOUT" "$MAX_FETCHES" "$THREADS" "$BATCH" "$HOST_INFLIGHT" "$WALL_START" "$WALL_END" <<'PY' | tee "$SUMMARY"
import json, re, sys
from pathlib import Path
log_dir = Path(sys.argv[1])
layout, max_f, threads, batch, host_inf = sys.argv[2:7]
t0, t1 = float(sys.argv[7]), float(sys.argv[8])
wall = max(t1 - t0, 1e-6)
ids = ['crawler-a', 'crawler-b', 'crawler-c']
print(f"=== 3-instance cluster ({layout}) ===")
print(f"max_fetches/instance={max_f} threads={threads} batch={batch} host_inflight={host_inf}")
print(f"wall_seconds={wall:.3f}")
print()
total = 0
per_rps = []
for id in ids:
    stderr = (log_dir / f"{id}.stderr").read_text()
    stdout_n = sum(1 for _ in (log_dir / f"{id}.stdout").open())
    total += stdout_n
    m = re.search(r"Successful (\d+) of (\d+).*?in ([0-9.]+)s \((\d+) RPS\)", stderr)
    print(f"--- {id} ---")
    if m:
        print(f"  {m.group(0)}")
        per_rps.append(int(m.group(4)))
    else:
        print("  (no final summary line)")
    metrics = [json.loads(l) for l in stderr.splitlines() if l.startswith('{"type":"metric"')]
    if metrics:
        last = metrics[-1]
        print(f"  urls_fetched={last.get('urls_fetched')} redis_enqueued={last.get('redis_enqueued')} "
              f"redis_remote_enqueued={last.get('redis_remote_enqueued')} transfers_started={last.get('transfers_started')}")
    print(f"  stdout_fetches={stdout_n}")
    print()
combined_rps = total / wall
print(f"combined_successful_fetches={total}")
print(f"combined_rps_wall={combined_rps:.1f}  (sum stdout / wall clock)")
if per_rps:
    print(f"sum_per_process_reported_rps={sum(per_rps)}  (each process uses its own elapsed)")
PY