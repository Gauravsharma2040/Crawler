#!/usr/bin/env bash
# Launch two crawler OS processes against shared Redis/Valkey on one machine.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${CRAWLER_BIN:-$ROOT/build/crawler}"
MEMBERS="${CRAWLER_MEMBERS:-$ROOT/config/membership-local-2.example}"
REDIS_URL="${CRAWLER_REDIS_URL:-127.0.0.1:6379}"
SEED="${CRAWLER_SEED:-http://books.toscrape.com/}"
MAX_FETCHES="${CRAWLER_MAX_FETCHES:-200}"
THREADS="${CRAWLER_THREADS:-4}"
NODES="${CRAWLER_NODES:-1}"

if [[ ! -x "$BIN" ]]; then
  echo "Build first: cmake -B build && cmake --build build" >&2
  exit 1
fi

COMMON=(
  --cluster
  --redis-url "$REDIS_URL"
  --member-file "$MEMBERS"
  --seed "$SEED"
  --max-fetches "$MAX_FETCHES"
  --threads "$THREADS"
  --nodes "$NODES"
  --metrics-interval-ms 3000
)

LOG_DIR="${CRAWLER_LOG_DIR:-/tmp/crawler-cluster}"
mkdir -p "$LOG_DIR"

echo "Starting crawler-a (shard 0, cluster owner) -> $LOG_DIR/crawler-a.stderr"
"$BIN" "${COMMON[@]}" --node-id crawler-a \
  >"$LOG_DIR/crawler-a.stdout" 2>"$LOG_DIR/crawler-a.stderr" &
PID_A=$!

echo "Starting crawler-b (shard 1) -> $LOG_DIR/crawler-b.stderr"
"$BIN" "${COMMON[@]}" --node-id crawler-b \
  >"$LOG_DIR/crawler-b.stdout" 2>"$LOG_DIR/crawler-b.stderr" &
PID_B=$!

echo "PIDs: crawler-a=$PID_A crawler-b=$PID_B"
echo "Tail: tail -f $LOG_DIR/crawler-a.stderr $LOG_DIR/crawler-b.stderr"

wait "$PID_A" "$PID_B"