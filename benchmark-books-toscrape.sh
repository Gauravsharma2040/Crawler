#!/bin/bash
# Saturates the fetch path using a pre-built catalogue seed list (discovery not the limit).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CRAWLER="${SCRIPT_DIR}/build/crawler"
SEED_FILE="${SCRIPT_DIR}/config/books-toscrape-catalogue-seeds.txt"
THREADS="${1:-48}"
BATCH="${2:-64}"
MAX_FETCHES="${3:-300}"
HOST_INFLIGHT="${4:-128}"

if [[ ! -x "$CRAWLER" ]]; then
  echo "Build first: mkdir -p build && cd build && cmake .. && cmake --build ."
  exit 1
fi

exec "$CRAWLER" \
  --seed-file "$SEED_FILE" \
  --no-sitemap-bootstrap \
  --threads "$THREADS" \
  --batch-size "$BATCH" \
  --max-fetches "$MAX_FETCHES" \
  --host-max-inflight "$HOST_INFLIGHT" \
  --host-interval-ms 0 \
  --url-limit 2000000 \
  --metrics-interval-ms 0