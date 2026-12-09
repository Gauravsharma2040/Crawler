#!/bin/bash
# benchmark.sh - Runs the crawler and measures real-world throughput metrics
set -e

KEYWORDS=${1:-"electronics,deals"}
THREADS=${2:-16}
MAX_FETCHES=${3:-50}
LOG_FILE="/tmp/crawler_benchmark_$(date +%s).jsonl"

echo "========================================"
echo " HIGH-PERF CRAWLER BENCHMARK"
echo " Keywords:    $KEYWORDS"
echo " Threads:     $THREADS"
echo " Max Fetches: $MAX_FETCHES"
echo "========================================"

# Track wall clock time and memory
START_TS=$(date +%s%N)
START_MEM=$(cat /proc/meminfo | grep MemAvailable | awk '{print $2}')

# Run the crawler, capture stdout (JSONL) and stderr (logs) separately
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CRAWLER="${SCRIPT_DIR}/build/crawler"

"$CRAWLER" \
    --keywords "$KEYWORDS" \
    --search-seeds \
    --threads "$THREADS" \
    --max-fetches "$MAX_FETCHES" \
    > "$LOG_FILE" 2>&1

END_TS=$(date +%s%N)
END_MEM=$(cat /proc/meminfo | grep MemAvailable | awk '{print $2}')

ELAPSED_MS=$(( (END_TS - START_TS) / 1000000 ))
ELAPSED_S=$(echo "scale=3; $ELAPSED_MS / 1000" | bc)

# Count successful fetches from JSONL
TOTAL_FETCHED=$(grep -c '"status"' "$LOG_FILE" || echo 0)
TOTAL_BYTES=$(wc -c < "$LOG_FILE")
AVG_RPS=$(echo "scale=2; $TOTAL_FETCHED / $ELAPSED_S" | bc 2>/dev/null || echo "N/A")
MEM_USED_KB=$(( START_MEM - END_MEM ))

echo ""
echo "========================================"
echo " RESULTS"
echo "========================================"
echo " Total URLs Fetched:   $TOTAL_FETCHED"
echo " Wall Time:            ${ELAPSED_S}s"
echo " Throughput (RPS):     $AVG_RPS requests/sec"
echo " Output Data:          ${TOTAL_BYTES} bytes"
echo " Memory Delta:         ${MEM_USED_KB} KB used"
echo ""
echo " Per-URL Breakdown:"
cat "$LOG_FILE" | grep '"status"' || true
echo "========================================"
echo " Log saved to: $LOG_FILE"
