#!/bin/bash
set -e
mkdir -p build
cd build
cmake .. -DCMAKE_BUILD_TYPE=Release 2>&1 | tail -3
cmake --build . -j4 2>&1 | tail -3
cd ..

KEYWORDS=${1:-"electronics,deals"}
THREADS=${2:-8}
MAX_FETCHES=${3:-50}
SEED=${4:-""}

echo "========================================"
echo " HIGH-PERF CRAWLER BENCHMARK"
echo " Keywords:    $KEYWORDS"
echo " Threads:     $THREADS"
echo " Max Fetches: $MAX_FETCHES"
echo " Seed:        ${SEED:-'(keyword generated)'}"
echo "========================================"

LOG_FILE="/tmp/crawler_bench_$(date +%s).jsonl"
START_MEM=$(grep MemAvailable /proc/meminfo | awk '{print $2}')

SEED_ARG=""
if [ -n "$SEED" ]; then
    SEED_ARG="--seed $SEED"
fi

{ time ./build/crawler \
    --keywords "$KEYWORDS" \
    --threads "$THREADS" \
    --max-fetches "$MAX_FETCHES" \
    $SEED_ARG \
    2>&1 | tee "$LOG_FILE"; } 2>&1

END_MEM=$(grep MemAvailable /proc/meminfo | awk '{print $2}')
MEM_DELTA=$(( START_MEM - END_MEM ))

TOTAL_FETCHED=$(grep -c '"status"' "$LOG_FILE" 2>/dev/null || echo 0)
TOTAL_BYTES=$(wc -c < "$LOG_FILE")

echo ""
echo "========================================"
echo " RESULTS SUMMARY"
echo "========================================"
echo " URLs Successfully Fetched : $TOTAL_FETCHED"
echo " Total Output Data         : ${TOTAL_BYTES} bytes"
echo " Memory Delta              : ${MEM_DELTA} KB"
echo "========================================"

KEYWORDS=${1:-"electronics,deals"}
THREADS=${2:-16}
MAX_FETCHES=${3:-30}

echo "========================================"
echo " HIGH-PERF CRAWLER BENCHMARK"
echo " Keywords:    $KEYWORDS"
echo " Threads:     $THREADS"
echo " Max Fetches: $MAX_FETCHES"
echo "========================================"

LOG_FILE="/tmp/crawler_bench_$(date +%s).jsonl"
START_MEM=$(grep MemAvailable /proc/meminfo | awk '{print $2}')

# time wraps the crawler, stderr (INFO logs) interleaved - separate with tee
{ time ./build/crawler \
    --keywords "$KEYWORDS" \
    --threads "$THREADS" \
    --max-fetches "$MAX_FETCHES" \
    2>&1 | tee "$LOG_FILE"; } 2>&1

END_MEM=$(grep MemAvailable /proc/meminfo | awk '{print $2}')
MEM_DELTA=$(( START_MEM - END_MEM ))

TOTAL_FETCHED=$(grep -c '"status"' "$LOG_FILE" 2>/dev/null || echo 0)
TOTAL_BYTES=$(wc -c < "$LOG_FILE")

echo ""
echo "========================================"
echo " RESULTS SUMMARY"
echo "========================================"
echo " URLs Successfully Fetched : $TOTAL_FETCHED"
echo " Total Output Data         : ${TOTAL_BYTES} bytes"
echo " Memory Delta              : ${MEM_DELTA} KB"
echo "========================================"
echo " (Wall-clock 'real' time above is your end-to-end elapsed time)"
