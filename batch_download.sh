#!/usr/bin/env bash
#
# LOBSTER Batch Download — streaming concurrent pipeline
#
# Submits bulk requests for all tickers in a file, polls until LOBSTER
# finishes processing, then downloads results with N parallel workers.
#
# Usage:
#   bash batch_download.sh                           # use defaults
#   bash batch_download.sh 2024-01-02 2024-12-31     # custom date range
#   bash batch_download.sh 2024-01-02 2024-12-31 /path/to/output
#
# Environment overrides (all optional):
#   TICKERS_FILE   — ticker list, one per line   (default: sp500_tickers.csv)
#   START_DATE     — YYYY-MM-DD                  (default: 1st positional arg or 2024-01-02)
#   END_DATE       — YYYY-MM-DD                  (default: 2nd positional arg or 2024-12-31)
#   OUT_DIR        — download destination         (default: 3rd positional arg or ./lobster_data)
#   LEVEL          — order book depth 1-10        (default: 10)
#   INTERVAL       — snapshot seconds, 60=minute  (default: 60)
#   SUBMIT_BATCH   — tickers per bulk request     (default: 50)
#   WORKERS        — parallel download processes  (default: 8)
#   POLL_SEC       — seconds between status polls (default: 30)
#   POLL_TIMEOUT   — max poll seconds             (default: 43200 = 12h)
#
set -euo pipefail

# ── resolve paths ─────────────────────────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOWNLOADER="$SCRIPT_DIR/lobster_download.py"
PYTHON="${PYTHON:-python3}"

# ── configuration ─────────────────────────────────────────────────────────────
TICKERS_FILE="${TICKERS_FILE:-$SCRIPT_DIR/sp500_tickers.csv}"
START_DATE="${START_DATE:-${1:-2024-01-02}}"
END_DATE="${END_DATE:-${2:-2024-12-31}}"
OUT_DIR="${OUT_DIR:-${3:-$SCRIPT_DIR/lobster_data}}"
LEVEL="${LEVEL:-10}"
INTERVAL="${INTERVAL:-60}"
SUBMIT_BATCH="${SUBMIT_BATCH:-50}"
WORKERS="${WORKERS:-8}"
POLL_SEC="${POLL_SEC:-30}"
POLL_TIMEOUT="${POLL_TIMEOUT:-43200}"

# ── helpers ───────────────────────────────────────────────────────────────────
mkdir -p "$OUT_DIR"
LOG="$OUT_DIR/batch_$(date +%Y%m%d_%H%M%S).log"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

ts()  { date '+%H:%M:%S'; }
log() { printf '[%s] %s\n' "$(ts)" "$*" | tee -a "$LOG"; }

# ── read tickers ──────────────────────────────────────────────────────────────
mapfile -t TICKERS < <(sed '/^$/d; s/\r//' "$TICKERS_FILE")
TOTAL=${#TICKERS[@]}

log "=============================================="
log " LOBSTER Batch Download"
log "=============================================="
log "Tickers file : $TICKERS_FILE ($TOTAL tickers)"
log "Date range   : $START_DATE → $END_DATE"
log "Level        : $LEVEL   Interval: ${INTERVAL}s"
log "Output dir   : $OUT_DIR"
log "Submit batch : $SUBMIT_BATCH tickers/request"
log "DL workers   : $WORKERS"
log "Log file     : $LOG"
log "----------------------------------------------"

# ══════════════════════════════════════════════════════════════════════════════
#  PHASE 1 — Submit bulk requests in chunks
# ══════════════════════════════════════════════════════════════════════════════
NUM_CHUNKS=$(( (TOTAL + SUBMIT_BATCH - 1) / SUBMIT_BATCH ))
log ""
log "Phase 1: Submitting $TOTAL tickers in $NUM_CHUNKS chunk(s) ..."

for (( i=0; i<TOTAL; i+=SUBMIT_BATCH )); do
    CHUNK_IDX=$(( i / SUBMIT_BATCH + 1 ))
    CHUNK=("${TICKERS[@]:i:SUBMIT_BATCH}")
    CHUNK_FILE="$TMP/chunk_${CHUNK_IDX}.txt"
    printf '%s\n' "${CHUNK[@]}" > "$CHUNK_FILE"

    log "  [$CHUNK_IDX/$NUM_CHUNKS] ${#CHUNK[@]} tickers (${CHUNK[0]} .. ${CHUNK[-1]})"

    $PYTHON "$DOWNLOADER" bulk \
        --tickers-file "$CHUNK_FILE" \
        --start-date "$START_DATE" --end-date "$END_DATE" \
        --level "$LEVEL" --interval "$INTERVAL" \
        --no-wait >> "$LOG" 2>&1

    # small delay between submissions to be gentle on the server
    [ "$CHUNK_IDX" -lt "$NUM_CHUNKS" ] && sleep 2
done

log "Phase 1 complete — all chunks submitted."

# ══════════════════════════════════════════════════════════════════════════════
#  PHASE 2 — Poll until server-side processing finishes
# ══════════════════════════════════════════════════════════════════════════════
log ""
log "Phase 2: Waiting for LOBSTER to finish processing ..."

POLL_START=$SECONDS
LAST_SUMMARY=""

while true; do
    STATUS=$($PYTHON "$DOWNLOADER" status 2>&1) || true

    # extract job count (lines matching "TICKER  2024-...")
    JOB_COUNT=$(echo "$STATUS" | grep -cE '^\S+\s+20[0-9]{2}-' || true)
    FINISHED=$(echo "$STATUS" | grep -oP '\d+ finished' || true)

    ELAPSED=$(( SECONDS - POLL_START ))

    if [ "$JOB_COUNT" -eq 0 ]; then
        log "  All processing complete! (${ELAPSED}s elapsed)"
        break
    fi

    if [ "$ELAPSED" -ge "$POLL_TIMEOUT" ]; then
        log "  WARNING: timed out after ${ELAPSED}s — downloading what is available"
        break
    fi

    # compact progress summary (first 5 jobs)
    # pipe through awk first to avoid SIGPIPE from head closing early on large output
    SUMMARY=$(echo "$STATUS" | awk '/^\S+\s+20[0-9]{2}-/{printf "%s:%s ", $1, $NF; if(++n>=5) exit}' || true)
    if [ "$JOB_COUNT" -gt 5 ]; then SUMMARY="${SUMMARY}(+$((JOB_COUNT-5)) more)"; fi

    if [ "$SUMMARY" != "$LAST_SUMMARY" ]; then
        log "  ${JOB_COUNT} job(s) processing — ${SUMMARY} [${FINISHED}] (${ELAPSED}s)"
        LAST_SUMMARY="$SUMMARY"
    fi

    sleep "$POLL_SEC"
done

# ══════════════════════════════════════════════════════════════════════════════
#  PHASE 3 — Download with N parallel workers
# ══════════════════════════════════════════════════════════════════════════════
log ""
log "Phase 3: Downloading with $WORKERS parallel workers ..."

# partition tickers into WORKERS groups
PER_WORKER=$(( (TOTAL + WORKERS - 1) / WORKERS ))
PIDS=()
WORKER_LOGS=()

for (( w=0; w<WORKERS; w++ )); do
    START_IDX=$(( w * PER_WORKER ))
    [ "$START_IDX" -ge "$TOTAL" ] && break

    SLICE=("${TICKERS[@]:START_IDX:PER_WORKER}")
    WLOG="$TMP/dl_worker_${w}.log"
    WORKER_LOGS+=("$WLOG")

    log "  Worker $((w+1)): ${#SLICE[@]} tickers (${SLICE[0]} .. ${SLICE[-1]})"

    # each worker is an independent lobster_download.py process
    $PYTHON "$DOWNLOADER" download \
        --tickers "${SLICE[@]}" \
        --start-date "$START_DATE" --end-date "$END_DATE" \
        --out-dir "$OUT_DIR" \
        > "$WLOG" 2>&1 &

    PIDS+=($!)
    # stagger by 1s so logins don't hit the server simultaneously
    sleep 1
done

log "  ${#PIDS[@]} worker(s) launched — waiting for completion ..."
log ""

# ── live tail: periodically show worker progress ──────────────────────────────
DONE_FLAGS="$TMP/done"
(
    # background monitor: print per-worker download count every 30s
    while [ ! -f "$DONE_FLAGS" ]; do
        sleep 30
        COUNTS=""
        for (( w=0; w<${#WORKER_LOGS[@]}; w++ )); do
            OK=$(grep -c '\[download\] OK:' "${WORKER_LOGS[$w]}" 2>/dev/null || true)
            OK=${OK:-0}
            SKIP=$(grep -c '\[download\] SKIP' "${WORKER_LOGS[$w]}" 2>/dev/null || true)
            SKIP=${SKIP:-0}
            COUNTS="${COUNTS} W$((w+1)):${OK}ok/${SKIP}skip"
        done
        log "  Progress —${COUNTS}"
    done
) &
MONITOR_PID=$!

# wait for all download workers
FAIL=0
for pid in "${PIDS[@]}"; do
    wait "$pid" 2>/dev/null || FAIL=$((FAIL + 1))
done

# stop monitor
touch "$DONE_FLAGS"
wait "$MONITOR_PID" 2>/dev/null || true

# merge worker logs
for wlog in "${WORKER_LOGS[@]}"; do
    [ -f "$wlog" ] && cat "$wlog" >> "$LOG"
done

# ══════════════════════════════════════════════════════════════════════════════
#  Summary
# ══════════════════════════════════════════════════════════════════════════════
TOTAL_7Z=$(find "$OUT_DIR" -maxdepth 1 -name '*.7z' 2>/dev/null | wc -l)
TOTAL_SIZE=$(du -sh "$OUT_DIR" 2>/dev/null | cut -f1)
ELAPSED_ALL=$(( SECONDS - POLL_START ))

# per-worker stats
log ""
log "=============================================="
log " COMPLETE"
log "=============================================="
for (( w=0; w<${#WORKER_LOGS[@]}; w++ )); do
    OK=$(grep -c '\[download\] OK:' "${WORKER_LOGS[$w]}" 2>/dev/null || true); OK=${OK:-0}
    SKIP=$(grep -c '\[download\] SKIP' "${WORKER_LOGS[$w]}" 2>/dev/null || true); SKIP=${SKIP:-0}
    ERR=$(grep -c '\[download\] ERROR\|SKIP (server' "${WORKER_LOGS[$w]}" 2>/dev/null || true); ERR=${ERR:-0}
    log "  Worker $((w+1)): $OK downloaded, $SKIP skipped, $ERR errors"
done
log "----------------------------------------------"
log "Files in $OUT_DIR : $TOTAL_7Z .7z files ($TOTAL_SIZE)"
log "Failed workers    : $FAIL"
log "Total time        : $((ELAPSED_ALL / 60))m $((ELAPSED_ALL % 60))s"
log "Full log          : $LOG"
log "=============================================="
