#!/usr/bin/env bash
#
# Poll /proc/<pid>/status every N seconds and log VmRSS + VmPeak to a
# file.  Intended to run alongside scripts/bench_chat.py to capture the
# server's memory footprint during the 5000-conn steady-state.
#
# Usage:
#   scripts/measure_rss.sh [-i interval_seconds] [-o output_path] [pid|pattern]
#
# If no positional arg is given we pgrep for `im-server`.  If a positional
# arg is a number it is treated as a PID; otherwise it is a pgrep -f
# pattern.
#
# Output format (whitespace-separated):
#   <epoch_seconds> <VmRSS_kB> <VmPeak_kB> <VmSize_kB> <threads>
#
set -euo pipefail

INTERVAL=2
OUTPUT="build/rss.log"

while getopts ":i:o:" opt; do
    case "$opt" in
        i) INTERVAL="$OPTARG" ;;
        o) OUTPUT="$OPTARG" ;;
        *) echo "usage: $0 [-i interval] [-o output] [pid|pattern]" >&2
           exit 2 ;;
    esac
done
shift $((OPTIND - 1))

TARGET="${1:-im-server}"

# Resolve target to a single PID, failing early if ambiguous.
if [[ "$TARGET" =~ ^[0-9]+$ ]]; then
    PID="$TARGET"
else
    mapfile -t pids < <(pgrep -f "$TARGET" || true)
    if [[ ${#pids[@]} -eq 0 ]]; then
        echo "no process matching '$TARGET'" >&2
        exit 1
    elif [[ ${#pids[@]} -gt 1 ]]; then
        echo "multiple processes match '$TARGET' (${pids[*]}); pass a PID" >&2
        exit 1
    fi
    PID="${pids[0]}"
fi

if [[ ! -r "/proc/$PID/status" ]]; then
    echo "cannot read /proc/$PID/status" >&2
    exit 1
fi

mkdir -p "$(dirname "$OUTPUT")"
echo "# pid=$PID interval=${INTERVAL}s started=$(date -Iseconds)" > "$OUTPUT"
echo "# epoch  VmRSS_kB  VmPeak_kB  VmSize_kB  threads" >> "$OUTPUT"

trap 'echo "stopped (pid gone or user SIGINT)" >&2' EXIT

while [[ -r "/proc/$PID/status" ]]; do
    # Parse the four fields we need in a single pass through /proc/<pid>/status.
    read -r ts rss peak size thr <<< "$(
        awk -v now="$(date +%s)" '
            /^VmRSS:/     { rss  = $2 }
            /^VmPeak:/    { peak = $2 }
            /^VmSize:/    { size = $2 }
            /^Threads:/   { thr  = $2 }
            END { print now, rss, peak, size, thr }
        ' "/proc/$PID/status"
    )"
    echo "$ts  $rss  $peak  $size  $thr" >> "$OUTPUT"
    sleep "$INTERVAL"
done
