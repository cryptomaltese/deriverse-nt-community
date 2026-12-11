#!/bin/bash
# A dry run of drv-quoter: reads the venue's quotes and the reference, sends
# nothing. Prints the tuning summary and the WARN/ERROR lines.
#
# usage: dry.sh <binary> <config>
#   work directory: $QUOTER_DIR, else the current directory (runs/ lands there)
set -u
BIN="${1:?binary}"; CFG="${2:?config}"
R="${QUOTER_DIR:-$PWD}"
cd "$R" || exit 1
TS=$(date -u +%Y%m%dT%H%M%SZ)
echo "dry run start $TS binary $(sha256sum "$BIN" | cut -c1-12) config $CFG"
"$BIN" dry-run --config "$CFG" > "$R/dry-$TS.out" 2> "$R/dry-$TS.err"; e=$?
echo "exit=$e at $(date -u +%T)Z"
echo "--- last stdout lines:"; tail -n 4 "$R/dry-$TS.out" | cut -c1-1500
echo "--- stderr: $(wc -l < "$R/dry-$TS.err") lines; WARN/ERROR lines:"; grep -a -c 'WARN\|ERROR' "$R/dry-$TS.err"; grep -a 'ERROR' "$R/dry-$TS.err" | cut -c1-300 | sort | uniq -c | sort -rn | head -n 8
echo "--- run dir:"; ls -t "$R/runs" | head -n 1
echo "DRY done exit=$e"
