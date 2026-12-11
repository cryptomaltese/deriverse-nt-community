#!/bin/bash
# A dry run of drv-quoter: reads the venue's quotes and the reference, sends
# nothing. Prints the tuning summary and the WARN/ERROR lines of both streams
# (a NautilusTrader node writes ERROR to stderr, every other line to stdout),
# and exits with the dry run's exit code.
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
echo "--- stdout and stderr: $(cat "$R/dry-$TS.out" "$R/dry-$TS.err" | grep -a -c '\[ERROR\]') ERROR, $(cat "$R/dry-$TS.out" "$R/dry-$TS.err" | grep -a -c '\[WARN\]') WARN; distinct:"; cat "$R/dry-$TS.out" "$R/dry-$TS.err" | grep -a '\[ERROR\]\|\[WARN\]' | sed 's/\x1b\[[0-9;]*m//g; s/^[^ ]* //' | cut -c1-300 | sort | uniq -c | sort -rn | head -n 8
echo "--- run dir:"; ls -t "$R/runs" | head -n 1
echo "DRY done exit=$e"
exit "$e"
