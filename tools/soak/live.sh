#!/bin/bash
# One live soak step of drv-quoter: rebalance to the target, run, then a
# cancel-all as the venue-side check. Each step's stdout and stderr go to
# files in the work directory, named after the label and the start time.
#
# usage: live.sh <binary> <config> <keypair> <label> <timeout_s>
#   work directory: $QUOTER_DIR, else the current directory (runs/ lands there)
set -u
BIN="${1:?binary}"; CFG="${2:?config}"; K="${3:?keypair}"; LABEL="${4:?label}"; TMO="${5:?timeout seconds}"
R="${QUOTER_DIR:-$PWD}"
cd "$R" || exit 1
TS=$(date -u +%Y%m%dT%H%M%SZ); P="$R/$LABEL-$TS"
echo "live start $TS label $LABEL binary $(sha256sum "$BIN" | cut -c1-12) config $(sha256sum "$CFG" | cut -c1-12)"
step() { n=$1; t=$2; shift 2; timeout -s INT -k 150 "$t" "$BIN" "$@" > "$P-$n.out" 2> "$P-$n.err"; e=$?; echo "$n exit=$e at $(date -u +%T)Z: $(tail -n 3 "$P-$n.out" | tr '\n' ' ' | cut -c1-500)"; echo "  stderr: $(wc -l < "$P-$n.err") lines, $(grep -a -c 'ERROR' "$P-$n.err") ERROR, $(grep -a -c 'WARN' "$P-$n.err") WARN"; return $e; }
step rebalance 400 rebalance --config "$CFG" --keypair "$K" || { echo "LIVE stop: rebalance did not end clean; nothing else was run"; exit 1; }
step run "$TMO" run --config "$CFG" --keypair "$K"; run_exit=$?
step cancel-all 400 cancel-all --keypair "$K"; ca_exit=$?
D=$(ls -t "$R/runs" | head -n 1)
echo "run dir: $R/runs/$D"
echo "--- summary.json:"; cut -c1-3000 "$R/runs/$D/summary.json" 2>/dev/null
echo "--- ERROR lines of the run (distinct):"; grep -a 'ERROR' "$P-run.err" | sed 's/^[^ ]* //' | cut -c1-240 | sort | uniq -c | sort -rn | head -n 10
echo "LIVE done label=$LABEL run_exit=$run_exit cancel_all_exit=$ca_exit"
