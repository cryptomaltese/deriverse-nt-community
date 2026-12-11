#!/bin/bash
# One live soak step of drv-quoter: rebalance to the target, run, then a
# cancel-all as the venue-side check. Each step's stdout and stderr go to
# files in the work directory, named after the label and the start time. A
# step past its time gets one SIGINT (the quoter's own exit, its mass cancel),
# then SIGKILL 150 s later; its exit code is the quoter's. The script exits
# non-zero when a step failed. A NautilusTrader node writes ERROR lines to
# stderr and every other line, WARN included, to stdout: both are counted.
# With HYPERLIQUID_PK set the script runs nothing: `run` would refuse to start
# (the quoter takes no Hyperliquid key) after `rebalance` had traded.
#
# usage: live.sh <binary> <config> <keypair> <label> <timeout_s>
#   work directory: $QUOTER_DIR, else the current directory (runs/ lands there)
set -u
BIN="${1:?binary}"; CFG="${2:?config}"; K="${3:?keypair}"; LABEL="${4:?label}"; TMO="${5:?timeout seconds}"
R="${QUOTER_DIR:-$PWD}"
cd "$R" || exit 1
TS=$(date -u +%Y%m%dT%H%M%SZ); P="$R/$LABEL-$TS"
[ -z "${HYPERLIQUID_PK+set}" ] || { echo "LIVE stop: HYPERLIQUID_PK is set and drv-quoter run refuses to start with it; unset it. Nothing was run"; exit 1; }
echo "live start $TS label $LABEL binary $(sha256sum "$BIN" | cut -c1-12) config $(sha256sum "$CFG" | cut -c1-12)"
step() { n=$1; t=$2; shift 2; timeout --foreground --preserve-status -s INT -k 150 "$t" "$BIN" "$@" > "$P-$n.out" 2> "$P-$n.err"; e=$?; echo "$n exit=$e at $(date -u +%T)Z: $(tail -n 3 "$P-$n.out" | tr '\n' ' ' | cut -c1-500)"; echo "  stdout and stderr: $(cat "$P-$n.out" "$P-$n.err" | grep -a -c '\[ERROR\]') ERROR, $(cat "$P-$n.out" "$P-$n.err" | grep -a -c '\[WARN\]') WARN"; return $e; }
step rebalance 400 rebalance --config "$CFG" --keypair "$K" || { echo "LIVE stop: rebalance did not end clean; nothing else was run"; exit 1; }
step run "$TMO" run --config "$CFG" --keypair "$K"; run_exit=$?
step cancel-all 400 cancel-all --keypair "$K"; ca_exit=$?
D=$(ls -t "$R/runs" | head -n 1)
echo "run dir: $R/runs/$D"
echo "--- summary.json:"; cut -c1-3000 "$R/runs/$D/summary.json" 2>/dev/null
echo "--- ERROR and WARN lines of the run (distinct, both streams):"; cat "$P-run.out" "$P-run.err" | grep -a '\[ERROR\]\|\[WARN\]' | sed 's/\x1b\[[0-9;]*m//g; s/^[^ ]* //' | cut -c1-240 | sort | uniq -c | sort -rn | head -n 10
echo "LIVE done label=$LABEL run_exit=$run_exit cancel_all_exit=$ca_exit"
[ "$run_exit" -eq 0 ] && [ "$ca_exit" -eq 0 ]
