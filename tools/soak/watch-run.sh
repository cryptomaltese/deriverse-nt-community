#!/bin/bash
# Quiet watcher of a live run started in the background by live.sh: exits when
# the run's launcher log shows its last line, when the launcher process is
# gone, or after <max_s> seconds (a checkpoint), whichever is first; then
# prints the launcher log's step lines, the run's event counts, its last equity
# line, the reconcile (the start plus the fills against the strategy's
# inventory and the venue account's SOL) and the distinct WARN/ERROR lines of
# the run's stdout and stderr (a NautilusTrader node writes ERROR to stderr,
# every other line, WARN included, to stdout).
# On a finished run (the process gone) it reports at once.
#
# usage: watch-run.sh <launch log> <pid> <max_s>
#   work directory: $QUOTER_DIR, else the current directory
set -u
LOG="${1:?log}"; PID="${2:?pid}"; MAX="${3:?max seconds}"
R="${QUOTER_DIR:-$PWD}"
t0=$(date +%s)
while :; do
  if grep -q '^LIVE done\|^LIVE stop' "$LOG" 2>/dev/null; then why="run ended"; break; fi
  if ! kill -0 "$PID" 2>/dev/null; then why="launcher process gone"; break; fi
  if [ $(( $(date +%s) - t0 )) -ge "$MAX" ]; then why="checkpoint after ${MAX}s"; break; fi
  sleep 20
done
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) WATCHRUN: $why"
echo "--- launcher log (its start, each step's exit, its last line):"; grep -a '^live start \|^[a-z-]* exit=\|^LIVE \|^run dir: ' "$LOG" | cut -c1-600
D=$(ls -t "$R/runs" | head -n 1); echo "--- run dir $D"
python3 -I - "$R/runs/$D" <<'PY'
import json,sys,collections
D=sys.argv[1]
ev=[json.loads(l) for l in open(D+'/events.jsonl')]
k=collections.Counter(e["kind"] for e in ev)
print("events:",{x:k[x] for x in ("submit","accepted","modify","updated","modify_rejected","modify_timeout","cancel","canceled","cancel_timeout","filled","cancel_rejected","cancel_denied","rejected","denied","pause","mass_cancel","stale","fair_gap_pause","stop") if k.get(x)})
eq=[json.loads(l) for l in open(D+'/equity.jsonl')]
l=eq[-1]; print("last equity:",{x:l.get(x) for x in ("phase","account_sol","account_usdc","inventory_sol","pnl_usd","open_orders","ref_age_s")})
fills=[e for e in ev if e["kind"]=="filled"]
# fills up to the last equity line only: a fill after that line is in the events, not yet in the line
dsol=sum((1 if f["fill_side"]=="BUY" else -1)*f["last_qty"] for f in fills if f["ts"]<=l["ts"])
print("fills:",len(fills),"booked from a status report:",sum(1 for f in fills if f.get("reconciliation")),"not maker:",sum(1 for f in fills if f.get("liquidity_side")!="MAKER"))
tr=next((e for e in ev if e["kind"]=="trading"),None)
if tr:
    inv0=tr["inventory0_sol"]; lines=[q for q in eq if q.get("inventory_sol") is not None]
    off=[q for q in lines if q.get("account_sol") is not None and abs(q["account_sol"]-q["inventory_sol"])>1e-9]
    print(f"reconcile at the last equity line: start {inv0} + fills {dsol:+.9f} = {inv0+dsol:.9f}; strategy {l.get('inventory_sol')}; venue account {l.get('account_sol')}; 10-second lines where the account differed from the strategy: {len(off)} of {len(lines)}")
PY
E=$(ls -t "$R"/*-run.err 2>/dev/null | head -n 1)
if [ -n "$E" ]; then
  O="${E%.err}.out"
  echo "--- $O and $E: ERROR $(cat "$O" "$E" 2>/dev/null | grep -a -c '\[ERROR\]'), WARN $(cat "$O" "$E" 2>/dev/null | grep -a -c '\[WARN\]')"
  cat "$O" "$E" 2>/dev/null | grep -a '\[ERROR\]\|\[WARN\]' | sed 's/\x1b\[[0-9;]*m//g; s/^[^ ]* //' | cut -c1-200 | sed 's/tx [1-9A-HJ-NP-Za-km-z]\{40,\}/tx <sig>/; s/slot [0-9]*/slot N/g' | sort | uniq -c | sort -rn | head -n 8
fi
