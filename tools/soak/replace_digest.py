"""Digest of a drv-quoter run (live.sh's `run` step): what its modifies did
(calls, answers, modify -> updated latency, refusals), its fills, transactions
and network fees, its profit and loss split in basis points of the volume it
traded, and the shapes of the adapter's WARN/ERROR lines.
usage: replace_digest.py <run dir> <run stdout> <run stderr>
Reads only."""
import json, sys, collections, re, statistics

run, out, err = sys.argv[1:4]
ev = [json.loads(l) for l in open(run + "/events.jsonl")]
k = collections.Counter(e["kind"] for e in ev)
print("events:", dict(sorted(k.items())))

# modify calls: the modify lines of one decision share a ts
calls = collections.defaultdict(list)
for e in ev:
    if e["kind"] == "modify":
        calls[e["ts"]].append(e)
sizes = collections.Counter(len(v) for v in calls.values())
print("modify calls:", len(calls), "by orders in the call:", dict(sizes))

# each modify's answer: the next updated / modify_rejected / modify_denied of its order
by_id = collections.defaultdict(list)
for e in ev:
    if e["kind"] in ("modify", "updated", "modify_rejected", "modify_denied", "modify_timeout", "filled", "canceled"):
        by_id[e.get("client_order_id")].append(e)
lat, unanswered, answers = [], [], collections.Counter()
part = []
for oid, es in by_id.items():
    for i, e in enumerate(es):
        if e["kind"] != "modify":
            continue
        ans = next((x for x in es[i + 1:] if x["kind"] in ("updated", "modify_rejected", "modify_denied", "canceled", "modify")), None)
        if ans is None or ans["kind"] == "modify":
            closed = any(x["kind"] == "filled" for x in es[i + 1:])
            unanswered.append((oid, e["ts"], "filled after" if closed else "nothing after"))
            continue
        answers[ans["kind"]] += 1
        if ans["kind"] == "updated":
            lat.append((ans["ts"] - e["ts"]) / 1e9)
            if e.get("filled", 0) > 0:
                part.append((oid, e["filled"], e["quantity"], ans.get("new_quantity"), e["desired"], ans.get("new_price")))
            elif abs(ans.get("new_quantity", 0) - e["quantity"]) > 1e-9 or abs(ans.get("new_price", 0) - e["desired"]) > 1e-9:
                part.append((oid, "DIFF", e["quantity"], ans.get("new_quantity"), e["desired"], ans.get("new_price")))
print("modify answers:", dict(answers), "| no answer line:", len(unanswered), unanswered[:5])
if lat:
    lat.sort()
    q = lambda p: lat[min(len(lat) - 1, int(p * len(lat)))]
    print(f"modify -> updated, s: n={len(lat)} median {statistics.median(lat):.2f} p90 {q(0.9):.2f} p99 {q(0.99):.2f} max {lat[-1]:.2f}")
print("modifies of a partly filled order, or an update that differs from what was asked (id, filled, asked qty, updated qty, asked px, updated px):")
for p in part[:15]:
    print("  ", p)
print("   total:", len(part), "of which partly filled:", sum(1 for p in part if p[1] != "DIFF"))

reasons = collections.Counter((e["kind"], re.sub(r"[0-9A-Za-z]{30,}", "<sig>", str(e.get("reason"))[:110])) for e in ev if e["kind"] in ("modify_rejected", "modify_denied", "modify_timeout", "cancel_rejected", "cancel_denied", "cancel_timeout", "rejected", "denied"))
for (kind, r), n in reasons.most_common(12):
    print(f"  {n:4d} {kind}: {r}")

upd = [e for e in ev if e["kind"] == "updated"]
print("updated lines:", len(upd), "with reconciliation:", sum(1 for e in upd if e.get("reconciliation")))
fills = [e for e in ev if e["kind"] == "filled"]
print("fills:", len(fills), "from a status report:", sum(1 for f in fills if f.get("reconciliation")), "not maker:", sum(1 for f in fills if f.get("liquidity_side") != "MAKER"))

s = json.load(open(run + "/summary.json"))
vol = s["buy"]["notional_usd"] + s["sell"]["notional_usd"]
# A run that never traded has no fees, no pnl and no trading_ns (null).
fee = s.get("network_fees_usd") or 0.0
print("summary:", {x: s.get(x) for x in ("reason", "requote_by", "submits", "cancels", "cancels_refused", "cancel_timeouts", "requotes", "modifies", "modify_transactions", "modify_rejects", "modify_timeouts", "mass_cancels", "pauses", "transactions", "rejected", "denied")})
print(f"volume {vol:.2f} USD, network fees {fee:.4f} USD = {1e4 * fee / vol if vol else 0:.2f} bps of volume; pnl {s['pnl_usd']}")
pnl = s.get("pnl_usd")
if pnl and vol:
    bps = lambda x: 1e4 * x / vol
    print(f"pnl in bps of volume: total {bps(pnl['total']):.2f} = spread at fill {bps(pnl['spread_at_fill']):.2f}"
          f" + markout {bps(pnl['markout']):.2f} + commission {bps(pnl['fees']['commission']):.2f}"
          f" + network {bps(pnl['fees']['network']):.2f}; maker rebates {bps(s.get('maker_rebates_usd') or 0.0):.2f}")
hours = (s["ended_ns"] - (s.get("trading_ns") or s["started_ns"])) / 3.6e12
if hours > 0:
    print(f"per hour: {s.get('transactions', 0) / hours:.0f} transactions, {len(fills) / hours:.0f} fills, {vol / hours:.0f} USD")

ansi = re.compile(r"\x1b\[[0-9;]*m")
pats = {"take-off wait": "take-off", "left unapplied": "left unapplied", "kept": "kept for", "resend": "resend", "scan applied": "scan applied",
        "dropped read": "the read is dropped", "re-base": "re-base of instrument", "replace anomaly": "anomaly", "no member to name": "no member to name",
        "in-flight no ledger": "in-flight-no-ledger-entry", "modify in flight": "MODIFY_IN_FLIGHT", "inferred fill": "inferred fill", "websocket": "reconnect"}
cnt = collections.Counter(); lev = collections.Counter(); distinct = collections.Counter()
for path in (out, err):
    for l in open(path, errors="replace"):
        l = ansi.sub("", l)
        for name, p in pats.items():
            if p in l:
                cnt[name] += 1
        m = re.search(r"\[(WARN|ERROR)\]", l)
        if m:
            lev[m.group(1)] += 1
            body = l.split("] ", 2)[-1] if "] " in l else l
            body = re.sub(r"[1-9A-HJ-NP-Za-km-z]{40,}", "<sig>", body)
            body = re.sub(r"\d+", "N", body)[:170]
            distinct[(m.group(1), body.strip())] += 1
print("adapter log shapes:", dict(cnt))
print("WARN/ERROR lines in both streams:", dict(lev))
for (lv, b), n in distinct.most_common(14):
    print(f"  {n:4d} {lv} {b}")
