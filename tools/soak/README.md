# Soak kit

A soak runs the quoter of [`examples/quoter`](../../examples/quoter/README.md)
on Solana mainnet with dust for a few hours, and reads afterwards whether the
adapter executed it correctly. It judges the adapter, not the strategy: what a
clean soak shows is listed under "Reading the result".

It moves real funds. Use a hot wallet that holds only what you are willing to
lose, and the dust sizes of the example config.

| Script | Does |
|---|---|
| `dry.sh <binary> <config>` | one `dry-run`: reads the venue's quotes and the reference, sends nothing; prints the tuning summary; exits with the dry run's code |
| `live.sh <binary> <config> <keypair> <label> <timeout_s>` | `rebalance`, then `run`, then `cancel-all`; a step still running after its time gets one SIGINT (the quoter's exit, with its mass cancel; SIGKILL 150 s later) and keeps the quoter's own exit code; prints each step's exit and last lines, and the run's summary; exits non-zero when a step failed |
| `watch-run.sh <launch log> <pid> <max_s>` | waits for a background `live.sh` to end (or `max_s`), then prints the run's counts, its last equity line, the reconcile and the WARN/ERROR lines |
| `replace_digest.py <run dir> <stdout> <stderr>` | what the run's modifies did, its fills, transactions and fees, and its profit and loss in bps of volume |

The scripts work in `$QUOTER_DIR`, else the current directory: each run's
directory lands in `runs/` there, each step's output beside it as
`<label>-<time>-<step>.out` and `.err`.

## Before

1. A wallet and a venue account, with the adapter's `drv-setup` (see the root
   [README](../../README.md), "Set up your wallet"): `keygen`, then fund the
   address with SOL for transaction fees, then `init-deposit` (at most 11
   USDC). `check` shows what the venue sees.
2. Build the quoter:

   ```sh
   cargo build --release --locked -p deriverse-quoter
   ```

   The binary is `target/release/drv-quoter`. Unset `HYPERLIQUID_PK`: the quoter
   takes no Hyperliquid key, `dry-run` and `run` end in error while it is set,
   and `live.sh` runs nothing.
3. Copy [`examples/quoter/config/example.toml`](../../examples/quoter/config/example.toml)
   and read its comments. Its required keys bound money: `quantity_sol` (each
   order), `target_sol` and `band_sol` (the SOL the strategy holds between
   `target - band` and `target + band`), `loss_total_usd`, `loss_hour_usd`,
   `rebalance_max_sol`, `duration_s`.

## Dry run

```sh
tools/soak/dry.sh target/release/drv-quoter my.toml
```

It runs until `duration_s` or Ctrl-C and sends nothing. Read the `TUNING`
line:

- the longest and the 99th-percentile gap between reference samples, against
  `ref_stale_s`: a gap above it would suspend quoting (one mass cancel) in a
  live run;
- the gap between venue quotes and the venue's median spread;
- the pauses by kind (reference move, fair-value gap, stale);
- `requotes_live`, `requote_transactions_live`: the requotes, and the
  transactions they take, a live run would have sent.

## Live run

In the background, so that the run outlives the terminal:

```sh
nohup tools/soak/live.sh target/release/drv-quoter my.toml /path/to/hot.json soak 4000 \
    > soak-launch.log 2>&1 &
tools/soak/watch-run.sh soak-launch.log $! 3600
```

`live.sh` first moves the venue account's SOL to `target_sol` with one MARKET
order (`rebalance`; nothing under 0.02 SOL, refused above `rebalance_max_sol`),
then runs the quoter, then sends one mass cancel (`cancel-all`) and lists what
still rests. The run refuses to start, sending nothing, when the wallet already
has an order resting on the instrument (`--cancel-resting` cancels them first).

To stop a run: Ctrl-C (or SIGTERM) once makes the quoter exit with a mass
cancel; a second one stops the node at once. `drv-quoter cancel-all --keypair
<path>` cancels every order the wallet rests on the instrument.

## Reading the result

The run's directory holds `events.jsonl`, `fills.jsonl`, `equity.jsonl` and
`summary.json` (their fields: the quoter's [README](../../examples/quoter/README.md),
"Run directory"). The last stdout line of `run` is
`QUOTER <reason> pnl_usd=<x> fills=<n>`; its exit is 0 iff the reason is
`duration` or `interrupted`, nothing is outstanding and the node stopped clean.
An order still outstanding is printed with the `drv-spot-order cancel` command
that removes it.

`watch-run.sh` prints the reconcile: the wallet's SOL when trading began
(`inventory0_sol` of the `trading` event), plus the fills up to the last equity
line, against the strategy's inventory and the venue account's SOL on that
line, and how many 10-second equity lines saw the account differ from the
strategy.

`replace_digest.py` prints the modify calls by size, each modify's answer
(`updated`, `modify_rejected`, `modify_denied`) and the modify → updated
latency, the refusals by reason, the fills booked from a status report and the
fills not maker, the transactions and fills per hour, the network fees in bps
of volume, and the profit and loss split in bps of volume:

```
total = spread at fill + markout + commission + network
```

each term `10⁴ × its USD / (buy notional + sell notional)`, from
`summary.json`: `pnl_usd.total`, `.spread_at_fill`, `.markout`,
`.fees.commission` and `.fees.network`, over `buy` and `sell`. The two fee
terms are signed as profit: `fees.commission` is minus the commission paid, so
a maker rebate makes it positive, and `fees.network` is minus the network
fees.

A clean soak shows:

- the reconcile equal to the unit, and no 10-second line where the account
  differed from the strategy for longer than one read;
- every fill `MAKER`, with its trade id; a fill booked from a status report
  (`reconciliation: true`) is one the client's own event missed;
- no `rejected` or `denied` but those the run's own refusals explain, and every
  `modify_rejected` explained by its reason (`DERIVERSE_NOT_RESTING`: the order
  was filled or cancelled first);
- nothing outstanding at the end, and `cancel-all` finding nothing to cancel;
- the WARN and ERROR lines each explained (a reconnect, a cut log). The
  scripts read both of a step's streams: a NautilusTrader node writes ERROR
  lines to stderr and every other line, WARN included, to stdout.

Each transaction costs 5,000 lamports of base fee plus the priority fee,
`priority_fee_microlamports × compute_unit_limit / 10⁶` lamports: 400 at the
adapter's defaults.
