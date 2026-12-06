//! Attended live harness for the spot execution client: mainnet instrument 0
//! (WSOL-USDC), at most one live order per run.
//!
//!   drv-exec-live <gate0|ioc-nomatch|ioc-fill|sell-back> --keypair <path>
//!                 --out <file.jsonl> [--qty <q>]
//!                 [--rpc-url <url>] [--ws-url <url>] [--api-key-file <path>]
//!
//! | Command | Order |
//! |---|---|
//! | `gate0` | none: the venue state record |
//! | `ioc-nomatch` | LIMIT FOK BUY `LIVE_QTY` (denied locally, nothing sent), then LIMIT IOC BUY `LIVE_QTY` at best bid × 0.95 |
//! | `ioc-fill` | LIMIT IOC BUY `LIVE_QTY` at best ask × 1.01 |
//! | `sell-back` | MARKET SELL `--qty q`, `0.02 ≤ q ≤ 0.03` (`--qty` only here) |
//!
//! A run appends JSON lines to `--out`: `run` (the command, the signer and
//! the endpoints: host and key use), `pre_state`, one `event` per
//! execution event, `tx` (the order's own transaction reports, read by
//! `get_transaction` on the signature the client logged), `post_state` and
//! `verdict`; it exits 0 iff the verdict passes. A state line holds the
//! instrument-0 TOB and bid/ask order counts, per token the raw spec §1.8
//! `R`, `A0` (= `A_{t,0}`), `A`, `O` and `total`, and the signer's SOL
//! lamports.
//!
//! Guards before the order: pre-state counts 0/0, a two-sided book,
//! `qty × reference price ≤ MAX_NOTIONAL_USD` (reference: the limit price, or
//! the best bid for the MARKET SELL). `ioc-nomatch` sends its IOC only after
//! the FOK check passed. The orders go through `DeriverseExecutionClient`
//! (keypair loaded from `DeriverseExecClientConfig.keypair_path`); events are
//! awaited until the order's terminal event or `TERMINAL_WAIT`, then, for
//! `ioc-fill`, until an `AccountState` follows it or `SETTLE_WAIT`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::Duration;

use anyhow::Context;
use serde::Serialize;
use serde_json::{json, Value};
use solana_pubkey::Pubkey;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::Instant;

use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::ExecutionClient;
use nautilus_common::factories::order::OrderFactory;
use nautilus_common::live::runner::set_exec_event_sender;
use nautilus_common::live::LiveClock;
use nautilus_common::messages::execution::SubmitOrder;
use nautilus_common::messages::ExecutionEvent;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_core::UUID4;
use nautilus_model::enums::{LiquiditySide, OrderSide, TimeInForce};
use nautilus_model::events::{AccountState, OrderEventAny};
use nautilus_model::identifiers::{AccountId, ClientId, ClientOrderId, StrategyId, TraderId};
use nautilus_model::instruments::{Instrument, InstrumentAny};
use nautilus_model::orders::{Order, OrderAny};

use deriverse_nt::common::consts::{DF, INSTR_SNAPSHOT_LEN, PRICE_PRECISION};
use deriverse_nt::config::{CliArgs, DeriverseExecClientConfig, Takes};
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::decode::client::client_spot_token_balance;
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::decode::logs::{
    decode_program_data_line, logs_truncated, venue_lines, DeriverseLogEvent,
};
use deriverse_nt::decode::spot::order_count;
use deriverse_nt::execution::{
    read_spot_state, DeriverseExecutionClient, SpotState, ACCOUNT_STATE_INTERVAL_SECS,
};
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use deriverse_nt::rpc::{DeriverseRpcClient, SolanaRpc};
use deriverse_nt::tx::accounts::{resolve_directory, InstrMeta, VenueContext, VenueDirectory};
use deriverse_nt::tx::keys::{load_signing_key, signer_pubkey};

const INSTR: u32 = 0;
/// Instrument 0's minimum quantity (spec §1.4).
const LIVE_QTY: f64 = 0.02;
const SELL_BACK_MAX_QTY: f64 = 0.03;
const MAX_NOTIONAL_USD: f64 = 4.0;
const NOMATCH_PX_FACTOR: f64 = 0.95;
const FILL_PX_FACTOR: f64 = 1.01;
/// Longer than the spec §4 bound of 398 800 ms.
const TERMINAL_WAIT: Duration = Duration::from_secs(420);
/// The FOK check: its event is emitted synchronously by `submit_order`.
const FOK_WAIT: Duration = Duration::from_secs(2);
/// The FOK check's `OrderDenied` reason (spec §1.4).
const FOK_DENIED: &str = "UNSUPPORTED_TIME_IN_FORCE: FOK";
/// After the terminal event: an `AccountState` (the order task's spec §1.8
/// read, else the interval read). Two interval periods: the next interval
/// read starts within one, and its reads finish inside the second.
const SETTLE_WAIT: Duration = Duration::from_secs(2 * ACCOUNT_STATE_INTERVAL_SECS);
/// `get_transaction` attempts, `TX_RETRY` apart.
const TX_ATTEMPTS: u32 = 10;
const TX_RETRY: Duration = Duration::from_secs(3);
const NOMATCH_MAX_LAMPORTS: i128 = 10_000;
const GATE0_MIN_USDC: i128 = 5;
const GATE0_MIN_LAMPORTS: u64 = 10_000_000;
const CLIENT_ID: &str = "DERIVERSE";
/// The client's line per sent transaction (`src/execution.rs` module doc).
const TX_LINE_PREFIX: &str = "deriverse tx: ";

// ── Logging: stderr, keeping the client's `deriverse tx:` lines ─────────────

static TX_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct TxLineTee(env_logger::Logger);

impl log::Log for TxLineTee {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        self.0.enabled(metadata)
    }

    fn log(&self, record: &log::Record) {
        let msg = record.args().to_string();
        if msg.starts_with(TX_LINE_PREFIX) {
            TX_LINES.lock().expect("tx lines").push(msg);
        }
        self.0.log(record);
    }

    fn flush(&self) {
        self.0.flush();
    }
}

fn init_logging() {
    let inner =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).build();
    let level = inner.filter().max(log::LevelFilter::Info);
    log::set_boxed_logger(Box::new(TxLineTee(inner))).expect("one logger");
    log::set_max_level(level);
}

/// The signatures the client logged for `cid`.
fn signatures(cid: &ClientOrderId) -> Vec<String> {
    let head = format!("{TX_LINE_PREFIX}client_order_id={cid} signature=");
    TX_LINES
        .lock()
        .expect("tx lines")
        .iter()
        .filter_map(|l| l.strip_prefix(&head)?.split_whitespace().next())
        .map(str::to_owned)
        .collect()
}

// ── Records ────────────────────────────────────────────────────────────────

/// One token's spec §1.8 raw state.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct TokenRaw {
    ticker: String,
    decimals: u32,
    #[serde(rename = "R")]
    r: i128,
    /// `A_{t,0}`.
    #[serde(rename = "A0")]
    a0: i128,
    #[serde(rename = "A")]
    a: i128,
    #[serde(rename = "O")]
    o: i128,
    /// `R + A + O`.
    total: i128,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct State {
    /// The spec §1.8 read's slot (0 without a ClientPrimary account).
    slot: u64,
    book_slot: u64,
    client_primary: bool,
    bid_px: Option<i64>,
    bid_qty: Option<i64>,
    ask_px: Option<i64>,
    ask_qty: Option<i64>,
    /// Instrument 0's own resting bid / ask order counts.
    bid_count: u32,
    ask_count: u32,
    tokens: BTreeMap<u32, TokenRaw>,
    sol_lamports: u64,
}

/// The spec §1.8 raw state over `dir`'s instruments' tokens.
fn state_of(dir: &VenueDirectory, spot: Option<&SpotState>) -> State {
    let mut s = State {
        tokens: dir
            .instruments
            .values()
            .flat_map(|m| [m.asset_token_id, m.crncy_token_id])
            .filter_map(|t| {
                let token = dir.tokens.get(&t)?;
                Some((
                    t,
                    TokenRaw {
                        ticker: token.ticker.to_string(),
                        decimals: token.decimals,
                        ..TokenRaw::default()
                    },
                ))
            })
            .collect(),
        ..State::default()
    };
    if let Some(spot) = spot {
        s.slot = spot.slot;
        s.client_primary = true;
        for (t, token) in &mut s.tokens {
            token.r = client_spot_token_balance(&spot.records, *t).map_or(0, i128::from);
        }
        for (i, info) in &spot.infos {
            let meta = &dir.instruments[i];
            for (t, avail, in_orders) in [
                (
                    meta.asset_token_id,
                    info.avail_asset_tokens.value,
                    info.in_orders_asset_tokens.value,
                ),
                (
                    meta.crncy_token_id,
                    info.avail_crncy_tokens.value,
                    info.in_orders_crncy_tokens.value,
                ),
            ] {
                if let Some(token) = s.tokens.get_mut(&t) {
                    token.a += i128::from(avail);
                    token.o += i128::from(in_orders);
                    if *i == INSTR {
                        token.a0 += i128::from(avail);
                    }
                }
            }
            if *i == INSTR {
                s.bid_count = order_count(info.bids_entry);
                s.ask_count = order_count(info.asks_entry);
            }
        }
    }
    for token in s.tokens.values_mut() {
        token.total = token.r + token.a + token.o;
    }
    s
}

/// An order event, at the venue's raw scales.
#[derive(Clone, Debug, PartialEq, Serialize)]
enum Step {
    Denied(String),
    Submitted,
    Accepted(String),
    Rejected { reason: String, due_post_only: bool },
    Canceled(Option<String>),
    Filled(FillStep),
    Other(String),
}

/// `None`: not an integer count of the venue unit.
#[derive(Clone, Debug, PartialEq, Serialize)]
struct FillStep {
    venue_order_id: String,
    trade_id: String,
    qty: Option<i64>,
    px: Option<i64>,
    commission: Option<i64>,
    taker: bool,
}

fn step(ev: &OrderEventAny, asset_decs: u32, crncy_decs: u32) -> Step {
    match ev {
        OrderEventAny::Denied(e) => Step::Denied(e.reason.to_string()),
        OrderEventAny::Submitted(_) => Step::Submitted,
        OrderEventAny::Accepted(e) => Step::Accepted(e.venue_order_id.to_string()),
        OrderEventAny::Rejected(e) => Step::Rejected {
            reason: e.reason.to_string(),
            due_post_only: e.due_post_only,
        },
        OrderEventAny::Canceled(e) => Step::Canceled(e.venue_order_id.map(|v| v.to_string())),
        OrderEventAny::Filled(e) => Step::Filled(FillStep {
            venue_order_id: e.venue_order_id.to_string(),
            trade_id: e.trade_id.to_string(),
            qty: decimal_raw(&e.last_qty.as_decimal().to_string(), asset_decs),
            px: decimal_raw(
                &e.last_px.as_decimal().to_string(),
                u32::from(PRICE_PRECISION),
            ),
            commission: e
                .commission
                .and_then(|m| decimal_raw(&m.as_decimal().to_string(), crncy_decs)),
            taker: e.liquidity_side == LiquiditySide::Taker,
        }),
        other => Step::Other(format!("{other:?}")),
    }
}

/// Currency code → `[total, locked, free]` decimal strings.
type Balances = BTreeMap<String, [String; 3]>;

fn balances(s: &AccountState) -> Balances {
    s.balances
        .iter()
        .map(|b| {
            (
                b.currency.code.to_string(),
                [b.total, b.locked, b.free].map(|m| m.as_decimal().to_string()),
            )
        })
        .collect()
}

/// One order's events, as seen by the harness.
#[derive(Clone, Debug, Default, PartialEq)]
struct Run {
    steps: Vec<Step>,
    /// The `deriverse tx:` signatures logged for the order.
    signatures: Vec<String>,
    /// The last `AccountState` after the order's terminal event.
    account_after: Option<Balances>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct Place {
    order_id: i64,
    qty: i64,
    price: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct Fill {
    seq_no: i64,
    qty: i64,
    crncy: i64,
    price: i64,
}

/// The order's own transaction logs (spec §1.9): `place` = P, `fills` = the
/// F lines after P, `new_order` iff an N line after P, `fees` = Σ tag 15.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct TxReports {
    signature: String,
    slot: u64,
    place: Option<Place>,
    fills: Vec<Fill>,
    fees: i64,
    new_order: bool,
    truncated: bool,
}

fn tx_reports(signature: &str, slot: u64, logs: &[String], program_id: &str) -> TxReports {
    let mut tx = TxReports {
        signature: signature.to_owned(),
        slot,
        truncated: logs_truncated(logs),
        ..TxReports::default()
    };
    for line in venue_lines(logs, program_id) {
        match decode_program_data_line(line) {
            Some(DeriverseLogEvent::SpotPlaceOrder(p)) if tx.place.is_none() => {
                tx.place = Some(Place {
                    order_id: p.order_id,
                    qty: p.qty,
                    price: p.price,
                });
            }
            Some(DeriverseLogEvent::SpotFillOrder(f)) if tx.place.is_some() => {
                tx.fills.push(Fill {
                    seq_no: f.seq_no,
                    qty: f.qty,
                    crncy: f.crncy,
                    price: f.price,
                })
            }
            Some(DeriverseLogEvent::SpotNewOrder(_)) if tx.place.is_some() => tx.new_order = true,
            Some(DeriverseLogEvent::SpotFees(f)) => tx.fees += f.fees,
            _ => {}
        }
    }
    tx
}

/// Instrument 0's WSOL (asset) and USDC (currency) token ids.
#[derive(Clone, Copy, Debug)]
struct Pair {
    asset: u32,
    crncy: u32,
}

#[derive(Debug, Default)]
struct Verdict {
    failures: Vec<String>,
    facts: BTreeMap<String, Value>,
}

impl Verdict {
    fn check(&mut self, ok: bool, failure: impl FnOnce() -> String) {
        if !ok {
            self.failures.push(failure());
        }
    }

    fn fact(&mut self, key: &str, value: impl Into<Value>) {
        self.facts.insert(key.to_owned(), value.into());
    }

    fn pass(&self) -> bool {
        self.failures.is_empty()
    }
}

// ── Verdicts (pure) ──────────────────────────────────────────────────────────

/// A decimal string (NT's `as_decimal`) as an integer count of `10^-decs`;
/// `None` for finer non-zero digits, a non-decimal string or an `i64`
/// overflow.
fn decimal_raw(s: &str, decs: u32) -> Option<i64> {
    let (neg, s) = s.strip_prefix('-').map_or((false, s), |rest| (true, rest));
    let (int, frac) = s.split_once('.').unwrap_or((s, ""));
    let digits = |d: &str| d.bytes().all(|b| b.is_ascii_digit());
    if int.is_empty() || !digits(int) || !digits(frac) {
        return None;
    }
    let width = usize::try_from(decs).ok()?;
    let (kept, finer) = frac.split_at(frac.len().min(width));
    if finer.bytes().any(|b| b != b'0') {
        return None;
    }
    let v: i128 = format!("{int}{kept:0<width$}").parse().ok()?;
    i64::try_from(if neg { -v } else { v }).ok()
}

fn token(s: &State, t: u32) -> Option<&TokenRaw> {
    s.tokens.get(&t)
}

fn name(s: &State, t: u32) -> String {
    token(s, t).map_or_else(|| format!("token {t}"), |x| x.ticker.clone())
}

fn total(s: &State, t: u32) -> i128 {
    token(s, t).map_or(0, |x| x.total)
}

/// Instrument 0's own bid / ask order counts are 0 / 0.
fn nothing_rests(v: &mut Verdict, s: &State, which: &str) {
    v.check(s.bid_count == 0 && s.ask_count == 0, || {
        format!(
            "{which}: instr-{INSTR} order counts {}/{}, expected 0/0",
            s.bid_count, s.ask_count
        )
    });
}

/// `total_t(post) − total_t(pre) = want`.
fn total_moved(v: &mut Verdict, (pre, post): (&State, &State), t: u32, want: i128) {
    let (a, b) = (total(pre, t), total(post, t));
    v.check(b - a == want, || {
        format!(
            "{} total {a} → {b} (Δ {}), expected Δ {want}",
            name(post, t),
            b - a
        )
    });
}

/// Exactly one `deriverse tx:` signature for the order.
fn one_signature(v: &mut Verdict, run: &Run) {
    v.check(run.signatures.len() == 1, || {
        format!("signatures {:?}, expected exactly one", run.signatures)
    });
}

/// G0: a ClientPrimary account, instr-0 counts 0/0, USDC total ≥
/// `GATE0_MIN_USDC`, SOL ≥ `GATE0_MIN_LAMPORTS`, a two-sided book.
fn verdict_gate0(s: &State, pair: Pair) -> Verdict {
    let mut v = Verdict::default();
    v.check(s.client_primary, || "no ClientPrimary account".to_owned());
    nothing_rests(&mut v, s, "state");
    let min = token(s, pair.crncy).map(|t| GATE0_MIN_USDC * 10i128.pow(t.decimals));
    v.check(min.is_some_and(|m| total(s, pair.crncy) >= m), || {
        format!(
            "{} total {}, expected ≥ {GATE0_MIN_USDC}",
            name(s, pair.crncy),
            total(s, pair.crncy)
        )
    });
    v.check(s.sol_lamports >= GATE0_MIN_LAMPORTS, || {
        format!(
            "SOL {} lamports, expected ≥ {GATE0_MIN_LAMPORTS}",
            s.sol_lamports
        )
    });
    v.check(s.bid_px.is_some() && s.ask_px.is_some(), || {
        format!(
            "instr-{INSTR} book not two-sided: bid {:?} ask {:?}",
            s.bid_px, s.ask_px
        )
    });
    v
}

/// The LIMIT FOK local denial: exactly `[Denied(FOK_DENIED)]`, so no
/// `Submitted`, and no `deriverse tx:` line.
fn verdict_fok(fok: &Run) -> Verdict {
    let mut v = Verdict::default();
    let want = [Step::Denied(FOK_DENIED.to_owned())];
    v.check(fok.steps == want, || {
        format!("FOK events {:?}, expected {want:?}", fok.steps)
    });
    v.check(fok.signatures.is_empty(), || {
        format!("FOK sent {:?}, expected nothing sent", fok.signatures)
    });
    v
}

/// A: the FOK check; the IOC is `[Submitted, Accepted(vid), Canceled(vid)]`
/// or `[Submitted, Canceled(None)]` (fact `no_match_form`) with one
/// signature; post counts 0/0, WSOL and USDC totals unchanged, SOL down ≤
/// `NOMATCH_MAX_LAMPORTS`. Fact `tx_read`: whether this harness read the
/// IOC's transaction (a NoTradeIOC preflight reject has none to read).
fn verdict_ioc_nomatch(
    fok: &Run,
    ioc: &Run,
    tx: Option<&TxReports>,
    pre: &State,
    post: &State,
    pair: Pair,
) -> Verdict {
    let mut v = verdict_fok(fok);
    one_signature(&mut v, ioc);
    v.fact("tx_read", tx.is_some());
    match ioc.steps.as_slice() {
        [Step::Submitted, Step::Accepted(a), Step::Canceled(Some(c))] if a == c => {
            v.fact("no_match_form", "accepted_canceled");
            v.fact("venue_order_id", a.as_str());
        }
        [Step::Submitted, Step::Canceled(None)] => {
            v.fact("no_match_form", "canceled_without_venue_id");
        }
        other => v.failures.push(format!(
            "IOC events {other:?}, expected [Submitted, Accepted(vid), Canceled(vid)] or [Submitted, Canceled(None)]"
        )),
    }
    nothing_rests(&mut v, post, "post-state");
    total_moved(&mut v, (pre, post), pair.asset, 0);
    total_moved(&mut v, (pre, post), pair.crncy, 0);
    let spent = i128::from(pre.sol_lamports) - i128::from(post.sol_lamports);
    v.fact(
        "sol_spent_lamports",
        i64::try_from(spent).unwrap_or(i64::MAX),
    );
    v.check(spent <= NOMATCH_MAX_LAMPORTS, || {
        format!("SOL down {spent} lamports, expected ≤ {NOMATCH_MAX_LAMPORTS}")
    });
    v
}

/// `[Submitted, Accepted(vid), Filled × k ≥ 1, (Canceled(vid))]` →
/// `(vid, fills, canceled)`.
fn fill_shape(steps: &[Step]) -> Option<(&str, Vec<&FillStep>, bool)> {
    let [Step::Submitted, Step::Accepted(vid), rest @ ..] = steps else {
        return None;
    };
    let (fills, canceled) = match rest {
        [head @ .., Step::Canceled(Some(c))] if c == vid => (head, true),
        _ => (rest, false),
    };
    let fills = fills
        .iter()
        .map(|s| match s {
            Step::Filled(f) => Some(f),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    (!fills.is_empty()).then_some((vid.as_str(), fills, canceled))
}

/// The shape, then each fill against its FILL line one-to-one: the venue
/// order id = P's, Taker, `last_qty`/`last_px` = the line's, `trade_id =
/// "{INSTR}-{seq_no}"`, commission = Σ tag-15 `fees` on the last fill and 0
/// on the others; `Canceled` iff Σqty < the order's. `(Σqty, Σcrncy, fees)`
/// of the FILL lines; `None` when the shape or the transaction is missing.
fn fills_match(
    v: &mut Verdict,
    run: &Run,
    tx: Option<&TxReports>,
    order_qty: i64,
) -> Option<(i128, i128, i128)> {
    one_signature(v, run);
    let Some((vid, fills, canceled)) = fill_shape(&run.steps) else {
        v.failures.push(format!(
            "events {:?}, expected [Submitted, Accepted(vid), Filled × k ≥ 1, (Canceled(vid))]",
            run.steps
        ));
        return None;
    };
    let Some(tx) = tx else {
        v.failures.push("no transaction reports".to_owned());
        return None;
    };
    v.check(!tx.truncated && !tx.new_order, || {
        format!(
            "transaction truncated {} / N line {}",
            tx.truncated, tx.new_order
        )
    });
    v.check(
        tx.place
            .as_ref()
            .is_some_and(|p| format!("{INSTR}-{}", p.order_id) == vid),
        || format!("place report {:?}, expected venue order id {vid}", tx.place),
    );
    v.check(fills.len() == tx.fills.len(), || {
        format!("{} OrderFilled, {} FILL lines", fills.len(), tx.fills.len())
    });
    for (i, (f, line)) in fills.iter().zip(&tx.fills).enumerate() {
        let commission = if i + 1 == tx.fills.len() { tx.fees } else { 0 };
        let want = FillStep {
            venue_order_id: vid.to_owned(),
            trade_id: format!("{INSTR}-{}", line.seq_no),
            qty: Some(line.qty),
            px: Some(line.price),
            commission: Some(commission),
            taker: true,
        };
        v.check(**f == want, || format!("fill {i} {f:?}, expected {want:?}"));
    }
    let q: i128 = tx.fills.iter().map(|f| i128::from(f.qty)).sum();
    let c: i128 = tx.fills.iter().map(|f| i128::from(f.crncy)).sum();
    let fees = i128::from(tx.fees);
    v.check(canceled == (q < i128::from(order_qty)), || {
        format!("Σqty {q} of {order_qty}: Canceled {canceled}")
    });
    v.fact("filled_qty_raw", i64::try_from(q).unwrap_or(i64::MAX));
    if c > 0 {
        v.fact("fee_bps", fees as f64 * 10_000.0 / c as f64);
    }
    Some((q, c, fees))
}

/// The post-trade `AccountState` equals the spec §1.8 formula over `post`:
/// `total = R + A + O`, `locked = O`, `free = R + A` per token.
fn account_matches(v: &mut Verdict, after: Option<&Balances>, post: &State) {
    let Some(after) = after else {
        v.failures
            .push("no AccountState after the terminal event".to_owned());
        return;
    };
    for t in post.tokens.values() {
        let want = [t.total, t.o, t.r + t.a];
        let got = after.get(&t.ticker).map(|b| {
            b.each_ref()
                .map(|s| decimal_raw(s, t.decimals).map(i128::from))
        });
        v.check(got == Some(want.map(Some)), || {
            format!(
                "AccountState {} {got:?}, expected (total, locked, free) {want:?}",
                t.ticker
            )
        });
    }
}

/// B: the fills match the transaction; post WSOL total = pre + Σqty, USDC
/// total = pre − Σcrncy − fees, counts 0/0; the post-fill `AccountState`
/// equals the formula over the post-state. Facts: `fee_bps`, `wsol_landed`.
fn verdict_ioc_fill(
    run: &Run,
    tx: Option<&TxReports>,
    pre: &State,
    post: &State,
    pair: Pair,
    order_qty: i64,
) -> Verdict {
    let mut v = Verdict::default();
    nothing_rests(&mut v, post, "post-state");
    account_matches(&mut v, run.account_after.as_ref(), post);
    let Some((q, c, fees)) = fills_match(&mut v, run, tx, order_qty) else {
        return v;
    };
    total_moved(&mut v, (pre, post), pair.asset, q);
    total_moved(&mut v, (pre, post), pair.crncy, -(c + fees));
    let moved = |f: fn(&TokenRaw) -> i128| {
        token(post, pair.asset).map_or(0, f) - token(pre, pair.asset).map_or(0, f)
    };
    let (dr, da0) = (moved(|t| t.r), moved(|t| t.a0));
    let landed = match (dr == q, da0 == q) {
        (true, false) => "R".to_owned(),
        (false, true) => "A0".to_owned(),
        _ => format!("R {dr:+}, A0 {da0:+}"),
    };
    v.fact("wsol_landed", landed);
    v
}

/// C: the fills match the transaction, each at `last_px ≥` P's price (the
/// placed MARKET bound); post WSOL total = pre − Σqty with `A_{WSOL,0} = 0`,
/// USDC total = pre + Σcrncy − fees, counts 0/0.
fn verdict_sell_back(
    run: &Run,
    tx: Option<&TxReports>,
    (pre, post): (&State, &State),
    pair: Pair,
    order_qty: i64,
) -> Verdict {
    let mut v = Verdict::default();
    nothing_rests(&mut v, post, "post-state");
    let a0 = token(post, pair.asset).map_or(0, |t| t.a0);
    v.check(a0 == 0, || {
        format!("post {} A0 {a0}, expected 0", name(post, pair.asset))
    });
    let Some((q, c, fees)) = fills_match(&mut v, run, tx, order_qty) else {
        return v;
    };
    if let (Some((_, fills, _)), Some(p)) =
        (fill_shape(&run.steps), tx.and_then(|t| t.place.as_ref()))
    {
        for f in fills {
            v.check(f.px.is_some_and(|px| px >= p.price), || {
                format!(
                    "fill {} at {:?} below the placed price {}",
                    f.trade_id, f.px, p.price
                )
            });
        }
    }
    total_moved(&mut v, (pre, post), pair.asset, -q);
    total_moved(&mut v, (pre, post), pair.crncy, c - fees);
    v
}

// ── Venue reads ──────────────────────────────────────────────────────────────

struct Venue {
    rpc: DeriverseRpcClient,
    ctx: VenueContext,
    meta: InstrMeta,
}

impl Venue {
    async fn open(cfg: &DeriverseExecClientConfig) -> anyhow::Result<Self> {
        let rpc = cfg.rpc_client()?;
        let path = cfg.keypair_path.as_deref().context("--keypair")?;
        let signer = signer_pubkey(&load_signing_key(path)?);
        let program_id = Pubkey::from_str(&cfg.effective_program_id())?;
        let dir = resolve_directory(&rpc, &program_id, cfg.effective_program_version()).await?;
        let meta = dir
            .instruments
            .get(&INSTR)
            .cloned()
            .with_context(|| format!("instr {INSTR} not in the venue directory"))?;
        Ok(Self {
            rpc,
            ctx: VenueContext::new(dir, signer),
            meta,
        })
    }

    fn pair(&self) -> Pair {
        Pair {
            asset: self.meta.asset_token_id,
            crncy: self.meta.crncy_token_id,
        }
    }

    async fn state(&self) -> anyhow::Result<State> {
        let version = self.ctx.dir.version;
        let (book_slot, bytes) = self
            .rpc
            .get_account_info(
                &self.meta.account.to_string(),
                Some((0, INSTR_SNAPSHOT_LEN as u64)),
            )
            .await?
            .with_context(|| format!("instr {INSTR} account missing"))?;
        let snap = decode_instr_account(&bytes, book_slot, version)?;
        let spot = read_spot_state(&self.rpc, &self.ctx, None, get_atomic_clock_realtime()).await?;
        let mut s = state_of(&self.ctx.dir, spot.as_ref());
        s.book_slot = book_slot;
        (s.bid_px, s.bid_qty) = snap.spot_bids.top().map(|l| (l.px, l.qty)).unzip();
        (s.ask_px, s.ask_qty) = snap.spot_asks.top().map(|l| (l.px, l.qty)).unzip();
        s.sol_lamports = self.rpc.get_balance(&self.ctx.signer.to_string()).await?;
        Ok(s)
    }

    /// A state read at a slot ≥ `slot` (the RPC node may lag the order's);
    /// a failed read retries within the same attempts.
    async fn state_at_least(&self, slot: u64) -> anyhow::Result<State> {
        let mut s = self.state().await;
        for _ in 1..TX_ATTEMPTS {
            match &s {
                Ok(state) if state.slot >= slot => break,
                Ok(_) => {}
                Err(e) => log::warn!("state read failed ({e:#}): retrying"),
            }
            tokio::time::sleep(TX_RETRY).await;
            s = self.state().await;
        }
        s
    }

    /// A failed `get_transaction` retries within `TX_ATTEMPTS`, as an
    /// unknown one does (`src/tx/send.rs` `poll_to_outcome`).
    async fn tx(&self, signature: Option<&String>) -> Option<TxReports> {
        let signature = signature?;
        for _ in 0..TX_ATTEMPTS {
            match self.rpc.get_transaction(signature).await {
                Ok(Some((slot, _, logs))) => {
                    let program_id = self.ctx.dir.program_id.to_string();
                    return Some(tx_reports(signature, slot, &logs, &program_id));
                }
                Ok(None) => {}
                Err(e) => log::warn!("getTransaction {signature} failed ({e:#}): retrying"),
            }
            tokio::time::sleep(TX_RETRY).await;
        }
        log::error!("getTransaction {signature}: unknown after {TX_ATTEMPTS} attempts");
        None
    }
}

// ── Output ───────────────────────────────────────────────────────────────────

struct Out(BufWriter<File>);

impl Out {
    fn open(path: &Path) -> anyhow::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("--out {}", path.display()))?;
        Ok(Self(BufWriter::new(file)))
    }

    fn line(&mut self, record: &str, body: impl Serialize) -> anyhow::Result<()> {
        #[derive(Serialize)]
        struct Line<'a, T> {
            record: &'a str,
            #[serde(flatten)]
            body: T,
        }
        serde_json::to_writer(&mut self.0, &Line { record, body })?;
        self.0.write_all(b"\n")?;
        self.0.flush()?;
        Ok(())
    }

    fn event(&mut self, ev: &ExecutionEvent) -> anyhow::Result<()> {
        match ev {
            ExecutionEvent::Order(e) => self.line("event", BTreeMap::from([("order", e)])),
            ExecutionEvent::Account(s) => self.line("event", BTreeMap::from([("account", s)])),
            other => self.line("event", BTreeMap::from([("other", format!("{other:?}"))])),
        }
    }

    fn verdict(&mut self, v: &Verdict) -> anyhow::Result<bool> {
        let body = json!({"pass": v.pass(), "failures": v.failures, "facts": v.facts});
        println!("verdict: {body}");
        self.line("verdict", body)?;
        Ok(v.pass())
    }
}

// ── The execution client ─────────────────────────────────────────────────────

struct Live {
    client: DeriverseExecutionClient,
    rx: UnboundedReceiver<ExecutionEvent>,
    cache: Rc<RefCell<Cache>>,
    orders: OrderFactory,
    instrument: InstrumentAny,
    trader: TraderId,
    decs: (u32, u32),
}

impl Live {
    async fn connect(
        cfg: &DeriverseExecClientConfig,
        venue: &Venue,
        out: &mut Out,
    ) -> anyhow::Result<Self> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        set_exec_event_sender(tx);
        let now = get_atomic_clock_realtime().get_time_ns();
        let (_, instrument) = instrument_from_meta(&venue.meta, &venue.ctx.dir, now)
            .with_context(|| format!("instr {INSTR} is not a spot instrument"))?;
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache.borrow_mut().add_instrument(instrument.clone())?;
        let trader = TraderId::from("TRADER-001");
        let core = DeriverseExecutionClientFactory::new(AccountId::from("DERIVERSE-001")).core(
            trader,
            CLIENT_ID,
            CacheView::new(cache.clone()),
        );
        let mut client = DeriverseExecutionClient::new(core, cfg.clone())?;
        client.start()?;
        client.connect().await?;
        let clock = Rc::new(RefCell::new(LiveClock::new(None)));
        let orders = OrderFactory::new(
            trader,
            StrategyId::from("S-M1C-LIVE"),
            None,
            None,
            clock,
            false,
            false,
        );
        let mut live = Self {
            client,
            rx,
            cache,
            orders,
            instrument,
            trader,
            decs: (venue.meta.asset_decs, venue.meta.crncy_decs),
        };
        while let Ok(ev) = live.rx.try_recv() {
            out.event(&ev)?;
        }
        Ok(live)
    }

    fn limit_buy(&mut self, qty: f64, px: f64, tif: TimeInForce) -> OrderAny {
        let (qty, px) = (
            self.instrument.make_qty(qty, None),
            self.instrument.make_price(px),
        );
        self.orders.limit(
            self.instrument.id(),
            OrderSide::Buy,
            qty,
            px,
            Some(tif),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
    }

    fn market_sell(&mut self, qty: f64) -> OrderAny {
        let qty = self.instrument.make_qty(qty, Some(true));
        self.orders.market(
            self.instrument.id(),
            OrderSide::Sell,
            qty,
            Some(TimeInForce::Ioc),
            None,
            None,
            None,
            None,
            None,
            None,
        )
    }

    /// The order's quantity in raw `10^-asset_decs` units.
    fn qty_raw(&self, order: &OrderAny) -> anyhow::Result<i64> {
        decimal_raw(&order.quantity().as_decimal().to_string(), self.decs.0)
            .context("order quantity is not an integer count of the asset unit")
    }

    fn submit(&mut self, order: &OrderAny) -> anyhow::Result<ClientOrderId> {
        let client_id = ClientId::from(CLIENT_ID);
        self.cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client_id), false)?;
        self.client.submit_order(SubmitOrder::from_order(
            order,
            self.trader,
            Some(client_id),
            None,
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
        ))?;
        Ok(order.client_order_id())
    }

    /// `cid`'s events until its terminal event (or `wait`), then, with
    /// `settle`, until an `AccountState` follows it (or `SETTLE_WAIT`): only
    /// the `ioc-fill` verdict reads `Run.account_after`. Every event is
    /// written to `out`.
    async fn follow(
        &mut self,
        out: &mut Out,
        cid: ClientOrderId,
        wait: Duration,
        settle: bool,
    ) -> anyhow::Result<Run> {
        let mut run = Run::default();
        let mut terminal = false;
        let deadline = Instant::now() + wait;
        while !terminal {
            match tokio::time::timeout_at(deadline, self.rx.recv()).await {
                Ok(Some(ev)) => self.track(out, &ev, cid, &mut run, &mut terminal)?,
                Ok(None) => anyhow::bail!("execution event channel closed"),
                Err(_) => {
                    log::error!("{cid}: no terminal event within {wait:?}");
                    break;
                }
            }
        }
        // Until an AccountState follows the terminal event: the order
        // task's §1.8 read, else the interval read.
        let settle_until = Instant::now() + SETTLE_WAIT;
        while settle && run.account_after.is_none() && Instant::now() < settle_until {
            if let Ok(Some(ev)) =
                tokio::time::timeout(Duration::from_millis(100), self.rx.recv()).await
            {
                self.track(out, &ev, cid, &mut run, &mut terminal)?;
            }
        }
        while let Ok(ev) = self.rx.try_recv() {
            self.track(out, &ev, cid, &mut run, &mut terminal)?;
        }
        run.signatures = signatures(&cid);
        Ok(run)
    }

    fn track(
        &self,
        out: &mut Out,
        ev: &ExecutionEvent,
        cid: ClientOrderId,
        run: &mut Run,
        terminal: &mut bool,
    ) -> anyhow::Result<()> {
        out.event(ev)?;
        match ev {
            ExecutionEvent::Order(e) if e.client_order_id() == cid => {
                run.steps.push(step(e, self.decs.0, self.decs.1));
                // Best effort: the cache's order follows the events.
                let closed = match self.cache.borrow_mut().update_order(e) {
                    Ok(order) => order.is_closed(),
                    Err(err) => {
                        log::warn!("cache.update_order({cid}): {err}");
                        false
                    }
                };
                *terminal |= closed
                    || matches!(
                        e,
                        OrderEventAny::Denied(_)
                            | OrderEventAny::Rejected(_)
                            | OrderEventAny::Canceled(_)
                    );
            }
            ExecutionEvent::Account(s) if *terminal => run.account_after = Some(balances(s)),
            _ => {}
        }
        Ok(())
    }
}

// ── Command line and the run ─────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cmd {
    Gate0,
    IocNomatch,
    IocFill,
    SellBack,
}

struct Args {
    cmd: Cmd,
    keypair: PathBuf,
    out: PathBuf,
    /// sell-back: `--qty`; the IOC commands: `LIVE_QTY`.
    qty: f64,
}

const SUBCOMMANDS: &[&str] = &["gate0", "ioc-nomatch", "ioc-fill", "sell-back"];

fn parse_args(cli: &CliArgs) -> anyhow::Result<Args> {
    let cmd = match cli.subcommand() {
        "gate0" => Cmd::Gate0,
        "ioc-nomatch" => Cmd::IocNomatch,
        "ioc-fill" => Cmd::IocFill,
        "sell-back" => Cmd::SellBack,
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
    let keypair = cli.value("--keypair").context("--keypair <path>")?.into();
    let out = cli.value("--out").context("--out <file.jsonl>")?.into();
    let qty = match (cmd, cli.f64("--qty")) {
        (Cmd::SellBack, Some(q)) => {
            anyhow::ensure!(
                (LIVE_QTY..=SELL_BACK_MAX_QTY).contains(&q),
                "--qty {q}: sell-back takes {LIVE_QTY} ≤ q ≤ {SELL_BACK_MAX_QTY}"
            );
            q
        }
        (Cmd::SellBack, None) => anyhow::bail!("sell-back needs --qty <q>"),
        (_, Some(_)) => anyhow::bail!("--qty is accepted by sell-back only"),
        (_, None) => LIVE_QTY,
    };
    Ok(Args {
        cmd,
        keypair,
        out,
        qty,
    })
}

async fn run() -> anyhow::Result<bool> {
    let cli = CliArgs::parse(
        &std::env::args().collect::<Vec<_>>(),
        SUBCOMMANDS,
        &[
            ("--keypair", Takes::Text),
            ("--out", Takes::Text),
            ("--qty", Takes::Number),
        ],
        &[],
    )?;
    let args = parse_args(&cli)?;
    let cfg = DeriverseExecClientConfig {
        keypair_path: Some(args.keypair.clone()),
        ..Default::default()
    }
    .with_endpoint(&cli.endpoint());
    let endpoints = cfg.endpoints()?;
    eprintln!("endpoints: {endpoints}");
    let venue = Venue::open(&cfg).await?;
    let pair = venue.pair();
    let mut out = Out::open(&args.out)?;
    out.line(
        "run",
        json!({
            "cmd": format!("{:?}", args.cmd),
            "signer": venue.ctx.signer.to_string(),
            "endpoints": endpoints,
            "ts_ns": get_atomic_clock_realtime().get_time_ns().as_u64(),
        }),
    )?;
    let pre = venue.state().await?;
    out.line("pre_state", &pre)?;
    if args.cmd == Cmd::Gate0 {
        return out.verdict(&verdict_gate0(&pre, pair));
    }

    anyhow::ensure!(
        pre.bid_count == 0 && pre.ask_count == 0,
        "guard: pre-state instr-{INSTR} order counts {}/{}, expected 0/0",
        pre.bid_count,
        pre.ask_count
    );
    let (Some(bid), Some(ask)) = (pre.bid_px, pre.ask_px) else {
        anyhow::bail!("guard: instr {INSTR} book is not two-sided");
    };
    let px = |raw: i64| raw as f64 / DF as f64;
    let qty = args.qty;
    let reference = match args.cmd {
        Cmd::IocNomatch => px(bid) * NOMATCH_PX_FACTOR,
        Cmd::IocFill => px(ask) * FILL_PX_FACTOR,
        Cmd::SellBack => px(bid),
        Cmd::Gate0 => unreachable!("gate0 returned above"),
    };
    anyhow::ensure!(
        qty * reference <= MAX_NOTIONAL_USD,
        "guard: {qty} × {reference} > ${MAX_NOTIONAL_USD}"
    );

    let mut live = Live::connect(&cfg, &venue, &mut out).await?;
    let fok = if args.cmd == Cmd::IocNomatch {
        let order = live.limit_buy(qty, reference, TimeInForce::Fok);
        let cid = live.submit(&order)?;
        let fok = live.follow(&mut out, cid, FOK_WAIT, false).await?;
        let check = verdict_fok(&fok);
        if !check.pass() {
            log::error!("the FOK check failed: no IOC is sent");
            live.client.stop()?;
            return out.verdict(&check);
        }
        Some(fok)
    } else {
        None
    };
    let order = match args.cmd {
        Cmd::SellBack => live.market_sell(qty),
        _ => live.limit_buy(qty, reference, TimeInForce::Ioc),
    };
    let order_qty = live.qty_raw(&order)?;
    let cid = live.submit(&order)?;
    let run = live
        .follow(&mut out, cid, TERMINAL_WAIT, args.cmd == Cmd::IocFill)
        .await?;
    live.client.stop()?;

    let tx = venue.tx(run.signatures.first()).await;
    if let Some(tx) = &tx {
        out.line("tx", tx)?;
    }
    let post = venue
        .state_at_least(tx.as_ref().map_or(0, |t| t.slot))
        .await?;
    out.line("post_state", &post)?;
    if let Some(t) = tx.as_ref().filter(|t| post.slot < t.slot) {
        log::warn!(
            "post-state slot {} < tx slot {}: the post-state predates the order's transaction",
            post.slot,
            t.slot
        );
    }
    let verdict = match (args.cmd, fok) {
        (Cmd::IocNomatch, Some(fok)) => {
            verdict_ioc_nomatch(&fok, &run, tx.as_ref(), &pre, &post, pair)
        }
        (Cmd::IocFill, _) => verdict_ioc_fill(&run, tx.as_ref(), &pre, &post, pair, order_qty),
        (Cmd::SellBack, _) => verdict_sell_back(&run, tx.as_ref(), (&pre, &post), pair, order_qty),
        _ => unreachable!("one order command per run"),
    };
    out.verdict(&verdict)
}

// current_thread is load-bearing: the exec event sender is thread-local
// (bin/probe.rs), and the client's tasks run on this runtime.
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    init_logging();
    match run().await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            log::error!("drv-exec-live: {e:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WSOL: u32 = 2;
    const USDC: u32 = 1;
    const PAIR: Pair = Pair {
        asset: WSOL,
        crncy: USDC,
    };
    const VID: &str = "0-700";
    const SOL: u64 = 50_000_000;
    const QTY: i64 = 20_000_000;

    /// `(R, A0)`; no test token has an in-orders `O`.
    fn tok(ticker: &str, decimals: u32, (r, a0): (i128, i128)) -> TokenRaw {
        TokenRaw {
            ticker: ticker.to_owned(),
            decimals,
            r,
            a0,
            a: a0,
            o: 0,
            total: r + a0,
        }
    }

    /// `(R, A0)` of WSOL and USDC; nothing rests on instrument 0.
    fn state(wsol: (i128, i128), usdc: (i128, i128), sol_lamports: u64) -> State {
        State {
            slot: 100,
            book_slot: 100,
            client_primary: true,
            bid_px: Some(76_000_000_000),
            bid_qty: Some(1_000_000_000),
            ask_px: Some(77_000_000_000),
            ask_qty: Some(1_000_000_000),
            bid_count: 0,
            ask_count: 0,
            tokens: BTreeMap::from([(USDC, tok("USDC", 6, usdc)), (WSOL, tok("WSOL", 9, wsol))]),
            sol_lamports,
        }
    }

    /// `raw · 10^-decs` as NT prints it at `precision ≥ decs` digits.
    fn decimal(raw: i128, decs: u32, precision: u32) -> String {
        let unit = 10i128.pow(decs);
        let frac = format!("{:0w$}", raw % unit, w = decs as usize);
        format!("{}.{frac:0<p$}", raw / unit, p = precision as usize)
    }

    /// The `AccountState` the §1.8 formula gives over `s` (USDC at NT's 8).
    fn account_of(s: &State) -> Balances {
        s.tokens
            .values()
            .map(|t| {
                let p = if t.ticker == "USDC" { 8 } else { t.decimals };
                let d = |raw| decimal(raw, t.decimals, p);
                (t.ticker.clone(), [d(t.total), d(t.o), d(t.r + t.a)])
            })
            .collect()
    }

    fn rejected(reason: &str) -> Step {
        Step::Rejected {
            reason: reason.to_owned(),
            due_post_only: false,
        }
    }

    fn fill(seq_no: i64, qty: i64, px: i64, commission: i64) -> Step {
        Step::Filled(FillStep {
            venue_order_id: VID.to_owned(),
            trade_id: format!("0-{seq_no}"),
            qty: Some(qty),
            px: Some(px),
            commission: Some(commission),
            taker: true,
        })
    }

    fn run(steps: Vec<Step>, signatures: usize, account_after: Option<Balances>) -> Run {
        Run {
            steps,
            signatures: (0..signatures).map(|i| format!("sig{i}")).collect(),
            account_after,
        }
    }

    /// `(seq_no, qty, crncy, price)` per FILL line.
    fn tx(fills: &[(i64, i64, i64, i64)], fees: i64) -> TxReports {
        TxReports {
            signature: "sig0".to_owned(),
            slot: 101,
            place: Some(Place {
                order_id: 700,
                qty: QTY,
                price: 77_770_000_000,
            }),
            fills: fills
                .iter()
                .map(|&(seq_no, qty, crncy, price)| Fill {
                    seq_no,
                    qty,
                    crncy,
                    price,
                })
                .collect(),
            fees,
            new_order: false,
            truncated: false,
        }
    }

    fn fok_ok() -> Run {
        run(vec![Step::Denied(FOK_DENIED.to_owned())], 0, None)
    }

    /// A passing `ioc-nomatch`: (IOC run, pre, post).
    fn nomatch_case() -> (Run, State, State) {
        let pre = state((0, 0), (5_000_000, 0), SOL);
        let post = state((0, 0), (5_000_000, 0), SOL - 5_400);
        let ioc = run(
            vec![
                Step::Submitted,
                Step::Accepted(VID.to_owned()),
                Step::Canceled(Some(VID.to_owned())),
            ],
            1,
            None,
        );
        (ioc, pre, post)
    }

    /// A passing `ioc-fill`: one fill of 0.02 WSOL at 77.0, 5 bps fee.
    fn fill_case() -> (Run, TxReports, State, State) {
        let pre = state((0, 0), (5_000_000, 0), SOL);
        let post = state((0, QTY.into()), (5_000_000 - 1_540_000 - 770, 0), SOL);
        let r = run(
            vec![
                Step::Submitted,
                Step::Accepted(VID.to_owned()),
                fill(41, QTY, 77_000_000_000, 770),
            ],
            1,
            Some(account_of(&post)),
        );
        (
            r,
            tx(&[(41, QTY, 1_540_000, 77_000_000_000)], 770),
            pre,
            post,
        )
    }

    /// The sell-back's placed price (P's).
    const BOUND: i64 = 75_620_000_000;

    /// A sell-back transaction: P placed at `BOUND`, fees 765.
    fn sell_tx(fills: &[(i64, i64, i64, i64)]) -> TxReports {
        let mut t = tx(fills, 765);
        if let Some(p) = &mut t.place {
            p.price = BOUND;
        }
        t
    }

    /// A passing `sell-back` of 0.02 WSOL at 76.5 into a 75.62 bound.
    fn sell_case() -> (Run, TxReports, State, State) {
        let pre = state((0, QTY.into()), (3_459_230, 0), SOL);
        let post = state((0, 0), (3_459_230 + 1_530_000 - 765, 0), SOL);
        let r = run(
            vec![
                Step::Submitted,
                Step::Accepted(VID.to_owned()),
                fill(42, QTY, 76_500_000_000, 765),
            ],
            1,
            Some(account_of(&post)),
        );
        (
            r,
            sell_tx(&[(42, QTY, 1_530_000, 76_500_000_000)]),
            pre,
            post,
        )
    }

    fn sell(r: &Run, tx: &TxReports, pre: &State, post: &State) -> Verdict {
        verdict_sell_back(r, Some(tx), (pre, post), PAIR, QTY)
    }

    #[test]
    fn verdict_ioc_nomatch_accepts_both_no_match_shapes() {
        let (accepted, pre, post) = nomatch_case();
        let landed = tx(&[], 0);
        let v = verdict_ioc_nomatch(&fok_ok(), &accepted, Some(&landed), &pre, &post, PAIR);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["no_match_form"], "accepted_canceled");
        assert_eq!(v.facts["sol_spent_lamports"], 5_400);

        let bare = run(vec![Step::Submitted, Step::Canceled(None)], 1, None);
        let v = verdict_ioc_nomatch(&fok_ok(), &bare, Some(&landed), &pre, &post, PAIR);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["no_match_form"], "canceled_without_venue_id");

        // A no-trade IOC rejected at preflight has the bare shape and no
        // transaction: it passes and records that nothing landed.
        let v = verdict_ioc_nomatch(&fok_ok(), &bare, None, &pre, &post, PAIR);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["tx_read"], false);
        assert_eq!(v.facts["no_match_form"], "canceled_without_venue_id");

        let mut fok_sent = fok_ok();
        fok_sent.signatures.push("fok".to_owned());
        let mut fok_accepted = fok_ok();
        fok_accepted.steps = vec![Step::Submitted, Step::Accepted(VID.to_owned())];
        // The rejected family, and a denial after `Submitted`.
        let mut fok_rejected = fok_ok();
        fok_rejected.steps = vec![Step::Submitted, rejected(FOK_DENIED)];
        let mut fok_submitted = fok_ok();
        fok_submitted.steps.insert(0, Step::Submitted);
        let mut fok_other_reason = fok_ok();
        fok_other_reason.steps = vec![Step::Denied("UNSUPPORTED_ORDER_TYPE: LIMIT".to_owned())];
        for fok in [
            &fok_sent,
            &fok_accepted,
            &fok_rejected,
            &fok_submitted,
            &fok_other_reason,
        ] {
            assert!(!verdict_fok(fok).pass(), "{fok:?}");
            assert!(!verdict_ioc_nomatch(fok, &accepted, Some(&landed), &pre, &post, PAIR).pass());
        }
        assert!(verdict_fok(&fok_ok()).pass());

        let filled = run(
            vec![
                Step::Submitted,
                Step::Accepted(VID.to_owned()),
                fill(41, QTY, 76_000_000_000, 0),
                Step::Canceled(Some(VID.to_owned())),
            ],
            1,
            None,
        );
        let other_vid = run(
            vec![
                Step::Submitted,
                Step::Accepted(VID.to_owned()),
                Step::Canceled(Some("0-701".to_owned())),
            ],
            1,
            None,
        );
        let two_sigs = run(accepted.steps.clone(), 2, None);
        let no_sig = run(bare.steps.clone(), 0, None);
        for ioc in [&filled, &other_vid, &two_sigs, &no_sig] {
            let v = verdict_ioc_nomatch(&fok_ok(), ioc, Some(&landed), &pre, &post, PAIR);
            assert!(!v.pass(), "{ioc:?}");
        }

        let mut usdc_moved = post.clone();
        usdc_moved
            .tokens
            .insert(USDC, tok("USDC", 6, (4_999_999, 0)));
        let mut wsol_moved = post.clone();
        wsol_moved.tokens.insert(WSOL, tok("WSOL", 9, (1, 0)));
        let mut sol_spent = post.clone();
        sol_spent.sol_lamports = SOL - 10_001;
        for post in [&usdc_moved, &wsol_moved, &sol_spent] {
            let v = verdict_ioc_nomatch(&fok_ok(), &accepted, Some(&landed), &pre, post, PAIR);
            assert!(!v.pass(), "{post:?}");
        }
    }

    #[test]
    fn verdict_ioc_fill_requires_exact_balance_deltas() {
        let (r, t, pre, post) = fill_case();
        let v = verdict_ioc_fill(&r, Some(&t), &pre, &post, PAIR, QTY);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["wsol_landed"], "A0");
        assert_eq!(v.facts["fee_bps"], 5.0);

        // Two fills short of the order: commission on the last, then Canceled.
        let post2 = state((0, 15_000_000), (5_000_000 - 1_155_000 - 578, 0), SOL);
        let two = run(
            vec![
                Step::Submitted,
                Step::Accepted(VID.to_owned()),
                fill(41, 10_000_000, 77_000_000_000, 0),
                fill(43, 5_000_000, 77_000_000_000, 578),
                Step::Canceled(Some(VID.to_owned())),
            ],
            1,
            Some(account_of(&post2)),
        );
        let t2 = tx(
            &[
                (41, 10_000_000, 770_000, 77_000_000_000),
                (43, 5_000_000, 385_000, 77_000_000_000),
            ],
            578,
        );
        let v = verdict_ioc_fill(&two, Some(&t2), &pre, &post2, PAIR, QTY);
        assert!(v.pass(), "{:?}", v.failures);

        let mut no_cancel = two.clone();
        no_cancel.steps.pop();
        let mut commission_first = two.clone();
        commission_first.steps[2] = fill(41, 10_000_000, 77_000_000_000, 578);
        commission_first.steps[3] = fill(43, 5_000_000, 77_000_000_000, 0);
        let mut seq_swapped = two.clone();
        seq_swapped.steps[2] = fill(43, 10_000_000, 77_000_000_000, 0);
        for bad in [&no_cancel, &commission_first, &seq_swapped] {
            assert!(
                !verdict_ioc_fill(bad, Some(&t2), &pre, &post2, PAIR, QTY).pass(),
                "{bad:?}"
            );
        }

        let mut px_off = r.clone();
        px_off.steps[2] = fill(41, QTY, 77_000_000_001, 770);
        let mut maker = r.clone();
        if let Step::Filled(f) = &mut maker.steps[2] {
            f.taker = false;
        }
        let mut full_but_canceled = r.clone();
        full_but_canceled
            .steps
            .push(Step::Canceled(Some(VID.to_owned())));
        let mut stale_account = r.clone();
        stale_account.account_after = Some(account_of(&pre));
        let mut no_account = r.clone();
        no_account.account_after = None;
        for bad in [
            &px_off,
            &maker,
            &full_but_canceled,
            &stale_account,
            &no_account,
        ] {
            assert!(
                !verdict_ioc_fill(bad, Some(&t), &pre, &post, PAIR, QTY).pass(),
                "{bad:?}"
            );
        }
        assert!(!verdict_ioc_fill(&r, None, &pre, &post, PAIR, QTY).pass());

        let mut usdc_off = post.clone();
        usdc_off
            .tokens
            .insert(USDC, tok("USDC", 6, (5_000_000 - 1_540_000 - 771, 0)));
        let mut wsol_off = post.clone();
        wsol_off
            .tokens
            .insert(WSOL, tok("WSOL", 9, (0, i128::from(QTY) - 1)));
        for bad in [&usdc_off, &wsol_off] {
            let mut r = r.clone();
            r.account_after = Some(account_of(bad));
            assert!(
                !verdict_ioc_fill(&r, Some(&t), &pre, bad, PAIR, QTY).pass(),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn verdict_sell_back_requires_bought_wsol_spent() {
        let (r, t, pre, post) = sell_case();
        let v = sell(&r, &t, &pre, &post);
        assert!(v.pass(), "{:?}", v.failures);

        // The WSOL moved into R (total unchanged) or stayed in A_{WSOL,0}.
        let mut moved = post.clone();
        moved.tokens.insert(WSOL, tok("WSOL", 9, (QTY.into(), 0)));
        let mut kept = post.clone();
        kept.tokens.insert(WSOL, tok("WSOL", 9, (0, QTY.into())));
        for bad in [&moved, &kept] {
            let mut r = r.clone();
            r.account_after = Some(account_of(bad));
            assert!(!sell(&r, &t, &pre, bad).pass(), "{bad:?}");
        }

        let below = BOUND - 1;
        let mut r_low = r.clone();
        r_low.steps[2] = fill(42, QTY, below, 765);
        let t_low = sell_tx(&[(42, QTY, 1_530_000, below)]);
        assert!(!sell(&r_low, &t_low, &pre, &post).pass());

        // A fill below P's placed price fails, whatever the pre-state bid.
        let mut placed_above = t.clone();
        if let Some(p) = &mut placed_above.place {
            p.price = 76_500_000_001;
        }
        assert!(!sell(&r, &placed_above, &pre, &post).pass());

        let mut maker = r.clone();
        if let Step::Filled(f) = &mut maker.steps[2] {
            f.taker = false;
        }
        let rejected_132 = run(
            vec![
                Step::Submitted,
                rejected("custom program error: 0x84 (132)"),
            ],
            1,
            None,
        );
        for bad in [&maker, &rejected_132] {
            assert!(!sell(bad, &t, &pre, &post).pass(), "{bad:?}");
        }
    }

    #[test]
    fn verdict_rejects_any_resting_count() {
        let g0 = state((0, 0), (5_000_000, 0), GATE0_MIN_LAMPORTS);
        assert!(verdict_gate0(&g0, PAIR).pass());
        let (ioc, npre, npost) = nomatch_case();
        let (fr, ft, fpre, fpost) = fill_case();
        let (sr, st, spre, spost) = sell_case();
        for counts in [(1, 0), (0, 1)] {
            let resting = |s: &State| State {
                bid_count: counts.0,
                ask_count: counts.1,
                ..s.clone()
            };
            assert!(!verdict_gate0(&resting(&g0), PAIR).pass(), "{counts:?}");
            let v = verdict_ioc_nomatch(
                &fok_ok(),
                &ioc,
                Some(&tx(&[], 0)),
                &npre,
                &resting(&npost),
                PAIR,
            );
            assert!(!v.pass(), "{counts:?}");
            let v = verdict_ioc_fill(&fr, Some(&ft), &fpre, &resting(&fpost), PAIR, QTY);
            assert!(!v.pass(), "{counts:?}");
            assert!(
                !sell(&sr, &st, &spre, &resting(&spost)).pass(),
                "{counts:?}"
            );
        }

        // gate0's other rows.
        let mut no_primary = g0.clone();
        no_primary.client_primary = false;
        let thin_usdc = state((0, 0), (4_999_999, 0), GATE0_MIN_LAMPORTS);
        let thin_sol = state((0, 0), (5_000_000, 0), GATE0_MIN_LAMPORTS - 1);
        let mut one_sided = g0.clone();
        one_sided.ask_px = None;
        for bad in [&no_primary, &thin_usdc, &thin_sol, &one_sided] {
            assert!(!verdict_gate0(bad, PAIR).pass(), "{bad:?}");
        }
    }

    #[test]
    fn nt_decimal_strings_convert_to_exact_raw() {
        assert_eq!(decimal_raw("77.103600002", 9), Some(77_103_600_002));
        assert_eq!(decimal_raw("0.000246", 6), Some(246));
        assert_eq!(decimal_raw("0.00024600", 6), Some(246));
        assert_eq!(decimal_raw("5", 6), Some(5_000_000));
        assert_eq!(decimal_raw("0.02", 9), Some(QTY));
        assert_eq!(decimal_raw("-1.5", 1), Some(-15));
        assert_eq!(decimal_raw("0.0002461", 6), None);
        assert_eq!(decimal_raw("1e3", 0), None);
        assert_eq!(decimal_raw("99999999999", 9), None);
    }
}
