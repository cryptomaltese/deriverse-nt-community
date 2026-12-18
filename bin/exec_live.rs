//! Attended live harness for the spot execution client: mainnet instrument 0
//! (WSOL-USDC), at most one live order per run.
//!
//!   drv-exec-live <gate0|ioc-nomatch|ioc-fill|sell-back|rest-cancel|rest-touch>
//!                 --keypair <path> --out <file.jsonl>
//!                 [--qty <q>] [--below-bps <b>] [--wait-secs <s>]
//!                 [--rpc-url <url>] [--ws-url <url>] [--api-key-file <path>]
//!
//! `MIN(p)` is the venue's minimum quantity of an order sent at price p,
//! taken at the price the venue places it at, a BUY's floored to the price
//! step and a SELL's raised to it (`instr0_min_qty_on_step_raw`: 0.05 at 50
//! USDC or less, 0.02 above), the quantity of every order but `sell-back`'s.
//!
//! | Command | Order |
//! |---|---|
//! | `gate0` | none: the venue state record |
//! | `ioc-nomatch` | LIMIT FOK BUY `MIN(p)` (denied locally, nothing sent), then LIMIT IOC BUY `MIN(p)`, at p = best bid × 0.95 |
//! | `ioc-fill` | LIMIT IOC BUY `MIN(p)` at p = best ask × 1.01 |
//! | `sell-back` | MARKET SELL `--qty q`, `0.02 ≤ q ≤ 0.08` and `q ≥ MIN(p)` at p = its bound `P_mkt` over the pre-state's best bid and ask (`--qty` only here) |
//! | `rest-cancel` | LIMIT GTC post-only BUY `MIN(p)` at p, `--below-bps b` under the best bid (default 500, `200 ≤ b ≤ 800`), on the venue's price step; then its cancel. No fill is intended, and a fill fails the run |
//! | `rest-touch` | LIMIT GTC post-only BUY `MIN(p)` at p = the best bid, on the price step; a maker fill is waited for `--wait-secs s` (default 120), then what is left is cancelled. Uses funds; a fill under the venue's minimum cannot be sold with `sell-back` |
//!
//! The two resting rungs. `rest-cancel`: the order
//! is accepted and rests (the client's order status reports and a direct
//! read of the venue: 1 bid, 0 asks); the client is stopped and a new one
//! connected, as a restarted process: its reports state the same venue
//! order id; the new client cancels it, and the cancel comes back as the
//! order's `CANCELED` status report, the new client holding no order of the
//! node's for it (spec §1.9 Table); the venue then holds 0 bids, 0 asks.
//! The bid rests 2 % to 8 % under the best bid: far enough that no fill is
//! expected, and one that happens fails the run; near enough to stay inside
//! the venue's price band. A bid the band refuses all the same (the venue's
//! error 131) is rejected at preflight: nothing lands, and the run fails
//! with nothing resting.
//! `rest-touch`: each `OrderFilled` must be a maker fill at the order's
//! price; what is left is cancelled; no fill inside the wait is no failure.
//! A fill counts as the client stated it: by an `OrderFilled`, or by a
//! status report of the order, which the client sends for a fill whose
//! transaction it could not read (fact `fill_form`). When the cancel is
//! refused because the order rests no more, or the wallet shows more than
//! the client has stated, the rung keeps watching for two order-state
//! intervals and 5 s (spec §1.9 Bound) before its verdict; a wallet that
//! moved by more than the client stated by then is `a fill the client did
//! not report`. The asset bought stays in the wallet: fact `sell_back` gives
//! the `sell-back` command that sells it when that command's guard takes it,
//! not under `MIN(P_mkt)` over the post-state's best bid and ask; a fill
//! under it is sold by no command of this harness.
//! Both write a `plan` line (price, quantity, the quote the order locks)
//! before the order, and one more state line: `rest-cancel` the venue while
//! the order rests (`resting_state`), `rest-touch` the venue before that
//! last watch (`probe_state`). After the order is sent, a run that fails
//! reads what the wallet still has resting, sends one mass cancel through a
//! new client if anything does, and says in its verdict what still rests
//! and the
//! `drv-spot-order cancel` command that removes each order.
//!
//! A run appends JSON lines to `--out`: `run` (the command, the signer and
//! the endpoints: host and key use), `pre_state`, one `event` per
//! execution event (a client that is stopped has its channel read to the
//! end first), `tx` (the order's own transaction reports, read by
//! `get_transaction` on the signature the client logged), `post_state` and
//! `verdict`; it exits 0 iff the verdict passes. A state line holds the
//! instrument-0 TOB and bid/ask order counts, per token the raw spec §1.8
//! `R`, `A0` (= `A_{t,0}`), `A`, `O` and `total`, and the signer's SOL
//! lamports.
//!
//! Guards before the order: pre-state counts 0/0, a two-sided book,
//! `sell-back --qty` not under `MIN(P_mkt)`, `P_mkt` over the pre-state's
//! book (the client works `P_mkt` out again over a fresh read when it sends;
//! a quantity under `MIN` at that bound, which fell to 50 USDC or less
//! between the two reads, is refused by the venue, error 130, nothing
//! filled),
//! `qty × reference price ≤ MAX_NOTIONAL_USD` (reference: the limit price, or
//! the best bid for the MARKET SELL); for a resting rung also a price under
//! the best ask and a free quote balance that covers the order. `ioc-nomatch` sends its IOC only after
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
use nautilus_common::live::runner::replace_exec_event_sender;
use nautilus_common::live::LiveClock;
use nautilus_common::messages::execution::{
    CancelAllOrders, CancelOrder, GenerateOrderStatusReports, SubmitOrder,
};
use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_core::UUID4;
use nautilus_model::enums::{LiquiditySide, OrderSide, TimeInForce};
use nautilus_model::events::{AccountState, OrderEventAny};
use nautilus_model::identifiers::{
    AccountId, ClientId, ClientOrderId, StrategyId, TraderId, VenueOrderId,
};
use nautilus_model::instruments::{Instrument, InstrumentAny};
use nautilus_model::orders::{Order, OrderAny};
use nautilus_model::reports::OrderStatusReport;
use nautilus_model::types::{Price, Quantity};

use deriverse_nt::common::consts::{DF, INSTR_SNAPSHOT_LEN, PRICE_PRECISION};
use deriverse_nt::common::resting::{
    bid_below_raw, instr0_min_qty_on_step_raw, instr0_min_qty_raw, REST_BELOW_BPS,
    REST_BELOW_BPS_MAX, REST_BELOW_BPS_MIN, TOUCH_WAIT_SECS, TOUCH_WAIT_SECS_MAX,
};
use deriverse_nt::config::{CliArgs, DeriverseExecClientConfig, Takes};
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::decode::client::client_spot_token_balance;
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::decode::logs::{
    decode_program_data_line, logs_truncated, venue_lines, DeriverseLogEvent,
};
use deriverse_nt::decode::spot::{order_count, RestingOrder};
use deriverse_nt::execution::{
    market_price_raw, read_order_state, read_spot_state, DeriverseExecutionClient, SpotState,
    ACCOUNT_STATE_INTERVAL_SECS, DERIVERSE_NOT_RESTING, HISTORY_SCAN_MAX,
};
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use deriverse_nt::rpc::{DeriverseRpcClient, SolanaRpc};
use deriverse_nt::tx::accounts::{resolve_directory, InstrMeta, VenueContext, VenueDirectory};
use deriverse_nt::tx::build::{price_to_raw, qty_to_raw};
use deriverse_nt::tx::keys::{load_signing_key, signer_pubkey};

const INSTR: u32 = 0;
/// The least `sell-back --qty` takes: instrument 0's least minimum
/// quantity, its minimum above 50 USDC (spec §1.4, `instr0_min_qty_raw`).
const QTY_MIN: f64 = 0.02;
/// WSOL's decimals, those of `instr0_min_qty_raw`'s quantity.
const WSOL_DECS: u32 = 9;
/// The most `sell-back --qty` takes: the 0.06 one `drv-node rest-touch
/// --qty` run buys at most, and a remainder under the venue's minimum.
const SELL_BACK_MAX_QTY: f64 = 0.08;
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
const STRATEGY: &str = "S-M1C-LIVE";
/// After a resting order's `OrderAccepted`, and after its first fill: the
/// events of the same transaction follow at once; any other is waited for
/// this long.
const REST_SETTLE: Duration = Duration::from_secs(3);
/// Beyond two order-state intervals, what a fill found by the client's own
/// read is waited for: the scan's reads (spec §1.9 Bound).
const FILL_BOUND_MARGIN: Duration = Duration::from_secs(5);
/// `getTransaction` reads in search of a maker fill's own transaction.
const FILL_LOOKUP_READS: usize = 30;
/// Reads of what still rests after a failed run's mass cancel, `TX_RETRY`
/// apart.
const CLEANUP_READS: u32 = 40;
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

/// The signatures the client logged for `cid`'s submit.
fn signatures(cid: &ClientOrderId) -> Vec<String> {
    signatures_of(&format!("client_order_id={cid}"))
}

/// The signatures the client logged for the cancel of venue order `vid`.
fn cancel_signatures(vid: &str) -> Vec<String> {
    signatures_of(&format!("cancel of {vid}"))
}

/// The signatures of the client's `deriverse tx: <what> signature=…` lines.
fn signatures_of(what: &str) -> Vec<String> {
    let head = format!("{TX_LINE_PREFIX}{what} signature=");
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
    Rejected {
        reason: String,
        due_post_only: bool,
    },
    Canceled(Option<String>),
    Filled(FillStep),
    /// `OrderUpdated`: the price the order rests at, raw.
    Updated(Option<i64>),
    CancelRejected(String),
    CancelDenied(String),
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
        OrderEventAny::Updated(e) => Step::Updated(
            e.price
                .and_then(|p| decimal_raw(&p.as_decimal().to_string(), u32::from(PRICE_PRECISION))),
        ),
        OrderEventAny::CancelRejected(e) => Step::CancelRejected(e.reason.to_string()),
        OrderEventAny::CancelDenied(e) => Step::CancelDenied(e.reason.to_string()),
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

// ── Resting rungs: records ───────────────────────────────────────────────────

/// The order of a resting rung.
#[derive(Clone, Debug, PartialEq, Serialize)]
struct RestPlan {
    price_raw: i64,
    qty_raw: i64,
    /// The quote the order locks, raw: `⌈qty × price⌉`.
    cost_raw: i128,
}

/// An order status report, at the venue's raw scales.
#[derive(Clone, Debug, PartialEq, Serialize)]
struct ReportShown {
    venue_order_id: String,
    client_order_id: Option<String>,
    status: String,
    qty: Option<i64>,
    filled: Option<i64>,
    price: Option<i64>,
}

fn report_shown(r: &OrderStatusReport, asset_decs: u32) -> ReportShown {
    let raw = |q: Quantity| decimal_raw(&q.as_decimal().to_string(), asset_decs);
    ReportShown {
        venue_order_id: r.venue_order_id.to_string(),
        client_order_id: r.client_order_id.map(|c| c.to_string()),
        status: r.order_status.to_string(),
        qty: raw(r.quantity),
        filled: raw(r.filled_qty),
        price: r
            .price
            .and_then(|p| decimal_raw(&p.as_decimal().to_string(), u32::from(PRICE_PRECISION))),
    }
}

/// What came back of a cancel sent by a client that holds no order of the
/// node's for the entry (spec §1.9 Table).
#[derive(Clone, Debug, Default, PartialEq)]
struct CancelSeen {
    reports: Vec<ReportShown>,
    /// The order events under the cancel's client order id.
    steps: Vec<Step>,
    /// The `deriverse tx: cancel of …` signatures.
    signatures: Vec<String>,
}

/// What `rest-cancel` saw.
#[derive(Clone, Debug, Default, PartialEq)]
struct RestCancelRun {
    /// The order's events, to `REST_SETTLE` after its `OrderAccepted`.
    order: Run,
    /// The client's order status reports while the order rests.
    reports: Vec<ReportShown>,
    /// The venue, read directly, while the order rests.
    resting: Option<State>,
    /// A new client's order status reports after its `connect`.
    restarted_reports: Vec<ReportShown>,
    /// The new client's cancel of the order.
    cancel: CancelSeen,
    /// The wall clock at each step.
    times_ns: BTreeMap<&'static str, u64>,
}

/// What `rest-touch` saw.
#[derive(Clone, Debug, Default, PartialEq)]
struct RestTouchRun {
    /// Every event of the order, to the end of the run.
    order: Run,
    waited_secs: u64,
    /// Every order status report of the run, each with how many of the
    /// order's events came before it.
    reports: Vec<(usize, ReportShown)>,
    /// The cancel of what was left: whether one was sent, and its
    /// signatures.
    cancel_sent: bool,
    cancel_signatures: Vec<String>,
    /// The slot the endpoint was at when the first fill's event arrived.
    event_slot: Option<u64>,
    /// The first fill's own transaction, when found: `(signature, slot)`.
    fill_tx: Option<(String, u64)>,
    times_ns: BTreeMap<&'static str, u64>,
}

/// What a failed run left on the book.
#[derive(Clone, Debug, PartialEq)]
struct Left {
    /// The wallet's resting orders on the instrument after the mass cancel;
    /// `Err`: they could not be read.
    resting: Result<Vec<RestingOrder>, String>,
    /// `not needed`, `sent`, or why none was sent.
    mass_cancel: String,
}

/// A resting order's events, read as `[Submitted, Accepted(vid),
/// (Updated(px)), …]` and then, in any order, `Filled` × k ≥ 0, one
/// `Canceled(vid)` with no fill after it, one `CancelRejected` or
/// `CancelDenied`.
#[derive(Debug, PartialEq)]
struct Rested<'a> {
    vid: &'a str,
    /// The price the venue placed the order at, when not the one sent.
    updated: Option<i64>,
    fills: Vec<&'a FillStep>,
    canceled: bool,
    /// The reason of the one `OrderCancelRejected` or `OrderCancelDenied`.
    cancel_refused: Option<&'a str>,
    /// That refusal was the client's own `OrderCancelDenied`: no cancel
    /// transaction was signed.
    cancel_denied: bool,
}

// ── Resting rungs: the order, its verdicts (pure) ────────────────────────────

/// The guards of a resting rung over the pre-state, and its order: a bid at
/// the best bid less `below_bps`, floored to the venue's price step, of the
/// venue's minimum at that price. `Err`: why the rung refuses, with nothing
/// sent.
fn plan_rest(pre: &State, pair: Pair, below_bps: u32) -> Result<RestPlan, String> {
    if pre.bid_count != 0 || pre.ask_count != 0 {
        return Err(format!(
            "guard: pre-state instr-{INSTR} order counts {}/{}, expected 0/0",
            pre.bid_count, pre.ask_count
        ));
    }
    let (Some(bid), Some(ask)) = (pre.bid_px, pre.ask_px) else {
        return Err(format!("guard: instr {INSTR} book is not two-sided"));
    };
    let (Some(asset), Some(crncy)) = (token(pre, pair.asset), token(pre, pair.crncy)) else {
        return Err(format!(
            "guard: instr {INSTR}'s tokens are not in the state"
        ));
    };
    let price_raw = bid_below_raw(bid, below_bps);
    if price_raw <= 0 || price_raw >= ask {
        return Err(format!(
            "guard: a bid at {price_raw} raw is not under the best ask {ask}"
        ));
    }
    let qty_raw = instr0_min_qty_raw(price_raw);
    let scale = 10_i128.pow(asset.decimals) * i128::from(DF);
    let quote = i128::from(qty_raw) * i128::from(price_raw) * 10_i128.pow(crncy.decimals);
    let cost_raw = (quote + scale - 1) / scale;
    let cap = (MAX_NOTIONAL_USD * 10f64.powi(crncy.decimals as i32)) as i128;
    if cost_raw > cap {
        return Err(format!(
            "guard: {qty_raw} raw at {price_raw} raw is above ${MAX_NOTIONAL_USD}"
        ));
    }
    let free = crncy.r + crncy.a;
    if free < cost_raw {
        return Err(format!(
            "guard: free {} of {free} raw does not cover the {cost_raw} raw the order locks",
            crncy.ticker
        ));
    }
    Ok(RestPlan {
        price_raw,
        qty_raw,
        cost_raw,
    })
}

/// `--below-bps` and `--wait-secs`: each is its own rung's, within its
/// range; `0` for a rung that does not take it.
fn rest_flags(cmd: Cmd, cli: &CliArgs) -> anyhow::Result<(u32, u64)> {
    let below_bps = match (cmd, cli.u32("--below-bps")) {
        (Cmd::RestCancel, Some(b)) => {
            anyhow::ensure!(
                (REST_BELOW_BPS_MIN..=REST_BELOW_BPS_MAX).contains(&b),
                "--below-bps {b}: rest-cancel takes {REST_BELOW_BPS_MIN} ≤ b ≤ {REST_BELOW_BPS_MAX}"
            );
            b
        }
        (Cmd::RestCancel, None) => REST_BELOW_BPS,
        (_, Some(_)) => anyhow::bail!("--below-bps is accepted by rest-cancel only"),
        (_, None) => 0,
    };
    let wait_secs = match (cmd, cli.u64("--wait-secs")) {
        (Cmd::RestTouch, Some(w)) => {
            anyhow::ensure!(
                (1..=TOUCH_WAIT_SECS_MAX).contains(&w),
                "--wait-secs {w}: rest-touch takes 1 ≤ s ≤ {TOUCH_WAIT_SECS_MAX}"
            );
            w
        }
        (Cmd::RestTouch, None) => TOUCH_WAIT_SECS,
        (_, Some(_)) => anyhow::bail!("--wait-secs is accepted by rest-touch only"),
        (_, None) => 0,
    };
    Ok((below_bps, wait_secs))
}

fn rested(steps: &[Step]) -> Option<Rested<'_>> {
    let [Step::Submitted, Step::Accepted(vid), rest @ ..] = steps else {
        return None;
    };
    let (updated, rest) = match rest {
        [Step::Updated(px), tail @ ..] => (Some((*px)?), tail),
        _ => (None, rest),
    };
    let mut r = Rested {
        vid,
        updated,
        fills: Vec::new(),
        canceled: false,
        cancel_refused: None,
        cancel_denied: false,
    };
    for step in rest {
        match step {
            Step::Filled(f) if !r.canceled => r.fills.push(f),
            Step::Canceled(Some(c)) if c == vid && !r.canceled => r.canceled = true,
            Step::CancelRejected(reason) if r.cancel_refused.is_none() => {
                r.cancel_refused = Some(reason);
            }
            Step::CancelDenied(reason) if r.cancel_refused.is_none() => {
                r.cancel_refused = Some(reason);
                r.cancel_denied = true;
            }
            _ => return None,
        }
    }
    Some(r)
}

/// The facts every resting rung's verdict carries: the price and quantity
/// sent, the lamports spent, the time of each step.
fn rest_facts(
    v: &mut Verdict,
    plan: &RestPlan,
    times_ns: &BTreeMap<&'static str, u64>,
    (pre, post): (&State, &State),
) {
    v.fact("price_raw", plan.price_raw);
    v.fact("qty_raw", plan.qty_raw);
    v.fact("times_ns", json!(times_ns));
    let spent = i128::from(pre.sol_lamports) - i128::from(post.sol_lamports);
    v.fact(
        "sol_spent_lamports",
        i64::try_from(spent).unwrap_or(i64::MAX),
    );
}

/// The submit's transaction is read and holds the place report of `vid`
/// for the plan's quantity, with a new-order report iff `rests`.
fn placed(v: &mut Verdict, tx: Option<&TxReports>, vid: &str, plan: &RestPlan, rests: bool) {
    let names = |p: &Place| format!("{INSTR}-{}", p.order_id) == vid && p.qty == plan.qty_raw;
    let ok = tx.is_some_and(|t| {
        !t.truncated && t.new_order == rests && t.place.as_ref().is_some_and(names)
    });
    v.check(ok, || {
        format!(
            "transaction {tx:?}, expected the place report of {vid} for {} raw, and its \
             new-order report: {rests}",
            plan.qty_raw
        )
    });
}

/// `rest-cancel`: the order's events are `[Submitted, Accepted(vid)]`,
/// then `Updated` if the venue placed it at another price, from one
/// transaction that holds its place and new-order reports and no fill;
/// while it rests the client states one report of it (`ACCEPTED`, nothing
/// filled, under the order's client order id) and the venue holds 1 bid, 0
/// asks; a new client states the same venue order id under no client order
/// id; its cancel is one transaction and comes back as one `CANCELED`
/// report with nothing filled and no order event; post counts 0/0, WSOL
/// and USDC totals unchanged. Facts: `venue_order_id`, `price_raw`,
/// `qty_raw`, `updated_price_raw`, `sol_spent_lamports`, `times_ns`.
fn verdict_rest_cancel(
    run: &RestCancelRun,
    plan: &RestPlan,
    cid: &str,
    tx: Option<&TxReports>,
    (pre, post): (&State, &State),
    pair: Pair,
) -> Verdict {
    let mut v = Verdict::default();
    rest_facts(&mut v, plan, &run.times_ns, (pre, post));
    nothing_rests(&mut v, post, "post-state");
    total_moved(&mut v, (pre, post), pair.asset, 0);
    total_moved(&mut v, (pre, post), pair.crncy, 0);
    one_signature(&mut v, &run.order);
    let shape = rested(&run.order.steps)
        .filter(|r| r.fills.is_empty() && !r.canceled && r.cancel_refused.is_none());
    let Some(r) = shape else {
        v.failures.push(format!(
            "events {:?}, expected [Submitted, Accepted(vid), (Updated)] and no fill, no cancel",
            run.order.steps
        ));
        return v;
    };
    v.fact("venue_order_id", r.vid);
    v.fact("updated_price_raw", json!(r.updated));
    placed(&mut v, tx, r.vid, plan, true);
    v.check(tx.is_some_and(|t| t.fills.is_empty()), || {
        "the order's transaction holds a fill".to_owned()
    });

    let accepted = ReportShown {
        venue_order_id: r.vid.to_owned(),
        client_order_id: Some(cid.to_owned()),
        status: "ACCEPTED".to_owned(),
        qty: Some(plan.qty_raw),
        filled: Some(0),
        price: Some(r.updated.unwrap_or(plan.price_raw)),
    };
    v.check(run.reports == [accepted.clone()], || {
        format!(
            "reports while it rests {:?}, expected [{accepted:?}]",
            run.reports
        )
    });
    let on_book = run.resting.as_ref().map(|s| (s.bid_count, s.ask_count));
    v.check(on_book == Some((1, 0)), || {
        format!("venue while it rests: instr-{INSTR} order counts {on_book:?}, expected 1/0")
    });
    // A new client holds no order of the node's for it.
    let found = ReportShown {
        client_order_id: None,
        ..accepted
    };
    v.check(run.restarted_reports == [found.clone()], || {
        format!(
            "reports of a new client {:?}, expected [{found:?}]",
            run.restarted_reports
        )
    });
    let canceled = ReportShown {
        status: "CANCELED".to_owned(),
        ..found
    };
    let c = &run.cancel;
    v.check(
        c.reports == [canceled.clone()] && c.steps.is_empty(),
        || {
            format!(
            "the cancel gave reports {:?} and events {:?}, expected [{canceled:?}] and no event",
            c.reports, c.steps
        )
        },
    );
    v.check(c.signatures.len() == 1, || {
        format!("cancel signatures {:?}, expected exactly one", c.signatures)
    });
    v
}

/// `rest-touch`: the order's events are `[Submitted, Accepted(vid),
/// (Updated)]`, then its fills and the end of its cancel; each
/// `OrderFilled` is a maker fill of `vid` at the price it rests at, its
/// trade id ending in `-M`. What the client stated filled is read from its
/// `OrderFilled`s and its status reports of the order alike
/// ([`stated_filled`]): a fill the client found by its own read comes as a
/// report. What is left is cancelled: `OrderCanceled`; or the order's one
/// `CANCELED` report in its place, when the cancel's line left less than
/// the client held; or no cancel for an order stated filled whole; or a
/// cancel refused as not resting, the order stated filled whole.
/// Post counts 0/0, and the WSOL total up by exactly what the client
/// stated: up by more is `a fill the client did not report`. No fill is no
/// failure. Facts: `venue_order_id`, `price_raw`, `qty_raw`,
/// `updated_price_raw`, `waited_secs`, `fills` (`"no fill"` or each
/// `OrderFilled`), `filled_qty_raw`, `fill_form`, `cancel_form`,
/// `sell_back`, `usdc_delta_raw`, `event_slot`, `fill_tx`,
/// `fill_delay_slots`, `sol_spent_lamports`, `times_ns`. `sell_back` is
/// priced at the MARKET SELL's bound over the post-state's book, at
/// `slippage_bps`, the client's `market_slippage_bps`.
fn verdict_rest_touch(
    run: &RestTouchRun,
    plan: &RestPlan,
    tx: Option<&TxReports>,
    (pre, post): (&State, &State),
    pair: Pair,
    slippage_bps: u32,
) -> Verdict {
    let mut v = Verdict::default();
    rest_facts(&mut v, plan, &run.times_ns, (pre, post));
    v.fact("waited_secs", run.waited_secs);
    nothing_rests(&mut v, post, "post-state");
    one_signature(&mut v, &run.order);
    let Some(r) = rested(&run.order.steps) else {
        v.failures.push(format!(
            "events {:?}, expected [Submitted, Accepted(vid), (Updated), Filled × k ≥ 0, \
             (Canceled(vid) | CancelRejected | CancelDenied)]",
            run.order.steps
        ));
        return v;
    };
    v.fact("venue_order_id", r.vid);
    v.fact("updated_price_raw", json!(r.updated));
    let price = r.updated.unwrap_or(plan.price_raw);
    for f in &r.fills {
        let maker = !f.taker && f.trade_id.ends_with("-M");
        let ours = f.venue_order_id == r.vid && f.px == Some(price);
        v.check(maker && ours && f.qty.is_some_and(|q| q > 0), || {
            format!(
                "fill {f:?}, expected a maker fill of {} at {price} raw",
                r.vid
            )
        });
    }
    // A post-only bid under the ask rests whole when it is placed.
    placed(&mut v, tx, r.vid, plan, true);

    let whole = i128::from(plan.qty_raw);
    let stated = stated_filled(&run.order.steps, &run.reports, r.vid);
    // The reports that close the order: the cancel's, in its event's place.
    let closes =
        |(_, c): &&(usize, ReportShown)| c.venue_order_id == r.vid && c.status == "CANCELED";
    let closing = run.reports.iter().filter(closes).count();
    let form = match (run.cancel_sent, r.canceled, r.cancel_refused, closing) {
        (false, false, None, 0) if stated.total == whole => Some("none: filled whole"),
        (true, true, None, 0) => Some("order_canceled"),
        (true, false, None, 1) => Some("status_report"),
        (true, false, Some(DERIVERSE_NOT_RESTING), 0) if stated.total == whole => {
            Some("rejected: filled whole first")
        }
        _ => None,
    };
    v.check(form.is_some(), || {
        format!(
            "cancel of what was left: sent {}, events {:?}, reports {:?}, with {} of {whole} raw \
             stated filled",
            run.cancel_sent, run.order.steps, run.reports, stated.total
        )
    });
    v.fact("cancel_form", json!(form));
    // One cancel transaction, unless the client denied the cancel itself.
    let signed = usize::from(run.cancel_sent && !r.cancel_denied);
    v.check(run.cancel_signatures.len() == signed, || {
        format!(
            "cancel signatures {:?}, expected {signed} (cancel sent: {})",
            run.cancel_signatures, run.cancel_sent
        )
    });
    v.check(stated.total <= whole, || {
        format!("{} raw stated filled of an order of {whole}", stated.total)
    });
    // The wallet received what the client stated, by either form.
    let moved = total(post, pair.asset) - total(pre, pair.asset);
    v.check(moved == stated.total, || {
        let asset = name(post, pair.asset);
        let unreported = if moved > stated.total {
            ": a fill the client did not report"
        } else {
            ""
        };
        format!(
            "{asset} total moved {moved} raw and the client stated {} raw filled{unreported}",
            stated.total
        )
    });

    v.fact(
        "filled_qty_raw",
        i64::try_from(stated.total).unwrap_or(i64::MAX),
    );
    v.fact("fill_form", fill_form(&stated));
    v.fact(
        "fills",
        if r.fills.is_empty() {
            json!("no fill")
        } else {
            json!(r.fills)
        },
    );
    let asset_decs = token(post, pair.asset).map_or(0, |t| t.decimals);
    let sell_at = market_price_raw(post.bid_px, post.ask_px, OrderSide::Sell, slippage_bps);
    v.fact(
        "sell_back",
        sell_back_fact(stated.total, asset_decs, sell_at),
    );
    let usdc = total(post, pair.crncy) - total(pre, pair.crncy);
    v.fact("usdc_delta_raw", i64::try_from(usdc).unwrap_or(i64::MAX));
    v.fact("event_slot", json!(run.event_slot));
    v.fact("fill_tx", json!(run.fill_tx));
    let delay = run
        .event_slot
        .zip(run.fill_tx.as_ref())
        .map(|(seen, (_, landed))| seen.saturating_sub(*landed));
    v.fact("fill_delay_slots", json!(delay));
    v
}

/// What the client stated filled of an order, raw, by its `OrderFilled`s
/// and its order status reports in the order they came: a fill adds its
/// quantity; a report states everything filled so far, the fills before it
/// included.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Stated {
    total: i128,
    /// What `OrderFilled`s carried.
    by_events: i128,
    /// What a report alone carried: `total − by_events`.
    by_reports: i128,
}

/// [`Stated`] of venue order `vid`: `steps` are its events, and each of
/// `reports` came after that many of them.
fn stated_filled(steps: &[Step], reports: &[(usize, ReportShown)], vid: &str) -> Stated {
    let mut s = Stated::default();
    let fill = |s: &mut Stated, step: &Step| {
        if let Step::Filled(f) = step {
            let qty = f.qty.map_or(0, i128::from);
            s.total += qty;
            s.by_events += qty;
        }
    };
    let mut next = 0;
    for (after, report) in reports.iter().filter(|(_, r)| r.venue_order_id == vid) {
        let upto = (*after).min(steps.len());
        for step in &steps[next.min(upto)..upto] {
            fill(&mut s, step);
        }
        next = next.max(upto);
        let filled = report.filled.map_or(0, i128::from);
        if filled > s.total {
            s.by_reports += filled - s.total;
            s.total = filled;
        }
    }
    for step in &steps[next..] {
        fill(&mut s, step);
    }
    s
}

/// How the fill reached the rung: fact `fill_form`.
fn fill_form(stated: &Stated) -> &'static str {
    match (stated.by_events > 0, stated.by_reports > 0) {
        (false, false) => "none",
        (true, false) => "order_filled",
        (false, true) => "status_report",
        (true, true) => "order_filled and status_report",
    }
}

/// The client has not stated everything that left the order: the wallet's
/// asset total is up by `bought`, more than it stated; or the cancel was
/// refused as not resting, by the venue (its error 175: a fill took the
/// order off the book first) or by the client, whose table holds the order
/// no more, and the client has not stated the order filled whole. A rung
/// keeps watching then, for [`fill_bound`].
fn unexplained(
    steps: &[Step],
    reports: &[(usize, ReportShown)],
    vid: &str,
    whole: i128,
    bought: i128,
) -> bool {
    let stated = stated_filled(steps, reports, vid).total;
    let not_resting = |s: &Step| {
        matches!(
            s,
            Step::CancelRejected(r) | Step::CancelDenied(r) if r == DERIVERSE_NOT_RESTING
        )
    };
    bought > stated || (stated < whole && steps.iter().any(not_resting))
}

/// How long a fill no notification named takes to reach the node by the
/// client's own read, at the most (spec §1.9 Bound): two order-state
/// intervals (0 is read as 1, spec §2.5) and [`FILL_BOUND_MARGIN`].
fn fill_bound(order_state_interval_secs: u64) -> Duration {
    let interval = Duration::from_secs(order_state_interval_secs.max(1));
    interval.saturating_mul(2).saturating_add(FILL_BOUND_MARGIN)
}

/// `raw · 10^-decs`, without trailing zeros.
fn decimal_of(raw: i128, decs: u32) -> String {
    let unit = 10_i128.pow(decs);
    let frac = format!("{:0width$}", raw % unit, width = decs as usize);
    let frac = frac.trim_end_matches('0');
    if frac.is_empty() {
        (raw / unit).to_string()
    } else {
        format!("{}.{frac}", raw / unit)
    }
}

/// What can be done with `filled` raw of the asset a rung bought: fact
/// `sell_back`. `sell-back` takes up to `SELL_BACK_MAX_QTY` and refuses a
/// quantity under the venue's minimum at its MARKET bound (`order_qty`, its
/// guard); `sell_at` is that bound over the book the rung read last, `None`
/// without a two-sided book. What it refuses is no order the venue takes
/// (its error 130), and stays in the wallet.
fn sell_back_fact(filled: i128, asset_decs: u32, sell_at: Option<i64>) -> String {
    let most = i128::from(qty_to_raw(SELL_BACK_MAX_QTY, asset_decs));
    let qty = decimal_of(filled, asset_decs);
    // The guard of `sell-back --qty <qty>`, the command this fact prints.
    let taken = |at| {
        qty.parse()
            .is_ok_and(|q| order_qty(Some(q), OrderSide::Sell, at).is_ok())
    };
    if filled <= 0 {
        "nothing bought".to_owned()
    } else if filled > most {
        "above what sell-back takes".to_owned()
    } else {
        match sell_at {
            None => "no two-sided book: the minimum at the sell's price is not known".to_owned(),
            Some(at) if taken(at) => format!("sell-back --qty {qty}"),
            Some(_) => "under the venue's minimum: stays in the wallet".to_owned(),
        }
    }
}

/// The `drv-spot-order` command that takes order `order_id` off `side` of
/// the instrument's book.
fn remove_command(keypair: &Path, side: u8, order_id: i64) -> String {
    let side = if side == 0 { "bid" } else { "ask" };
    format!(
        "drv-spot-order cancel --keypair {} --instr {INSTR} --side {side} --order-id {order_id}",
        keypair.display()
    )
}

/// The verdict of a failed run says what still rests and how to remove it:
/// facts `mass_cancel`, `still_resting`, `remove_with`, and one failure
/// when anything rests or the venue could not be read. `known`: the venue
/// order id the run saw accepted, a bid, named when the venue cannot be
/// read.
fn left_resting(v: &mut Verdict, left: &Left, keypair: &Path, known: Option<&str>) {
    v.fact("mass_cancel", left.mass_cancel.as_str());
    let commands: Vec<String> = match &left.resting {
        Ok(orders) => {
            let shown: Vec<Value> = orders
                .iter()
                .map(|o| {
                    json!({
                        "order_id": o.order_id,
                        "side": if o.side == 0 { "bid" } else { "ask" },
                        "remaining_raw": o.remaining,
                        "price_raw": o.price,
                    })
                })
                .collect();
            v.fact("still_resting", shown);
            let commands: Vec<String> = orders
                .iter()
                .map(|o| remove_command(keypair, o.side, o.order_id))
                .collect();
            if !orders.is_empty() {
                v.failures.push(format!(
                    "{} order(s) still rest on instr-{INSTR}; remove with: {}",
                    orders.len(),
                    commands.join(" ; ")
                ));
            }
            commands
        }
        Err(e) => {
            v.fact("still_resting", Value::Null);
            let order_id = known
                .and_then(|vid| vid.strip_prefix(&format!("{INSTR}-")))
                .and_then(|id| id.parse::<i64>().ok());
            let commands: Vec<String> = order_id
                .map(|id| remove_command(keypair, 0, id))
                .into_iter()
                .collect();
            let hint = match commands.first() {
                Some(command) => format!("the order this run rested is removed with: {command}"),
                None => "read the order counts with `drv-exec-live gate0`".to_owned(),
            };
            v.failures.push(format!(
                "what still rests on instr-{INSTR} could not be read ({e}): an order may rest; \
                 {hint}"
            ));
            commands
        }
    };
    v.fact("remove_with", commands);
}

/// The `seq_no` of a maker fill's trade id, `{instr}-{seq_no}-M` (spec
/// §1.9).
fn maker_seq_no(trade_id: &str) -> Option<i64> {
    let (_, seq_no) = trade_id.strip_suffix("-M")?.split_once('-')?;
    seq_no.parse().ok()
}

/// `logs` hold the venue's fill line `seq_no` of order `order_id`.
fn holds_fill(logs: &[String], program_id: &str, order_id: i64, seq_no: i64) -> bool {
    venue_lines(logs, program_id).into_iter().any(|line| {
        matches!(
            decode_program_data_line(line),
            Some(DeriverseLogEvent::SpotFillOrder(f)) if f.order_id == order_id && f.seq_no == seq_no
        )
    })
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
        let spot = read_spot_state(&self.rpc, &self.ctx, get_atomic_clock_realtime()).await?;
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
                Ok(Some((slot, _, logs, _))) => {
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

    /// The wallet's resting orders on the instrument, read directly (spec
    /// §1.8 order-state read).
    async fn resting(&self) -> anyhow::Result<Vec<RestingOrder>> {
        Ok(read_order_state(&self.rpc, &self.ctx, &self.meta)
            .await?
            .orders)
    }

    /// The transaction of the maker fill `seq_no` of order `order_id`, its
    /// `(signature, slot)`: of the instrument account's newest signatures,
    /// those at a slot up to `upto`, newest first, the first whose logs hold
    /// that fill line; `FILL_LOOKUP_READS` transactions are read at most.
    async fn fill_tx(&self, order_id: i64, seq_no: i64, upto: u64) -> Option<(String, u64)> {
        let address = self.meta.account.to_string();
        let page = match self
            .rpc
            .get_signatures_for_address(&address, HISTORY_SCAN_MAX)
            .await
        {
            Ok(page) => page,
            Err(e) => {
                log::warn!("getSignaturesForAddress failed ({e:#}): the fill's slot is not read");
                return None;
            }
        };
        let program_id = self.ctx.dir.program_id.to_string();
        let candidates = page
            .into_iter()
            .filter(|(_, slot, err)| err.is_none() && *slot <= upto)
            .take(FILL_LOOKUP_READS);
        for (signature, slot, _) in candidates {
            if let Ok(Some((_, None, logs, _))) = self.rpc.get_transaction(&signature).await {
                if holds_fill(&logs, &program_id, order_id, seq_no) {
                    return Some((signature, slot));
                }
            }
        }
        log::warn!("fill {seq_no} of order {order_id}: its transaction was not found");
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

/// What the client sent while a resting rung watched.
#[derive(Clone, Debug, Default, PartialEq)]
struct Watched {
    /// The order's events.
    steps: Vec<Step>,
    /// Every order status report, each with how many of the order's events
    /// came before it.
    reports: Vec<(usize, ReportShown)>,
}

impl Watched {
    /// One event of the client: an order event of `cid` is a step; an order
    /// status report is kept, with how many steps came before it. A report
    /// sent with fills carries the `FillReport` of each `OrderFilled` the
    /// client sent of the order: those are steps already, and are not taken
    /// again. `decs`: the asset's and the quote's decimals.
    fn note(&mut self, ev: &ExecutionEvent, cid: ClientOrderId, decs: (u32, u32)) {
        match ev {
            ExecutionEvent::Order(e) if e.client_order_id() == cid => {
                self.steps.push(step(e, decs.0, decs.1));
            }
            ExecutionEvent::Report(
                ExecutionReport::Order(r) | ExecutionReport::OrderWithFills(r, _),
            ) => {
                let after = self.steps.len();
                self.reports.push((after, report_shown(r, decs.0)));
            }
            _ => {}
        }
    }

    /// The order status reports, in the order they came.
    fn reports(&self) -> Vec<ReportShown> {
        self.reports.iter().map(|(_, r)| r.clone()).collect()
    }

    /// The venue order id of the order's `OrderAccepted`.
    fn accepted(&self) -> Option<&str> {
        self.steps.iter().find_map(|s| match s {
            Step::Accepted(vid) => Some(vid.as_str()),
            _ => None,
        })
    }

    fn fills(&self) -> usize {
        let filled = |s: &&Step| matches!(s, Step::Filled(_));
        self.steps.iter().filter(filled).count()
    }

    /// The order was denied, rejected or cancelled.
    fn ended(&self) -> bool {
        self.steps.iter().any(|s| {
            matches!(
                s,
                Step::Denied(_) | Step::Rejected { .. } | Step::Canceled(_)
            )
        })
    }

    /// A cancel of the order came back: its `OrderCanceled`, its refusal,
    /// or the `CANCELED` report of venue order `vid`.
    fn cancel_answered(&self, vid: &str) -> bool {
        let by_event = |s: &Step| {
            matches!(
                s,
                Step::Canceled(_) | Step::CancelRejected(_) | Step::CancelDenied(_)
            )
        };
        let by_report =
            |(_, r): &(usize, ReportShown)| r.venue_order_id == vid && r.status == "CANCELED";
        self.steps.iter().any(by_event) || self.reports.iter().any(by_report)
    }
}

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
        // A resting rung builds a second client: the sender is replaced.
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_event_sender(tx);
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
            StrategyId::from(STRATEGY),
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

    /// A post-only LIMIT GTC BUY of the plan's quantity at its price.
    fn post_only_bid(&mut self, plan: &RestPlan) -> anyhow::Result<OrderAny> {
        // The raw price is in `DF` units: `PRICE_PRECISION` decimals.
        let exponent = -(PRICE_PRECISION as i8);
        let px = Price::from_mantissa_exponent_checked(plan.price_raw, exponent, PRICE_PRECISION)?;
        let qty = self
            .instrument
            .make_qty(plan.qty_raw as f64 / 10f64.powi(WSOL_DECS as i32), None);
        let order = self.orders.limit(
            self.instrument.id(),
            OrderSide::Buy,
            qty,
            px,
            Some(TimeInForce::Gtc),
            None,
            Some(true),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let raw = self.qty_raw(&order)?;
        anyhow::ensure!(
            raw == plan.qty_raw,
            "the order is for {raw} raw, the plan for {}",
            plan.qty_raw
        );
        Ok(order)
    }

    /// One `cancel_order` of venue order `vid`, under `cid`.
    fn cancel(&self, cid: ClientOrderId, vid: &str) -> anyhow::Result<()> {
        self.client.cancel_order(CancelOrder::new(
            self.trader,
            Some(ClientId::from(CLIENT_ID)),
            StrategyId::from(STRATEGY),
            self.instrument.id(),
            cid,
            Some(VenueOrderId::new(vid)),
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            None,
            None,
        ))
    }

    /// One `cancel_all_orders` of the instrument, both sides: a mass cancel
    /// of every order the client's table holds.
    fn mass_cancel(&self) -> anyhow::Result<()> {
        self.client.cancel_all_orders(CancelAllOrders::new(
            self.trader,
            Some(ClientId::from(CLIENT_ID)),
            StrategyId::from(STRATEGY),
            self.instrument.id(),
            None,
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            None,
            None,
        ))
    }

    /// The client's order status reports of the instrument.
    async fn reports(&self) -> anyhow::Result<Vec<ReportShown>> {
        let cmd = GenerateOrderStatusReports::new(
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            true,
            Some(self.instrument.id()),
            None,
            None,
            None,
            None,
        );
        let reports = self.client.generate_order_status_reports(&cmd).await?;
        let shown = |r: &OrderStatusReport| report_shown(r, self.decs.0);
        Ok(reports.iter().map(shown).collect())
    }

    /// Take the client's events until `done` holds of what was seen, or
    /// `wait` is over: whether it held. Every event is written to `out`; an
    /// order event of `cid` is a step, and moves the cached order; an order
    /// status report is kept.
    async fn watch(
        &mut self,
        out: &mut Out,
        cid: ClientOrderId,
        seen: &mut Watched,
        wait: Duration,
        done: impl Fn(&Watched) -> bool,
    ) -> anyhow::Result<bool> {
        let deadline = Instant::now() + wait;
        while !done(seen) {
            let ev = match tokio::time::timeout_at(deadline, self.rx.recv()).await {
                Ok(Some(ev)) => ev,
                Ok(None) => anyhow::bail!("execution event channel closed"),
                Err(_) => return Ok(false),
            };
            self.note(out, &ev, cid, seen)?;
        }
        Ok(true)
    }

    /// One event of the client: written to `out`; an order event of `cid`
    /// is a step, and moves the cached order; an order status report is
    /// kept, with how many of the order's events came before it.
    fn note(
        &self,
        out: &mut Out,
        ev: &ExecutionEvent,
        cid: ClientOrderId,
        seen: &mut Watched,
    ) -> anyhow::Result<()> {
        out.event(ev)?;
        seen.note(ev, cid, self.decs);
        match ev {
            ExecutionEvent::Order(e) if e.client_order_id() == cid => {
                // Best effort: the cache's order follows the events.
                if let Err(err) = self.cache.borrow_mut().update_order(e) {
                    log::warn!("cache.update_order({cid}): {err}");
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Take, without waiting, what the client has sent and nothing has read.
    fn take(
        &mut self,
        out: &mut Out,
        cid: ClientOrderId,
        seen: &mut Watched,
    ) -> anyhow::Result<()> {
        while let Ok(ev) = self.rx.try_recv() {
            self.note(out, &ev, cid, seen)?;
        }
        Ok(())
    }

    /// Stop the client, then take what its channel still holds: every event
    /// the client sent is an `event` line and is in `seen`, before this
    /// `Live` is replaced or dropped.
    fn halt(
        &mut self,
        out: &mut Out,
        cid: ClientOrderId,
        seen: &mut Watched,
    ) -> anyhow::Result<()> {
        let stopped = self.client.stop();
        self.take(out, cid, seen)?;
        stopped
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
    RestCancel,
    RestTouch,
}

struct Args {
    cmd: Cmd,
    keypair: PathBuf,
    out: PathBuf,
    /// sell-back: `--qty`; every other order: `None`, the venue's minimum at
    /// its price.
    qty: Option<f64>,
    /// rest-cancel: `--below-bps`, else `REST_BELOW_BPS`.
    below_bps: u32,
    /// rest-touch: `--wait-secs`, else `TOUCH_WAIT_SECS`.
    wait_secs: u64,
}

const SUBCOMMANDS: &[&str] = &[
    "gate0",
    "ioc-nomatch",
    "ioc-fill",
    "sell-back",
    "rest-cancel",
    "rest-touch",
];
const VALUE_FLAGS: &[(&str, Takes)] = &[
    ("--keypair", Takes::Text),
    ("--out", Takes::Text),
    ("--qty", Takes::Number),
    ("--below-bps", Takes::U32),
    ("--wait-secs", Takes::U64),
];

fn parse_args(cli: &CliArgs) -> anyhow::Result<Args> {
    let cmd = match cli.subcommand() {
        "gate0" => Cmd::Gate0,
        "ioc-nomatch" => Cmd::IocNomatch,
        "ioc-fill" => Cmd::IocFill,
        "sell-back" => Cmd::SellBack,
        "rest-cancel" => Cmd::RestCancel,
        "rest-touch" => Cmd::RestTouch,
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
    let keypair = cli.value("--keypair").context("--keypair <path>")?.into();
    let out = cli.value("--out").context("--out <file.jsonl>")?.into();
    let qty = match (cmd, cli.f64("--qty")) {
        (Cmd::SellBack, Some(q)) => {
            anyhow::ensure!(
                (QTY_MIN..=SELL_BACK_MAX_QTY).contains(&q),
                "--qty {q}: sell-back takes {QTY_MIN} ≤ q ≤ {SELL_BACK_MAX_QTY}"
            );
            Some(q)
        }
        (Cmd::SellBack, None) => anyhow::bail!("sell-back needs --qty <q>"),
        (_, Some(_)) => anyhow::bail!("--qty is accepted by sell-back only"),
        (_, None) => None,
    };
    let (below_bps, wait_secs) = rest_flags(cmd, cli)?;
    Ok(Args {
        cmd,
        keypair,
        out,
        qty,
        below_bps,
        wait_secs,
    })
}

/// An order's quantity, WSOL, on `side` at `price_raw` (its limit price, or
/// a MARKET bound): `given` (`sell-back --qty`), refused under the venue's
/// minimum there (`instr0_min_qty_on_step_raw`), else that minimum.
fn order_qty(given: Option<f64>, side: OrderSide, price_raw: i64) -> Result<f64, String> {
    let least = instr0_min_qty_on_step_raw(side, price_raw);
    let sol = least as f64 / 10f64.powi(WSOL_DECS as i32);
    match given {
        Some(q) if qty_to_raw(q, WSOL_DECS) < least => Err(format!(
            "guard: --qty {q} is under the venue's minimum {sol} at {}",
            price_raw as f64 / DF as f64
        )),
        Some(q) => Ok(q),
        None => Ok(sol),
    }
}

// ── The resting rungs ────────────────────────────────────────────────────────

fn now_ns() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64()
}

/// `rest-cancel` or `rest-touch`: the plan and its guards, the order, the
/// rung's steps and its verdict. Once the order is sent, a run that fails,
/// by an error or by its verdict, ends in `clean_up`, and its verdict says
/// what still rests.
async fn rest(
    args: &Args,
    cfg: &DeriverseExecClientConfig,
    venue: &Venue,
    out: &mut Out,
    pre: &State,
) -> anyhow::Result<bool> {
    let below_bps = match args.cmd {
        Cmd::RestCancel => args.below_bps,
        _ => 0,
    };
    let plan = plan_rest(pre, venue.pair(), below_bps).map_err(anyhow::Error::msg)?;
    out.line("plan", &plan)?;

    let mut live = Live::connect(cfg, venue, out).await?;
    let order = live.post_only_bid(&plan)?;
    let cid = live.submit(&order)?;
    // An order may rest from here on.
    let mut accepted = None;
    let steps = match args.cmd {
        Cmd::RestCancel => {
            rest_cancel(&mut live, cfg, venue, out, &plan, cid, pre, &mut accepted).await
        }
        _ => {
            let waits = (
                Duration::from_secs(args.wait_secs),
                fill_bound(cfg.order_state_interval_secs),
            );
            rest_touch(
                &mut live,
                cfg,
                venue,
                out,
                &plan,
                cid,
                pre,
                waits,
                &mut accepted,
            )
            .await
        }
    };
    // Whatever the steps came to: the client is stopped, and what it sent
    // and no step read is in the record.
    if let Err(e) = live.halt(out, cid, &mut Watched::default()) {
        log::warn!("client stop: {e:#}");
    }
    drop(live);
    let mut verdict = steps.unwrap_or_else(|e| {
        let mut v = Verdict::default();
        v.failures.push(format!("the run stopped: {e:#}"));
        v
    });
    if !verdict.pass() {
        let left = clean_up(cfg, venue, out).await;
        left_resting(&mut verdict, &left, &args.keypair, accepted.as_deref());
    }
    out.verdict(&verdict)
}

/// The steps of `rest-cancel` once its order is sent (module doc), and its
/// verdict. `accepted`: the order's venue order id, once seen.
#[allow(clippy::too_many_arguments)]
async fn rest_cancel(
    live: &mut Live,
    cfg: &DeriverseExecClientConfig,
    venue: &Venue,
    out: &mut Out,
    plan: &RestPlan,
    cid: ClientOrderId,
    pre: &State,
    accepted: &mut Option<String>,
) -> anyhow::Result<Verdict> {
    let mut run = RestCancelRun::default();
    run.times_ns.insert("submitted", now_ns());
    // The order is accepted, and rests.
    let mut seen = Watched::default();
    let resolved = |s: &Watched| s.accepted().is_some() || s.ended();
    live.watch(out, cid, &mut seen, TERMINAL_WAIT, resolved)
        .await?;
    run.times_ns.insert("accepted", now_ns());
    live.watch(out, cid, &mut seen, REST_SETTLE, |_| false)
        .await?;
    *accepted = seen.accepted().map(str::to_owned);
    let Some(vid) = accepted.clone() else {
        anyhow::bail!("no OrderAccepted: events {:?}", seen.steps);
    };
    run.reports = live.reports().await?;
    let tx = venue.tx(signatures(&cid).first()).await;
    if let Some(tx) = &tx {
        out.line("tx", tx)?;
    }
    let resting = venue
        .state_at_least(tx.as_ref().map_or(0, |t| t.slot))
        .await?;
    out.line("resting_state", &resting)?;
    run.resting = Some(resting);
    run.times_ns.insert("rested", now_ns());

    // A restarted process: a new client, over a cache that holds no order.
    // What the first client sent while the venue was read is the order's.
    live.halt(out, cid, &mut seen)?;
    run.order = Run {
        steps: seen.steps,
        signatures: signatures(&cid),
        account_after: None,
    };
    *live = Live::connect(cfg, venue, out).await?;
    run.restarted_reports = live.reports().await?;
    run.times_ns.insert("restarted", now_ns());

    // Its cancel, under the client order id a node gives an external order:
    // the venue order id.
    let external = ClientOrderId::new(&vid);
    live.cancel(external, &vid)?;
    run.times_ns.insert("cancel_sent", now_ns());
    let mut seen = Watched::default();
    let answered = |s: &Watched| s.cancel_answered(&vid);
    live.watch(out, external, &mut seen, TERMINAL_WAIT, answered)
        .await?;
    run.times_ns.insert("cancel_answered", now_ns());
    live.watch(out, external, &mut seen, REST_SETTLE, |_| false)
        .await?;
    live.halt(out, external, &mut seen)?;
    run.cancel = CancelSeen {
        reports: seen.reports(),
        steps: seen.steps,
        signatures: cancel_signatures(&vid),
    };

    let cancel_tx = venue.tx(run.cancel.signatures.first()).await;
    let post = venue
        .state_at_least(cancel_tx.map_or(0, |t| t.slot))
        .await?;
    out.line("post_state", &post)?;
    run.times_ns.insert("post_state", now_ns());
    let cid = cid.to_string();
    let pair = venue.pair();
    Ok(verdict_rest_cancel(
        &run,
        plan,
        &cid,
        tx.as_ref(),
        (pre, &post),
        pair,
    ))
}

/// The steps of `rest-touch` once its order is sent (module doc), and its
/// verdict. `accepted`: the order's venue order id, once seen.
#[allow(clippy::too_many_arguments)]
async fn rest_touch(
    live: &mut Live,
    cfg: &DeriverseExecClientConfig,
    venue: &Venue,
    out: &mut Out,
    plan: &RestPlan,
    cid: ClientOrderId,
    pre: &State,
    (wait, fill_bound): (Duration, Duration),
    accepted: &mut Option<String>,
) -> anyhow::Result<Verdict> {
    let mut run = RestTouchRun {
        waited_secs: wait.as_secs(),
        ..Default::default()
    };
    run.times_ns.insert("submitted", now_ns());
    let mut seen = Watched::default();
    let resolved = |s: &Watched| s.accepted().is_some() || s.ended();
    live.watch(out, cid, &mut seen, TERMINAL_WAIT, resolved)
        .await?;
    run.times_ns.insert("accepted", now_ns());
    *accepted = seen.accepted().map(str::to_owned);
    let Some(vid) = accepted.clone() else {
        anyhow::bail!("no OrderAccepted: events {:?}", seen.steps);
    };
    let tx = venue.tx(signatures(&cid).first()).await;
    if let Some(tx) = &tx {
        out.line("tx", tx)?;
    }

    // A maker fill, inside the wait.
    let touched = |s: &Watched| s.fills() > 0 || s.ended();
    live.watch(out, cid, &mut seen, wait, touched).await?;
    if seen.fills() > 0 {
        run.times_ns.insert("filled", now_ns());
        run.event_slot = venue.rpc.get_slot().await.ok();
        // Any other fill that follows at once.
        live.watch(out, cid, &mut seen, REST_SETTLE, |_| false)
            .await?;
    }

    // What is left is cancelled.
    let open = live.cache.borrow().order(&cid).is_some_and(|o| o.is_open());
    if open {
        live.cancel(cid, &vid)?;
        run.cancel_sent = true;
        run.times_ns.insert("cancel_sent", now_ns());
        let answered = |s: &Watched| s.cancel_answered(&vid);
        live.watch(out, cid, &mut seen, TERMINAL_WAIT, answered)
            .await?;
        run.times_ns.insert("cancel_answered", now_ns());
        live.watch(out, cid, &mut seen, REST_SETTLE, |_| false)
            .await?;
        run.cancel_signatures = cancel_signatures(&vid);
    }

    // A fill the client has not stated yet: the wallet shows more than the
    // client stated, or the cancel was refused because a fill took the
    // order first. Without its notification the client finds a fill by its
    // own read, within `fill_bound` (spec §1.9 Bound): as an `OrderFilled`
    // by the scan, else as a status report. A cancel refused at preflight
    // has no transaction; one that landed with the venue's error has, and
    // its slot is not read: the reads below are then floored at the
    // submit's slot.
    let pair = venue.pair();
    let refused = |s: &Step| matches!(s, Step::CancelRejected(_) | Step::CancelDenied(_));
    let cancel_tx = if seen.steps.iter().any(refused) {
        log::warn!(
            "the cancel was refused: the venue is read at the submit's slot or later, and an \
             endpoint answering from behind the fill shows the order resting and fails the \
             run [log:refused-cancel-floor]"
        );
        None
    } else {
        venue.tx(run.cancel_signatures.first()).await
    };
    let landed = [tx.as_ref().map(|t| t.slot), cancel_tx.map(|t| t.slot)];
    let landed = landed.into_iter().flatten().max().unwrap_or(0);
    let probe = venue.state_at_least(landed).await?;
    out.line("probe_state", &probe)?;
    let bought = total(&probe, pair.asset) - total(pre, pair.asset);
    let whole = i128::from(plan.qty_raw);
    live.take(out, cid, &mut seen)?;
    if unexplained(&seen.steps, &seen.reports, &vid, whole, bought) {
        run.times_ns.insert("fill_awaited", now_ns());
        let stated = |s: &Watched| !unexplained(&s.steps, &s.reports, &vid, whole, bought);
        live.watch(out, cid, &mut seen, fill_bound, stated).await?;
        run.times_ns.insert("fill_settled", now_ns());
    }
    live.halt(out, cid, &mut seen)?;
    run.reports = seen.reports;
    run.order = Run {
        steps: seen.steps,
        signatures: signatures(&cid),
        account_after: None,
    };

    // The first fill's own transaction: how many slots before its event.
    let first = run.order.steps.iter().find_map(|s| match s {
        Step::Filled(f) => maker_seq_no(&f.trade_id),
        _ => None,
    });
    let order_id = vid
        .strip_prefix(&format!("{INSTR}-"))
        .and_then(|id| id.parse::<i64>().ok());
    if let (Some(seq_no), Some(order_id), Some(upto)) = (first, order_id, run.event_slot) {
        run.fill_tx = venue.fill_tx(order_id, seq_no, upto).await;
    }
    let fill_slot = run.fill_tx.as_ref().map_or(0, |(_, slot)| *slot);
    let post = venue.state_at_least(landed.max(fill_slot)).await?;
    out.line("post_state", &post)?;
    run.times_ns.insert("post_state", now_ns());
    Ok(verdict_rest_touch(
        &run,
        plan,
        tx.as_ref(),
        (pre, &post),
        pair,
        cfg.market_slippage_bps,
    ))
}

/// After a failed run: what the wallet has resting on the instrument; when
/// anything does, or it cannot be read, one mass cancel through a new
/// client, whose `connect` takes the wallet's resting orders as its table;
/// then what rests.
async fn clean_up(cfg: &DeriverseExecClientConfig, venue: &Venue, out: &mut Out) -> Left {
    match venue.resting().await {
        Ok(orders) if orders.is_empty() => {
            return Left {
                resting: Ok(orders),
                mass_cancel: "not needed".to_owned(),
            };
        }
        Ok(orders) => log::error!(
            "{} order(s) rest after a failed run: one mass cancel",
            orders.len()
        ),
        Err(e) => log::error!("what rests could not be read ({e:#}): one mass cancel"),
    }
    let asked = async {
        let mut live = Live::connect(cfg, venue, out).await?;
        let nobody = ClientOrderId::from("CLEAN-UP");
        let mut seen = Watched::default();
        let followed = async {
            live.mass_cancel()?;
            // Until nothing rests, or the reads are spent.
            for _ in 0..CLEANUP_READS {
                live.watch(out, nobody, &mut seen, TX_RETRY, |_| false)
                    .await?;
                if venue.resting().await.is_ok_and(|orders| orders.is_empty()) {
                    break;
                }
            }
            anyhow::Ok(())
        }
        .await;
        let halted = live.halt(out, nobody, &mut seen);
        followed.and(halted)
    };
    let mass_cancel = match asked.await {
        Ok(()) => "asked of a new client".to_owned(),
        Err(e) => format!("not asked, or not followed: {e:#}"),
    };
    let resting = venue.resting().await.map_err(|e| format!("{e:#}"));
    Left {
        resting,
        mass_cancel,
    }
}

async fn run() -> anyhow::Result<bool> {
    let cli = CliArgs::parse(
        &std::env::args().collect::<Vec<_>>(),
        SUBCOMMANDS,
        VALUE_FLAGS,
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
    if matches!(args.cmd, Cmd::RestCancel | Cmd::RestTouch) {
        return rest(&args, &cfg, &venue, &mut out, &pre).await;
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
    let reference = match args.cmd {
        Cmd::IocNomatch => px(bid) * NOMATCH_PX_FACTOR,
        Cmd::IocFill => px(ask) * FILL_PX_FACTOR,
        Cmd::SellBack => px(bid),
        Cmd::Gate0 | Cmd::RestCancel | Cmd::RestTouch => unreachable!("returned above"),
    };
    // The price the order is sized at: the limit price, or the MARKET SELL's
    // bound as the client works it out, over the pre-state's book. The
    // client works the bound out again over a fresh read when it sends.
    let (side, sent_at) = match args.cmd {
        Cmd::SellBack => (
            OrderSide::Sell,
            market_price_raw(
                Some(bid),
                Some(ask),
                OrderSide::Sell,
                cfg.market_slippage_bps,
            )
            .context("guard: no MARKET bound")?,
        ),
        _ => (OrderSide::Buy, price_to_raw(reference)),
    };
    let qty = order_qty(args.qty, side, sent_at).map_err(anyhow::Error::msg)?;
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
    use nautilus_core::UnixNanos;
    use nautilus_model::enums::{OrderStatus, OrderType};
    use nautilus_model::events::OrderFilled;
    use nautilus_model::identifiers::{InstrumentId, TradeId};
    use nautilus_model::reports::FillReport;
    use nautilus_model::types::Money;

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

    // ── The resting rungs ──

    /// 500 bps under the test state's best bid of 76.0, on its 0.005 step.
    const REST_PX: i64 = 72_200_000_000;

    fn plan() -> RestPlan {
        RestPlan {
            price_raw: REST_PX,
            qty_raw: QTY,
            cost_raw: 1_444_000,
        }
    }

    #[test]
    fn a_resting_rung_bids_under_the_best_bid_on_the_step_and_counts_what_it_locks() {
        let pre = state((0, 0), (5_000_000, 0), SOL);
        // 500 bps under 76.0 is 72.2, on the step: 0.02 of it locks 1.444.
        assert_eq!(plan_rest(&pre, PAIR, 500), Ok(plan()));
        // 333 bps under is 73.4692: floored to 73.465, which locks 1.4693.
        let floored = RestPlan {
            price_raw: 73_465_000_000,
            qty_raw: QTY,
            cost_raw: 1_469_300,
        };
        assert_eq!(plan_rest(&pre, PAIR, 333), Ok(floored));
        // `rest-touch`: at the best bid, floored to the step.
        let mut off_step = pre.clone();
        off_step.bid_px = Some(76_717_442_637);
        let at_bid = plan_rest(&off_step, PAIR, 0).expect("plan");
        assert_eq!(at_bid.price_raw, 76_715_000_000);
        // A cost that is no whole raw unit rounds up: 1.444 at two decimals.
        let mut cents = pre.clone();
        cents.tokens.insert(USDC, tok("USDC", 2, (500, 0)));
        let odd = plan_rest(&cents, PAIR, 500).expect("plan");
        assert_eq!(odd.cost_raw, 145);
    }

    /// A resting rung's bid is of the venue's minimum at its price: 0.05 up
    /// to 50, 0.02 above.
    #[test]
    fn a_resting_rung_bids_the_venue_s_minimum_at_its_price() {
        let at = |bid: i64, below: u32| {
            let pre = State {
                bid_px: Some(bid),
                ..state((0, 0), (5_000_000, 0), SOL)
            };
            plan_rest(&pre, PAIR, below).map(|p| (p.price_raw, p.qty_raw))
        };
        // 500 bps under 52.6 is 49.97, under 52.7 50.065, each on its step.
        assert_eq!(at(52_600_000_000, 500), Ok((49_970_000_000, 50_000_000)));
        assert_eq!(at(52_700_000_000, 500), Ok((50_065_000_000, QTY)));
        // `rest-touch`, at the best bid.
        assert_eq!(at(50_000_000_000, 0), Ok((50_000_000_000, 50_000_000)));
        assert_eq!(at(50_005_000_000, 0), Ok((50_005_000_000, QTY)));
        assert_eq!(at(49_900_000_000, 0), Ok((49_900_000_000, 50_000_000)));
    }

    #[test]
    fn a_resting_rung_refuses_before_anything_is_sent() {
        let pre = state((0, 0), (5_000_000, 0), SOL);
        let refusal = |s: &State, below: u32| plan_rest(s, PAIR, below).expect_err("a refusal");
        for counts in [(1, 0), (0, 1)] {
            let resting = State {
                bid_count: counts.0,
                ask_count: counts.1,
                ..pre.clone()
            };
            assert!(refusal(&resting, 500).contains("order counts"));
        }
        for one_sided in [
            State {
                ask_px: None,
                ..pre.clone()
            },
            State {
                bid_px: None,
                ..pre.clone()
            },
        ] {
            assert!(refusal(&one_sided, 500).contains("not two-sided"));
        }
        // The free quote balance, R + A, does not cover the 1.444 it locks.
        let short = state((0, 0), (1_443_999, 0), SOL);
        assert!(refusal(&short, 500).contains("does not cover"));
        let mut exact = state((0, 0), (1_000_000, 0), SOL);
        exact
            .tokens
            .insert(USDC, tok("USDC", 6, (1_000_000, 444_000)));
        assert_eq!(plan_rest(&exact, PAIR, 500), Ok(plan()));
        // Above the notional cap: 0.02 at 237.5, 500 bps under 250, is 4.75.
        let rich = State {
            bid_px: Some(250_000_000_000),
            ask_px: Some(251_000_000_000),
            ..state((0, 0), (50_000_000, 0), SOL)
        };
        assert!(refusal(&rich, 500).contains("above $4"));
        // A bid that is not under the best ask is no order that rests.
        let crossed = State {
            ask_px: Some(76_000_000_000),
            ..pre.clone()
        };
        assert!(refusal(&crossed, 0).contains("not under the best ask"));
        // Nothing is left of the best bid.
        assert!(refusal(&pre, 10_000).contains("not under the best ask"));
    }

    fn args(line: &[&str]) -> anyhow::Result<Args> {
        let mut argv = vec!["drv-exec-live".to_owned()];
        argv.extend(line.iter().map(|a| (*a).to_owned()));
        argv.extend(["--keypair", "k.json", "--out", "o.jsonl"].map(str::to_owned));
        parse_args(&CliArgs::parse(&argv, SUBCOMMANDS, VALUE_FLAGS, &[])?)
    }

    #[test]
    fn each_resting_rung_takes_its_own_flag_within_its_range() {
        let a = args(&["rest-cancel"]).expect("rest-cancel");
        assert_eq!(
            (a.cmd, a.below_bps, a.wait_secs, a.qty),
            (Cmd::RestCancel, 500, 0, None)
        );
        for within in ["200", "800"] {
            let a = args(&["rest-cancel", "--below-bps", within]).expect(within);
            assert_eq!(a.below_bps.to_string(), within);
        }
        let a = args(&["rest-touch"]).expect("rest-touch");
        assert_eq!(
            (a.cmd, a.below_bps, a.wait_secs, a.qty),
            (Cmd::RestTouch, 0, 120, None)
        );
        let a = args(&["rest-touch", "--wait-secs", "30"]).expect("30");
        assert_eq!(a.wait_secs, 30);
        // The other rungs are as they were.
        let a = args(&["ioc-fill"]).expect("ioc-fill");
        assert_eq!((a.cmd, a.below_bps, a.wait_secs), (Cmd::IocFill, 0, 0));
        for refused in [
            &["rest-cancel", "--below-bps", "0"][..],
            &["rest-cancel", "--below-bps", "199"],
            &["rest-cancel", "--below-bps", "801"],
            &["rest-cancel", "--wait-secs", "30"],
            &["rest-cancel", "--qty", "0.02"],
            &["rest-touch", "--wait-secs", "0"],
            &["rest-touch", "--wait-secs", "3601"],
            &["rest-touch", "--below-bps", "5"],
            &["rest-touch", "--qty", "0.02"],
            &["ioc-fill", "--below-bps", "500"],
            &["gate0", "--wait-secs", "5"],
        ] {
            assert!(args(refused).is_err(), "{refused:?}");
        }
    }

    /// An order's quantity is the venue's minimum at the price it is sized
    /// at, on the venue's step, 0.05 up to 50 and 0.02 above; a `--qty`
    /// under it is refused, naming the minimum and the price.
    #[test]
    fn an_order_s_quantity_is_the_venue_s_minimum_at_its_price() {
        let (buy, sell) = (OrderSide::Buy, OrderSide::Sell);
        assert_eq!(order_qty(None, buy, 50_000_000_000), Ok(0.05));
        assert_eq!(order_qty(None, buy, 49_900_000_000), Ok(0.05));
        assert_eq!(order_qty(None, buy, 50_005_000_000), Ok(0.02));
        let why = order_qty(Some(0.02), sell, 50_000_000_000).expect_err("refused");
        assert_eq!(
            why,
            "guard: --qty 0.02 is under the venue's minimum 0.05 at 50"
        );
        assert_eq!(order_qty(Some(0.02), sell, 50_005_000_000), Ok(0.02));
        assert_eq!(order_qty(Some(0.05), sell, 49_900_000_000), Ok(0.05));
        assert_eq!(order_qty(Some(0.05), sell, 50_000_000_000), Ok(0.05));
        // `ioc-nomatch` at a best bid of 52.633: its limit 50.00135 is a bid
        // placed at 50.000, where the minimum is 0.05.
        let limit = price_to_raw(52.633 * NOMATCH_PX_FACTOR);
        assert_eq!(limit, 50_001_350_000);
        assert_eq!(order_qty(None, buy, limit), Ok(0.05));
        assert_eq!(order_qty(None, buy, 50_005_000_000), Ok(0.02));
        // A sell's bound is raised to the step: 49.999 to 50.000, 50.001 to
        // 50.005.
        assert!(order_qty(Some(0.02), sell, 49_999_000_000).is_err());
        assert_eq!(order_qty(Some(0.02), sell, 50_001_000_000), Ok(0.02));
    }

    #[test]
    fn sell_back_takes_up_to_what_a_drv_node_rest_touch_buys_and_a_remainder() {
        for (q, qty) in [("0.02", 0.02), ("0.06", 0.06), ("0.08", 0.08)] {
            let a = args(&["sell-back", "--qty", q]).expect(q);
            assert_eq!((a.cmd, a.qty), (Cmd::SellBack, Some(qty)));
        }
        for refused in [
            &["sell-back"][..],
            &["sell-back", "--qty", "0.019"],
            &["sell-back", "--qty", "0.0801"],
        ] {
            assert!(args(refused).is_err(), "{refused:?}");
        }
    }

    fn report(cid: Option<&str>, status: &str, filled: i64) -> ReportShown {
        ReportShown {
            venue_order_id: VID.to_owned(),
            client_order_id: cid.map(str::to_owned),
            status: status.to_owned(),
            qty: Some(QTY),
            filled: Some(filled),
            price: Some(REST_PX),
        }
    }

    /// The transaction of the order resting whole: its place report for
    /// `QTY`, its new-order report, no fill.
    fn rest_tx() -> TxReports {
        let mut t = tx(&[], 0);
        t.new_order = true;
        if let Some(p) = &mut t.place {
            p.price = REST_PX;
        }
        t
    }

    /// A passing `rest-cancel`: (run, pre, post).
    fn rest_cancel_case() -> (RestCancelRun, State, State) {
        let pre = state((0, 0), (5_000_000, 0), SOL);
        let post = state((0, 0), (5_000_000, 0), SOL - 10_800);
        let resting = State {
            bid_count: 1,
            ..pre.clone()
        };
        let r = RestCancelRun {
            order: run(
                vec![Step::Submitted, Step::Accepted(VID.to_owned())],
                1,
                None,
            ),
            reports: vec![report(Some("O-1"), "ACCEPTED", 0)],
            resting: Some(resting),
            restarted_reports: vec![report(None, "ACCEPTED", 0)],
            cancel: CancelSeen {
                reports: vec![report(None, "CANCELED", 0)],
                steps: Vec::new(),
                signatures: vec!["cancel0".to_owned()],
            },
            times_ns: BTreeMap::from([("submitted", 1), ("accepted", 2)]),
        };
        (r, pre, post)
    }

    fn rest_cancel(r: &RestCancelRun, t: Option<&TxReports>, pre: &State, post: &State) -> Verdict {
        verdict_rest_cancel(r, &plan(), "O-1", t, (pre, post), PAIR)
    }

    fn maker_fill(seq_no: i64, qty: i64) -> Step {
        Step::Filled(FillStep {
            venue_order_id: VID.to_owned(),
            trade_id: format!("0-{seq_no}-M"),
            qty: Some(qty),
            px: Some(REST_PX),
            commission: Some(-56),
            taker: false,
        })
    }

    #[test]
    fn verdict_rest_cancel_wants_the_order_resting_restated_and_cancelled_by_its_report() {
        let (r, pre, post) = rest_cancel_case();
        let t = rest_tx();
        let v = rest_cancel(&r, Some(&t), &pre, &post);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["venue_order_id"], VID);
        assert_eq!(v.facts["price_raw"], REST_PX);
        assert_eq!(v.facts["qty_raw"], QTY);
        assert_eq!(v.facts["updated_price_raw"], Value::Null);
        assert_eq!(v.facts["sol_spent_lamports"], 10_800);
        assert_eq!(v.facts["times_ns"], json!({"submitted": 1, "accepted": 2}));

        // The venue placed it at another price: every report states that one.
        let placed_at = 72_195_000_000;
        let mut repriced = r.clone();
        repriced.order.steps.push(Step::Updated(Some(placed_at)));
        repriced.reports[0].price = Some(placed_at);
        repriced.restarted_reports[0].price = Some(placed_at);
        repriced.cancel.reports[0].price = Some(placed_at);
        let v = rest_cancel(&repriced, Some(&t), &pre, &post);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["updated_price_raw"], placed_at);
        // ... and one that still states the price sent does not pass.
        repriced.restarted_reports[0].price = Some(REST_PX);
        assert!(!rest_cancel(&repriced, Some(&t), &pre, &post).pass());

        let varied = |vary: fn(&mut RestCancelRun)| {
            let mut bad = r.clone();
            vary(&mut bad);
            bad
        };
        for (what, bad) in [
            (
                "a fill",
                varied(|r| r.order.steps.push(maker_fill(41, 1_000))),
            ),
            (
                "cancelled under the first client",
                varied(|r| r.order.steps.push(Step::Canceled(Some(VID.to_owned())))),
            ),
            ("not accepted", varied(|r| r.order.steps.truncate(1))),
            (
                "two transactions",
                varied(|r| r.order.signatures.push("s1".to_owned())),
            ),
            ("no report while it rests", varied(|r| r.reports.clear())),
            (
                "a report with a fill",
                varied(|r| r.reports[0].filled = Some(1)),
            ),
            (
                "a report of another order",
                varied(|r| r.reports[0].venue_order_id = "0-701".to_owned()),
            ),
            (
                "a report under no client order id",
                varied(|r| r.reports[0].client_order_id = None),
            ),
            ("the venue was not read", varied(|r| r.resting = None)),
            (
                "the venue holds an ask",
                varied(|r| r.resting.as_mut().expect("state").ask_count = 1),
            ),
            (
                "the venue holds no bid",
                varied(|r| r.resting.as_mut().expect("state").bid_count = 0),
            ),
            (
                "the new client states nothing",
                varied(|r| r.restarted_reports.clear()),
            ),
            (
                "the new client states another order",
                varied(|r| r.restarted_reports[0].venue_order_id = "0-701".to_owned()),
            ),
            (
                "the new client names an order of the node",
                varied(|r| r.restarted_reports[0].client_order_id = Some("O-1".to_owned())),
            ),
            (
                "no report of the cancel",
                varied(|r| r.cancel.reports.clear()),
            ),
            (
                "the cancel's report is not CANCELED",
                varied(|r| r.cancel.reports[0].status = "ACCEPTED".to_owned()),
            ),
            (
                "the cancel's report carries a fill",
                varied(|r| r.cancel.reports[0].filled = Some(1)),
            ),
            (
                "the cancel was rejected",
                varied(|r| {
                    let reason = "DERIVERSE_EXPIRED".to_owned();
                    r.cancel.steps.push(Step::CancelRejected(reason));
                }),
            ),
            (
                "no cancel transaction",
                varied(|r| r.cancel.signatures.clear()),
            ),
        ] {
            assert!(!rest_cancel(&bad, Some(&t), &pre, &post).pass(), "{what}");
        }

        // The order's transaction: read, its place report, its new-order
        // report, no fill.
        let mut no_new_order = t.clone();
        no_new_order.new_order = false;
        let mut other_order = t.clone();
        other_order.place.as_mut().expect("place").order_id = 701;
        let mut filled = t.clone();
        filled.fills.push(Fill {
            seq_no: 41,
            qty: 1_000,
            crncy: 72,
            price: REST_PX,
        });
        assert!(!rest_cancel(&r, None, &pre, &post).pass());
        for bad in [&no_new_order, &other_order, &filled] {
            assert!(!rest_cancel(&r, Some(bad), &pre, &post).pass(), "{bad:?}");
        }

        // Post-state: nothing rests, no balance moved.
        let still_resting = State {
            bid_count: 1,
            ..post.clone()
        };
        let usdc_moved = state((0, 0), (4_999_999, 0), SOL);
        let wsol_moved = state((1, 0), (5_000_000, 0), SOL);
        for bad in [&still_resting, &usdc_moved, &wsol_moved] {
            assert!(!rest_cancel(&r, Some(&t), &pre, bad).pass(), "{bad:?}");
        }
    }

    /// A passing `rest-touch`: a maker fill of half the order, then the
    /// rest cancelled: (run, pre, post).
    fn rest_touch_case() -> (RestTouchRun, State, State) {
        let pre = state((0, 0), (5_000_000, 0), SOL);
        // 0.01 bought at 72.2: 0.722 USDC paid, 56 raw of rebate.
        let post = state((0, 10_000_000), (5_000_000 - 722_000 + 56, 0), SOL - 10_800);
        let r = RestTouchRun {
            order: run(
                vec![
                    Step::Submitted,
                    Step::Accepted(VID.to_owned()),
                    maker_fill(41, 10_000_000),
                    Step::Canceled(Some(VID.to_owned())),
                ],
                1,
                None,
            ),
            waited_secs: 120,
            reports: Vec::new(),
            cancel_sent: true,
            cancel_signatures: vec!["cancel0".to_owned()],
            event_slot: Some(1_010),
            fill_tx: Some(("fill0".to_owned(), 1_007)),
            times_ns: BTreeMap::new(),
        };
        (r, pre, post)
    }

    /// At the client's default `market_slippage_bps`, 50.
    fn rest_touch(r: &RestTouchRun, pre: &State, post: &State) -> Verdict {
        verdict_rest_touch(r, &plan(), Some(&rest_tx()), (pre, post), PAIR, 50)
    }

    #[test]
    fn verdict_rest_touch_wants_maker_fills_at_the_order_s_price_and_the_rest_cancelled() {
        let (r, pre, post) = rest_touch_case();
        let v = rest_touch(&r, &pre, &post);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["venue_order_id"], VID);
        assert_eq!(v.facts["filled_qty_raw"], 10_000_000);
        assert_eq!(v.facts["cancel_form"], "order_canceled");
        assert_eq!(v.facts["fill_form"], "order_filled");
        // Half the minimum quantity: no order of it is one the venue takes.
        assert_eq!(
            v.facts["sell_back"],
            "under the venue's minimum: stays in the wallet"
        );
        assert_eq!(v.facts["fills"][0]["trade_id"], "0-41-M");
        assert_eq!(v.facts["fills"][0]["commission"], -56);
        assert_eq!(v.facts["usdc_delta_raw"], -721_944);
        assert_eq!(v.facts["fill_tx"], json!(["fill0", 1_007]));
        assert_eq!(v.facts["fill_delay_slots"], 3);
        assert_eq!(v.facts["waited_secs"], 120);

        // No fill inside the wait: no failure, and the cancel is checked.
        let mut untouched = r.clone();
        untouched.order.steps.remove(2);
        untouched.event_slot = None;
        untouched.fill_tx = None;
        let unmoved = state((0, 0), (5_000_000, 0), SOL - 10_800);
        let v = rest_touch(&untouched, &pre, &unmoved);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["fills"], "no fill");
        assert_eq!(v.facts["filled_qty_raw"], 0);
        assert_eq!(v.facts["fill_form"], "none");
        assert_eq!(v.facts["sell_back"], "nothing bought");
        assert_eq!(v.facts["fill_delay_slots"], Value::Null);
        let mut not_cancelled = untouched.clone();
        not_cancelled.order.steps.pop();
        assert!(!rest_touch(&not_cancelled, &pre, &unmoved).pass());
        let resting = State {
            bid_count: 1,
            ..unmoved.clone()
        };
        assert!(!rest_touch(&untouched, &pre, &resting).pass());

        // Filled whole: nothing is left to cancel.
        let (whole, _, bought) = filled_whole_case();
        let v = rest_touch(&whole, &pre, &bought);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["cancel_form"], "none: filled whole");
        assert_eq!(v.facts["sell_back"], "sell-back --qty 0.02");
        // The post-state's book prices the sell: at a best bid of 49.70 the
        // 0.02 bought is under the minimum at the bound, 49.4515.
        let low = State {
            bid_px: Some(49_700_000_000),
            ask_px: Some(49_800_000_000),
            ..bought.clone()
        };
        let v = rest_touch(&whole, &pre, &low);
        assert_eq!(
            v.facts["sell_back"],
            "under the venue's minimum: stays in the wallet"
        );
        let varied = |vary: fn(&mut RestTouchRun)| {
            let mut bad = r.clone();
            vary(&mut bad);
            bad
        };
        let with_fill = |vary: fn(&mut FillStep)| {
            let mut bad = r.clone();
            if let Step::Filled(f) = &mut bad.order.steps[2] {
                vary(f);
            }
            bad
        };
        for (what, bad) in [
            ("a taker fill", with_fill(|f| f.taker = true)),
            (
                "a fill at another price",
                with_fill(|f| f.px = Some(REST_PX - 5_000_000)),
            ),
            (
                "a fill of another order",
                with_fill(|f| f.venue_order_id = "0-701".to_owned()),
            ),
            (
                "a trade id that is no maker fill's",
                with_fill(|f| f.trade_id = "0-41".to_owned()),
            ),
            (
                "more filled than the wallet received",
                with_fill(|f| f.qty = Some(10_000_001)),
            ),
            (
                "the cancel was rejected",
                varied(|r| {
                    let reason = "DERIVERSE_EXPIRED".to_owned();
                    *r.order.steps.last_mut().expect("step") = Step::CancelRejected(reason);
                }),
            ),
            (
                "not resting, and not filled whole",
                varied(|r| {
                    let reason = DERIVERSE_NOT_RESTING.to_owned();
                    *r.order.steps.last_mut().expect("step") = Step::CancelRejected(reason);
                }),
            ),
            (
                "open, and no cancel sent",
                varied(|r| {
                    r.order.steps.pop();
                    r.cancel_sent = false;
                    r.cancel_signatures.clear();
                }),
            ),
            (
                "cancelled, and no cancel sent",
                varied(|r| {
                    r.cancel_sent = false;
                    r.cancel_signatures.clear();
                }),
            ),
            (
                "a cancel event and a cancel report",
                varied(|r| {
                    r.reports = vec![(4, report(Some("O-1"), "CANCELED", 10_000_000))];
                }),
            ),
            (
                "no cancel transaction",
                varied(|r| r.cancel_signatures.clear()),
            ),
            (
                "two submit transactions",
                varied(|r| r.order.signatures.push("s1".to_owned())),
            ),
            ("not accepted", varied(|r| r.order.steps.truncate(1))),
            (
                "a fill after the cancel",
                varied(|r| r.order.steps.push(maker_fill(43, 1_000))),
            ),
        ] {
            assert!(!rest_touch(&bad, &pre, &post).pass(), "{what}");
        }
        // The WSOL total moved by another amount than was filled.
        let short = state((0, 9_999_999), (4_278_056, 0), SOL);
        assert!(!rest_touch(&r, &pre, &short).pass());
        // More filled than the order's quantity.
        let mut over = whole.clone();
        over.order.steps.push(maker_fill(43, 1));
        let over_bought = state((0, i128::from(QTY) + 1), (3_556_112, 0), SOL);
        assert!(!rest_touch(&over, &pre, &over_bought).pass());
    }

    #[test]
    fn a_failed_run_says_what_still_rests_and_the_command_that_removes_it() {
        let key = Path::new("/w/key.json");
        let left = |resting, mass_cancel: &str| Left {
            resting,
            mass_cancel: mass_cancel.to_owned(),
        };
        // Nothing rests after the mass cancel: stated, and no failure more.
        let mut v = Verdict::default();
        left_resting(&mut v, &left(Ok(Vec::new()), "asked"), key, Some(VID));
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["mass_cancel"], "asked");
        assert_eq!(v.facts["still_resting"], json!([]));
        assert_eq!(v.facts["remove_with"], json!([]));

        // A bid and an ask still rest: each with its command.
        let orders = vec![
            RestingOrder {
                order_id: 700,
                side: 0,
                remaining: QTY,
                price: REST_PX,
            },
            RestingOrder {
                order_id: 701,
                side: 1,
                remaining: 5,
                price: 80_000_000_000,
            },
        ];
        let bid = "drv-spot-order cancel --keypair /w/key.json --instr 0 --side bid --order-id 700";
        let ask = "drv-spot-order cancel --keypair /w/key.json --instr 0 --side ask --order-id 701";
        let mut v = Verdict::default();
        left_resting(&mut v, &left(Ok(orders), "asked"), key, Some(VID));
        assert_eq!(v.failures.len(), 1, "{:?}", v.failures);
        assert!(v.failures[0].contains("2 order(s) still rest"));
        assert!(v.failures[0].contains(bid) && v.failures[0].contains(ask));
        assert_eq!(v.facts["remove_with"], json!([bid, ask]));
        assert_eq!(
            v.facts["still_resting"][0],
            json!({"order_id": 700, "side": "bid", "remaining_raw": QTY, "price_raw": REST_PX})
        );
        assert_eq!(v.facts["still_resting"][1]["side"], "ask");

        // The venue cannot be read: the order the run saw accepted is named.
        let unread = || left(Err("rpc down".to_owned()), "not asked: rpc down");
        let mut v = Verdict::default();
        left_resting(&mut v, &unread(), key, Some(VID));
        assert_eq!(v.failures.len(), 1, "{:?}", v.failures);
        assert!(v.failures[0].contains("could not be read (rpc down)"));
        assert!(v.failures[0].contains(bid), "{}", v.failures[0]);
        assert_eq!(v.facts["still_resting"], Value::Null);
        assert_eq!(v.facts["remove_with"], json!([bid]));
        // ... and with none seen accepted, where to look.
        let mut v = Verdict::default();
        left_resting(&mut v, &unread(), key, None);
        assert_eq!(v.failures.len(), 1, "{:?}", v.failures);
        assert!(v.failures[0].contains("drv-exec-live gate0"));
        assert_eq!(v.facts["remove_with"], json!([]));
    }

    #[test]
    fn a_maker_fill_s_transaction_is_found_by_its_fill_line() {
        use base64::Engine as _;
        use deriverse_nt::common::consts::PROGRAM_ID;
        use drv_models::log::{log_type, SpotFillOrderReport};

        assert_eq!(maker_seq_no("0-5001-M"), Some(5_001));
        for no_maker in ["0-5001", "5001-M", "0-x-M", ""] {
            assert_eq!(maker_seq_no(no_maker), None, "{no_maker}");
        }
        let fill = SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            order_id: 700,
            seq_no: 5_001,
            ..Default::default()
        };
        let line = base64::engine::general_purpose::STANDARD.encode(bytemuck::bytes_of(&fill));
        let logs = vec![
            format!("Program {PROGRAM_ID} invoke [1]"),
            format!("Program data: {line}"),
            format!("Program {PROGRAM_ID} success"),
        ];
        assert!(holds_fill(&logs, PROGRAM_ID, 700, 5_001));
        assert!(!holds_fill(&logs, PROGRAM_ID, 701, 5_001));
        assert!(!holds_fill(&logs, PROGRAM_ID, 700, 5_002));
        // The same line outside the venue program's invocation is no report.
        assert!(!holds_fill(&logs[1..2], PROGRAM_ID, 700, 5_001));
    }

    fn said(v: &Verdict, text: &str) -> bool {
        v.failures.iter().any(|f| f.contains(text))
    }

    /// `rest_touch_case` with the order filled whole by one maker fill and
    /// no cancel sent: (run, pre, post).
    fn filled_whole_case() -> (RestTouchRun, State, State) {
        let (mut r, pre, _) = rest_touch_case();
        r.order.steps = vec![
            Step::Submitted,
            Step::Accepted(VID.to_owned()),
            maker_fill(41, QTY),
        ];
        r.cancel_sent = false;
        r.cancel_signatures.clear();
        let bought = state((0, QTY.into()), (3_556_112, 0), SOL - 5_400);
        (r, pre, bought)
    }

    /// The venue refused the cancel because a taker filled the order whole
    /// first (its error 175). The fill's `OrderFilled` may reach the rung
    /// before the refusal, or after it, by the scan: both pass.
    #[test]
    fn verdict_rest_touch_takes_a_cancel_refused_as_not_resting_and_a_late_order_filled() {
        let (whole, pre, bought) = filled_whole_case();
        let not_resting = Step::CancelRejected(DERIVERSE_NOT_RESTING.to_owned());
        for fill_first in [true, false] {
            let mut raced = whole.clone();
            raced.order.steps.push(not_resting.clone());
            if !fill_first {
                raced.order.steps.swap(2, 3);
            }
            raced.cancel_sent = true;
            raced.cancel_signatures = vec!["cancel0".to_owned()];
            let v = rest_touch(&raced, &pre, &bought);
            assert!(v.pass(), "{fill_first}: {:?}", v.failures);
            assert_eq!(v.facts["cancel_form"], "rejected: filled whole first");
            assert_eq!(v.facts["fill_form"], "order_filled");
            assert_eq!(v.facts["sell_back"], "sell-back --qty 0.02");
        }
    }

    /// The fill came as a re-base's status report (no hint, and a scan that
    /// could not read its transaction), then the cancel as its event.
    #[test]
    fn verdict_rest_touch_counts_a_fill_stated_by_a_re_base_s_report_before_the_cancel() {
        let (r, pre, _) = rest_touch_case();
        let re_based = |filled: i64| report(Some("O-1"), "PARTIALLY_FILLED", filled);
        // 0.005 bought.
        let half = state((0, 5_000_000), (4_639_000, 0), SOL - 10_800);
        let mut by_re_base = r.clone();
        by_re_base.order.steps.remove(2);
        by_re_base.reports = vec![(2, re_based(5_000_000))];
        let v = rest_touch(&by_re_base, &pre, &half);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["cancel_form"], "order_canceled");
        assert_eq!(v.facts["fill_form"], "status_report");
        assert_eq!(v.facts["filled_qty_raw"], 5_000_000);
        // A report states everything filled so far; a fill after it adds.
        let more = state((0, 8_000_000), (4_422_400, 0), SOL - 10_800);
        let mut then_a_fill = r.clone();
        then_a_fill.order.steps[2] = maker_fill(41, 3_000_000);
        then_a_fill.reports = vec![(2, re_based(5_000_000))];
        let v = rest_touch(&then_a_fill, &pre, &more);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["fill_form"], "order_filled and status_report");
        assert_eq!(v.facts["filled_qty_raw"], 8_000_000);
        // ... and one after a fill holds that fill.
        let mut fill_then_report = then_a_fill.clone();
        fill_then_report.reports = vec![(3, re_based(8_000_000))];
        let v = rest_touch(&fill_then_report, &pre, &more);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["filled_qty_raw"], 8_000_000);
        // The client stated more than the wallet received: a failure, and
        // not the one of a fill it did not report.
        let unmoved = state((0, 0), (5_000_000, 0), SOL - 10_800);
        let v = rest_touch(&by_re_base, &pre, &unmoved);
        assert!(!v.pass());
        assert!(
            !said(&v, "a fill the client did not report"),
            "{:?}",
            v.failures
        );
    }

    /// The cancel's line left less than the client held: its `CANCELED`
    /// report carries the fill, and no `OrderCanceled` follows.
    #[test]
    fn verdict_rest_touch_counts_the_fill_the_cancel_s_canceled_report_carries() {
        let (r, pre, post) = rest_touch_case();
        let mut by_report = r.clone();
        by_report.order.steps.truncate(2);
        by_report.reports = vec![(2, report(Some("O-1"), "CANCELED", 10_000_000))];
        let v = rest_touch(&by_report, &pre, &post);
        assert!(v.pass(), "{:?}", v.failures);
        assert_eq!(v.facts["cancel_form"], "status_report");
        assert_eq!(v.facts["filled_qty_raw"], 10_000_000);
        assert_eq!(v.facts["fills"], "no fill");
        assert_eq!(v.facts["fill_form"], "status_report");
    }

    /// The asset's and the quote's decimals of instrument 0.
    const DECS: (u32, u32) = (9, 6);

    fn o1() -> ClientOrderId {
        ClientOrderId::from("O-1")
    }

    /// The client's maker `OrderFilled` of `O-1` that `maker_fill(seq_no,
    /// qty)` shows, and the `FillReport` the client records of it.
    fn filled(seq_no: i64, qty: i64) -> (OrderEventAny, FillReport) {
        let instrument_id = InstrumentId::from("SOL-USDC.DERIVERSE");
        let account_id = AccountId::from("DERIVERSE-001");
        let vid = VenueOrderId::from(VID);
        let trade_id = TradeId::new(format!("0-{seq_no}-M"));
        let last_qty = Quantity::from(decimal(qty.into(), 9, 9).as_str());
        let px_decs = u32::from(PRICE_PRECISION);
        let last_px = Price::from(decimal(REST_PX.into(), px_decs, px_decs).as_str());
        let rebate: Money = "-0.000056 USDC".parse().expect("money");
        let ts = UnixNanos::default();
        let event = OrderFilled::new(
            TraderId::from("TESTER-001"),
            StrategyId::from(STRATEGY),
            instrument_id,
            o1(),
            vid,
            account_id,
            trade_id,
            OrderSide::Buy,
            OrderType::Limit,
            last_qty,
            last_px,
            rebate.currency,
            LiquiditySide::Maker,
            UUID4::new(),
            ts,
            ts,
            false,
            None,
            Some(rebate),
            None,
        );
        let report = FillReport::new(
            account_id,
            instrument_id,
            vid,
            trade_id,
            OrderSide::Buy,
            last_qty,
            last_px,
            rebate,
            LiquiditySide::Maker,
            Some(o1()),
            None,
            ts,
            ts,
            None,
        );
        (OrderEventAny::Filled(event), report)
    }

    /// The client's status report of `O-1` that `report(Some("O-1"), status,
    /// filled)` shows, with `fills` as `OrderWithFills`, else alone.
    fn sent_report(status: OrderStatus, filled: i64, fills: Vec<FillReport>) -> ExecutionEvent {
        let ts = UnixNanos::default();
        let qty = |raw: i64| Quantity::from(decimal(raw.into(), 9, 9).as_str());
        let px_decs = u32::from(PRICE_PRECISION);
        let report = OrderStatusReport::new(
            AccountId::from("DERIVERSE-001"),
            InstrumentId::from("SOL-USDC.DERIVERSE"),
            Some(o1()),
            VenueOrderId::from(VID),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            status,
            qty(QTY),
            qty(filled),
            ts,
            ts,
            ts,
            None,
        )
        .with_price(Price::from(
            decimal(REST_PX.into(), px_decs, px_decs).as_str(),
        ));
        ExecutionEvent::Report(if fills.is_empty() {
            ExecutionReport::Order(Box::new(report))
        } else {
            ExecutionReport::OrderWithFills(Box::new(report), fills)
        })
    }

    /// `O-1` accepted, then `events` as the client sent them.
    fn watched(events: &[ExecutionEvent]) -> Watched {
        let mut seen = Watched {
            steps: vec![Step::Submitted, Step::Accepted(VID.to_owned())],
            reports: Vec::new(),
        };
        for ev in events {
            seen.note(ev, o1(), DECS);
        }
        seen
    }

    /// A status report the client sends after an `OrderFilled` of the order
    /// carries that fill's `FillReport` (`OrderWithFills`). The rung keeps
    /// it as the report it is, after the steps that came before it, and
    /// takes none of its fills as a step: each was noted by its event. What
    /// the client stated filled is then what it is for the report alone.
    #[test]
    fn a_report_that_repeats_the_order_s_fills_is_kept_once_as_its_report() {
        let (event, fill) = filled(41, 5_000_000);
        let stated = |seen: &Watched| {
            let s = stated_filled(&seen.steps, &seen.reports, VID);
            (s.total, s.by_events, s.by_reports)
        };
        for fills in [vec![fill], Vec::new()] {
            let sent = sent_report(OrderStatus::PartiallyFilled, 8_000_000, fills);
            let seen = watched(&[ExecutionEvent::Order(event.clone()), sent]);
            assert_eq!(seen.steps[2..], [maker_fill(41, 5_000_000)]);
            assert_eq!(
                seen.reports,
                [(3, report(Some("O-1"), "PARTIALLY_FILLED", 8_000_000))]
            );
            assert_eq!(stated(&seen), (8_000_000, 5_000_000, 3_000_000));
        }
    }

    /// `rest-touch` with a fill of 0.005 by its `OrderFilled`, and 0.005 more
    /// that the client found by its own read, stated in a report that
    /// carries the first fill: the cancel's `CANCELED` report in its event's
    /// place, or a re-base's report and then `OrderCanceled`. 0.01 stated,
    /// as the wallet received, by an event and a report.
    #[test]
    fn verdict_rest_touch_counts_a_report_that_carries_the_order_s_fills_once() {
        let (r, pre, post) = rest_touch_case();
        let (event, fill) = filled(41, 5_000_000);
        let read = |status: OrderStatus| {
            let sent = sent_report(status, 10_000_000, vec![fill.clone()]);
            let mut seen = watched(&[ExecutionEvent::Order(event.clone()), sent]);
            if status == OrderStatus::PartiallyFilled {
                seen.steps.push(Step::Canceled(Some(VID.to_owned())));
            }
            let answered = seen.cancel_answered(VID);
            let mut run = r.clone();
            run.order.steps = seen.steps;
            run.reports = seen.reports;
            let v = rest_touch(&run, &pre, &post);
            let fact = |name: &str| v.facts.get(name).cloned();
            (
                answered,
                v.failures.clone(),
                fact("cancel_form"),
                fact("filled_qty_raw"),
                fact("fill_form"),
            )
        };
        for (status, cancel_form) in [
            (OrderStatus::Canceled, "status_report"),
            (OrderStatus::PartiallyFilled, "order_canceled"),
        ] {
            assert_eq!(
                read(status),
                (
                    true,
                    Vec::<String>::new(),
                    Some(json!(cancel_form)),
                    Some(json!(10_000_000)),
                    Some(json!("order_filled and status_report"))
                ),
                "{cancel_form}"
            );
        }
    }

    /// The wallet's total moved and the client stated nothing, by an event
    /// or by a report: the run fails, and says which failure it is.
    #[test]
    fn verdict_rest_touch_fails_a_fill_the_client_did_not_report() {
        let (r, pre, _) = rest_touch_case();
        // The order was cancelled; the wallet holds 0.005 more.
        let half = state((0, 5_000_000), (4_639_000, 0), SOL - 10_800);
        let mut untouched = r.clone();
        untouched.order.steps.remove(2);
        let v = rest_touch(&untouched, &pre, &half);
        assert!(!v.pass());
        assert!(
            said(&v, "a fill the client did not report"),
            "{:?}",
            v.failures
        );
        // The cancel was refused as not resting, by the venue or by the
        // client, whose table had dropped the order with no event; no fill
        // was stated by the end of the watch, and the wallet holds the
        // whole order.
        let (whole, pre, bought) = filled_whole_case();
        let reason = DERIVERSE_NOT_RESTING.to_owned();
        for refusal in [
            Step::CancelRejected(reason.clone()),
            Step::CancelDenied(reason.clone()),
        ] {
            let mut unreported = whole.clone();
            unreported.order.steps[2] = refusal.clone();
            unreported.cancel_sent = true;
            // A denial is the client's own: no transaction was signed.
            if matches!(refusal, Step::CancelRejected(_)) {
                unreported.cancel_signatures = vec!["cancel0".to_owned()];
            }
            let v = rest_touch(&unreported, &pre, &bought);
            assert!(!v.pass());
            assert!(
                said(&v, "a fill the client did not report"),
                "{refusal:?}: {:?}",
                v.failures
            );
        }
    }

    #[test]
    fn a_resting_rung_waits_for_the_accept_a_fill_and_the_cancel_s_answer() {
        let mut seen = Watched::default();
        assert_eq!(
            (seen.accepted(), seen.fills(), seen.ended()),
            (None, 0, false)
        );
        assert!(!seen.cancel_answered(VID));
        seen.steps = vec![Step::Submitted, Step::Accepted(VID.to_owned())];
        assert_eq!(
            (seen.accepted(), seen.fills(), seen.ended()),
            (Some(VID), 0, false)
        );
        seen.steps.push(maker_fill(41, 5));
        assert_eq!((seen.fills(), seen.ended()), (1, false));
        assert!(!seen.cancel_answered(VID));
        // A cancel is answered by the order's event, by its refusal, or by
        // the order's `CANCELED` report; no other report answers it.
        for answer in [
            Step::Canceled(Some(VID.to_owned())),
            Step::CancelRejected("x".to_owned()),
            Step::CancelDenied("x".to_owned()),
        ] {
            let mut answered = seen.clone();
            answered.steps.push(answer);
            assert!(answered.cancel_answered(VID), "{:?}", answered.steps);
        }
        let mut reported = seen.clone();
        reported.reports = vec![(3, report(None, "ACCEPTED", 0))];
        assert!(!reported.cancel_answered(VID));
        reported.reports.push((3, report(None, "CANCELED", 0)));
        assert_eq!(reported.reports().len(), 2);
        assert!(reported.cancel_answered(VID));
        assert!(!reported.cancel_answered("0-701"));
        // An order that never rested has ended.
        for end in [
            Step::Denied("x".to_owned()),
            rejected("x"),
            Step::Canceled(None),
        ] {
            let ended = Watched {
                steps: vec![Step::Submitted, end],
                reports: Vec::new(),
            };
            assert!(ended.ended(), "{:?}", ended.steps);
        }
    }

    #[test]
    fn what_the_client_stated_filled_is_read_in_the_order_it_came() {
        let partly = |filled: i64| report(Some("O-1"), "PARTIALLY_FILLED", filled);
        let stated = |steps: &[Step], reports: &[(usize, ReportShown)]| {
            let s = stated_filled(steps, reports, VID);
            (s.total, s.by_events, s.by_reports)
        };
        let accepted = vec![Step::Submitted, Step::Accepted(VID.to_owned())];
        assert_eq!(stated(&accepted, &[]), (0, 0, 0));
        // Fills add up.
        let two = [accepted.clone(), vec![maker_fill(41, 3), maker_fill(42, 4)]].concat();
        assert_eq!(stated(&two, &[]), (7, 7, 0));
        // A report states everything filled so far: one that came after the
        // first fill holds it, and the second fill adds.
        assert_eq!(stated(&two, &[(3, partly(5))]), (9, 7, 2));
        // One that came before any fill: both fills add.
        assert_eq!(stated(&two, &[(2, partly(5))]), (12, 7, 5));
        // One that came after both and states no more than they did.
        assert_eq!(stated(&two, &[(4, partly(7))]), (7, 7, 0));
        // Two reports: the later states the whole.
        assert_eq!(
            stated(&accepted, &[(2, partly(5)), (2, partly(8))]),
            (8, 0, 8)
        );
        // A report of another order states nothing of this one.
        let mut other = partly(5);
        other.venue_order_id = "0-701".to_owned();
        assert_eq!(stated(&two, &[(2, other)]), (7, 7, 0));
        for (s, form) in [
            ((0, 0), "none"),
            ((7, 0), "order_filled"),
            ((0, 5), "status_report"),
            ((7, 2), "order_filled and status_report"),
        ] {
            let s = Stated {
                total: s.0 + s.1,
                by_events: s.0,
                by_reports: s.1,
            };
            assert_eq!(fill_form(&s), form);
        }
    }

    #[test]
    fn a_rung_keeps_watching_while_a_fill_is_not_stated() {
        let whole = i128::from(QTY);
        let accepted = vec![Step::Submitted, Step::Accepted(VID.to_owned())];
        let not_resting = Step::CancelRejected(DERIVERSE_NOT_RESTING.to_owned());
        let refused = [accepted.clone(), vec![not_resting.clone()]].concat();
        // The cancel was refused as not resting: the order left the book by
        // a fill, and the client has stated none yet.
        assert!(unexplained(&refused, &[], VID, whole, 0));
        // ... until it states the whole of it, by an event or by a report.
        let late = [refused.clone(), vec![maker_fill(41, QTY)]].concat();
        assert!(!unexplained(&late, &[], VID, whole, whole));
        let filled = report(Some("O-1"), "FILLED", QTY);
        assert!(!unexplained(&refused, &[(3, filled)], VID, whole, whole));
        let part = [refused.clone(), vec![maker_fill(41, QTY - 1)]].concat();
        assert!(unexplained(&part, &[], VID, whole, whole));
        // The same when the client denied the cancel: its table held no
        // entry of the order any more.
        let denied = Step::CancelDenied(DERIVERSE_NOT_RESTING.to_owned());
        let denied = [accepted.clone(), vec![denied]].concat();
        assert!(unexplained(&denied, &[], VID, whole, 0));
        // Refused for another reason: nothing says a fill is owed.
        let expired = Step::CancelRejected("DERIVERSE_EXPIRED".to_owned());
        let other = [accepted.clone(), vec![expired]].concat();
        assert!(!unexplained(&other, &[], VID, whole, 0));

        // The wallet is up by more than the client stated.
        let canceled = [accepted.clone(), vec![Step::Canceled(Some(VID.to_owned()))]].concat();
        assert!(!unexplained(&canceled, &[], VID, whole, 0));
        assert!(unexplained(&canceled, &[], VID, whole, 5));
        let partly = report(Some("O-1"), "PARTIALLY_FILLED", 5);
        assert!(!unexplained(&canceled, &[(2, partly)], VID, whole, 5));
        let by_event = [accepted.clone(), vec![maker_fill(41, 5)]].concat();
        assert!(!unexplained(&by_event, &[], VID, whole, 5));
        assert!(unexplained(&by_event, &[], VID, whole, 6));

        // The bound: two order-state intervals (0 is read as 1) and a margin.
        assert_eq!(fill_bound(5), Duration::from_secs(15));
        assert_eq!(fill_bound(1), Duration::from_secs(7));
        assert_eq!(fill_bound(0), Duration::from_secs(7));
        assert!(fill_bound(u64::MAX) >= Duration::from_secs(u64::MAX / 2));
    }

    /// What a rung bought is sold with the `sell-back` command its guard
    /// takes: not under the venue's minimum at the MARKET SELL's bound over
    /// the book; else it stays in the wallet.
    #[test]
    fn what_a_rung_bought_is_sold_with_sell_back_or_stays_in_the_wallet() {
        let bound = |bid, ask| market_price_raw(Some(bid), Some(ask), OrderSide::Sell, 50);
        let stays = "under the venue's minimum: stays in the wallet";
        // A best bid of 52.0: the bound 51.74 is above 50, the minimum 0.02.
        let high = bound(52_000_000_000, 52_100_000_000);
        for (filled, says) in [
            (0, "nothing bought"),
            (1, stays),
            (19_999_999, stays),
            (20_000_000, "sell-back --qty 0.02"),
            (25_000_000, "sell-back --qty 0.025"),
            (30_000_000, "sell-back --qty 0.03"),
            (79_999_999, "sell-back --qty 0.079999999"),
            (80_000_000, "sell-back --qty 0.08"),
            (80_000_001, "above what sell-back takes"),
        ] {
            assert_eq!(sell_back_fact(filled, 9, high), says, "{filled}");
        }
        // A best bid of 49.70 and ask of 49.80: the bound 49.4515 is under
        // 50, the minimum 0.05, and `sell-back --qty 0.02` is refused there.
        let low = bound(49_700_000_000, 49_800_000_000);
        assert_eq!(low, Some(49_451_500_000));
        let at = low.expect("a bound");
        assert!(order_qty(Some(0.02), OrderSide::Sell, at).is_err());
        assert_eq!(sell_back_fact(20_000_000, 9, low), stays);
        assert_eq!(sell_back_fact(49_999_999, 9, low), stays);
        assert_eq!(sell_back_fact(50_000_000, 9, low), "sell-back --qty 0.05");
        // No two-sided book: no bound to take the minimum at.
        assert_eq!(
            sell_back_fact(20_000_000, 9, None),
            "no two-sided book: the minimum at the sell's price is not known"
        );
    }

    #[test]
    fn a_resting_order_s_events_are_read_by_their_shape() {
        let accepted = vec![Step::Submitted, Step::Accepted(VID.to_owned())];
        let r = rested(&accepted).expect("shape");
        assert_eq!(
            (
                r.vid,
                r.updated,
                r.fills.len(),
                r.canceled,
                r.cancel_refused
            ),
            (VID, None, 0, false, None)
        );
        // A cancel refused, by the venue or by the client.
        for refusal in [
            Step::CancelRejected("x".to_owned()),
            Step::CancelDenied("x".to_owned()),
        ] {
            let refused = [accepted.clone(), vec![refusal]].concat();
            let r = rested(&refused).expect("shape");
            assert_eq!((r.canceled, r.cancel_refused), (false, Some("x")));
        }
        let mut all = accepted.clone();
        all.extend([
            Step::Updated(Some(REST_PX)),
            maker_fill(41, 5),
            maker_fill(42, 6),
            Step::Canceled(Some(VID.to_owned())),
        ]);
        let r = rested(&all).expect("shape");
        assert_eq!(
            (r.updated, r.fills.len(), r.canceled),
            (Some(REST_PX), 2, true)
        );
        for no_shape in [
            vec![Step::Submitted],
            vec![Step::Submitted, rejected("x")],
            // An update whose price is no raw price.
            [accepted.clone(), vec![Step::Updated(None)]].concat(),
            // A cancel of another order, and one with no venue order id.
            [
                accepted.clone(),
                vec![Step::Canceled(Some("0-701".to_owned()))],
            ]
            .concat(),
            [accepted.clone(), vec![Step::Canceled(None)]].concat(),
            // Two refusals of a cancel.
            [
                accepted.clone(),
                vec![
                    Step::CancelDenied("x".to_owned()),
                    Step::CancelRejected("y".to_owned()),
                ],
            ]
            .concat(),
            // A fill after the cancel.
            [all.clone(), vec![maker_fill(43, 1)]].concat(),
        ] {
            assert_eq!(rested(&no_shape), None, "{no_shape:?}");
        }
    }
}
