//! One `LiveNode` at its default config around the Deriverse data and
//! execution clients, and one strategy that sends one order on the first
//! quote. Mainnet `WSOL-USDC.DERIVERSE`; at most one order per run
//! (`rest-replace` two, `rest-ladder` its lists), and the two IOC commands
//! and `rest-touch` spend real funds.
//!
//!   cargo run --release --example drv-node --
//!       <ioc-nomatch|ioc-fill|post-only|rest-cancel|rest-mass-cancel|rest-touch|rest-replace|
//!        rest-ladder>
//!       --keypair <path> [--below-bps <b>] [--wait-secs <s>] [--qty <q>]
//!       [--ladder-a <file> --ladder-b <file>]
//!       [--rpc-url <url>] [--ws-url <url>] [--api-key-file <path>]
//!
//! `MIN(p)` is the venue's minimum quantity of an order sent at price p,
//! taken at the price the venue places it at, a BUY's floored to the price
//! step and a SELL's raised to it (`instr0_min_qty_on_step_raw`: 0.05 at 50
//! USDC or less, 0.02 above): the quantity of each order but
//! `rest-ladder`'s, and `rest-touch`'s when `--qty` is given.
//!
//! | Command | Order | Passes on |
//! |---|---|---|
//! | `ioc-nomatch` | LIMIT IOC BUY `MIN(p)` at p = best bid × 0.95 | `Submitted`, `Canceled`, or `Submitted`, `Accepted`, `Canceled`; nothing filled |
//! | `ioc-fill` | LIMIT IOC BUY `MIN(p)` at p = best ask × 1.01 | `Submitted`, `Accepted`, `Filled` × k ≥ 1; the cached order `FILLED` for `MIN(p)` |
//! | `post-only` | LIMIT IOC BUY `MIN(p)`, post-only, at p = best bid × 0.95 | `Denied(UNSUPPORTED_POST_ONLY)` alone, in `on_order_denied`; nothing sent |
//! | `rest-cancel` | LIMIT GTC post-only BUY `MIN(p)` at p, `--below-bps b` under the best bid (default 500, `200 ≤ b ≤ 800`), floored to the venue's price step; `cancel_order` on its `OrderAccepted` | `Submitted`, `Accepted`, (`Updated`), `Canceled`; nothing filled |
//! | `rest-mass-cancel` | the order of `rest-cancel`, under the same `--below-bps b`; on its `OrderAccepted`, one `cancel_all_orders` of the instrument with no side, which the client sends as one `SpotMassCancel` and which cancels every order the wallet has resting on the instrument | as `rest-cancel` |
//! | `rest-replace` | two orders, LIMIT GTC post-only, each of `MIN(p)` at the lowest price p it takes: a BUY `--below-bps b` under the best bid (default 500, `200 ≤ b ≤ 600`) and a SELL `b` over the best ask, each on the venue's price step. Once both are accepted, one `modify_orders` of both, each 100 bps further from the touch (one quote replace); once both are updated, one `modify_order` of the SELL, 200 bps further than its first price; once it is updated, `cancel_order` of the BUY; once that is canceled, one `cancel_all_orders` of the instrument with no side. Each event is printed as it comes | BUY: `Submitted`, `Accepted`, `Updated`, `Canceled`; SELL: `Submitted`, `Accepted`, `Updated`, `Updated`, `Canceled`; each `OrderUpdated` under a new venue order id, at the price planned for that order and step; each `OrderCanceled` under the order's last venue order id; the node's cache resolving every venue order id each order had to it, and holding these two orders on the instrument and no other; nothing filled |
//! | `rest-touch` | LIMIT GTC post-only BUY `--qty q` (default `MIN(p)`, `0.02 ≤ q ≤ 0.06` and `q ≥ MIN(p)`, else nothing is sent) at p = the best bid, floored to the price step; a fill is waited for `--wait-secs s` (default 120, `1 ≤ s ≤ 3600`) from its `OrderAccepted`, then what is left is cancelled, after a partial fill too | `Submitted`, `Accepted`, (`Updated`), then `Filled`, `Canceled`, `CancelRejected`, `CancelDenied` only; each `OrderFilled` a maker fill at the order's price; the order `FILLED` or `CANCELED`, its fills summing to its `filled_qty`; a refused cancel only on an order that ends `FILLED`, or `CANCELED` when each refusal is `DERIVERSE_NOT_RESTING` |
//! | `rest-ladder` | the ladders of `--ladder-a` and `--ladder-b`, each a file of 1 to 32 quotes, one per line, `bid\|ask <price> <qty>` at up to nine decimals (`#` lines ignored; `drv-quoter draw` prints one), each quote a LIMIT GTC post-only order. Step 1: list A, one `submit_order_list` with `deriverse_mass_replace`, which the client sends as one mass replace (instruction 88), taking every order the wallet has resting on the instrument off first; step 2: list B, the same way; step 3: list C, one bid of 0.01 at B's lowest bid price, under the venue's minimum; step 4: one `cancel_all_orders` of the instrument with no side. Each step is sent once the step before has its answers and a venue read that holds what it leaves. Before step 1, a direct read of the venue (the wallet's orders on the instrument and its lamports) is printed. After each step, once its answers are in, the node's open orders on the instrument are printed, then a direct read of the venue (the wallet's orders there, under their venue order ids, with side, price and remaining, and the wallet's lamports), 2 s after; while a read does not hold what the step leaves, both are printed again 2 s later, three reads in all. Each event is printed as it comes | step 1: every order of A `Accepted` (`Updated` allowed); step 2: every order of A `Canceled`, every order of B `Accepted` (`Updated` allowed); step 3: the order of C `Rejected` with a reason naming the venue's error 130 (`custom program error: 0x82` from the endpoint's preflight, `"Custom":130` in a landed transaction's error); step 4: every order of B `Canceled`. The venue read after steps 1 and 2 holding the node's open orders and no other, each under the venue order id the node holds it by, with the node's side, price and remaining, as many bids and asks as the list; the venue order ids list A was accepted under being those the read after step 1 holds, none of them in the read after step 2; the read after step 3 equal to the read after step 2; after step 4 holding no order. Nothing filled |
//!
//! Each step is recorded in the strategy callback of its name. The run
//! prints `drv-node <command>: <steps>`, whatever the node's end, then `PASS`
//! or `FAIL: <why>`, and exits 0 iff it passed and the node stopped clean.
//! Ctrl-C stops the node.
//!
//! The resting commands but `rest-ladder` (below) send nothing when the node
//! holds an open order on the instrument, when the bid is not under the best
//! ask, when `rest-touch --qty` is under `MIN(p)`, when an order is
//! above the spend cap, or when the free balance of the quote currency in
//! the node's account does not cover the bid or is not known (`rest-replace`:
//! nor that of the base currency its SELL); a one-sided book emits no quote,
//! and nothing is sent. Once the order is sent, the strategy
//! bounds each wait on its own clock: the order's `OrderAccepted` and its
//! cancel's answer `ANSWER_WAIT` each, `rest-touch`'s fill `--wait-secs`. The
//! fill's wait ends with the `cancel_order` of what is left. Either other
//! wait, ending with the order open, sends one `cancel_all_orders` of the
//! instrument (after `rest-mass-cancel`'s own, a second), which cancels every
//! order the wallet has resting on it, and waits `CLEANUP_WAIT` for the order
//! to close; the run then fails. Before its steps line, a resting command
//! prints each fill (quantity, price, liquidity side, commission, and
//! `reconciliation`: `true` when the node booked it from a status report,
//! `false` from the event), for `rest-touch` whose fill wait ended with the
//! order open the node's order at that moment (status, filled, left), the
//! total of the fills beside the node's order, and on a failed run that sent
//! its order the venue order id with the `drv-spot-order cancel` command that
//! removes it (`rest-replace`: each order's status at the node, and on a
//! failed run each order's last venue order id with that command). A
//! `rest-replace` whose first submit fails sends nothing more; its clean-up
//! ends once each of its orders is closed, whatever closed it.
//!
//! `rest-ladder` reads its two files before the node is built, and sends
//! nothing when a ladder holds no quote or more than 32, a quote under the
//! venue's minimum quantity at its price (0.02; 0.05 at 50 USDC or less) or
//! over one and a half times it, a price that is not a multiple of the
//! venue's price step at that price, a quote less than `REST_BELOW_BPS_MIN` bps behind the best
//! price of its side, or a bid at or above an ask of its ladder; when ladder
//! B holds no bid; when the node holds an open order on the instrument; and
//! when the venue read before step 1 holds an order of the wallet there or
//! fails. Before step 2 it checks ladder B against the latest quote again.
//! Each step's answers, and each venue read, are waited for `ANSWER_WAIT`; a
//! wait that ends, an event no step waits for, a fill, a refusal of ladder B
//! before step 2, or a step whose `READS_PER_STEP`-th venue read still does
//! not hold what the step leaves (a failed read holds nothing) sends one
//! `cancel_all_orders` of the instrument, sends no further step, and waits
//! `CLEANUP_WAIT` for the lists' orders to close; the run then fails. Before
//! its steps line it prints how each list's orders ended, the totals of the
//! base and quote currencies in the node's account before step 1 and after
//! step 4 and the wallet's lamports at the venue reads before step 1 and
//! after step 4, each with its difference, and, on a failed run that sent a
//! list, what a venue read 2 s after the clean-up holds, each order with the
//! `drv-spot-order cancel` command that removes it.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::path::Path;
use std::process::ExitCode;
use std::rc::Rc;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Context;
use nautilus_common::actor::DataActor;
use nautilus_common::enums::Environment;
use nautilus_common::timer::TimeEvent;
use nautilus_core::{DurationNanos, Params};
use nautilus_live::node::LiveNode;
use nautilus_model::data::QuoteTick;
use nautilus_model::enums::{LiquiditySide, OrderSide, OrderStatus, TimeInForce};
use nautilus_model::events::{
    OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied, OrderFilled,
    OrderModifyDenied, OrderModifyRejected, OrderRejected, OrderSubmitted, OrderUpdated,
};
use nautilus_model::identifiers::{
    AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId,
};
use nautilus_model::instruments::Instrument;
use nautilus_model::orders::{Order, OrderAny};
use nautilus_model::types::{Money, Price, Quantity};
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyConfig, StrategyCore};
use solana_pubkey::Pubkey;

use deriverse_nt::common::consts::{DF, PRICE_PRECISION};
use deriverse_nt::common::resting::{
    bid_below_raw, instr0_min_qty_on_step_raw, instr0_min_qty_raw, spot_price_step_raw,
    REST_BELOW_BPS, REST_BELOW_BPS_MAX, REST_BELOW_BPS_MIN, TOUCH_WAIT_SECS, TOUCH_WAIT_SECS_MAX,
};
use deriverse_nt::config::{CliArgs, DeriverseDataClientConfig, DeriverseExecClientConfig, Takes};
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::execution::read_order_state;
use deriverse_nt::factories::{DeriverseDataClientFactory, DeriverseExecutionClientFactory};
use deriverse_nt::rpc::{DeriverseRpcClient, SolanaRpc};
use deriverse_nt::tx::accounts::{resolve_directory, InstrMeta, VenueContext};
use deriverse_nt::tx::build::{price_to_raw, qty_to_raw, MASS_REPLACE_MAX};
use deriverse_nt::tx::keys::{load_signing_key, signer_pubkey};

const USAGE: &str = "drv-node <ioc-nomatch|ioc-fill|post-only|rest-cancel|rest-mass-cancel|\
                     rest-touch|rest-replace|rest-ladder> --keypair <path> [--below-bps <b>] \
                     [--wait-secs <s>] [--qty <q>] [--ladder-a <file> --ladder-b <file>]";
const SUBCOMMANDS: &[&str] = &[
    "ioc-nomatch",
    "ioc-fill",
    "post-only",
    "rest-cancel",
    "rest-mass-cancel",
    "rest-touch",
    "rest-replace",
    "rest-ladder",
];
const VALUE_FLAGS: &[(&str, Takes)] = &[
    ("--keypair", Takes::Text),
    ("--below-bps", Takes::U32),
    ("--wait-secs", Takes::U64),
    ("--qty", Takes::Number),
    ("--ladder-a", Takes::Text),
    ("--ladder-b", Takes::Text),
];
const INSTRUMENT_ID: &str = "WSOL-USDC.DERIVERSE";
const ACCOUNT_ID: &str = "DERIVERSE-001";
const CID: &str = "O-DRV-NODE";
/// `rest-replace`'s two orders.
const BID: &str = "O-DRV-BID";
const ASK: &str = "O-DRV-ASK";
/// `rest-replace`: how much further from the touch the batch moves each
/// order, and the SELL's own modify after it, bps.
const REPLACE_STEP_BPS: u32 = 100;
/// The most `rest-replace --below-bps` takes: its SELL's last price is 200
/// bps further out, inside `REST_BELOW_BPS_MAX`.
const REPLACE_BELOW_BPS_MAX: u32 = REST_BELOW_BPS_MAX - 2 * REPLACE_STEP_BPS;
/// The least `rest-touch --qty` takes: the venue's least minimum quantity,
/// its minimum above 50 USDC (`instr0_min_qty_raw`; venue error 130 under
/// the minimum at the order's price).
const QTY_MIN: f64 = 0.02;
/// The most `rest-touch --qty` takes. Above twice the minimum, a fill can
/// leave the minimum resting: the venue removes a remainder under it.
const QTY_MAX: f64 = 0.06;
const MAX_NOTIONAL_USD: f64 = 4.0;
/// From process start to the order's last event: connect, the first quote,
/// and an unconfirmed transaction's expiry proof.
const RUN_WAIT: Duration = Duration::from_secs(480);
/// A resting order's answer: its `OrderAccepted`, its cancel's
/// `OrderCanceled`. Longer than the spec §4 bound of 398 800 ms.
const ANSWER_WAIT: Duration = Duration::from_secs(420);
/// After `cancel_all_orders`: the order's close.
const CLEANUP_WAIT: Duration = Duration::from_secs(120);
/// The timer a resting command reads the end of its waits by, every second.
const TICK: &str = "DRV-NODE-TICK";
const TICK_EVERY: DurationNanos = DurationNanos::from_millis(1_000);
/// `rest-ladder`: the decimals of a ladder file's prices (`DF`) and
/// quantities (WSOL's), and of the raw values they are read to.
const LADDER_DECIMALS: u32 = 9;
/// `rest-ladder` step 3: the quantity of list C's bid, raw: 0.01, under the
/// venue's minimum (error 130).
const SHORT_QTY_RAW: i64 = 10_000_000;
/// `rest-ladder`: the client order id prefixes of lists A, B and C.
const LIST_A: &str = "O-DRV-LA-";
const LIST_B: &str = "O-DRV-LB-";
const LIST_C: &str = "O-DRV-LC-";
/// `rest-ladder`: from a step's last answer to the venue read, which the
/// endpoint serves a few slots after the transaction the answers came from;
/// and between two reads of a step, and from a clean-up to its read.
const VENUE_READ_DELAY: Duration = Duration::from_secs(2);
/// `rest-ladder`: the venue reads after a step, at the most, until one holds
/// what the step leaves.
const READS_PER_STEP: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Rung {
    IocNomatch,
    IocFill,
    PostOnly,
    RestCancel { below_bps: u32 },
    RestMassCancel { below_bps: u32 },
    RestTouch { wait_secs: u64, qty: Option<f64> },
    RestReplace { below_bps: u32 },
    RestLadder,
}

/// What a resting command waits for once its order is sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// The order's `OrderAccepted`, `ANSWER_WAIT`.
    Accept,
    /// `rest-touch`: a fill, `--wait-secs`.
    Touch,
    /// The answer to its cancel, `ANSWER_WAIT`.
    Cancel,
    /// The order's close after `cancel_all_orders`, `CLEANUP_WAIT`.
    CleanUp,
}

/// What the strategy saw.
#[derive(Debug, Default)]
struct Run {
    steps: Vec<String>,
    /// The cached order after its last event: status and filled quantity.
    order: Option<(OrderStatus, Quantity)>,
    /// The order was not sent, and why.
    refused: Option<String>,
    done: bool,
    /// A resting command sent its order: its waits (`Phase`) bound the run
    /// from then on, in place of `RUN_WAIT`.
    submitted: bool,
    /// The cached order's price after its last event.
    price: Option<Price>,
    /// The venue order id of its `OrderAccepted`.
    venue_order_id: Option<String>,
    /// Each `OrderFilled`, in order.
    fills: Vec<Fill>,
    /// A resting command's `cancel_all_orders`: why, and whether it was sent.
    cleanup: Option<String>,
    /// `rest-touch`: the cached order when its fill wait ended with the
    /// order open, as the strategy sent its cancel: status, filled, left.
    wait_end: Option<(OrderStatus, Quantity, Quantity)>,
    /// `rest-replace`: each order's client order id, and the cached order
    /// after its last event: status and filled quantity.
    pair: Vec<(String, OrderStatus, Quantity)>,
    /// `rest-replace`: what the strategy found wrong as it ran.
    problems: Vec<String>,
    /// `rest-replace`: the prices it planned on the first quote.
    planned: Option<Quotes>,
    /// `rest-replace`: the orders the node's cache holds on the instrument
    /// after the last event.
    cached_orders: usize,
    /// `rest-ladder`: what it planned and what the node and the venue held.
    ladder: LadderRun,
}

/// One `OrderFilled` of the order.
#[derive(Clone, Debug, PartialEq)]
struct Fill {
    qty: Quantity,
    px: Price,
    liquidity: LiquiditySide,
    commission: Option<Money>,
    /// The node booked it from a status report (`true`) or from the event.
    reconciliation: bool,
}

struct OneOrder {
    core: StrategyCore,
    rung: Rung,
    instrument_id: InstrumentId,
    sent: bool,
    /// A resting command, once its order is sent: what it waits for, and
    /// the clock time its wait ends, ns.
    phase: Option<(Phase, u64)>,
    run: Rc<RefCell<Run>>,
}

impl OneOrder {
    fn step(&mut self, step: String, last: bool) {
        let order = self
            .cache()
            .order(&ClientOrderId::from(CID))
            .map(|o| (o.status(), o.filled_qty(), o.is_closed(), o.price()));
        let mut run = self.run.borrow_mut();
        run.steps.push(step);
        run.order = order.map(|(status, filled, ..)| (status, filled));
        run.price = order.and_then(|(.., price)| price);
        run.done |= last || order.is_some_and(|(_, _, closed, _)| closed);
    }

    fn refuse(&mut self, why: String) {
        let mut run = self.run.borrow_mut();
        run.refused = Some(why);
        run.done = true;
    }

    /// The free balance of the instrument's quote currency in the node's
    /// account, when the node holds one.
    fn free_quote(&self) -> Option<Money> {
        let currency = self
            .cache()
            .instrument(&self.instrument_id)?
            .quote_currency();
        let account = self.cache().account(&AccountId::from(ACCOUNT_ID))?;
        account.balance(Some(currency)).map(|b| b.free)
    }

    /// A resting command on the first quote: the guards, the clock the waits
    /// are read by, the order.
    fn rest(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let open =
            self.cache()
                .orders_open_count(None, Some(&self.instrument_id), None, None, None);
        let (quantity, price) = match plan_rest(self.rung, quote, open, self.free_quote()) {
            Ok(planned) => planned,
            Err(why) => {
                self.refuse(why);
                return Ok(());
            }
        };
        let tick = self
            .clock()
            .set_timer_ns(TICK, TICK_EVERY, None, None, None, None, None);
        if let Err(e) = tick {
            self.refuse(format!("no timer for the waits ({e:#}): not sent"));
            return Ok(());
        }
        let order = self.order().limit(
            self.instrument_id,
            OrderSide::Buy,
            quantity,
            price,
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
            Some(ClientOrderId::from(CID)),
        );
        self.enter(Phase::Accept, ANSWER_WAIT);
        self.run.borrow_mut().submitted = true;
        if let Err(e) = self.submit_order(order, None, None, None) {
            self.run.borrow_mut().submitted = false;
            self.refuse(format!("submit_order: {e:#}"));
        }
        Ok(())
    }

    fn enter(&mut self, phase: Phase, wait: Duration) {
        let now = self.clock().timestamp_ns().as_u64();
        let wait = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        self.phase = Some((phase, now.saturating_add(wait)));
    }

    /// A resting command's `OrderAccepted` inside its wait: `rest-cancel` and
    /// `rest-mass-cancel` cancel the order, `rest-touch` waits for a fill.
    fn rested(&mut self, event: &OrderAccepted) {
        self.run.borrow_mut().venue_order_id = Some(event.venue_order_id.to_string());
        if !matches!(self.phase, Some((Phase::Accept, _))) {
            return;
        }
        match self.rung {
            Rung::RestCancel { .. } | Rung::RestMassCancel { .. } => self.cancel(),
            Rung::RestTouch { wait_secs, .. } => {
                self.enter(Phase::Touch, Duration::from_secs(wait_secs));
            }
            Rung::IocNomatch
            | Rung::IocFill
            | Rung::PostOnly
            | Rung::RestReplace { .. }
            | Rung::RestLadder => {}
        }
    }

    /// The cancel of what rests, and the wait for its answer: for
    /// `rest-mass-cancel`, one `cancel_all_orders` of the instrument with no
    /// side, which the client sends as one `SpotMassCancel`.
    fn cancel(&mut self) {
        let sent = match self.rung {
            Rung::RestMassCancel { .. } => self
                .cancel_all_orders(self.instrument_id, None, None, false, None)
                .map_err(|e| format!("cancel_all_orders: {e:#}")),
            _ => self
                .cancel_order(ClientOrderId::from(CID), None, None)
                .map_err(|e| format!("cancel_order: {e:#}")),
        };
        match sent {
            Ok(()) => self.enter(Phase::Cancel, ANSWER_WAIT),
            Err(why) => self.clean_up(why),
        }
    }

    /// After `why`: one `cancel_all_orders` of the instrument, and the wait
    /// for the order to close.
    fn clean_up(&mut self, why: String) {
        let sent = match self.cancel_all_orders(self.instrument_id, None, None, false, None) {
            Ok(()) => "cancel_all_orders sent".to_owned(),
            Err(e) => format!("cancel_all_orders not sent ({e:#})"),
        };
        self.run.borrow_mut().cleanup = Some(format!("{why}: {sent}"));
        self.enter(Phase::CleanUp, CLEANUP_WAIT);
    }

    /// The end of a resting command's wait, read every `TICK_EVERY`.
    fn tick(&mut self) {
        let Some((phase, ends)) = self.phase else {
            return;
        };
        if self.run.borrow().done || self.clock().timestamp_ns().as_u64() < ends {
            return;
        }
        match phase {
            Phase::Accept => self.clean_up(format!("no OrderAccepted within {ANSWER_WAIT:?}")),
            Phase::Touch => {
                let order = self
                    .cache()
                    .order(&ClientOrderId::from(CID))
                    .map(|o| (o.status(), o.filled_qty(), o.leaves_qty()));
                self.run.borrow_mut().wait_end = order;
                self.cancel();
            }
            Phase::Cancel => {
                self.clean_up(format!("no answer to its cancel within {ANSWER_WAIT:?}"))
            }
            Phase::CleanUp => self.run.borrow_mut().done = true,
        }
    }
}

nautilus_strategy!(OneOrder, {
    fn on_order_denied(&mut self, event: OrderDenied) {
        self.step(format!("Denied({})", event.reason), true);
    }

    fn on_order_submitted(&mut self, _event: OrderSubmitted) {
        self.step("Submitted".to_owned(), false);
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        self.step("Accepted".to_owned(), false);
        self.rested(&event);
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.step(format!("Rejected({})", event.reason), true);
    }

    fn on_order_canceled(&mut self, _event: &OrderCanceled) {
        self.step("Canceled".to_owned(), true);
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.run.borrow_mut().fills.push(Fill {
            qty: event.last_qty,
            px: event.last_px,
            liquidity: event.liquidity_side,
            commission: event.commission,
            reconciliation: event.reconciliation,
        });
        self.step("Filled".to_owned(), false);
    }

    fn on_order_updated(&mut self, _event: OrderUpdated) {
        self.step("Updated".to_owned(), false);
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        self.step(format!("CancelRejected({})", event.reason), false);
    }

    fn on_order_cancel_denied(&mut self, event: OrderCancelDenied) {
        self.step(format!("CancelDenied({})", event.reason), false);
    }
});

impl fmt::Debug for OneOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OneOrder")
            .field("rung", &self.rung)
            .finish_non_exhaustive()
    }
}

impl DataActor for OneOrder {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(self.instrument_id, None, None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if self.sent {
            return Ok(());
        }
        self.sent = true;
        let (px, tif, post_only) = match self.rung {
            Rung::IocNomatch => (quote.bid_price.as_f64() * 0.95, TimeInForce::Ioc, false),
            Rung::IocFill => (quote.ask_price.as_f64() * 1.01, TimeInForce::Ioc, false),
            // Post-only rests only as LIMIT + GTC: on an IOC it is denied.
            Rung::PostOnly => (quote.bid_price.as_f64() * 0.95, TimeInForce::Ioc, true),
            Rung::RestCancel { .. } | Rung::RestMassCancel { .. } | Rung::RestTouch { .. } => {
                return self.rest(quote)
            }
            Rung::RestReplace { .. } => {
                let mut run = self.run.borrow_mut();
                run.refused = Some("rest-replace runs its own strategy: not sent".to_owned());
                run.done = true;
                return Ok(());
            }
            Rung::RestLadder => {
                let mut run = self.run.borrow_mut();
                run.refused = Some("rest-ladder runs its own strategy: not sent".to_owned());
                run.done = true;
                return Ok(());
            }
        };
        let qty = min_qty_at(OrderSide::Buy, price_to_raw(px));
        if qty * px > MAX_NOTIONAL_USD {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!(
                "{qty} × {px} is above {MAX_NOTIONAL_USD} USD: not sent"
            ));
            run.done = true;
            return Ok(());
        }
        // The price is worked out from the quote: the checked constructors
        // refuse what `new` would panic on.
        let (Ok(quantity), Ok(price)) = (
            Quantity::new_checked(qty, quote.bid_size.precision),
            Price::new_checked(px, quote.bid_price.precision),
        ) else {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!(
                "{qty} at {px} is no quantity and price Nautilus holds: not sent"
            ));
            run.done = true;
            return Ok(());
        };
        let order = self.order().limit(
            self.instrument_id,
            OrderSide::Buy,
            quantity,
            price,
            Some(tif),
            None,
            Some(post_only),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(ClientOrderId::from(CID)),
        );
        self.submit_order(order, None, None, None)
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == TICK {
            self.tick();
        }
        Ok(())
    }
}

/// `rest-replace`'s quantities, the BUY's and the SELL's, and its prices:
/// the BUY's, first and after the batch; the SELL's, first, after the batch
/// and after its own modify.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Quotes {
    qty: [Quantity; 2],
    bid: [Price; 2],
    ask: [Price; 3],
}

/// Where `rest-replace` is: what it waits for, each `ANSWER_WAIT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// Both orders' `OrderAccepted`.
    Accept,
    /// Both orders' `OrderUpdated` of the batch.
    Batch,
    /// The SELL's `OrderUpdated` of its own modify.
    Sell,
    /// The BUY's `OrderCanceled`.
    CancelBid,
    /// The SELL's `OrderCanceled`, of `cancel_all_orders`.
    CancelAll,
    /// The orders' close after a clean-up's `cancel_all_orders`,
    /// `CLEANUP_WAIT`.
    CleanUp,
}

/// `rest-replace`'s strategy (module doc).
struct Replacer {
    core: StrategyCore,
    below_bps: u32,
    instrument_id: InstrumentId,
    sent: bool,
    quotes: Option<Quotes>,
    /// What it waits for, and the clock time its wait ends, ns.
    stage: Option<(Stage, u64)>,
    /// The orders accepted, and updated, in the stage that waits for them.
    seen: usize,
    run: Rc<RefCell<Run>>,
}

impl Replacer {
    /// Record `step` of the order `cid` (`bid` or `ask` in the line), print
    /// it, and keep the cached orders' status and filled quantity.
    fn step(&mut self, cid: ClientOrderId, step: String) {
        let side = if cid.as_str() == BID { "bid" } else { "ask" };
        let line = format!("{side} {step}");
        println!("{line}");
        let pair: Vec<(String, OrderStatus, Quantity)> = [BID, ASK]
            .into_iter()
            .filter_map(|id| {
                let cache = self.cache();
                let order = cache.order(&ClientOrderId::from(id))?;
                Some((id.to_owned(), order.status(), order.filled_qty()))
            })
            .collect();
        let cached_orders = self
            .cache()
            .orders(None, Some(&self.instrument_id), None, None, None)
            .len();
        let mut run = self.run.borrow_mut();
        run.steps.push(line);
        run.pair = pair;
        run.cached_orders = cached_orders;
    }

    fn enter(&mut self, stage: Stage, wait: Duration) {
        let now = self.clock().timestamp_ns().as_u64();
        let wait = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        self.stage = Some((stage, now.saturating_add(wait)));
        self.seen = 0;
    }

    /// The two orders over the first quote.
    fn rest(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let open =
            self.cache()
                .orders_open_count(None, Some(&self.instrument_id), None, None, None);
        let (free_quote, free_base) = self.free();
        let quotes = match plan_replace(self.below_bps, quote, open, free_quote, free_base) {
            Ok(quotes) => quotes,
            Err(why) => {
                let mut run = self.run.borrow_mut();
                run.refused = Some(why);
                run.done = true;
                return Ok(());
            }
        };
        let tick = self
            .clock()
            .set_timer_ns(TICK, TICK_EVERY, None, None, None, None, None);
        if let Err(e) = tick {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!("no timer for the waits ({e:#}): not sent"));
            run.done = true;
            return Ok(());
        }
        self.quotes = Some(quotes);
        self.run.borrow_mut().planned = Some(quotes);
        self.enter(Stage::Accept, ANSWER_WAIT);
        self.run.borrow_mut().submitted = true;
        for (first, (cid, side, price, qty)) in [
            (true, (BID, OrderSide::Buy, quotes.bid[0], quotes.qty[0])),
            (false, (ASK, OrderSide::Sell, quotes.ask[0], quotes.qty[1])),
        ] {
            let order = self.order().limit(
                self.instrument_id,
                side,
                qty,
                price,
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
                Some(ClientOrderId::from(cid)),
            );
            if let Err(e) = self.submit_order(order, None, None, None) {
                let why = format!("submit_order {cid}: {e:#}");
                if first {
                    // Nothing was sent: nothing to clean up.
                    let mut run = self.run.borrow_mut();
                    run.submitted = false;
                    run.refused = Some(why);
                    run.done = true;
                } else {
                    self.clean_up(why);
                }
                return Ok(());
            }
        }
        Ok(())
    }

    /// The free balances of the instrument's quote and base currencies in
    /// the node's account.
    fn free(&self) -> (Option<Money>, Option<Money>) {
        let cache = self.cache();
        let Some(instrument) = cache.instrument(&self.instrument_id) else {
            return (None, None);
        };
        let (quote, base) = (instrument.quote_currency(), instrument.base_currency());
        let Some(account) = cache.account(&AccountId::from(ACCOUNT_ID)) else {
            return (None, None);
        };
        let free = |c| account.balance(Some(c)).map(|b| b.free);
        (free(quote), base.and_then(free))
    }

    /// The next command once the stage's events are all in.
    fn next(&mut self) {
        let Some(quotes) = self.quotes else {
            return;
        };
        let Some((stage, _)) = self.stage else {
            return;
        };
        let (bid, ask) = (ClientOrderId::from(BID), ClientOrderId::from(ASK));
        let sent = match stage {
            Stage::Accept if self.seen == 2 => {
                let updates = vec![
                    (bid, None, Some(quotes.bid[1]), None),
                    (ask, None, Some(quotes.ask[1]), None),
                ];
                let sent = self.modify_orders(updates, None, None);
                self.enter(Stage::Batch, ANSWER_WAIT);
                sent.map_err(|e| format!("modify_orders: {e:#}"))
            }
            Stage::Batch if self.seen == 2 => {
                let sent = self.modify_order(ask, None, Some(quotes.ask[2]), None, None, None);
                self.enter(Stage::Sell, ANSWER_WAIT);
                sent.map_err(|e| format!("modify_order: {e:#}"))
            }
            Stage::Sell if self.seen == 1 => {
                let sent = self.cancel_order(bid, None, None);
                self.enter(Stage::CancelBid, ANSWER_WAIT);
                sent.map_err(|e| format!("cancel_order: {e:#}"))
            }
            Stage::CancelBid if self.seen == 1 => {
                let sent = self.cancel_all_orders(self.instrument_id, None, None, false, None);
                self.enter(Stage::CancelAll, ANSWER_WAIT);
                sent.map_err(|e| format!("cancel_all_orders: {e:#}"))
            }
            Stage::CancelAll if self.seen == 1 => {
                self.check_aliases();
                self.run.borrow_mut().done = true;
                Ok(())
            }
            _ => Ok(()),
        };
        if let Err(why) = sent {
            self.clean_up(why);
        }
    }

    /// Every venue order id each order had resolves to it in the node's
    /// cache.
    fn check_aliases(&mut self) {
        let steps = self.run.borrow().steps.clone();
        let mut problems = Vec::new();
        for (side, cid) in [("bid", BID), ("ask", ASK)] {
            for id in venue_order_ids(&steps, side) {
                let cache = self.cache();
                let named = cache
                    .client_order_id(&VenueOrderId::from(id.as_str()))
                    .map(|c| c.to_string());
                if named.as_deref() != Some(cid) {
                    problems.push(format!("the cache names {named:?} under {id}, not {cid}"));
                }
            }
        }
        self.run.borrow_mut().problems.extend(problems);
    }

    /// An event the stage does not wait for.
    fn unexpected(&mut self, why: String) {
        self.run.borrow_mut().problems.push(why.clone());
        if matches!(self.stage, Some((Stage::CleanUp, _))) {
            self.end_clean_up();
        } else {
            self.clean_up(why);
        }
    }

    /// The clean-up ends once every order the cache holds of the two is
    /// closed, by its own closed test (canceled, filled, denied, rejected,
    /// expired).
    fn end_clean_up(&mut self) {
        let closed = [BID, ASK].into_iter().all(|id| {
            let cache = self.cache();
            cache
                .order(&ClientOrderId::from(id))
                .is_none_or(|o| o.is_closed())
        });
        if closed {
            self.run.borrow_mut().done = true;
        }
    }

    /// After `why`: one `cancel_all_orders` of the instrument, and the wait
    /// for the orders to close.
    fn clean_up(&mut self, why: String) {
        let sent = match self.cancel_all_orders(self.instrument_id, None, None, false, None) {
            Ok(()) => "cancel_all_orders sent".to_owned(),
            Err(e) => format!("cancel_all_orders not sent ({e:#})"),
        };
        self.run.borrow_mut().cleanup = Some(format!("{why}: {sent}"));
        self.enter(Stage::CleanUp, CLEANUP_WAIT);
        self.end_clean_up();
    }

    /// The end of a wait, read every `TICK_EVERY`.
    fn tick(&mut self) {
        let Some((stage, ends)) = self.stage else {
            return;
        };
        if self.run.borrow().done || self.clock().timestamp_ns().as_u64() < ends {
            return;
        }
        match stage {
            Stage::CleanUp => self.run.borrow_mut().done = true,
            _ => self.clean_up(format!("no answer within {ANSWER_WAIT:?} at {stage:?}")),
        }
    }
}

nautilus_strategy!(Replacer, {
    fn on_order_denied(&mut self, event: OrderDenied) {
        self.step(event.client_order_id, format!("Denied({})", event.reason));
        self.unexpected(format!("{} denied", event.client_order_id));
    }

    fn on_order_submitted(&mut self, event: OrderSubmitted) {
        self.step(event.client_order_id, "Submitted".to_owned());
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        let step = format!("Accepted {}", event.venue_order_id);
        self.step(event.client_order_id, step);
        if matches!(self.stage, Some((Stage::Accept, _))) {
            self.seen += 1;
            self.next();
        }
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.step(event.client_order_id, format!("Rejected({})", event.reason));
        self.unexpected(format!("{} rejected", event.client_order_id));
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        let id = event
            .venue_order_id
            .map(|v| v.to_string())
            .unwrap_or_default();
        let price = event.price.map(|p| p.to_string()).unwrap_or_default();
        self.step(event.client_order_id, format!("Updated {id} {price}"));
        let waited = match self.stage {
            Some((Stage::Batch, _)) => true,
            Some((Stage::Sell, _)) => event.client_order_id.as_str() == ASK,
            _ => false,
        };
        if waited {
            self.seen += 1;
            self.next();
        } else {
            self.unexpected(format!(
                "{} updated outside a modify",
                event.client_order_id
            ));
        }
    }

    fn on_order_modify_rejected(&mut self, event: OrderModifyRejected) {
        self.step(
            event.client_order_id,
            format!("ModifyRejected({})", event.reason),
        );
        self.unexpected(format!("{} modify rejected", event.client_order_id));
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        self.step(
            event.client_order_id,
            format!("ModifyDenied({})", event.reason),
        );
        self.unexpected(format!("{} modify denied", event.client_order_id));
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        let id = event
            .venue_order_id
            .map(|v| v.to_string())
            .unwrap_or_default();
        self.step(event.client_order_id, format!("Canceled {id}"));
        let waited = match self.stage {
            Some((Stage::CancelBid, _)) => event.client_order_id.as_str() == BID,
            Some((Stage::CancelAll, _)) => event.client_order_id.as_str() == ASK,
            Some((Stage::CleanUp, _)) => {
                self.end_clean_up();
                return;
            }
            _ => false,
        };
        if waited {
            self.seen += 1;
            self.next();
        } else {
            self.unexpected(format!("{} canceled out of turn", event.client_order_id));
        }
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.run.borrow_mut().fills.push(Fill {
            qty: event.last_qty,
            px: event.last_px,
            liquidity: event.liquidity_side,
            commission: event.commission,
            reconciliation: event.reconciliation,
        });
        self.step(event.client_order_id, "Filled".to_owned());
        self.unexpected(format!("{} filled", event.client_order_id));
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        self.step(
            event.client_order_id,
            format!("CancelRejected({})", event.reason),
        );
        self.unexpected(format!("{} cancel rejected", event.client_order_id));
    }

    fn on_order_cancel_denied(&mut self, event: OrderCancelDenied) {
        self.step(
            event.client_order_id,
            format!("CancelDenied({})", event.reason),
        );
        self.unexpected(format!("{} cancel denied", event.client_order_id));
    }
});

impl fmt::Debug for Replacer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Replacer")
            .field("below_bps", &self.below_bps)
            .finish_non_exhaustive()
    }
}

impl DataActor for Replacer {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(self.instrument_id, None, None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if self.sent {
            return Ok(());
        }
        self.sent = true;
        self.rest(quote)
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == TICK {
            self.tick();
        }
        Ok(())
    }
}

/// An ask `above_bps` over `best_ask_raw`, raised to the venue's price
/// step (an ask is placed at its step's ceiling, spec §1.4).
fn ask_above_raw(best_ask_raw: i64, above_bps: u32) -> i64 {
    let raised = i128::from(best_ask_raw) * i128::from(10_000 + above_bps);
    let raised = i64::try_from((raised + 9_999) / 10_000).unwrap_or(i64::MAX);
    let step = spot_price_step_raw(raised);
    raised.saturating_add(step - 1) / step * step
}

/// The venue's minimum quantity of an order sent on `side` at `price_raw`,
/// WSOL (`instr0_min_qty_on_step_raw` over WSOL's nine decimals).
fn min_qty_at(side: OrderSide, price_raw: i64) -> f64 {
    instr0_min_qty_on_step_raw(side, price_raw) as f64 / 1e9
}

/// `rest-replace`'s prices over the first quote, from what the node holds:
/// `open` orders on the instrument, the free balances of its quote and base
/// currencies. The BUY `below_bps` under the best bid, then
/// `REPLACE_STEP_BPS` further; the SELL `below_bps` over the best ask, then
/// `REPLACE_STEP_BPS` further, then twice that; each on the venue's price
/// step, each order of the venue's minimum at the lowest price it takes
/// (the BUY's after the batch, the SELL's first). `Err`: why nothing is
/// sent.
fn plan_replace(
    below_bps: u32,
    quote: &QuoteTick,
    open: usize,
    free_quote: Option<Money>,
    free_base: Option<Money>,
) -> Result<Quotes, String> {
    if open != 0 {
        return Err(format!(
            "the node holds {open} open order(s) on {INSTRUMENT_ID}: not sent"
        ));
    }
    let (best_bid, best_ask) = (
        price_to_raw(quote.bid_price.as_f64()),
        price_to_raw(quote.ask_price.as_f64()),
    );
    let bid_raw = |extra: u32| bid_below_raw(best_bid, below_bps + extra);
    let ask_raw = |extra: u32| ask_above_raw(best_ask, below_bps + extra);
    if bid_raw(0) <= 0 || bid_raw(0) >= best_ask {
        return Err(format!(
            "a bid at {} raw is not under the best ask {best_ask}: not sent",
            bid_raw(0)
        ));
    }
    let exponent = -(PRICE_PRECISION as i8);
    let price = |raw: i64| {
        Price::from_mantissa_exponent_checked(raw, exponent, quote.bid_price.precision).ok()
    };
    let top = ask_raw(2 * REPLACE_STEP_BPS);
    let px = top as f64 / DF as f64;
    let (buy, sell) = (
        min_qty_at(OrderSide::Buy, bid_raw(REPLACE_STEP_BPS)),
        min_qty_at(OrderSide::Sell, ask_raw(0)),
    );
    let most = buy.max(sell);
    if most * px > MAX_NOTIONAL_USD {
        return Err(format!(
            "{most} × {px} is above {MAX_NOTIONAL_USD} USD: not sent"
        ));
    }
    let (Ok(buy), Ok(sell), Some(bid0), Some(bid1), Some(ask0), Some(ask1), Some(ask2)) = (
        Quantity::new_checked(buy, quote.bid_size.precision),
        Quantity::new_checked(sell, quote.bid_size.precision),
        price(bid_raw(0)),
        price(bid_raw(REPLACE_STEP_BPS)),
        price(ask_raw(0)),
        price(ask_raw(REPLACE_STEP_BPS)),
        price(top),
    ) else {
        return Err("a price or the quantity is none Nautilus holds: not sent".to_owned());
    };
    let Some(free_quote) = free_quote else {
        return Err(format!(
            "the node holds no balance of the quote currency in {ACCOUNT_ID}: not sent"
        ));
    };
    if free_quote.as_decimal() < buy.as_decimal() * bid0.as_decimal() {
        return Err(format!(
            "free {free_quote} does not cover the {buy} × {bid0} the BUY locks: not sent"
        ));
    }
    let Some(free_base) = free_base else {
        return Err(format!(
            "the node holds no balance of the base currency in {ACCOUNT_ID}: not sent"
        ));
    };
    if free_base.as_decimal() < sell.as_decimal() {
        return Err(format!(
            "free {free_base} does not cover the {sell} the SELL locks: not sent"
        ));
    }
    Ok(Quotes {
        qty: [buy, sell],
        bid: [bid0, bid1],
        ask: [ask0, ask1, ask2],
    })
}

/// The venue order ids of `side`'s steps (`bid` or `ask`), as its
/// `OrderAccepted` and `OrderUpdated` lines name them, in order.
fn venue_order_ids(steps: &[String], side: &str) -> Vec<String> {
    steps
        .iter()
        .filter_map(|s| {
            let mut words = s.split(' ');
            (words.next() == Some(side)).then_some(())?;
            match words.next() {
                Some("Accepted" | "Updated") => words.next().map(str::to_owned),
                _ => None,
            }
        })
        .collect()
}

/// `Err`: why `run` does not pass `rest-replace` (module doc).
fn verdict_replace(run: &Run) -> Result<(), String> {
    if !run.submitted {
        return Err(format!(
            "no two-sided quote within {RUN_WAIT:?}: nothing sent"
        ));
    }
    let kinds = |side: &str| -> Vec<String> {
        run.steps
            .iter()
            .filter_map(|s| s.strip_prefix(side)?.strip_prefix(' '))
            .map(|s| s.split([' ', '(']).next().unwrap_or(s).to_owned())
            .collect()
    };
    // The words of `side`'s steps of `kind`, after the kind.
    let words = |side: &str, kind: &str| -> Vec<Vec<String>> {
        run.steps
            .iter()
            .filter_map(|s| {
                let mut w = s.split(' ');
                (w.next() == Some(side) && w.next() == Some(kind))
                    .then(|| w.map(str::to_owned).collect())
            })
            .collect()
    };
    let planned = run.planned.map(|q| {
        let bid: Vec<String> = q.bid[1..].iter().map(ToString::to_string).collect();
        let ask: Vec<String> = q.ask[1..].iter().map(ToString::to_string).collect();
        (bid, ask)
    });
    let mut why = Vec::new();
    if planned.is_none() {
        why.push("no planned prices recorded".to_owned());
    }
    for (side, want) in [
        ("bid", &["Submitted", "Accepted", "Updated", "Canceled"][..]),
        (
            "ask",
            &["Submitted", "Accepted", "Updated", "Updated", "Canceled"],
        ),
    ] {
        let got = kinds(side);
        if got != want {
            why.push(format!("{side} events {got:?}, expected {want:?}"));
        }
        let ids = venue_order_ids(&run.steps, side);
        let distinct: std::collections::BTreeSet<&String> = ids.iter().collect();
        if distinct.len() != ids.len() {
            why.push(format!(
                "{side} venue order ids {ids:?}: an update kept an id"
            ));
        }
        // Each update at the price planned for that order and step.
        let prices: Vec<String> = words(side, "Updated")
            .iter()
            .filter_map(|w| w.get(1).cloned())
            .collect();
        let want_prices = match (&planned, side) {
            (Some((bid, _)), "bid") => bid.clone(),
            (Some((_, ask)), _) => ask.clone(),
            (None, _) => Vec::new(),
        };
        if planned.is_some() && prices != want_prices {
            why.push(format!(
                "{side} updated at {prices:?}, planned {want_prices:?}"
            ));
        }
        // Its cancel under the venue order id of its last update.
        let last = words(side, "Updated")
            .last()
            .and_then(|w| w.first().cloned());
        for canceled in words(side, "Canceled") {
            let id = canceled.first().cloned();
            if id != last {
                why.push(format!(
                    "{side} canceled under {}, its last update being {last:?}",
                    id.unwrap_or_default()
                ));
            }
        }
    }
    if run.cached_orders != 2 {
        why.push(format!(
            "the node's cache holds {} orders on the instrument, not the two",
            run.cached_orders
        ));
    }
    if !run.fills.is_empty() {
        why.push(format!(
            "{} fill(s) of orders that were to rest and be cancelled",
            run.fills.len()
        ));
    }
    let closed = run.pair.len() == 2
        && run
            .pair
            .iter()
            .all(|(_, status, filled)| *status == OrderStatus::Canceled && filled.is_zero());
    if !closed {
        why.push(format!("the orders ended {:?}", run.pair));
    }
    why.extend(run.problems.iter().cloned());
    if let Some(cleanup) = &run.cleanup {
        why.push(format!("clean-up: {cleanup}"));
    }
    if !run.done {
        why.push("the node stopped before the orders' end".to_owned());
    }
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("; "))
    }
}

/// `rest-ladder`'s lists: A and B from the files, C its step-3 bid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum List {
    A,
    B,
    C,
}

impl List {
    fn prefix(self) -> &'static str {
        match self {
            Self::A => LIST_A,
            Self::B => LIST_B,
            Self::C => LIST_C,
        }
    }
}

/// The client order ids of `n` orders of `list`: its prefix, then 01, 02, ….
fn list_ids(list: List, n: usize) -> Vec<String> {
    (1..=n)
        .map(|i| format!("{}{i:02}", list.prefix()))
        .collect()
}

/// One quote of a ladder file: `side` 0 bid, 1 ask; its price and quantity
/// raw, at `LADDER_DECIMALS`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LadderQuote {
    side: u8,
    price_raw: i64,
    qty_raw: i64,
}

/// A list's orders as Nautilus holds them, in list order.
type NtList = Vec<(OrderSide, Quantity, Price)>;

/// An order a venue read or the node holds: its venue order id
/// (`<instrument id>-<order id>`), side (0 bid, 1 ask), price and what is
/// left of it, raw.
type Held = (String, u8, i64, i64);

/// One direct read of the venue: the wallet's resting orders on the
/// instrument, `(order id, side, price, remaining)` raw, by order id, and
/// the wallet's lamports.
#[derive(Clone, Debug, PartialEq, Eq)]
struct VenueRead {
    instr_id: u32,
    orders: Vec<(i64, u8, i64, i64)>,
    lamports: u64,
}

impl VenueRead {
    /// Its orders under their venue order ids, sorted.
    fn held(&self) -> Vec<Held> {
        let mut held: Vec<Held> = self
            .orders
            .iter()
            .map(|&(id, side, price, left)| (format!("{}-{id}", self.instr_id), side, price, left))
            .collect();
        held.sort_unstable();
        held
    }

    /// The venue order ids of its orders.
    fn ids(&self) -> BTreeSet<String> {
        self.held().into_iter().map(|(id, ..)| id).collect()
    }

    /// Its bids and its asks.
    fn sides(&self) -> (usize, usize) {
        let bids = self.orders.iter().filter(|o| o.1 == 0).count();
        (bids, self.orders.len() - bids)
    }
}

/// `rest-ladder`: what it planned, and what the node and the venue held.
#[derive(Debug, Default)]
struct LadderRun {
    /// The bids and the asks of ladders A and B.
    sizes: [(usize, usize); 2],
    /// A venue read is asked for, and not made yet.
    read_due: bool,
    /// The venue read made for the last ask, until the strategy takes it.
    fresh: Option<Result<VenueRead, String>>,
    /// The venue reads, in order: before step 1, then the last of each
    /// step's.
    reads: Vec<Result<VenueRead, String>>,
    /// The node's open orders on the instrument, sorted, at the last venue
    /// read of each step, in step order.
    node: Vec<Vec<Held>>,
    /// Each order of the lists the node's cache holds: its status and
    /// filled quantity after the last event.
    orders: Vec<(String, OrderStatus, Quantity)>,
    /// The totals of the base and the quote currencies in the node's
    /// account, before step 1 and after step 4.
    totals: [Option<(Money, Money)>; 2],
    /// A failed run's venue read after its clean-up.
    left: Option<Result<VenueRead, String>>,
}

/// Where `rest-ladder` is: what it waits for, `ANSWER_WAIT` each but the
/// clean-up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LadderStage {
    /// The venue read of step `.0` (0 before step 1), the `.1`-th of it.
    Read(usize, usize),
    /// Step 1: every order of A `ACCEPTED`.
    ListA,
    /// Step 2: every order of A `CANCELED`, every order of B `ACCEPTED`.
    ListB,
    /// Step 3: the order of C `REJECTED`.
    ListC,
    /// Step 4: every order of B `CANCELED`.
    CancelAll,
    /// The lists' orders' close after a clean-up's `cancel_all_orders`,
    /// `CLEANUP_WAIT`.
    CleanUp,
}

/// Whether a rejection's reason names the venue's error 130: a send the
/// endpoint refuses at preflight reads `custom program error: 0x82`, a landed
/// transaction's error `"Custom":130`.
fn names_130(reason: &str) -> bool {
    const PREFLIGHT: &str = "custom program error: 0x82";
    let at_preflight = reason.match_indices(PREFLIGHT).any(|(at, _)| {
        !reason[at + PREFLIGHT.len()..].starts_with(|c: char| c.is_ascii_hexdigit())
    });
    at_preflight || reason.contains("\"Custom\":130}")
}

/// An order event a step can wait for; `Rejected` carries whether its
/// reason names the venue's error 130 ([`names_130`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    Accepted,
    Updated,
    Canceled,
    Rejected(bool),
}

/// `rest-ladder`'s strategy (module doc).
struct Ladderer {
    core: StrategyCore,
    instrument_id: InstrumentId,
    /// Ladders A and B, as their files give them.
    ladders: [Vec<LadderQuote>; 2],
    /// Lists A, B and C, once planned on the first quote.
    lists: Option<[NtList; 3]>,
    /// The latest quote.
    quote: Option<QuoteTick>,
    /// What it waits for, and the clock time its wait ends, ns.
    stage: Option<(LadderStage, u64)>,
    run: Rc<RefCell<Run>>,
}

impl Ladderer {
    /// The client order ids of `list`, once planned.
    fn ids(&self, list: List) -> Vec<ClientOrderId> {
        let n = self
            .lists
            .as_ref()
            .map_or(0, |lists| lists[list as usize].len());
        list_ids(list, n)
            .iter()
            .map(|id| ClientOrderId::from(id.as_str()))
            .collect()
    }

    /// The client order ids of the three lists.
    fn all_ids(&self) -> Vec<ClientOrderId> {
        [List::A, List::B, List::C]
            .into_iter()
            .flat_map(|list| self.ids(list))
            .collect()
    }

    /// Record `step` of the order `cid`, print it, and keep each list
    /// order's status and filled quantity.
    fn step(&mut self, cid: ClientOrderId, step: String) {
        let line = format!("{cid} {step}");
        println!("{line}");
        let orders: Vec<(String, OrderStatus, Quantity)> = self
            .all_ids()
            .into_iter()
            .filter_map(|id| {
                let cache = self.cache();
                let order = cache.order(&id)?;
                Some((id.to_string(), order.status(), order.filled_qty()))
            })
            .collect();
        let mut run = self.run.borrow_mut();
        run.steps.push(line);
        run.ladder.orders = orders;
    }

    fn enter(&mut self, stage: LadderStage, wait: Duration) {
        let now = self.clock().timestamp_ns().as_u64();
        let wait = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        self.stage = Some((stage, now.saturating_add(wait)));
    }

    fn refuse(&mut self, why: String) {
        let mut run = self.run.borrow_mut();
        run.refused = Some(why);
        run.done = true;
    }

    /// The first quote: the refusals, the clock the waits are read by, then
    /// the venue read before step 1.
    fn start(&mut self, quote: &QuoteTick) {
        let open =
            self.cache()
                .orders_open_count(None, Some(&self.instrument_id), None, None, None);
        let lists = match plan_ladder(&self.ladders, quote, open) {
            Ok(lists) => lists,
            Err(why) => return self.refuse(why),
        };
        let tick = self
            .clock()
            .set_timer_ns(TICK, TICK_EVERY, None, None, None, None, None);
        if let Err(e) = tick {
            return self.refuse(format!("no timer for the waits ({e:#}): not sent"));
        }
        self.lists = Some(lists);
        let totals = self.totals();
        {
            let mut run = self.run.borrow_mut();
            run.ladder.sizes = [sides_of(&self.ladders[0]), sides_of(&self.ladders[1])];
            run.ladder.totals[0] = totals;
        }
        self.ask_read(0, 1);
    }

    /// The totals of the instrument's base and quote currencies in the
    /// node's account, when it holds both.
    fn totals(&self) -> Option<(Money, Money)> {
        let cache = self.cache();
        let instrument = cache.instrument(&self.instrument_id)?;
        let (base, quote) = (instrument.base_currency()?, instrument.quote_currency());
        let account = cache.account(&AccountId::from(ACCOUNT_ID))?;
        let total = |c| account.balance(Some(c)).map(|b| b.total);
        Some((total(base)?, total(quote)?))
    }

    /// The node's open orders on the instrument: client order id, then
    /// venue order id (empty when it has none), side, price and what is
    /// left, raw.
    fn node_open(&self) -> Vec<(String, Held)> {
        let cache = self.cache();
        let open = cache.orders_open(None, Some(&self.instrument_id), None, None, None);
        open.iter()
            .map(|o| {
                let id = o
                    .venue_order_id()
                    .map_or_else(String::new, |v| v.to_string());
                let side = u8::from(o.order_side() == OrderSide::Sell);
                let price = o.price().map_or(0, |p| price_to_raw(p.as_f64()));
                let left = qty_to_raw(o.leaves_qty().as_f64(), LADDER_DECIMALS);
                (o.client_order_id().to_string(), (id, side, price, left))
            })
            .collect()
    }

    /// Ask for venue read `attempt` of step `k`, and wait for it.
    fn ask_read(&mut self, k: usize, attempt: usize) {
        self.run.borrow_mut().ladder.read_due = true;
        self.enter(LadderStage::Read(k, attempt), ANSWER_WAIT);
    }

    /// Venue read `attempt` of step `k` is in. Read 0: the refusals, else
    /// step 1. After a step: the node's open orders and the read are
    /// printed, then [`read_outcome`]: the next step is sent (after step 4,
    /// the run ends), or another read is asked for, or the run cleans up.
    fn after_read(&mut self, k: usize, attempt: usize, read: Result<VenueRead, String>) {
        if k == 0 {
            for line in read_lines(0, attempt, &read) {
                println!("{line}");
            }
            self.run.borrow_mut().ladder.reads.push(read.clone());
            return match read {
                Err(e) => self.refuse(format!(
                    "the venue read before step 1 failed ({e}): not sent"
                )),
                Ok(r) if !r.orders.is_empty() => self.refuse(format!(
                    "the wallet has {} order(s) resting on {INSTRUMENT_ID}: not sent",
                    r.orders.len()
                )),
                Ok(_) => self.send(List::A, LadderStage::ListA),
            };
        }
        let open = self.node_open();
        println!(
            "node after step {k}, read {attempt} of {READS_PER_STEP}: {} open order(s) on \
             {INSTRUMENT_ID}",
            open.len()
        );
        for (cid, (id, side, price, left)) in &open {
            println!(
                "  node {} {} {} {id} {cid}",
                side_name(*side),
                nine(*price),
                nine(*left)
            );
        }
        let mut node: Vec<Held> = open.into_iter().map(|(_, held)| held).collect();
        node.sort_unstable();
        for line in read_lines(k, attempt, &read) {
            println!("{line}");
        }
        let read_2 = self
            .run
            .borrow()
            .ladder
            .reads
            .get(2)
            .and_then(|r| r.as_ref().ok())
            .cloned();
        let failed = match read_outcome(k, attempt, &read, &node, read_2.as_ref()) {
            ReadOutcome::Next => None,
            ReadOutcome::ReadAgain(why) => {
                println!("{why}: read again in {VENUE_READ_DELAY:?}");
                return self.ask_read(k, attempt + 1);
            }
            ReadOutcome::CleanUp(why) => Some(why),
        };
        {
            let mut run = self.run.borrow_mut();
            run.ladder.reads.push(read);
            run.ladder.node.push(node);
        }
        if k == 4 {
            // The totals after step 4, whatever its read holds.
            let totals = self.totals();
            self.run.borrow_mut().ladder.totals[1] = totals;
        }
        if let Some(why) = failed {
            return self.clean_up(why);
        }
        match k {
            1 => {
                // Ladder B lands on the book as it is now.
                let checked = self
                    .quote
                    .as_ref()
                    .map(|q| check_ladder("B", &self.ladders[1], touch_of(q)));
                match checked {
                    Some(Ok(())) => self.send(List::B, LadderStage::ListB),
                    Some(Err(why)) => self.clean_up(format!("{why} at the latest quote: not sent")),
                    None => self.clean_up("no quote: ladder B not sent".to_owned()),
                }
            }
            2 => self.send(List::C, LadderStage::ListC),
            3 => {
                let sent = self.cancel_all_orders(self.instrument_id, None, None, false, None);
                self.enter(LadderStage::CancelAll, ANSWER_WAIT);
                if let Err(e) = sent {
                    self.clean_up(format!("cancel_all_orders: {e:#}"));
                }
            }
            _ => self.run.borrow_mut().done = true,
        }
    }

    /// `list` as one `submit_order_list` with `deriverse_mass_replace`, and
    /// the wait for its answers.
    fn send(&mut self, list: List, stage: LadderStage) {
        let Some(planned) = self
            .lists
            .as_ref()
            .map(|lists| lists[list as usize].clone())
        else {
            return;
        };
        let instrument_id = self.instrument_id;
        let orders: Vec<OrderAny> = planned
            .iter()
            .zip(list_ids(list, planned.len()))
            .map(|((side, quantity, price), cid)| {
                self.order().limit(
                    instrument_id,
                    *side,
                    *quantity,
                    *price,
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
                    Some(ClientOrderId::from(cid.as_str())),
                )
            })
            .collect();
        self.enter(stage, ANSWER_WAIT);
        if list == List::A {
            self.run.borrow_mut().submitted = true;
        }
        let params =
            serde_json::from_value::<Params>(serde_json::json!({"deriverse_mass_replace": true}));
        let sent = match params {
            Ok(params) => self.submit_order_list(orders, None, None, Some(params)),
            Err(e) => Err(e.into()),
        };
        if let Err(e) = sent {
            let why = format!("submit_order_list of list {list:?}: {e:#}");
            if list == List::A {
                // Nothing was sent: nothing to clean up.
                let mut run = self.run.borrow_mut();
                run.submitted = false;
                run.refused = Some(why);
                run.done = true;
            } else {
                self.clean_up(why);
            }
        }
    }

    /// An event `answer` of the order `cid`: one its step waits for moves the
    /// run on once the step's answers are all in; any other cleans up.
    fn answer(&mut self, cid: ClientOrderId, answer: Answer) {
        use LadderStage::{CancelAll, CleanUp, ListA, ListB, ListC, Read};
        let of = |list: List| cid.as_str().starts_with(list.prefix());
        let stage = self.stage.map(|(stage, _)| stage);
        let waited = match (answer, stage) {
            (_, Some(CleanUp)) => return self.end_clean_up(),
            // An order the venue placed at another price: its `OrderUpdated`
            // follows its `OrderAccepted`, after the step's last one too.
            (Answer::Accepted, Some(ListA)) | (Answer::Updated, Some(ListA | Read(1, _))) => {
                of(List::A)
            }
            (Answer::Accepted, Some(ListB)) | (Answer::Updated, Some(ListB | Read(2, _))) => {
                of(List::B)
            }
            (Answer::Canceled, Some(ListB)) => of(List::A),
            (Answer::Canceled, Some(CancelAll)) => of(List::B),
            (Answer::Rejected(code_130), Some(ListC)) => code_130 && of(List::C),
            _ => false,
        };
        if waited {
            self.next();
        } else {
            self.unexpected(format!("{cid} {answer:?} at {stage:?}"));
        }
    }

    /// The venue read after a step whose answers are all in.
    fn next(&mut self) {
        let Some((stage, _)) = self.stage else {
            return;
        };
        let all = |list: List, want: OrderStatus| {
            let ids = self.ids(list);
            let cache = self.cache();
            !ids.is_empty()
                && ids
                    .iter()
                    .all(|id| cache.order(id).is_some_and(|o| o.status() == want))
        };
        let k = match stage {
            LadderStage::ListA if all(List::A, OrderStatus::Accepted) => 1,
            LadderStage::ListB
                if all(List::A, OrderStatus::Canceled) && all(List::B, OrderStatus::Accepted) =>
            {
                2
            }
            LadderStage::ListC if all(List::C, OrderStatus::Rejected) => 3,
            LadderStage::CancelAll if all(List::B, OrderStatus::Canceled) => 4,
            _ => return,
        };
        self.ask_read(k, 1);
    }

    /// An event no step waits for.
    fn unexpected(&mut self, why: String) {
        self.run.borrow_mut().problems.push(why.clone());
        if matches!(self.stage, Some((LadderStage::CleanUp, _))) {
            self.end_clean_up();
        } else {
            self.clean_up(why);
        }
    }

    /// The clean-up ends once every order of the lists the cache holds is
    /// closed.
    fn end_clean_up(&mut self) {
        let closed = self.all_ids().iter().all(|id| {
            let cache = self.cache();
            cache.order(id).is_none_or(|o| o.is_closed())
        });
        if closed {
            self.run.borrow_mut().done = true;
        }
    }

    /// After `why`: one `cancel_all_orders` of the instrument, and the wait
    /// for the lists' orders to close.
    fn clean_up(&mut self, why: String) {
        let sent = match self.cancel_all_orders(self.instrument_id, None, None, false, None) {
            Ok(()) => "cancel_all_orders sent".to_owned(),
            Err(e) => format!("cancel_all_orders not sent ({e:#})"),
        };
        self.run.borrow_mut().cleanup = Some(format!("{why}: {sent}"));
        self.enter(LadderStage::CleanUp, CLEANUP_WAIT);
        self.end_clean_up();
    }

    /// The venue read it waits for, and the end of a wait, read every
    /// `TICK_EVERY`.
    fn tick(&mut self) {
        let Some((stage, ends)) = self.stage else {
            return;
        };
        if self.run.borrow().done {
            return;
        }
        if let LadderStage::Read(k, attempt) = stage {
            let read = self.run.borrow_mut().ladder.fresh.take();
            if let Some(read) = read {
                return self.after_read(k, attempt, read);
            }
        }
        if self.clock().timestamp_ns().as_u64() < ends {
            return;
        }
        match stage {
            LadderStage::CleanUp => self.run.borrow_mut().done = true,
            LadderStage::Read(0, _) => {
                self.refuse(format!("no venue read within {ANSWER_WAIT:?}: not sent"));
            }
            _ => self.clean_up(format!("no answer within {ANSWER_WAIT:?} at {stage:?}")),
        }
    }
}

nautilus_strategy!(Ladderer, {
    fn on_order_denied(&mut self, event: OrderDenied) {
        self.step(event.client_order_id, format!("Denied({})", event.reason));
        self.unexpected(format!("{} denied", event.client_order_id));
    }

    fn on_order_submitted(&mut self, event: OrderSubmitted) {
        self.step(event.client_order_id, "Submitted".to_owned());
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        let step = format!("Accepted {}", event.venue_order_id);
        self.step(event.client_order_id, step);
        self.answer(event.client_order_id, Answer::Accepted);
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        let id = event
            .venue_order_id
            .map(|v| v.to_string())
            .unwrap_or_default();
        let price = event.price.map(|p| p.to_string()).unwrap_or_default();
        self.step(event.client_order_id, format!("Updated {id} {price}"));
        self.answer(event.client_order_id, Answer::Updated);
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        let id = event
            .venue_order_id
            .map(|v| v.to_string())
            .unwrap_or_default();
        self.step(event.client_order_id, format!("Canceled {id}"));
        self.answer(event.client_order_id, Answer::Canceled);
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.step(event.client_order_id, format!("Rejected({})", event.reason));
        let code_130 = names_130(event.reason.as_str());
        self.answer(event.client_order_id, Answer::Rejected(code_130));
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.run.borrow_mut().fills.push(Fill {
            qty: event.last_qty,
            px: event.last_px,
            liquidity: event.liquidity_side,
            commission: event.commission,
            reconciliation: event.reconciliation,
        });
        self.step(event.client_order_id, "Filled".to_owned());
        self.unexpected(format!("{} filled", event.client_order_id));
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        self.step(
            event.client_order_id,
            format!("CancelRejected({})", event.reason),
        );
        self.unexpected(format!("{} cancel rejected", event.client_order_id));
    }

    fn on_order_cancel_denied(&mut self, event: OrderCancelDenied) {
        self.step(
            event.client_order_id,
            format!("CancelDenied({})", event.reason),
        );
        self.unexpected(format!("{} cancel denied", event.client_order_id));
    }

    fn on_order_modify_rejected(&mut self, event: OrderModifyRejected) {
        self.step(
            event.client_order_id,
            format!("ModifyRejected({})", event.reason),
        );
        self.unexpected(format!("{} modify rejected", event.client_order_id));
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        self.step(
            event.client_order_id,
            format!("ModifyDenied({})", event.reason),
        );
        self.unexpected(format!("{} modify denied", event.client_order_id));
    }
});

impl fmt::Debug for Ladderer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ladderer")
            .field("stage", &self.stage)
            .finish_non_exhaustive()
    }
}

impl DataActor for Ladderer {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(self.instrument_id, None, None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let first = self.quote.is_none();
        self.quote = Some(*quote);
        if first {
            self.start(quote);
        }
        Ok(())
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == TICK {
            self.tick();
        }
        Ok(())
    }
}

/// `rest-ladder`'s direct reads of the venue, beside the node: the
/// wallet's resting orders on the instrument (spec §1.8 order-state read)
/// and its lamports.
struct VenueReader {
    rpc: DeriverseRpcClient,
    ctx: VenueContext,
    meta: InstrMeta,
}

impl VenueReader {
    /// From the execution client's config: its endpoint, the venue
    /// directory, the wallet of its keypair (its public key; the key is
    /// dropped here) and `INSTRUMENT_ID`'s instrument.
    async fn new(config: &DeriverseExecClientConfig, keypair: &str) -> anyhow::Result<Self> {
        let rpc = config.rpc_client()?;
        let program_id = Pubkey::from_str(&config.effective_program_id())?;
        let dir = resolve_directory(&rpc, &program_id, config.effective_program_version()).await?;
        let wallet = signer_pubkey(&load_signing_key(Path::new(keypair))?);
        let wanted = InstrumentId::from(INSTRUMENT_ID);
        let meta = dir
            .instruments
            .values()
            .find(|meta| {
                instrument_from_meta(meta, &dir, Default::default())
                    .is_some_and(|(id, _)| id == wanted)
            })
            .cloned()
            .with_context(|| format!("{INSTRUMENT_ID} is not in the venue directory"))?;
        Ok(Self {
            rpc,
            ctx: VenueContext::new(dir, wallet),
            meta,
        })
    }

    async fn read(&self) -> Result<VenueRead, String> {
        let state = read_order_state(&self.rpc, &self.ctx, &self.meta)
            .await
            .map_err(|e| format!("{e:#}"))?;
        let lamports = self
            .rpc
            .get_balance(&self.ctx.signer.to_string())
            .await
            .map_err(|e| format!("{e:#}"))?;
        let mut orders: Vec<(i64, u8, i64, i64)> = state
            .orders
            .iter()
            .map(|o| (o.order_id, o.side, o.price, o.remaining))
            .collect();
        orders.sort_unstable();
        Ok(VenueRead {
            instr_id: self.meta.instr_id,
            orders,
            lamports,
        })
    }
}

/// The venue read the strategy asked for, made by `read`
/// `VENUE_READ_DELAY` after the ask, for the strategy to take.
async fn serve_read<F>(run: &RefCell<Run>, read: impl FnOnce() -> F)
where
    F: Future<Output = Result<VenueRead, String>>,
{
    if !run.borrow().ladder.read_due {
        return;
    }
    tokio::time::sleep(VENUE_READ_DELAY).await;
    let read = read().await;
    let mut run = run.borrow_mut();
    run.ladder.fresh = Some(read);
    run.ladder.read_due = false;
}

/// A failed run that sent a list: what the venue holds after its
/// clean-up, made by `read` `VENUE_READ_DELAY` after the run's end.
async fn read_left<F>(run: &RefCell<Run>, read: impl FnOnce() -> F)
where
    F: Future<Output = Result<VenueRead, String>>,
{
    let failed = {
        let run = run.borrow();
        run.submitted && (run.cleanup.is_some() || !run.problems.is_empty())
    };
    if failed {
        tokio::time::sleep(VENUE_READ_DELAY).await;
        let read = read().await;
        run.borrow_mut().ladder.left = Some(read);
    }
}

/// `raw` ≥ 0 at nine decimals.
fn nine(raw: i64) -> String {
    format!("{}.{:09}", raw / 1_000_000_000, raw % 1_000_000_000)
}

fn side_name(side: u8) -> &'static str {
    if side == 0 {
        "bid"
    } else {
        "ask"
    }
}

/// A number of digits with at most `LADDER_DECIMALS` after its point, raw.
fn raw_of(text: &str) -> Option<i64> {
    let (whole, part) = text.split_once('.').unwrap_or((text, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() || part.len() > LADDER_DECIMALS as usize || !digits(whole) || !digits(part)
    {
        return None;
    }
    let whole: i64 = whole.parse().ok()?;
    let part: i64 = format!("{part:0<9}").parse().ok()?;
    whole.checked_mul(1_000_000_000)?.checked_add(part)
}

/// The quotes of a ladder file, in its order (module doc). `Err`: the first
/// line that is no quote, by its number.
fn ladder_quotes(text: &str) -> Result<Vec<LadderQuote>, String> {
    text.lines()
        .enumerate()
        .map(|(at, line)| (at + 1, line.trim()))
        .filter(|(_, line)| !line.is_empty() && !line.starts_with('#'))
        .map(|(n, line)| {
            let words: Vec<&str> = line.split_whitespace().collect();
            let [side, price, qty] = words[..] else {
                return Err(format!("line {n}: not `bid|ask <price> <qty>`"));
            };
            let side = match side {
                "bid" => 0,
                "ask" => 1,
                _ => return Err(format!("line {n}: the side is not bid or ask")),
            };
            let positive = |text: &str, what: &str| {
                raw_of(text).filter(|raw| *raw > 0).ok_or_else(|| {
                    format!("line {n}: the {what} is no number above 0 with at most nine decimals")
                })
            };
            Ok(LadderQuote {
                side,
                price_raw: positive(price, "price")?,
                qty_raw: positive(qty, "quantity")?,
            })
        })
        .collect()
}

/// Ladders A and B, from the files of `--ladder-a` and `--ladder-b`.
fn read_ladders(cli: &CliArgs) -> anyhow::Result<[Vec<LadderQuote>; 2]> {
    let read = |flag: &str| -> anyhow::Result<Vec<LadderQuote>> {
        let text = std::fs::read_to_string(cli.required(flag)?)
            .with_context(|| format!("{flag}: the file is not read"))?;
        ladder_quotes(&text).map_err(|why| anyhow::anyhow!("{flag}: {why}"))
    };
    Ok([read("--ladder-a")?, read("--ladder-b")?])
}

/// The bids and the asks of a ladder.
fn sides_of(quotes: &[LadderQuote]) -> (usize, usize) {
    let bids = quotes.iter().filter(|q| q.side == 0).count();
    (bids, quotes.len() - bids)
}

/// The best bid and ask of `quote`, raw.
fn touch_of(quote: &QuoteTick) -> (i64, i64) {
    (
        price_to_raw(quote.bid_price.as_f64()),
        price_to_raw(quote.ask_price.as_f64()),
    )
}

/// Whether a quote at `price_raw` rests `REST_BELOW_BPS_MIN` bps or more
/// behind `touch_raw`, the best price of its own side: a bid at or under
/// `touch·(10 000 − min) / 10 000`, an ask at or over `touch·(10 000 + min)
/// / 10 000`.
fn rests_behind_touch(side: u8, price_raw: i64, touch_raw: i64) -> bool {
    let price = i128::from(price_raw) * 10_000;
    let (touch, min) = (i128::from(touch_raw), i128::from(REST_BELOW_BPS_MIN));
    if side == 0 {
        price <= touch * (10_000 - min)
    } else {
        price >= touch * (10_000 + min)
    }
}

/// Why ladder `name` is not sent against the touch `(best bid, best ask)`,
/// raw: no quote, more than `MASS_REPLACE_MAX`; a quantity under the venue's
/// minimum at the quote's price (`instr0_min_qty_raw`) or over one and a half
/// times it, a price that is not a multiple of the venue's price step at that
/// price, a quote less than
/// `REST_BELOW_BPS_MIN` bps behind the touch of its side; a bid at or above
/// an ask.
fn check_ladder(name: &str, quotes: &[LadderQuote], (bid, ask): (i64, i64)) -> Result<(), String> {
    if quotes.is_empty() {
        return Err(format!("ladder {name} holds no quote"));
    }
    if quotes.len() > MASS_REPLACE_MAX {
        return Err(format!(
            "ladder {name} holds {} quotes, more than {MASS_REPLACE_MAX}",
            quotes.len()
        ));
    }
    for q in quotes {
        let side = side_name(q.side);
        let shown = format!(
            "ladder {name}: {side} {} {}",
            nine(q.price_raw),
            nine(q.qty_raw)
        );
        let least = instr0_min_qty_raw(q.price_raw);
        let most = least / 2 * 3;
        if !(least..=most).contains(&q.qty_raw) {
            return Err(format!(
                "{shown}: a quantity outside {} to {} at that price",
                nine(least),
                nine(most)
            ));
        }
        let step = spot_price_step_raw(q.price_raw);
        if q.price_raw % step != 0 {
            return Err(format!(
                "{shown}: a price that is not a multiple of the venue's step {} at that price",
                nine(step)
            ));
        }
        let touch = if q.side == 0 { bid } else { ask };
        if !rests_behind_touch(q.side, q.price_raw, touch) {
            return Err(format!(
                "{shown}: less than {REST_BELOW_BPS_MIN} bps behind the best {side} {}",
                nine(touch)
            ));
        }
    }
    let price = |side: u8| {
        quotes
            .iter()
            .filter(move |q| q.side == side)
            .map(|q| q.price_raw)
    };
    if let (Some(top), Some(low)) = (price(0).max(), price(1).min()) {
        if top >= low {
            return Err(format!(
                "ladder {name}: a bid {} at or above an ask {}",
                nine(top),
                nine(low)
            ));
        }
    }
    Ok(())
}

/// `rest-ladder`'s lists over the first quote, from what the node holds:
/// `open` orders on the instrument. A and B as their ladders give them, C one
/// bid of `SHORT_QTY_RAW` at B's lowest bid price. `Err`: why nothing is
/// sent.
fn plan_ladder(
    ladders: &[Vec<LadderQuote>; 2],
    quote: &QuoteTick,
    open: usize,
) -> Result<[NtList; 3], String> {
    if open != 0 {
        return Err(format!(
            "the node holds {open} open order(s) on {INSTRUMENT_ID}: not sent"
        ));
    }
    let touch = touch_of(quote);
    for (name, ladder) in [("A", &ladders[0]), ("B", &ladders[1])] {
        check_ladder(name, ladder, touch).map_err(|why| format!("{why}: not sent"))?;
    }
    let Some(lowest) = ladders[1]
        .iter()
        .filter(|q| q.side == 0)
        .map(|q| q.price_raw)
        .min()
    else {
        return Err("ladder B holds no bid, and step 3 bids at its lowest: not sent".to_owned());
    };
    let short = LadderQuote {
        side: 0,
        price_raw: lowest,
        qty_raw: SHORT_QTY_RAW,
    };
    let exponent = -(LADDER_DECIMALS as i8);
    let nt = |q: &LadderQuote| -> Option<(OrderSide, Quantity, Price)> {
        let side = if q.side == 0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mantissa = u64::try_from(q.qty_raw).ok()?;
        let quantity =
            Quantity::from_mantissa_exponent_checked(mantissa, exponent, quote.bid_size.precision)
                .ok()?;
        let price =
            Price::from_mantissa_exponent_checked(q.price_raw, exponent, quote.bid_price.precision)
                .ok()?;
        Some((side, quantity, price))
    };
    let list = |quotes: &[LadderQuote]| quotes.iter().map(nt).collect::<Option<NtList>>();
    match (list(&ladders[0]), list(&ladders[1]), list(&[short])) {
        (Some(a), Some(b), Some(c)) => Ok([a, b, c]),
        _ => Err("a price or a quantity is none Nautilus holds: not sent".to_owned()),
    }
}

/// What venue read `attempt` of step `k` prints: its orders and the
/// wallet's lamports.
fn read_lines(k: usize, attempt: usize, read: &Result<VenueRead, String>) -> Vec<String> {
    let name = match k {
        0 => "venue read 0".to_owned(),
        _ => format!("venue read {k}, {attempt} of {READS_PER_STEP}"),
    };
    let read = match read {
        Ok(read) => read,
        Err(e) => return vec![format!("{name} failed: {e}")],
    };
    let (bids, asks) = read.sides();
    let head = format!(
        "{name}: {bids} bid(s), {asks} ask(s); wallet {} lamports",
        read.lamports
    );
    std::iter::once(head)
        .chain(read.orders.iter().map(|&(id, side, price, left)| {
            format!(
                "  venue {} {} {} {}-{id}",
                side_name(side),
                nine(price),
                nine(left),
                read.instr_id
            )
        }))
        .collect()
}

/// Whether venue read `k` (1 to 4) holds what step `k` leaves. Reads 1
/// and 2: the node's open orders `node` and no other, each under the venue
/// order id the node holds it by, with the node's side, price and
/// remaining; read 3: the orders of `read_2`, step 2's read; read 4: no
/// order. `Err`: a failed read, or what each side holds.
fn read_holds(
    k: usize,
    read: &Result<VenueRead, String>,
    node: &[Held],
    read_2: Option<&VenueRead>,
) -> Result<(), String> {
    let read = read
        .as_ref()
        .map_err(|e| format!("venue read {k} failed: {e}"))?;
    let venue = read.held();
    let (holds, other) = match k {
        1 | 2 => (venue == node, format!("the node's open orders {node:?}")),
        3 => (
            read_2.is_some_and(|two| two.orders == read.orders),
            format!("venue read 2 {:?}", read_2.map(VenueRead::held)),
        ),
        _ => (venue.is_empty(), "no order".to_owned()),
    };
    if holds {
        Ok(())
    } else {
        Err(format!("venue read {k} holds {venue:?}, not {other}"))
    }
}

/// What follows venue read `attempt` of step `k`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ReadOutcome {
    /// It holds what the step leaves: the next step is sent, or, after step
    /// 4, the run ends.
    Next,
    /// It does not, and fewer than `READS_PER_STEP` reads were made: another
    /// read, `VENUE_READ_DELAY` later. Why.
    ReadAgain(String),
    /// It does not, and it is the last: the clean-up, no further step. Why.
    CleanUp(String),
}

/// [`ReadOutcome`] of venue read `attempt` of step `k`, by [`read_holds`]; a
/// failed read holds nothing.
fn read_outcome(
    k: usize,
    attempt: usize,
    read: &Result<VenueRead, String>,
    node: &[Held],
    read_2: Option<&VenueRead>,
) -> ReadOutcome {
    match read_holds(k, read, node, read_2) {
        Ok(()) => ReadOutcome::Next,
        Err(why) if attempt < READS_PER_STEP => {
            ReadOutcome::ReadAgain(format!("{why} ({attempt} of {READS_PER_STEP})"))
        }
        Err(why) => ReadOutcome::CleanUp(format!("{why} ({attempt} of {READS_PER_STEP})")),
    }
}

/// The venue order ids the orders of `list` were accepted under, as their
/// steps name them.
fn accepted_ids(steps: &[String], list: List) -> BTreeSet<String> {
    steps
        .iter()
        .filter(|s| s.starts_with(list.prefix()))
        .filter_map(|s| {
            let mut words = s.split(' ').skip(1);
            (words.next() == Some("Accepted"))
                .then(|| words.next().map(str::to_owned))
                .flatten()
        })
        .collect()
}

/// `Err`: why `run` does not pass `rest-ladder` (module doc).
fn verdict_ladder(run: &Run) -> Result<(), String> {
    if !run.submitted {
        return Err(format!(
            "no two-sided quote within {RUN_WAIT:?}: nothing sent"
        ));
    }
    let ladder = &run.ladder;
    // The steps of `cid`, after its id.
    let steps = |cid: &str| -> Vec<String> {
        run.steps
            .iter()
            .filter_map(|s| s.strip_prefix(cid)?.strip_prefix(' '))
            .map(str::to_owned)
            .collect()
    };
    let kind = |step: &String| step.split([' ', '(']).next().unwrap_or_default().to_owned();
    let mut why = Vec::new();
    let [a, b] = ladder.sizes.map(|(bids, asks)| bids + asks);
    for (list, n) in [(List::A, a), (List::B, b)] {
        for cid in list_ids(list, n) {
            let kinds: Vec<String> = steps(&cid).iter().map(kind).collect();
            let shape = kinds.len() >= 3
                && kinds[..2] == ["Submitted", "Accepted"]
                && kinds.last().is_some_and(|k| k == "Canceled")
                && kinds[2..kinds.len() - 1].iter().all(|k| k == "Updated");
            if !shape {
                why.push(format!(
                    "{cid} events {kinds:?}, expected Submitted, Accepted, (Updated), Canceled"
                ));
            }
        }
    }
    for cid in list_ids(List::C, 1) {
        let got = steps(&cid);
        let refused = matches!(&got[..], [submitted, rejected]
            if submitted == "Submitted"
                && rejected.starts_with("Rejected(")
                && names_130(rejected));
        if !refused {
            why.push(format!(
                "{cid} events {got:?}, expected Submitted, Rejected with the venue's error 130"
            ));
        }
    }
    for (cid, status, filled) in &ladder.orders {
        let want = if cid.starts_with(LIST_C) {
            OrderStatus::Rejected
        } else {
            OrderStatus::Canceled
        };
        if *status != want || !filled.is_zero() {
            why.push(format!("{cid} ended {status}, {filled} filled"));
        }
    }
    if ladder.orders.len() != a + b + 1 {
        why.push(format!(
            "the node holds {} of the {} orders of the three lists",
            ladder.orders.len(),
            a + b + 1
        ));
    }
    if ladder.reads.len() < 5 {
        why.push(format!(
            "{} of the 5 venue reads were made",
            ladder.reads.len()
        ));
    }
    let read = |k: usize| ladder.reads.get(k).and_then(|r| r.as_ref().ok());
    for (k, (read_k, node)) in ladder.reads.iter().skip(1).zip(&ladder.node).enumerate() {
        if let Err(e) = read_holds(k + 1, read_k, node, read(2)) {
            why.push(e);
        }
    }
    for (k, sizes) in [(1, ladder.sizes[0]), (2, ladder.sizes[1])] {
        let Some(read) = read(k) else {
            continue;
        };
        if read.sides() != sizes {
            why.push(format!(
                "venue read {k} holds {:?} bids and asks, the list {sizes:?}",
                read.sides()
            ));
        }
    }
    // The node names each order of A by the venue order id the venue gave it.
    let a_ids = accepted_ids(&run.steps, List::A);
    if let Some(one) = read(1) {
        if one.ids() != a_ids {
            why.push(format!(
                "list A was accepted under {a_ids:?}, venue read 1 holds {:?}",
                one.ids()
            ));
        }
    }
    if let Some(two) = read(2) {
        let ids = two.ids();
        let kept: Vec<&String> = ids.intersection(&a_ids).collect();
        if !kept.is_empty() {
            why.push(format!("venue read 2 still holds list A's {kept:?}"));
        }
    }
    if !run.fills.is_empty() {
        why.push(format!(
            "{} fill(s) of orders that were to rest and be cancelled",
            run.fills.len()
        ));
    }
    why.extend(run.problems.iter().cloned());
    if let Some(cleanup) = &run.cleanup {
        why.push(format!("clean-up: {cleanup}"));
    }
    if !run.done {
        why.push("the node stopped before the run's end".to_owned());
    }
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("; "))
    }
}

/// What `rest-ladder` prints before its steps line: how each list's orders
/// ended at the node, the account's totals and the wallet's lamports before
/// step 1 and after step 4 with their differences, and, on a failed run
/// that sent a list, what the venue held after the clean-up, each order
/// with the command that removes it.
fn ladder_run_lines(run: &Run, keypair: &str, failed: bool) -> Vec<String> {
    let ladder = &run.ladder;
    let mut lines = Vec::new();
    for list in [List::A, List::B, List::C] {
        let mut ended: std::collections::BTreeMap<String, usize> = Default::default();
        for (_, status, _) in ladder
            .orders
            .iter()
            .filter(|(cid, ..)| cid.starts_with(list.prefix()))
        {
            *ended.entry(status.to_string()).or_default() += 1;
        }
        if !ended.is_empty() {
            let shown: Vec<String> = ended.iter().map(|(s, n)| format!("{n} {s}")).collect();
            lines.push(format!("list {list:?}: {}", shown.join(", ")));
        }
    }
    let shown = |totals: Option<(Money, Money)>| {
        totals.map_or("unknown".to_owned(), |(base, quote)| {
            format!("{base}, {quote}")
        })
    };
    let [before, after] = ladder.totals;
    let mut totals = format!(
        "account totals before step 1: {}; after step 4: {}",
        shown(before),
        shown(after)
    );
    if let (Some((b0, q0)), Some((b1, q1))) = (before, after) {
        totals.push_str(&format!("; difference {}, {}", b1 - b0, q1 - q0));
    }
    lines.push(totals);
    let lamports = |k: usize| {
        ladder
            .reads
            .get(k)
            .and_then(|r| r.as_ref().ok())
            .map(|r| r.lamports)
    };
    let shown = |l: Option<u64>| l.map_or("unknown".to_owned(), |l| format!("{l} lamports"));
    let mut wallet = format!(
        "wallet before step 1: {}; after step 4: {}",
        shown(lamports(0)),
        shown(lamports(4))
    );
    if let (Some(l0), Some(l4)) = (lamports(0), lamports(4)) {
        wallet.push_str(&format!(
            "; difference {} lamports",
            i128::from(l4) - i128::from(l0)
        ));
    }
    lines.push(wallet);
    if !(failed && run.submitted) {
        return lines;
    }
    match &ladder.left {
        Some(Ok(read)) if read.orders.is_empty() => lines.push(
            "the venue read after the clean-up holds no order of the wallet on the instrument"
                .to_owned(),
        ),
        Some(Ok(read)) => {
            for &(id, side, price, left) in &read.orders {
                let vid = format!("{}-{id}", read.instr_id);
                let side = side_name(side);
                let command = remove_command_on(keypair, &vid, side).unwrap_or_default();
                lines.push(format!(
                    "venue order {vid} ({side}) {} {} rests after the clean-up; it is removed \
                     with: {command}",
                    nine(price),
                    nine(left)
                ));
            }
        }
        _ => lines.push(
            "what rests after the clean-up was not read; read what the wallet has resting with \
             `drv-exec-live gate0`"
                .to_owned(),
        ),
    }
    lines
}

/// A resting command's order over the first quote, from what the node
/// holds: `open` orders on the instrument, `free` the free balance of its
/// quote currency. The venue's minimum at the order's price at the best bid
/// less `--below-bps` (`rest-cancel`, `rest-mass-cancel`), or `--qty`, else
/// that minimum, at the best bid (`rest-touch`), floored to the venue's price
/// step; a `--qty` under the minimum at the order's price is refused. `Err`:
/// why it is not sent.
fn plan_rest(
    rung: Rung,
    quote: &QuoteTick,
    open: usize,
    free: Option<Money>,
) -> Result<(Quantity, Price), String> {
    if open != 0 {
        return Err(format!(
            "the node holds {open} open order(s) on {INSTRUMENT_ID}: not sent"
        ));
    }
    let (below_bps, given) = match rung {
        Rung::RestCancel { below_bps } | Rung::RestMassCancel { below_bps } => (below_bps, None),
        Rung::RestTouch { qty, .. } => (0, qty),
        Rung::IocNomatch
        | Rung::IocFill
        | Rung::PostOnly
        | Rung::RestReplace { .. }
        | Rung::RestLadder => {
            return Err(format!("{rung:?} is no single resting order: not sent"));
        }
    };
    let ask = price_to_raw(quote.ask_price.as_f64());
    let price_raw = bid_below_raw(price_to_raw(quote.bid_price.as_f64()), below_bps);
    if price_raw <= 0 || price_raw >= ask {
        return Err(format!(
            "a bid at {price_raw} raw is not under the best ask {ask}: not sent"
        ));
    }
    let px = price_raw as f64 / DF as f64;
    let least = min_qty_at(OrderSide::Buy, price_raw);
    let qty = match given {
        Some(q) if qty_to_raw(q, LADDER_DECIMALS) < instr0_min_qty_raw(price_raw) => {
            return Err(format!(
                "--qty {q} is under the venue's minimum {least} at {px}: not sent"
            ));
        }
        Some(q) => q,
        None => least,
    };
    if qty * px > MAX_NOTIONAL_USD {
        return Err(format!(
            "{qty} × {px} is above {MAX_NOTIONAL_USD} USD: not sent"
        ));
    }
    let exponent = -(PRICE_PRECISION as i8);
    let (Ok(quantity), Ok(price)) = (
        Quantity::new_checked(qty, quote.bid_size.precision),
        Price::from_mantissa_exponent_checked(price_raw, exponent, quote.bid_price.precision),
    ) else {
        return Err(format!(
            "{qty} at {px} is no quantity and price Nautilus holds: not sent"
        ));
    };
    let Some(free) = free else {
        return Err(format!(
            "the node holds no balance of the quote currency in {ACCOUNT_ID}: not sent"
        ));
    };
    if free.as_decimal() < quantity.as_decimal() * price.as_decimal() {
        return Err(format!(
            "free {free} does not cover the {quantity} × {price} the order locks: not sent"
        ));
    }
    Ok((quantity, price))
}

/// What the fills add up to.
fn filled_total(fills: &[Fill]) -> Quantity {
    fills.iter().map(|f| f.qty).sum()
}

/// `Err`: why `run`, which sent its order or found no quote, does not pass
/// the resting command `rung` (module doc).
fn verdict_rest(rung: Rung, run: &Run) -> Result<(), String> {
    if !run.submitted {
        return Err(format!(
            "no two-sided quote within {RUN_WAIT:?}: nothing sent"
        ));
    }
    let steps: Vec<&str> = run.steps.iter().map(String::as_str).collect();
    let ended = run.order.map(|(status, _)| status);
    let mut why = Vec::new();
    if let Rung::RestCancel { .. } | Rung::RestMassCancel { .. } = rung {
        let shape = matches!(
            steps[..],
            ["Submitted", "Accepted", "Canceled"]
                | ["Submitted", "Accepted", "Updated", "Canceled"]
        );
        if !shape {
            why.push(format!(
                "events {steps:?}, expected [Submitted, Accepted, (Updated), Canceled]"
            ));
        }
        if !run.fills.is_empty() {
            why.push(format!(
                "{} fill(s) of an order that was to rest and be cancelled",
                run.fills.len()
            ));
        }
    } else {
        let tail = match steps[..] {
            ["Submitted", "Accepted", "Updated", ref tail @ ..] => Some(tail),
            ["Submitted", "Accepted", ref tail @ ..] => Some(tail),
            _ => None,
        };
        let refusal = |s: &&str| s.starts_with("CancelRejected(") || s.starts_with("CancelDenied(");
        let later = |s: &&str| *s == "Filled" || *s == "Canceled" || refusal(s);
        if !tail.is_some_and(|t| t.iter().all(later)) {
            why.push(format!(
                "events {steps:?}, expected [Submitted, Accepted, (Updated)], then Filled, \
                 Canceled, CancelRejected, CancelDenied only"
            ));
        }
        for f in &run.fills {
            if f.liquidity != LiquiditySide::Maker || Some(f.px) != run.price {
                why.push(format!(
                    "fill {} at {}, {}: expected a maker fill at the order's price {:?}",
                    f.qty, f.px, f.liquidity, run.price
                ));
            }
        }
        // A refused cancel: the order ends FILLED, or, each refusal being
        // that the venue held it no more, CANCELED.
        let gone = |s: &&str| s.ends_with("(DERIVERSE_NOT_RESTING)");
        let refused_ok = match ended {
            Some(OrderStatus::Filled) => true,
            Some(OrderStatus::Canceled) => steps.iter().filter(|s| refusal(s)).all(gone),
            _ => false,
        };
        if steps.iter().any(refusal) && !refused_ok {
            why.push(
                "its cancel was refused and the order did not end FILLED, or CANCELED after \
                 each refusal as not resting"
                    .to_owned(),
            );
        }
        let total = filled_total(&run.fills);
        if run.order.map(|(_, filled)| filled) != Some(total) {
            why.push(format!(
                "the fills sum to {total} and the node's order holds {:?}",
                run.order
            ));
        }
    }
    let closed = match rung {
        Rung::RestCancel { .. } | Rung::RestMassCancel { .. } => run
            .order
            .is_some_and(|(status, filled)| status == OrderStatus::Canceled && filled.is_zero()),
        _ => matches!(ended, Some(OrderStatus::Filled | OrderStatus::Canceled)),
    };
    if !closed {
        why.push(format!("the order ended {:?}", run.order));
    }
    if let Some(cleanup) = &run.cleanup {
        why.push(format!("clean-up: {cleanup}"));
    }
    if !run.done {
        why.push("the node stopped before the order's end".to_owned());
    }
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("; "))
    }
}

/// The `drv-spot-order` command that takes the bid `venue_order_id`
/// (`<instrument id>-<order id>`) off the book.
fn remove_command(keypair: &str, venue_order_id: &str) -> Option<String> {
    remove_command_on(keypair, venue_order_id, "bid")
}

/// The `drv-spot-order` command that takes the order `venue_order_id` on
/// `side` (`bid` or `ask`) off the book.
fn remove_command_on(keypair: &str, venue_order_id: &str, side: &str) -> Option<String> {
    let (instr, order_id) = venue_order_id.split_once('-')?;
    let (instr, order_id) = (instr.parse::<u32>().ok()?, order_id.parse::<i64>().ok()?);
    Some(format!(
        "drv-spot-order cancel --keypair {keypair} --instr {instr} --side {side} --order-id \
         {order_id}"
    ))
}

/// What `rest-replace` prints before its steps line: each order's status at
/// the node and, on a failed run that sent its orders, the last venue order
/// id of each with the command that removes it, and where to read the
/// wallet's resting orders when a replace the node did not see moved one.
fn replace_run_lines(run: &Run, keypair: &str, failed: bool) -> Vec<String> {
    let mut lines: Vec<String> = run
        .pair
        .iter()
        .map(|(cid, status, filled)| format!("{cid}: {status}, {filled} filled"))
        .collect();
    if !(failed && run.submitted) {
        return lines;
    }
    for side in ["bid", "ask"] {
        let last = venue_order_ids(&run.steps, side).pop();
        lines.push(
            match last.and_then(|id| Some((remove_command_on(keypair, &id, side)?, id))) {
                Some((command, id)) => format!(
                    "venue order {id} ({side}); if it still rests, it is removed with: {command}"
                ),
                None => format!(
                    "no venue order id was seen of the {side}; read what the wallet has \
                     resting with `drv-exec-live gate0`"
                ),
            },
        );
    }
    lines.push(
        "these are the last ids the node saw: a replace it did not see moves an order to a new \
         id, and `drv-exec-live gate0` reads what the wallet has resting"
            .to_owned(),
    );
    lines
}

/// What a resting command prints before its steps line: each fill, the
/// node's order when `rest-touch`'s fill wait ended with it open, the total
/// of the fills beside the node's order, and, on a failed run that sent its
/// order, the venue order id and the command that removes it.
fn rest_lines(run: &Run, keypair: &str, failed: bool) -> Vec<String> {
    let mut lines: Vec<String> = run
        .fills
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let commission = f.commission.map_or("none".to_owned(), |c| c.to_string());
            let booked = if f.reconciliation {
                "booked from a status report"
            } else {
                "booked from the event"
            };
            format!(
                "fill {}: {} at {}, {}, commission {commission}, reconciliation {} ({booked})",
                i + 1,
                f.qty,
                f.px,
                f.liquidity,
                f.reconciliation
            )
        })
        .collect();
    if let Some((status, filled, left)) = run.wait_end {
        lines.push(format!(
            "the fill wait ended with the node's order {status}, {filled} filled, {left} left"
        ));
    }
    let node = run.order.map_or("none".to_owned(), |(status, filled)| {
        format!("{status}, {filled} filled")
    });
    lines.push(format!(
        "filled {}; the node's order: {node}",
        filled_total(&run.fills)
    ));
    if failed && run.submitted {
        let removal = run
            .venue_order_id
            .as_deref()
            .and_then(|vid| Some((vid, remove_command(keypair, vid)?)));
        lines.push(match removal {
            Some((vid, command)) => format!(
                "venue order {vid}, {node} at the node; if it still rests, it is removed \
                 with: {command}"
            ),
            None => "no venue order id was seen; read what the wallet has resting with \
                     `drv-exec-live gate0`"
                .to_owned(),
        });
    }
    lines
}

/// `Err`: why `run` does not pass `rung`.
fn verdict(rung: Rung, run: &Run) -> Result<(), String> {
    if let Some(why) = &run.refused {
        return Err(why.clone());
    }
    let steps: Vec<&str> = run.steps.iter().map(String::as_str).collect();
    let ok = match rung {
        Rung::IocNomatch => {
            matches!(
                steps[..],
                ["Submitted", "Canceled"] | ["Submitted", "Accepted", "Canceled"]
            ) && run
                .order
                .is_some_and(|(status, filled)| status == OrderStatus::Canceled && filled.is_zero())
        }
        Rung::IocFill => {
            steps.len() >= 3
                && steps[..2] == ["Submitted", "Accepted"]
                && steps[2..].iter().all(|s| *s == "Filled")
                && run.order.is_some_and(|(status, filled)| {
                    status == OrderStatus::Filled
                        && run.price.is_some_and(|px| {
                            filled.as_f64() == min_qty_at(OrderSide::Buy, price_to_raw(px.as_f64()))
                        })
                })
        }
        Rung::PostOnly => steps[..] == ["Denied(UNSUPPORTED_POST_ONLY)"],
        Rung::RestCancel { .. } | Rung::RestMassCancel { .. } | Rung::RestTouch { .. } => {
            return verdict_rest(rung, run)
        }
        Rung::RestReplace { .. } => return verdict_replace(run),
        Rung::RestLadder => return verdict_ladder(run),
    };
    if ok {
        Ok(())
    } else if run.done {
        Err(format!("the order ended {:?}", run.order))
    } else {
        Err(format!("no last event within {RUN_WAIT:?}"))
    }
}

/// What the strategy saw, and how the node ended. `Err`: the node was not
/// built.
async fn run(rung: Rung, cli: &CliArgs) -> anyhow::Result<(Run, anyhow::Result<()>)> {
    let endpoint = cli.endpoint();
    let data_config = DeriverseDataClientConfig::default().with_endpoint(&endpoint);
    let exec_config = DeriverseExecClientConfig {
        keypair_path: Some(cli.required("--keypair")?.into()),
        ..Default::default()
    }
    .with_endpoint(&endpoint);
    eprintln!("data {}", data_config.endpoints()?);
    eprintln!("exec {}", exec_config.endpoints()?);
    // `rest-ladder`: its ladders, and its reads of the venue beside the node.
    let (ladders, reader) = match rung {
        Rung::RestLadder => {
            let ladders = read_ladders(cli)?;
            let reader = VenueReader::new(&exec_config, cli.required("--keypair")?).await?;
            (ladders, Some(reader))
        }
        _ => (Default::default(), None),
    };

    // Every engine at its default config.
    let mut node = LiveNode::builder(TraderId::from("DRV-NODE-001"), Environment::Live)?
        .with_name("drv-node".to_string())
        .add_data_client(
            None,
            Box::new(DeriverseDataClientFactory),
            Box::new(data_config),
        )?
        .add_exec_client(
            None,
            Box::new(DeriverseExecutionClientFactory::new(AccountId::from(
                ACCOUNT_ID,
            ))),
            Box::new(exec_config),
        )?
        .build()?;
    let seen = Rc::new(RefCell::new(Run::default()));
    let core = StrategyCore::new(StrategyConfig {
        strategy_id: Some(StrategyId::from("ONE-001")),
        ..Default::default()
    });
    let instrument_id = InstrumentId::from(INSTRUMENT_ID);
    match rung {
        Rung::RestReplace { below_bps } => node.add_strategy(Replacer {
            core,
            below_bps,
            instrument_id,
            sent: false,
            quotes: None,
            stage: None,
            seen: 0,
            run: seen.clone(),
        })?,
        Rung::RestLadder => node.add_strategy(Ladderer {
            core,
            instrument_id,
            ladders,
            lists: None,
            quote: None,
            stage: None,
            run: seen.clone(),
        })?,
        _ => node.add_strategy(OneOrder {
            core,
            rung,
            instrument_id,
            sent: false,
            phase: None,
            run: seen.clone(),
        })?,
    }

    let handle = node.handle();
    let watch = seen.clone();
    let watchdog = async move {
        let deadline = tokio::time::Instant::now() + RUN_WAIT;
        while !watch.borrow().done
            && (watch.borrow().submitted || tokio::time::Instant::now() < deadline)
        {
            if let Some(reader) = &reader {
                serve_read(&watch, || reader.read()).await;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        if let Some(reader) = &reader {
            read_left(&watch, || reader.read()).await;
        }
        handle.stop();
    };
    let ended = {
        let running = node.run();
        tokio::pin!(running);
        tokio::select! {
            ran = &mut running => ran,
            () = watchdog => running.await,
        }
        .context("the node did not stop clean")
    };
    Ok((seen.take(), ended))
}

/// The command line and the rung it names; `--below-bps`, `--wait-secs` and
/// `--qty` each its own commands', within its range; `--ladder-a` and
/// `--ladder-b` both `rest-ladder`'s, and only its.
fn parse(argv: &[String]) -> anyhow::Result<(CliArgs, Rung)> {
    let cli = CliArgs::parse(argv, SUBCOMMANDS, VALUE_FLAGS, &[])?;
    let (below_bps, wait_secs) = (cli.u32("--below-bps"), cli.u64("--wait-secs"));
    let qty = cli.f64("--qty");
    let rung = match cli.subcommand() {
        "ioc-nomatch" => Rung::IocNomatch,
        "ioc-fill" => Rung::IocFill,
        "post-only" => Rung::PostOnly,
        name @ ("rest-cancel" | "rest-mass-cancel") => {
            let b = below_bps.unwrap_or(REST_BELOW_BPS);
            anyhow::ensure!(
                (REST_BELOW_BPS_MIN..=REST_BELOW_BPS_MAX).contains(&b),
                "--below-bps {b}: {name} takes {REST_BELOW_BPS_MIN} ≤ b ≤ {REST_BELOW_BPS_MAX}"
            );
            if name == "rest-cancel" {
                Rung::RestCancel { below_bps: b }
            } else {
                Rung::RestMassCancel { below_bps: b }
            }
        }
        "rest-replace" => {
            let b = below_bps.unwrap_or(REST_BELOW_BPS);
            anyhow::ensure!(
                (REST_BELOW_BPS_MIN..=REPLACE_BELOW_BPS_MAX).contains(&b),
                "--below-bps {b}: rest-replace takes {REST_BELOW_BPS_MIN} ≤ b ≤ \
                 {REPLACE_BELOW_BPS_MAX}"
            );
            Rung::RestReplace { below_bps: b }
        }
        "rest-touch" => {
            let s = wait_secs.unwrap_or(TOUCH_WAIT_SECS);
            anyhow::ensure!(
                (1..=TOUCH_WAIT_SECS_MAX).contains(&s),
                "--wait-secs {s}: rest-touch takes 1 ≤ s ≤ {TOUCH_WAIT_SECS_MAX}"
            );
            if let Some(q) = qty {
                anyhow::ensure!(
                    (QTY_MIN..=QTY_MAX).contains(&q),
                    "--qty {q}: rest-touch takes {QTY_MIN} ≤ q ≤ {QTY_MAX}"
                );
            }
            Rung::RestTouch { wait_secs: s, qty }
        }
        "rest-ladder" => {
            anyhow::ensure!(
                cli.value("--ladder-a").is_some() && cli.value("--ladder-b").is_some(),
                "rest-ladder takes --ladder-a <file> and --ladder-b <file>"
            );
            Rung::RestLadder
        }
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
    let ladders = cli.value("--ladder-a").is_some() || cli.value("--ladder-b").is_some();
    anyhow::ensure!(
        !ladders || rung == Rung::RestLadder,
        "--ladder-a and --ladder-b are accepted by rest-ladder only"
    );
    anyhow::ensure!(
        below_bps.is_none()
            || matches!(
                rung,
                Rung::RestCancel { .. } | Rung::RestMassCancel { .. } | Rung::RestReplace { .. }
            ),
        "--below-bps is accepted by rest-cancel, rest-mass-cancel and rest-replace only"
    );
    anyhow::ensure!(
        wait_secs.is_none() || matches!(rung, Rung::RestTouch { .. }),
        "--wait-secs is accepted by rest-touch only"
    );
    anyhow::ensure!(
        qty.is_none() || matches!(rung, Rung::RestTouch { .. }),
        "--qty is accepted by rest-touch only"
    );
    Ok((cli, rung))
}

#[tokio::main]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().collect();
    let (cli, rung) = match parse(&argv) {
        Ok(parsed) => parsed,
        Err(e) => {
            eprintln!("{e:#}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let (seen, ended) = match run(rung, &cli).await {
        Ok(ran) => ran,
        Err(e) => {
            println!("FAIL: {e:#}");
            return ExitCode::FAILURE;
        }
    };
    let why: Vec<String> = [
        verdict(rung, &seen).err(),
        ended.err().map(|e| format!("{e:#}")),
    ]
    .into_iter()
    .flatten()
    .collect();
    if matches!(
        rung,
        Rung::RestCancel { .. } | Rung::RestMassCancel { .. } | Rung::RestTouch { .. }
    ) {
        let keypair = cli.value("--keypair").unwrap_or_default();
        for line in rest_lines(&seen, keypair, !why.is_empty()) {
            println!("{line}");
        }
    }
    if let Rung::RestReplace { .. } = rung {
        let keypair = cli.value("--keypair").unwrap_or_default();
        for line in replace_run_lines(&seen, keypair, !why.is_empty()) {
            println!("{line}");
        }
    }
    if let Rung::RestLadder = rung {
        let keypair = cli.value("--keypair").unwrap_or_default();
        for line in ladder_run_lines(&seen, keypair, !why.is_empty()) {
            println!("{line}");
        }
    }
    println!("drv-node {}: {:?}", cli.subcommand(), seen.steps);
    if why.is_empty() {
        println!("PASS");
        ExitCode::SUCCESS
    } else {
        println!("FAIL: {}", why.join("; "));
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use nautilus_model::types::Currency;

    use deriverse_nt::common::symbol::token_currency;

    use super::*;

    const CANCEL: Rung = Rung::RestCancel { below_bps: 500 };
    const MASS: Rung = Rung::RestMassCancel { below_bps: 500 };
    const TOUCH: Rung = Rung::RestTouch {
        wait_secs: 120,
        qty: None,
    };
    /// 500 bps under a best bid of 76.0, on its 0.005 step.
    const PX: &str = "72.200000000";

    fn rung(line: &[&str]) -> anyhow::Result<Rung> {
        let argv: Vec<String> = ["drv-node"]
            .iter()
            .chain(line)
            .map(|s| (*s).to_owned())
            .collect();
        parse(&argv).map(|(_, rung)| rung)
    }

    /// `line` with a keypair: a command line that fails fails on its flags.
    fn keyed_rung(line: &[&str]) -> anyhow::Result<Rung> {
        let mut line = line.to_vec();
        line.extend(["--keypair", "/w/key.json"]);
        rung(&line)
    }

    #[test]
    fn rest_touch_takes_qty_within_its_range_and_no_other_command_takes_it() {
        for (q, qty) in [("0.02", 0.02), ("0.05", 0.05), ("0.06", 0.06)] {
            assert_eq!(
                keyed_rung(&["rest-touch", "--qty", q]).expect(q),
                Rung::RestTouch {
                    wait_secs: 120,
                    qty: Some(qty)
                }
            );
        }
        assert_eq!(
            keyed_rung(&["rest-touch", "--qty", "0.05", "--wait-secs", "600"]).expect("both"),
            Rung::RestTouch {
                wait_secs: 600,
                qty: Some(0.05)
            }
        );
        for refused in [
            &["rest-touch", "--qty", "0.019"][..],
            &["rest-touch", "--qty", "0.0601"],
            &["rest-touch", "--qty", "0"],
            &["ioc-nomatch", "--qty", "0.02"],
            &["ioc-fill", "--qty", "0.02"],
            &["post-only", "--qty", "0.02"],
            &["rest-cancel", "--qty", "0.02"],
            &["rest-mass-cancel", "--qty", "0.02"],
        ] {
            assert!(keyed_rung(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn rest_mass_cancel_takes_below_bps_within_rest_cancel_s_range() {
        assert_eq!(keyed_rung(&["rest-mass-cancel"]).expect("default"), MASS);
        for (b, below_bps) in [("200", 200), ("800", 800)] {
            assert_eq!(
                keyed_rung(&["rest-mass-cancel", "--below-bps", b]).expect(b),
                Rung::RestMassCancel { below_bps }
            );
        }
        for refused in [
            &["rest-mass-cancel", "--below-bps", "199"][..],
            &["rest-mass-cancel", "--below-bps", "801"],
            &["rest-mass-cancel", "--wait-secs", "30"],
        ] {
            assert!(keyed_rung(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn each_resting_command_takes_its_own_flag_within_its_range() {
        let keyed = |line: &[&str]| {
            let mut line = line.to_vec();
            line.extend(["--keypair", "/w/key.json"]);
            rung(&line).expect("a command line drv-node takes")
        };
        assert_eq!(keyed(&["rest-cancel"]), CANCEL);
        for (b, below_bps) in [("200", 200), ("800", 800)] {
            assert_eq!(
                keyed(&["rest-cancel", "--below-bps", b]),
                Rung::RestCancel { below_bps }
            );
        }
        assert_eq!(keyed(&["rest-touch"]), TOUCH);
        for (s, wait_secs) in [("1", 1), ("3600", 3_600)] {
            assert_eq!(
                keyed(&["rest-touch", "--wait-secs", s]),
                Rung::RestTouch {
                    wait_secs,
                    qty: None
                }
            );
        }
        // The three other commands read as they did.
        assert_eq!(keyed(&["ioc-nomatch"]), Rung::IocNomatch);
        assert_eq!(keyed(&["ioc-fill"]), Rung::IocFill);
        assert_eq!(keyed(&["post-only"]), Rung::PostOnly);
        for refused in [
            &["rest-cancel", "--below-bps", "0"][..],
            &["rest-cancel", "--below-bps", "199"],
            &["rest-cancel", "--below-bps", "801"],
            &["rest-cancel", "--wait-secs", "30"],
            &["rest-touch", "--wait-secs", "0"],
            &["rest-touch", "--wait-secs", "3601"],
            &["rest-touch", "--below-bps", "500"],
            &["ioc-nomatch", "--below-bps", "500"],
            &["ioc-fill", "--wait-secs", "30"],
            &["post-only", "--below-bps", "500"],
        ] {
            assert!(rung(refused).is_err(), "{refused:?}");
        }
    }

    fn quote(bid: &str, ask: &str) -> QuoteTick {
        let size = Quantity::from("1.000000000");
        QuoteTick::new(
            InstrumentId::from(INSTRUMENT_ID),
            Price::from(bid),
            Price::from(ask),
            size,
            size,
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    /// USDC as the client books it: NT's built-in, at precision 8.
    fn usdc_currency() -> Currency {
        token_currency("USDC", 6)
    }

    fn usdc(amount: f64) -> Option<Money> {
        Some(Money::new(amount, usdc_currency()))
    }

    #[test]
    fn a_resting_command_bids_under_the_best_bid_floored_to_the_price_step() {
        let q = quote("76.000000000", "76.100000000");
        assert_eq!(
            plan_rest(CANCEL, &q, 0, usdc(5.0)),
            Ok((Quantity::from("0.020000000"), Price::from(PX)))
        );
        // 333 bps under is 73.4692: floored to 73.465.
        let under = plan_rest(Rung::RestCancel { below_bps: 333 }, &q, 0, usdc(5.0));
        assert_eq!(under.map(|(_, px)| px), Ok(Price::from("73.465000000")));
        // `rest-touch`: at the best bid, floored to the step.
        let off_step = quote("76.717442637", "76.800000000");
        let at_bid = plan_rest(TOUCH, &off_step, 0, usdc(5.0));
        assert_eq!(at_bid.map(|(_, px)| px), Ok(Price::from("76.715000000")));
    }

    #[test]
    fn a_resting_command_refuses_before_anything_is_sent() {
        let q = quote("76.000000000", "76.100000000");
        let refusal = |rung: Rung, q: &QuoteTick, open: usize, free: Option<Money>| {
            plan_rest(rung, q, open, free).expect_err("a refusal")
        };
        // An order rests already: the node holds it open.
        assert!(refusal(CANCEL, &q, 1, usdc(5.0)).contains("open order"));
        // The free quote balance covers the 1.444 the order locks, or not.
        assert!(plan_rest(CANCEL, &q, 0, usdc(1.444)).is_ok());
        assert!(refusal(CANCEL, &q, 0, usdc(1.443_999)).contains("does not cover"));
        assert!(refusal(CANCEL, &q, 0, None).contains("no balance"));
        // Above the spend cap: 0.02 at 250 is 5.
        let dear = quote("250.000000000", "250.500000000");
        assert!(refusal(TOUCH, &dear, 0, usdc(50.0)).contains("above 4 USD"));
        // A bid that is not under the best ask is no order that rests.
        let locked = quote("76.000000000", "76.000000000");
        assert!(refusal(TOUCH, &locked, 0, usdc(5.0)).contains("not under the best ask"));
    }

    #[test]
    fn rest_touch_bids_its_qty_under_the_same_guards_and_spend_cap() {
        let touch = |qty| Rung::RestTouch {
            wait_secs: 120,
            qty: Some(qty),
        };
        let q = quote("76.000000000", "76.100000000");
        // 0.05 at the best bid 76.0 locks 3.8.
        assert_eq!(
            plan_rest(touch(0.05), &q, 0, usdc(3.8)),
            Ok((Quantity::from("0.050000000"), Price::from("76.000000000")))
        );
        let refusal = |rung: Rung, q: &QuoteTick, open: usize, free: Option<Money>| {
            plan_rest(rung, q, open, free).expect_err("a refusal")
        };
        assert!(refusal(touch(0.05), &q, 0, usdc(3.799_999)).contains("does not cover"));
        assert!(refusal(touch(0.05), &q, 1, usdc(5.0)).contains("open order"));
        assert!(refusal(touch(0.05), &q, 0, None).contains("no balance"));
        // The cap reads the quantity: 0.06 at 76.0 is 4.56, 0.02 at it 1.52.
        let capped = refusal(touch(0.06), &q, 0, usdc(50.0));
        assert!(capped.contains("0.06 × 76 is above 4 USD"), "{capped}");
        assert!(plan_rest(touch(0.02), &q, 0, usdc(50.0)).is_ok());
        // 0.05 at 80.1 is 4.005.
        let dearer = quote("80.100000000", "80.200000000");
        assert!(refusal(touch(0.05), &dearer, 0, usdc(50.0)).contains("above 4 USD"));
    }

    /// An IOC order is of the venue's minimum at its limit price on the
    /// step: at a best bid of 52.633, `ioc-nomatch`'s limit 50.00135 is a
    /// bid placed at 50.000, where the minimum is 0.05; `ioc-fill` passes on
    /// a fill of that minimum at its limit.
    #[test]
    fn an_ioc_order_is_of_the_minimum_at_its_limit_price_on_the_step() {
        assert_eq!(
            min_qty_at(OrderSide::Buy, price_to_raw(52.633 * 0.95)),
            0.05
        );
        assert_eq!(min_qty_at(OrderSide::Buy, 50_005_000_000), 0.02);
        let filled = |qty: &str, px: &str| Run {
            steps: ["Submitted", "Accepted", "Filled"]
                .map(str::to_owned)
                .to_vec(),
            order: Some((OrderStatus::Filled, Quantity::from(qty))),
            price: Some(Price::from(px)),
            done: true,
            ..Run::default()
        };
        let fill = |qty, px| verdict(Rung::IocFill, &filled(qty, px));
        assert_eq!(fill("0.050000000", "50.001350000"), Ok(()));
        assert!(fill("0.020000000", "50.001350000").is_err());
        assert_eq!(fill("0.020000000", "50.005000000"), Ok(()));
    }

    /// A resting order's quantity is the venue's minimum at its price, 0.05
    /// up to 50 and 0.02 above; a `--qty` under it is refused before
    /// anything is sent, naming the minimum and the price.
    #[test]
    fn a_resting_order_s_quantity_is_the_venue_s_minimum_at_its_price() {
        let at = |rung: Rung, bid: &str, ask: &str| plan_rest(rung, &quote(bid, ask), 0, usdc(5.0));
        let planned = |qty: &str, px: &str| Ok((Quantity::from(qty), Price::from(px)));
        // 500 bps under 52.6 is 49.97, under 52.7 50.065, each on its step.
        assert_eq!(
            at(CANCEL, "52.600000000", "52.700000000"),
            planned("0.050000000", "49.970000000")
        );
        assert_eq!(
            at(MASS, "52.700000000", "52.800000000"),
            planned("0.020000000", "50.065000000")
        );
        let touch = |qty| Rung::RestTouch {
            wait_secs: 120,
            qty: Some(qty),
        };
        // `--qty` not given: the minimum at the best bid.
        assert_eq!(
            at(TOUCH, "50.000000000", "50.100000000"),
            planned("0.050000000", "50.000000000")
        );
        assert_eq!(
            at(TOUCH, "50.005000000", "50.100000000"),
            planned("0.020000000", "50.005000000")
        );
        assert_eq!(
            at(TOUCH, "49.900000000", "50.100000000"),
            planned("0.050000000", "49.900000000")
        );
        let why = at(touch(0.02), "50.000000000", "50.100000000").expect_err("refused");
        assert!(
            why.contains("under the venue's minimum 0.05 at 50"),
            "{why}"
        );
        let why = at(touch(0.049_999), "49.900000000", "50.100000000").expect_err("refused");
        assert!(
            why.contains("under the venue's minimum 0.05 at 49.9"),
            "{why}"
        );
        assert_eq!(
            at(touch(0.02), "50.005000000", "50.100000000"),
            planned("0.020000000", "50.005000000")
        );
        assert_eq!(
            at(touch(0.05), "49.900000000", "50.100000000"),
            planned("0.050000000", "49.900000000")
        );
        assert_eq!(
            at(touch(0.05), "50.000000000", "50.100000000"),
            planned("0.050000000", "50.000000000")
        );
    }

    #[test]
    fn rest_mass_cancel_bids_and_guards_as_rest_cancel_does() {
        let q = quote("76.000000000", "76.100000000");
        assert_eq!(
            plan_rest(MASS, &q, 0, usdc(5.0)),
            Ok((Quantity::from("0.020000000"), Price::from(PX)))
        );
        let under = plan_rest(Rung::RestMassCancel { below_bps: 333 }, &q, 0, usdc(5.0));
        assert_eq!(under.map(|(_, px)| px), Ok(Price::from("73.465000000")));
        let refusal = |q: &QuoteTick, open: usize, free: Option<Money>| {
            plan_rest(MASS, q, open, free).expect_err("a refusal")
        };
        assert!(refusal(&q, 1, usdc(5.0)).contains("open order"));
        assert!(refusal(&q, 0, usdc(1.443_999)).contains("does not cover"));
        assert!(refusal(&q, 0, None).contains("no balance"));
    }

    fn fill(qty: &str, px: &str, liquidity: LiquiditySide, reconciliation: bool) -> Fill {
        Fill {
            qty: Quantity::from(qty),
            px: Price::from(px),
            liquidity,
            commission: Some(Money::new(-0.000_056, usdc_currency())),
            reconciliation,
        }
    }

    /// A resting command's run that sent its order and ended with the node
    /// holding it `status`, `filled`, at `PX`.
    fn ran(steps: &[&str], (status, filled): (OrderStatus, &str), fills: Vec<Fill>) -> Run {
        Run {
            steps: steps.iter().map(|s| (*s).to_owned()).collect(),
            order: Some((status, Quantity::from(filled))),
            refused: None,
            done: true,
            submitted: true,
            price: Some(Price::from(PX)),
            venue_order_id: Some("0-700".to_owned()),
            fills,
            cleanup: None,
            wait_end: None,
            pair: Vec::new(),
            problems: Vec::new(),
            planned: None,
            cached_orders: 0,
            ladder: LadderRun::default(),
        }
    }

    const NONE_FILLED: &str = "0.000000000";

    #[test]
    fn rest_cancel_passes_on_its_order_accepted_then_canceled_with_nothing_filled() {
        let canceled = (OrderStatus::Canceled, NONE_FILLED);
        let ok = ran(&["Submitted", "Accepted", "Canceled"], canceled, vec![]);
        assert_eq!(verdict(CANCEL, &ok), Ok(()));
        let updated = ran(
            &["Submitted", "Accepted", "Updated", "Canceled"],
            canceled,
            vec![],
        );
        assert_eq!(verdict(CANCEL, &updated), Ok(()));

        let fails = |run: &Run, why: &str| {
            let got = verdict(CANCEL, run).expect_err("a failure");
            assert!(got.contains(why), "{got}");
        };
        // A fill fails the run, whatever the order's end.
        let part = fill("0.010000000", PX, LiquiditySide::Maker, false);
        let filled = ran(
            &["Submitted", "Accepted", "Filled", "Canceled"],
            (OrderStatus::Canceled, "0.010000000"),
            vec![part],
        );
        fails(&filled, "fill");
        let rejected = ran(
            &["Submitted", "Rejected(DERIVERSE_PREFLIGHT)"],
            (OrderStatus::Rejected, NONE_FILLED),
            vec![],
        );
        fails(&rejected, "events");
        let refused = ran(
            &[
                "Submitted",
                "Accepted",
                "CancelRejected(DERIVERSE_EXPIRED)",
                "Canceled",
            ],
            canceled,
            vec![],
        );
        fails(&refused, "events");
        let cleaned = Run {
            cleanup: Some("no answer to its cancel: cancel_all_orders sent".to_owned()),
            ..ran(&["Submitted", "Accepted", "Canceled"], canceled, vec![])
        };
        fails(&cleaned, "clean-up");
        let open = ran(
            &["Submitted", "Accepted"],
            (OrderStatus::Accepted, NONE_FILLED),
            vec![],
        );
        fails(&open, "ended");
        // Nothing sent: no two-sided quote, or a guard.
        fails(&Run::default(), "no two-sided quote");
        let guarded = Run {
            refused: Some("guard: not sent".to_owned()),
            ..Run::default()
        };
        assert_eq!(verdict(CANCEL, &guarded), Err("guard: not sent".to_owned()));
    }

    #[test]
    fn rest_mass_cancel_passes_on_what_rest_cancel_passes_on() {
        let canceled = (OrderStatus::Canceled, NONE_FILLED);
        for steps in [
            &["Submitted", "Accepted", "Canceled"][..],
            &["Submitted", "Accepted", "Updated", "Canceled"],
        ] {
            assert_eq!(verdict(MASS, &ran(steps, canceled, vec![])), Ok(()));
        }

        let fails = |run: &Run, why: &str| {
            let got = verdict(MASS, run).expect_err("a failure");
            assert!(got.contains(why), "{got}");
        };
        let part = fill("0.010000000", PX, LiquiditySide::Maker, false);
        let filled = ran(
            &["Submitted", "Accepted", "Filled", "Canceled"],
            (OrderStatus::Canceled, "0.010000000"),
            vec![part],
        );
        fails(&filled, "fill");
        let rejected = ran(
            &["Submitted", "Rejected(DERIVERSE_PREFLIGHT)"],
            (OrderStatus::Rejected, NONE_FILLED),
            vec![],
        );
        fails(&rejected, "events");
        // The mass cancel's transaction carried no cancel line of the order.
        let no_line = ran(
            &[
                "Submitted",
                "Accepted",
                "CancelRejected(DERIVERSE_PROGRAM_ERROR: no cancel report)",
            ],
            (OrderStatus::Accepted, NONE_FILLED),
            vec![],
        );
        fails(&no_line, "events");
        fails(&no_line, "ended");
        // No answer within `ANSWER_WAIT`: the clean-up, whatever the end.
        let unanswered = Run {
            cleanup: Some("no answer to its cancel within 420s: cancel_all_orders sent".to_owned()),
            ..ran(&["Submitted", "Accepted", "Canceled"], canceled, vec![])
        };
        fails(&unanswered, "clean-up");
        let open = ran(
            &["Submitted", "Accepted"],
            (OrderStatus::Accepted, NONE_FILLED),
            vec![],
        );
        fails(&open, "ended");
        fails(&Run::default(), "no two-sided quote");
    }

    #[test]
    fn rest_touch_prints_the_node_s_order_at_the_end_of_its_fill_wait() {
        let rested = Run {
            wait_end: Some((
                OrderStatus::PartiallyFilled,
                Quantity::from("0.010000000"),
                Quantity::from("0.040000000"),
            )),
            ..ran(
                &["Submitted", "Accepted", "Filled", "Canceled"],
                (OrderStatus::Canceled, "0.010000000"),
                vec![fill("0.010000000", PX, LiquiditySide::Maker, false)],
            )
        };
        assert_eq!(
            rest_lines(&rested, "/w/key.json", false),
            [
                "fill 1: 0.010000000 at 72.200000000, MAKER, commission -0.00005600 USDC, \
                 reconciliation false (booked from the event)",
                "the fill wait ended with the node's order PARTIALLY_FILLED, 0.010000000 filled, \
                 0.040000000 left",
                "filled 0.010000000; the node's order: CANCELED, 0.010000000 filled",
            ]
        );
    }

    #[test]
    fn rest_touch_passes_on_maker_fills_at_its_price_that_sum_to_the_node_s_filled_qty() {
        let none = ran(
            &["Submitted", "Accepted", "Canceled"],
            (OrderStatus::Canceled, NONE_FILLED),
            vec![],
        );
        assert_eq!(verdict(TOUCH, &none), Ok(()));
        // A fill by its event, one by a report's fill report, then the cancel.
        let part = ran(
            &["Submitted", "Accepted", "Filled", "Filled", "Canceled"],
            (OrderStatus::Canceled, "0.015000000"),
            vec![
                fill("0.010000000", PX, LiquiditySide::Maker, false),
                fill("0.005000000", PX, LiquiditySide::Maker, true),
            ],
        );
        assert_eq!(verdict(TOUCH, &part), Ok(()));
        let whole = ran(
            &["Submitted", "Accepted", "Filled"],
            (OrderStatus::Filled, "0.020000000"),
            vec![fill("0.020000000", PX, LiquiditySide::Maker, false)],
        );
        assert_eq!(verdict(TOUCH, &whole), Ok(()));
        // The cancel refused: a fill took the order whole first.
        let raced = ran(
            &[
                "Submitted",
                "Accepted",
                "CancelRejected(DERIVERSE_NOT_RESTING)",
                "Filled",
            ],
            (OrderStatus::Filled, "0.020000000"),
            vec![fill("0.020000000", PX, LiquiditySide::Maker, false)],
        );
        assert_eq!(verdict(TOUCH, &raced), Ok(()));
        // The cancel refused: a fill took part of the order and the venue
        // removed the rest first; the fill and the cancel reached the node
        // after it.
        let removed = ran(
            &[
                "Submitted",
                "Accepted",
                "CancelRejected(DERIVERSE_NOT_RESTING)",
                "Filled",
                "Canceled",
            ],
            (OrderStatus::Canceled, "0.008000000"),
            vec![fill("0.008000000", PX, LiquiditySide::Maker, false)],
        );
        assert_eq!(verdict(TOUCH, &removed), Ok(()));
    }

    #[test]
    fn rest_touch_fails_a_fill_not_maker_at_its_price_a_sum_off_the_node_s_or_an_open_end() {
        let canceled = |filled| (OrderStatus::Canceled, filled);
        let steps = ["Submitted", "Accepted", "Filled", "Canceled"];
        let one = |f: Fill| ran(&steps, canceled("0.010000000"), vec![f]);
        let fails = |run: &Run, why: &str| {
            let got = verdict(TOUCH, run).expect_err("a failure");
            assert!(got.contains(why), "{got}");
        };
        fails(
            &one(fill("0.010000000", PX, LiquiditySide::Taker, false)),
            "maker",
        );
        // A fill the node inferred from a status report carries no
        // liquidity side.
        let inferred = fill("0.010000000", PX, LiquiditySide::NoLiquiditySide, true);
        fails(&one(inferred), "maker");
        let off = fill("0.010000000", "72.195000000", LiquiditySide::Maker, false);
        fails(&one(off), "maker");
        // The fills the strategy got do not sum to what the node holds.
        let short = ran(
            &steps,
            canceled("0.015000000"),
            vec![fill("0.010000000", PX, LiquiditySide::Maker, false)],
        );
        fails(&short, "sum");
        let open = ran(
            &["Submitted", "Accepted"],
            (OrderStatus::Accepted, NONE_FILLED),
            vec![],
        );
        fails(&open, "ended");
        let refused_then_canceled = ran(
            &[
                "Submitted",
                "Accepted",
                "CancelRejected(DERIVERSE_EXPIRED)",
                "Canceled",
            ],
            canceled(NONE_FILLED),
            vec![],
        );
        fails(&refused_then_canceled, "refused");
        let rejected = ran(
            &["Submitted", "Rejected(DERIVERSE_PREFLIGHT)"],
            (OrderStatus::Rejected, NONE_FILLED),
            vec![],
        );
        fails(&rejected, "events");
        let cleaned = Run {
            cleanup: Some("no answer to its cancel: cancel_all_orders sent".to_owned()),
            ..ran(
                &["Submitted", "Accepted", "Canceled"],
                canceled(NONE_FILLED),
                vec![],
            )
        };
        fails(&cleaned, "clean-up");
    }

    #[test]
    fn a_resting_run_prints_its_fills_and_on_failure_the_command_that_removes_its_order() {
        assert_eq!(
            remove_command("/w/key.json", "0-700").as_deref(),
            Some("drv-spot-order cancel --keypair /w/key.json --instr 0 --side bid --order-id 700")
        );
        assert_eq!(remove_command("/w/key.json", "700"), None);
        assert_eq!(remove_command("/w/key.json", "0-x"), None);

        let part = ran(
            &["Submitted", "Accepted", "Filled", "Filled", "Canceled"],
            (OrderStatus::Canceled, "0.015000000"),
            vec![
                fill("0.010000000", PX, LiquiditySide::Maker, false),
                fill("0.005000000", PX, LiquiditySide::Maker, true),
            ],
        );
        assert_eq!(
            rest_lines(&part, "/w/key.json", false),
            [
                "fill 1: 0.010000000 at 72.200000000, MAKER, commission -0.00005600 USDC, \
                 reconciliation false (booked from the event)",
                "fill 2: 0.005000000 at 72.200000000, MAKER, commission -0.00005600 USDC, \
                 reconciliation true (booked from a status report)",
                "filled 0.015000000; the node's order: CANCELED, 0.015000000 filled",
            ]
        );
        let open = ran(
            &["Submitted", "Accepted"],
            (OrderStatus::Accepted, NONE_FILLED),
            vec![],
        );
        let lines = rest_lines(&open, "/w/key.json", true);
        assert_eq!(
            lines.last().map(String::as_str),
            Some(
                "venue order 0-700, ACCEPTED, 0.000000000 filled at the node; if it still \
                 rests, it is removed with: drv-spot-order cancel --keypair /w/key.json \
                 --instr 0 --side bid --order-id 700"
            )
        );
        let unaccepted = Run {
            venue_order_id: None,
            ..ran(
                &["Submitted"],
                (OrderStatus::Submitted, NONE_FILLED),
                vec![],
            )
        };
        let lines = rest_lines(&unaccepted, "/w/key.json", true);
        assert!(
            lines
                .last()
                .is_some_and(|l| l.contains("drv-exec-live gate0")),
            "{lines:?}"
        );
        // Nothing sent: nothing to remove.
        let lines = rest_lines(&Run::default(), "/w/key.json", true);
        assert!(
            !lines.iter().any(|l| l.contains("removed with")),
            "{lines:?}"
        );
    }

    const REPLACE: Rung = Rung::RestReplace { below_bps: 500 };

    #[test]
    fn rest_replace_takes_below_bps_from_200_to_600_and_no_other_flag() {
        assert_eq!(keyed_rung(&["rest-replace"]).expect("default"), REPLACE);
        for (b, below_bps) in [("200", 200), ("600", 600)] {
            assert_eq!(
                keyed_rung(&["rest-replace", "--below-bps", b]).expect(b),
                Rung::RestReplace { below_bps }
            );
        }
        for refused in [
            &["rest-replace", "--below-bps", "199"][..],
            &["rest-replace", "--below-bps", "601"],
            &["rest-replace", "--wait-secs", "30"],
            &["rest-replace", "--qty", "0.02"],
        ] {
            assert!(keyed_rung(refused).is_err(), "{refused:?}");
        }
    }

    fn wsol(amount: f64) -> Option<Money> {
        Some(Money::new(amount, token_currency("WSOL", 9)))
    }

    #[test]
    fn rest_replace_plans_a_bid_under_and_an_ask_over_the_touch_each_moving_out() {
        let q = quote("76.000000000", "76.100000000");
        let quotes = plan_replace(500, &q, 0, usdc(5.0), wsol(1.0)).expect("planned");
        let shown = |ps: &[Price]| ps.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(quotes.qty, [Quantity::from("0.020000000"); 2]);
        // 500 and 600 bps under 76.0, on the 0.005 step.
        assert_eq!(shown(&quotes.bid), ["72.200000000", "71.440000000"]);
        // 500, 600 and 700 bps over 76.1, raised to the 0.005 step: 79.905,
        // 80.666 and 81.427.
        assert_eq!(
            shown(&quotes.ask),
            ["79.905000000", "80.670000000", "81.430000000"]
        );
        let refusal = |open: usize, free_quote, free_base| {
            plan_replace(500, &q, open, free_quote, free_base).expect_err("a refusal")
        };
        assert!(refusal(1, usdc(5.0), wsol(1.0)).contains("open order"));
        // The BUY locks 0.02 × 72.2 = 1.444 of the quote currency.
        assert!(plan_replace(500, &q, 0, usdc(1.444), wsol(0.02)).is_ok());
        assert!(refusal(0, usdc(1.443_999), wsol(1.0)).contains("does not cover"));
        assert!(refusal(0, None, wsol(1.0)).contains("quote currency"));
        // The SELL locks 0.02 of the base currency.
        assert!(refusal(0, usdc(5.0), wsol(0.019_999)).contains("the SELL locks"));
        assert!(refusal(0, usdc(5.0), None).contains("base currency"));
        // Above the spend cap at its last price: 0.02 at 250 × 1.07.
        let dear = quote("250.000000000", "250.500000000");
        assert!(plan_replace(500, &dear, 0, usdc(50.0), wsol(1.0))
            .expect_err("a refusal")
            .contains("above 4 USD"));
    }

    /// Each `rest-replace` order is of the venue's minimum at the lowest
    /// price it takes: around 52.7 / 52.8 the BUY's 500 bps under is 50.065,
    /// 600 bps under 49.538 (0.05), the SELL's first 55.44 (0.02).
    #[test]
    fn each_rest_replace_order_is_of_the_minimum_at_its_lowest_price() {
        let q = quote("52.700000000", "52.800000000");
        let quotes = plan_replace(500, &q, 0, usdc(5.0), wsol(1.0)).expect("planned");
        assert_eq!(
            quotes.qty,
            [Quantity::from("0.050000000"), Quantity::from("0.020000000")]
        );
        assert_eq!(quotes.bid[1], Price::from("49.538000000"));
        assert_eq!(quotes.ask[0], Price::from("55.440000000"));
        // The BUY locks 0.05 × 50.065 = 2.50325; the SELL 0.02.
        assert!(plan_replace(500, &q, 0, usdc(2.503_25), wsol(0.02)).is_ok());
        let refusal = |free_quote, free_base| {
            plan_replace(500, &q, 0, free_quote, free_base).expect_err("a refusal")
        };
        assert!(refusal(usdc(2.503_249), wsol(1.0)).contains("the BUY locks"));
        assert!(refusal(usdc(5.0), wsol(0.019_999)).contains("the SELL locks"));
        // Above 50 at every price: 0.02 each.
        let high = quote("53.000000000", "53.100000000");
        let quotes = plan_replace(200, &high, 0, usdc(5.0), wsol(1.0)).expect("planned");
        assert_eq!(quotes.qty, [Quantity::from("0.020000000"); 2]);
    }

    /// A `rest-replace` run that sent its orders and ended with `steps` and
    /// the node holding both orders `status` with nothing filled.
    fn replaced(steps: &[&str], status: OrderStatus) -> Run {
        let none = Quantity::from(NONE_FILLED);
        let px = Price::from;
        Run {
            steps: steps.iter().map(|s| (*s).to_owned()).collect(),
            done: true,
            submitted: true,
            pair: vec![
                (BID.to_owned(), status, none),
                (ASK.to_owned(), status, none),
            ],
            planned: Some(Quotes {
                qty: [Quantity::from("0.020000000"); 2],
                bid: [px("72.200000000"), px("71.440000000")],
                ask: [px("79.905000000"), px("80.670000000"), px("81.430000000")],
            }),
            cached_orders: 2,
            ..Run::default()
        }
    }

    const REPLACED: [&str; 9] = [
        "bid Submitted",
        "ask Submitted",
        "bid Accepted 0-700",
        "ask Accepted 0-701",
        "bid Updated 0-800 71.440000000",
        "ask Updated 0-801 80.670000000",
        "ask Updated 0-802 81.430000000",
        "bid Canceled 0-800",
        "ask Canceled 0-802",
    ];

    #[test]
    fn rest_replace_passes_on_each_order_moving_to_new_ids_then_canceled() {
        let ok = replaced(&REPLACED, OrderStatus::Canceled);
        assert_eq!(verdict(REPLACE, &ok), Ok(()));
        assert_eq!(
            venue_order_ids(&ok.steps, "ask"),
            ["0-701", "0-801", "0-802"]
        );

        let mut kept_id = REPLACED;
        kept_id[6] = "ask Updated 0-801 81.430000000";
        let why = verdict(REPLACE, &replaced(&kept_id, OrderStatus::Canceled)).expect_err("kept");
        assert!(why.contains("an update kept an id"), "{why}");

        let short: Vec<&str> = REPLACED
            .iter()
            .copied()
            .filter(|s| *s != "ask Updated 0-802 81.430000000")
            .collect();
        let why = verdict(REPLACE, &replaced(&short, OrderStatus::Canceled)).expect_err("short");
        assert!(why.contains("ask events"), "{why}");

        let why = verdict(REPLACE, &replaced(&REPLACED, OrderStatus::Accepted)).expect_err("open");
        assert!(why.contains("the orders ended"), "{why}");

        let mut wrong = replaced(&REPLACED, OrderStatus::Canceled);
        wrong
            .problems
            .push("the cache names None under 0-700, not O-DRV-BID".to_owned());
        wrong.cleanup = Some("O-DRV-ASK modify rejected: cancel_all_orders sent".to_owned());
        let why = verdict(REPLACE, &wrong).expect_err("problems");
        assert!(
            why.contains("the cache names") && why.contains("clean-up"),
            "{why}"
        );

        let nothing = Run::default();
        assert!(verdict(REPLACE, &nothing)
            .expect_err("no quote")
            .contains("nothing sent"));
        let refused = Run {
            refused: Some("free 1 USDC does not cover".to_owned()),
            ..Run::default()
        };
        assert_eq!(
            verdict(REPLACE, &refused),
            Err("free 1 USDC does not cover".to_owned())
        );
    }

    #[test]
    fn rest_replace_fails_an_update_off_its_planned_price_a_cancel_of_a_stale_id_or_an_extra_order()
    {
        let mut off_price = REPLACED;
        off_price[6] = "ask Updated 0-802 81.435000000";
        let why =
            verdict(REPLACE, &replaced(&off_price, OrderStatus::Canceled)).expect_err("price");
        assert!(why.contains("ask updated at"), "{why}");

        let mut stale = REPLACED;
        stale[8] = "ask Canceled 0-801";
        let why = verdict(REPLACE, &replaced(&stale, OrderStatus::Canceled)).expect_err("stale");
        assert!(why.contains("ask canceled under 0-801"), "{why}");

        let extra = Run {
            cached_orders: 3,
            ..replaced(&REPLACED, OrderStatus::Canceled)
        };
        let why = verdict(REPLACE, &extra).expect_err("extra");
        assert!(why.contains("the node's cache holds 3 orders"), "{why}");
    }

    #[test]
    fn only_a_single_resting_command_plans_a_single_resting_order() {
        let q = quote("76.000000000", "76.100000000");
        for rung in [Rung::IocNomatch, Rung::IocFill, Rung::PostOnly, REPLACE] {
            let why = plan_rest(rung, &q, 0, usdc(5.0)).expect_err("not a resting command");
            assert!(why.contains("no single resting order"), "{rung:?}: {why}");
        }
    }

    #[test]
    fn a_failed_rest_replace_prints_each_order_s_last_venue_order_id_and_its_removal() {
        let failed = Run {
            cleanup: Some("no answer within 420s at Sell".to_owned()),
            ..replaced(&REPLACED[..6], OrderStatus::Accepted)
        };
        let lines = replace_run_lines(&failed, "/w/key.json", true);
        assert_eq!(
            lines,
            [
                "O-DRV-BID: ACCEPTED, 0.000000000 filled",
                "O-DRV-ASK: ACCEPTED, 0.000000000 filled",
                "venue order 0-800 (bid); if it still rests, it is removed with: drv-spot-order \
                 cancel --keypair /w/key.json --instr 0 --side bid --order-id 800",
                "venue order 0-801 (ask); if it still rests, it is removed with: drv-spot-order \
                 cancel --keypair /w/key.json --instr 0 --side ask --order-id 801",
                "these are the last ids the node saw: a replace it did not see moves an order to \
                 a new id, and `drv-exec-live gate0` reads what the wallet has resting",
            ]
        );
        assert_eq!(replace_run_lines(&failed, "/w/key.json", false).len(), 2);
    }

    const LADDER: Rung = Rung::RestLadder;

    #[test]
    fn rest_ladder_takes_its_two_files_and_no_other_flag() {
        let both = [
            "rest-ladder",
            "--ladder-a",
            "/w/a.txt",
            "--ladder-b",
            "/w/b.txt",
        ];
        assert_eq!(keyed_rung(&both).expect("both files"), LADDER);
        let mut refused: Vec<Vec<&str>> = vec![
            vec!["rest-ladder"],
            vec!["rest-ladder", "--ladder-a", "/w/a.txt"],
            vec!["rest-ladder", "--ladder-b", "/w/b.txt"],
            vec![
                "rest-replace",
                "--ladder-a",
                "/w/a.txt",
                "--ladder-b",
                "/w/b.txt",
            ],
            vec!["rest-cancel", "--ladder-a", "/w/a.txt"],
            vec!["post-only", "--ladder-b", "/w/b.txt"],
        ];
        for flag in [
            ["--below-bps", "500"],
            ["--qty", "0.02"],
            ["--wait-secs", "30"],
        ] {
            refused.push([&both[..], &flag[..]].concat());
        }
        for line in &refused {
            assert!(keyed_rung(line).is_err(), "{line:?}");
        }
    }

    fn lq(side: u8, price_raw: i64, qty_raw: i64) -> LadderQuote {
        LadderQuote {
            side,
            price_raw,
            qty_raw,
        }
    }

    #[test]
    fn a_ladder_file_is_one_quote_a_line_and_its_comments() {
        let text = "# drawn\nbid 54.555000000 0.020000000\n\n  ask 55.665 0.03\n\
                    # dropped ask 55.005000000 0.010000000\n";
        assert_eq!(
            ladder_quotes(text),
            Ok(vec![
                lq(0, 54_555_000_000, 20_000_000),
                lq(1, 55_665_000_000, 30_000_000)
            ])
        );
        assert_eq!(ladder_quotes("# nothing\n"), Ok(vec![]));
        for (bad, line) in [
            ("buy 54.555 0.02", "line 1"),
            ("bid 54.555", "line 1"),
            ("bid 54.555 0.02 x", "line 1"),
            ("# a\nbid 54.5550000001 0.02", "line 2"),
            ("bid -54.555 0.02", "line 1"),
            ("bid 0 0.02", "line 1"),
            ("bid 54.555 0.000000000", "line 1"),
            ("bid 54,555 0.02", "line 1"),
            ("bid .5 0.02", "line 1"),
            ("bid 54.555 1e-2", "line 1"),
        ] {
            let why = ladder_quotes(bad).expect_err(bad);
            assert!(why.starts_with(&format!("{line}:")), "{bad}: {why}");
        }
    }

    /// Two ladders over a best bid of 76.0 and a best ask of 76.1: bids at
    /// or under 74.48, asks at or over 77.622, on the 0.005 step.
    fn ladders() -> [Vec<LadderQuote>; 2] {
        [
            vec![
                lq(0, 74_480_000_000, 20_000_000),
                lq(0, 74_000_000_000, 30_000_000),
                lq(1, 77_625_000_000, 20_000_000),
            ],
            vec![
                lq(1, 78_000_000_000, 20_000_000),
                lq(0, 73_000_000_000, 20_000_000),
                lq(0, 72_500_000_000, 25_000_000),
            ],
        ]
    }

    #[test]
    fn rest_ladder_plans_its_lists_in_file_order_and_c_a_short_bid_at_b_s_lowest() {
        let q = quote("76.000000000", "76.100000000");
        let [a, b, c] = plan_ladder(&ladders(), &q, 0).expect("planned");
        let order = |side, qty: &str, px: &str| (side, Quantity::from(qty), Price::from(px));
        assert_eq!(
            a,
            [
                order(OrderSide::Buy, "0.020000000", "74.480000000"),
                order(OrderSide::Buy, "0.030000000", "74.000000000"),
                order(OrderSide::Sell, "0.020000000", "77.625000000"),
            ]
        );
        assert_eq!(b[0], order(OrderSide::Sell, "0.020000000", "78.000000000"));
        assert_eq!(b.len(), 3);
        assert_eq!(c, [order(OrderSide::Buy, "0.010000000", "72.500000000")]);
    }

    #[test]
    fn rest_ladder_refuses_before_anything_is_sent() {
        let q = quote("76.000000000", "76.100000000");
        let refusal = |ladders: [Vec<LadderQuote>; 2], open: usize| {
            let why = plan_ladder(&ladders, &q, open).expect_err("a refusal");
            assert!(why.ends_with("not sent"), "{why}");
            why
        };
        let with = |at: usize, quote: LadderQuote| {
            let mut ladders = ladders();
            ladders[0][at] = quote;
            ladders
        };
        assert!(refusal(ladders(), 1).contains("open order"));
        // A quantity of 0.02 to 0.03 at a price above 50.
        for qty in [19_999_999, 30_000_001, SHORT_QTY_RAW] {
            let why = refusal(with(0, lq(0, 74_480_000_000, qty)), 0);
            assert!(
                why.contains("a quantity outside 0.020000000 to 0.030000000"),
                "{why}"
            );
        }
        // At 50 or less the venue's minimum is 0.05: 0.05 to 0.075.
        let touch = (51_000_000_000, 51_100_000_000);
        for (price, qty, held) in [
            (49_900_000_000, 20_000_000, false),
            (49_900_000_000, 49_999_999, false),
            (49_900_000_000, 50_000_000, true),
            (49_900_000_000, 75_000_000, true),
            (49_900_000_000, 75_000_001, false),
            (49_980_000_000, 50_000_000, true),
        ] {
            let got = check_ladder("A", &[lq(0, price, qty)], touch);
            match got {
                Ok(()) => assert!(held, "{price} {qty}"),
                Err(why) => {
                    assert!(!held, "{price} {qty}: {why}");
                    assert!(
                        why.contains("a quantity outside 0.050000000 to 0.075000000"),
                        "{why}"
                    );
                }
            }
        }
        // A price off the venue's step of 0.005 at 74.
        let why = refusal(with(0, lq(0, 74_472_000_000, 20_000_000)), 0);
        assert!(
            why.contains("not a multiple of the venue's step 0.005"),
            "{why}"
        );
        // 200 bps or more behind the touch of its side.
        let why = refusal(with(0, lq(0, 74_485_000_000, 20_000_000)), 0);
        assert!(
            why.contains("less than 200 bps behind the best bid"),
            "{why}"
        );
        let why = refusal(with(2, lq(1, 77_620_000_000, 20_000_000)), 0);
        assert!(
            why.contains("less than 200 bps behind the best ask"),
            "{why}"
        );
        // No quote, more than 32.
        let mut none = ladders();
        none[0].clear();
        assert!(refusal(none, 0).contains("ladder A holds no quote"));
        let mut many = ladders();
        many[1] = (0..33)
            .map(|i| lq(0, 70_000_000_000 - i * 5_000_000, 20_000_000))
            .collect();
        assert!(refusal(many, 0).contains("ladder B holds 33 quotes, more than 32"));
        // Ladder B with no bid: step 3 has no price.
        let mut asks = ladders();
        asks[1].retain(|q| q.side == 1);
        assert!(refusal(asks, 0).contains("ladder B holds no bid"));
        // A bid at or above an ask, on a crossed book.
        let crossed = check_ladder(
            "A",
            &[
                lq(0, 58_800_000_000, 20_000_000),
                lq(1, 51_000_000_000, 20_000_000),
            ],
            (60_000_000_000, 50_000_000_000),
        );
        assert!(crossed
            .expect_err("crossed")
            .contains("a bid 58.800000000 at or above an ask 51.000000000"));
    }

    fn venue(orders: &[(i64, u8, i64, i64)], lamports: u64) -> Result<VenueRead, String> {
        Ok(VenueRead {
            instr_id: 0,
            orders: orders.to_vec(),
            lamports,
        })
    }

    const RESTING_A: [(i64, u8, i64, i64); 2] = [
        (801, 0, 74_480_000_000, 20_000_000),
        (802, 1, 77_625_000_000, 20_000_000),
    ];
    const RESTING_B: [(i64, u8, i64, i64); 2] = [
        (803, 0, 73_000_000_000, 20_000_000),
        (804, 1, 78_000_000_000, 20_000_000),
    ];
    /// `RESTING_A`'s sides, prices and remainings under other order ids.
    const RENAMED_A: [(i64, u8, i64, i64); 2] = [
        (901, 0, 74_480_000_000, 20_000_000),
        (902, 1, 77_625_000_000, 20_000_000),
    ];

    /// `orders` of instrument 0 as `node_open` gives the node's.
    fn held(orders: &[(i64, u8, i64, i64)]) -> Vec<Held> {
        let mut held: Vec<Held> = orders
            .iter()
            .map(|&(id, s, p, l)| (format!("0-{id}"), s, p, l))
            .collect();
        held.sort_unstable();
        held
    }

    /// A `rest-ladder` run of one bid and one ask a ladder that met every
    /// expectation.
    fn laddered() -> Run {
        let none = Quantity::from(NONE_FILLED);
        let steps = [
            "O-DRV-LA-01 Submitted",
            "O-DRV-LA-02 Submitted",
            "O-DRV-LA-01 Accepted 0-801",
            "O-DRV-LA-02 Accepted 0-802",
            "O-DRV-LB-01 Submitted",
            "O-DRV-LB-02 Submitted",
            "O-DRV-LA-01 Canceled 0-801",
            "O-DRV-LA-02 Canceled 0-802",
            "O-DRV-LB-01 Accepted 0-803",
            "O-DRV-LB-02 Accepted 0-804",
            "O-DRV-LC-01 Submitted",
            "O-DRV-LC-01 Rejected(Transaction simulation failed: Error processing \
             Instruction 2: custom program error: 0x82)",
            "O-DRV-LB-01 Canceled 0-803",
            "O-DRV-LB-02 Canceled 0-804",
        ];
        let orders = ["O-DRV-LA-01", "O-DRV-LA-02", "O-DRV-LB-01", "O-DRV-LB-02"]
            .iter()
            .map(|id| ((*id).to_owned(), OrderStatus::Canceled, none))
            .chain([("O-DRV-LC-01".to_owned(), OrderStatus::Rejected, none)])
            .collect();
        Run {
            steps: steps.iter().map(|s| (*s).to_owned()).collect(),
            done: true,
            submitted: true,
            ladder: LadderRun {
                sizes: [(1, 1), (1, 1)],
                reads: vec![
                    venue(&[], 1_000_000),
                    venue(&RESTING_A, 999_990),
                    venue(&RESTING_B, 999_980),
                    venue(&RESTING_B, 999_980),
                    venue(&[], 999_970),
                ],
                node: vec![held(&RESTING_A), held(&RESTING_B), held(&RESTING_B), vec![]],
                orders,
                ..LadderRun::default()
            },
            ..Run::default()
        }
    }

    #[test]
    fn a_rejection_names_error_130_in_the_preflight_s_words_or_a_landed_error_s() {
        // The endpoint's reply to a list sent with preflight, as a mainnet run printed it.
        assert!(names_130(
            "Transaction simulation failed: Error processing Instruction 2: custom program \
             error: 0x82\n  Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD failed: custom \
             program error: 0x82"
        ));
        assert!(names_130("{\"InstructionError\":[2,{\"Custom\":130}]}"));
        for other in [
            "Transaction simulation failed: Error processing Instruction 2: custom program \
             error: 0x84",
            "Transaction simulation failed: Error processing Instruction 2: custom program \
             error: 0x820",
            "{\"InstructionError\":[2,{\"Custom\":132}]}",
            "{\"InstructionError\":[2,{\"Custom\":1300}]}",
        ] {
            assert!(!names_130(other), "{other}");
        }
    }

    #[test]
    fn rest_ladder_passes_on_each_step_s_answers_and_venue_reads() {
        assert_eq!(verdict(LADDER, &laddered()), Ok(()));
        // An order the venue placed at another price: its update is allowed.
        let mut updated = laddered();
        updated
            .steps
            .insert(4, "O-DRV-LA-02 Updated 0-802 77.630000000".to_owned());
        assert_eq!(verdict(LADDER, &updated), Ok(()));

        let fails = |run: &Run, why: &str| {
            let got = verdict(LADDER, run).expect_err("a failure");
            assert!(got.contains(why), "{got}");
        };
        let mut other = laddered();
        other.steps[11] = "O-DRV-LC-01 Rejected(DERIVERSE_EXPIRED)".to_owned();
        fails(&other, "O-DRV-LC-01 events");
        let mut twice = laddered();
        twice.steps.push("O-DRV-LB-01 Accepted 0-805".to_owned());
        fails(&twice, "O-DRV-LB-01 events");
        let mut open = laddered();
        open.ladder.orders[3].1 = OrderStatus::Accepted;
        fails(&open, "O-DRV-LB-02 ended ACCEPTED");
        let mut apart = laddered();
        apart.ladder.node[0] = Vec::new();
        fails(&apart, "venue read 1 holds");
        let mut fewer = laddered();
        fewer.ladder.reads[2] = venue(&RESTING_B[..1], 999_980);
        fails(&fewer, "venue read 2 holds (1, 0) bids and asks");
        let mut moved = laddered();
        moved.ladder.reads[3] = venue(&RESTING_A, 999_980);
        fails(&moved, "venue read 3 holds");
        let mut left = laddered();
        left.ladder.reads[4] = venue(&RESTING_B, 999_970);
        fails(&left, "venue read 4 holds");
        // List A's orders at the venue under other ids than the node's.
        let mut renamed = laddered();
        renamed.ladder.reads[1] = venue(&RENAMED_A, 999_990);
        fails(&renamed, "venue read 1 holds");
        fails(&renamed, "list A was accepted under");
        // Read 2 still holds an order of list A, the node too.
        let mut kept = laddered();
        let with_a = [RESTING_B[0], RESTING_B[1], RESTING_A[0]];
        kept.ladder.reads[2] = venue(&with_a, 999_980);
        kept.ladder.reads[3] = venue(&with_a, 999_980);
        kept.ladder.node[1] = held(&with_a);
        fails(&kept, "venue read 2 still holds list A's [\"0-801\"]");
        let mut short = laddered();
        short.ladder.reads.truncate(3);
        fails(&short, "3 of the 5 venue reads");
        let mut failed_read = laddered();
        failed_read.ladder.reads[1] = Err("timed out".to_owned());
        fails(&failed_read, "venue read 1 failed: timed out");
        let mut filled = laddered();
        filled.fills.push(fill(
            "0.010000000",
            "73.000000000",
            LiquiditySide::Maker,
            false,
        ));
        fails(&filled, "fill");
        let cleaned = Run {
            cleanup: Some("no answer within 420s at ListB: cancel_all_orders sent".to_owned()),
            ..laddered()
        };
        fails(&cleaned, "clean-up");
        fails(&Run::default(), "nothing sent");
        let refused = Run {
            refused: Some("ladder A holds no quote: not sent".to_owned()),
            ..Run::default()
        };
        assert_eq!(
            verdict(LADDER, &refused),
            Err("ladder A holds no quote: not sent".to_owned())
        );
    }

    #[test]
    fn rest_ladder_prints_each_read_and_on_failure_what_rests_with_its_removal() {
        assert_eq!(
            read_lines(1, 2, &venue(&RESTING_A, 999_990)),
            [
                "venue read 1, 2 of 3: 1 bid(s), 1 ask(s); wallet 999990 lamports",
                "  venue bid 74.480000000 0.020000000 0-801",
                "  venue ask 77.625000000 0.020000000 0-802",
            ]
        );
        assert_eq!(
            ladder_run_lines(&laddered(), "/w/key.json", false),
            [
                "list A: 2 CANCELED",
                "list B: 2 CANCELED",
                "list C: 1 REJECTED",
                "account totals before step 1: unknown; after step 4: unknown",
                "wallet before step 1: 1000000 lamports; after step 4: 999970 lamports; \
                 difference -30 lamports",
            ]
        );
        let mut totals = laddered();
        let both = wsol(1.0).zip(usdc(5.0));
        totals.ladder.totals = [both, both];
        let lines = ladder_run_lines(&totals, "/w/key.json", false);
        assert!(lines[3].contains("; difference "), "{lines:?}");

        let mut failed = laddered();
        failed.cleanup = Some("no answer within 420s at ListB: cancel_all_orders sent".to_owned());
        failed.ladder.left = Some(venue(&RESTING_B[..1], 999_980));
        let lines = ladder_run_lines(&failed, "/w/key.json", true);
        assert_eq!(
            lines.last().map(String::as_str),
            Some(
                "venue order 0-803 (bid) 73.000000000 0.020000000 rests after the clean-up; it \
                 is removed with: drv-spot-order cancel --keypair /w/key.json --instr 0 --side \
                 bid --order-id 803"
            )
        );
        failed.ladder.left = Some(Err("timed out".to_owned()));
        let lines = ladder_run_lines(&failed, "/w/key.json", true);
        assert!(
            lines
                .last()
                .is_some_and(|l| l.contains("drv-exec-live gate0")),
            "{lines:?}"
        );
        failed.ladder.left = Some(venue(&[], 999_980));
        let lines = ladder_run_lines(&failed, "/w/key.json", true);
        assert!(
            lines.last().is_some_and(|l| l.contains("holds no order")),
            "{lines:?}"
        );
    }

    #[test]
    fn a_read_holds_the_node_s_orders_under_the_venue_order_ids_the_node_holds_them_by() {
        let node = held(&RESTING_A);
        assert_eq!(read_holds(1, &venue(&RESTING_A, 1), &node, None), Ok(()));
        // The node's sides, prices and remainings under other venue order ids.
        let why = read_holds(1, &venue(&RENAMED_A, 1), &node, None).expect_err("other ids");
        assert!(why.contains("0-901") && why.contains("0-801"), "{why}");
        // One order fewer, one more.
        assert!(read_holds(2, &venue(&RESTING_A[..1], 1), &node, None).is_err());
        let more = [RESTING_A[0], RESTING_A[1], RESTING_B[0]];
        assert!(read_holds(2, &venue(&more, 1), &node, None).is_err());
        // An order of the node with no venue order id matches none.
        let mut unnamed = node.clone();
        unnamed[0].0 = String::new();
        assert!(read_holds(1, &venue(&RESTING_A, 1), &unnamed, None).is_err());
        // Read 3: read 2's orders; read 4: none.
        let two = venue(&RESTING_B, 1).expect("a read");
        assert_eq!(
            read_holds(3, &venue(&RESTING_B, 2), &[], Some(&two)),
            Ok(())
        );
        assert!(read_holds(3, &venue(&RESTING_B[..1], 2), &[], Some(&two)).is_err());
        assert!(read_holds(3, &venue(&RESTING_B, 2), &[], None).is_err());
        assert_eq!(read_holds(4, &venue(&[], 3), &[], Some(&two)), Ok(()));
        assert!(read_holds(4, &venue(&RESTING_B[..1], 3), &[], Some(&two)).is_err());
        // A failed read holds nothing.
        assert_eq!(
            read_holds(1, &Err("timed out".to_owned()), &node, None),
            Err("venue read 1 failed: timed out".to_owned())
        );
    }

    #[test]
    fn a_step_s_read_is_read_again_until_it_holds_what_the_step_leaves_then_cleans_up() {
        let node = held(&RESTING_A);
        let right = venue(&RESTING_A, 1);
        // The venue not showing list A yet.
        let stale = venue(&[], 1);
        // A read that holds it at the second try: the next step is sent.
        assert!(matches!(
            read_outcome(1, 1, &stale, &node, None),
            ReadOutcome::ReadAgain(_)
        ));
        assert_eq!(read_outcome(1, 2, &right, &node, None), ReadOutcome::Next);
        // Three reads that do not: the clean-up, naming both sides.
        assert!(matches!(
            read_outcome(1, 2, &stale, &node, None),
            ReadOutcome::ReadAgain(_)
        ));
        let ReadOutcome::CleanUp(why) = read_outcome(1, READS_PER_STEP, &stale, &node, None) else {
            panic!("the clean-up");
        };
        assert!(
            why.contains("venue read 1 holds []")
                && why.contains("0-801")
                && why.contains("3 of 3"),
            "{why}"
        );
        // Other venue order ids do not hold it either.
        assert!(matches!(
            read_outcome(1, 3, &venue(&RENAMED_A, 1), &node, None),
            ReadOutcome::CleanUp(_)
        ));
        // A failed read counts as one that does not hold it.
        let failed = Err("timed out".to_owned());
        assert!(matches!(
            read_outcome(4, 1, &failed, &[], None),
            ReadOutcome::ReadAgain(_)
        ));
        assert!(matches!(
            read_outcome(4, 3, &failed, &[], None),
            ReadOutcome::CleanUp(_)
        ));
        assert_eq!(
            read_outcome(4, 1, &venue(&[], 1), &[], None),
            ReadOutcome::Next
        );
    }

    #[tokio::test(start_paused = true)]
    async fn every_venue_read_is_made_venue_read_delay_after_it_is_due() {
        let start = tokio::time::Instant::now();
        let called = std::cell::Cell::new(None);
        let read = || {
            called.set(Some(start.elapsed()));
            std::future::ready(venue(&RESTING_B, 1))
        };
        // After the clean-up of a run that sent a list.
        let run = RefCell::new(Run {
            submitted: true,
            cleanup: Some("no answer within 420s at ListB: cancel_all_orders sent".to_owned()),
            ..Run::default()
        });
        read_left(&run, read).await;
        assert!(
            called.get().is_some_and(|t| t >= VENUE_READ_DELAY),
            "{:?}",
            called.get()
        );
        assert_eq!(run.borrow().ladder.left, Some(venue(&RESTING_B, 1)));
        // A read the strategy asked for.
        called.set(None);
        let start = tokio::time::Instant::now();
        run.borrow_mut().ladder.read_due = true;
        serve_read(&run, || {
            called.set(Some(start.elapsed()));
            std::future::ready(venue(&[], 2))
        })
        .await;
        assert!(
            called.get().is_some_and(|t| t >= VENUE_READ_DELAY),
            "{:?}",
            called.get()
        );
        assert_eq!(run.borrow().ladder.fresh, Some(venue(&[], 2)));
        assert!(!run.borrow().ladder.read_due);
        // No read asked for, and a run that passed: no read.
        called.set(None);
        serve_read(&run, read).await;
        read_left(&RefCell::new(Run::default()), read).await;
        assert_eq!(called.get(), None);
    }
}
