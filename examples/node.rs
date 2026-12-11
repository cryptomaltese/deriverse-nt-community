//! One `LiveNode` at its default config around the Deriverse data and
//! execution clients, and one strategy that sends one order on the first
//! quote. Mainnet `WSOL-USDC.DERIVERSE`; at most one order per run, and the
//! two IOC commands and `rest-touch` spend real funds.
//!
//!   cargo run --release --example drv-node --
//!       <ioc-nomatch|ioc-fill|post-only|rest-cancel|rest-mass-cancel|rest-touch|rest-replace>
//!       --keypair <path> [--below-bps <b>] [--wait-secs <s>] [--qty <q>]
//!       [--rpc-url <url>] [--ws-url <url>] [--api-key-file <path>]
//!
//! | Command | Order | Passes on |
//! |---|---|---|
//! | `ioc-nomatch` | LIMIT IOC BUY `QTY` at best bid × 0.95 | `Submitted`, `Canceled`, or `Submitted`, `Accepted`, `Canceled`; nothing filled |
//! | `ioc-fill` | LIMIT IOC BUY `QTY` at best ask × 1.01 | `Submitted`, `Accepted`, `Filled` × k ≥ 1; the cached order `FILLED` for `QTY` |
//! | `post-only` | LIMIT IOC BUY `QTY`, post-only, at best bid × 0.95 | `Denied(UNSUPPORTED_POST_ONLY)` alone, in `on_order_denied`; nothing sent |
//! | `rest-cancel` | LIMIT GTC post-only BUY `QTY`, `--below-bps b` under the best bid (default 500, `200 ≤ b ≤ 800`), floored to the venue's price step; `cancel_order` on its `OrderAccepted` | `Submitted`, `Accepted`, (`Updated`), `Canceled`; nothing filled |
//! | `rest-mass-cancel` | the order of `rest-cancel`, under the same `--below-bps b`; on its `OrderAccepted`, one `cancel_all_orders` of the instrument with no side, which the client sends as one `SpotMassCancel` and which cancels every order the wallet has resting on the instrument | as `rest-cancel` |
//! | `rest-replace` | two orders, LIMIT GTC post-only, `QTY` each: a BUY `--below-bps b` under the best bid (default 500, `200 ≤ b ≤ 600`) and a SELL `b` over the best ask, each on the venue's price step. Once both are accepted, one `modify_orders` of both, each 100 bps further from the touch (one quote replace); once both are updated, one `modify_order` of the SELL, 200 bps further than its first price; once it is updated, `cancel_order` of the BUY; once that is canceled, one `cancel_all_orders` of the instrument with no side. Each event is printed as it comes | BUY: `Submitted`, `Accepted`, `Updated`, `Canceled`; SELL: `Submitted`, `Accepted`, `Updated`, `Updated`, `Canceled`; each `OrderUpdated` under a new venue order id, at the price planned for that order and step; each `OrderCanceled` under the order's last venue order id; the node's cache resolving every venue order id each order had to it, and holding these two orders on the instrument and no other; nothing filled |
//! | `rest-touch` | LIMIT GTC post-only BUY `--qty q` (default 0.02, `0.02 ≤ q ≤ 0.06`) at the best bid, floored to the price step; a fill is waited for `--wait-secs s` (default 120, `1 ≤ s ≤ 3600`) from its `OrderAccepted`, then what is left is cancelled, after a partial fill too | `Submitted`, `Accepted`, (`Updated`), then `Filled`, `Canceled`, `CancelRejected`, `CancelDenied` only; each `OrderFilled` a maker fill at the order's price; the order `FILLED` or `CANCELED`, its fills summing to its `filled_qty`; a refused cancel only on an order that ends `FILLED`, or `CANCELED` when each refusal is `DERIVERSE_NOT_RESTING` |
//!
//! Each step is recorded in the strategy callback of its name. The run
//! prints `drv-node <command>: <steps>`, whatever the node's end, then `PASS`
//! or `FAIL: <why>`, and exits 0 iff it passed and the node stopped clean.
//! Ctrl-C stops the node.
//!
//! The resting commands send nothing when the node holds an open order on
//! the instrument, when the bid is not under the best ask, when an order is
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

use std::cell::RefCell;
use std::fmt;
use std::process::ExitCode;
use std::rc::Rc;
use std::time::Duration;

use anyhow::Context;
use nautilus_common::actor::DataActor;
use nautilus_common::enums::Environment;
use nautilus_common::timer::TimeEvent;
use nautilus_core::DurationNanos;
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
use nautilus_model::orders::Order;
use nautilus_model::types::{Money, Price, Quantity};
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyConfig, StrategyCore};

use deriverse_nt::common::consts::{DF, PRICE_PRECISION};
use deriverse_nt::common::resting::{
    bid_below_raw, spot_price_step_raw, REST_BELOW_BPS, REST_BELOW_BPS_MAX, REST_BELOW_BPS_MIN,
    TOUCH_WAIT_SECS, TOUCH_WAIT_SECS_MAX,
};
use deriverse_nt::config::{CliArgs, DeriverseDataClientConfig, DeriverseExecClientConfig, Takes};
use deriverse_nt::factories::{DeriverseDataClientFactory, DeriverseExecutionClientFactory};
use deriverse_nt::tx::build::price_to_raw;

const USAGE: &str = "drv-node <ioc-nomatch|ioc-fill|post-only|rest-cancel|rest-mass-cancel|\
                     rest-touch|rest-replace> --keypair <path> [--below-bps <b>] [--wait-secs <s>] \
                     [--qty <q>]";
const SUBCOMMANDS: &[&str] = &[
    "ioc-nomatch",
    "ioc-fill",
    "post-only",
    "rest-cancel",
    "rest-mass-cancel",
    "rest-touch",
    "rest-replace",
];
const VALUE_FLAGS: &[(&str, Takes)] = &[
    ("--keypair", Takes::Text),
    ("--below-bps", Takes::U32),
    ("--wait-secs", Takes::U64),
    ("--qty", Takes::Number),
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
/// The instrument's minimum quantity (venue error 130 below it).
const QTY: f64 = 0.02;
/// The most `rest-touch --qty` takes. Above twice `QTY`, a fill can leave
/// the minimum resting: the venue removes a remainder under it.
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

#[derive(Clone, Copy, Debug, PartialEq)]
enum Rung {
    IocNomatch,
    IocFill,
    PostOnly,
    RestCancel { below_bps: u32 },
    RestMassCancel { below_bps: u32 },
    RestTouch { wait_secs: u64, qty: f64 },
    RestReplace { below_bps: u32 },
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
            Rung::IocNomatch | Rung::IocFill | Rung::PostOnly | Rung::RestReplace { .. } => {}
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
        };
        if QTY * px > MAX_NOTIONAL_USD {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!(
                "{QTY} × {px} is above {MAX_NOTIONAL_USD} USD: not sent"
            ));
            run.done = true;
            return Ok(());
        }
        // The price is worked out from the quote: the checked constructors
        // refuse what `new` would panic on.
        let (Ok(quantity), Ok(price)) = (
            Quantity::new_checked(QTY, quote.bid_size.precision),
            Price::new_checked(px, quote.bid_price.precision),
        ) else {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!(
                "{QTY} at {px} is no quantity and price Nautilus holds: not sent"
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

/// `rest-replace`'s prices: the BUY's, first and after the batch; the
/// SELL's, first, after the batch and after its own modify.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Quotes {
    qty: Quantity,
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
        for (first, (cid, side, price)) in [
            (true, (BID, OrderSide::Buy, quotes.bid[0])),
            (false, (ASK, OrderSide::Sell, quotes.ask[0])),
        ] {
            let order = self.order().limit(
                self.instrument_id,
                side,
                quotes.qty,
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

/// `rest-replace`'s prices over the first quote, from what the node holds:
/// `open` orders on the instrument, the free balances of its quote and base
/// currencies. The BUY `below_bps` under the best bid, then
/// `REPLACE_STEP_BPS` further; the SELL `below_bps` over the best ask, then
/// `REPLACE_STEP_BPS` further, then twice that; each on the venue's price
/// step, `QTY` each. `Err`: why nothing is sent.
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
    if QTY * px > MAX_NOTIONAL_USD {
        return Err(format!(
            "{QTY} × {px} is above {MAX_NOTIONAL_USD} USD: not sent"
        ));
    }
    let (Ok(qty), Some(bid0), Some(bid1), Some(ask0), Some(ask1), Some(ask2)) = (
        Quantity::new_checked(QTY, quote.bid_size.precision),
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
    if free_quote.as_decimal() < qty.as_decimal() * bid0.as_decimal() {
        return Err(format!(
            "free {free_quote} does not cover the {qty} × {bid0} the BUY locks: not sent"
        ));
    }
    let Some(free_base) = free_base else {
        return Err(format!(
            "the node holds no balance of the base currency in {ACCOUNT_ID}: not sent"
        ));
    };
    if free_base.as_decimal() < qty.as_decimal() {
        return Err(format!(
            "free {free_base} does not cover the {qty} the SELL locks: not sent"
        ));
    }
    Ok(Quotes {
        qty,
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

/// A resting command's order over the first quote, from what the node
/// holds: `open` orders on the instrument, `free` the free balance of its
/// quote currency. `QTY` at the best bid less `--below-bps` (`rest-cancel`,
/// `rest-mass-cancel`) or `--qty` at the best bid (`rest-touch`), floored to
/// the venue's price step. `Err`: why it is not sent.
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
    let (below_bps, qty) = match rung {
        Rung::RestCancel { below_bps } | Rung::RestMassCancel { below_bps } => (below_bps, QTY),
        Rung::RestTouch { qty, .. } => (0, qty),
        Rung::IocNomatch | Rung::IocFill | Rung::PostOnly | Rung::RestReplace { .. } => {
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
                    status == OrderStatus::Filled && filled.as_f64() == QTY
                })
        }
        Rung::PostOnly => steps[..] == ["Denied(UNSUPPORTED_POST_ONLY)"],
        Rung::RestCancel { .. } | Rung::RestMassCancel { .. } | Rung::RestTouch { .. } => {
            return verdict_rest(rung, run)
        }
        Rung::RestReplace { .. } => return verdict_replace(run),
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
            tokio::time::sleep(Duration::from_millis(250)).await;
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
/// `--qty` each its own commands', within its range.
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
            let q = qty.unwrap_or(QTY);
            anyhow::ensure!(
                (QTY..=QTY_MAX).contains(&q),
                "--qty {q}: rest-touch takes {QTY} ≤ q ≤ {QTY_MAX}"
            );
            Rung::RestTouch {
                wait_secs: s,
                qty: q,
            }
        }
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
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
        qty: QTY,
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
                    qty
                }
            );
        }
        assert_eq!(
            keyed_rung(&["rest-touch", "--qty", "0.05", "--wait-secs", "600"]).expect("both"),
            Rung::RestTouch {
                wait_secs: 600,
                qty: 0.05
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
                    qty: QTY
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
            qty,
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
        assert_eq!(quotes.qty, Quantity::from("0.020000000"));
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
                qty: Quantity::from("0.020000000"),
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
}
