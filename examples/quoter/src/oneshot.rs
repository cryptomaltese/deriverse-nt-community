//! The two one-shot strategies: `rebalance` (one MARKET IOC order that moves
//! the SOL holding to the target) and `cancel-all` (one mass cancel, waited
//! for). Each hands its lines back to the process and marks itself done.

use std::cell::RefCell;
use std::collections::HashSet;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::execution::market_price_raw;
use nautilus_common::actor::DataActor;
use nautilus_common::timer::TimeEvent;
use nautilus_core::DurationNanos;
use nautilus_model::enums::{OrderSide, TimeInForce};
use nautilus_model::events::{
    OrderCanceled, OrderDenied, OrderExpired, OrderFilled, OrderRejected,
};
use nautilus_model::identifiers::{AccountId, ClientOrderId, InstrumentId};
use nautilus_model::instruments::Instrument;
use nautilus_model::orders::Order;
use nautilus_model::types::Quantity;
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyCore};

use crate::config::{nano, NANO_PER_SOL};
use crate::exit::{exit_step, ExitStep};
use crate::ledger::Side;
use crate::price::{from_raw, to_raw};
use crate::rebalance::{plan, Plan};

const TICK: &str = "DRV-QUOTER-ONESHOT";
const TICK_EVERY: DurationNanos = DurationNanos::from_millis(500);
/// A MARKET order's last event, from its submit: longer than the adapter's
/// expiry proof (spec §4 bound of 398 800 ms).
const ORDER_WAIT_NS: u64 = 480_000_000_000;
/// `cancel-all`: the answer to the mass cancel.
const CANCEL_WAIT_NS: u64 = 120_000_000_000;
/// The instrument and account, from start.
const START_WAIT_NS: u64 = 120_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Task {
    /// Move the holding to `target`, refusing a move above `max` (nano-SOL).
    Rebalance {
        target: i64,
        max: i64,
    },
    CancelAll,
}

/// What the strategy hands back.
#[derive(Debug, Default)]
pub struct Report {
    pub done: bool,
    /// The task did what it was for.
    pub ok: bool,
    pub lines: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    Starting,
    Ordered {
        id: ClientOrderId,
        deadline_ns: u64,
    },
    Cancelling {
        deadline_ns: u64,
        covered: HashSet<String>,
        /// When the last mass cancel went out.
        sent_ns: u64,
    },
    Done,
}

pub struct OneShot {
    core: StrategyCore,
    task: Task,
    instrument_id: InstrumentId,
    account_id: AccountId,
    interrupt: Arc<AtomicBool>,
    report: Rc<RefCell<Report>>,
    phase: Phase,
    started_ns: u64,
}

impl OneShot {
    pub fn new(
        core: StrategyCore,
        task: Task,
        instrument_id: InstrumentId,
        account_id: AccountId,
        interrupt: Arc<AtomicBool>,
        report: Rc<RefCell<Report>>,
    ) -> Self {
        Self {
            core,
            task,
            instrument_id,
            account_id,
            interrupt,
            report,
            phase: Phase::Starting,
            started_ns: 0,
        }
    }

    fn now(&self) -> u64 {
        self.clock().timestamp_ns().as_u64()
    }

    fn line(&self, text: String) {
        self.report.borrow_mut().lines.push(text);
    }

    fn done(&mut self, ok: bool, text: String) {
        self.line(text);
        self.phase = Phase::Done;
        let mut r = self.report.borrow_mut();
        r.done = true;
        r.ok = ok;
    }

    fn guarded(&mut self, what: &str, f: impl FnOnce(&mut Self) -> anyhow::Result<()>) {
        let failure = match catch_unwind(AssertUnwindSafe(|| f(self))) {
            Ok(Ok(())) => return,
            Ok(Err(e)) => format!("{what}: {e:#}"),
            Err(_) => format!("{what}: panicked"),
        };
        self.done(false, failure);
    }

    fn open_ids(&self) -> Vec<String> {
        self.cache()
            .orders_open(None, Some(&self.instrument_id), None, None, None)
            .iter()
            .map(|o| o.client_order_id().to_string())
            .collect()
    }

    fn inflight(&self) -> usize {
        self.cache()
            .orders_inflight(None, Some(&self.instrument_id), None, None, None)
            .len()
    }

    fn step(&mut self) -> anyhow::Result<()> {
        let now = self.now();
        if self.interrupt.load(Relaxed) && matches!(self.phase, Phase::Starting) {
            self.done(false, "interrupted before anything was sent".to_owned());
            return Ok(());
        }
        match self.phase.clone() {
            Phase::Done => Ok(()),
            Phase::Starting => match self.task {
                Task::Rebalance { target, max } => self.rebalance(now, target, max),
                Task::CancelAll => self.cancel_all(now),
            },
            Phase::Ordered { id, deadline_ns } => {
                if now >= deadline_ns {
                    let status = self.cache().order(&id).map(|o| o.status().to_string());
                    self.done(
                        false,
                        format!(
                            "no last event of {id} within the wait; the node holds it {status:?}"
                        ),
                    );
                }
                Ok(())
            }
            Phase::Cancelling {
                deadline_ns,
                covered,
                sent_ns,
            } => {
                let open = self.open_ids();
                match exit_step(now, deadline_ns, &open, self.inflight(), &covered, sent_ns) {
                    ExitStep::Wait => {}
                    ExitStep::Resend => {
                        let covered = open.iter().cloned().collect();
                        self.cancel_all_orders(self.instrument_id, None, None, false, None)?;
                        self.line(format!("mass cancel sent again: {open:?} open"));
                        self.phase = Phase::Cancelling {
                            deadline_ns,
                            covered,
                            sent_ns: now,
                        };
                    }
                    ExitStep::Done => {
                        self.done(true, "nothing open after the mass cancel".to_owned())
                    }
                    ExitStep::TimedOut => self.done(
                        false,
                        format!("still open after the mass cancel's wait: {open:?}"),
                    ),
                }
                Ok(())
            }
        }
    }

    /// The holding: the base currency's total in the node's account.
    fn holding(&self) -> Option<(i64, i64, u8)> {
        let instrument = self.cache().instrument(&self.instrument_id)?;
        let base = instrument.base_currency()?;
        let account = self.cache().account(&self.account_id)?;
        let total = account.balance(Some(base))?.total.as_f64();
        Some((
            nano(total),
            nano(instrument.size_increment().as_f64()).max(1),
            instrument.size_precision(),
        ))
    }

    /// The bounds of a MARKET buy and a MARKET sell over the node's last
    /// quote, the adapter's `market_price_raw`, at the `market_slippage_bps`
    /// of the adapter's default config, which `rebalance`'s execution client
    /// runs with. The client computes the bound again over a fresh read of
    /// the book when it sends: an order under the minimum at that bound (one
    /// that fell to 50 USDC or less between the two reads) is refused by the
    /// venue (error 130), nothing filled.
    fn market_prices(&self) -> Option<(i64, i64)> {
        let (bid, ask) = self
            .cache()
            .quote(&self.instrument_id)
            .map(|q| (to_raw(q.bid_price.as_f64()), to_raw(q.ask_price.as_f64())))?;
        let bps = DeriverseExecClientConfig::default().market_slippage_bps;
        let at = |side| market_price_raw(Some(bid), Some(ask), side, bps);
        Some((at(OrderSide::Buy)?, at(OrderSide::Sell)?))
    }

    fn rebalance(&mut self, now: u64, target: i64, max: i64) -> anyhow::Result<()> {
        let (Some((holding, increment, size_precision)), Some(prices)) =
            (self.holding(), self.market_prices())
        else {
            if now.saturating_sub(self.started_ns) > START_WAIT_NS {
                self.done(
                    false,
                    "no instrument, account balance or quote within the wait".to_owned(),
                );
            }
            return Ok(());
        };
        let open = self.open_ids();
        if !open.is_empty() || self.inflight() > 0 {
            self.done(
                false,
                format!(
                    "refused: the node holds orders on {}: {open:?}",
                    self.instrument_id
                ),
            );
            return Ok(());
        }
        let sol = |n: i64| n as f64 / NANO_PER_SOL;
        match plan(holding, target, increment, prices, max) {
            Plan::Nothing { delta, price, min } => self.done(
                true,
                format!(
                    "nothing to do: holding {} SOL, target {}, move {} under the minimum {} at {}",
                    sol(holding),
                    sol(target),
                    sol(delta),
                    sol(min),
                    from_raw(price)
                ),
            ),
            Plan::Refused { qty, max } => self.done(
                false,
                format!(
                    "refused: the move {} SOL is above rebalance_max_sol {} (holding {}, target {})",
                    sol(qty),
                    sol(max),
                    sol(holding),
                    sol(target)
                ),
            ),
            Plan::Order { side, qty } => {
                let quantity = Quantity::from_mantissa_exponent_checked(
                    u64::try_from(qty)?,
                    -9,
                    size_precision,
                )
                .map_err(|e| anyhow::anyhow!("quantity {qty}: {e}"))?;
                let order_side = match side {
                    Side::Buy => OrderSide::Buy,
                    Side::Sell => OrderSide::Sell,
                };
                let order = self.order().market(
                    self.instrument_id,
                    order_side,
                    quantity,
                    Some(TimeInForce::Ioc),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                let id = order.client_order_id();
                self.line(format!(
                    "holding {} SOL, target {}: MARKET IOC {order_side} {quantity} ({id})",
                    sol(holding),
                    sol(target)
                ));
                self.phase = Phase::Ordered {
                    id,
                    deadline_ns: now + ORDER_WAIT_NS,
                };
                self.submit_order(order, None, None, None)?;
            }
        }
        Ok(())
    }

    fn cancel_all(&mut self, now: u64) -> anyhow::Result<()> {
        if self.cache().instrument(&self.instrument_id).is_none() {
            if now.saturating_sub(self.started_ns) > START_WAIT_NS {
                self.done(false, "no instrument within the wait".to_owned());
            }
            return Ok(());
        }
        let open = self.open_ids();
        self.line(format!("open before the mass cancel: {open:?}"));
        self.phase = Phase::Cancelling {
            deadline_ns: now + CANCEL_WAIT_NS,
            covered: open.iter().cloned().collect(),
            sent_ns: now,
        };
        self.cancel_all_orders(self.instrument_id, None, None, false, None)?;
        Ok(())
    }

    /// The MARKET order's last event: done, with what the node holds of it.
    fn order_ended(&mut self, id: &ClientOrderId, what: String) {
        if !matches!(&self.phase, Phase::Ordered { id: ours, .. } if ours == id) {
            return;
        }
        let order = self
            .cache()
            .order(id)
            .map(|o| (o.status().to_string(), o.filled_qty(), o.avg_px()));
        let ok = order
            .as_ref()
            .is_some_and(|(_, filled, _)| filled.as_f64() > 0.0);
        self.done(ok, format!("{what}; the node's order: {order:?}"));
    }
}

nautilus_strategy!(OneShot, {
    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.line(format!(
            "fill: {} {} at {}, {}, commission {}, trade {}",
            event.order_side,
            event.last_qty,
            event.last_px,
            event.liquidity_side,
            event
                .commission
                .map_or("none".to_owned(), |c| c.to_string()),
            event.trade_id
        ));
        let closed = self
            .cache()
            .order(&event.client_order_id)
            .is_some_and(|o| o.is_closed());
        if closed {
            self.order_ended(&event.client_order_id, "filled".to_owned());
        }
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        self.order_ended(
            &event.client_order_id,
            "canceled (IOC remainder)".to_owned(),
        );
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.order_ended(
            &event.client_order_id,
            format!("rejected: {}", event.reason),
        );
    }

    fn on_order_denied(&mut self, event: OrderDenied) {
        self.order_ended(&event.client_order_id, format!("denied: {}", event.reason));
    }

    fn on_order_expired(&mut self, event: OrderExpired) {
        self.order_ended(&event.client_order_id, "expired".to_owned());
    }
});

impl fmt::Debug for OneShot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OneShot")
            .field("task", &self.task)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl DataActor for OneShot {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.started_ns = self.now();
        self.subscribe_quotes(self.instrument_id, None, None);
        self.clock()
            .set_timer_ns(TICK, TICK_EVERY, None, None, None, None, None)
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        if self.phase != Phase::Done {
            let r = self.report.borrow();
            if !r.done {
                drop(r);
                self.line("the node stopped before the task's end".to_owned());
            }
        }
        Ok(())
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == TICK {
            self.guarded("step", OneShot::step);
        }
        Ok(())
    }
}
