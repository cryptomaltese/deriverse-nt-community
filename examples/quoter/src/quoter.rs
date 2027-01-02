//! The quoter strategy: a two-sided post-only quoter on WSOL-USDC.DERIVERSE
//! around fair value, skewed by inventory, with the pause, the stale
//! suspension, the stops and the exit that cancels everything. In dry-run
//! it computes and logs the quotes and sends nothing. All its state lives on
//! the node's thread. R comes from a [`Reference`]; a [`QuoteGate`] may
//! withhold either side of each decision's quotes.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use deriverse_nt::tx::build::qty_to_raw;
use deriverse_nt::tx::send::IDENTICAL;
use nautilus_common::actor::DataActor;
use nautilus_common::timer::TimeEvent;
use nautilus_core::{Params, UnixNanos, UUID4};
use nautilus_model::data::QuoteTick;
use nautilus_model::enums::{OrderSide, TimeInForce};
use nautilus_model::events::{
    OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
    OrderEventAny, OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected,
    OrderRejected, OrderSubmitted, OrderUpdated,
};
use nautilus_model::identifiers::{AccountId, ClientOrderId, InstrumentId};
use nautilus_model::instruments::Instrument;
use nautilus_model::orders::{Order, OrderAny};
use nautilus_model::types::{Price, Quantity};
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyCore};
use serde_json::{json, Value};

use crate::cli::CRNCY_DECS;
use crate::config::{nano, Config, LadderConfig, Numbers, NANO_PER_SOL};
use crate::exit::{exit_step, ids, outstanding, ExitStep};
use crate::fair::{basis_observation, fair_gap_bps, Basis, Observed};
use crate::gate::{admitted, Admit, Proposal, QuoteGate};
use crate::inventory::Band;
use crate::keep;
use crate::ladder::{self, DrawError, Quote};
use crate::ladder_list::{Act, Answer, ListState, Resolved, Sent};
use crate::ladder_mode::{self, Balances, Inputs};
use crate::ledger::{fill_entry, Entry, Ledger, Side};
use crate::markout::{FillMark, Markouts, HORIZONS_S};
use crate::pause::{self, suspension, Edge, Hold, Kinds, Latch, Pause, Suspension};
use crate::price::{desired_orders, from_raw, step_at, to_raw, QuoteInput};
use crate::range::{Lines, Range, RangePause};
use crate::reference::{RefQuote, Reference};
use crate::requote::{plan, Action, Replace};
use crate::runlog::RunLog;
use crate::side::{inflight_timed_out, most_refused_in_row, SideState};
use crate::start::{basis_bps, basis_sane, start_step, Ready, StartStep};
use crate::steer::{range_usd, refused_line, steer_line, Note, SteerReader};
use crate::stop_after::{count_file, StopAfter, Tally};
use crate::stops::{stop_reason, Limits, PnlHistory, State, StopReason};
use crate::tuning::Tuning;

/// The decision timer's name.
const TICK: &str = "DRV-QUOTER-TICK";
/// `equity.jsonl` cadence.
const EQUITY_EVERY_NS: u64 = 10_000_000_000;
const PRICE_EXPONENT: i8 = -9;
/// How far behind the clock a fill's `ts_event` may be and still date it.
const FILL_TS_TRUST_NS: u64 = 600_000_000_000;
/// Ladder mode: how long a list in flight landed in part holds before it
/// stops the run.
const PART_LANDED_WAIT_MS: u64 = 1_000;

/// What the strategy hands back to the process when it ends.
#[derive(Debug, Default)]
pub struct Outcome {
    /// The strategy is finished: the process may stop the node.
    pub done: bool,
    pub reason: Option<StopReason>,
    pub detail: Option<String>,
    pub pnl_usd: f64,
    pub fills: u64,
    /// `summary.json` without the node's open orders at the end.
    pub summary: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    DryRun,
    Run { cancel_resting: bool },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    /// `run`: the check for open orders on the instrument.
    Starting,
    /// `run --cancel-resting`: the start's mass cancel is out.
    Clearing {
        deadline_ns: u64,
        covered: HashSet<String>,
        /// When the last mass cancel went out.
        sent_ns: u64,
    },
    /// The basis has not yet seen `warmup_s`.
    Warming,
    Trading,
    /// A stop: the mass cancel is out, its answer awaited.
    Exiting {
        deadline_ns: u64,
        covered: HashSet<String>,
        /// When the last mass cancel went out.
        sent_ns: u64,
    },
    /// A stop whose exit failed (an error or a panic in it): the process
    /// stops the node.
    ExitFailed,
    Done,
}

/// The start check has not passed: the run is not yet trading.
fn before_start_check(phase: &Phase) -> bool {
    matches!(
        phase,
        Phase::Starting | Phase::Clearing { .. } | Phase::Warming
    )
}

/// Whether the node's stop (`on_stop`) sends one mass cancel in `phase`:
/// once the start check has passed, in every phase but `Done`.
fn mass_cancel_on_stop(phase: &Phase) -> bool {
    !before_start_check(phase) && *phase != Phase::Done
}

/// The phase a stop in `phase` whose exit failed leaves the run in: `Done`
/// before the start check has passed (nothing was sent), else
/// `ExitFailed`.
fn failed_exit_phase(phase: &Phase) -> Phase {
    if before_start_check(phase) {
        Phase::Done
    } else {
        Phase::ExitFailed
    }
}

/// The detail of a stop in `run` before the start check has passed: what
/// the run sent, `mass_cancels` the clearing mass cancels of
/// `--cancel-resting`.
fn before_start_detail(mass_cancels: u64) -> String {
    let sent = match mass_cancels {
        0 => return "before the start check passed: nothing sent".to_owned(),
        1 => "the clearing mass cancel was sent".to_owned(),
        n => format!("the clearing mass cancel was sent {n} times"),
    };
    format!("before the start check passed: {sent} (--cancel-resting), no order")
}

/// The stop's detail once the node's stop could send no mass cancel
/// (`why`): the detail it had, then that.
fn no_mass_cancel_detail(detail: Option<&str>, why: &str) -> String {
    let note = format!("no mass cancel could be sent at the node's stop: {why}");
    match detail {
        Some(d) => format!("{d}; {note}"),
        None => note,
    }
}

/// The `no_answer` detail of a list of `orders` that waited `waited_s`,
/// `answered` of them answered, against `answer_wait_s`.
fn list_wait_detail(waited_s: f64, orders: usize, answered: usize, answer_wait_s: f64) -> String {
    format!(
        "the list of {orders} orders waited {waited_s:.1} s, {} unanswered \
         (answer_wait_s {answer_wait_s})",
        orders.saturating_sub(answered)
    )
}

/// The `no_answer` detail of a list of `orders` landed in part for `held_s`,
/// `answered` of them answered.
fn part_landed_detail(held_s: f64, orders: usize, answered: usize) -> String {
    format!(
        "the list of {orders} orders landed with {} unanswered for {held_s:.1} s",
        orders.saturating_sub(answered)
    )
}

/// At a decision at `now_ns`, `part` the list in flight landed in part (its
/// orders, how many answered; `ListState::part_landed`): `since` is the
/// time it was first seen so, none once it is not. `Some((held_ns, orders,
/// answered))` once it has held for `PART_LANDED_WAIT_MS` or longer.
fn part_landed_stop(
    since: &mut Option<u64>,
    part: Option<(usize, usize)>,
    now_ns: u64,
) -> Option<(u64, usize, usize)> {
    let Some((orders, answered)) = part else {
        *since = None;
        return None;
    };
    let held_ns = now_ns.saturating_sub(*since.get_or_insert(now_ns));
    (held_ns >= PART_LANDED_WAIT_MS * 1_000_000).then_some((held_ns, orders, answered))
}

/// Runs `f`; a panic in it comes back as its text.
fn caught<T>(f: impl FnOnce() -> T) -> Result<T, String> {
    catch_unwind(AssertUnwindSafe(f)).map_err(|panic| panic_text(&*panic))
}

/// Each order with a modify out, and the modify call it went in (the call's
/// number). A modify call is one transaction; a denial sent nothing.
#[derive(Debug, Default)]
struct ModifyCalls(HashMap<ClientOrderId, u64>);

impl ModifyCalls {
    /// Call `call` went out for `ids`.
    fn sent(&mut self, ids: &[ClientOrderId], call: u64) {
        for id in ids {
            self.0.insert(*id, call);
        }
    }

    /// The modify of `id` was answered (`denied`: by `OrderModifyDenied`).
    /// `true`: the call's transaction is to be taken back (a denial of the
    /// call's last order out).
    fn answered(&mut self, id: &ClientOrderId, denied: bool) -> bool {
        let Some(call) = self.0.remove(id) else {
            return false;
        };
        denied && !self.0.values().any(|c| *c == call)
    }

    /// `id` closed: its modify, if one is out, is no longer the call's to
    /// answer (its transaction stays counted: it was sent).
    fn ended(&mut self, id: &ClientOrderId) {
        self.0.remove(id);
    }

    /// The call to `ids` failed: nothing went out.
    fn unsent(&mut self, ids: &[ClientOrderId]) {
        for id in ids {
            self.0.remove(id);
        }
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// The venue's touch from the last quote, raw, the size at each side of it,
/// nano-SOL, and when it came.
#[derive(Clone, Copy, Debug)]
struct VenueTop {
    bid: i64,
    ask: i64,
    bid_size: i64,
    ask_size: i64,
    recv_ns: u64,
}

impl VenueTop {
    fn mid(&self) -> f64 {
        from_raw(self.bid + self.ask) / 2.0
    }

    /// Age at `now_ns`, s.
    fn age_s(&self, now_ns: u64) -> f64 {
        now_ns.saturating_sub(self.recv_ns) as f64 / 1e9
    }
}

/// The instrument's precisions, from the cache.
#[derive(Clone, Copy, Debug)]
struct Specs {
    price_precision: u8,
    size_precision: u8,
    /// nano-SOL.
    size_increment: i64,
}

#[derive(Clone, Copy, Debug, Default)]
struct Counters {
    submits: u64,
    /// One per side requoted (a cancel for a requote, or an order modified).
    requotes: u64,
    /// Orders sent in modifies.
    modifies: u64,
    /// Modify calls (one per decision that modifies).
    modify_transactions: u64,
    /// `OrderModifyRejected` and `OrderModifyDenied`, the node's in-flight
    /// time-out aside.
    modify_rejects: u64,
    /// `OrderModifyRejected` with the node's in-flight time-out.
    modify_timeouts: u64,
    cancels: u64,
    cancels_refused: u64,
    /// `OrderCancelRejected` with the node's in-flight time-out.
    cancel_timeouts: u64,
    mass_cancels: u64,
    pauses: u64,
    fair_gap_pauses: u64,
    stale_suspensions: u64,
    rejected: u64,
    denied: u64,
}

const BID: usize = 0;
const ASK: usize = 1;

/// The ladder mode (a `[ladder]` table): its config, its lists, the steer
/// file's reader once started, and what the summary counts of it.
struct Ladder {
    cfg: LadderConfig,
    list: ListState,
    steer: Option<SteerReader>,
    /// The last decision's refusal by `draw`, for the `no_ladder` event when
    /// it changes.
    draw_error_last: Option<DrawError>,
    /// The sides that waited for a limit out of reach at the last decision,
    /// for the `waiting` event when they change.
    waiting_last: [bool; 2],
    /// Lists sent, the quotes they held, and lists refused whole.
    lists: u64,
    quotes: u64,
    refused: u64,
    /// Steer versions taken, steer contents refused.
    steer_versions: u64,
    steer_refused: u64,
    /// The range's suspension, and its starts.
    range: RangePause,
    range_pauses: u64,
    /// What the fills traded of the total amounts in force.
    tally: Tally,
    /// Mass cancels refused in a row: a covered order's cancel and a list
    /// resolved with an order landed end the row.
    cancel_refused_in_row: u32,
    /// The decision that first saw the list in flight landed in part, while
    /// it is.
    part_since: Option<u64>,
    /// The account's last read when the last fill was booked: while it is
    /// still the last, the balances are behind that fill.
    read_at_fill: Option<UUID4>,
}

impl Ladder {
    fn new(cfg: LadderConfig, tally: Tally) -> Self {
        Self {
            cfg,
            list: ListState::default(),
            steer: None,
            draw_error_last: None,
            waiting_last: [false; 2],
            lists: 0,
            quotes: 0,
            refused: 0,
            steer_versions: 0,
            steer_refused: 0,
            range: RangePause::default(),
            range_pauses: 0,
            tally,
            cancel_refused_in_row: 0,
            part_since: None,
            read_at_fill: None,
        }
    }

    /// What is in force: the steer file's last valid document once there is
    /// one, else `cfg`'s; a lock and no file access.
    fn in_force(&self, cfg: &Config) -> InForce {
        match self.steer.as_ref().and_then(SteerReader::latest) {
            Some(p) => {
                let (requote_steps, gap_ms) = p.settings(cfg);
                InForce {
                    numbers: p.numbers,
                    version: p.version,
                    seq: Some(p.seq),
                    requote_steps,
                    gap_ms,
                    requote_taken: p.requote_taken,
                    range: p.range,
                    stop_after: p.stop_after,
                }
            }
            None => InForce {
                numbers: self.cfg.numbers,
                version: 0,
                seq: None,
                requote_steps: cfg.requote_steps,
                gap_ms: cfg.min_action_gap_ms,
                requote_taken: None,
                range: Range::default(),
                stop_after: None,
            },
        }
    }
}

/// What one decision of the ladder mode reads, all of one version: the
/// numbers, their `version` (0: the config's), their steer `seq` (none: the
/// config's), the `requote_steps` and `min_action_gap_ms`, the `requote_taken`
/// (1/`WHOLE_ORDER` of an order), the range, and the total amounts.
#[derive(Clone, Copy, Debug)]
struct InForce {
    numbers: Numbers,
    version: u64,
    seq: Option<u64>,
    requote_steps: u32,
    gap_ms: u64,
    requote_taken: Option<u32>,
    range: Range,
    stop_after: Option<StopAfter>,
}

pub struct Quoter {
    core: StrategyCore,
    mode: Mode,
    cfg: Config,
    instrument_id: InstrumentId,
    account_id: AccountId,
    reference: Box<dyn Reference>,
    gate: Box<dyn QuoteGate>,
    /// The gate's last answer, for the `gate` event when it changes.
    gate_last: Option<Admit>,
    /// The sides last under the venue's minimum at their price, for the
    /// `under_minimum` event when they change.
    under_minimum_last: [bool; 2],
    interrupt: Arc<AtomicBool>,
    outcome: Rc<RefCell<Outcome>>,
    log: RunLog,
    phase: Phase,
    started_ns: u64,
    trading_ns: Option<u64>,
    venue: Option<VenueTop>,
    basis: Basis,
    pause: Pause,
    paused: bool,
    gap: Hold,
    gap_paused: bool,
    stale: Latch,
    last_ref_ns: u64,
    sides: [SideState; 2],
    /// Each order with a modify out, and the modify call it went in (its
    /// number in `counters.modify_transactions`).
    modify_calls: ModifyCalls,
    ledger: Option<Ledger>,
    history: Option<PnlHistory>,
    markouts: Markouts,
    rejects_in_row: u32,
    counters: Counters,
    next_equity_ns: u64,
    specs: Option<Specs>,
    last_f: Option<f64>,
    /// Dry-run's tuning summary.
    tuning: Tuning,
    /// The ladder mode, when the config has a `[ladder]` table.
    ladder: Option<Ladder>,
}

/// What `Quoter::new` takes.
pub struct QuoterArgs {
    pub dry_run: bool,
    pub cancel_resting: bool,
    pub cfg: Config,
    pub instrument_id: InstrumentId,
    pub account_id: AccountId,
    pub reference: Box<dyn Reference>,
    pub gate: Box<dyn QuoteGate>,
    pub interrupt: Arc<AtomicBool>,
    pub outcome: Rc<RefCell<Outcome>>,
    pub log: RunLog,
    /// Ladder mode: the count a run goes on from (`stop_after::saved`).
    pub count: Tally,
}

impl Quoter {
    pub fn new(core: StrategyCore, a: QuoterArgs) -> Self {
        let requote_by = a.cfg.requote_by;
        let ladder = a.cfg.ladder.clone().map(|c| Ladder::new(c, a.count));
        Self {
            core,
            mode: if a.dry_run {
                Mode::DryRun
            } else {
                Mode::Run {
                    cancel_resting: a.cancel_resting,
                }
            },
            cfg: a.cfg,
            instrument_id: a.instrument_id,
            account_id: a.account_id,
            reference: a.reference,
            gate: a.gate,
            gate_last: None,
            under_minimum_last: [false; 2],
            interrupt: a.interrupt,
            outcome: a.outcome,
            log: a.log,
            phase: Phase::Starting,
            started_ns: 0,
            trading_ns: None,
            venue: None,
            basis: Basis::default(),
            pause: Pause::default(),
            paused: false,
            gap: Hold::default(),
            gap_paused: false,
            stale: Latch::default(),
            last_ref_ns: 0,
            sides: [SideState::default(); 2],
            modify_calls: ModifyCalls::default(),
            ledger: None,
            history: None,
            markouts: Markouts::default(),
            rejects_in_row: 0,
            counters: Counters::default(),
            next_equity_ns: 0,
            specs: None,
            last_f: None,
            tuning: Tuning::new(requote_by),
            ladder,
        }
    }

    fn live(&self) -> bool {
        matches!(self.mode, Mode::Run { .. })
    }

    fn now(&self) -> u64 {
        self.clock().timestamp_ns().as_u64()
    }

    fn reference(&self) -> Option<RefQuote> {
        self.reference.latest()
    }

    fn fresh_reference(&self, now: u64) -> Option<RefQuote> {
        self.reference()
            .filter(|r| r.age_s(now) <= self.cfg.ref_stale_s)
    }

    /// F = R + B, with R fresh and B set.
    fn fair(&self, now: u64) -> Option<f64> {
        let r = self.fresh_reference(now)?;
        Some(r.mid() + self.basis.value()?)
    }

    /// F now; when defined, it is the last defined F from here on.
    fn fair_seen(&mut self, now: u64) -> Option<f64> {
        let f_now = self.fair(now);
        if f_now.is_some() {
            self.last_f = f_now;
        }
        f_now
    }

    /// Runs `f`; an error or a panic in it stops the run with that reason.
    fn guarded(&mut self, what: &str, f: impl FnOnce(&mut Self) -> anyhow::Result<()>) {
        let ran = catch_unwind(AssertUnwindSafe(|| f(self)));
        let failure = match ran {
            Ok(Ok(())) => return,
            Ok(Err(e)) => (StopReason::Error, format!("{what}: {e:#}")),
            Err(panic) => (
                StopReason::Panic,
                format!("{what}: {}", panic_text(&*panic)),
            ),
        };
        log::error!("drv-quoter: {}", failure.1);
        let stopped = catch_unwind(AssertUnwindSafe(|| {
            self.stop(failure.0.clone(), Some(failure.1.clone()))
        }));
        if !matches!(stopped, Ok(Ok(()))) {
            // The exit itself failed: hand the end to the process, whose node
            // stop sends the mass cancel from `on_stop`.
            log::error!(
                "drv-quoter: the exit failed after {}; stopping the node",
                failure.1
            );
            self.phase = failed_exit_phase(&self.phase);
            let mut out = self.outcome.borrow_mut();
            out.done = true;
            out.reason.get_or_insert(failure.0);
            out.detail.get_or_insert(failure.1);
        }
    }

    fn specs(&mut self) -> Option<Specs> {
        if self.specs.is_none() {
            let instrument = self.cache().instrument(&self.instrument_id)?;
            self.specs = Some(Specs {
                price_precision: instrument.price_precision(),
                size_precision: instrument.size_precision(),
                size_increment: nano(instrument.size_increment().as_f64()).max(1),
            });
        }
        self.specs
    }

    /// The base currency's total in the node's account, nano-SOL.
    fn account_sol(&self) -> Option<i64> {
        let base = self
            .cache()
            .instrument(&self.instrument_id)?
            .base_currency()?;
        let account = self.cache().account(&self.account_id)?;
        account.balance(Some(base)).map(|b| nano(b.total.as_f64()))
    }

    /// The account's last read: the id of its event.
    fn account_read(&self) -> Option<UUID4> {
        let account = self.cache().account(&self.account_id)?;
        Some(account.last_event()?.event_id)
    }

    fn account_usdc(&self) -> Option<f64> {
        let quote = self
            .cache()
            .instrument(&self.instrument_id)?
            .quote_currency();
        let account = self.cache().account(&self.account_id)?;
        account.balance(Some(quote)).map(|b| b.total.as_f64())
    }

    /// The quote currency's total in the node's account, 10⁻⁶ USDC (the
    /// currency's precision: the total is a whole number of them).
    fn account_usdc_raw(&self) -> Option<i64> {
        self.account_usdc().map(|usdc| qty_to_raw(usdc, CRNCY_DECS))
    }

    fn open_orders(&self) -> Vec<OrderAny> {
        self.cache()
            .orders_open(None, Some(&self.instrument_id), None, None, None)
    }

    /// The exit's wait: the orders open on the instrument, and the count
    /// of the other orders outstanding (`exit::outstanding`).
    fn exit_orders(&self) -> (Vec<String>, usize) {
        let instrument = Some(&self.instrument_id);
        let strategy = self.strategy_id();
        let cache = self.cache();
        let ours = ids(&cache.client_order_ids(None, instrument, strategy.as_ref(), None));
        let ours_closed =
            ids(&cache.client_order_ids_closed(None, instrument, strategy.as_ref(), None));
        let open = ids(&cache.client_order_ids_open(None, instrument, None, None));
        let inflight = ids(&cache.client_order_ids_inflight(None, instrument, None, None));
        let all = outstanding(&ours, &ours_closed, &open, &inflight);
        let pending = all.iter().filter(|id| !open.contains(*id)).count();
        let mut open: Vec<String> = open.into_iter().collect();
        open.sort();
        (open, pending)
    }

    fn inflight_count(&self) -> usize {
        self.cache()
            .orders_inflight(None, Some(&self.instrument_id), None, None, None)
            .len()
    }

    fn side_of(&self, id: &ClientOrderId) -> Option<usize> {
        self.sides.iter().position(|s| s.order.as_ref() == Some(id))
    }

    /// The side's live order: its live price, raw, and the node's leaves
    /// quantity of it, nano-SOL (`i64::MAX` when the cache holds no such
    /// order: any level at its price is taken as the order's alone).
    /// In ladder mode, the side's nearest resting price in `run` and what
    /// every order of the ladder at it has left (dry-run's lists rest
    /// nowhere: none).
    fn own_order(&self, side: usize) -> Option<(i64, i64)> {
        if let Some(l) = &self.ladder {
            let of = if side == BID {
                ladder::BID
            } else {
                ladder::ASK
            };
            let cache = self.cache();
            let left = |id: &ClientOrderId| {
                let order = cache.order(id);
                order.map_or(i64::MAX, |o| nano(o.leaves_qty().as_f64()))
            };
            return l.list.nearest(of, left).filter(|_| self.live());
        }
        let price = self.sides[side].live_price()?;
        let left = self.sides[side]
            .order
            .and_then(|id| self.cache().order(&id))
            .map_or(i64::MAX, |o| nano(o.leaves_qty().as_f64()));
        Some((price, left))
    }

    fn event(&mut self, line: Value) {
        self.log.event(&line);
    }

    // ── the decision ────────────────────────────────────────────────────

    fn decide(&mut self) -> anyhow::Result<()> {
        let now = self.now();
        self.steer_notes(now);
        // Exiting: the exit's step, which nothing may hold. A reference that
        // cannot be read leaves F undefined at this decision.
        if let Phase::Exiting {
            deadline_ns,
            covered,
            sent_ns,
        } = self.phase.clone()
        {
            let f_now = caught(|| self.fair_seen(now)).unwrap_or_else(|panic| {
                log::error!("drv-quoter: the reference could not be read while exiting: {panic}");
                None
            });
            self.exiting(now, deadline_ns, &covered, sent_ns)?;
            if matches!(self.phase, Phase::Exiting { .. }) {
                self.bookkeeping(now, f_now);
            }
            return Ok(());
        }
        let f_now = self.fair_seen(now);
        if let (false, Some(r)) = (self.live(), self.reference()) {
            self.tuning.reference(r.recv_ns);
        }
        self.bookkeeping(now, f_now);
        if self.interrupt.load(Relaxed) && !matches!(self.phase, Phase::ExitFailed | Phase::Done) {
            return self.stop(StopReason::Interrupted, None);
        }
        match self.phase.clone() {
            Phase::Done | Phase::ExitFailed | Phase::Exiting { .. } => Ok(()),
            Phase::Starting => self.starting(now),
            Phase::Clearing {
                deadline_ns,
                covered,
                sent_ns,
            } => self.clearing(now, deadline_ns, &covered, sent_ns),
            Phase::Warming | Phase::Trading => self.quoting(now),
        }
    }

    /// In ladder mode, the steer file's notes since the last decision: a
    /// `steer` event per version taken, a `steer_refused` per content
    /// refused.
    fn steer_notes(&mut self, now: u64) {
        let Some(l) = self.ladder.as_mut() else {
            return;
        };
        let notes = l.steer.as_ref().map(SteerReader::drain).unwrap_or_default();
        let lines: Vec<Value> = notes
            .into_iter()
            .map(|note| match note {
                Note::Accepted(p) => {
                    l.steer_versions += 1;
                    steer_line(now, &p, &self.cfg)
                }
                Note::Refused(reason) => {
                    l.steer_refused += 1;
                    refused_line(now, &reason)
                }
            })
            .collect();
        for line in lines {
            self.event(line);
        }
    }

    /// The markouts that came due and the equity line when due.
    fn bookkeeping(&mut self, now: u64, f_now: Option<f64>) {
        let mid = self.venue.map(|v| v.mid());
        for fill in self.markouts.due(now, f_now, mid) {
            self.write_fill(&fill);
        }
        if now >= self.next_equity_ns {
            self.write_equity(now);
            self.next_equity_ns = now + EQUITY_EVERY_NS;
        }
    }

    fn starting(&mut self, now: u64) -> anyhow::Result<()> {
        let waited_s = now.saturating_sub(self.started_ns) as f64 / 1e9;
        let ready = Ready {
            instrument: self.specs().is_some(),
            balances: self
                .live()
                .then(|| self.account_sol().is_some() && self.account_usdc().is_some()),
            venue_quote: self
                .venue
                .is_some_and(|v| v.age_s(now) <= self.cfg.venue_stale_s),
            reference: self.fresh_reference(now).is_some(),
        };
        match start_step(waited_s, self.cfg.start_wait_s, ready) {
            StartStep::Wait => return Ok(()),
            StartStep::NotReady(missing) => {
                return self.stop(
                    StopReason::NotReady,
                    Some(format!(
                        "missing after start_wait_s {} s: {}",
                        self.cfg.start_wait_s,
                        missing.join(", ")
                    )),
                );
            }
            StartStep::Ready => {}
        }
        let Mode::Run { cancel_resting } = self.mode else {
            self.phase = Phase::Warming;
            return Ok(());
        };
        let open = self.open_orders();
        let inflight = self.inflight_count();
        if open.is_empty() && inflight == 0 {
            self.phase = Phase::Warming;
            return Ok(());
        }
        let ids: Vec<String> = open
            .iter()
            .map(|o| o.client_order_id().to_string())
            .collect();
        if !cancel_resting {
            self.finish(
                StopReason::OpenOrdersAtStart,
                Some(format!(
                    "the node holds {} open and {inflight} in-flight order(s) on {}: {ids:?}; \
                     nothing sent (--cancel-resting cancels them first)",
                    open.len(),
                    self.instrument_id
                )),
            );
            return Ok(());
        }
        let covered = self.mass_cancel(now, "cancel-resting at start")?;
        self.phase = Phase::Clearing {
            deadline_ns: now + secs_ns(self.cfg.exit_wait_s),
            covered,
            sent_ns: now,
        };
        Ok(())
    }

    fn clearing(
        &mut self,
        now: u64,
        deadline_ns: u64,
        covered: &HashSet<String>,
        sent_ns: u64,
    ) -> anyhow::Result<()> {
        let open: Vec<String> = self
            .open_orders()
            .iter()
            .map(|o| o.client_order_id().to_string())
            .collect();
        match exit_step(
            now,
            deadline_ns,
            &open,
            self.inflight_count(),
            covered,
            sent_ns,
        ) {
            ExitStep::Done => {
                self.event(json!({"ts": now, "kind": "cleared"}));
                self.phase = Phase::Warming;
                Ok(())
            }
            ExitStep::Wait => Ok(()),
            ExitStep::Resend => {
                let covered = self.mass_cancel(now, "cancel-resting: an order is still open")?;
                self.phase = Phase::Clearing {
                    deadline_ns,
                    covered,
                    sent_ns: now,
                };
                Ok(())
            }
            ExitStep::TimedOut => {
                self.finish(
                    StopReason::OpenOrdersAtStart,
                    Some(format!(
                        "orders still open or in flight {}s after the start's mass cancel: {open:?}",
                        self.cfg.exit_wait_s
                    )),
                );
                Ok(())
            }
        }
    }

    fn quoting(&mut self, now: u64) -> anyhow::Result<()> {
        let elapsed_s = now.saturating_sub(self.started_ns) as f64 / 1e9;
        if self.phase == Phase::Warming && elapsed_s >= self.cfg.duration_s {
            return self.stop(StopReason::Duration, None);
        }
        let r = self.reference();
        let r_fresh = r.filter(|r| r.age_s(now) <= self.cfg.ref_stale_s);

        // The pause: expire, then add R's newest sample.
        let mut paused_now = self.pause.active(now, self.cfg.pause_calm_s);
        let mut pause_began = false;
        if let Some(r) = r_fresh.filter(|r| r.recv_ns != self.last_ref_ns) {
            self.last_ref_ns = r.recv_ns;
            pause_began = self.pause.sample(
                r.at_ns(),
                r.mid(),
                self.cfg.pause_window_s,
                self.cfg.pause_move_bps,
            );
            paused_now = self.pause.active(now, self.cfg.pause_calm_s);
            // Logged and counted where it begins: no return below skips it.
            if pause_began {
                self.counters.pauses += 1;
                self.event(json!({"ts": now, "kind": "pause", "r": r.mid()}));
            }
        }
        if self.paused && !paused_now {
            self.event(json!({"ts": now, "kind": "resume"}));
        }
        self.paused = paused_now;

        // The basis.
        if let (Some(r), Some(v)) = (r, self.venue) {
            let observed = Observed {
                r_mid: r.mid(),
                r_age_s: r.age_s(now),
                venue_bid: v.bid,
                venue_ask: v.ask,
                venue_bid_size: v.bid_size,
                venue_ask_size: v.ask_size,
                venue_age_s: v.age_s(now),
                own_bid: self.own_order(BID),
                own_ask: self.own_order(ASK),
            };
            if let Some(x) =
                basis_observation(&observed, self.cfg.ref_stale_s, self.cfg.venue_stale_s)
            {
                self.basis.update(now, x, self.cfg.basis_half_life_s);
                if let (false, Some(b)) = (self.live(), self.basis.value()) {
                    self.tuning.basis(b);
                }
            }
        }

        if self.phase == Phase::Warming {
            if !self.basis.warmed(now, self.cfg.warmup_s) {
                return Ok(());
            }
            let b = self.basis.value().unwrap_or(f64::NAN);
            let r_mid = r.map_or(f64::NAN, |r| r.mid());
            if !basis_sane(b, r_mid, self.cfg.max_basis_bps) {
                return self.stop(
                    StopReason::BadReference,
                    Some(format!(
                        "|B| / R = {:.1} bps above max_basis_bps {} at the end of warm-up \
                         (B {b:.6}, R {r_mid:.6})",
                        basis_bps(b, r_mid),
                        self.cfg.max_basis_bps
                    )),
                );
            }
            let inv0 = if self.live() {
                let Some(sol) = self.account_sol() else {
                    return self.stop(
                        StopReason::NotReady,
                        Some(format!(
                            "no base currency balance in account {} at the end of warm-up",
                            self.account_id
                        )),
                    );
                };
                sol
            } else {
                self.cfg.target
            };
            self.ledger = Some(Ledger::new(inv0, self.cfg.lamports_per_tx()));
            self.history = Some(PnlHistory::new(now));
            self.trading_ns = Some(now);
            self.phase = Phase::Trading;
            self.event(json!({
                "ts": now, "kind": "trading", "inventory0_sol": sol(inv0),
                "basis": self.basis.value(),
            }));
        }

        // The fair-value gap: F against a fresh venue mid holds a pause.
        let fresh_venue = self
            .venue
            .filter(|v| v.age_s(now) <= self.cfg.venue_stale_s);
        let mut gap_began = false;
        if let (Some(f), Some(v)) = (self.fair(now), fresh_venue) {
            let gap_bps = fair_gap_bps(f, v.mid());
            gap_began = self.gap.observe(now, gap_bps > self.cfg.max_fair_gap_bps);
            if gap_began {
                self.counters.fair_gap_pauses += 1;
                self.event(json!({
                    "ts": now, "kind": "fair_gap_pause",
                    "f": f, "venue_mid": v.mid(), "gap_bps": gap_bps,
                }));
            }
        }
        let gap_now = self.gap.active(now, self.cfg.pause_calm_s);
        if self.gap_paused && !gap_now {
            self.event(json!({"ts": now, "kind": "fair_gap_resume"}));
        }
        self.gap_paused = gap_now;

        // The stops.
        let pnl = self.pnl().unwrap_or(0.0);
        let pnl_hour = match self.history.as_mut() {
            Some(h) => {
                h.push(now, pnl);
                h.hour_change(now, pnl)
            }
            None => 0.0,
        };
        // The side that has waited longest for an answer: (side, s, what).
        let waiting = [BID, ASK]
            .into_iter()
            .filter_map(|side| {
                let (since, what) = self.sides[side].waiting()?;
                Some((side, now.saturating_sub(since) as f64 / 1e9, what))
            })
            .max_by(|a, b| a.1.total_cmp(&b.1));
        // Ladder mode: the list in flight (s, orders, answered).
        let list_waiting =
            self.ladder
                .as_ref()
                .and_then(|l| l.list.waiting())
                .map(|(since, orders, answered)| {
                    let waited_s = now.saturating_sub(since) as f64 / 1e9;
                    (waited_s, orders, answered)
                });
        let mut state = State {
            interrupted: self.interrupt.load(Relaxed),
            pnl,
            pnl_hour,
            rejects_in_row: self.rejects_in_row,
            cancel_refused_in_row: most_refused_in_row(&self.sides)
                .max(self.ladder.as_ref().map_or(0, |l| l.cancel_refused_in_row)),
            waiting_s: waiting.map_or(0.0, |w| w.1),
            elapsed_s,
        };
        if let Some((waited_s, ..)) = list_waiting {
            state.waiting_s = waited_s;
        }
        let limits = Limits {
            loss_total_usd: self.cfg.loss_total_usd,
            loss_hour_usd: self.cfg.loss_hour_usd,
            max_rejects_in_row: self.cfg.max_rejects_in_row,
            max_cancel_refused_in_row: self.cfg.max_cancel_refused_in_row,
            answer_wait_s: self.cfg.answer_wait_s,
            duration_s: self.cfg.duration_s,
        };
        // Ladder mode: a list landed in part for `PART_LANDED_WAIT_MS` stops
        // the run, before the other stops are read.
        let part = self
            .ladder
            .as_mut()
            .and_then(|l| part_landed_stop(&mut l.part_since, l.list.part_landed(), now));
        if let Some((held_ns, orders, answered)) = part {
            let detail = part_landed_detail(held_ns as f64 / 1e9, orders, answered);
            return self.stop(StopReason::NoAnswer, Some(detail));
        }
        if let Some(reason) = stop_reason(&state, &limits) {
            if let (StopReason::NoAnswer, Some((waited_s, orders, answered))) =
                (&reason, list_waiting)
            {
                let wait = self.cfg.answer_wait_s;
                let detail = list_wait_detail(waited_s, orders, answered, wait);
                return self.stop(reason, Some(detail));
            }
            let detail = match (&reason, waiting) {
                (StopReason::NoAnswer, Some((side, waited_s, what))) => format!(
                    "the {} order {} waited {waited_s:.1} s for the answer to its {what} \
                     (answer_wait_s {})",
                    side_word(side),
                    self.sides[side]
                        .order
                        .map_or_else(String::new, |id| id.to_string()),
                    self.cfg.answer_wait_s
                ),
                _ => format!("pnl {pnl:.4}, trailing hour {pnl_hour:.4}"),
            };
            return self.stop(reason, Some(detail));
        }
        // Ladder mode: a lost write of the count of the total amounts.
        if self.log.replace_lost() {
            let detail = "the count of the total amounts could not be written to its file";
            return self.stop(StopReason::CountUnsaved, Some(detail.to_owned()));
        }

        // R or the venue quote stale.
        let ref_age = r.map(|r| r.age_s(now));
        let venue_age = self.venue.map(|v| v.age_s(now));
        let stale = pause::stale(
            ref_age,
            venue_age,
            self.cfg.ref_stale_s,
            self.cfg.venue_stale_s,
        );
        let stale_edge = self.stale.set(stale);
        match stale_edge {
            Edge::Rose => {
                self.counters.stale_suspensions += 1;
                self.event(json!({
                    "ts": now, "kind": "stale", "ref_age_s": ref_age, "venue_age_s": venue_age,
                }));
            }
            Edge::Fell => self.event(json!({"ts": now, "kind": "fresh"})),
            Edge::Steady => {}
        }

        // Ladder mode: the total amounts and the range, under what this
        // decision reads.
        let in_force = self.ladder.as_ref().map(|l| l.in_force(&self.cfg));
        if let Some(i) = in_force {
            self.on_tally(now, |t| t.take(i.stop_after));
        }
        let range_edge = in_force.map_or(Edge::Steady, |i| self.range_edge(now, &i));

        // The suspensions that began on this decision: one mass cancel;
        // then nothing until none holds.
        let began = Kinds {
            stale: stale_edge == Edge::Rose,
            pause: pause_began,
            gap: gap_began,
            range: range_edge == Edge::Rose,
        };
        let holds = Kinds {
            stale: self.stale.is_on(),
            pause: paused_now,
            gap: gap_now,
            range: self.ladder.as_ref().is_some_and(|l| l.range.is_held()),
        };
        match suspension(began, holds) {
            Suspension::MassCancel(why) => {
                if self.live() {
                    self.mass_cancel(now, why)?;
                } else {
                    self.tuning.mass_cancel(now);
                    // Dry-run's ladder: the mass cancel answered at once.
                    if let Some(l) = self.ladder.as_mut() {
                        l.list.assume_canceled(now);
                    }
                }
                Ok(())
            }
            Suspension::Hold(why) if self.ladder.is_some() => self.ladder_strays(now, why),
            Suspension::Hold(why) => self.cancel_strays(now, why),
            Suspension::Quote => match in_force {
                Some(i) => self.quote_ladder(now, &i),
                None => self.quote(now),
            },
        }
    }

    /// Ladder mode: F against the range in force; its edge, a start counted
    /// and either logged. `Steady` while no F is defined.
    fn range_edge(&mut self, now: u64, i: &InForce) -> Edge {
        let (Some(f), Some(l)) = (self.fair(now), self.ladder.as_mut()) else {
            return Edge::Steady;
        };
        let centre = to_raw(f);
        let lines = Lines::new(&i.numbers, i.requote_steps);
        let edge = l
            .range
            .judge(centre, step_at(centre), i.range, lines, i.version);
        let kind = match edge {
            Edge::Rose => {
                l.range_pauses += 1;
                "range_pause"
            }
            Edge::Fell => "range_resume",
            Edge::Steady => return edge,
        };
        self.event(json!({
            "ts": now, "kind": kind, "centre": from_raw(centre), "range": range_usd(&i.range),
            "pause_steps": lines.map(|l| l.pause), "resume_steps": lines.map(|l| l.resume),
        }));
        edge
    }

    /// Ladder mode: `f` on the count of the total amounts, and its line when
    /// it changed the count.
    fn on_tally<T>(&mut self, now: u64, f: impl FnOnce(&mut Tally) -> T) -> Option<T> {
        let l = self.ladder.as_mut()?;
        let before = l.tally;
        let out = f(&mut l.tally);
        if l.tally != before {
            self.write_tally(now);
        }
        Some(out)
    }

    /// Ladder mode: the count's line, once there is a count: an event and,
    /// in `run`, the count's file.
    fn write_tally(&mut self, now: u64) {
        let live = self.live();
        let Some(l) = self.ladder.as_ref() else {
            return;
        };
        let file = l.cfg.steer_file.as_deref().filter(|_| live).map(count_file);
        if let Some(line) = l.tally.line(now) {
            if let Some(path) = file {
                self.log.replace(&path, &line);
            }
            self.event(line);
        }
    }

    /// The ladder mode's decision under `i`: the ladder drawn around F, the
    /// gate, then the list state's action (README, "Ladder mode").
    fn quote_ladder(&mut self, now: u64, i: &InForce) -> anyhow::Result<()> {
        let (Some(venue), Some(r), Some(b)) =
            (self.venue, self.fresh_reference(now), self.basis.value())
        else {
            return Ok(());
        };
        let InForce {
            numbers,
            version,
            seq,
            requote_steps,
            gap_ms,
            requote_taken,
            ..
        } = *i;
        let f = r.mid() + b;
        let inventory = self.inventory();
        // In `run` only: dry-run has no account (no balance cap).
        let balances = self.live().then(|| Balances {
            sol: self.account_sol().unwrap_or(0),
            usdc: self.account_usdc_raw().unwrap_or(0),
            behind: self.account_read().is_some()
                && self.account_read() == self.ladder.as_ref().and_then(|l| l.read_at_fill),
        });
        let centre = to_raw(f);
        let counts = [numbers.bid.count, numbers.ask.count];
        let funds = |k: usize, left: i64| ladder_mode::funds_one(centre, &numbers, k, left);
        let left = self
            .on_tally(now, |t| t.judge(counts, funds))
            .unwrap_or_default();
        let band = Band {
            target: self.cfg.target,
            half_width: self.cfg.band,
        };
        let mut d = ladder_mode::draw_ladder(&Inputs {
            centre,
            venue_bid: venue.bid,
            venue_ask: venue.ask,
            venue_bid_size: venue.bid_size,
            venue_ask_size: venue.ask_size,
            own_bid: self.own_order(BID),
            own_ask: self.own_order(ASK),
            inventory,
            band,
            balances,
            left,
            numbers,
        });
        let changed = |l: &&mut Ladder| l.draw_error_last != d.error;
        if let Some(l) = self.ladder.as_mut().filter(changed) {
            l.draw_error_last = d.error;
            let reason = d.error.map(|e| format!("{e:?}"));
            self.event(json!({"ts": now, "kind": "no_ladder", "reason": reason}));
        }
        // The gate sees the nearest quote of each side.
        let [bid, ask] = ladder_mode::nearest(&d);
        let shown = |q: Quote| (from_raw(q.price), sol(q.size));
        let proposal = Proposal {
            now_ns: now,
            fair: f,
            reference: r,
            venue_bid: from_raw(venue.bid),
            venue_ask: from_raw(venue.ask),
            inventory_sol: sol(inventory),
            bid: bid.map(shown),
            ask: ask.map(shown),
        };
        let admit = self.gate.admit(&proposal);
        if self.gate_last != Some(admit) {
            self.gate_last = Some(admit);
            self.event(json!({"ts": now, "kind": "gate", "bid": admit.bid, "ask": admit.ask}));
        }
        ladder_mode::withhold(&mut d, admit);
        let out = ladder_mode::out_of_reach_whole(&d);
        if let Some(l) = self.ladder.as_mut() {
            let waiting = [ladder::BID, ladder::ASK]
                .map(|side| out[usize::from(side)] && !l.list.rests_on(side));
            if l.waiting_last != waiting {
                l.waiting_last = waiting;
                let [bid, ask] = waiting;
                self.event(json!({"ts": now, "kind": "waiting", "bid": bid, "ask": ask}));
            }
        }
        let config_ns = self.cfg.min_action_gap_ms * 1_000_000;
        // An order of dry-run's ladder is not in the cache: nothing left.
        let leaves = |id: &ClientOrderId| {
            let cache = self.cache();
            cache.order(id).map_or(0, |o| nano(o.leaves_qty().as_f64()))
        };
        let Some(act) = self.ladder.as_ref().map(|l| {
            let rests = l.list.rests(leaves);
            let over = [BID, ASK]
                .into_iter()
                .any(|k| left[k].is_some_and(|may| rests[k] > may))
                || ladder_mode::past_band(l.list.sizes(leaves), inventory, band);
            let hold = l
                .list
                .hold(&d, version, admit, over, config_ns, gap_ms * 1_000_000);
            l.list.act(now, &d, version, admit, requote_steps, hold)
        }) else {
            return Ok(());
        };
        let live = self.live();
        match act {
            Act::None => Ok(()),
            Act::MassCancel if live => self.mass_cancel(now, "ladder: nothing to quote").map(drop),
            Act::MassCancel => {
                self.tuning.mass_cancel(now);
                if let Some(l) = self.ladder.as_mut() {
                    l.list.assume_canceled(now);
                }
                Ok(())
            }
            Act::Send(trigger) => {
                let orders = self
                    .ladder
                    .as_ref()
                    .map_or_else(Vec::new, |l| l.list.orders(leaves));
                let partial = requote_taken.filter(|_| live).and_then(|_| {
                    let open = self.open_orders();
                    let open = open.iter().map(Order::client_order_id).collect();
                    let list = &self.ladder.as_ref()?.list;
                    let venue = ladder_mode::ladder_venue(d.centre);
                    let partial = keep::partial(&d.quotes, &orders, &venue);
                    partial.filter(|_| list.may_keep(&open))
                });
                let after = partial.as_ref().map_or(&d.quotes, |p| &p.after);
                let counts = match &partial {
                    Some(p) => p.counts,
                    None => keep::whole(&d.quotes, &orders),
                };
                let sent = Sent {
                    mark: requote_taken.map(|t| ladder_mode::marks(after, t)),
                    ..Sent::of(&d, version, admit)
                };
                let since = self
                    .ladder
                    .as_ref()
                    .and_then(|l| l.list.since_last(&d.stands));
                self.event(ladder_mode::ladder_line(
                    now, &d, &numbers, trigger, seq, since, sent.mark, counts,
                ));
                if live {
                    return self.send_list(now, &d.quotes, partial.as_ref(), sent);
                }
                if let Some(l) = self.ladder.as_mut() {
                    l.list.assume_rested(now, &d.quotes, sent);
                }
                Ok(())
            }
        }
    }

    /// The quotes `partial` places, or, of a list that keeps no order, the
    /// drawing's `quotes`: each a LIMIT GTC post-only order, in one
    /// `submit_order_list` with `deriverse_mass_replace`, one transaction.
    /// Nothing is sent when `partial` places none: the ladder stands.
    fn send_list(
        &mut self,
        now: u64,
        quotes: &[Quote],
        partial: Option<&keep::Partial>,
        sent: Sent,
    ) -> anyhow::Result<()> {
        let quotes = partial.map_or(quotes, |p| &p.place);
        if quotes.is_empty() {
            if let Some(l) = self.ladder.as_mut() {
                l.list.stands(sent);
            }
            return Ok(());
        }
        let specs = self
            .specs()
            .ok_or_else(|| anyhow::anyhow!("no instrument specs"))?;
        let mut orders = Vec::with_capacity(quotes.len());
        let mut members = Vec::with_capacity(quotes.len());
        for q in quotes {
            let price = Price::from_mantissa_exponent_checked(
                q.price,
                PRICE_EXPONENT,
                specs.price_precision,
            )
            .map_err(|e| anyhow::anyhow!("price {}: {e}", q.price))?;
            let quantity = Quantity::from_mantissa_exponent_checked(
                u64::try_from(q.size)?,
                PRICE_EXPONENT,
                specs.size_precision,
            )
            .map_err(|e| anyhow::anyhow!("quantity {}: {e}", q.size))?;
            let order_side = if q.side == ladder::BID {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let order = self.order().limit(
                self.instrument_id,
                order_side,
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
                None,
            );
            members.push((order.client_order_id(), *q));
            orders.push(order);
        }
        let take_off = partial.map(|p| p.take_off.as_slice());
        let mut params = json!({"deriverse_mass_replace": true});
        if let Some(ids) = take_off {
            let ids: Vec<&str> = ids.iter().map(ClientOrderId::as_str).collect();
            params["deriverse_take_off"] = json!(ids);
        }
        let params = serde_json::from_value::<Params>(params)?;
        // Set before the call, as in `submit`: a denial the call dispatches
        // at once finds the list.
        if let Some(l) = self.ladder.as_mut() {
            l.list.sent(now, &members, sent, take_off);
            l.lists += 1;
            l.quotes += members.len() as u64;
        }
        if let Some(l) = self.ledger.as_mut() {
            l.txs(1);
        }
        if let Err(e) = self.submit_order_list(orders, None, None, Some(params)) {
            if let Some(l) = self.ladder.as_mut() {
                l.list.unsent();
                l.lists = l.lists.saturating_sub(1);
                l.quotes = l.quotes.saturating_sub(members.len() as u64);
            }
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
            return Err(e);
        }
        Ok(())
    }

    /// A list resolved: one landed resets the refusals in a row; one refused
    /// whole is one refusal, and when denied whole (nothing was sent) its
    /// transaction, and its count as a list sent with its quotes, are taken
    /// back.
    fn list_resolved(&mut self, r: Resolved) {
        if r.landed_any() {
            self.rejects_in_row = 0;
            if let Some(l) = self.ladder.as_mut() {
                l.cancel_refused_in_row = 0;
            }
        } else if r.refusal() {
            self.rejects_in_row += 1;
            if let Some(l) = self.ladder.as_mut() {
                l.refused += 1;
            }
            if r.all_denied() {
                if let Some(l) = self.ledger.as_mut() {
                    l.untx();
                }
                if let Some(l) = self.ladder.as_mut() {
                    l.lists = l.lists.saturating_sub(1);
                    l.quotes = l.quotes.saturating_sub(r.orders as u64);
                }
            }
        }
    }

    /// In ladder mode, an event of `id`, an order of the list in flight or
    /// of the resting ladder: `f` on the list state, and the list's
    /// resolution when it resolves. `false` when `id` is no such order (the
    /// one-order handling then runs).
    fn on_list(
        &mut self,
        id: &ClientOrderId,
        f: impl FnOnce(&mut ListState) -> Option<Resolved>,
    ) -> bool {
        let Some(l) = self.ladder.as_mut().filter(|l| l.list.owns(id)) else {
            return false;
        };
        if let Some(r) = f(&mut l.list) {
            self.list_resolved(r);
        }
        true
    }

    /// The two quotes, and each side's action toward them.
    fn quote(&mut self, now: u64) -> anyhow::Result<()> {
        let (Some(venue), Some(r), Some(b)) =
            (self.venue, self.fresh_reference(now), self.basis.value())
        else {
            return Ok(());
        };
        let f = r.mid() + b;
        let inventory = self.inventory();
        let wanted = desired_orders(&QuoteInput {
            f,
            inventory,
            band: Band {
                target: self.cfg.target,
                half_width: self.cfg.band,
            },
            qty: self.cfg.quantity,
            size_increment: self.specs().map_or(1, |s| s.size_increment),
            half_spread_bps: self.cfg.half_spread_bps,
            skew_k_bps: self.cfg.skew_bps,
            venue_bid: venue.bid,
            venue_ask: venue.ask,
            own_bid: self.sides[BID].live_price(),
            own_ask: self.sides[ASK].live_price(),
        });
        let skew = wanted.skew_bps;
        if self.under_minimum_last != wanted.under_minimum {
            self.under_minimum_last = wanted.under_minimum;
            let [bid, ask] = wanted.under_minimum;
            self.event(json!({"ts": now, "kind": "under_minimum", "bid": bid, "ask": ask}));
        }
        // The gate sees what this decision would quote and may withhold a
        // side; a withheld side has no desired order.
        let proposal = Proposal {
            now_ns: now,
            fair: f,
            reference: r,
            venue_bid: from_raw(venue.bid),
            venue_ask: from_raw(venue.ask),
            inventory_sol: sol(inventory),
            bid: wanted.bid.map(|(p, n)| (from_raw(p), sol(n))),
            ask: wanted.ask.map(|(p, n)| (from_raw(p), sol(n))),
        };
        let admit = self.gate.admit(&proposal);
        if self.gate_last != Some(admit) {
            self.gate_last = Some(admit);
            self.event(json!({"ts": now, "kind": "gate", "bid": admit.bid, "ask": admit.ask}));
        }
        let desired = admitted([wanted.bid, wanted.ask], admit);
        let gap_ns = self.cfg.min_action_gap_ms * 1_000_000;
        if !self.live() {
            self.tuning.decision(
                now,
                desired.map(|d| d.map(|(p, _)| p)),
                (venue.bid, venue.ask),
                self.cfg.requote_steps,
                gap_ns,
            );
            self.event(json!({
                "ts": now, "kind": "quote", "f": f, "r": r.mid(), "ref_age_s": r.age_s(now),
                "basis": b, "skew_bps": skew, "inventory_sol": sol(inventory),
                "bid": desired[BID].map(|(p, _)| from_raw(p)),
                "bid_qty": desired[BID].map(|(_, n)| sol(n)),
                "ask": desired[ASK].map(|(p, _)| from_raw(p)),
                "ask_qty": desired[ASK].map(|(_, n)| sol(n)),
                "venue_bid": from_raw(venue.bid), "venue_ask": from_raw(venue.ask),
            }));
            return Ok(());
        }
        let filled = [BID, ASK].map(|side| {
            self.sides[side]
                .order
                .and_then(|id| self.cache().order(&id))
                .map_or(0, |o| filled_nano(&o))
        });
        let plan = plan(
            now,
            [self.sides[BID].view(), self.sides[ASK].view()],
            desired,
            filled,
            self.cfg.requote_steps,
            gap_ns,
            self.cfg.requote_by,
        );
        for side in [BID, ASK] {
            let price = desired[side].map(|(p, _)| p);
            match plan.actions[side] {
                Action::Hold => {
                    if price.is_none() {
                        self.sides[side].replace = false;
                    }
                }
                // Sent after the loop: the decision's modifies go in one call.
                Action::Modify => {}
                Action::Submit => {
                    if let Some((price, qty)) = desired[side] {
                        let why = if self.sides[side].replace {
                            "replace"
                        } else {
                            "quote"
                        };
                        self.submit(now, side, price, qty, why, f)?;
                    }
                }
                Action::Cancel => {
                    let why = if price.is_some() {
                        "requote"
                    } else {
                        "no order desired on this side"
                    };
                    self.cancel(now, side, why, price.is_some(), price)?;
                }
            }
        }
        if !plan.replaces.is_empty() {
            self.modify(now, &plan.replaces, &filled, f)?;
        }
        Ok(())
    }

    fn inventory(&self) -> i64 {
        match (&self.ledger, self.mode) {
            (Some(l), Mode::Run { .. }) => l.inventory(),
            _ => self.cfg.target,
        }
    }

    fn pnl(&self) -> Option<f64> {
        let f = self.last_f?;
        Some(self.ledger.as_ref()?.pnl(f))
    }

    fn submit(
        &mut self,
        now: u64,
        side: usize,
        price_raw: i64,
        qty: i64,
        why: &str,
        f: f64,
    ) -> anyhow::Result<()> {
        let specs = self
            .specs()
            .ok_or_else(|| anyhow::anyhow!("no instrument specs"))?;
        let price =
            Price::from_mantissa_exponent_checked(price_raw, PRICE_EXPONENT, specs.price_precision)
                .map_err(|e| anyhow::anyhow!("price {price_raw}: {e}"))?;
        let quantity = Quantity::from_mantissa_exponent_checked(
            u64::try_from(qty)?,
            PRICE_EXPONENT,
            specs.size_precision,
        )
        .map_err(|e| anyhow::anyhow!("quantity {qty}: {e}"))?;
        let order_side = if side == BID {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let order = self.order().limit(
            self.instrument_id,
            order_side,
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
            None,
        );
        let id = order.client_order_id();
        // The side's state is set before the submit: an event the submit
        // dispatches at once (a local denial) finds the order.
        self.sides[side].submitted(id, price_raw, now);
        self.counters.submits += 1;
        if let Some(l) = self.ledger.as_mut() {
            l.txs(1);
        }
        self.event(json!({
            "ts": now, "kind": "submit", "why": why, "client_order_id": id.to_string(),
            "side": side_word(side), "price": from_raw(price_raw), "quantity": sol(qty), "f": f,
        }));
        if let Err(e) = self.submit_order(order, None, None, None) {
            if self.sides[side].order == Some(id) {
                self.sides[side].ended();
            }
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
            return Err(e);
        }
        Ok(())
    }

    fn cancel(
        &mut self,
        now: u64,
        side: usize,
        why: &str,
        replace: bool,
        desired: Option<i64>,
    ) -> anyhow::Result<()> {
        let s = self.sides[side];
        let (Some(id), Some(price)) = (s.order, s.live_price()) else {
            return Ok(());
        };
        // Set before the call, as in `submit`.
        if !self.sides[side].cancel_sent(now, replace) {
            return Ok(());
        }
        self.counters.cancels += 1;
        if replace {
            self.counters.requotes += 1;
        }
        if let Some(l) = self.ledger.as_mut() {
            l.txs(1);
        }
        self.event(json!({
            "ts": now, "kind": "cancel", "why": why, "client_order_id": id.to_string(),
            "side": side_word(side), "price": from_raw(price), "desired": desired.map(from_raw),
        }));
        if let Err(e) = self.cancel_order(id, None, None) {
            if self.sides[side].order == Some(id) {
                self.sides[side].cancel_refused(true, Some(price));
            }
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
            return Err(e);
        }
        Ok(())
    }

    /// One modify call for `replaces` (one side: `modify_order`; both:
    /// `modify_orders`, one transaction): each order to its desired price and
    /// whole quantity. `filled`: each side's filled quantity the whole one
    /// was taken from.
    fn modify(
        &mut self,
        now: u64,
        replaces: &[Replace],
        filled: &[i64; 2],
        f: f64,
    ) -> anyhow::Result<()> {
        let specs = self
            .specs()
            .ok_or_else(|| anyhow::anyhow!("no instrument specs"))?;
        let mut members = Vec::new();
        for r in replaces {
            let s = self.sides[r.side];
            let (Some(id), Some(old)) = (s.order, s.live_price()) else {
                continue;
            };
            let price = Price::from_mantissa_exponent_checked(
                r.price,
                PRICE_EXPONENT,
                specs.price_precision,
            )
            .map_err(|e| anyhow::anyhow!("price {}: {e}", r.price))?;
            let quantity = Quantity::from_mantissa_exponent_checked(
                u64::try_from(r.quantity)?,
                PRICE_EXPONENT,
                specs.size_precision,
            )
            .map_err(|e| anyhow::anyhow!("quantity {}: {e}", r.quantity))?;
            members.push((*r, id, old, quantity, price));
        }
        // Set before the call, as in `submit`.
        members.retain(|(r, ..)| self.sides[r.side].modify_sent(now));
        if members.is_empty() {
            return Ok(());
        }
        self.counters.modify_transactions += 1;
        let call = self.counters.modify_transactions;
        let together = members.len() > 1;
        let ids: Vec<ClientOrderId> = members.iter().map(|(_, id, ..)| *id).collect();
        self.modify_calls.sent(&ids, call);
        for (r, id, old, ..) in &members {
            self.counters.modifies += 1;
            self.counters.requotes += 1;
            self.event(json!({
                "ts": now, "kind": "modify", "why": "requote", "client_order_id": id.to_string(),
                "side": side_word(r.side), "price": from_raw(*old), "desired": from_raw(r.price),
                "quantity": sol(r.quantity), "filled": sol(filled[r.side]),
                "together": together, "f": f,
            }));
        }
        if let Some(l) = self.ledger.as_mut() {
            l.txs(1);
        }
        let sent = match members.as_slice() {
            [(_, id, _, quantity, price)] => {
                self.modify_order(*id, Some(*quantity), Some(*price), None, None, None)
            }
            _ => self.modify_orders(
                members
                    .iter()
                    .map(|(_, id, _, quantity, price)| (*id, Some(*quantity), Some(*price), None))
                    .collect(),
                None,
                None,
            ),
        };
        if let Err(e) = sent {
            self.modify_calls.unsent(&ids);
            for (r, id, old, ..) in &members {
                if self.sides[r.side].order == Some(*id) {
                    self.sides[r.side].modify_refused(now, Some(*old));
                }
            }
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
            return Err(e);
        }
        Ok(())
    }

    /// While paused or stale: a cancel of each order that rests and no mass
    /// cancel covered (it was in flight when the mass cancel went out),
    /// under the side's action gap.
    fn cancel_strays(&mut self, now: u64, why: &str) -> anyhow::Result<()> {
        if !self.live() {
            return Ok(());
        }
        let gap_ns = self.cfg.min_action_gap_ms * 1_000_000;
        for side in [BID, ASK] {
            if self.sides[side].stray_cancel_due(now, gap_ns) {
                self.cancel(now, side, why, false, None)?;
            }
        }
        Ok(())
    }

    /// While a suspension holds in ladder mode (`run`): one mass cancel when
    /// no list is in flight and an order of the resting ladder is uncovered
    /// (its list landed after the suspension's mass cancel, or that mass
    /// cancel was refused or not sent): under no gap when a list landed
    /// since, else no sooner than the config's `min_action_gap_ms` after the
    /// last list or mass cancel.
    fn ladder_strays(&mut self, now: u64, why: &str) -> anyhow::Result<()> {
        let gap_ns = self.cfg.min_action_gap_ms * 1_000_000;
        let Some((due, refused)) = self.ladder.as_ref().map(|l| {
            let refused = l.cancel_refused_in_row > 0 || l.list.mass_cancel_unsent();
            (l.list.stray_mass_cancel_due(now, gap_ns, refused), refused)
        }) else {
            return Ok(());
        };
        if !self.live() || !due {
            return Ok(());
        }
        let why = if refused {
            format!("{why}: a mass cancel was refused")
        } else {
            format!("{why}: a list landed after the mass cancel")
        };
        self.mass_cancel(now, &why).map(drop)
    }

    /// One `cancel_all_orders` of the instrument, no side: the adapter's
    /// `SpotMassCancel`. Returns the open orders it covers.
    fn mass_cancel(&mut self, now: u64, why: &str) -> anyhow::Result<HashSet<String>> {
        let open: HashSet<String> = self
            .open_orders()
            .iter()
            .map(|o| o.client_order_id().to_string())
            .collect();
        // Set before the call, as in `submit`.
        for s in &mut self.sides {
            s.mass_cancel_sent(now);
        }
        if let Some(l) = self.ladder.as_mut() {
            l.list.mass_cancel_sent(now);
        }
        self.counters.mass_cancels += 1;
        if !open.is_empty() {
            if let Some(l) = self.ledger.as_mut() {
                l.txs(1);
            }
        }
        let mut ids: Vec<&String> = open.iter().collect();
        ids.sort();
        self.event(json!({"ts": now, "kind": "mass_cancel", "why": why, "open": ids}));
        if let Err(e) = self.cancel_all_orders(self.instrument_id, None, None, false, None) {
            if !open.is_empty() {
                if let Some(l) = self.ledger.as_mut() {
                    l.untx();
                }
            }
            return Err(e);
        }
        Ok(open)
    }

    /// Ends quoting with `reason`: in `run`, one mass cancel and the wait for
    /// its answer; in dry-run, the end.
    fn stop(&mut self, reason: StopReason, detail: Option<String>) -> anyhow::Result<()> {
        if matches!(
            self.phase,
            Phase::Exiting { .. } | Phase::ExitFailed | Phase::Done
        ) {
            return Ok(());
        }
        let detail = match (detail, before_start_check(&self.phase) && self.live()) {
            (None, true) => Some(before_start_detail(self.counters.mass_cancels)),
            (detail, _) => detail,
        };
        let now = self.now();
        self.event(json!({
            "ts": now, "kind": "stop", "reason": reason.as_str(), "detail": detail,
        }));
        {
            let mut out = self.outcome.borrow_mut();
            out.reason = Some(reason.clone());
            out.detail.clone_from(&detail);
        }
        // Before the start check has passed nothing was sent: nothing to
        // cancel.
        if !self.live() || before_start_check(&self.phase) {
            self.finish(reason, detail);
            return Ok(());
        }
        let covered = self.mass_cancel(now, reason.as_str())?;
        self.phase = Phase::Exiting {
            deadline_ns: now + secs_ns(self.cfg.exit_wait_s),
            covered,
            sent_ns: now,
        };
        Ok(())
    }

    fn exiting(
        &mut self,
        now: u64,
        deadline_ns: u64,
        covered: &HashSet<String>,
        sent_ns: u64,
    ) -> anyhow::Result<()> {
        let (open, pending) = self.exit_orders();
        match exit_step(now, deadline_ns, &open, pending, covered, sent_ns) {
            ExitStep::Wait => Ok(()),
            ExitStep::Resend => {
                let covered = self.mass_cancel(now, "exit: an order is still open")?;
                self.phase = Phase::Exiting {
                    deadline_ns,
                    covered,
                    sent_ns: now,
                };
                Ok(())
            }
            ExitStep::Done | ExitStep::TimedOut => {
                let (reason, detail) = {
                    let out = self.outcome.borrow();
                    (out.reason.clone(), out.detail.clone())
                };
                if open.is_empty() && pending == 0 {
                    self.event(json!({"ts": now, "kind": "exit_clear"}));
                } else {
                    self.event(json!({
                        "ts": now, "kind": "exit_timeout", "open": open, "pending": pending,
                    }));
                }
                self.finish(reason.unwrap_or(StopReason::Error), detail);
                Ok(())
            }
        }
    }

    /// The end: the outcome handed to the process first (done, reason,
    /// detail, then pnl and fills), then the missing markouts, the equity
    /// line and the summary. A panic in one of these three is logged and
    /// the rest still run.
    fn finish(&mut self, reason: StopReason, detail: Option<String>) {
        self.phase = Phase::Done;
        {
            let mut out = self.outcome.borrow_mut();
            out.done = true;
            out.reason = Some(reason.clone());
            out.detail.clone_from(&detail);
        }
        let pnl = self.pnl().unwrap_or(0.0);
        let fills = self.ledger.as_ref().map_or(0, |l| {
            l.side_totals(Side::Buy).0 + l.side_totals(Side::Sell).0
        });
        {
            let mut out = self.outcome.borrow_mut();
            out.pnl_usd = pnl;
            out.fills = fills;
        }
        let now = self.now();
        let failed = |what: &str, panic: String| {
            log::error!("drv-quoter: at the end, {what}: {panic}");
        };
        if let Err(p) = caught(|| {
            for fill in self.markouts.drain() {
                self.write_fill(&fill);
            }
        }) {
            failed("the markouts", p);
        }
        if let Err(p) = caught(|| self.write_equity(now)) {
            failed("the equity line", p);
        }
        // A lost write of the count, once more.
        if self.log.replace_lost() {
            self.write_tally(now);
        }
        match caught(|| self.summary(now, &reason, detail.as_deref())) {
            Ok(summary) => self.outcome.borrow_mut().summary = Some(summary),
            Err(p) => failed("the summary", p),
        }
    }

    fn summary(&self, now: u64, reason: &StopReason, detail: Option<&str>) -> Value {
        let f = self.last_f;
        let ledger = self.ledger.clone().unwrap_or_default();
        let side = |s: Side| {
            let (n, vol, usd) = ledger.side_totals(s);
            json!({"fills": n, "volume_sol": sol(vol), "notional_usd": usd})
        };
        let split = f.map(|f| ledger.split(f));
        let c = self.counters;
        let tuning = (!self.live()).then(|| {
            let mut t = self.tuning.summary().json();
            t["pauses"] = json!({
                "reference_move": c.pauses,
                "fair_gap": c.fair_gap_pauses,
                "stale": c.stale_suspensions,
            });
            t
        });
        let mut summary = json!({
            "mode": if self.live() { "run" } else { "dry-run" },
            "reason": reason.as_str(),
            "detail": detail,
            "requote_by": self.requote_by_word(),
            "reference": self.reference.name(),
            "started_ns": self.started_ns,
            "trading_ns": self.trading_ns,
            "ended_ns": now,
            "f_at_end": f,
            "inventory0_sol": self.ledger.as_ref().map(|l| sol(l.inventory0())),
            "inventory_sol": self.ledger.as_ref().map(|l| sol(l.inventory())),
            "buy": side(Side::Buy),
            "sell": side(Side::Sell),
            "maker_rebates_usd": split.map(|s| s.rebates),
            "commission_usd": split.map(|s| s.commission),
            "network_fees_usd": split.map(|s| s.network),
            "transactions": ledger.tx_count(),
            "submits": c.submits,
            "requotes": c.requotes,
            "modifies": c.modifies,
            "modify_transactions": c.modify_transactions,
            "modify_rejects": c.modify_rejects,
            "modify_timeouts": c.modify_timeouts,
            "cancels": c.cancels,
            "cancels_refused": c.cancels_refused,
            "cancel_timeouts": c.cancel_timeouts,
            "mass_cancels": c.mass_cancels,
            "pauses": c.pauses,
            "fair_gap_pauses": c.fair_gap_pauses,
            "stale_suspensions": c.stale_suspensions,
            "rejected": c.rejected,
            "denied": c.denied,
            "pnl_usd": split.map(|s| json!({
                "total": s.total,
                "spread_at_fill": s.spread,
                "markout": s.markout,
                "fees": {"commission": -s.commission, "network": -s.network},
            })),
            "tuning": tuning,
        });
        if let Some(l) = &self.ladder {
            summary["ladder"] = json!({
                "lists": l.lists,
                "quotes": l.quotes,
                "lists_refused": l.refused,
                "steer_versions": l.steer_versions,
                "steer_refused": l.steer_refused,
                "range_pauses": l.range_pauses,
            });
        }
        summary
    }

    /// `requote_by`'s word for the start line and the summary: none in
    /// ladder mode, which does not read it.
    fn requote_by_word(&self) -> Option<&'static str> {
        self.ladder.is_none().then(|| self.cfg.requote_by.as_str())
    }

    fn write_fill(&mut self, fill: &FillMark) {
        let marks: Vec<Value> = fill
            .marks
            .iter()
            .zip(HORIZONS_S)
            .map(|(m, h)| match m {
                None => json!({"horizon_s": h, "missing": true}),
                Some(m) => json!({
                    "horizon_s": h,
                    "at_ns": m.at_ns,
                    "f": m.f,
                    "mid": m.mid,
                    "f_bps": m.f.map(|v| fill.bps(v)),
                    "f_usd": m.f.map(|v| fill.usd(v)),
                    "mid_bps": m.mid.map(|v| fill.bps(v)),
                    "mid_usd": m.mid.map(|v| fill.usd(v)),
                }),
            })
            .collect();
        let line = json!({
            "trade_id": fill.trade_id,
            "client_order_id": fill.client_order_id,
            "ts_ns": fill.ts_ns,
            "side": if fill.sign > 0.0 { "buy" } else { "sell" },
            "px": fill.px,
            "qty": fill.qty,
            "f_fill": fill.f_fill,
            "mid_fill": fill.mid_fill,
            "spread_bps_at_fill": fill.f_fill.map(|f| fill.bps(f)),
            "markouts": marks,
        });
        self.log.fill(&line);
    }

    fn write_equity(&mut self, now: u64) {
        let r = self.reference();
        let line = json!({
            "ts": now,
            "phase": phase_word(&self.phase),
            "inventory_sol": self.ledger.as_ref().map(|_| sol(self.inventory())),
            "cash_usd": self.ledger.as_ref().map(Ledger::cash),
            "f": self.fair(now),
            "r": r.map(|r| r.mid()),
            "ref_age_s": r.map(|r| r.age_s(now)),
            "basis": self.basis.value(),
            "pnl_usd": self.pnl(),
            "open_orders": self.open_orders().len(),
            "venue_bid": self.venue.map(|v| from_raw(v.bid)),
            "venue_ask": self.venue.map(|v| from_raw(v.ask)),
            "account_sol": self.account_sol().map(sol),
            "account_usdc": self.account_usdc(),
        });
        self.log.equity(&line);
    }

    // ── order events ────────────────────────────────────────────────────

    fn order_line(&self, kind: &str, id: &ClientOrderId, extra: Value) -> Value {
        let order = self.cache().order(id);
        let mut line = json!({
            "ts": self.now(),
            "kind": kind,
            "client_order_id": id.to_string(),
            "venue_order_id": order.as_ref().and_then(|o| o.venue_order_id()).map(|v| v.to_string()),
            "side": order.as_ref().map(|o| o.order_side().to_string()),
            "price": order.as_ref().and_then(|o| o.price()).map(|p| p.as_f64()),
            "quantity": order.as_ref().map(|o| o.quantity().as_f64()),
            "status": order.as_ref().map(|o| o.status().to_string()),
        });
        if let (Some(obj), Value::Object(extra)) = (line.as_object_mut(), extra) {
            obj.extend(extra);
        }
        line
    }

    fn on_accepted(&mut self, e: &OrderAccepted) {
        let line = self.order_line(
            "accepted",
            &e.client_order_id,
            json!({"ts_event": e.ts_event.as_u64(), "reconciliation": e.reconciliation,
                   "venue_order_id": e.venue_order_id.to_string()}),
        );
        self.event(line);
        self.rejects_in_row = 0;
        let price = self.cached_price(&e.client_order_id);
        let id = e.client_order_id;
        if self.on_list(&id, |l| l.accepted(&id, price)) {
            return;
        }
        if let Some(side) = self.side_of(&e.client_order_id) {
            self.sides[side].accepted(price);
        }
    }

    fn cached_price(&self, id: &ClientOrderId) -> Option<i64> {
        self.cache()
            .order(id)
            .and_then(|o| o.price())
            .map(|p| to_raw(p.as_f64()))
    }

    fn is_closed(&self, id: &ClientOrderId) -> bool {
        self.cache().order(id).is_none_or(|o| o.is_closed())
    }

    fn on_refused(&mut self, kind: &str, id: &ClientOrderId, reason: &str, ts_event: UnixNanos) {
        let line = self.order_line(
            kind,
            id,
            json!({"reason": reason, "ts_event": ts_event.as_u64()}),
        );
        self.event(line);
        // An order of a list: counted per order, refused per list.
        if self.ladder.as_ref().is_some_and(|l| l.list.owns(id)) {
            let how = if kind == "denied" {
                self.counters.denied += 1;
                Answer::Denied
            } else {
                self.counters.rejected += 1;
                Answer::Rejected
            };
            self.on_list(id, |l| l.closed(id, how));
            return;
        }
        self.rejects_in_row += 1;
        if kind == "denied" {
            self.counters.denied += 1;
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
        } else {
            self.counters.rejected += 1;
        }
        if let Some(side) = self.side_of(id) {
            self.sides[side].ended();
        }
    }

    fn on_updated(&mut self, e: &OrderUpdated) {
        let mut extra = json!({
            "ts_event": e.ts_event.as_u64(), "reconciliation": e.reconciliation,
            "new_price": e.price.map(|p| p.as_f64()), "new_quantity": e.quantity.as_f64(),
        });
        // A replace moves the order to a new venue order id: the event's.
        if let Some(venue_order_id) = e.venue_order_id {
            extra["venue_order_id"] = json!(venue_order_id.to_string());
        }
        let line = self.order_line("updated", &e.client_order_id, extra);
        self.event(line);
        self.modify_calls.answered(&e.client_order_id, false);
        let Some(new) = e.price.map(|p| to_raw(p.as_f64())) else {
            return;
        };
        let updated = |l: &mut ListState| {
            l.updated(&e.client_order_id, new);
            None
        };
        if self.on_list(&e.client_order_id, updated) {
            return;
        }
        if let Some(side) = self.side_of(&e.client_order_id) {
            self.sides[side].updated(new);
        }
    }

    fn on_canceled(&mut self, e: &OrderCanceled) {
        let line = self.order_line(
            "canceled",
            &e.client_order_id,
            json!({"ts_event": e.ts_event.as_u64(), "reconciliation": e.reconciliation,
                   "reason": e.reason.map(|r| r.to_string())}),
        );
        self.event(line);
        let id = e.client_order_id;
        // Ladder mode: a covered order's cancel answers a mass cancel.
        if let Some(l) = self.ladder.as_mut().filter(|l| l.list.is_covered(&id)) {
            l.cancel_refused_in_row = 0;
        }
        if self.on_list(&id, |l| l.closed(&id, Answer::Canceled)) {
            return;
        }
        if let Some(side) = self.side_of(&e.client_order_id) {
            self.sides[side].canceled();
        }
    }

    /// `OrderCancelRejected` (`kind` "cancel_rejected") or
    /// `OrderCancelDenied` ("cancel_denied"). The node's in-flight time-out
    /// answers nothing: the side stays cancelling, its wait counted from the
    /// cancel. A cancel whose transaction is identical to one already signed
    /// was not sent, and is not counted as refused in a row. Any other: a
    /// refusal (`SideState::cancel_refused`); in ladder mode, the first
    /// refusal of an order a mass cancel covers is that mass cancel's
    /// (`ListState::cancel_refused`), one more in a row.
    fn on_cancel_refused(&mut self, kind: &str, id: &ClientOrderId, reason: &str, ts: UnixNanos) {
        if inflight_timed_out(kind == "cancel_rejected", reason) {
            let line = self.order_line(
                "cancel_timeout",
                id,
                json!({"reason": reason, "ts_event": ts.as_u64()}),
            );
            self.event(line);
            self.counters.cancel_timeouts += 1;
            return;
        }
        let line = self.order_line(kind, id, json!({"reason": reason, "ts_event": ts.as_u64()}));
        self.event(line);
        self.counters.cancels_refused += 1;
        if kind == "cancel_denied" {
            // Denied locally: nothing was sent.
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
        }
        let unsent = reason.contains(IDENTICAL);
        if let Some(l) = self.ladder.as_mut() {
            if unsent {
                l.list.cancel_unsent(id);
            } else if l.list.cancel_refused(id) {
                l.cancel_refused_in_row += 1;
            }
        }
        let closed = self.is_closed(id);
        let price = self.cached_price(id);
        if let Some(side) = self.side_of(id) {
            let side = &mut self.sides[side];
            if unsent {
                side.cancel_unsent(!closed, price);
            } else {
                side.cancel_refused(!closed, price);
            }
        }
    }

    /// `OrderModifyRejected` (`kind` "modify_rejected") or `OrderModifyDenied`
    /// ("modify_denied"). The node's in-flight time-out answers nothing: the
    /// side stays modifying and the order's modify stays out. Any other: a
    /// modifying side rests where it rested, its gap running from now, one
    /// more refused in a row unless its transaction is identical to one
    /// already signed (it was not sent); a denial sent nothing, so its call's
    /// transaction is taken back with the denial of the call's last order
    /// out.
    fn on_modify_refused(&mut self, kind: &str, id: &ClientOrderId, reason: &str, ts: UnixNanos) {
        if inflight_timed_out(kind == "modify_rejected", reason) {
            let line = self.order_line(
                "modify_timeout",
                id,
                json!({"reason": reason, "ts_event": ts.as_u64()}),
            );
            self.event(line);
            self.counters.modify_timeouts += 1;
            return;
        }
        let line = self.order_line(kind, id, json!({"reason": reason, "ts_event": ts.as_u64()}));
        self.event(line);
        self.counters.modify_rejects += 1;
        if self.modify_calls.answered(id, kind == "modify_denied") {
            if let Some(l) = self.ledger.as_mut() {
                l.untx();
            }
        }
        let now = self.now();
        let price = self.cached_price(id);
        if let Some(side) = self.side_of(id) {
            let side = &mut self.sides[side];
            if reason.contains(IDENTICAL) {
                side.modify_unsent(now, price);
            } else {
                side.modify_refused(now, price);
            }
        }
    }

    fn on_filled(&mut self, e: &OrderFilled) -> anyhow::Result<()> {
        let now = self.now();
        let base = self
            .cache()
            .instrument(&self.instrument_id)
            .and_then(|i| i.base_currency());
        let entry = fill_entry(e, base, self.last_f);
        let commission_usd = entry.commission_usd;
        let line = self.order_line(
            "filled",
            &e.client_order_id,
            json!({
                "ts_event": e.ts_event.as_u64(),
                "venue_order_id": e.venue_order_id.to_string(),
                "fill_side": e.order_side.to_string(),
                "last_px": e.last_px.as_f64(),
                "last_qty": e.last_qty.as_f64(),
                "trade_id": e.trade_id.to_string(),
                "liquidity_side": e.liquidity_side.to_string(),
                "commission": e.commission.map(|c| c.to_string()),
                "commission_usd": commission_usd,
                "reconciliation": e.reconciliation,
            }),
        );
        self.event(line);
        let Entry { side, qty, px, .. } = entry;
        let f_fill = self.fair(now).or(self.last_f);
        let read = self.account_read();
        if let Some(l) = self.ladder.as_mut() {
            l.read_at_fill = read;
        }
        if let Some(l) = self.ledger.as_mut() {
            l.fill(side, qty, px, commission_usd, f_fill.unwrap_or(px));
            // Ladder mode: every fill booked, of any order, redraws, but under
            // a mark, which counts what is taken.
            let ladder = self.ladder.as_mut();
            let counted = ladder.and_then(|l| l.list.fill_booked(&e.client_order_id, qty));
            if let Some((side, taken, mark)) = counted {
                self.event(json!({
                    "ts": now, "kind": "taken",
                    "side": if usize::from(side) == BID { "bid" } else { "ask" },
                    "taken": sol(taken), "mark": sol(mark),
                }));
            }
            self.on_tally(now, |t| t.fill(side, qty, px));
        }
        // Horizons count from the fill's own time when it is plausible (not
        // ahead of the clock, at most `FILL_TS_TRUST_NS` behind it), else
        // from now.
        let ts_event = e.ts_event.as_u64();
        let ts_ns = if ts_event <= now && now - ts_event <= FILL_TS_TRUST_NS {
            ts_event
        } else {
            now
        };
        self.markouts.add(FillMark {
            trade_id: e.trade_id.to_string(),
            client_order_id: e.client_order_id.to_string(),
            ts_ns,
            sign: side.sign(),
            px,
            qty: qty as f64 / NANO_PER_SOL,
            f_fill,
            mid_fill: self.venue.map(|v| v.mid()),
            marks: [None; 3],
        });
        let closed = self.is_closed(&e.client_order_id);
        // An order of a list filled in full is a close of it.
        let id = e.client_order_id;
        let filled = |l: &mut ListState| closed.then(|| l.closed(&id, Answer::Filled)).flatten();
        if self.on_list(&id, filled) {
            return Ok(());
        }
        if let Some(i) = self.side_of(&e.client_order_id) {
            self.sides[i].filled(closed);
        }
        Ok(())
    }

    /// The node stopped while the strategy ran: in `run`, one mass cancel
    /// when the phase owes one (the node's post-stop delay bounds its
    /// answer), then the end, whether that mass cancel went out or not.
    fn node_stopping(&mut self) {
        if self.phase == Phase::Done {
            return;
        }
        let decided = self.outcome.borrow().reason.clone();
        let reason = decided.unwrap_or(if self.interrupt.load(Relaxed) {
            StopReason::Interrupted
        } else {
            StopReason::NodeStopped
        });
        let mut detail = self.outcome.borrow().detail.clone();
        if detail.is_none() && self.live() && before_start_check(&self.phase) {
            detail = Some(before_start_detail(self.counters.mass_cancels));
        }
        if self.live() && mass_cancel_on_stop(&self.phase) {
            let now = self.now();
            let unsent = match caught(|| self.mass_cancel(now, "node stopping")) {
                Ok(Ok(_)) => None,
                Ok(Err(e)) => Some(format!("{e:#}")),
                Err(panic) => Some(format!("a panic: {panic}")),
            };
            if let Some(why) = unsent {
                log::error!("drv-quoter: the node's stop sent no mass cancel: {why}");
                detail = Some(no_mass_cancel_detail(detail.as_deref(), &why));
            }
        }
        self.finish(reason, detail);
    }

    fn arm_tick(&mut self) -> anyhow::Result<()> {
        let at = self.now() + self.cfg.tick_ms * 1_000_000;
        self.clock()
            .set_time_alert_ns(TICK, UnixNanos::from(at), None, Some(true))
    }
}

nautilus_strategy!(Quoter, {
    fn on_order_submitted(&mut self, event: OrderSubmitted) {
        self.guarded("on_order_submitted", |s| {
            let line = s.order_line(
                "submitted",
                &event.client_order_id,
                json!({"ts_event": event.ts_event.as_u64()}),
            );
            s.event(line);
            Ok(())
        });
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        self.guarded("on_order_accepted", |s| {
            s.on_accepted(&event);
            Ok(())
        });
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.guarded("on_order_rejected", |s| {
            s.on_refused(
                "rejected",
                &event.client_order_id,
                &event.reason,
                event.ts_event,
            );
            Ok(())
        });
    }

    fn on_order_denied(&mut self, event: OrderDenied) {
        self.guarded("on_order_denied", |s| {
            s.on_refused(
                "denied",
                &event.client_order_id,
                &event.reason,
                event.ts_event,
            );
            Ok(())
        });
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        self.guarded("on_order_updated", |s| {
            s.on_updated(&event);
            Ok(())
        });
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        self.guarded("on_order_canceled", |s| {
            s.on_canceled(event);
            Ok(())
        });
    }

    fn on_order_expired(&mut self, event: OrderExpired) {
        self.guarded("on_order_expired", |s| {
            let line = s.order_line(
                "expired",
                &event.client_order_id,
                json!({"ts_event": event.ts_event.as_u64()}),
            );
            s.event(line);
            let id = event.client_order_id;
            if s.on_list(&id, |l| l.closed(&id, Answer::Canceled)) {
                return Ok(());
            }
            if let Some(side) = s.side_of(&event.client_order_id) {
                s.sides[side].ended();
            }
            Ok(())
        });
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.guarded("on_order_filled", |s| s.on_filled(event));
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        self.guarded("on_order_cancel_rejected", |s| {
            s.on_cancel_refused(
                "cancel_rejected",
                &event.client_order_id,
                &event.reason,
                event.ts_event,
            );
            Ok(())
        });
    }

    fn on_order_cancel_denied(&mut self, event: OrderCancelDenied) {
        self.guarded("on_order_cancel_denied", |s| {
            s.on_cancel_refused(
                "cancel_denied",
                &event.client_order_id,
                &event.reason,
                event.ts_event,
            );
            Ok(())
        });
    }

    /// After each order event's own handler: an order the node holds closed
    /// has no modify out any more.
    fn on_order_event(&mut self, event: OrderEventAny) {
        self.guarded("on_order_event", |s| {
            let id = event.client_order_id();
            if s.is_closed(&id) {
                s.modify_calls.ended(&id);
            }
            Ok(())
        });
    }

    fn on_order_modify_rejected(&mut self, event: OrderModifyRejected) {
        self.guarded("on_order_modify_rejected", |s| {
            s.on_modify_refused(
                "modify_rejected",
                &event.client_order_id,
                &event.reason,
                event.ts_event,
            );
            Ok(())
        });
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        self.guarded("on_order_modify_denied", |s| {
            s.on_modify_refused(
                "modify_denied",
                &event.client_order_id,
                &event.reason,
                event.ts_event,
            );
            Ok(())
        });
    }
});

impl fmt::Debug for Quoter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Quoter")
            .field("mode", &self.mode)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl DataActor for Quoter {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.started_ns = self.now();
        self.subscribe_quotes(self.instrument_id, None, None);
        for (instrument_id, client_id) in self.reference.quote_subscriptions() {
            self.subscribe_quotes(instrument_id, client_id, None);
        }
        let mut line = json!({
            "ts": self.started_ns, "kind": "start",
            "mode": if self.live() { "run" } else { "dry-run" },
            "run_dir": self.log.dir().display().to_string(),
            "reference": self.reference.name(),
            "requote_by": self.requote_by_word(),
        });
        if self.ladder.is_some() {
            line["ladder"] = json!(true);
        }
        self.event(line);
        // The steer file's reader: a thread of its own, the only one that
        // reads the file.
        if let Some(l) = self.ladder.as_mut() {
            if let Some(path) = l.cfg.steer_file.clone() {
                let poll = Duration::from_millis(l.cfg.steer_poll_ms);
                l.steer = Some(SteerReader::start(path, poll)?);
            }
        }
        self.arm_tick()
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.guarded("on_stop", |s| {
            s.node_stopping();
            Ok(())
        });
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        // Another instrument's quote is the reference's to read; it makes no
        // decision.
        if quote.instrument_id != self.instrument_id {
            self.guarded("on_quote (reference)", |s| {
                s.reference.on_quote(quote);
                Ok(())
            });
            return Ok(());
        }
        let now = self.now();
        let top = VenueTop {
            bid: to_raw(quote.bid_price.as_f64()),
            ask: to_raw(quote.ask_price.as_f64()),
            bid_size: nano(quote.bid_size.as_f64()),
            ask_size: nano(quote.ask_size.as_f64()),
            recv_ns: now,
        };
        if !self.live() {
            self.tuning.venue_quote(now, top.bid, top.ask);
        }
        self.venue = Some(top);
        self.guarded("on_quote", Quoter::decide);
        Ok(())
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() != TICK {
            return Ok(());
        }
        self.guarded("tick", Quoter::decide);
        if !matches!(self.phase, Phase::Done | Phase::ExitFailed) {
            self.guarded("arm tick", Quoter::arm_tick);
        }
        Ok(())
    }
}

fn sol(nano_sol: i64) -> f64 {
    nano_sol as f64 / NANO_PER_SOL
}

/// The quantity `order` has filled, nano-SOL.
fn filled_nano(order: &OrderAny) -> i64 {
    nano(order.filled_qty().as_f64())
}

fn secs_ns(s: f64) -> u64 {
    (s * 1e9) as u64
}

fn side_word(side: usize) -> &'static str {
    if side == BID {
        "bid"
    } else {
        "ask"
    }
}

fn phase_word(p: &Phase) -> &'static str {
    match p {
        Phase::Starting => "starting",
        Phase::Clearing { .. } => "clearing",
        Phase::Warming => "warming",
        Phase::Trading => "trading",
        Phase::Exiting { .. } => "exiting",
        Phase::ExitFailed => "exit_failed",
        Phase::Done => "done",
    }
}

fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic with no text".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exiting() -> Phase {
        Phase::Exiting {
            deadline_ns: 1,
            covered: HashSet::new(),
            sent_ns: 0,
        }
    }

    fn clearing() -> Phase {
        Phase::Clearing {
            deadline_ns: 1,
            covered: HashSet::new(),
            sent_ns: 0,
        }
    }

    #[test]
    fn a_failed_exit_leaves_the_mass_cancel_to_the_node_s_stop() {
        assert!(mass_cancel_on_stop(&failed_exit_phase(&Phase::Trading)));
        assert!(mass_cancel_on_stop(&Phase::Trading));
        assert!(mass_cancel_on_stop(&exiting()));
        // An exit that ended sent its mass cancel.
        assert!(!mass_cancel_on_stop(&Phase::Done));
    }

    #[test]
    fn before_the_start_check_passes_nothing_is_sent_on_any_end() {
        for phase in [Phase::Starting, clearing(), Phase::Warming] {
            assert!(before_start_check(&phase), "{phase:?}");
            assert!(!mass_cancel_on_stop(&phase), "{phase:?}");
            // A failed end there owes no mass cancel either.
            let after = failed_exit_phase(&phase);
            assert_eq!(after, Phase::Done, "{phase:?}");
            assert!(!mass_cancel_on_stop(&after));
        }
        for phase in [Phase::Trading, exiting(), Phase::ExitFailed, Phase::Done] {
            assert!(!before_start_check(&phase), "{phase:?}");
        }
    }

    #[test]
    fn a_stop_before_the_start_check_says_whether_the_clearing_mass_cancel_was_sent() {
        assert_eq!(
            before_start_detail(0),
            "before the start check passed: nothing sent"
        );
        let one = before_start_detail(1);
        assert!(one.contains("the clearing mass cancel was sent"), "{one}");
        assert!(!one.contains("nothing sent"), "{one}");
        let two = before_start_detail(2);
        assert!(
            two.contains("the clearing mass cancel was sent 2 times"),
            "{two}"
        );
    }

    #[test]
    fn a_node_stop_that_sends_no_mass_cancel_says_so_after_the_stop_s_detail() {
        assert_eq!(
            no_mass_cancel_detail(Some("exit: boom"), "not registered"),
            "exit: boom; no mass cancel could be sent at the node's stop: not registered"
        );
        assert_eq!(
            no_mass_cancel_detail(None, "a panic: x"),
            "no mass cancel could be sent at the node's stop: a panic: x"
        );
    }

    use nautilus_core::UUID4;
    use nautilus_model::enums::{LiquiditySide, OrderType};
    use nautilus_model::events::OrderPendingUpdate;
    use nautilus_model::identifiers::{StrategyId, TradeId, TraderId, VenueOrderId};
    use nautilus_model::orders::LimitOrder;
    use nautilus_model::types::Currency;

    use crate::harness::{ACCOUNT_ID, INSTRUMENT_ID};
    use crate::requote::{RequoteBy, SideView};

    const OID: &str = "O-1";

    fn keys() -> (TraderId, StrategyId, InstrumentId, ClientOrderId) {
        (
            TraderId::from("DRV-QUOTER-001"),
            StrategyId::from("QUOTER-001"),
            InstrumentId::from(INSTRUMENT_ID),
            ClientOrderId::from(OID),
        )
    }

    /// A LIMIT GTC post-only bid of 0.150 at 61.980, submitted and accepted.
    fn resting_bid() -> OrderAny {
        let (t, s, i, c) = keys();
        let mut order = OrderAny::Limit(LimitOrder::new(
            t,
            s,
            i,
            c,
            OrderSide::Buy,
            Quantity::from("0.150"),
            Price::from("61.980"),
            TimeInForce::Gtc,
            None,
            true,
            false,
            false,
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
            UUID4::new(),
            UnixNanos::default(),
        ));
        let account = AccountId::from(ACCOUNT_ID);
        let now = UnixNanos::default();
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                t,
                s,
                i,
                c,
                account,
                UUID4::new(),
                now,
                now,
            )))
            .expect("submitted");
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                t,
                s,
                i,
                c,
                VenueOrderId::from("0-700"),
                account,
                UUID4::new(),
                now,
                now,
                false,
            )))
            .expect("accepted");
        order
    }

    fn fill(order: &mut OrderAny, qty: &str, trade: &str) {
        let (t, s, i, c) = keys();
        order
            .apply(OrderEventAny::Filled(OrderFilled::new(
                t,
                s,
                i,
                c,
                VenueOrderId::from("0-700"),
                AccountId::from(ACCOUNT_ID),
                TradeId::from(trade),
                OrderSide::Buy,
                OrderType::Limit,
                Quantity::from(qty),
                Price::from("61.980"),
                Currency::USDC(),
                LiquiditySide::Maker,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                None,
                None,
                None,
            )))
            .expect("filled");
    }

    /// The modify's `OrderPendingUpdate`, as the strategy's own call applies it.
    fn pending_update(order: &mut OrderAny) {
        let (t, s, i, c) = keys();
        order
            .apply(OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
                t,
                s,
                i,
                c,
                Some(AccountId::from(ACCOUNT_ID)),
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                Some(VenueOrderId::from("0-700")),
            )))
            .expect("pending update");
    }

    const P: i64 = 61_980_000_000;
    const TWO_STEPS: i64 = 61_970_000_000;
    const DESIRED: i64 = 150_000_000;

    #[test]
    fn a_partly_filled_order_s_modify_asks_the_node_s_fills_plus_the_desired_quantity() {
        let mut order = resting_bid();
        assert_eq!(filled_nano(&order), 0);
        fill(&mut order, "0.050", "T-1");
        assert_eq!(filled_nano(&order), 50_000_000);
        let views = [
            SideView::Resting {
                price: P,
                last_action_ns: 0,
            },
            SideView::Idle {
                last_action_ns: None,
                replace: false,
            },
        ];
        let p = plan(
            2_000_000_000,
            views,
            [Some((TWO_STEPS, DESIRED)), None],
            [filled_nano(&order), 0],
            2,
            2_000_000_000,
            RequoteBy::Replace,
        );
        assert_eq!(p.replaces.len(), 1);
        // 0.050 filled + 0.150 desired: 0.150 rests after the replace.
        assert_eq!(p.replaces[0].quantity, 200_000_000);
        assert_eq!(p.replaces[0].price, TWO_STEPS);
    }

    #[test]
    fn a_whole_fill_while_a_modify_is_unanswered_ends_the_order() {
        let mut order = resting_bid();
        let mut side = SideState::default();
        side.submitted(ClientOrderId::from(OID), P, 0);
        side.accepted(None);
        assert!(side.modify_sent(2_000));
        pending_update(&mut order);
        assert!(order.is_pending_update());
        // A partial fill keeps the order open and the modify out.
        fill(&mut order, "0.050", "T-1");
        assert!(!order.is_closed());
        assert!(order.is_pending_update());
        side.filled(order.is_closed());
        assert_eq!(side.view(), SideView::Modifying);
        // The fill of the rest closes it: the side is none, the modify's
        // answer that follows finds no order.
        fill(&mut order, "0.100", "T-2");
        assert!(order.is_closed());
        side.filled(order.is_closed());
        assert_eq!(side.order, None);
        assert_eq!(
            side.view(),
            SideView::Idle {
                last_action_ns: Some(2_000),
                replace: false
            }
        );
    }

    #[test]
    fn a_list_landed_in_part_names_its_orders_and_the_unanswered() {
        assert_eq!(
            part_landed_detail(2.0, 6, 3),
            "the list of 6 orders landed with 3 unanswered for 2.0 s"
        );
    }

    #[test]
    fn a_list_landed_in_part_stops_once_it_has_held_for_the_wait() {
        const MS: u64 = 1_000_000;
        let mut since = None;
        // Not in part: no stop, and no time kept.
        assert_eq!(part_landed_stop(&mut since, None, 10), None);
        assert_eq!(since, None);
        // First seen at 10: held 0, no stop; the action gap has no part.
        assert_eq!(part_landed_stop(&mut since, Some((6, 3)), 10), None);
        assert_eq!(since, Some(10));
        assert_eq!(
            part_landed_stop(&mut since, Some((6, 4)), 10 + 999 * MS),
            None
        );
        assert_eq!(
            part_landed_stop(&mut since, Some((6, 4)), 10 + 1_000 * MS),
            Some((1_000 * MS, 6, 4))
        );
        // Resolved: the time is dropped; seen again, it counts afresh.
        assert_eq!(part_landed_stop(&mut since, None, 20 * 1_000 * MS), None);
        assert_eq!(since, None);
        assert_eq!(
            part_landed_stop(&mut since, Some((6, 1)), 30 * 1_000 * MS),
            None
        );
        assert_eq!(since, Some(30 * 1_000 * MS));
    }

    #[test]
    fn a_denied_call_gives_back_one_transaction_and_a_closed_order_leaves_no_entry() {
        let (a, b) = (ClientOrderId::from("O-1"), ClientOrderId::from("O-2"));
        let mut calls = ModifyCalls::default();
        // Both sides in call 1, both denied: one transaction back, with the
        // last denial.
        calls.sent(&[a, b], 1);
        assert!(!calls.answered(&a, true));
        assert!(calls.answered(&b, true));
        // An update or a rejection gives none back.
        calls.sent(&[a], 2);
        assert!(!calls.answered(&a, false));
        // An order that closes with its modify out leaves the call: the
        // other order's denial is then the call's last.
        calls.sent(&[a, b], 3);
        calls.ended(&a);
        assert!(calls.answered(&b, true));
        // The node's time-out answers nothing: the entry stays for the real
        // answer.
        calls.sent(&[a], 4);
        assert!(calls.answered(&a, true));
        // An answer for an order with no modify out gives nothing back.
        assert!(!calls.answered(&a, true));
        assert!(calls.is_empty());
    }

    #[test]
    fn a_list_s_wait_names_its_orders_and_the_bound() {
        assert_eq!(
            list_wait_detail(130.04, 6, 2, 120.0),
            "the list of 6 orders waited 130.0 s, 4 unanswered (answer_wait_s 120)"
        );
    }

    #[test]
    fn a_panic_in_a_step_of_the_end_comes_back_as_its_text() {
        assert_eq!(caught(|| 7), Ok(7));
        assert_eq!(
            caught(|| -> u8 { panic!("the disk is gone") }),
            Err("the disk is gone".to_owned())
        );
        let n = 3;
        assert_eq!(
            caught(|| -> u8 { panic!("{n} lines lost") }),
            Err("3 lines lost".to_owned())
        );
    }
}
