//! Resting orders inside a `LiveNode` (spec §1.9, §2.4): what the node holds
//! of an order of this client after the client's events and status reports,
//! offline over `common::ScriptedRpc` and the hint channel (`with_hints`).
//!
//! Each test scripts the chain as it moves: the client's own transactions by
//! their confirm scripts, another trader's by `Venue::lands`, its
//! notification by `Venue::hints`, and the order accounts by `Venue::rests`,
//! which every order-state read finds from then on. The node runs on the
//! paused clock: the client's order-state interval and the node's own checks
//! pass while a test waits.
//!
//! The tests named `pinned_…` state what a NautilusTrader 0.69.0 node does
//! at the two points the spec's §7 carries open: a node that filters
//! unclaimed external orders, and the node's order of an entry a re-base
//! removes with no event; with a re-base's report of an order it holds
//! closed; and with a fill reported from a notification whose block is
//! dropped and that lands again. They assert what happens, not what should.
//! Those marked KNOWN BAD end with a fill booked nowhere or twice, or an
//! order that stays open at the node.

mod common;

use std::any::Any;
use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use solana_pubkey::Pubkey;

use nautilus_common::actor::DataActor;
use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::ExecutionClient;
use nautilus_common::clock::Clock;
use nautilus_common::enums::Environment;
use nautilus_common::factories::{ClientConfig, ExecutionClientFactory};
use nautilus_common::msgbus::{self, TypedHandler};
use nautilus_core::{Params, UnixNanos, UUID4};
use nautilus_live::config::LiveExecutionEngineConfig;
use nautilus_live::node::LiveNode;
use nautilus_model::accounts::AccountAny;
use nautilus_model::enums::{LiquiditySide, OmsType, OrderSide, OrderStatus, TimeInForce};
use nautilus_model::events::{
    OrderAccepted, OrderEventAny, OrderFilled, OrderModifyRejected, OrderSubmitted, OrderUpdated,
};
use nautilus_model::identifiers::{
    AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue as NtVenue,
    VenueOrderId,
};
use nautilus_model::orders::{LimitOrder, Order, OrderAny};
use nautilus_model::types::{AccountBalance, MarginBalance, Price, Quantity};
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyConfig, StrategyCore};

use deriverse_nt::common::consts::{PROGRAM_ID, PROGRAM_VERSION};
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::decode::logs::LOG_TRUNCATED;
use deriverse_nt::execution::venue_order_id;
use deriverse_nt::rpc::SendError;
use deriverse_nt::tx::accounts::{resolve_directory, VenueContext};
use deriverse_nt::tx::keys::signer_pubkey;
use drv_models::log::{
    log_type, PlaceSwapOrderReport, SpotFeesReport, SpotFillOrderReport, SpotMassCancelReport,
    SpotNewOrderReport, SpotOrderCancelReport, SpotOrderRevokeReport, SpotPlaceMassCancelReport,
    SpotPlaceOrderReport,
};
use drv_models::new_types::client::ClientId as VenueClientId;
use drv_models::new_types::instrument::InstrId;

use common::{
    account_id, confirmed_status, instr0_pubkey, mass_replace_lines, program_data_lines,
    script_order_state_holding, signing_key, trader_id, HintFeed, Method, Resting, ScriptedRpc,
    SendScript, Seq,
};

use common::node::{
    fills_of, kind, kinds, play, replace_lines, rest_logs, swap_logs, until, HintedFactory, Seen,
    Venue, REBATE_RAW,
};

/// The strategy's one order: a LIMIT GTC BUY of `QTY` at `PX`.
const CID: &str = "O-REST";
const STRATEGY: &str = "REST-001";
const QTY: &str = "0.100000000";
const QTY_RAW: i64 = 100_000_000;
const PX: &str = "76.720000000";
const PX_RAW: i64 = 76_720_000_000;
/// A `Requoter`'s bid: 0.05, raw.
const QTY_RQ: &str = "0.050000000";
const QTY_RQ_RAW: i64 = 50_000_000;
const REBATE: &str = "-0.00005600 USDC";
/// Two order-state intervals of the default config and a little more: a
/// read taken after a change is settled by then (spec §1.9 Settle).
const TWO_PASSES: Duration = Duration::from_millis(10_500);

/// A process holds one `LiveNode` at a time: a test holds this from before
/// it builds its node until after the node is dropped.
static ONE_NODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// ── The venue ──

/// The logs of our order `order_id` resting whole, `QTY_RAW` at `PX_RAW`:
/// its place report at `seq_no` and its new-order report after it.
fn resting_logs(order_id: i64, seq_no: i64) -> Vec<String> {
    let place = SpotPlaceOrderReport {
        tag: log_type::SPOT_PLACE_ORDER,
        ioc: 0,
        side: 0,
        client_id: VenueClientId(65),
        order_id,
        qty: QTY_RAW,
        price: PX_RAW,
        seq_no,
        ..Default::default()
    };
    let new = SpotNewOrderReport {
        tag: log_type::SPOT_NEW_ORDER,
        side: 0,
        qty: QTY_RAW,
        seq_no: seq_no + 1,
        ..Default::default()
    };
    program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)])
}

/// The logs of our cancel of `order_id`: its tag-13 line at `seq_no`, which
/// says `left` was left of the order.
fn cancel_logs(order_id: i64, left: i64, seq_no: i64) -> Vec<String> {
    let line = SpotOrderCancelReport {
        tag: log_type::SPOT_ORDER_CANCEL,
        client_id: VenueClientId(65),
        order_id,
        qty: left,
        seq_no,
        ..Default::default()
    };
    program_data_lines(&[bytemuck::bytes_of(&line)])
}

/// The logs of a transaction of another trader in which the program
/// revokes our bid `order_id`: a swap's head at `seq_no`, then the tag-14
/// line, which says `left` was left of the order.
fn revoke_logs(order_id: i64, left: i64, seq_no: i64) -> Vec<String> {
    let head = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        instr_id: InstrId(0),
        seq_no,
        ..Default::default()
    };
    let line = SpotOrderRevokeReport {
        tag: log_type::SPOT_ORDER_REVOKE,
        side: 0,
        client_id: VenueClientId(65),
        order_id,
        qty: left,
        seq_no: seq_no + 1,
        ..Default::default()
    };
    program_data_lines(&[bytemuck::bytes_of(&head), bytemuck::bytes_of(&line)])
}

/// The logs of another trader's routed swap that fills `qty` of our bid
/// `order_id` at `PX_RAW` and pays it `REBATE_RAW`, in the shape of mainnet
/// transaction `2vEEPXtx…` (slot 479 556 617, 2026-12-09), which filled an
/// ask of this client whole: a router's invocation, and inside it the venue
/// program's, opened and closed, with the swap's head at `seq_no`, a fill of
/// client 13's order, our fill, a pool fill and the taker's fees; then the
/// router's next leg, which the runtime's cap on a transaction's log bytes
/// cuts: `Log truncated` is the last line.
fn routed_swap_logs_cut(order_id: i64, qty: i64, seq_no: i64) -> Vec<String> {
    const ROUTER: &str = "proVF4pMXVaYqmy4NjniPh4pqKNfMmsihgd4wdkCX3u";
    const NEXT_LEG: &str = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA";
    let head = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        side: 1,
        instr_id: InstrId(0),
        seq_no,
        ..Default::default()
    };
    let fill = |client: u32, order_id: i64, qty: i64, price: i64, rebates: i64, after: i64| {
        SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            side: 0,
            client_id: VenueClientId(client),
            order_id,
            qty,
            price,
            rebates,
            seq_no: seq_no + after,
            ..Default::default()
        }
    };
    let theirs = fill(13, order_id - 33, 2_018_477_000, PX_RAW, 1_393, 1);
    let ours = fill(65, order_id, qty, PX_RAW, REBATE_RAW, 2);
    let pool = fill(0, 0, 294_614_648, 76_717_345_678, 0, 3);
    let fees = SpotFeesReport {
        tag: log_type::SPOT_FEES,
        fees: 450,
        seq_no: seq_no + 4,
        ..Default::default()
    };
    let mut venue = program_data_lines(&[
        bytemuck::bytes_of(&head),
        bytemuck::bytes_of(&theirs),
        bytemuck::bytes_of(&ours),
        bytemuck::bytes_of(&pool),
        bytemuck::bytes_of(&fees),
    ]);
    venue[0] = format!("Program {PROGRAM_ID} invoke [2]");
    let mut logs = vec![format!("Program {ROUTER} invoke [1]")];
    logs.extend(venue);
    logs.extend([
        format!("Program {NEXT_LEG} invoke [2]"),
        "Program log: Instruction: Swap".to_owned(),
        LOG_TRUNCATED.to_owned(),
    ]);
    logs
}

// ── The node ──

/// Another venue's execution client, whose `connect` takes `connect`: what
/// keeps a node's connect phase open while this crate's client, connected,
/// runs its tasks.
struct SlowPeer {
    connect: Duration,
    connected: bool,
}

#[async_trait::async_trait(?Send)]
impl ExecutionClient for SlowPeer {
    fn is_connected(&self) -> bool {
        self.connected
    }

    fn client_id(&self) -> ClientId {
        ClientId::from("SLOW")
    }

    fn account_id(&self) -> AccountId {
        AccountId::from("SLOW-001")
    }

    fn venue(&self) -> NtVenue {
        NtVenue::from("SLOW")
    }

    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }

    fn get_account(&self) -> Option<AccountAny> {
        None
    }

    fn generate_account_state(
        &self,
        _balances: Vec<AccountBalance>,
        _margins: Vec<MarginBalance>,
        _reported: bool,
        _ts_event: UnixNanos,
        _info: Option<Params>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        tokio::time::sleep(self.connect).await;
        self.connected = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }
}

#[derive(Debug)]
struct SlowPeerFactory(Duration);

#[derive(Debug)]
struct SlowPeerConfig;

impl ClientConfig for SlowPeerConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ExecutionClientFactory for SlowPeerFactory {
    fn create(
        &self,
        _trader_id: TraderId,
        _name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        Ok(Box::new(SlowPeer {
            connect: self.0,
            connected: false,
        }))
    }

    fn name(&self) -> &str {
        "SLOW"
    }

    fn config_type(&self) -> &str {
        "SlowPeerConfig"
    }
}

/// What the strategy does with its one order, `CID`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    /// Submits nothing.
    Watch,
    /// Rests it when the strategy starts.
    Rest,
    /// Rests it, and cancels it once it is accepted.
    RestThenCancel,
    /// Rests it, and cancels it at its first fill.
    RestCancelAtFill,
}

/// What the strategy noted, in order: `started`, and at each fill of `CID`
/// the node's order as its cache held it then.
type Notes = Rc<RefCell<Vec<String>>>;

struct Rester {
    core: StrategyCore,
    instrument_id: InstrumentId,
    plan: Plan,
    notes: Notes,
}

impl Rester {
    fn cancel(&mut self) {
        if let Err(e) = self.cancel_order(ClientOrderId::from(CID), None, None) {
            self.notes.borrow_mut().push(format!("cancel: {e:#}"));
        }
    }
}

nautilus_strategy!(Rester, {
    fn on_order_accepted(&mut self, event: OrderAccepted) {
        if self.plan == Plan::RestThenCancel && event.client_order_id == ClientOrderId::from(CID) {
            self.cancel();
        }
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        if event.client_order_id != ClientOrderId::from(CID) {
            return;
        }
        let held = self
            .cache()
            .order(&event.client_order_id)
            .map(|o| format!("{} {}", o.status(), o.filled_qty()));
        self.notes.borrow_mut().extend(held);
        if self.plan == Plan::RestCancelAtFill {
            self.cancel();
        }
    }
});

impl fmt::Debug for Rester {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rester")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

impl DataActor for Rester {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.notes.borrow_mut().push("started".to_owned());
        if self.plan == Plan::Watch {
            return Ok(());
        }
        let order = self.order().limit(
            self.instrument_id,
            OrderSide::Buy,
            Quantity::from(QTY),
            Price::from(PX),
            Some(TimeInForce::Gtc),
            None,
            Some(false),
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
}

/// What a `Requoter` does: it rests each of `orders`, `(client order id,
/// side, price)`, a LIMIT GTC of `QTY_RQ`; once every one is accepted, one
/// requote of them at `to`, a price per order in that order
/// (`modify_order` for one order, `modify_orders` for more); at a modify's
/// rejection, one requote at `again`, when it names prices. When `then`
/// names prices: once every order is updated, one more requote at `then`;
/// once every order is updated again, one `cancel_all_orders`.
#[derive(Clone, Debug)]
struct Requote {
    orders: Vec<(&'static str, OrderSide, &'static str)>,
    to: Vec<&'static str>,
    again: Vec<&'static str>,
    then: Vec<&'static str>,
}

/// A strategy that rests bids and requotes them (spec §1.9 Replace).
struct Requoter {
    core: StrategyCore,
    instrument_id: InstrumentId,
    plan: Requote,
    accepted: usize,
    updated: usize,
    notes: Notes,
}

impl Requoter {
    fn requote(&mut self, prices: &[&str]) {
        let to: Vec<(ClientOrderId, Price)> = self
            .plan
            .orders
            .iter()
            .zip(prices)
            .map(|((cid, ..), px)| (ClientOrderId::from(*cid), Price::from(*px)))
            .collect();
        let sent = match to[..] {
            [(cid, px)] => self.modify_order(cid, None, Some(px), None, None, None),
            _ => {
                let updates = to.into_iter().map(|(cid, px)| (cid, None, Some(px), None));
                self.modify_orders(updates.collect(), None, None)
            }
        };
        if let Err(e) = sent {
            self.notes.borrow_mut().push(format!("requote: {e:#}"));
        }
    }
}

nautilus_strategy!(Requoter, {
    fn on_order_accepted(&mut self, _event: OrderAccepted) {
        self.accepted += 1;
        if self.accepted == self.plan.orders.len() {
            let to = self.plan.to.clone();
            self.requote(&to);
        }
    }

    fn on_order_modify_rejected(&mut self, _event: OrderModifyRejected) {
        let again = std::mem::take(&mut self.plan.again);
        if !again.is_empty() {
            self.requote(&again);
        }
    }

    fn on_order_updated(&mut self, _event: OrderUpdated) {
        self.updated += 1;
        let n = self.plan.orders.len();
        if self.plan.then.is_empty() {
            return;
        }
        if self.updated == n {
            let then = self.plan.then.clone();
            self.requote(&then);
        } else if self.updated == 2 * n {
            let instrument_id = self.instrument_id;
            if let Err(e) = self.cancel_all_orders(instrument_id, None, None, false, None) {
                self.notes
                    .borrow_mut()
                    .push(format!("cancel_all_orders: {e:#}"));
            }
        }
    }
});

impl fmt::Debug for Requoter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Requoter")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

impl DataActor for Requoter {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.notes.borrow_mut().push("started".to_owned());
        for (cid, side, px) in self.plan.orders.clone() {
            let order = self.order().limit(
                self.instrument_id,
                side,
                Quantity::from(QTY_RQ),
                Price::from(px),
                Some(TimeInForce::Gtc),
                None,
                Some(false),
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
            self.submit_order(order, None, None, None)?;
        }
        Ok(())
    }
}

/// The first ladder a `Lister` sends, then the second: `(client order id,
/// side, price)` each, a post-only LIMIT GTC of `QTY_LIST`.
type Ladder = [(&'static str, OrderSide, &'static str); 4];

const LADDER_A: Ladder = [
    ("LA-B1", OrderSide::Buy, "54.555000000"),
    ("LA-B2", OrderSide::Buy, "54.445000000"),
    ("LA-A1", OrderSide::Sell, "55.665000000"),
    ("LA-A2", OrderSide::Sell, "55.775000000"),
];

const LADDER_B: Ladder = [
    ("LB-B1", OrderSide::Buy, "54.550000000"),
    ("LB-B2", OrderSide::Buy, "54.440000000"),
    ("LB-A1", OrderSide::Sell, "55.660000000"),
    ("LB-A2", OrderSide::Sell, "55.770000000"),
];

const QTY_LIST: &str = "0.020000000";
const QTY_LIST_RAW: i64 = 20_000_000;

/// A strategy that rests `LADDER_A` with one mass replace, then, once its
/// four orders are accepted, replaces it with `LADDER_B` the same way
/// (spec §1.9 Mass replace).
struct Lister {
    core: StrategyCore,
    instrument_id: InstrumentId,
    accepted: usize,
    notes: Notes,
}

impl Lister {
    fn list(&mut self, ladder: &Ladder) -> anyhow::Result<()> {
        let orders: Vec<OrderAny> = ladder
            .iter()
            .map(|(cid, side, px)| {
                self.order().limit(
                    self.instrument_id,
                    *side,
                    Quantity::from(QTY_LIST),
                    Price::from(*px),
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
                    Some(ClientOrderId::from(*cid)),
                )
            })
            .collect();
        let params = serde_json::from_value(serde_json::json!({"deriverse_mass_replace": true}))?;
        self.submit_order_list(orders, None, None, Some(params))
    }
}

nautilus_strategy!(Lister, {
    fn on_order_accepted(&mut self, _event: OrderAccepted) {
        self.accepted += 1;
        if self.accepted == LADDER_A.len() {
            if let Err(e) = self.list(&LADDER_B) {
                self.notes.borrow_mut().push(format!("list: {e:#}"));
            }
        }
    }
});

impl fmt::Debug for Lister {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lister")
            .field("accepted", &self.accepted)
            .finish_non_exhaustive()
    }
}

impl DataActor for Lister {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.notes.borrow_mut().push("started".to_owned());
        self.list(&LADDER_A)
    }
}

/// What a test builds its node from.
struct Setup {
    exec_engine: LiveExecutionEngineConfig,
    /// The wallet's resting orders on instrument 0 when the node starts
    /// (slot 900, sequence head 5 000).
    on_chain: Vec<Resting>,
    /// The confirm scripts of the client's sends, in order.
    sends: Vec<SendScript>,
    plan: Plan,
    /// Another venue's client beside ours, whose `connect` takes this long.
    slow_peer: Option<Duration>,
    /// `CID` as a persistent cache restores it: accepted under instrument
    /// 0's venue order id of this order id, nothing filled.
    restored: Option<i64>,
    /// A `Requoter` in the `Rester`'s place.
    requote: Option<Requote>,
    /// A `Lister` in the `Rester`'s place.
    lister: bool,
    /// The tokens of the wallet's orders row on instrument 0 when the node
    /// starts (the row kept), in place of none.
    holding: Option<common::RowTokens>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            exec_engine: LiveExecutionEngineConfig::default(),
            on_chain: Vec::new(),
            sends: Vec::new(),
            plan: Plan::Watch,
            slow_peer: None,
            restored: None,
            requote: None,
            lister: false,
            holding: None,
        }
    }
}

/// A node ready to run, and what a test reads it by.
struct Staged {
    node: LiveNode,
    venue: Venue,
    seen: Seen,
    notes: Notes,
    cache: Rc<RefCell<Cache>>,
}

/// A node around the client over a scripted venue whose wallet holds 12.34
/// USDC, and an orders row on instrument 0 while `on_chain` holds an order,
/// with instrument 0 cached and the strategy added.
async fn stage(setup: Setup) -> Staged {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let dir = resolve_directory(
        &ScriptedRpc::mainnet(),
        &Pubkey::from_str(PROGRAM_ID).expect("program id"),
        PROGRAM_VERSION,
    )
    .await
    .expect("offline directory");
    let ctx = VenueContext::new(dir, signer_pubkey(&signing_key()));
    let venue = Venue {
        rpc: rpc.clone(),
        feed: HintFeed::default(),
        primary: ctx.client_primary.to_string(),
    };
    match setup.holding {
        Some(tokens) => {
            let primary = &venue.primary;
            script_order_state_holding(&rpc, primary, 900, 5_000, &setup.on_chain, tokens);
        }
        None => venue.rests(900, 5_000, &setup.on_chain),
    }
    rpc.set_send_scripts(setup.sends);

    let factory = HintedFactory {
        rpc,
        feed: venue.feed.clone(),
    };
    let mut builder = LiveNode::builder(trader_id(), Environment::Live)
        .expect("builder")
        .with_exec_engine_config(setup.exec_engine)
        .add_exec_client(
            None,
            Box::new(factory),
            Box::new(DeriverseExecClientConfig::default()),
        )
        .expect("execution client");
    if let Some(connect) = setup.slow_peer {
        builder = builder
            .add_exec_client(
                None,
                Box::new(SlowPeerFactory(connect)),
                Box::new(SlowPeerConfig),
            )
            .expect("slow peer");
    }
    let mut node = builder.build().expect("node");
    let (instrument_id, instrument) =
        instrument_from_meta(&ctx.dir.instruments[&0], &ctx.dir, UnixNanos::default())
            .expect("spot instrument");
    let cache = node.kernel().cache();
    cache
        .borrow_mut()
        .add_instrument(instrument)
        .expect("cache instrument");
    if let Some(order_id) = setup.restored {
        restore(&cache, instrument_id, order_id);
    }
    let notes = Notes::default();
    let core = StrategyCore::new(StrategyConfig {
        strategy_id: Some(StrategyId::from(STRATEGY)),
        ..Default::default()
    });
    match setup.requote {
        _ if setup.lister => node.add_strategy(Lister {
            core,
            instrument_id,
            accepted: 0,
            notes: notes.clone(),
        }),
        Some(plan) => node.add_strategy(Requoter {
            core,
            instrument_id,
            plan,
            accepted: 0,
            updated: 0,
            notes: notes.clone(),
        }),
        None => node.add_strategy(Rester {
            core,
            instrument_id,
            plan: setup.plan,
            notes: notes.clone(),
        }),
    }
    .expect("strategy");

    let seen = Seen::default();
    let log = seen.clone();
    msgbus::subscribe_order_events(
        "events.order.*".into(),
        TypedHandler::from(move |e: &OrderEventAny| log.borrow_mut().push(e.clone())),
        None,
    );
    Staged {
        node,
        venue,
        seen,
        notes,
        cache,
    }
}

/// Put `CID` in `cache` as a persistent cache restores an order that rests:
/// the strategy's LIMIT GTC BUY of `QTY` at `PX`, submitted and accepted
/// under instrument 0's venue order id of `order_id`.
fn restore(cache: &Rc<RefCell<Cache>>, instrument_id: InstrumentId, order_id: i64) {
    let ts = UnixNanos::default();
    let order = OrderAny::Limit(LimitOrder::new(
        trader_id(),
        StrategyId::from(STRATEGY),
        instrument_id,
        ClientOrderId::from(CID),
        OrderSide::Buy,
        Quantity::from(QTY),
        Price::from(PX),
        TimeInForce::Gtc,
        None,
        false,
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
        ts,
    ));
    let mut c = cache.borrow_mut();
    c.add_order(
        order.clone(),
        None,
        Some(ClientId::from("DERIVERSE")),
        false,
    )
    .expect("cache order");
    c.update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
        trader_id(),
        order.strategy_id(),
        instrument_id,
        order.client_order_id(),
        account_id(),
        UUID4::new(),
        ts,
        ts,
    )))
    .expect("submitted");
    c.update_order(&OrderEventAny::Accepted(OrderAccepted::new(
        trader_id(),
        order.strategy_id(),
        instrument_id,
        order.client_order_id(),
        venue_order_id((0, order_id)),
        account_id(),
        UUID4::new(),
        ts,
        ts,
        false,
    )))
    .expect("accepted");
}

// ── What a test reads ──

/// `(trade_id, last_qty, last_px, liquidity_side, commission,
/// reconciliation)` of one `OrderFilled`, as displayed: `reconciliation` is
/// set on a fill the node inferred from a status report.
type FillShown = (String, String, String, LiquiditySide, String, bool);

fn fills(seen: &Seen, cid: &str) -> Vec<FillShown> {
    let shown = |f: &OrderFilled| {
        (
            f.trade_id.to_string(),
            f.last_qty.to_string(),
            f.last_px.to_string(),
            f.liquidity_side,
            f.commission.map(|c| c.to_string()).unwrap_or_default(),
            f.reconciliation,
        )
    };
    fills_of(seen, cid).iter().map(shown).collect()
}

/// A maker fill the client reported from its own line.
fn maker(trade_id: &str, qty: &str, px: &str) -> FillShown {
    (
        trade_id.to_owned(),
        qty.to_owned(),
        px.to_owned(),
        LiquiditySide::Maker,
        REBATE.to_owned(),
        false,
    )
}

/// `(client_order_id, strategy_id, venue_order_id, status, quantity,
/// filled_qty)` of one order of the node's cache, as displayed.
type Held = (String, String, String, OrderStatus, String, String);

fn held_as(
    cid: &str,
    strategy: &str,
    order_id: i64,
    status: OrderStatus,
    quantity: &str,
    filled: &str,
) -> Held {
    (
        cid.to_owned(),
        strategy.to_owned(),
        format!("0-{order_id}"),
        status,
        quantity.to_owned(),
        filled.to_owned(),
    )
}

/// Every order the node's cache holds, by client order id.
fn held(cache: &Rc<RefCell<Cache>>) -> Vec<Held> {
    let cache = cache.borrow();
    let mut orders: Vec<Held> = cache
        .orders(None, None, None, None, None)
        .iter()
        .map(|o| {
            (
                o.client_order_id().to_string(),
                o.strategy_id().to_string(),
                o.venue_order_id()
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                o.status(),
                o.quantity().to_string(),
                o.filled_qty().to_string(),
            )
        })
        .collect();
    orders.sort();
    orders
}

/// The node's order under `cid`: `(status, filled_qty)`.
fn order_of(cache: &Rc<RefCell<Cache>>, cid: &str) -> Option<(OrderStatus, String)> {
    let cache = cache.borrow();
    let order = cache.order(&ClientOrderId::from(cid))?;
    Some((order.status(), order.filled_qty().to_string()))
}

/// The quantity of each position the node holds open.
fn positions(cache: &Rc<RefCell<Cache>>) -> Vec<String> {
    let cache = cache.borrow();
    let open = cache.positions_open(None, None, None, None, None);
    open.iter().map(|p| p.quantity.to_string()).collect()
}

fn started(notes: &Notes) -> bool {
    notes.borrow().iter().any(|n| n == "started")
}

// ── Spec §1.9: an order this node's strategy rests ──

/// Spec §1.9 Submit, Apply (the first, fourth and fifth rows), Hint: a
/// `LIMIT` + `GTC` order rests, another trader's transaction fills part of
/// it, and its strategy cancels what is left. The node holds the order
/// `ACCEPTED` under its venue order id; after the fill's notification,
/// `PARTIALLY_FILLED` with exactly the fill's quantity, by one `OrderFilled`:
/// maker, the trade id `{instr}-{seq_no}-M`, the rebate as a negative
/// commission; after the cancel, `CANCELED` with that quantity filled.
#[tokio::test(start_paused = true)]
async fn a_resting_order_is_filled_as_maker_by_its_hint_and_then_canceled() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::RestCancelAtFill,
        sends: vec![
            SendScript::confirmed(905, resting_logs(700, 5_000)),
            SendScript::confirmed(925, cancel_logs(700, 70_000_000, 5_005)),
        ],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;

    let accepted = RefCell::new(None);
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        *accepted.borrow_mut() = order_of(&cache, CID);
        venue.rests(910, 5_002, &[(700, 0, QTY_RAW, PX_RAW)]);
        // Another trader's swap fills 0.03 of the order.
        let swap = swap_logs(700, PX_RAW, 30_000_000, 5_002);
        venue.lands("SWAP", 915, &swap);
        venue.rests(920, 5_005, &[(700, 0, 70_000_000, PX_RAW)]);
        venue.hints("SWAP", 915, &swap);
        // The strategy cancels at the fill; the cancel takes the order off.
        until(|| kinds(&seen, CID).contains(&"Canceled")).await;
        venue.rests(930, 5_006, &[]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        accepted.into_inner(),
        Some((OrderStatus::Accepted, "0.000000000".to_owned()))
    );
    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "Filled",
            "PendingCancel",
            "Canceled"
        ]
    );
    assert_eq!(fills(&seen, CID), [maker("0-5003-M", "0.030000000", PX)]);
    // What the node held of the order when its strategy heard of the fill.
    assert_eq!(*notes.borrow(), ["started", "PARTIALLY_FILLED 0.030000000"]);
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::Canceled,
            QTY,
            "0.030000000"
        )]
    );
    assert_eq!(positions(&cache), ["0.030000000"]);
    assert_eq!(venue.reads_of("SWAP"), 0, "taken from its notification");
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Read, Settle, Scan, with no hint, on an instrument `connect`
/// read no order state of: the wallet rests nothing there and its
/// ClientPrimary holds no `SpotOrders` row for it. The order rests, and
/// another trader's swap fills all of it two slots later, before the first
/// order-state read; its notification never comes. The read then holds no
/// order and the table holds the entry: the scan of the instrument's
/// signature page, which lists the swap, applies it, and its line is the
/// order's one maker `OrderFilled`. The node holds the order `FILLED`.
#[tokio::test(start_paused = true)]
async fn a_whole_fill_no_hint_named_on_an_instrument_connect_did_not_read_is_one_order_filled() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let swap = swap_logs(700, PX_RAW, QTY_RAW, 5_002);
        venue.lands("SWAP", 907, &swap);
        let page = vec![("SWAP".to_owned(), 907, None)];
        venue.rpc.set_signatures(&instr0_pubkey(), page);
        venue.rests(910, 5_005, &[]);
        tokio::time::sleep(2 * TWO_PASSES).await;
    })
    .await;

    let scans = venue.rpc.calls(Method::GetSignaturesForAddress);
    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled"],
        "signature pages read: {scans}, reads of the swap: {}",
        venue.reads_of("SWAP")
    );
    assert_eq!(fills(&seen, CID), [maker("0-5003-M", QTY, PX)]);
    assert_eq!(
        held(&cache),
        [held_as(CID, STRATEGY, 700, OrderStatus::Filled, QTY, QTY)]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Apply, Hint, Settle: another trader's routed swap fills the
/// order whole, and the runtime's cap on log bytes cuts the swap's logs after
/// the venue program's invocation has closed, so the fill's line stands
/// before `Log truncated`. As on mainnet on 2026-12-09 (transaction
/// `2vEEPXtx…`, slot 479 556 617, an ask of 0.02 WSOL at 61.96): the order
/// rests and a read finds it, its crncy locked in the row; the swap's
/// notification names the signature, the client reads the transaction, the
/// scan's page lists it, and the next read holds no order, the row's tokens
/// moved by the fill (the crncy out of `in_orders_crncy_tokens`, the WSOL and
/// the rebate into `avail_*`, no own transaction having followed). The node
/// holds the order `FILLED` for its quantity, by the line's one maker
/// `OrderFilled` at the order's price.
#[tokio::test(start_paused = true)]
async fn a_whole_fill_in_a_swap_whose_logs_are_cut_after_its_line_is_one_order_filled() {
    /// 0.1 WSOL at 76.72, in raw USDC.
    const LOCKED_RAW: i64 = 7_672_000;
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let resting = [(700, 0, QTY_RAW, PX_RAW)];
        let (rpc, primary) = (&venue.rpc, &venue.primary);
        script_order_state_holding(rpc, primary, 910, 5_002, &resting, [0, 0, 0, LOCKED_RAW]);
        tokio::time::sleep(TWO_PASSES).await;
        let swap = routed_swap_logs_cut(700, QTY_RAW, 5_002);
        venue.lands("SWAP", 915, &swap);
        rpc.set_signatures(&instr0_pubkey(), vec![("SWAP".to_owned(), 915, None)]);
        script_order_state_holding(rpc, primary, 920, 5_007, &[], [QTY_RAW, REBATE_RAW, 0, 0]);
        venue.hints("SWAP", 915, &swap);
        tokio::time::sleep(2 * TWO_PASSES).await;
    })
    .await;

    assert_eq!(venue.reads_of("SWAP"), 1, "the client read the swap");
    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    assert_eq!(fills(&seen, CID), [maker("0-5004-M", QTY, PX)]);
    assert_eq!(
        held(&cache),
        [held_as(CID, STRATEGY, 700, OrderStatus::Filled, QTY, QTY)]
    );
    ran.expect("node run");
    node.dispose();
}

/// The same swap with no notification (spec §1.9 Settle, Scan): the read
/// after it holds no order, and the scan of the instrument's signature page,
/// which lists it, reads and applies it. The node holds the order `FILLED`
/// by the line's one maker `OrderFilled`.
#[tokio::test(start_paused = true)]
async fn a_whole_fill_in_a_swap_whose_logs_are_cut_after_its_line_is_found_by_the_scan() {
    /// 0.1 WSOL at 76.72, in raw USDC.
    const LOCKED_RAW: i64 = 7_672_000;
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let resting = [(700, 0, QTY_RAW, PX_RAW)];
        let (rpc, primary) = (&venue.rpc, &venue.primary);
        script_order_state_holding(rpc, primary, 910, 5_002, &resting, [0, 0, 0, LOCKED_RAW]);
        tokio::time::sleep(TWO_PASSES).await;
        let swap = routed_swap_logs_cut(700, QTY_RAW, 5_002);
        venue.lands("SWAP", 915, &swap);
        rpc.set_signatures(&instr0_pubkey(), vec![("SWAP".to_owned(), 915, None)]);
        script_order_state_holding(rpc, primary, 920, 5_007, &[], [QTY_RAW, REBATE_RAW, 0, 0]);
        tokio::time::sleep(2 * TWO_PASSES).await;
    })
    .await;

    assert_eq!(venue.reads_of("SWAP"), 1, "the scan read the swap");
    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    assert_eq!(fills(&seen, CID), [maker("0-5004-M", QTY, PX)]);
    assert_eq!(
        held(&cache),
        [held_as(CID, STRATEGY, 700, OrderStatus::Filled, QTY, QTY)]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Hint, Apply: another trader's swap fills the order whole in the
/// slot of its submit, and the swap's notification reaches the client before
/// the submit's own poll has applied the submit. The swap's line names no
/// entry while the instrument has an open submit: the client keeps the
/// transaction. The poll applies the submit, and the kept transaction is
/// applied after it: the node holds the order `FILLED` by the line's one
/// maker `OrderFilled`, with its trade id and rebate, before the first
/// order-state interval has passed, with no order-state read and no
/// signature page read.
#[tokio::test(start_paused = true)]
async fn a_whole_fill_hinted_before_its_submit_is_applied_is_one_order_filled_after_the_accept() {
    let _one_node = ONE_NODE.lock().await;
    // The submit's poll sees it confirmed at its fourth status read.
    let mut late = SendScript::confirmed(905, resting_logs(700, 5_000));
    late.status = Seq::of([None, None, None, Some(confirmed_status(905, None))]);
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![late],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let interval =
        Duration::from_secs(DeriverseExecClientConfig::default().order_state_interval_secs);
    let at_fill = RefCell::new(None);
    let ran = play(&mut node, async {
        until(|| venue.rpc.sent().len() == 1).await;
        let sent_at = tokio::time::Instant::now();
        let swap = swap_logs(700, PX_RAW, QTY_RAW, 5_002);
        venue.lands("SWAP", 905, &swap);
        venue.hints("SWAP", 905, &swap);
        until(|| kinds(&seen, CID).contains(&"Filled")).await;
        *at_fill.borrow_mut() = Some((
            sent_at.elapsed(),
            venue.rpc.order_state_reads(),
            venue.rpc.calls(Method::GetSignaturesForAddress),
        ));
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    assert_eq!(fills(&seen, CID), [maker("0-5003-M", QTY, PX)]);
    let (elapsed, order_state_reads, scans) = at_fill.into_inner().expect("filled");
    assert!(elapsed < interval, "filled {elapsed:?} after the send");
    assert_eq!((order_state_reads, scans), (0, 0));
    assert_eq!(
        held(&cache),
        [held_as(CID, STRATEGY, 700, OrderStatus::Filled, QTY, QTY)]
    );
    assert_eq!(venue.reads_of("SWAP"), 0, "taken from its notification");
    assert_eq!(venue.rpc.calls(Method::GetSignaturesForAddress), 0);
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Settle, Hint: one order-state reply that is not of one moment.
/// The order rests, its `N` at 5 001; the next reply's instrument header is
/// past it (head 5 002) and its order accounts do not hold it. The read is
/// dropped, and the client keeps the entry. Another trader's swap then
/// fills 0.03 of the order and its notification is fed: one maker
/// `OrderFilled`, and the strategy cancels at the fill; the client sends the
/// cancel, which takes the order off. No cancel is denied. The node holds
/// the order `PARTIALLY_FILLED` at the fill and `CANCELED` with 0.03 filled
/// at the end. The read after the dropped one holds the order and agrees.
#[tokio::test(start_paused = true)]
async fn a_torn_read_leaves_the_order_open_and_its_fill_and_cancel_reach_the_node() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::RestCancelAtFill,
        sends: vec![
            SendScript::confirmed(905, resting_logs(700, 5_000)),
            SendScript::confirmed(925, cancel_logs(700, 70_000_000, 5_005)),
        ],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let reads = venue.rpc.order_state_reads();
        let (rpc, primary) = (&venue.rpc, &venue.primary);
        // The torn reply: the header past the order's `N`, no order.
        script_order_state_holding(rpc, primary, 906, 5_002, &[], [0; 4]);
        until(|| venue.rpc.order_state_reads() > reads).await;
        // The replies after it hold the order whole.
        venue.rests(908, 5_002, &[(700, 0, QTY_RAW, PX_RAW)]);
        // The torn read is settled.
        until(|| venue.rpc.calls(Method::GetSignaturesForAddress) == 1).await;
        let swap = swap_logs(700, PX_RAW, 30_000_000, 5_002);
        venue.lands("SWAP", 915, &swap);
        venue.hints("SWAP", 915, &swap);
        until(|| kinds(&seen, CID).contains(&"Canceled")).await;
        venue.rests(930, 5_006, &[]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "Filled",
            "PendingCancel",
            "Canceled"
        ]
    );
    assert_eq!(fills(&seen, CID), [maker("0-5003-M", "0.030000000", PX)]);
    assert_eq!(*notes.borrow(), ["started", "PARTIALLY_FILLED 0.030000000"]);
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::Canceled,
            QTY,
            "0.030000000"
        )]
    );
    assert_eq!(positions(&cache), ["0.030000000"]);
    assert_eq!(venue.rpc.sent().len(), 2, "the cancel was sent");
    assert_eq!(venue.reads_of("SWAP"), 0, "taken from its notification");
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Re-base, the first bullet, inside a node: replies whose order
/// accounts are newer than their instrument header. The order rests, and
/// another trader's swap fills 0.04 of it, hinted: one `OrderFilled`,
/// maker. The next replies' header is not past the fill's line (head 5 002,
/// the line 5 003) and their order accounts hold what the fill left; the
/// replies after them are of one moment, past the line. The node holds the
/// order `PARTIALLY_FILLED` with that one fill, and no fill it inferred.
#[tokio::test(start_paused = true)]
async fn a_read_whose_order_accounts_are_past_its_header_books_no_second_fill() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let swap = swap_logs(700, PX_RAW, 40_000_000, 5_002);
        venue.lands("SWAP", 907, &swap);
        venue.hints("SWAP", 907, &swap);
        until(|| kinds(&seen, CID).contains(&"Filled")).await;
        venue.rests(908, 5_002, &[(700, 0, 60_000_000, PX_RAW)]);
        tokio::time::sleep(TWO_PASSES).await;
        venue.rests(920, 5_005, &[(700, 0, 60_000_000, PX_RAW)]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    assert_eq!(fills(&seen, CID), [maker("0-5003-M", "0.040000000", PX)]);
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::PartiallyFilled,
            QTY,
            "0.040000000"
        )]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Re-base, the first bullet, inside a node: a read that, less the
/// fills applied past its head, leaves nothing of the order. As on mainnet on
/// 2026-12-12 (slot 480 777 622, an ask of 0.15 WSOL): the order rests; a
/// fill of 0.03 of it is in no transaction the client reads (none is staged
/// here: only the read below shows it); another trader's swap then fills
/// the 0.07 left, hinted: one `OrderFilled`, maker, and the client's table
/// still holds 0.03 of the order. The next read is of the moment before
/// that swap (head 5 005, its line 5 006) and holds 0.07 of the order. The
/// re-base takes the entry off and sends the order's status
/// report, `FILLED`: the node infers the 0.03 as one fill at the order's
/// price and holds the order `FILLED`. The read after it holds no order and
/// agrees.
#[tokio::test(start_paused = true)]
async fn a_read_that_leaves_nothing_of_an_order_past_its_head_closes_it_filled() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let swap = swap_logs(700, PX_RAW, 70_000_000, 5_005);
        venue.lands("SWAP", 907, &swap);
        venue.hints("SWAP", 907, &swap);
        until(|| kinds(&seen, CID).contains(&"Filled")).await;
        venue.rests(906, 5_005, &[(700, 0, 70_000_000, PX_RAW)]);
        tokio::time::sleep(TWO_PASSES).await;
        venue.rests(920, 5_007, &[]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled", "Filled"]
    );
    let booked = fills(&seen, CID);
    assert_eq!(booked[0], maker("0-5006-M", "0.070000000", PX));
    assert_eq!(
        sized(&booked),
        [("0.070000000", false), ("0.030000000", true)]
    );
    assert_eq!(booked[1].2, booked[0].2, "at the order's price");
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::Filled,
            QTY,
            "0.100000000"
        )]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Re-base, the second bullet, the count, inside a node. As on
/// mainnet on 2026-12-13 (slot 480 820 965, an ask of 0.15 WSOL): the order
/// rests, and a read finds it, the venue counting 7 filled orders of the
/// client. Another trader's swap then fills it whole, in no transaction the
/// client reads a line of ours in (none is staged here: only the reads show
/// it). The reads after it hold no order; the instrument's row is kept and
/// counts one filled order, the header still 7. The first such read is
/// dropped and marks the instrument; the second is re-based on: the count is
/// ahead of the client's by the one entry the read lacks, so the entry goes
/// with the order's status report, `FILLED`. The node infers one fill of the
/// order's whole quantity at its price and holds the order `FILLED`.
#[tokio::test(start_paused = true)]
async fn an_order_the_reads_lack_is_closed_filled_when_the_venue_counts_it_filled() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        venue.rests_counting(906, 5_002, &[(700, 0, QTY_RAW, PX_RAW)], (7, 0));
        tokio::time::sleep(TWO_PASSES).await;
        venue.rests_counting(910, 5_005, &[], (7, 1));
        tokio::time::sleep(TWO_PASSES).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    let booked = fills(&seen, CID);
    assert_eq!(sized(&booked), [("0.100000000", true)]);
    assert_eq!(booked[0].2, PX, "at the order's price");
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::Filled,
            QTY,
            "0.100000000"
        )]
    );
    ran.expect("node run");
    node.dispose();
}

/// What a node held, in the scripts below, of an order it holds closed when
/// a read with a stale order account holds it again.
struct Readopted {
    /// Every order of the node's cache once the re-base's report is sent.
    at_report: Vec<Held>,
    /// The same at the end, the reads after it holding no order.
    at_end: Vec<Held>,
    /// The kinds of every order event the node published, in order.
    kinds: Vec<&'static str>,
    /// The client's scans: one at the stale read, and one at each of the
    /// two reads after it that lack the entry it made.
    scans: u64,
}

/// The strategy's order rests, then leaves the book: by its cancel
/// (`fill = false`) or by another trader's swap that fills it whole, named
/// by its notification (`fill = true`). The node holds it `CANCELED` or
/// `FILLED`. A read of one moment past that leaving, which does not hold the
/// order, is settled: the journal names the order no more (spec §1.9
/// Settle). The read after it has a header past the leaving, and order
/// accounts that still hold the order whole, older than the read settled
/// before it (a stale order account): the table as of that head holds no
/// entry, no entry would go and no movement of the journal names the order,
/// so the re-base runs at once, makes the order an entry and sends its
/// `OrderStatusReport`, `ACCEPTED` (spec §1.9 Re-base). The reads after it
/// hold no order.
async fn stale_after_closing(fill: bool) -> Readopted {
    let _one_node = ONE_NODE.lock().await;
    let mut sends = vec![SendScript::confirmed(905, resting_logs(700, 5_000))];
    if !fill {
        sends.push(SendScript::confirmed(915, cancel_logs(700, QTY_RAW, 5_002)));
    }
    let setup = Setup {
        plan: Plan::Rest,
        sends,
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let at_report = RefCell::new(Vec::new());
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        let head = if fill { 5_005 } else { 5_003 };
        if fill {
            let swap = swap_logs(700, PX_RAW, QTY_RAW, 5_002);
            venue.lands("SWAP", 915, &swap);
            venue.hints("SWAP", 915, &swap);
            until(|| kinds(&seen, CID).contains(&"Filled")).await;
        } else {
            strategy_cancels();
            until(|| kinds(&seen, CID).contains(&"Canceled")).await;
        }
        // A read of one moment past the leaving, settled.
        let (rpc, primary) = (&venue.rpc, &venue.primary);
        let reads = rpc.order_state_reads();
        script_order_state_holding(rpc, primary, 916, head, &[], [0; 4]);
        until(|| rpc.order_state_reads() >= reads + 2).await;
        // The stale reply.
        venue.rests(920, head, &[(700, 0, QTY_RAW, PX_RAW)]);
        until(|| venue.rpc.calls(Method::GetSignaturesForAddress) == 1).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        *at_report.borrow_mut() = held(&cache);
        venue.rests(930, head, &[]);
        tokio::time::sleep(2 * TWO_PASSES).await;
    })
    .await;
    let kinds = seen.borrow().iter().map(kind).collect();
    let readopted = Readopted {
        at_report: at_report.into_inner(),
        at_end: held(&cache),
        kinds,
        scans: venue.rpc.calls(Method::GetSignaturesForAddress),
    };
    ran.expect("node run");
    node.dispose();
    readopted
}

/// Pinned, as NautilusTrader 0.69.0 does it: a re-base's `ACCEPTED` report
/// of an order the node holds `CANCELED` is ignored. No event, the order
/// stays `CANCELED` with nothing filled, and no other order is created; the
/// node logs nothing of it at `info` or above.
#[tokio::test(start_paused = true)]
async fn pinned_a_re_base_report_of_an_order_the_node_holds_canceled_is_ignored() {
    let node = stale_after_closing(false).await;
    assert_eq!(node.scans, 3, "the re-base made the order an entry");
    let canceled = unfilled(OrderStatus::Canceled);
    assert_eq!(node.at_report, canceled);
    assert_eq!(node.at_end, canceled);
    assert_eq!(
        node.kinds,
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingCancel",
            "Canceled"
        ]
    );
}

/// Pinned, as NautilusTrader 0.69.0 does it: a re-base's `ACCEPTED` report
/// of an order the node holds `FILLED` is ignored, with one node `warn`
/// (`Ignoring fill decrease without explicit void evidence for O-REST:
/// cached=0.100000000, venue=0.000000000`). No event, the order stays
/// `FILLED`, and no other order is created.
#[tokio::test(start_paused = true)]
async fn pinned_a_re_base_report_of_an_order_the_node_holds_filled_is_ignored() {
    let node = stale_after_closing(true).await;
    assert_eq!(node.scans, 3, "the re-base made the order an entry");
    let filled = [held_as(CID, STRATEGY, 700, OrderStatus::Filled, QTY, QTY)];
    assert_eq!(node.at_report, filled);
    assert_eq!(node.at_end, filled);
    assert_eq!(
        node.kinds,
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
}

/// KNOWN BAD, pinned as NautilusTrader 0.69.0 does it (spec §7, an event a
/// notification reported whose block is dropped): another trader's swap
/// fills 0.03 of the order, reported from its notification at 907; it never
/// lands there. The read past it holds the order whole: the re-base's
/// report, `ACCEPTED` with nothing filled, is below the 0.03 the node
/// booked, and the node keeps the order `PARTIALLY_FILLED` with 0.03, with
/// one node `warn` (`Ignoring fill decrease without explicit void evidence
/// for O-REST: cached=0.030000000, venue=0.000000000`). The
/// swap then lands at 925, its lines past that read's head: its
/// notification is a second `OrderFilled`, with the trade id of its own
/// line, and the node books it too: 0.06 filled where the venue filled
/// 0.03. The reads after it agree with the client's table.
#[tokio::test(start_paused = true)]
async fn pinned_a_fill_whose_block_is_dropped_and_that_lands_again_is_booked_twice() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let at_report = RefCell::new(Vec::new());
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        venue.hints("SWAP", 907, &swap_logs(700, PX_RAW, 30_000_000, 5_002));
        until(|| kinds(&seen, CID).contains(&"Filled")).await;
        // The block is dropped: the order rests whole past the swap's lines.
        venue.rests(910, 5_010, &[(700, 0, QTY_RAW, PX_RAW)]);
        tokio::time::sleep(TWO_PASSES).await;
        *at_report.borrow_mut() = held(&cache);
        // The swap lands at 925.
        let swap = swap_logs(700, PX_RAW, 30_000_000, 5_020);
        venue.lands("SWAP", 925, &swap);
        venue.rests(926, 5_023, &[(700, 0, 70_000_000, PX_RAW)]);
        venue.hints("SWAP", 925, &swap);
        until(|| fills_of(&seen, CID).len() == 2).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        ["Initialized", "Submitted", "Accepted", "Filled", "Filled"]
    );
    assert_eq!(
        fills(&seen, CID),
        [
            maker("0-5003-M", "0.030000000", PX),
            maker("0-5021-M", "0.030000000", PX)
        ]
    );
    let partly = |filled| {
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::PartiallyFilled,
            QTY,
            filled,
        )]
    };
    assert_eq!(at_report.into_inner(), partly("0.030000000"));
    assert_eq!(held(&cache), partly("0.060000000"));
    assert_eq!(venue.reads_of("SWAP"), 0, "taken from its notifications");
    ran.expect("node run");
    node.dispose();
}

/// Pinned, as NautilusTrader 0.69.0 does it (spec §7, an event a
/// notification reported whose block is dropped): the strategy's cancel is
/// reported from its notification at 906, and the node holds the order
/// `CANCELED`; it never lands there. The reads past it hold the order: the
/// re-base makes it an entry again and sends its report, `ACCEPTED`. The
/// cancel then lands at 915: the scan of the read that lacks the order
/// reads it and applies it, a second `OrderCanceled` of the order. The node
/// publishes no second event and keeps the order `CANCELED` with nothing
/// filled, and no other order is created.
#[tokio::test(start_paused = true)]
async fn pinned_a_cancel_whose_block_is_dropped_and_that_lands_again_leaves_the_order_canceled() {
    let _one_node = ONE_NODE.lock().await;
    let landed = cancel_logs(700, QTY_RAW, 5_011);
    let mut cancel = SendScript::confirmed(915, landed);
    cancel.status = Seq::of([None]);
    let setup = Setup {
        plan: Plan::RestThenCancel,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000)), cancel],
        holding: Some([0; 4]),
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    let signature = RefCell::new(String::new());
    let ran = play(&mut node, async {
        until(|| venue.rpc.sent().len() == 2).await;
        let sent = common::tx_signature(&venue.rpc.sent()[1]);
        venue.hints(&sent, 906, &cancel_logs(700, QTY_RAW, 5_004));
        until(|| kinds(&seen, CID).contains(&"Canceled")).await;
        // The block is dropped: the order rests past the cancel's line.
        venue.rests(910, 5_010, &[(700, 0, QTY_RAW, PX_RAW)]);
        tokio::time::sleep(2 * TWO_PASSES).await;
        // The cancel lands at 915.
        venue.rests(916, 5_012, &[]);
        let page = vec![(sent.clone(), 915, None)];
        venue.rpc.set_signatures(&instr0_pubkey(), page);
        until(|| venue.reads_of(&sent) == 1).await;
        tokio::time::sleep(TWO_PASSES).await;
        *signature.borrow_mut() = sent;
    })
    .await;

    assert_eq!(venue.reads_of(&signature.into_inner()), 1, "by the scan");
    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingCancel",
            "Canceled"
        ]
    );
    assert_eq!(held(&cache), unfilled(OrderStatus::Canceled));
    ran.expect("node run");
    node.dispose();
}

// ── Spec §1.9 Table, §2.4: an order the node has none for ──

/// What a node held of the wallet's order in the two scripts below: once
/// the order was known to the client, and at the end.
struct Outcome {
    at_first: Vec<Held>,
    at_end: Vec<Held>,
    /// The quantity of each position open at the end.
    positions: Vec<String>,
    seen: Seen,
    /// The `getTransaction` reads of the swap.
    swap_reads: usize,
    /// Whether the client applied the swap: the spec §1.8 read that follows
    /// an apply with an effect was made after its notification.
    applied: bool,
}

/// The wallet has bid 700 resting, 0.06 at `PX`, that the node's cache does
/// not hold: `connect` takes it as an entry. Once the node has started,
/// another trader's swap fills 0.01 of it and its notification is fed.
async fn found_at_connect(exec_engine: LiveExecutionEngineConfig) -> Outcome {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        exec_engine,
        on_chain: vec![(700, 0, 60_000_000, PX_RAW)],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;

    let at_first = RefCell::new(Vec::new());
    let applied = RefCell::new(false);
    let ran = play(&mut node, async {
        until(|| started(&notes)).await;
        *at_first.borrow_mut() = held(&cache);
        let swap = swap_logs(700, PX_RAW, 10_000_000, 5_000);
        venue.lands("SWAP", 905, &swap);
        venue.rests(910, 5_003, &[(700, 0, 50_000_000, PX_RAW)]);
        let reads = venue.rpc.account_state_calls().len();
        venue.hints("SWAP", 905, &swap);
        *applied.borrow_mut() = until(|| venue.rpc.account_state_calls().len() > reads).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;
    let outcome = Outcome {
        at_first: at_first.into_inner(),
        at_end: held(&cache),
        positions: positions(&cache),
        seen,
        swap_reads: venue.reads_of("SWAP"),
        applied: applied.into_inner(),
    };
    ran.expect("node run");
    node.dispose();
    outcome
}

/// The wallet rests nothing at `connect`. Once the node has started, bid
/// 705 of the wallet appears on chain, 0.04 at `ADOPTED_PX`: an order this
/// client did not place. The settling read's re-base makes it an entry and
/// sends its status report. Another trader's swap then fills 0.01 of it and
/// its notification is fed.
async fn adopted_by_a_re_base(exec_engine: LiveExecutionEngineConfig) -> Outcome {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        exec_engine,
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;

    let at_first = RefCell::new(Vec::new());
    let applied = RefCell::new(false);
    let ran = play(&mut node, async {
        until(|| started(&notes)).await;
        venue.rests(910, 5_002, &[(705, 0, 40_000_000, ADOPTED_PX_RAW)]);
        // The read differs from the table: the scan, then the re-base and
        // its report, which the node handles in its next turn.
        until(|| venue.rpc.calls(Method::GetSignaturesForAddress) == 1).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        *at_first.borrow_mut() = held(&cache);
        let swap = swap_logs(705, ADOPTED_PX_RAW, 10_000_000, 5_002);
        venue.lands("SWAP", 915, &swap);
        venue.rests(920, 5_005, &[(705, 0, 30_000_000, ADOPTED_PX_RAW)]);
        let reads = venue.rpc.account_state_calls().len();
        venue.hints("SWAP", 915, &swap);
        *applied.borrow_mut() = until(|| venue.rpc.account_state_calls().len() > reads).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;
    let outcome = Outcome {
        at_first: at_first.into_inner(),
        at_end: held(&cache),
        positions: positions(&cache),
        seen,
        swap_reads: venue.reads_of("SWAP"),
        applied: applied.into_inner(),
    };
    ran.expect("node run");
    node.dispose();
    outcome
}

const ADOPTED_PX_RAW: i64 = 76_000_000_000;
const ADOPTED_PX: &str = "76.000000000";

/// Spec §1.9 Read and Table, §2.4 `register_external_order`: the wallet has
/// an order resting that the node's cache does not hold. `connect` takes it
/// as an entry, the node's startup reconciliation creates one external
/// order from the client's status report (the venue order id as its client
/// order id, under no strategy) and registers it with the client. A maker
/// fill named by a notification afterwards is one `OrderFilled` of that
/// order, from the client's own line: the quantity is counted once.
#[tokio::test(start_paused = true)]
async fn an_order_found_at_connect_is_one_external_order_whose_fill_is_one_order_filled() {
    let node = found_at_connect(LiveExecutionEngineConfig::default()).await;
    let external =
        |status, filled| held_as("0-700", "EXTERNAL", 700, status, "0.060000000", filled);
    assert_eq!(
        node.at_first,
        [external(OrderStatus::Accepted, "0.000000000")]
    );
    assert_eq!(
        kinds(&node.seen, "0-700"),
        ["Initialized", "Accepted", "Filled"]
    );
    assert_eq!(
        fills(&node.seen, "0-700"),
        [maker("0-5001-M", "0.010000000", PX)]
    );
    assert_eq!(
        node.at_end,
        [external(OrderStatus::PartiallyFilled, "0.010000000")]
    );
    assert_eq!(node.positions, ["0.010000000"]);
    assert_eq!((node.swap_reads, node.applied), (0, true));
}

/// Spec §1.9 Re-base and Table, §2.4 `register_external_order`: an order of
/// the wallet appears on chain that this client did not place and the node
/// holds no order for. The settling read's re-base makes it an entry and
/// sends its status report; the node creates one external order from it, at
/// run time, and registers it with the client. The next maker fill is one
/// `OrderFilled` of that order: the quantity is counted once.
#[tokio::test(start_paused = true)]
async fn an_order_a_re_base_adopts_is_one_external_order_whose_fill_is_one_order_filled() {
    let node = adopted_by_a_re_base(LiveExecutionEngineConfig::default()).await;
    let external =
        |status, filled| held_as("0-705", "EXTERNAL", 705, status, "0.040000000", filled);
    assert_eq!(
        node.at_first,
        [external(OrderStatus::Accepted, "0.000000000")]
    );
    assert_eq!(
        kinds(&node.seen, "0-705"),
        ["Initialized", "Accepted", "Filled"]
    );
    assert_eq!(
        fills(&node.seen, "0-705"),
        [maker("0-5003-M", "0.010000000", ADOPTED_PX)]
    );
    assert_eq!(
        node.at_end,
        [external(OrderStatus::PartiallyFilled, "0.010000000")]
    );
    assert_eq!(node.positions, ["0.010000000"]);
    assert_eq!((node.swap_reads, node.applied), (0, true));
}

// ── Spec §1.9 Apply, the fifth row: a cancel's line says what it left ──

/// Spec §1.9 Apply, the fifth row, Invariant 19: a fill of 0.01 lands that
/// no feeder applies, then the strategy's cancel: its line leaves 0.09 where
/// the table holds 0.1. The client sends the order's `CANCELED` status
/// report in place of `OrderCanceled`, and the node books the fill from it:
/// its order ends `CANCELED` with 0.01 filled, by one inferred fill. The
/// fill's own transaction, named by a late notification, is handed over
/// from it and changes nothing; no scan runs.
#[tokio::test(start_paused = true)]
async fn a_cancel_that_left_less_than_the_table_held_books_the_missed_fill_once() {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        plan: Plan::RestThenCancel,
        sends: vec![
            SendScript::confirmed(905, resting_logs(700, 5_000)),
            SendScript::confirmed(925, cancel_logs(700, 90_000_000, 5_005)),
        ],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;
    // The fill no feeder applies: another trader's swap, landed at slot 915.
    let fill = swap_logs(700, PX_RAW, 10_000_000, 5_002);
    venue.lands("FILL", 915, &fill);

    let canceled = |cache: &Rc<RefCell<Cache>>| {
        order_of(cache, CID).is_some_and(|(status, _)| status == OrderStatus::Canceled)
    };
    let ran = play(&mut node, async {
        until(|| canceled(&cache)).await;
        venue.rests(930, 5_006, &[]);
        tokio::time::sleep(TWO_PASSES).await;
        venue.hints("FILL", 915, &fill);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingCancel",
            "Filled",
            "Canceled"
        ]
    );
    // One fill, inferred by the node from the report: no venue trade id, no
    // liquidity side and no commission.
    let booked = fills(&seen, CID);
    assert_eq!(booked.len(), 1, "{booked:?}");
    let (_, qty, px, liquidity, commission, inferred) = booked[0].clone();
    assert_eq!(
        (
            qty.as_str(),
            px.as_str(),
            liquidity,
            commission.as_str(),
            inferred
        ),
        ("0.010000000", PX, LiquiditySide::NoLiquiditySide, "", true)
    );
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            700,
            OrderStatus::Canceled,
            QTY,
            "0.010000000"
        )]
    );
    assert_eq!(positions(&cache), ["0.010000000"]);
    assert_eq!(
        venue.reads_of("FILL"),
        0,
        "taken from its notification, and left"
    );
    assert_eq!(venue.rpc.calls(Method::GetSignaturesForAddress), 0);
    ran.expect("node run");
    node.dispose();
}

// ── Reports sent while the node's clients connect (spec §1.9), and spec §7's open points ──

/// The strategy cancels `CID` between two events, as its own code may at
/// any moment.
fn strategy_cancels() {
    let id = StrategyId::from(STRATEGY).inner();
    nautilus_common::actor::registry::get_actor_unchecked::<Rester>(&id).cancel();
}

/// What a node booked of `CID` in the script below.
struct Booked {
    held: Vec<Held>,
    /// The quantity of each open position.
    positions: Vec<String>,
    /// The kinds of its order events, in order.
    kinds: Vec<&'static str>,
    fills: Vec<FillShown>,
    /// `(trade_id, voided_qty)` of each fill the node voided.
    voided: Vec<(String, String)>,
}

/// How the second fill's quantity reaches the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Second {
    /// By the settling read's re-base (spec §1.9 Re-base): the order's
    /// status report, `PARTIALLY_FILLED`, 0.03 filled in all.
    ReBase,
    /// By a revoke of the order, named by its notification, whose line
    /// leaves 0.07 where the table holds 0.09 (spec §1.9 Apply, the fifth
    /// row): the order's status report, `CANCELED`, 0.03 filled in all.
    Revoke,
    /// By the re-base's report, as `ReBase`; then a third fill, of 0.01,
    /// named by its notification (the client's `OrderFilled`), and a fourth,
    /// of 0.02, by a revoke whose line leaves 0.04 where the table holds
    /// 0.06: the order's status report, `CANCELED`, 0.06 filled in all.
    ReBaseThenRevoke,
}

/// `CID` is in the node's cache as a persistent cache restores it, accepted
/// under venue order 700, and the wallet has it resting whole. Two fills
/// follow, once `ready` holds: one of 0.01 named by its notification (the
/// client's `OrderFilled`), then one of 0.02 that no feeder applies, which
/// reaches the client as `second` says, in a status report; two more with
/// `Second::ReBaseThenRevoke`. `slow_peer`: another venue's client beside
/// ours, whose `connect` takes this long.
async fn two_fills_of_a_restored_order(
    exec_engine: LiveExecutionEngineConfig,
    slow_peer: Option<Duration>,
    ready: impl Fn(&Venue, &Notes) -> bool,
    second: Second,
) -> Booked {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        exec_engine,
        on_chain: vec![(700, 0, QTY_RAW, PX_RAW)],
        restored: Some(700),
        slow_peer,
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;

    let ran = play(&mut node, async {
        until(|| ready(&venue, &notes)).await;
        // The client applies each notified fill, then reads the account
        // state.
        let applied = |reads: usize| venue.rpc.account_state_calls().len() > reads;
        let first = swap_logs(700, PX_RAW, 10_000_000, 5_000);
        venue.lands("FIRST", 905, &first);
        let reads = venue.rpc.account_state_calls().len();
        venue.hints("FIRST", 905, &first);
        until(|| applied(reads)).await;
        // The second fill, of 0.02, is on no signature page.
        match second {
            Second::ReBase => {
                venue.rests(910, 5_006, &[(700, 0, 70_000_000, PX_RAW)]);
                until(|| venue.rpc.calls(Method::GetSignaturesForAddress) == 1).await;
            }
            Second::Revoke => {
                let revoke = revoke_logs(700, 70_000_000, 5_006);
                venue.lands("REVOKE", 907, &revoke);
                venue.rests(910, 5_008, &[]);
                let reads = venue.rpc.account_state_calls().len();
                venue.hints("REVOKE", 907, &revoke);
                until(|| applied(reads)).await;
            }
            Second::ReBaseThenRevoke => {
                venue.rests(910, 5_006, &[(700, 0, 70_000_000, PX_RAW)]);
                until(|| venue.rpc.calls(Method::GetSignaturesForAddress) == 1).await;
                let third = swap_logs(700, PX_RAW, 10_000_000, 5_010);
                venue.lands("THIRD", 915, &third);
                let reads = venue.rpc.account_state_calls().len();
                venue.hints("THIRD", 915, &third);
                until(|| applied(reads)).await;
                // The fourth fill, of 0.02, is on no signature page.
                let revoke = revoke_logs(700, 40_000_000, 5_014);
                venue.lands("REVOKE", 917, &revoke);
                venue.rests(920, 5_016, &[]);
                let reads = venue.rpc.account_state_calls().len();
                venue.hints("REVOKE", 917, &revoke);
                until(|| applied(reads)).await;
            }
        }
        until(|| started(&notes)).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;
    let voided = seen
        .borrow()
        .iter()
        .filter_map(|e| match e {
            OrderEventAny::FillVoided(v) => {
                Some((v.trade_id.to_string(), v.voided_qty.to_string()))
            }
            _ => None,
        })
        .collect();
    let booked = Booked {
        held: held(&cache),
        positions: positions(&cache),
        kinds: kinds(&seen, CID),
        fills: fills(&seen, CID),
        voided,
    };
    ran.expect("node run");
    node.dispose();
    booked
}

/// `CID` as the node holds it, with `filled`.
fn restored_as(status: OrderStatus, filled: &str) -> [Held; 1] {
    [held_as(CID, STRATEGY, 700, status, QTY, filled)]
}

/// `(last_qty, reconciliation)` of each fill.
fn sized(fills: &[FillShown]) -> Vec<(&str, bool)> {
    fills.iter().map(|f| (f.1.as_str(), f.5)).collect()
}

/// The control of the tests below: the two fills after the node has
/// started. The client's `OrderFilled` and its status report reach the node
/// in the order sent: the node books 0.01 from the event and infers the
/// other 0.02 from the report. 0.03 filled, as on chain, whichever report
/// carries the second fill.
#[tokio::test(start_paused = true)]
async fn a_report_after_an_order_filled_at_run_time_adds_what_the_event_did_not_book() {
    for (second, status, kinds) in [
        (
            Second::ReBase,
            OrderStatus::PartiallyFilled,
            &["Filled", "Filled"][..],
        ),
        (
            Second::Revoke,
            OrderStatus::Canceled,
            &["Filled", "Filled", "Canceled"][..],
        ),
    ] {
        let config = LiveExecutionEngineConfig::default();
        let after_start = |_: &Venue, notes: &Notes| started(notes);
        let node = two_fills_of_a_restored_order(config, None, after_start, second).await;
        assert_eq!(node.held, restored_as(status, "0.030000000"), "{second:?}");
        assert_eq!(node.positions, ["0.030000000"], "{second:?}");
        assert_eq!(node.kinds, kinds, "{second:?}");
        assert_eq!(node.fills[0], maker("0-5001-M", "0.010000000", PX));
        assert_eq!(
            sized(&node.fills),
            [("0.010000000", false), ("0.020000000", true)],
            "{second:?}"
        );
        assert_eq!(node.voided, [], "{second:?}");
    }
}

/// Another venue's client that takes 12 s to connect: ours is connected
/// meanwhile, and the node is in its connect phase.
const SLOW_CONNECT: Duration = Duration::from_secs(12);

fn ours_connected(venue: &Venue, _: &Notes) -> bool {
    venue.feed.subscriptions() == 1
}

/// A maker fill the client reported from its own line, booked by the node
/// from the `FillReport` a status report of the order carried (spec §1.9
/// Fill record): flagged `reconciliation`.
fn maker_by_report(trade_id: &str, qty: &str, px: &str) -> FillShown {
    let (trade_id, qty, px, liquidity, commission, _) = maker(trade_id, qty, px);
    (trade_id, qty, px, liquidity, commission, true)
}

/// A fill as the node infers it from a status report, but for its trade id,
/// which the node makes up.
fn inferred(fill: &FillShown) -> (&str, &str, LiquiditySide, &str, bool) {
    (
        fill.1.as_str(),
        fill.2.as_str(),
        fill.3,
        fill.4.as_str(),
        fill.5,
    )
}

/// What the node books of the two fills when a status report overtakes the
/// `OrderFilled` sent ahead of it (spec §1.9 Fill record): the first fill
/// from the `FillReport` the report carries, with its trade id, liquidity
/// side and rebate; the second inferred from the report; the client's
/// `OrderFilled` then refused as a duplicate. 0.03 filled, as on chain, and
/// nothing voided.
fn assert_each_fill_booked_once(node: &Booked, kinds: &[&str], status: OrderStatus) {
    assert_eq!(node.kinds, kinds);
    assert_eq!(node.fills.len(), 2, "{:?}", node.fills);
    assert_eq!(
        node.fills[0],
        maker_by_report("0-5001-M", "0.010000000", PX)
    );
    assert_eq!(
        inferred(&node.fills[1]),
        ("0.020000000", PX, LiquiditySide::NoLiquiditySide, "", true)
    );
    assert_eq!(node.voided, []);
    assert_eq!(node.held, restored_as(status, "0.030000000"));
    assert_eq!(node.positions, ["0.030000000"]);
}

/// Spec §1.9 Fill record: the same two fills while the node's clients
/// connect. Our client sends the `OrderFilled` of the first fill, then the
/// re-base's report, which carries that fill's `FillReport`. The node
/// buffers both until every client is connected, then handles every report
/// before any order event (`live/node/mod.rs`, `PendingEvents::drain`): it
/// books the first fill from the report's `FillReport` and infers the
/// second, then refuses the `OrderFilled` of the first, whose trade id it
/// holds. Its startup reconciliation follows and changes nothing.
#[tokio::test(start_paused = true)]
async fn a_report_sent_while_clients_connect_books_the_fill_it_overtakes_once() {
    let config = LiveExecutionEngineConfig::default();
    let node =
        two_fills_of_a_restored_order(config, Some(SLOW_CONNECT), ours_connected, Second::ReBase)
            .await;
    assert_each_fill_booked_once(&node, &["Filled", "Filled"], OrderStatus::PartiallyFilled);
}

/// The same with the node's startup reconciliation off
/// (`LiveExecutionEngineConfig.reconciliation = false`): the same events and
/// the same 0.03.
#[tokio::test(start_paused = true)]
async fn with_reconciliation_off_the_fill_a_report_overtakes_is_booked_once_too() {
    let config = LiveExecutionEngineConfig {
        reconciliation: false,
        ..Default::default()
    };
    let node =
        two_fills_of_a_restored_order(config, Some(SLOW_CONNECT), ours_connected, Second::ReBase)
            .await;
    assert_each_fill_booked_once(&node, &["Filled", "Filled"], OrderStatus::PartiallyFilled);
}

/// The same where the report is one that closes the order: while the node's
/// clients connect, our client sends the `OrderFilled` of the first fill,
/// then the report of a revoke that left less than the table held:
/// `CANCELED`, 0.03 filled in all, carrying the first fill's `FillReport`.
/// The node books that fill from it, infers the second, cancels the order,
/// then refuses the `OrderFilled` on the closed order as a duplicate.
#[tokio::test(start_paused = true)]
async fn a_closing_report_sent_while_clients_connect_books_the_fill_it_overtakes_once() {
    let config = LiveExecutionEngineConfig::default();
    let node =
        two_fills_of_a_restored_order(config, Some(SLOW_CONNECT), ours_connected, Second::Revoke)
            .await;
    assert_each_fill_booked_once(
        &node,
        &["Filled", "Filled", "Canceled"],
        OrderStatus::Canceled,
    );
}

/// Two fills and two reports, all while the node's clients connect: the
/// `OrderFilled` of 0.01, the re-base's report (0.03 filled, carrying the
/// first fill), the `OrderFilled` of a third fill of 0.01, then a revoke's
/// report (`CANCELED`, 0.06 filled, carrying the first and the third). The
/// node handles both reports first: the first report books the first fill
/// and infers 0.02; the second skips the first fill, whose trade id the
/// order holds, books the third and infers 0.02 more. Both `OrderFilled`s
/// are then refused. 0.06 filled, as on chain.
#[tokio::test(start_paused = true)]
async fn two_fills_and_two_reports_sent_while_clients_connect_book_each_fill_once() {
    let config = LiveExecutionEngineConfig::default();
    let node = two_fills_of_a_restored_order(
        config,
        Some(SLOW_CONNECT),
        ours_connected,
        Second::ReBaseThenRevoke,
    )
    .await;
    assert_eq!(
        node.kinds,
        ["Filled", "Filled", "Filled", "Filled", "Canceled"]
    );
    assert_eq!(node.fills.len(), 4, "{:?}", node.fills);
    let inferred_02 = ("0.020000000", PX, LiquiditySide::NoLiquiditySide, "", true);
    assert_eq!(
        node.fills[0],
        maker_by_report("0-5001-M", "0.010000000", PX)
    );
    assert_eq!(inferred(&node.fills[1]), inferred_02);
    assert_eq!(
        node.fills[2],
        maker_by_report("0-5011-M", "0.010000000", PX)
    );
    assert_eq!(inferred(&node.fills[3]), inferred_02);
    assert_eq!(node.voided, []);
    assert_eq!(node.held, restored_as(OrderStatus::Canceled, "0.060000000"));
    assert_eq!(node.positions, ["0.060000000"]);
}

/// Spec §7, the second open point (a node that filters unclaimed external
/// orders). KNOWN BAD, pinned: with `filter_unclaimed_external_orders` on
/// and no strategy claiming the instrument, the node creates no order for
/// an order of the wallet found at `connect`, so it registers none with the
/// client; the entry keeps no order, its fill is sent as its status report,
/// and the node drops that report too. The node holds no order and no
/// order event at all: the fill of 0.01 is booked nowhere.
#[tokio::test(start_paused = true)]
async fn pinned_a_node_filtering_unclaimed_orders_books_nothing_of_an_order_found_at_connect() {
    let config = LiveExecutionEngineConfig {
        filter_unclaimed_external_orders: true,
        ..Default::default()
    };
    let node = found_at_connect(config).await;
    assert_eq!(node.at_first, []);
    assert_eq!(node.at_end, []);
    assert_eq!(node.positions, Vec::<String>::new());
    assert_eq!(node.seen.borrow().len(), 0, "{:?}", node.seen.borrow());
    assert_eq!(
        (node.swap_reads, node.applied),
        (0, true),
        "the client applied the fill from its notification"
    );
}

/// The same for an order a re-base adopts at run time: the node drops the
/// re-base's report, and the report sent in the fill's place.
#[tokio::test(start_paused = true)]
async fn pinned_a_node_filtering_unclaimed_orders_books_nothing_of_an_order_a_re_base_adopts() {
    let config = LiveExecutionEngineConfig {
        filter_unclaimed_external_orders: true,
        ..Default::default()
    };
    let node = adopted_by_a_re_base(config).await;
    assert_eq!(node.at_first, []);
    assert_eq!(node.at_end, []);
    assert_eq!(node.positions, Vec::<String>::new());
    assert_eq!(node.seen.borrow().len(), 0, "{:?}", node.seen.borrow());
    assert_eq!(
        (node.swap_reads, node.applied),
        (0, true),
        "the client applied the fill from its notification"
    );
}

/// What a node held of `CID` in the script below.
struct Removed {
    /// Two order-state intervals after the re-base dropped the entry.
    after_re_base: Vec<Held>,
    at_end: Vec<Held>,
    kinds: Vec<&'static str>,
    /// The reason of each `OrderRejected`.
    rejected: Vec<String>,
    /// The scans (`getSignaturesForAddress` pages) and the transactions
    /// sent.
    scans: u64,
    sent: usize,
}

/// The strategy's order rests, then rests no more, and no transaction on
/// the instrument's signature page says why: the settling read's scan finds
/// nothing and the read is dropped; the next read's scan finds nothing
/// either, and its re-base drops the entry with no event (spec §1.9 Settle,
/// Re-base). `then`: what follows, on the node's clock.
async fn removed_by_a_re_base<F: Future<Output = ()>>(
    exec_engine: LiveExecutionEngineConfig,
    then: impl FnOnce(Seen) -> F,
) -> Removed {
    let _one_node = ONE_NODE.lock().await;
    let setup = Setup {
        exec_engine,
        plan: Plan::Rest,
        sends: vec![SendScript::confirmed(905, resting_logs(700, 5_000))],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes: _,
        cache,
    } = stage(setup).await;

    let after_re_base = RefCell::new(Vec::new());
    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Accepted")).await;
        venue.rests(910, 5_004, &[]);
        // The first scan's read is dropped; the second's is re-based on.
        until(|| venue.rpc.calls(Method::GetSignaturesForAddress) == 2).await;
        // More passes: the reads agree with the table, which holds nothing.
        tokio::time::sleep(TWO_PASSES).await;
        *after_re_base.borrow_mut() = held(&cache);
        then(seen.clone()).await;
    })
    .await;
    let rejected = seen
        .borrow()
        .iter()
        .filter_map(|e| match e {
            OrderEventAny::Rejected(r) => Some(r.reason.to_string()),
            _ => None,
        })
        .collect();
    let removed = Removed {
        after_re_base: after_re_base.into_inner(),
        at_end: held(&cache),
        kinds: kinds(&seen, CID),
        rejected,
        scans: venue.rpc.calls(Method::GetSignaturesForAddress),
        sent: venue.rpc.sent().len(),
    };
    ran.expect("node run");
    node.dispose();
    removed
}

/// `CID` as the node holds it with nothing filled.
fn unfilled(status: OrderStatus) -> [Held; 1] {
    [held_as(CID, STRATEGY, 700, status, QTY, "0.000000000")]
}

/// Spec §7, the first open point (what closes the node's order of an entry
/// a re-base removes with no event). KNOWN BAD, pinned: at the node's
/// default configuration nothing does. The node's order stays `ACCEPTED`
/// with nothing filled, and the strategy's cancel of it is denied by the
/// client, which holds no entry and sends nothing: the order is open at the
/// node for good.
#[tokio::test(start_paused = true)]
async fn pinned_an_entry_a_re_base_removes_leaves_the_node_s_order_open_and_its_cancel_denied() {
    let node = removed_by_a_re_base(LiveExecutionEngineConfig::default(), |seen| async move {
        strategy_cancels();
        until(|| kinds(&seen, CID).contains(&"CancelDenied")).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;
    assert_eq!(node.after_re_base, unfilled(OrderStatus::Accepted));
    assert_eq!(
        node.kinds,
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingCancel",
            "CancelDenied"
        ]
    );
    assert_eq!(node.at_end, unfilled(OrderStatus::Accepted));
    assert_eq!((node.scans, node.sent), (2, 1), "no cancel was sent");
}

/// The same with the node's open-order check on
/// (`open_check_interval_secs`), over two minutes. KNOWN BAD, pinned as
/// NautilusTrader 0.69.0 does it. The check asks the client for its status
/// reports, which state the table, and then for the order's own, which is
/// none. In its default mode (`open_check_open_only`) the node keeps the
/// order open: `ACCEPTED`, for good. With that mode off it takes the order
/// for one the venue never had, after five checks and the single query:
/// `OrderRejected(NOT_FOUND_AT_VENUE)`, and the node's order is `REJECTED`,
/// whatever was filled of it on chain before it left the book.
#[tokio::test(start_paused = true)]
async fn pinned_the_node_s_open_order_check_and_an_order_whose_entry_a_re_base_removed() {
    for (open_only, closed_as) in [(true, None), (false, Some("NOT_FOUND_AT_VENUE"))] {
        let config = LiveExecutionEngineConfig {
            open_check_interval_secs: Some(5.0),
            open_check_open_only: open_only,
            ..Default::default()
        };
        let wait = |_| tokio::time::sleep(Duration::from_secs(120));
        let node = removed_by_a_re_base(config, wait).await;
        assert_eq!(node.after_re_base, unfilled(OrderStatus::Accepted));
        let mut kinds = vec!["Initialized", "Submitted", "Accepted"];
        kinds.extend(closed_as.map(|_| "Rejected"));
        assert_eq!(node.kinds, kinds, "open only: {open_only}");
        let status = match closed_as {
            None => OrderStatus::Accepted,
            Some(_) => OrderStatus::Rejected,
        };
        assert_eq!(node.at_end, unfilled(status), "open only: {open_only}");
        let reasons: Vec<&str> = node.rejected.iter().map(String::as_str).collect();
        assert_eq!(reasons, closed_as.into_iter().collect::<Vec<_>>());
        assert_eq!((node.scans, node.sent), (2, 1));
    }
}

// ── Spec §1.9 Replace: a strategy's modify inside the node ──

/// The logs of our bid `order_id` resting whole, `qty` at `price`: its
/// place line at `seq_no`, its new-order line after it.
fn bid_logs(order_id: i64, qty: i64, price: i64, seq_no: i64) -> Vec<String> {
    rest_logs(order_id, 0, qty, price, seq_no)
}

/// The logs of our replace of bids `olds`, each `(order_id, left)`, by bids
/// `news`, each `(order_id, qty, price)`, each resting whole: the take-off
/// lines from `seq_no`, then each quote's place and new-order lines.
fn bid_replace_logs(olds: &[(i64, i64)], news: &[(i64, i64, i64)], seq_no: i64) -> Vec<String> {
    let olds: Vec<(i64, u8, i64)> = olds.iter().map(|(o, l)| (*o, 0, *l)).collect();
    let news: Vec<(i64, u8, i64, i64)> = news.iter().map(|(o, q, p)| (*o, 0, *q, *p)).collect();
    replace_lines(&olds, &news, seq_no)
}

/// The reason of each `OrderModifyRejected` of `cid`.
fn modify_rejections(seen: &Seen, cid: &str) -> Vec<String> {
    let cid = ClientOrderId::from(cid);
    let seen = seen.borrow();
    seen.iter()
        .filter_map(|e| match e {
            OrderEventAny::ModifyRejected(r) if r.client_order_id == cid => {
                Some(r.reason.to_string())
            }
            _ => None,
        })
        .collect()
}

/// The client order id the node's cache holds under a venue order id.
fn named(cache: &Rc<RefCell<Cache>>, venue_order_id: &str) -> Option<String> {
    let cache = cache.borrow();
    let cid = cache.client_order_id(&VenueOrderId::from(venue_order_id))?;
    Some(cid.to_string())
}

/// Spec §1.9 Replace inside a node: a strategy rests two bids and moves
/// both with one `modify_orders`. Each order keeps its client order id and
/// moves to its new venue order id by `OrderUpdated`; the cache resolves
/// the old id and the new one to it; the node creates no external order. A
/// maker fill of the new order is the order's, under the new id. The node's
/// open-order checks, every 2 s, reconcile the client's reports of the new
/// orders with no event; the reads settle equal.
#[tokio::test(start_paused = true)]
async fn modify_orders_moves_each_order_to_its_new_venue_order_id_and_keeps_the_old_as_alias() {
    let _one_node = ONE_NODE.lock().await;
    let (b1, b2) = ("O-B1", "O-B2");
    let replace = bid_replace_logs(
        &[(700, QTY_RQ_RAW), (701, QTY_RQ_RAW)],
        &[
            (800, QTY_RQ_RAW, 76_600_000_000),
            (801, QTY_RQ_RAW, 76_580_000_000),
        ],
        5_004,
    );
    let setup = Setup {
        exec_engine: LiveExecutionEngineConfig {
            open_check_interval_secs: Some(2.0),
            ..Default::default()
        },
        sends: vec![
            SendScript::confirmed(905, bid_logs(700, QTY_RQ_RAW, PX_RAW, 5_000)),
            SendScript::confirmed(906, bid_logs(701, QTY_RQ_RAW, 76_700_000_000, 5_002)),
            SendScript::confirmed(915, replace),
        ],
        requote: Some(Requote {
            orders: vec![
                (b1, OrderSide::Buy, PX),
                (b2, OrderSide::Buy, "76.700000000"),
            ],
            to: vec!["76.600000000", "76.580000000"],
            again: vec![],
            then: vec![],
        }),
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;

    let ran = play(&mut node, async {
        until(|| kinds(&seen, b2).contains(&"Updated")).await;
        venue.rests(
            920,
            5_010,
            &[
                (800, 0, QTY_RQ_RAW, 76_600_000_000),
                (801, 0, QTY_RQ_RAW, 76_580_000_000),
            ],
        );
        let swap = swap_logs(800, 76_600_000_000, 20_000_000, 5_010);
        venue.lands("SWAP", 925, &swap);
        venue.rests(
            930,
            5_013,
            &[
                (800, 0, 30_000_000, 76_600_000_000),
                (801, 0, QTY_RQ_RAW, 76_580_000_000),
            ],
        );
        venue.hints("SWAP", 925, &swap);
        until(|| kinds(&seen, b1).contains(&"Filled")).await;
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    let moved = [
        "Initialized",
        "Submitted",
        "Accepted",
        "PendingUpdate",
        "Updated",
    ];
    let mut b1_kinds = moved.to_vec();
    b1_kinds.push("Filled");
    assert_eq!(kinds(&seen, b1), b1_kinds);
    assert_eq!(kinds(&seen, b2), moved);
    assert_eq!(
        held(&cache),
        [
            held_as(
                b1,
                STRATEGY,
                800,
                OrderStatus::PartiallyFilled,
                QTY_RQ,
                "0.020000000"
            ),
            held_as(
                b2,
                STRATEGY,
                801,
                OrderStatus::Accepted,
                QTY_RQ,
                "0.000000000"
            ),
        ]
    );
    for (id, cid) in [("0-700", b1), ("0-800", b1), ("0-701", b2), ("0-801", b2)] {
        assert_eq!(named(&cache, id).as_deref(), Some(cid), "{id}");
    }
    assert_eq!(
        fills(&seen, b1),
        [maker("0-5011-M", "0.020000000", "76.600000000")]
    );
    assert_eq!(*notes.borrow(), ["started"]);
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Replace, §2: a fill of the old order that no feeder applied
/// came before the replace; its take-off line says 0.03 was left of 0.05.
/// At its last hand-over the client sends the old order's report,
/// `PARTIALLY_FILLED`, then `OrderUpdated`: the node books the gap as one
/// inferred fill under the old venue order id, then moves the order to the
/// new one, whose quantity is what filled plus the new order's (0.07). The
/// new id stays current, and the reads after it settle with no second
/// fill.
#[tokio::test(start_paused = true)]
async fn a_gap_its_take_off_line_shows_is_one_inferred_fill_under_the_old_id_before_the_update() {
    let _one_node = ONE_NODE.lock().await;
    let replace = bid_replace_logs(
        &[(700, 30_000_000)],
        &[(800, QTY_RQ_RAW, 76_600_000_000)],
        5_004,
    );
    let setup = Setup {
        sends: vec![
            SendScript::confirmed(905, bid_logs(700, QTY_RQ_RAW, PX_RAW, 5_000)),
            SendScript::confirmed(915, replace),
        ],
        requote: Some(Requote {
            orders: vec![(CID, OrderSide::Buy, PX)],
            to: vec!["76.600000000"],
            again: vec![],
            then: vec![],
        }),
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        cache,
        ..
    } = stage(setup).await;

    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Updated")).await;
        venue.rests(920, 5_007, &[(800, 0, QTY_RQ_RAW, 76_600_000_000)]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingUpdate",
            "Filled",
            "Updated"
        ]
    );
    let filled = fills_of(&seen, CID);
    assert_eq!(filled.len(), 1, "{filled:?}");
    assert_eq!(
        (
            filled[0].venue_order_id.to_string(),
            filled[0].last_qty.to_string(),
            filled[0].reconciliation
        ),
        ("0-700".to_owned(), "0.020000000".to_owned(), true)
    );
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            800,
            OrderStatus::PartiallyFilled,
            "0.070000000",
            "0.020000000"
        )]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Replace, §4: a replace refused at preflight (132) rejects the
/// modify; the node returns the order to `ACCEPTED`, and the strategy's
/// next modify, at another price (the same one would sign the same
/// transaction, which the ledger refuses), moves it.
#[tokio::test(start_paused = true)]
async fn a_rejected_modify_restores_the_order_and_the_next_one_moves_it() {
    let _one_node = ONE_NODE.lock().await;
    let replace = bid_replace_logs(
        &[(700, QTY_RQ_RAW)],
        &[(800, QTY_RQ_RAW, 76_600_000_000)],
        5_004,
    );
    let setup = Setup {
        sends: vec![
            SendScript::confirmed(905, bid_logs(700, QTY_RQ_RAW, PX_RAW, 5_000)),
            SendScript::default(),
            SendScript::confirmed(915, replace),
        ],
        requote: Some(Requote {
            orders: vec![(CID, OrderSide::Buy, PX)],
            to: vec!["76.610000000"],
            again: vec!["76.600000000"],
            then: vec![],
        }),
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        cache,
        ..
    } = stage(setup).await;
    venue.rpc.push_send(Ok(()));
    venue.rpc.push_send(Err(SendError::Definitive {
        reason: "custom program error: 0x84".to_owned(),
        err: Some(serde_json::json!({"InstructionError": [2, {"Custom": 132}]})),
    }));

    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Updated")).await;
        venue.rests(920, 5_007, &[(800, 0, QTY_RQ_RAW, 76_600_000_000)]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingUpdate",
            "ModifyRejected",
            "PendingUpdate",
            "Updated"
        ]
    );
    assert_eq!(
        modify_rejections(&seen, CID),
        ["custom program error: 0x84"]
    );
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            800,
            OrderStatus::Accepted,
            QTY_RQ,
            "0.000000000"
        )]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Replace, Invariant 5: the node times a modify out, at its
/// in-flight check (here shortened), with `OrderModifyRejected` naming
/// `INFLIGHT_TIMEOUT`, and returns the order to `ACCEPTED`; the replace,
/// landing later, still moves the order to its new venue order id.
#[tokio::test(start_paused = true)]
async fn a_modify_the_node_times_out_is_restored_and_its_late_replace_still_moves_it() {
    let _one_node = ONE_NODE.lock().await;
    let mut late = SendScript::confirmed(
        915,
        bid_replace_logs(
            &[(700, QTY_RQ_RAW)],
            &[(800, QTY_RQ_RAW, 76_600_000_000)],
            5_004,
        ),
    );
    let mut status = vec![None; 16];
    status.push(Some(confirmed_status(915, None)));
    late.status = Seq::of(status);
    let setup = Setup {
        exec_engine: LiveExecutionEngineConfig {
            reconciliation_startup_delay_secs: 0.0,
            inflight_check_interval_ms: 100,
            inflight_check_threshold_ms: 300,
            inflight_check_retries: 2,
            ..Default::default()
        },
        sends: vec![
            SendScript::confirmed(905, bid_logs(700, QTY_RQ_RAW, PX_RAW, 5_000)),
            late,
        ],
        requote: Some(Requote {
            orders: vec![(CID, OrderSide::Buy, PX)],
            to: vec!["76.600000000"],
            again: vec![],
            then: vec![],
        }),
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        cache,
        ..
    } = stage(setup).await;

    let ran = play(&mut node, async {
        until(|| kinds(&seen, CID).contains(&"Updated")).await;
        venue.rests(920, 5_007, &[(800, 0, QTY_RQ_RAW, 76_600_000_000)]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert_eq!(
        kinds(&seen, CID),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingUpdate",
            "ModifyRejected",
            "Updated"
        ]
    );
    let rejected = modify_rejections(&seen, CID);
    assert!(
        rejected.len() == 1 && rejected[0].contains("INFLIGHT_TIMEOUT"),
        "{rejected:?}"
    );
    assert_eq!(
        held(&cache),
        [held_as(
            CID,
            STRATEGY,
            800,
            OrderStatus::Accepted,
            QTY_RQ,
            "0.000000000"
        )]
    );
    ran.expect("node run");
    node.dispose();
}

/// Spec §1.9 Replace inside a node, a quoter's loop: a bid and an ask rest
/// (the wallet holds the base currency the ask locks); one `modify_orders`
/// moves both; once both are updated, a second `modify_orders` moves both
/// again, naming the new venue order ids (the first replace landed, so
/// nothing is in flight); once both are updated, one `cancel_all_orders`
/// takes both. The node creates no external order, and every venue order
/// id each order had resolves to it in its cache.
#[tokio::test(start_paused = true)]
async fn a_quoter_s_loop_of_two_requotes_and_a_mass_cancel_keeps_each_order_its_own() {
    let _one_node = ONE_NODE.lock().await;
    let (bid, ask) = ("O-BID", "O-ASK");
    let q = QTY_RQ_RAW;
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: VenueClientId(65),
        instr_id: InstrId(0),
        seq_no: 5_020,
        ..Default::default()
    };
    let mass = |order_id: i64, seq_no: i64| SpotMassCancelReport {
        tag: log_type::SPOT_MASS_CANCEL,
        order_id,
        qty: q,
        seq_no,
        ..Default::default()
    };
    let sends = vec![
        SendScript::confirmed(905, rest_logs(700, 0, q, PX_RAW, 5_000)),
        SendScript::confirmed(906, rest_logs(701, 1, q, 78_000_000_000, 5_002)),
        SendScript::confirmed(
            910,
            replace_lines(
                &[(700, 0, q), (701, 1, q)],
                &[(800, 0, q, 76_600_000_000), (801, 1, q, 78_100_000_000)],
                5_004,
            ),
        ),
        SendScript::confirmed(
            912,
            replace_lines(
                &[(800, 0, q), (801, 1, q)],
                &[(900, 0, q, 76_500_000_000), (901, 1, q, 78_200_000_000)],
                5_010,
            ),
        ),
        SendScript::confirmed(
            914,
            program_data_lines(&[
                bytemuck::bytes_of(&head),
                bytemuck::bytes_of(&mass(900, 5_021)),
                bytemuck::bytes_of(&mass(901, 5_022)),
            ]),
        ),
    ];
    let setup = Setup {
        exec_engine: LiveExecutionEngineConfig {
            open_check_interval_secs: Some(2.0),
            ..Default::default()
        },
        sends,
        requote: Some(Requote {
            orders: vec![
                (bid, OrderSide::Buy, PX),
                (ask, OrderSide::Sell, "78.000000000"),
            ],
            to: vec!["76.600000000", "78.100000000"],
            again: vec![],
            then: vec!["76.500000000", "78.200000000"],
        }),
        holding: Some([1_000_000_000, 0, 0, 0]),
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;

    let ran = play(&mut node, async {
        until(|| kinds(&seen, ask).contains(&"Canceled")).await;
        venue.rests(930, 5_023, &[]);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    let shown = |cid: &str| -> Vec<&'static str> {
        let all = kinds(&seen, cid);
        all.into_iter().filter(|k| *k != "PendingCancel").collect()
    };
    let moved = [
        "Initialized",
        "Submitted",
        "Accepted",
        "PendingUpdate",
        "Updated",
        "PendingUpdate",
        "Updated",
        "Canceled",
    ];
    assert_eq!(shown(bid), moved);
    assert_eq!(shown(ask), moved);
    assert_eq!(
        held(&cache),
        [
            held_as(
                ask,
                STRATEGY,
                901,
                OrderStatus::Canceled,
                QTY_RQ,
                "0.000000000"
            ),
            held_as(
                bid,
                STRATEGY,
                900,
                OrderStatus::Canceled,
                QTY_RQ,
                "0.000000000"
            ),
        ]
    );
    for (id, cid) in [
        ("0-700", bid),
        ("0-800", bid),
        ("0-900", bid),
        ("0-701", ask),
        ("0-801", ask),
        ("0-901", ask),
    ] {
        assert_eq!(named(&cache, id).as_deref(), Some(cid), "{id}");
    }
    assert_eq!(*notes.borrow(), ["started"]);
    assert_eq!(venue.rpc.sent().len(), 5);
    ran.expect("node run");
    node.dispose();
}

// ── Spec §1.9 Mass replace: a ladder replaced by a ladder ──

/// Spec §1.9 Mass replace, at the node: a strategy rests two bids and two
/// asks with one `submit_order_list` (`deriverse_mass_replace`), then
/// replaces them with four others the same way; the second transaction's
/// tag-17 lines take the first ladder off. The node holds the first
/// ladder's orders `CANCELED` and the second's `ACCEPTED`, each under its
/// one venue order id; no fill, no position. The wallet holds base and
/// quote for both ladders: the risk engine checks the second against the
/// free balance.
#[tokio::test(start_paused = true)]
async fn a_ladder_replaced_by_a_ladder_leaves_the_node_holding_the_second() {
    let _one_node = ONE_NODE.lock().await;
    let q = QTY_LIST_RAW;
    let a = [
        (801, 0, q, 54_555_000_000),
        (802, 0, q, 54_445_000_000),
        (803, 1, q, 55_665_000_000),
        (804, 1, q, 55_775_000_000),
    ];
    let b = [
        (811, 0, q, 54_550_000_000),
        (812, 0, q, 54_440_000_000),
        (813, 1, q, 55_660_000_000),
        (814, 1, q, 55_770_000_000),
    ];
    let taken_off: Vec<(i64, u8, i64)> = a
        .iter()
        .map(|(id, side, qty, _)| (*id, *side, *qty))
        .collect();
    let setup = Setup {
        lister: true,
        holding: Some([1_000_000_000, 100_000_000, 0, 0]),
        sends: vec![
            SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
            SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off, &b, 5_010)),
        ],
        ..Default::default()
    };
    let Staged {
        mut node,
        venue,
        seen,
        notes,
        cache,
    } = stage(setup).await;
    let ran = play(&mut node, async {
        until(|| kinds(&seen, "LB-A2").contains(&"Accepted")).await;
        venue.rests(920, 5_023, &b);
        tokio::time::sleep(TWO_PASSES).await;
    })
    .await;

    assert!(started(&notes), "{:?}", notes.borrow());
    assert_eq!(notes.borrow().len(), 1, "{:?}", notes.borrow());
    let mut want: Vec<Held> = Vec::new();
    for ((cid, ..), (order_id, ..)) in LADDER_A.iter().zip(&a) {
        want.push(held_as(
            cid,
            STRATEGY,
            *order_id,
            OrderStatus::Canceled,
            QTY_LIST,
            "0.000000000",
        ));
    }
    for ((cid, ..), (order_id, ..)) in LADDER_B.iter().zip(&b) {
        want.push(held_as(
            cid,
            STRATEGY,
            *order_id,
            OrderStatus::Accepted,
            QTY_LIST,
            "0.000000000",
        ));
    }
    want.sort();
    assert_eq!(held(&cache), want);
    for (cid, ..) in LADDER_B {
        assert_eq!(
            kinds(&seen, cid),
            ["Initialized", "Submitted", "Accepted"],
            "{cid}"
        );
    }
    assert!(positions(&cache).is_empty());
    ran.expect("node run");
    node.dispose();
}
