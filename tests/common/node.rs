//! The node harness of the tests that run the execution client inside a
//! `LiveNode` (`tests/node_resting.rs`, and `examples/quoter/tests/node.rs`,
//! which mounts this module): the scripted venue as a test moves it, the
//! factory of a client over the scripted RPC, the logs of the venue's
//! transactions, and what a test reads of the node's order events.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::execution::DeriverseExecutionClient;
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use drv_models::log::{
    log_type, PlaceSwapOrderReport, SpotFeesReport, SpotFillOrderReport, SpotNewOrderReport,
    SpotOrderCancelReport, SpotPlaceOrderReport,
};
use drv_models::new_types::client::ClientId as VenueClientId;
use drv_models::new_types::instrument::InstrId;
use nautilus_common::cache::CacheView;
use nautilus_common::clients::ExecutionClient;
use nautilus_common::clock::Clock;
use nautilus_common::factories::{ClientConfig, ExecutionClientFactory};
use nautilus_live::node::{LiveNode, NodeRunMode};
use nautilus_model::events::{OrderEventAny, OrderFilled};
use nautilus_model::identifiers::{ClientOrderId, TraderId};

use super::{
    account_id, program_data_lines, script_order_state, script_order_state_counting, signing_key,
    venue_invocations, HintFeed, Resting, ScriptedRpc, Seq,
};

/// The rebate every scripted maker fill pays, raw: 0.000056 USDC.
pub const REBATE_RAW: i64 = 56;

// ── The venue ──

/// The scripted chain, and the client's log subscription.
pub struct Venue {
    pub rpc: Arc<ScriptedRpc>,
    pub feed: HintFeed,
    /// The wallet's ClientPrimary account.
    pub primary: String,
}

impl Venue {
    /// What an order-state read of instrument 0 finds from now on: the
    /// instrument's sequence head and the wallet's resting orders, at `slot`
    /// (each later read one slot on).
    pub fn rests(&self, slot: u64, head: i64, orders: &[Resting]) {
        script_order_state(&self.rpc, &self.primary, slot, head, orders);
    }

    /// [`Self::rests`] with the instrument's row kept and the venue's count
    /// of the client's filled orders: `(header, row)`.
    pub fn rests_counting(&self, slot: u64, head: i64, orders: &[Resting], filled: (u32, u32)) {
        script_order_state_counting(&self.rpc, &self.primary, slot, head, orders, filled);
    }

    /// A transaction this client did not send has landed at `slot`:
    /// `getTransaction` serves it.
    pub fn lands(&self, signature: &str, slot: u64, logs: &[String]) {
        let read = Some((slot, None, logs.to_vec(), venue_invocations(logs)));
        self.rpc.set_transaction(signature, Seq::of([read]));
    }

    /// Its notification reaches the client's log subscription (spec §1.9
    /// Hint).
    pub fn hints(&self, signature: &str, slot: u64, logs: &[String]) {
        let read = self.feed.notify(signature, slot, logs.to_vec());
        assert!(read, "the client reads its log subscription");
    }

    /// The `getTransaction` reads of `signature` so far.
    pub fn reads_of(&self, signature: &str) -> usize {
        let calls = self.rpc.transaction_calls();
        calls.iter().filter(|s| *s == signature).count()
    }
}

/// The logs of another trader's swap on instrument 0 that fills `qty` of
/// our bid `order_id` at `price` and pays it `REBATE_RAW`: the swap's head
/// at `seq_no`, the fill at `seq_no + 1`, the taker's fees at `seq_no + 2`.
pub fn swap_logs(order_id: i64, price: i64, qty: i64, seq_no: i64) -> Vec<String> {
    swap_logs_on(0, order_id, price, qty, seq_no)
}

/// [`swap_logs`] of our order on `side` (0 bid, 1 ask).
pub fn swap_logs_on(side: u8, order_id: i64, price: i64, qty: i64, seq_no: i64) -> Vec<String> {
    let head = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        instr_id: InstrId(0),
        seq_no,
        ..Default::default()
    };
    let fill = SpotFillOrderReport {
        tag: log_type::SPOT_FILL_ORDER,
        side,
        client_id: VenueClientId(65),
        order_id,
        qty,
        price,
        rebates: REBATE_RAW,
        seq_no: seq_no + 1,
        ..Default::default()
    };
    let fees = SpotFeesReport {
        tag: log_type::SPOT_FEES,
        fees: 450,
        seq_no: seq_no + 2,
        ..Default::default()
    };
    program_data_lines(&[
        bytemuck::bytes_of(&head),
        bytemuck::bytes_of(&fill),
        bytemuck::bytes_of(&fees),
    ])
}

/// The logs of our order `order_id` on `side` (0 bid, 1 ask) resting
/// whole, `qty` at `price`: its place line at `seq_no`, its new-order line
/// after it.
pub fn rest_logs(order_id: i64, side: u8, qty: i64, price: i64, seq_no: i64) -> Vec<String> {
    let place = SpotPlaceOrderReport {
        tag: log_type::SPOT_PLACE_ORDER,
        side,
        client_id: VenueClientId(65),
        order_id,
        qty,
        price,
        seq_no,
        ..Default::default()
    };
    let new = SpotNewOrderReport {
        tag: log_type::SPOT_NEW_ORDER,
        side,
        qty,
        seq_no: seq_no + 1,
        ..Default::default()
    };
    program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)])
}

/// The logs of our replace of `olds`, each `(order_id, side, left)`, by
/// `news`, each `(order_id, side, qty, price)`, in the order the venue logs
/// their groups (bids first), each resting whole: the take-off lines from
/// `seq_no`, then each quote's place and new-order lines.
pub fn replace_lines(
    olds: &[(i64, u8, i64)],
    news: &[(i64, u8, i64, i64)],
    seq_no: i64,
) -> Vec<String> {
    let mut lines: Vec<Vec<u8>> = Vec::new();
    let mut seq = seq_no;
    for (order_id, side, left) in olds {
        let take_off = SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            side: *side,
            client_id: VenueClientId(65),
            order_id: *order_id,
            qty: *left,
            seq_no: seq,
            ..Default::default()
        };
        lines.push(bytemuck::bytes_of(&take_off).to_vec());
        seq += 1;
    }
    for (order_id, side, qty, price) in news {
        let place = SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            side: *side,
            client_id: VenueClientId(65),
            order_id: *order_id,
            qty: *qty,
            price: *price,
            seq_no: seq,
            ..Default::default()
        };
        let new = SpotNewOrderReport {
            tag: log_type::SPOT_NEW_ORDER,
            side: *side,
            qty: *qty,
            seq_no: seq + 1,
            ..Default::default()
        };
        lines.push(bytemuck::bytes_of(&place).to_vec());
        lines.push(bytemuck::bytes_of(&new).to_vec());
        seq += 2;
    }
    let lines: Vec<&[u8]> = lines.iter().map(Vec::as_slice).collect();
    program_data_lines(&lines)
}

// ── The node ──

/// The factory's client: over the scripted RPC and the test signer, its
/// log notifications from the feed.
pub struct HintedFactory {
    pub rpc: Arc<ScriptedRpc>,
    pub feed: HintFeed,
}

impl fmt::Debug for HintedFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HintedFactory")
    }
}

impl ExecutionClientFactory for HintedFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<DeriverseExecClientConfig>()
            .context("a DeriverseExecClientConfig")?
            .clone();
        let core = DeriverseExecutionClientFactory::new(account_id()).core(trader_id, name, cache);
        let feed = self.feed.clone();
        Ok(Box::new(
            DeriverseExecutionClient::new(core, cfg)?
                .with_rpc(self.rpc.clone(), signing_key())
                .with_hints(move || feed.subscribe()),
        ))
    }

    fn name(&self) -> &str {
        "DERIVERSE"
    }

    fn config_type(&self) -> &str {
        "DeriverseExecClientConfig"
    }
}

/// Run `node` while `script` plays, then stop it; the run's result.
pub async fn play(node: &mut LiveNode, script: impl Future<Output = ()>) -> anyhow::Result<()> {
    let handle = node.handle();
    let driver = async {
        script.await;
        handle.stop();
    };
    tokio::join!(node.run_with_mode(NodeRunMode::Hosted), driver).0
}

/// Wait, 60 s of the node's clock at most, until `cond` holds; whether it
/// did. A test asserts once its node has stopped.
pub async fn until(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !cond() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    true
}

// ── What a test reads ──

/// Every order event the node published, in order.
pub type Seen = Rc<RefCell<Vec<OrderEventAny>>>;

/// The name of `event`'s kind.
pub fn kind(event: &OrderEventAny) -> &'static str {
    match event {
        OrderEventAny::Initialized(_) => "Initialized",
        OrderEventAny::Denied(_) => "Denied",
        OrderEventAny::Submitted(_) => "Submitted",
        OrderEventAny::Accepted(_) => "Accepted",
        OrderEventAny::Rejected(_) => "Rejected",
        OrderEventAny::Canceled(_) => "Canceled",
        OrderEventAny::PendingCancel(_) => "PendingCancel",
        OrderEventAny::CancelDenied(_) => "CancelDenied",
        OrderEventAny::CancelRejected(_) => "CancelRejected",
        OrderEventAny::Updated(_) => "Updated",
        OrderEventAny::PendingUpdate(_) => "PendingUpdate",
        OrderEventAny::ModifyRejected(_) => "ModifyRejected",
        OrderEventAny::Filled(_) => "Filled",
        OrderEventAny::FillVoided(_) => "FillVoided",
        _ => "Other",
    }
}

/// The kinds of `cid`'s events, in order.
pub fn kinds(seen: &Seen, cid: &str) -> Vec<&'static str> {
    let cid = ClientOrderId::from(cid);
    let seen = seen.borrow();
    let of_order = seen.iter().filter(|e| e.client_order_id() == cid);
    of_order.map(kind).collect()
}

/// The `OrderFilled`s of `cid`, in order.
pub fn fills_of(seen: &Seen, cid: &str) -> Vec<OrderFilled> {
    let cid = ClientOrderId::from(cid);
    let seen = seen.borrow();
    seen.iter()
        .filter_map(|e| match e {
            OrderEventAny::Filled(f) if f.client_order_id == cid => Some(f.clone()),
            _ => None,
        })
        .collect()
}
