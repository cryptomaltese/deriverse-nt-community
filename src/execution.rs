//! Spot execution, IOC-only (spec §2.4): the pure mapping from
//! own-transaction logs, venue account state and the instrument book to NT
//! values. [`map_ioc_logs`] maps a confirmed transaction's logs (spec §1.9),
//! [`spot_balances`] the spot account state (spec §1.8), [`market_price_raw`]
//! the MARKET bound (spec §1.4 `P_mkt`). [`DeriverseExecutionClient`] is the
//! `ExecutionClient` around them; [`read_spot_state`] is one spec §1.8 read.
//!
//! # Outcomes (spec §1.9)
//!
//! A submit emits a spec §1.4 DENIED row's `OrderDenied` and nothing else, or
//! `OrderSubmitted` and then one row below. Every event of one outcome, and
//! every spec §1.8 `AccountState`, carries one `ts_event`: the wall-clock
//! time at which the response resolving it arrived (for a pre-send failure,
//! the failure's time).
//!
//! | Outcome | NT events | Ledger (Inv 11) | Spec |
//! |---|---|---|---|
//! | pre-send failure: MARKET with no two-sided book; blockhash or build error (a transaction identical to a ledger entry's included) | `OrderRejected(DERIVERSE_NO_QUOTE)` / `OrderRejected(DERIVERSE_SUBMIT_ERROR: <e>)`; nothing sent | none | §1.9, §1.4 `P_mkt` |
//! | `Rejected{err}` or `Confirmed{err}`, `err` = [`NO_TRADE_IOC`] at index [`FIRST_VENUE_IX`] (`{"InstructionError":[2,{"Custom":210}]}`); ahead of the rows below | `OrderCanceled`, no venue order id | terminal | §1.9 |
//! | `Rejected{reason}` | `OrderRejected(reason)`, the endpoint's text (spec §2.1) | terminal | §1.9, §1.6 |
//! | `Expired` | `OrderCanceled`, no venue order id | pruned | §1.9, §1.6 step 7 |
//! | `Confirmed{err: Some(e)}` | `OrderRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal | §1.9 |
//! | `Confirmed{err: None}` ⇒ [`IocOutcome::Done`] with a venue order id | `OrderAccepted`, `OrderFilled` × k, then `OrderCanceled` iff `canceled` | terminal | §1.9 |
//! | `Confirmed{err: None}` ⇒ [`IocOutcome::Done`] without one | `OrderCanceled`, no venue order id | terminal | §1.9 |
//! | `Confirmed{err: None}` ⇒ [`IocOutcome::Anomaly`] | `OrderAccepted` + `OrderFilled` × k iff a venue order id; no terminal event; error logged | retained | §1.9 |
//! | transport failure | none until a row above | retained | §1.9, §1.6, Inv 5 |
//!
//! A terminal entry is not re-polled, and refuses an identical transaction,
//! until a block-height read passes its `last_valid_block_height`; it is
//! pruned then. The reads: a later submit's blockhash (block height = its
//! `last_valid_block_height` − 150, Solana `MAX_PROCESSING_AGE`) and an
//! `Expired` proof (block height > that entry's `last_valid_block_height`).
//!
//! `OrderFilled` per fill: [`TakerFill`], `side = P.side = 1 − F.side`,
//! `liquidity_side = Taker` (spec §1.9).
//!
//! # Submit (spec §1.4)
//!
//! The DENIED rows are checked synchronously, before `OrderSubmitted`, in
//! this order: not connected; a cached perp instrument; an instrument
//! outside the venue directory; `post_only`; `reduce_only`;
//! `quote_quantity`; a pair other than (LIMIT, IOC), (MARKET, IOC | GTC);
//! a wire quantity ≤ 0 (Invariant 13). Each reason is an
//! `OrderDeniedReason`, rendered. An admitted order's task prices it
//! (LIMIT: the order price; MARKET: `P_mkt` over a fresh book read), signs
//! one `NewSpotOrder` (`ioc = 1`, `order_type = 0`, `edge_price = 0`),
//! inserts its ledger entry, logs `deriverse tx: client_order_id=…
//! signature=… lvbh=…`, then sends and confirms it (spec §1.6). After a
//! `Confirmed` outcome's events, the same task runs one spec §1.8 read.
//!
//! # Account state (spec §1.8)
//!
//! A read is one `get_account_info` of the ClientPrimary account, then one per
//! `SpotOrders` row `(i, temp_id)` with `i` in the directory, of `i`'s `SpotClientInfos`
//! account at `data_slice = (0, 24 + 64·(temp_id + 1))`. Its slot is the least
//! `context.slot` of its calls, an answer that carries none counting as 0. An
//! absent ClientPrimary emits no `AccountState` and logs once at `warn`,
//! naming the account. The balances are [`spot_balances`].
//!
//! A read is emitted (`reported = true`) iff its slot is ≥ the last emitted
//! read's slot and ≥ the highest `Confirmed.slot` whose spec §1.9 events are
//! emitted. Reads run at connect, after each own `Confirmed` outcome's spec
//! §1.9 events, on `query_account`, and every `ACCOUNT_STATE_INTERVAL_SECS`
//! (spec §1.8, §4).
//!
//! # Tasks (spec Invariant 17)
//!
//! Every spawned task (an admitted order's send and poll, the account-state
//! interval, a `query_account` read, a re-poll) is tracked; `stop`,
//! `disconnect` and `dispose` abort and drain them. An aborted poll's ledger
//! entry is retained. The next `connect`, after its spec §1.8 read, restarts
//! the spec §1.6 step-7 poll of every ledger entry neither terminal nor
//! recorded as a spec §1.9 anomaly, and its outcome resolves by the rows
//! above.
//!
//! # Methods (spec §2.4)
//!
//! | Method | Behaviour | Spec |
//! |---|---|---|
//! | `submit_order` | §1.4 mapping, §1.9 events | §1.4, §1.9 |
//! | `submit_order_list` | `OrderDenied(UNSUPPORTED_ORDER_LIST: …)` per order, no `OrderSubmitted` | §1.4 |
//! | `modify_order` | `OrderModifyDenied(DERIVERSE_NOTHING_RESTS)` | §2.4 |
//! | `cancel_order`, `batch_cancel_orders`, `cancel_all_orders` | one `OrderCancelDenied(DERIVERSE_NOTHING_RESTS)` per targeted order (`cancel_all_orders`: the open cached orders of its instrument and side) | §2.4 |
//! | `query_order` | no event; the order's §1.6 step-7 poll resolves it | §2.4, §4 |
//! | `query_account` | a §1.8 read | §1.8 |
//! | `generate_order_status_reports` | a §1.8 `SpotClientInfo` read of the command's instrument, else of every `SpotOrders` row inside the directory: a bid or ask count > 0 ⇒ `Err(DERIVERSE_RESTING_ORDERS)`, else `Ok(vec![])`; `generate_order_status_report` ⇒ `Ok(None)` | §2.4, Inv 16 |
//! | `generate_fill_reports` | the session's emitted `OrderFilled`s as `FillReport`s, filtered per the command | §2.4 |
//! | `generate_position_status_reports` | `Ok(vec![])` | §2.4 |
//! | `generate_mass_status` | the trait's default: the three report sets above; an `Err` propagates under a context naming its set | §2.4 |
//!
//! | `retain_unresolved_submissions` | `true`: a node closes no unacknowledged order of this client (spec Invariant 5) | §2.4 |
//! | `provides_bulk_position_coverage` | `false`: an absent position report is no evidence of a flat position | §2.4 |
//!
//! Cancel, modify, `query_order` and `generate_fill_reports` make no RPC call
//! and build no transaction (spec §2.4).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use drv_models::log::SpotFillOrderReport;
use drv_models::state::spots::spot_infos::SpotClientInfo;
use drv_models::state::types::AssetRecord;
use ed25519_dalek::SigningKey;
use nautilus_common::clients::ExecutionClient;
use nautilus_common::live::runner::get_exec_event_sender;
use nautilus_common::live::runtime::get_runtime;
use nautilus_common::messages::execution::{
    BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
    GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
    ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
};
use nautilus_core::time::{get_atomic_clock_realtime, AtomicTime};
use nautilus_core::{Params, UnixNanos, UUID4};
use nautilus_live::{ExecutionClientCore, ExecutionEventEmitter};
use nautilus_model::accounts::AccountAny;
use nautilus_model::enums::{LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce};
use nautilus_model::events::OrderDeniedReason;
use nautilus_model::identifiers::{
    AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TradeId, Venue, VenueOrderId,
};
use nautilus_model::instruments::{Instrument, InstrumentAny};
use nautilus_model::orders::{Order, OrderAny};
use nautilus_model::reports::{FillReport, OrderStatusReport, PositionStatusReport};
use nautilus_model::types::fixed::mantissa_exponent_to_fixed_i128;
use nautilus_model::types::money::MoneyRaw;
use nautilus_model::types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity};
use solana_pubkey::Pubkey;
use tokio::task::{AbortHandle, JoinHandle};

use crate::common::consts::{DERIVERSE_VENUE, DF, INSTR_SNAPSHOT_LEN, PRICE_PRECISION};
use crate::common::symbol::token_currency;
use crate::config::DeriverseExecClientConfig;
use crate::data::{instrument_from_meta, neg_exponent, price_from_raw};
use crate::decode::client::{
    client_spot_token_balance, decode_client_primary, spot_orders_records,
};
use crate::decode::instr::decode_instr_account;
use crate::decode::logs::{
    decode_program_data_line, decode_reports, logs_truncated, DeriverseLogEvent,
};
use crate::decode::spot::{order_count, spot_client_info, spot_client_info_end};
use crate::rpc::{endpoint_text, SolanaRpc, ENDPOINT_TEXT_CHARS};
use crate::tx::accounts::{
    resolve_directory, resolve_instrument_lut, spot_client_infos_address, InstrMeta, VenueContext,
    VenueDirectory,
};
use crate::tx::build::{
    qty_to_raw, NewSpotOrderArgs, ResolvedLut, TxBuilder, VersionedTransaction, FIRST_VENUE_IX,
};
use crate::tx::keys::{load_signing_key, signer_pubkey};
use crate::tx::send::{SubmitOutcome, TxLedger, TxRecord, TxSender};

/// The order's instrument facts [`map_ioc_logs`] scales by, beyond what its
/// [`InstrMeta`] already carries (`instr_id`, `asset_decs`, `crncy_decs`).
#[derive(Clone, Copy, Debug)]
pub struct IocCtx {
    /// The instrument's `size_precision`.
    pub size_precision: u8,
    /// The instrument's quote currency: the commission's.
    pub quote: Currency,
}

/// One `OrderFilled` (spec §1.9): `trade_id = "{instr_id}-{F.seq_no}"`,
/// `qty = F.qty / 10^asset_decs`, `px = F.price / DF`, `commission = fees /
/// 10^crncy_decs` on the last fill and 0 on the others.
#[derive(Clone, Debug, PartialEq)]
pub struct TakerFill {
    pub trade_id: TradeId,
    pub qty: Quantity,
    pub px: Price,
    pub commission: Money,
}

/// A `Confirmed{err: None}` transaction's logs, mapped (spec §1.9).
#[derive(Clone, Debug, PartialEq)]
pub enum IocOutcome {
    /// Untruncated: a place `P` with `k ≥ 0` fills and no `N`
    /// (`venue_order_id = P.order_id`, `canceled` iff `Σ F.qty < P.qty`), or
    /// log lines with neither a place nor a fill (`venue_order_id = None`, no
    /// fills, `canceled`).
    Done {
        venue_order_id: Option<VenueOrderId>,
        fills: Vec<TakerFill>,
        canceled: bool,
    },
    /// No log lines, truncated logs, an `N`, or a fill without a place (spec
    /// §1.9), or a
    /// fill whose values do not map to NT types (no fills then):
    /// `venue_order_id` and `fills` iff `P` exists; no terminal event; the
    /// ledger entry is retained.
    Anomaly {
        venue_order_id: Option<VenueOrderId>,
        fills: Vec<TakerFill>,
        reason: String,
    },
}

/// Map one spot-client transaction's confirmed logs (spec §1.9). `P` = the
/// first tag-10 line; `F` = the tag-11 lines after `P` (every tag-11 line
/// when there is no `P`); `N` = a tag-12 line after `P` (any tag-12 line when
/// there is no `P`); `fees` = Σ tag-15 `fees`. A fill is ours by its position
/// after `P`: its `client_id` and `order_id` name the matched resting order or
/// the pool (spec §1.5). No log lines at all (a node that returns
/// `meta.logMessages` null, [`SolanaRpc::get_transaction`]) and a fill whose
/// values do not map to NT types are anomalies.
#[must_use]
pub fn map_ioc_logs(logs: &[String], meta: &InstrMeta, ctx: &IocCtx) -> IocOutcome {
    let events: Vec<DeriverseLogEvent> = logs
        .iter()
        .filter_map(|l| decode_program_data_line(l))
        .collect();
    let place_at = events
        .iter()
        .position(|e| matches!(e, DeriverseLogEvent::SpotPlaceOrder(_)));
    let place = place_at.and_then(|i| match events[i] {
        DeriverseLogEvent::SpotPlaceOrder(p) => Some(p),
        _ => None,
    });
    let after_place = &events[place_at.map_or(0, |i| i + 1)..];
    let fill_lines: Vec<SpotFillOrderReport> = after_place
        .iter()
        .filter_map(|e| match e {
            DeriverseLogEvent::SpotFillOrder(f) => Some(*f),
            _ => None,
        })
        .collect();
    let fees: i128 = events
        .iter()
        .map(|e| match e {
            DeriverseLogEvent::SpotFees(f) => i128::from(f.fees),
            _ => 0,
        })
        .sum();

    let mut anomalies = Vec::new();
    if logs.is_empty() {
        anomalies.push("no log messages (meta.logMessages null)".to_string());
    }
    if logs_truncated(logs) {
        anomalies.push("logs truncated".to_string());
    }
    if after_place
        .iter()
        .any(|e| matches!(e, DeriverseLogEvent::SpotNewOrder(_)))
    {
        anomalies.push("SpotNewOrder after the place: a remainder rests".to_string());
    }
    if place.is_none() && !fill_lines.is_empty() {
        anomalies.push(format!(
            "{} SpotFillOrder line(s) without a SpotPlaceOrder",
            fill_lines.len()
        ));
    }

    let venue_order_id = place.map(|p| VenueOrderId::new(p.order_id.to_string()));
    let fills = match place {
        Some(_) => taker_fills(&fill_lines, fees, meta, ctx).unwrap_or_else(|e| {
            anomalies.push(format!("unmappable SpotFillOrder: {e:#}"));
            Vec::new()
        }),
        None => Vec::new(),
    };
    if !anomalies.is_empty() {
        return IocOutcome::Anomaly {
            venue_order_id,
            fills,
            reason: anomalies.join("; "),
        };
    }
    let canceled = place.is_none_or(|p| {
        fill_lines.iter().map(|f| i128::from(f.qty)).sum::<i128>() < i128::from(p.qty)
    });
    IocOutcome::Done {
        venue_order_id,
        fills,
        canceled,
    }
}

fn taker_fills(
    lines: &[SpotFillOrderReport],
    fees: i128,
    meta: &InstrMeta,
    ctx: &IocCtx,
) -> anyhow::Result<Vec<TakerFill>> {
    let qty_exponent = neg_exponent(meta.asset_decs)?;
    let last = lines.len().saturating_sub(1);
    lines
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let qty = u64::try_from(f.qty).with_context(|| format!("qty {}", f.qty))?;
            Ok(TakerFill {
                trade_id: TradeId::new(format!("{}-{}", meta.instr_id, f.seq_no)),
                qty: Quantity::from_mantissa_exponent_checked(
                    qty,
                    qty_exponent,
                    ctx.size_precision,
                )?,
                px: price_from_raw(f.price, PRICE_PRECISION)?,
                commission: money(if i == last { fees } else { 0 }, meta.crncy_decs, ctx.quote)?,
            })
        })
        .collect()
}

/// `mantissa · 10^-decs` in `currency`, checked: the composition NT's
/// `Price`/`Quantity::from_mantissa_exponent_checked` make (`nautilus-model`
/// 0.69.0, `src/types/price.rs:594-609`), which `Money` lacks.
fn money(mantissa: i128, decs: u32, currency: Currency) -> anyhow::Result<Money> {
    let raw = mantissa_exponent_to_fixed_i128(mantissa, neg_exponent(decs)?, currency.precision)?;
    Ok(Money::from_raw_checked(MoneyRaw::try_from(raw)?, currency)?)
}

// ── Apply (spec §1.9) ──────────────────────────────────────────────────────

/// `(instr_id, order_id)`: a venue order.
pub type OrderKey = (u32, i64);

/// `VenueOrderId` = `{instr_id}-{order_id}` (spec §1.9).
#[must_use]
pub fn venue_order_id((instr_id, order_id): OrderKey) -> VenueOrderId {
    VenueOrderId::new(format!("{instr_id}-{order_id}"))
}

/// The order a `VenueOrderId` of this venue names; `None` for any other
/// text.
#[must_use]
pub fn order_key(id: &VenueOrderId) -> Option<OrderKey> {
    let (instr_id, order_id) = id.as_str().split_once('-')?;
    Some((instr_id.parse().ok()?, order_id.parse().ok()?))
}

/// The instrument facts [`apply`] scales a report by.
#[derive(Clone, Copy, Debug)]
pub struct InstrCtx {
    pub asset_decs: u32,
    pub crncy_decs: u32,
    /// The instrument's `size_precision`.
    pub size_precision: u8,
    /// The instrument's quote currency: the commission's.
    pub quote: Currency,
}

/// One resting order of the client (spec §1.9 Table), in raw units.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub side: u8,
    pub price: i64,
    pub quantity: i64,
    pub remaining: i64,
}

/// The client's resting orders, and per instrument `base = (slot, head)`,
/// the last settled order-state read (spec §1.9 Table). [`apply`] moves
/// `entries` and reads `base`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrderTable {
    pub entries: BTreeMap<OrderKey, Entry>,
    pub base: BTreeMap<u32, (u64, i64)>,
}

/// What the ledger holds an applied transaction as (spec §1.9 Apply).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The submit of an order. `wire_price`: the LIMIT price sent, raw;
    /// `None` for a MARKET order, which is sent with `ioc = 1`.
    Submit { wire_price: Option<i64> },
    /// A cancel or a mass cancel.
    Cancel,
    /// No entry of the ledger.
    Other,
}

/// One `OrderFilled` (spec §1.9): `qty = F.qty / 10^asset_decs`, `px =
/// F.price / DF`. Taker: `trade_id = "{instr_id}-{F.seq_no}"`, `commission =
/// fees / 10^crncy_decs` on the submit's last fill and 0 on the others.
/// Maker: `trade_id = "{instr_id}-{F.seq_no}-M"`, `commission = −F.rebates /
/// 10^crncy_decs`.
#[derive(Clone, Debug, PartialEq)]
pub struct Fill {
    pub trade_id: TradeId,
    pub qty: Quantity,
    pub px: Price,
    pub commission: Money,
}

/// One NT event of an applied transaction (spec §1.9), in emission order.
/// The first four are the submit's own order's; the last two an entry's.
#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    /// `OrderAccepted(P.order_id)`.
    Accepted(OrderKey),
    /// `OrderFilled`, taker.
    Filled(OrderKey, Fill),
    /// `OrderUpdated(price = P.price)`: the order rests at another price
    /// than the one sent.
    Updated {
        key: OrderKey,
        quantity: Quantity,
        price: Price,
    },
    /// `OrderCanceled`, with P's venue order id or none.
    Canceled(Option<OrderKey>),
    /// `OrderFilled`, maker, of the entry.
    EntryFilled(OrderKey, Fill),
    /// `OrderCanceled` of the entry; in a cancel or a mass cancel of the
    /// ledger, of the order its line names, an entry or not.
    EntryCanceled(OrderKey),
}

/// What applying a transaction gave (spec §1.9 Apply).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Applied {
    pub effects: Vec<Effect>,
    /// A submit's anomaly row, or truncated or null logs of any other
    /// transaction: why. One `error` record; a ledger entry is retained.
    pub anomaly: Option<String>,
    /// One per line that yields nothing (spec §1.9 Apply, last row): one
    /// `error` record each.
    pub errors: Vec<String>,
}

/// Apply one landed transaction with `err = null` (spec §1.9 Apply): `logs`
/// as `getTransaction` returned them, `role` what the ledger holds it as,
/// `c` the ClientPrimary id (`None`: not read yet, so no line is ours by its
/// `client_id`), `ctxs` the directory's instruments by `instr_id`.
///
/// A submit: `P` = the first tag-10 line; `F` = the tag-11 lines after `P`
/// (every tag-11 line when there is no `P`); `N` = a tag-12 line after `P`
/// (any tag-12 line when there is no `P`); `fees` = Σ tag-15 `fees`. A fill
/// is the submit's by its position after `P`: its `client_id` and `order_id`
/// name the matched resting order or the pool (spec §1.5).
///
/// The caller applies a transaction once, by signature.
pub fn apply(
    table: &mut OrderTable,
    c: Option<u32>,
    role: Role,
    logs: &[String],
    ctxs: &HashMap<u32, InstrCtx>,
) -> Applied {
    let mut out = Applied::default();
    let unread = if logs.is_empty() {
        Some("no log messages (meta.logMessages null)")
    } else if logs_truncated(logs) {
        Some("logs truncated")
    } else {
        None
    };
    let submit = matches!(role, Role::Submit { .. });
    if !submit && unread.is_some() {
        out.anomaly = unread.map(str::to_owned);
        return out;
    }
    let reports = decode_reports(logs);

    // The submit's own lines, and whether they are its first row's.
    let mut anomalies: Vec<String> = unread.map(str::to_owned).into_iter().collect();
    let place_at = reports
        .iter()
        .position(|(e, _)| submit && matches!(e, DeriverseLogEvent::SpotPlaceOrder(_)));
    let place = place_at.and_then(|i| match reports[i].0 {
        DeriverseLogEvent::SpotPlaceOrder(p) => Some(p),
        _ => None,
    });
    let own = if submit {
        &reports[place_at.map_or(0, |i| i + 1)..]
    } else {
        &[]
    };
    let fill_lines: Vec<SpotFillOrderReport> = own
        .iter()
        .filter_map(|(e, _)| match e {
            DeriverseLogEvent::SpotFillOrder(f) => Some(*f),
            _ => None,
        })
        .collect();
    let new = own.iter().find_map(|(e, _)| match e {
        DeriverseLogEvent::SpotNewOrder(n) => Some(*n),
        _ => None,
    });
    let fees: i128 = reports
        .iter()
        .map(|(e, _)| match e {
            DeriverseLogEvent::SpotFees(f) => i128::from(f.fees),
            _ => 0,
        })
        .sum();
    let filled: i128 = fill_lines.iter().map(|f| i128::from(f.qty)).sum();
    let left = place.map_or(0, |p| i128::from(p.qty) - filled);
    // `N.qty` of an `N` the first row admits.
    let rests = match (place, new) {
        (Some(p), Some(n)) if p.ioc == 0 && left > 0 && i128::from(n.qty) == left => Some(n.qty),
        (_, Some(n)) => {
            anomalies.push(format!(
                "SpotNewOrder after the place for {}: the order admits one only with ioc = 0 \
                 and that quantity left",
                n.qty
            ));
            None
        }
        (Some(p), None) if p.ioc == 0 && left > 0 => {
            anomalies.push(format!(
                "no SpotNewOrder for the {left} left of an order with ioc = 0"
            ));
            None
        }
        _ => None,
    };
    if place.is_none() && !fill_lines.is_empty() {
        anomalies.push(format!(
            "{} SpotFillOrder line(s) without a SpotPlaceOrder",
            fill_lines.len()
        ));
    }
    let own_key = place.map(|p| (p.instr_id.0, p.order_id));
    let mut taker = own_key
        .map(|(instr_id, _)| own_fills(&fill_lines, fees, instr_id, ctxs, &mut anomalies))
        .unwrap_or_default()
        .into_iter();

    out.effects.extend(own_key.map(Effect::Accepted));
    // The fourth to seventh rows read an untruncated transaction.
    let read = unread.is_none();
    let of_ledger = role == Role::Cancel;
    // The tag-16 line the lines below it are under: its client and instrument.
    let mut mass = None;
    for (i, (event, instr)) in reports.iter().enumerate() {
        match event {
            DeriverseLogEvent::SpotPlaceOrder(_) | DeriverseLogEvent::SwapOrder(_) => mass = None,
            DeriverseLogEvent::SpotFillOrder(f) => {
                if let (Some(key), true) = (own_key, place_at.is_some_and(|at| i > at)) {
                    if let Some(Some(fill)) = taker.next() {
                        out.effects.push(Effect::Filled(key, fill));
                    }
                }
                if read && c == Some(f.client_id.0) {
                    maker_fill(table, f, *instr, ctxs, &mut out);
                }
            }
            DeriverseLogEvent::SpotOrderCancel(r) => {
                mass = None;
                if read {
                    let (key, ours) = ((r.instr_id.0, r.order_id), c == Some(r.client_id.0));
                    cancel_line(table, key, r.seq_no, of_ledger, ours, &mut out.effects);
                }
            }
            DeriverseLogEvent::SpotOrderRevoke(r) if read && c == Some(r.client_id.0) => {
                match instr {
                    Some(instr_id) => {
                        let key = (*instr_id, r.order_id);
                        cancel_line(table, key, r.seq_no, false, true, &mut out.effects);
                    }
                    None => out.errors.push(format!(
                        "SpotOrderRevoke of our order {} (seq_no {}) has no instrument",
                        r.order_id, r.seq_no
                    )),
                }
            }
            DeriverseLogEvent::SpotPlaceMassCancel(h) => {
                mass = Some((h.client_id.0, h.instr_id.0));
            }
            DeriverseLogEvent::SpotMassCancel(r) if read => {
                if let Some((client, instr_id)) = mass {
                    let (key, ours) = ((instr_id, r.order_id), c == Some(client));
                    cancel_line(table, key, r.seq_no, of_ledger, ours, &mut out.effects);
                }
            }
            _ => {}
        }
    }

    let Role::Submit { wire_price } = role else {
        return out;
    };
    if !anomalies.is_empty() {
        out.anomaly = Some(anomalies.join("; "));
        return out;
    }
    match (place, rests) {
        (Some(p), Some(remaining)) => {
            let key = (p.instr_id.0, p.order_id);
            let entry = Entry {
                side: p.side,
                price: p.price,
                quantity: p.qty,
                remaining,
            };
            table.entries.insert(key, entry);
            if wire_price != Some(p.price) {
                let update = ctxs
                    .get(&key.0)
                    .with_context(|| format!("instrument {} not in the venue directory", key.0))
                    .and_then(|ctx| {
                        let price = price_from_raw(p.price, PRICE_PRECISION)?;
                        Ok((quantity(p.qty, ctx)?, price))
                    });
                match update {
                    Ok((quantity, price)) => out.effects.push(Effect::Updated {
                        key,
                        quantity,
                        price,
                    }),
                    Err(e) => out.errors.push(format!(
                        "order {} rests at raw price {}, not the {wire_price:?} sent: no \
                         OrderUpdated: {e:#}",
                        venue_order_id(key),
                        p.price
                    )),
                }
            }
        }
        (Some(p), None) if filled < i128::from(p.qty) => {
            out.effects.push(Effect::Canceled(own_key));
        }
        (Some(_), None) => {}
        (None, _) => out.effects.push(Effect::Canceled(None)),
    }
    out
}

impl OrderTable {
    /// `seq_no` is below `instr_id`'s `base.head`: the settled read already
    /// holds its report (spec §1.9 Apply).
    fn below_head(&self, instr_id: u32, seq_no: i64) -> bool {
        self.base
            .get(&instr_id)
            .is_some_and(|(_, head)| seq_no < *head)
    }
}

/// One taker [`Fill`] per `F` of a submit, `None` for one the mapping does
/// not convert (its reason goes to `anomalies`); `fees` on the last one it
/// converts.
fn own_fills(
    lines: &[SpotFillOrderReport],
    fees: i128,
    instr_id: u32,
    ctxs: &HashMap<u32, InstrCtx>,
    anomalies: &mut Vec<String>,
) -> Vec<Option<Fill>> {
    let mut fills: Vec<Option<Fill>> = lines
        .iter()
        .map(|f| {
            fill(f, instr_id, "", 0, ctxs)
                .map_err(|e| anomalies.push(format!("unmappable SpotFillOrder: {e:#}")))
                .ok()
        })
        .collect();
    let last = fills.iter_mut().rev().flatten().next();
    if let (Some(last), Some(ctx)) = (last, ctxs.get(&instr_id)) {
        match money(fees, ctx.crncy_decs, ctx.quote) {
            Ok(commission) => last.commission = commission,
            Err(e) => anomalies.push(format!("unmappable SpotFees total {fees}: {e:#}")),
        }
    }
    fills
}

/// One tag-11 line as a [`Fill`]: `trade_id =
/// "{instr_id}-{F.seq_no}{suffix}"`, `commission = commission_raw /
/// 10^crncy_decs`.
fn fill(
    f: &SpotFillOrderReport,
    instr_id: u32,
    suffix: &str,
    commission_raw: i128,
    ctxs: &HashMap<u32, InstrCtx>,
) -> anyhow::Result<Fill> {
    let ctx = ctxs
        .get(&instr_id)
        .with_context(|| format!("instrument {instr_id} not in the venue directory"))?;
    Ok(Fill {
        trade_id: TradeId::new(format!("{instr_id}-{}{suffix}", f.seq_no)),
        qty: quantity(f.qty, ctx)?,
        px: price_from_raw(f.price, PRICE_PRECISION)?,
        commission: money(commission_raw, ctx.crncy_decs, ctx.quote)?,
    })
}

/// A raw asset amount as a `Quantity` of the instrument.
fn quantity(raw: i64, ctx: &InstrCtx) -> anyhow::Result<Quantity> {
    let mantissa = u64::try_from(raw).with_context(|| format!("qty {raw}"))?;
    Ok(Quantity::from_mantissa_exponent_checked(
        mantissa,
        neg_exponent(ctx.asset_decs)?,
        ctx.size_precision,
    )?)
}

/// A tag-11 line of ours (spec §1.9 Apply, the fourth and seventh rows): the
/// maker fill of the entry it names, when the entry admits it.
fn maker_fill(
    table: &mut OrderTable,
    f: &SpotFillOrderReport,
    instr: Option<u32>,
    ctxs: &HashMap<u32, InstrCtx>,
    out: &mut Applied,
) {
    let Some(instr_id) = instr else {
        out.errors.push(format!(
            "SpotFillOrder of our order {} (seq_no {}) has no instrument",
            f.order_id, f.seq_no
        ));
        return;
    };
    let key = (instr_id, f.order_id);
    if table.below_head(instr_id, f.seq_no) {
        return;
    }
    let Some(entry) = table.entries.get_mut(&key) else {
        return;
    };
    let admitted = if f.side == entry.side && f.qty <= entry.remaining {
        fill(f, instr_id, "-M", -i128::from(f.rebates), ctxs)
    } else {
        Err(anyhow::anyhow!(
            "the entry is on side {} with {} remaining",
            entry.side,
            entry.remaining
        ))
    };
    match admitted {
        Ok(fill) => {
            entry.remaining -= f.qty;
            if entry.remaining == 0 {
                table.entries.remove(&key);
            }
            out.effects.push(Effect::EntryFilled(key, fill));
        }
        Err(e) => out.errors.push(format!(
            "SpotFillOrder (side {}, qty {}, seq_no {}) of {} is not applied: {e:#}",
            f.side,
            f.qty,
            f.seq_no,
            venue_order_id(key)
        )),
    }
}

/// A line that takes `key` off the book (spec §1.9 Apply, the fifth row).
/// `of_ledger`: a tag-13 or tag-17 line of a cancel or a mass cancel of the
/// ledger, read whatever its `seq_no` and whether or not `key` is an entry.
/// Any other line is read iff it is ours, at or past its instrument's base
/// head, and names an entry.
fn cancel_line(
    table: &mut OrderTable,
    key: OrderKey,
    seq_no: i64,
    of_ledger: bool,
    ours: bool,
    effects: &mut Vec<Effect>,
) {
    if of_ledger {
        table.entries.remove(&key);
    } else if !ours || table.below_head(key.0, seq_no) || table.entries.remove(&key).is_none() {
        return;
    }
    effects.push(Effect::EntryCanceled(key));
}

/// Spot `AccountState` balances (spec §1.8), one per token `t` of the
/// directory's instruments, in token-id order, raw `10^-decs(t)` units:
/// `total = R + A + O`, `locked = O`, `free = R + A`, where `R` = the Token
/// row value of `t`, `A` = Σ over `infos` of `t`'s `avail_*_tokens`, `O` = Σ
/// of `t`'s `in_orders_*_tokens`. `infos` pairs each `SpotOrders` row's
/// `instr_id` with its `SpotClientInfo`, as [`read_spot_state`] reads them
/// against this same `dir` — it owns the owner and directory checks. An
/// `instr_id` outside `dir` is `Err`.
pub fn spot_balances(
    records: &[AssetRecord],
    infos: &[(u32, SpotClientInfo)],
    dir: &VenueDirectory,
) -> anyhow::Result<Vec<AccountBalance>> {
    // t → (R + A, O), raw.
    let mut sums: BTreeMap<u32, (i128, i128)> = dir
        .instruments
        .values()
        .flat_map(|m| [m.asset_token_id, m.crncy_token_id])
        .map(|t| {
            let row = client_spot_token_balance(records, t).map_or(0, i128::from);
            (t, (row, 0))
        })
        .collect();
    for (instr_id, info) in infos {
        let meta = dir
            .instruments
            .get(instr_id)
            .with_context(|| format!("instrument {instr_id} not in the venue directory"))?;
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
            let (free, locked) = sums.entry(t).or_default();
            *free += i128::from(avail);
            *locked += i128::from(in_orders);
        }
    }
    let mut codes = HashMap::new();
    sums.into_iter()
        .map(|(t, (free, locked))| {
            let token = dir
                .tokens
                .get(&t)
                .with_context(|| format!("token {t} missing from the venue directory"))?;
            let currency = token_currency(&token.ticker, token.decimals);
            if let Some((t0, mint0)) = codes.insert(currency.code, (t, token.mint)) {
                log::warn!(
                    "deriverse: tokens {t0} (mint {mint0}) and {t} (mint {}) share currency \
                     code {}: two balances of one currency, NT keeps the last \
                     [log:shared-currency-code]",
                    token.mint,
                    currency.code
                );
            }
            let m = |raw: i128| money(raw, token.decimals, currency);
            Ok(AccountBalance::new_checked(
                m(free + locked)?,
                m(locked)?,
                m(free)?,
            )?)
        })
        .collect()
}

/// The MARKET bound `P_mkt` over the spot level-0 `bid`/`ask` raw prices
/// (spec §1.4), `bps` = `market_slippage_bps`: buy
/// `⌈ask·(10 000 + bps) / 10 000⌉`, sell `⌊bid·(10 000 − bps) / 10 000⌋`.
/// `None` without a two-sided book (or a bound outside `i64`).
#[must_use]
pub fn market_price_raw(
    bid: Option<i64>,
    ask: Option<i64>,
    side: OrderSide,
    bps: u32,
) -> Option<i64> {
    let (Some(bid), Some(ask)) = (bid, ask) else {
        return None;
    };
    let bps = i128::from(bps);
    let bound = match side {
        OrderSide::Buy => {
            let n = i128::from(ask) * (10_000 + bps);
            -(-n).div_euclid(10_000) // ⌈n / d⌉ = −⌊−n / d⌋
        }
        OrderSide::Sell => (i128::from(bid) * (10_000 - bps)).div_euclid(10_000),
    };
    i64::try_from(bound).ok()
}

// ── Execution client (spec §2.4) ───────────────────────────────────────────

/// Seconds between periodic spec §1.8 account-state reads (spec §4).
pub const ACCOUNT_STATE_INTERVAL_SECS: u64 = 30;

// Reasons of every event but `OrderDenied` (spec §1.9, §2.4). Each value is
// its name and meets the consuming strategy's reject-reason contract (spec
// Invariant 6, §6).

/// MARKET without a two-sided book (spec §1.4 `P_mkt`, §1.9 pre-send row).
pub const DERIVERSE_NO_QUOTE: &str = "DERIVERSE_NO_QUOTE";
/// `DERIVERSE_SUBMIT_ERROR: <e>`: a pre-send read, blockhash or build error
/// (spec §1.9 pre-send row).
pub const DERIVERSE_SUBMIT_ERROR: &str = "DERIVERSE_SUBMIT_ERROR";
/// `DERIVERSE_PROGRAM_ERROR: <e>`: `Confirmed{err: Some(e)}` (spec §1.9).
pub const DERIVERSE_PROGRAM_ERROR: &str = "DERIVERSE_PROGRAM_ERROR";
/// drv-errors `DeriverseErrorKind::NoTradeIOC` (`code = 210`, "No Trade
/// (IOC)"): the IOC traded nothing (spec §1.9).
pub const NO_TRADE_IOC: u32 = 210;
/// Cancel and modify: nothing rests (spec §2.4).
pub const DERIVERSE_NOTHING_RESTS: &str = "DERIVERSE_NOTHING_RESTS";
/// Order-status reports: a resting order exists (spec §2.4).
pub const DERIVERSE_RESTING_ORDERS: &str = "DERIVERSE_RESTING_ORDERS";

/// `err`, a transaction error (compact JSON), is [`NO_TRADE_IOC`] raised by
/// the spot-order instruction, index [`FIRST_VENUE_IX`] of its transaction.
fn is_no_trade_ioc(err: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(err).is_ok_and(|v| {
        v == serde_json::json!({"InstructionError": [FIRST_VENUE_IX, {"Custom": NO_TRADE_IOC}]})
    })
}

/// One spec §1.8 account-state read.
#[derive(Clone)]
pub struct SpotState {
    /// The least `context.slot` of the read's calls.
    pub slot: u64,
    /// The ClientPrimary account's asset records.
    pub records: Vec<AssetRecord>,
    /// `(instr_id, row)` per read `SpotOrders` row.
    pub infos: Vec<(u32, SpotClientInfo)>,
    /// Wall-clock time at which the read's last response arrived.
    pub ts: UnixNanos,
}

/// Read the spot account state (spec §1.8): the ClientPrimary account, then
/// the `SpotClientInfo` row of each `SpotOrders` row (of `instrs` only, when
/// given). `Ok(None)`: no ClientPrimary account, logged once at warn. A
/// `SpotOrders` row whose instrument is outside the venue directory is
/// skipped with a warn. A row owned by another client than the header's
/// `id` is `Err`.
pub async fn read_spot_state(
    rpc: &dyn SolanaRpc,
    ctx: &VenueContext,
    instrs: Option<&[u32]>,
    clock: &AtomicTime,
) -> anyhow::Result<Option<SpotState>> {
    let version = ctx.dir.version;
    let primary = ctx.client_primary.to_string();
    let Some((mut slot, bytes)) = rpc.get_account_info(&primary, None).await? else {
        log::warn!(
            "deriverse: no ClientPrimary account {primary}: no AccountState (run drv-setup)"
        );
        return Ok(None);
    };
    let mut ts = clock.get_time_ns();
    let (header, records) = decode_client_primary(&bytes, version)?;
    let mut infos = Vec::new();
    for (instr_id, temp_id) in spot_orders_records(&records) {
        if instrs.is_some_and(|ids| !ids.contains(&instr_id)) {
            continue;
        }
        let Some(meta) = ctx.dir.instruments.get(&instr_id) else {
            log::warn!(
                "deriverse: SpotOrders row of instr {instr_id} (temp_id {temp_id}) is outside \
                 the venue directory: skipped; its available and in-orders tokens are not in \
                 the AccountState, nor its resting orders in the status reports \
                 [log:outside-row-skip]"
            );
            continue;
        };
        let address = spot_client_infos_address(&ctx.dir, meta);
        let (info_slot, info_bytes) = rpc
            .get_account_info(
                &address.to_string(),
                Some((0, spot_client_info_end(temp_id))),
            )
            .await?
            .with_context(|| format!("no SpotClientInfos account {address} (instr {instr_id})"))?;
        ts = clock.get_time_ns();
        slot = slot.min(info_slot);
        let info = spot_client_info(&info_bytes, version, instr_id, temp_id)?;
        anyhow::ensure!(
            info.client.0 == header.id.0,
            "SpotClientInfo of instr {instr_id} belongs to client {}, not {}",
            info.client.0,
            header.id.0
        );
        infos.push((instr_id, info));
    }
    Ok(Some(SpotState {
        slot,
        records,
        infos,
        ts,
    }))
}

/// The spec §1.8 emission gate.
#[derive(Debug, Default)]
struct EmitGate {
    /// The last emitted read's slot.
    last_read_slot: u64,
    /// The highest `Confirmed.slot` whose spec §1.9 events are emitted.
    max_confirmed_slot: u64,
}

/// The per-connect venue session; every `connect` builds a new one.
struct Transport {
    rpc: Arc<dyn SolanaRpc>,
    ctx: Arc<VenueContext>,
    key: Arc<SigningKey>,
    /// The spot instruments, with the facts [`map_ioc_logs`] scales by.
    instruments: HashMap<InstrumentId, (InstrMeta, IocCtx)>,
    /// One entry per `instruments` meta: `open_transport` fills both in one
    /// loop.
    luts: HashMap<u32, ResolvedLut>,
    sender: TxSender<dyn SolanaRpc>,
}

/// One account-state read and its emission, owned by the task that runs it.
#[derive(Clone)]
struct AccountReader {
    transport: Arc<Transport>,
    gate: Arc<Mutex<EmitGate>>,
    emitter: ExecutionEventEmitter,
    clock: &'static AtomicTime,
}

impl AccountReader {
    /// A spec §1.8 read, emitted (`reported = true`) iff its slot is ≥ the
    /// last emitted read's and ≥ the highest emitted `Confirmed.slot`.
    async fn read_and_emit(&self) -> anyhow::Result<()> {
        let t = &self.transport;
        let Some(state) = read_spot_state(&*t.rpc, &t.ctx, None, self.clock).await? else {
            return Ok(());
        };
        let balances = spot_balances(&state.records, &state.infos, &t.ctx.dir)?;
        let mut gate = self.gate.lock().expect("emit gate lock");
        if state.slot < gate.last_read_slot || state.slot < gate.max_confirmed_slot {
            log::debug!(
                "deriverse: account read at slot {} not emitted ({gate:?})",
                state.slot
            );
            return Ok(());
        }
        self.emitter
            .emit_account_state(balances, Vec::new(), true, state.ts, None);
        gate.last_read_slot = state.slot;
        Ok(())
    }

    async fn read_and_emit_logged(&self) {
        if let Err(e) = self.read_and_emit().await {
            log::error!("deriverse: account-state read failed: {e:#}");
        }
    }
}

/// One admitted order's send path (spec §1.4, §1.6, §1.9), owned by the
/// task that runs it.
struct Submitter {
    transport: Arc<Transport>,
    ledger: Arc<TxLedger<ClientOrderId>>,
    anomalies: Arc<Mutex<HashSet<ClientOrderId>>>,
    fills: Arc<Mutex<Vec<FillReport>>>,
    /// The spec §1.8 read after a `Confirmed` outcome's events.
    reader: AccountReader,
    emitter: ExecutionEventEmitter,
    clock: &'static AtomicTime,
    compute_unit_limit: u32,
    priority_fee_microlamports: u64,
    memo_tag: bool,
    market_slippage_bps: u32,
}

/// The spec §1.9 pre-send reason of a read, blockhash or build error.
fn submit_error(e: &anyhow::Error) -> String {
    format!("{DERIVERSE_SUBMIT_ERROR}: {e:#}")
}

impl Submitter {
    /// Price, sign, record, send, confirm, then the outcome's events.
    async fn run(self, order: OrderAny, meta: InstrMeta, ioc: IocCtx, wire_qty_raw: i64) {
        let cid = order.client_order_id();
        let (tx, lvbh) = match self.build(&order, &meta, wire_qty_raw).await {
            Ok(built) => built,
            Err(reason) => {
                let ts = self.clock.get_time_ns();
                self.emitter.emit_order_rejected(&order, &reason, ts, false);
                return;
            }
        };
        let signature = tx.signature_base58();
        let record = TxRecord {
            signature: signature.clone(),
            venue_order_id: None,
            last_valid_block_height: lvbh,
        };
        // Spec §1.9 pre-send build-error row: nothing sent, no ledger entry.
        if let Err(holder) = self.ledger.insert_before_send(cid, record) {
            let e = anyhow::anyhow!("transaction identical to {holder}'s ({signature})");
            let ts = self.clock.get_time_ns();
            self.emitter
                .emit_order_rejected(&order, &submit_error(&e), ts, false);
            return;
        }
        log::info!("deriverse tx: client_order_id={cid} signature={signature} lvbh={lvbh}");
        let sender = &self.transport.sender;
        let outcome = match sender.submit_and_confirm(&tx, lvbh).await {
            Ok(outcome) => outcome,
            // Sent, outcome unknown (spec §1.9 transport-failure row).
            Err(e) => {
                log::warn!("deriverse: {cid} send of {signature} failed ({e:#}): polling it");
                self.poll_and_resolve(&order, &meta, &ioc, &signature, lvbh)
                    .await;
                return;
            }
        };
        let ts = self.clock.get_time_ns();
        self.resolve_outcome(outcome, &order, &meta, &ioc, ts).await;
    }

    /// The spec §1.6 step-7 poll of a sent order, then its outcome's events:
    /// the transport-failure fallthrough and the reconnect re-poll (spec
    /// Invariant 17).
    async fn poll_and_resolve(
        &self,
        order: &OrderAny,
        meta: &InstrMeta,
        ioc: &IocCtx,
        signature: &str,
        lvbh: u64,
    ) {
        let outcome = self.transport.sender.poll_to_outcome(signature, lvbh).await;
        let ts = self.clock.get_time_ns();
        self.resolve_outcome(outcome.into(), order, meta, ioc, ts)
            .await;
    }

    /// The signed transaction and its `last_valid_block_height`; `Err` is
    /// the spec §1.9 pre-send reason. LIMIT sends the order price, MARKET
    /// `P_mkt` (spec §1.4).
    async fn build(
        &self,
        order: &OrderAny,
        meta: &InstrMeta,
        wire_qty_raw: i64,
    ) -> Result<(VersionedTransaction, u64), String> {
        let price = match order.order_type() {
            // `NewSpotOrderArgs.price` is display f64; `price_to_raw`'s
            // round trip returns the raw bound exactly below 2^51 raw.
            OrderType::Market => {
                self.market_price_raw(order.order_side(), meta).await? as f64 / DF as f64
            }
            // `admit` passes LIMIT and MARKET only, and a LIMIT order
            // carries its price.
            _ => order.price().expect("a LIMIT order's price").as_f64(),
        };
        self.sign(order, meta, price, wire_qty_raw)
            .await
            .map_err(|e| submit_error(&e))
    }

    /// `P_mkt` over a fresh read of the instrument's book (spec §1.4).
    async fn market_price_raw(&self, side: OrderSide, meta: &InstrMeta) -> Result<i64, String> {
        let t = &self.transport;
        let read = async {
            let account = meta.account.to_string();
            let (slot, bytes) = t
                .rpc
                .get_account_info(&account, Some((0, INSTR_SNAPSHOT_LEN as u64)))
                .await?
                .with_context(|| format!("no instrument account {account}"))?;
            decode_instr_account(&bytes, slot, t.ctx.dir.version)
        };
        let snap = read.await.map_err(|e| submit_error(&e))?;
        market_price_raw(
            snap.spot_bids.top().map(|l| l.px),
            snap.spot_asks.top().map(|l| l.px),
            side,
            self.market_slippage_bps,
        )
        .ok_or_else(|| DERIVERSE_NO_QUOTE.to_string())
    }

    /// One `NewSpotOrder` (`ioc = 1`, `order_type = 0`, `edge_price = 0`,
    /// amount `wire_qty_raw`), signed against a blockhash read for it.
    async fn sign(
        &self,
        order: &OrderAny,
        meta: &InstrMeta,
        price: f64,
        wire_qty_raw: i64,
    ) -> anyhow::Result<(VersionedTransaction, u64)> {
        let t = &self.transport;
        let side = match order.order_side() {
            OrderSide::Buy => 0,
            OrderSide::Sell => 1,
        };
        let (hash, lvbh) = t.rpc.get_latest_blockhash().await?;
        let builder = TxBuilder {
            ctx: &t.ctx,
            compute_unit_limit: self.compute_unit_limit,
            compute_unit_price_microlamports: self.priority_fee_microlamports,
            memo_tag: self.memo_tag,
        };
        let ix = builder.new_spot_order_ix_raw(
            &NewSpotOrderArgs {
                instr_id: meta.instr_id,
                side,
                ioc: 1,
                order_type: 0,
                price,
                qty: order.quantity().as_f64(),
                edge_price: 0.0,
            },
            wire_qty_raw,
        )?;
        let lut = std::slice::from_ref(&t.luts[&meta.instr_id]);
        Ok((builder.build_signed_tx(&[ix], &t.key, &hash, lut)?, lvbh))
    }

    /// The spec §1.9 row of a sent order's outcome; every event carries
    /// `ts`. A terminal row marks its entry, a pruned row prunes it, before
    /// it emits. A `Confirmed` outcome raises `max_confirmed_slot` to its
    /// slot before its events (a read emits under the gate lock, so none
    /// below the slot follows them), then runs one spec §1.8 read after
    /// them.
    async fn resolve_outcome(
        &self,
        outcome: SubmitOutcome,
        order: &OrderAny,
        meta: &InstrMeta,
        ioc: &IocCtx,
        ts: UnixNanos,
    ) {
        let cid = order.client_order_id();
        let confirmed = matches!(outcome, SubmitOutcome::Confirmed { .. });
        if let SubmitOutcome::Confirmed { slot, .. } = outcome {
            let mut gate = self.reader.gate.lock().expect("emit gate lock");
            gate.max_confirmed_slot = gate.max_confirmed_slot.max(slot);
        }
        match outcome {
            SubmitOutcome::Rejected { err: Some(e), .. }
            | SubmitOutcome::Confirmed { err: Some(e), .. }
                if is_no_trade_ioc(&e) =>
            {
                self.ledger.mark_terminal(&cid);
                self.emitter.emit_order_canceled(order, None, ts);
            }
            SubmitOutcome::Rejected { reason, .. } => {
                self.ledger.mark_terminal(&cid);
                self.emitter.emit_order_rejected(order, &reason, ts, false);
            }
            SubmitOutcome::Expired => {
                // The expiry proof read a block height past the entry's lvbh.
                if let Some(r) = self.ledger.prune_terminal(&cid) {
                    self.ledger.prune_passed(r.last_valid_block_height + 1);
                }
                self.emitter.emit_order_canceled(order, None, ts);
            }
            SubmitOutcome::Confirmed { err: Some(e), .. } => {
                self.ledger.mark_terminal(&cid);
                let reason = format!(
                    "{DERIVERSE_PROGRAM_ERROR}: {}",
                    endpoint_text([e.as_str()], ENDPOINT_TEXT_CHARS)
                );
                self.emitter.emit_order_rejected(order, &reason, ts, false);
            }
            SubmitOutcome::Confirmed {
                slot,
                logs,
                err: None,
            } => {
                self.emit_ioc(map_ioc_logs(&logs, meta, ioc), order, ioc, slot, ts);
            }
        }
        if confirmed {
            self.reader.read_and_emit_logged().await;
        }
    }

    /// The spec §1.9 `Confirmed{err: None}` rows. `Done` marks the entry
    /// terminal; `Anomaly` logs at error, binds the venue order id, retains
    /// the entry and records it in `anomalies`. Then `OrderAccepted` and one
    /// `OrderFilled` per fill iff a venue order id, and `OrderCanceled` iff
    /// `Done` with `canceled`.
    fn emit_ioc(
        &self,
        outcome: IocOutcome,
        order: &OrderAny,
        ioc: &IocCtx,
        slot: u64,
        ts: UnixNanos,
    ) {
        let cid = order.client_order_id();
        let (venue_order_id, fills, canceled) = match outcome {
            IocOutcome::Done {
                venue_order_id,
                fills,
                canceled,
            } => {
                self.ledger.mark_terminal(&cid);
                (venue_order_id, fills, canceled)
            }
            IocOutcome::Anomaly {
                venue_order_id,
                fills,
                reason,
            } => {
                let signature = self
                    .ledger
                    .get(&cid)
                    .map(|r| r.signature)
                    .unwrap_or_default();
                log::error!(
                    "deriverse: {cid} tx {signature} confirmed at slot {slot}: {reason}; \
                     no terminal event, ledger entry retained"
                );
                self.anomalies.lock().expect("anomalies lock").insert(cid);
                (venue_order_id, fills, false)
            }
        };
        if let Some(vid) = venue_order_id {
            self.emitter.emit_order_accepted(order, vid, ts);
            for f in fills {
                self.fills.lock().expect("fills lock").push(FillReport::new(
                    self.emitter.account_id(),
                    order.instrument_id(),
                    vid,
                    f.trade_id,
                    order.order_side(),
                    f.qty,
                    f.px,
                    f.commission,
                    LiquiditySide::Taker,
                    Some(cid),
                    None,
                    ts,
                    self.clock.get_time_ns(),
                    None,
                ));
                self.emitter.emit_order_filled(
                    order,
                    vid,
                    None,
                    f.trade_id,
                    f.qty,
                    f.px,
                    ioc.quote,
                    Some(f.commission),
                    LiquiditySide::Taker,
                    ts,
                );
            }
        }
        if canceled {
            self.emitter.emit_order_canceled(order, venue_order_id, ts);
        }
    }
}

/// Every task the client spawns (spec Invariant 17).
#[derive(Clone, Default)]
struct TaskRegistry(Arc<Mutex<Vec<JoinHandle<()>>>>);

impl TaskRegistry {
    /// Spawn on the calling runtime (NT's, in a node), else on NT's.
    fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static) {
        let handle = match tokio::runtime::Handle::try_current() {
            Ok(rt) => rt.spawn(fut),
            Err(_) => get_runtime().spawn(fut),
        };
        let mut tasks = self.0.lock().expect("task registry lock");
        tasks.retain(|h| !h.is_finished());
        tasks.push(handle);
    }

    /// Abort and drain every task.
    fn abort_all(&self) {
        for h in self.0.lock().expect("task registry lock").drain(..) {
            h.abort();
        }
    }

    /// The tasks not yet finished.
    fn count(&self) -> usize {
        let mut tasks = self.0.lock().expect("task registry lock");
        tasks.retain(|h| !h.is_finished());
        tasks.len()
    }

    fn abort_handles(&self) -> Vec<AbortHandle> {
        self.0
            .lock()
            .expect("task registry lock")
            .iter()
            .map(JoinHandle::abort_handle)
            .collect()
    }
}

/// The Deriverse spot execution client, IOC-only (spec §2.4).
pub struct DeriverseExecutionClient {
    core: ExecutionClientCore,
    emitter: ExecutionEventEmitter,
    config: DeriverseExecClientConfig,
    clock: &'static AtomicTime,
    tasks: TaskRegistry,
    transport: Option<Arc<Transport>>,
    /// [`Self::with_rpc`]: the RPC client and signer `connect` uses instead
    /// of the configured ones.
    seam: Option<(Arc<dyn SolanaRpc>, Arc<SigningKey>)>,
    /// `ClientOrderId → TxRecord` (spec Invariant 11).
    ledger: Arc<TxLedger<ClientOrderId>>,
    /// Ledger entries of the spec §1.9 retained row whose events were
    /// emitted.
    anomalies: Arc<Mutex<HashSet<ClientOrderId>>>,
    /// One `FillReport` per emitted `OrderFilled`.
    fills: Arc<Mutex<Vec<FillReport>>>,
    emit_gate: Arc<Mutex<EmitGate>>,
}

impl fmt::Debug for DeriverseExecutionClient {
    /// Ids and the signer pubkey only (spec Invariant 10).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let signer = self
            .transport
            .as_ref()
            .map(|t| t.ctx.signer)
            .or_else(|| self.seam.as_ref().map(|(_, key)| signer_pubkey(key)));
        f.debug_struct("DeriverseExecutionClient")
            .field("client_id", &self.core.client_id)
            .field("account_id", &self.core.account_id)
            .field("signer", &signer.map(|p| p.to_string()))
            .finish_non_exhaustive()
    }
}

impl DeriverseExecutionClient {
    /// A client around `core`; no I/O. `Err` at a `market_slippage_bps` of
    /// 10 000 or more: a MARKET sell's bound would be zero or below (spec
    /// §1.4 `P_mkt`).
    pub fn new(
        core: ExecutionClientCore,
        config: DeriverseExecClientConfig,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.market_slippage_bps < 10_000,
            "DeriverseExecClientConfig.market_slippage_bps is {}: at 10000 or more a MARKET \
             sell's bound is zero or below",
            config.market_slippage_bps
        );
        let clock = get_atomic_clock_realtime();
        let emitter = ExecutionEventEmitter::new(
            clock,
            core.trader_id,
            core.account_id,
            core.account_type,
            core.base_currency,
        );
        Ok(Self {
            core,
            emitter,
            config,
            clock,
            tasks: TaskRegistry::default(),
            transport: None,
            seam: None,
            ledger: Arc::new(TxLedger::new()),
            anomalies: Arc::default(),
            fills: Arc::default(),
            emit_gate: Arc::default(),
        })
    }

    /// `connect` uses `rpc` and `key` instead of the configured RPC client
    /// and keypair file. The config's `commitment` is not read on this path:
    /// `rpc` carries its own, and one that reads below `confirmed` voids the
    /// expiry proof (spec Invariant 5).
    #[must_use]
    pub fn with_rpc(mut self, rpc: Arc<dyn SolanaRpc>, key: SigningKey) -> Self {
        self.seam = Some((rpc, Arc::new(key)));
        self
    }

    /// Ledger entries not marked terminal (spec Invariant 11).
    #[doc(hidden)]
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.ledger.entries().len()
    }

    /// Spawned tasks not yet finished (spec Invariant 17).
    #[doc(hidden)]
    #[must_use]
    pub fn task_count(&self) -> usize {
        self.tasks.count()
    }

    #[doc(hidden)]
    #[must_use]
    pub fn task_abort_handles(&self) -> Vec<AbortHandle> {
        self.tasks.abort_handles()
    }

    /// The last emitted account-state read's slot (spec §1.8).
    #[doc(hidden)]
    #[must_use]
    pub fn last_read_slot(&self) -> u64 {
        self.emit_gate
            .lock()
            .expect("emit gate lock")
            .last_read_slot
    }

    /// The RPC client, the signer, the venue directory, the spot
    /// instruments and their LUTs.
    async fn open_transport(&self) -> anyhow::Result<Transport> {
        let cfg = &self.config;
        let (rpc, key): (Arc<dyn SolanaRpc>, Arc<SigningKey>) = match &self.seam {
            Some((rpc, key)) => (Arc::clone(rpc), Arc::clone(key)),
            None => {
                let rpc = cfg.rpc_client()?;
                let path = cfg
                    .keypair_path
                    .as_deref()
                    .context("DeriverseExecClientConfig.keypair_path is not set")?;
                (Arc::new(rpc), Arc::new(load_signing_key(path)?))
            }
        };
        let program_id = Pubkey::from_str(&cfg.effective_program_id())
            .context("program_id is not a base58 pubkey")?;
        let dir = resolve_directory(&*rpc, &program_id, cfg.effective_program_version()).await?;
        let ctx = Arc::new(VenueContext::new(dir, signer_pubkey(&key)));
        let ts_init = self.clock.get_time_ns();
        let mut instruments = HashMap::new();
        let mut luts = HashMap::new();
        for meta in ctx.dir.instruments.values() {
            let Some((id, instrument)) = instrument_from_meta(meta, &ctx.dir, ts_init) else {
                continue;
            };
            luts.insert(meta.instr_id, resolve_instrument_lut(&*rpc, meta).await?);
            let ioc = IocCtx {
                size_precision: instrument.size_precision(),
                quote: instrument.quote_currency(),
            };
            instruments.insert(id, (meta.clone(), ioc));
        }
        Ok(Transport {
            sender: TxSender {
                rpc: Arc::clone(&rpc),
                poll_interval_ms: cfg.signature_poll_interval_ms,
            },
            rpc,
            ctx,
            key,
            instruments,
            luts,
        })
    }

    fn account_reader(&self, transport: &Arc<Transport>) -> AccountReader {
        AccountReader {
            transport: Arc::clone(transport),
            gate: Arc::clone(&self.emit_gate),
            emitter: self.emitter.clone(),
            clock: self.clock,
        }
    }

    /// The spec §1.4 DENIED rows, checked in this order; `Ok`: the
    /// transport, the instrument (with its [`IocCtx`]) and the wire quantity
    /// of an admitted order.
    fn admit(
        &self,
        order: &OrderAny,
    ) -> Result<(Arc<Transport>, InstrMeta, IocCtx, i64), OrderDeniedReason> {
        let Some(transport) = &self.transport else {
            return Err(OrderDeniedReason::SubmitFailed {
                detail: "not connected".to_owned(),
            });
        };
        let id = order.instrument_id();
        if matches!(
            self.core.cache().instrument(&id),
            Some(InstrumentAny::CryptoPerpetual(_))
        ) {
            return Err(OrderDeniedReason::ValidationFailed {
                detail: "perpetual instruments are not tradable".to_owned(),
            });
        }
        let Some((meta, ioc)) = transport.instruments.get(&id) else {
            return Err(OrderDeniedReason::InstrumentNotFound { instrument_id: id });
        };
        if order.is_post_only() {
            return Err(OrderDeniedReason::unsupported_post_only());
        }
        if order.is_reduce_only() {
            return Err(OrderDeniedReason::UnsupportedReduceOnly);
        }
        if order.is_quote_quantity() {
            return Err(OrderDeniedReason::unsupported_quote_quantity());
        }
        match (order.order_type(), order.time_in_force()) {
            (OrderType::Limit, TimeInForce::Ioc)
            | (OrderType::Market, TimeInForce::Ioc | TimeInForce::Gtc) => {}
            (OrderType::Limit | OrderType::Market, tif) => {
                return Err(OrderDeniedReason::UnsupportedTimeInForce(tif));
            }
            (order_type, _) => return Err(OrderDeniedReason::UnsupportedOrderType { order_type }),
        }
        // Spec Invariant 13.
        let wire_qty_raw = qty_to_raw(order.quantity().as_f64(), meta.asset_decs);
        if wire_qty_raw <= 0 {
            return Err(OrderDeniedReason::ValidationFailed {
                detail: "quantity rounds to zero at the asset token's decimals".to_owned(),
            });
        }
        Ok((Arc::clone(transport), meta.clone(), *ioc, wire_qty_raw))
    }

    fn submitter(&self, transport: Arc<Transport>) -> Submitter {
        Submitter {
            reader: self.account_reader(&transport),
            transport,
            ledger: Arc::clone(&self.ledger),
            anomalies: Arc::clone(&self.anomalies),
            fills: Arc::clone(&self.fills),
            emitter: self.emitter.clone(),
            clock: self.clock,
            compute_unit_limit: self.config.compute_unit_limit,
            priority_fee_microlamports: self.config.priority_fee_microlamports,
            memo_tag: self.config.memo_tag,
            market_slippage_bps: self.config.market_slippage_bps,
        }
    }

    /// A read every `ACCOUNT_STATE_INTERVAL_SECS`, the first one period
    /// after connect's.
    fn spawn_account_interval(&self, reader: AccountReader) {
        self.tasks.spawn(async move {
            let mut every = tokio::time::interval(Duration::from_secs(ACCOUNT_STATE_INTERVAL_SECS));
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            every.tick().await; // completes at once
            loop {
                every.tick().await;
                reader.read_and_emit_logged().await;
            }
        });
    }

    /// Restart the spec §1.6 step-7 poll of every ledger entry neither
    /// terminal nor in `anomalies` (spec Invariant 17). An entry whose order
    /// is not cached, or whose instrument is not a spot instrument of
    /// `transport`, is logged and retained. A cached in-flight Deriverse
    /// order with no ledger entry is logged.
    fn repoll(&self, transport: &Arc<Transport>) {
        let anomalies = self.anomalies.lock().expect("anomalies lock").clone();
        for (cid, record) in self.ledger.entries() {
            if anomalies.contains(&cid) {
                continue;
            }
            let signature = record.signature;
            let lvbh = record.last_valid_block_height;
            let Some(order) = self.core.cache().order(&cid).map(|o| o.clone()) else {
                log::error!(
                    "deriverse: re-poll: {cid} (tx {signature}) is not in the cache: \
                     ledger entry retained"
                );
                continue;
            };
            if order.is_closed() {
                log::warn!(
                    "deriverse: re-poll: {cid} (tx {signature}) is {} in the cache: NT \
                     will refuse its outcome events",
                    order.status()
                );
            }
            let Some((meta, ioc)) = transport.instruments.get(&order.instrument_id()) else {
                log::error!(
                    "deriverse: re-poll: {cid} (tx {signature}): {} is not a spot \
                     instrument: ledger entry retained",
                    order.instrument_id()
                );
                continue;
            };
            let meta = meta.clone();
            let ioc = *ioc;
            log::info!("deriverse: re-polling {cid}: signature={signature} lvbh={lvbh}");
            let submitter = self.submitter(Arc::clone(transport));
            self.tasks.spawn(async move {
                submitter
                    .poll_and_resolve(&order, &meta, &ioc, &signature, lvbh)
                    .await;
            });
        }
        let inflight =
            self.core
                .cache()
                .client_order_ids_inflight(Some(&*DERIVERSE_VENUE), None, None, None);
        for cid in inflight {
            if self.ledger.get(&cid).is_none() {
                log::warn!(
                    "deriverse: re-poll: {cid} is in flight with no ledger entry: this \
                     process sent nothing for it and emits no terminal; a node keeps it \
                     in flight (retain_unresolved_submissions) \
                     [log:in-flight-no-ledger-entry]"
                );
            }
        }
    }

    /// One `OrderCancelDenied(DERIVERSE_NOTHING_RESTS)` (spec §2.4).
    fn deny_cancel(
        &self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
        command_id: UUID4,
    ) {
        self.emitter.emit_order_cancel_denied_event(
            strategy_id,
            instrument_id,
            client_order_id,
            venue_order_id,
            DERIVERSE_NOTHING_RESTS,
            self.clock.get_time_ns(),
            Some(command_id),
        );
    }

    /// A spec §1.8 `SpotClientInfo` read of `instrument_id`'s instrument,
    /// else of every `SpotOrders` row inside the directory. `Err`: not connected, an instrument
    /// outside the spot instruments, an RPC or decode failure (spec
    /// Invariant 16), or a bid or ask order count > 0
    /// (`DERIVERSE_RESTING_ORDERS`). No ClientPrimary account: nothing rests.
    async fn ensure_nothing_rests(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<()> {
        let transport = Arc::clone(
            self.transport
                .as_ref()
                .context("deriverse: not connected: no order-status read")?,
        );
        let instr = instrument_id
            .map(|id| {
                transport
                    .instruments
                    .get(&id)
                    .map(|(meta, _)| meta.instr_id)
                    .with_context(|| format!("{id} is not a Deriverse spot instrument"))
            })
            .transpose()?;
        let Some(state) = read_spot_state(
            &*transport.rpc,
            &transport.ctx,
            instr.as_ref().map(std::slice::from_ref),
            self.clock,
        )
        .await?
        else {
            return Ok(());
        };
        for (instr_id, info) in &state.infos {
            let (bids, asks) = (order_count(info.bids_entry), order_count(info.asks_entry));
            anyhow::ensure!(
                bids == 0 && asks == 0,
                "{DERIVERSE_RESTING_ORDERS}: instr {instr_id} holds {bids} bid(s) and {asks} ask(s)"
            );
        }
        Ok(())
    }

    /// Abort and drain the task registry, drop the transport (spec
    /// Invariant 17). Idempotent.
    fn teardown(&mut self) {
        self.tasks.abort_all();
        self.transport = None;
        self.core.set_disconnected();
    }
}

#[async_trait(?Send)]
impl ExecutionClient for DeriverseExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.is_connected()
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        *DERIVERSE_VENUE
    }

    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    /// `true`: a sent order is unknown until its confirmation or its expiry
    /// proof (spec Invariant 5), and `query_order` and
    /// `generate_order_status_report` answer nothing a node could close it on.
    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    /// `false`: `generate_position_status_reports` is empty by construction
    /// (spec §2.4), so an absent report says nothing about a spot holding.
    fn provides_bulk_position_coverage(&self, _instrument_id: InstrumentId) -> bool {
        false
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.emitter
            .emit_account_state(balances, margins, reported, ts_event, info);
        Ok(())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if self.core.is_started() {
            return Ok(());
        }
        self.emitter.set_sender(get_exec_event_sender());
        self.core.set_started();
        log::info!(
            "Started Deriverse execution client: client_id={}, account_id={}",
            self.core.client_id,
            self.core.account_id
        );
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.teardown();
        self.core.set_stopped();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.teardown();
        Ok(())
    }

    /// The RPC client and signer, the venue directory, the spot instruments
    /// and their LUTs, one spec §1.8 read, the account-state interval, then
    /// the re-poll of the retained ledger entries (spec Invariant 17).
    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected() {
            return Ok(());
        }
        let transport = Arc::new(self.open_transport().await?);
        let reader = self.account_reader(&transport);
        reader.read_and_emit().await?;
        self.spawn_account_interval(reader);
        self.repoll(&transport);
        log::info!(
            "Connected Deriverse execution client {}: signer {}, {} spot instruments",
            self.core.client_id,
            transport.ctx.signer,
            transport.instruments.len()
        );
        self.transport = Some(transport);
        self.core.set_connected();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.teardown();
        Ok(())
    }

    /// A spec §1.4 DENIED row's `OrderDenied`, or `OrderSubmitted` and the
    /// order's send task (spec §1.9).
    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let Some(order) = self
            .core
            .cache()
            .order(&cmd.client_order_id)
            .map(|o| o.clone())
        else {
            log::error!(
                "deriverse: submit_order: {} is not in the cache",
                cmd.client_order_id
            );
            return Ok(());
        };
        if order.is_closed() {
            log::warn!(
                "deriverse: submit_order: {} is closed",
                order.client_order_id()
            );
            return Ok(());
        }
        match self.admit(&order) {
            Ok((transport, meta, ioc, wire_qty_raw)) => {
                self.emitter.emit_order_submitted(&order);
                let submitter = self.submitter(transport);
                self.tasks
                    .spawn(submitter.run(order, meta, ioc, wire_qty_raw));
            }
            Err(reason) => self.emitter.emit_order_denied(&order, &reason.to_string()),
        }
        Ok(())
    }

    /// `OrderDenied(UNSUPPORTED_ORDER_LIST: …)` per order (spec §1.4).
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let reason = OrderDeniedReason::UnsupportedOrderList {
            detail: "one order per transaction".to_owned(),
        }
        .to_string();
        for order in self.core.get_orders_for_list(&cmd.order_list)? {
            self.emitter.emit_order_denied(&order, &reason);
        }
        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        let Some(transport) = &self.transport else {
            log::warn!("deriverse: query_account while disconnected: no account read");
            return Ok(());
        };
        let reader = self.account_reader(transport);
        self.tasks
            .spawn(async move { reader.read_and_emit_logged().await });
        Ok(())
    }

    /// `OrderModifyDenied(DERIVERSE_NOTHING_RESTS)`; the venue order id is the
    /// command's, else the cached order's; no RPC (spec §2.4).
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let venue_order_id = cmd.venue_order_id.or_else(|| {
            self.core
                .cache()
                .order(&cmd.client_order_id)
                .and_then(|o| o.venue_order_id())
        });
        self.emitter.emit_order_modify_denied_event(
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            venue_order_id,
            DERIVERSE_NOTHING_RESTS,
            self.clock.get_time_ns(),
            Some(cmd.command_id),
        );
        Ok(())
    }

    /// `OrderCancelDenied(DERIVERSE_NOTHING_RESTS)`; no RPC (spec §2.4).
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.deny_cancel(
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            cmd.venue_order_id,
            cmd.command_id,
        );
        Ok(())
    }

    /// One `OrderCancelDenied(DERIVERSE_NOTHING_RESTS)` per open cached
    /// order of the command's instrument and side; no RPC (spec §2.4).
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let open: Vec<_> = self
            .core
            .cache()
            .orders_open(
                Some(&*DERIVERSE_VENUE),
                Some(&cmd.instrument_id),
                None,
                None,
                cmd.order_side,
            )
            .iter()
            .map(|o| (o.strategy_id(), o.client_order_id(), o.venue_order_id()))
            .collect();
        if open.is_empty() {
            log::info!(
                "deriverse: cancel_all_orders {} {:?}: no open order",
                cmd.instrument_id,
                cmd.order_side
            );
        }
        for (strategy_id, client_order_id, venue_order_id) in open {
            self.deny_cancel(
                strategy_id,
                cmd.instrument_id,
                client_order_id,
                venue_order_id,
                cmd.command_id,
            );
        }
        Ok(())
    }

    /// One `OrderCancelDenied(DERIVERSE_NOTHING_RESTS)` per cancel; no RPC
    /// (spec §2.4).
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        for c in &cmd.cancels {
            self.deny_cancel(
                c.strategy_id,
                c.instrument_id,
                c.client_order_id,
                c.venue_order_id,
                c.command_id,
            );
        }
        Ok(())
    }

    /// No event and no RPC: the order's spec §1.6 step-7 poll resolves it
    /// (spec §2.4).
    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        log::debug!(
            "deriverse: query_order {}: its confirm poll resolves it",
            cmd.client_order_id
        );
        Ok(())
    }

    /// `Ok(None)` (spec §2.4).
    async fn generate_order_status_report(
        &self,
        _cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        Ok(None)
    }

    /// `Ok(vec![])` once a spec §1.8 read shows nothing rests; `Err`
    /// otherwise (spec §2.4, Invariant 16).
    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.ensure_nothing_rests(cmd.instrument_id).await?;
        Ok(Vec::new())
    }

    /// The session's `FillReport`s (one per emitted `OrderFilled`) of the
    /// command's instrument and venue order id, `ts_event` within
    /// `[start, end]`; no RPC (spec §2.4).
    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        Ok(self
            .fills
            .lock()
            .expect("fills lock")
            .iter()
            .filter(|r| {
                cmd.instrument_id.is_none_or(|id| r.instrument_id == id)
                    && cmd.venue_order_id.is_none_or(|v| r.venue_order_id == v)
                    && cmd.start.is_none_or(|t| r.ts_event >= t)
                    && cmd.end.is_none_or(|t| r.ts_event <= t)
            })
            .cloned()
            .collect())
    }

    /// `Ok(vec![])` (spec §2.4).
    async fn generate_position_status_reports(
        &self,
        _cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use base64::Engine;
    use bytemuck::Zeroable;
    use drv_models::log::{
        log_type, SpotFeesReport, SpotMassCancelReport, SpotNewOrderReport, SpotOrderCancelReport,
        SpotOrderRevokeReport, SpotPlaceMassCancelReport, SpotPlaceOrderReport,
    };
    use drv_models::new_types::client::ClientId;
    use drv_models::new_types::instrument::InstrId;
    use drv_models::state::types::{AssetType, CappedI64};
    use solana_pubkey::Pubkey;

    use super::*;
    use crate::common::consts::{USDC_MINT, WSOL_MINT};
    use crate::decode::logs::{LOG_TRUNCATED, PROGRAM_DATA_PREFIX};
    use crate::tx::accounts::{InstrMeta, VenueToken};

    const INVOKE: &str = "Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD invoke [1]";
    const SUCCESS: &str = "Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD success";

    /// The tests' own client: `c`.
    const C: u32 = 65;
    /// The price of every synthetic place, and the wire price [`submit`]
    /// sent.
    const PRICE: i64 = 77_500_000_000;

    fn line<T: bytemuck::Pod>(report: &T) -> String {
        format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode(bytemuck::bytes_of(report))
        )
    }

    /// A BUY of `client` on instrument 0 at `PRICE`.
    fn place_by(client: u32, ioc: u8, order_id: i64, qty: i64, seq_no: i64) -> String {
        line(&SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            ioc,
            side: 0,
            client_id: ClientId(client),
            order_id,
            qty,
            price: PRICE,
            seq_no,
            ..Default::default()
        })
    }

    /// An IOC of ours.
    fn place(order_id: i64, qty: i64, seq_no: i64) -> String {
        place_by(C, 1, order_id, qty, seq_no)
    }

    /// An order of ours with `ioc = 0`.
    fn place_gtc(order_id: i64, qty: i64, seq_no: i64) -> String {
        place_by(C, 0, order_id, qty, seq_no)
    }

    /// A fill of resting ask `order_id` of `client`.
    fn fill(client: u32, order_id: i64, qty: i64, price: i64, seq_no: i64) -> String {
        line(&SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            side: 1,
            client_id: ClientId(client),
            order_id,
            qty,
            price,
            seq_no,
            ..Default::default()
        })
    }

    /// A fill of our resting order `order_id` on `side`, at 76.
    fn fill_of_ours(side: u8, order_id: i64, qty: i64, rebates: i64, seq_no: i64) -> String {
        line(&SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            side,
            client_id: ClientId(C),
            order_id,
            qty,
            price: 76_000_000_000,
            rebates,
            seq_no,
            ..Default::default()
        })
    }

    fn fees(fees: i64, seq_no: i64) -> String {
        line(&SpotFeesReport {
            tag: log_type::SPOT_FEES,
            fees,
            seq_no,
            ..Default::default()
        })
    }

    fn new_order(qty: i64, seq_no: i64) -> String {
        line(&SpotNewOrderReport {
            tag: log_type::SPOT_NEW_ORDER,
            side: 0,
            qty,
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 13: `client`'s cancel of `order_id` on instrument 0.
    fn cancel(client: u32, order_id: i64, seq_no: i64) -> String {
        line(&SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            client_id: ClientId(client),
            instr_id: InstrId(0),
            order_id,
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 14: the program took `client`'s `order_id` off the book.
    fn revoke(client: u32, order_id: i64, seq_no: i64) -> String {
        line(&SpotOrderRevokeReport {
            tag: log_type::SPOT_ORDER_REVOKE,
            client_id: ClientId(client),
            order_id,
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 16: the head of `client`'s mass cancel on instrument 0.
    fn mass_head(client: u32, seq_no: i64) -> String {
        line(&SpotPlaceMassCancelReport {
            tag: log_type::SPOT_PLACE_MASS_CANCEL,
            client_id: ClientId(client),
            instr_id: InstrId(0),
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 17: one order a mass cancel took off.
    fn mass_cancel(order_id: i64, seq_no: i64) -> String {
        line(&SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            order_id,
            seq_no,
            ..Default::default()
        })
    }

    /// The program's invoke/success frame around `program_data`.
    fn logs(program_data: &[String]) -> Vec<String> {
        let mut v = vec![INVOKE.to_string()];
        v.extend_from_slice(program_data);
        v.push(SUCCESS.to_string());
        v
    }

    /// `logs` cut by the runtime after `program_data`.
    fn truncated(program_data: &[String]) -> Vec<String> {
        let mut v = vec![INVOKE.to_string()];
        v.extend_from_slice(program_data);
        v.push(LOG_TRUNCATED.to_string());
        v
    }

    fn fixture_logs(json: &str) -> Vec<String> {
        let v: serde_json::Value = serde_json::from_str(json).expect("fixture json");
        v["logs"]
            .as_array()
            .expect("logs array")
            .iter()
            .map(|l| l.as_str().expect("log line").to_string())
            .collect()
    }

    /// Mainnet instr 0: WSOL (9 dp) / USDC (6 dp, NT built-in at 8).
    fn ctx() -> InstrCtx {
        InstrCtx {
            asset_decs: 9,
            crncy_decs: 6,
            size_precision: 9,
            quote: Currency::USDC(),
        }
    }

    fn ctxs() -> HashMap<u32, InstrCtx> {
        HashMap::from([(0, ctx())])
    }

    /// A table holding `entries` of instrument 0, each `(order_id, side,
    /// remaining)` at 76, and no base.
    fn table(entries: &[(i64, u8, i64)]) -> OrderTable {
        OrderTable {
            entries: entries
                .iter()
                .map(|&(order_id, side, remaining)| {
                    let entry = Entry {
                        side,
                        price: 76_000_000_000,
                        quantity: remaining,
                        remaining,
                    };
                    ((0, order_id), entry)
                })
                .collect(),
            base: BTreeMap::new(),
        }
    }

    fn order_ids(table: &OrderTable) -> Vec<i64> {
        table.entries.keys().map(|k| k.1).collect()
    }

    /// `logs` applied as our submit sent at `PRICE`, on an empty table.
    fn submit(logs: &[String]) -> Applied {
        submit_on(&mut OrderTable::default(), logs)
    }

    fn submit_on(table: &mut OrderTable, logs: &[String]) -> Applied {
        let role = Role::Submit {
            wire_price: Some(PRICE),
        };
        apply(table, Some(C), role, logs, &ctxs())
    }

    /// `logs` applied as a transaction the ledger does not hold.
    fn other(table: &mut OrderTable, logs: &[String]) -> Applied {
        apply(table, Some(C), Role::Other, logs, &ctxs())
    }

    /// Each effect as text: its kind, its venue order id, then a fill's
    /// `trade_id qty px commission` or an update's `qty px`, as displayed
    /// (pins value and precision).
    fn shown(out: &Applied) -> Vec<String> {
        let fill = |f: &Fill| format!("{} {} {} {}", f.trade_id, f.qty, f.px, f.commission);
        out.effects
            .iter()
            .map(|e| match e {
                Effect::Accepted(k) => format!("Accepted {}", venue_order_id(*k)),
                Effect::Filled(k, f) => format!("Filled {} {}", venue_order_id(*k), fill(f)),
                Effect::Updated {
                    key,
                    quantity,
                    price,
                } => format!("Updated {} {quantity} {price}", venue_order_id(*key)),
                Effect::Canceled(Some(k)) => format!("Canceled {}", venue_order_id(*k)),
                Effect::Canceled(None) => "Canceled".to_string(),
                Effect::EntryFilled(k, f) => {
                    format!("EntryFilled {} {}", venue_order_id(*k), fill(f))
                }
                Effect::EntryCanceled(k) => format!("EntryCanceled {}", venue_order_id(*k)),
            })
            .collect()
    }

    /// The kind of each effect.
    fn kinds(out: &Applied) -> Vec<String> {
        shown(out)
            .iter()
            .map(|s| s.split(' ').next().unwrap_or_default().to_string())
            .collect()
    }

    fn fills(out: &Applied) -> Vec<&Fill> {
        out.effects
            .iter()
            .filter_map(|e| match e {
                Effect::Filled(_, f) | Effect::EntryFilled(_, f) => Some(f),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_venue_order_id_is_instr_dash_order_and_reads_back() {
        let id = venue_order_id((0, 17_782_742));
        assert_eq!(id.as_str(), "0-17782742");
        assert_eq!(order_key(&id), Some((0, 17_782_742)));
        assert_eq!(order_key(&VenueOrderId::new("3--5")), Some((3, -5)));
        for other in ["17782742", "0-", "-7", "a-7", "0-7x", "4294967296-7"] {
            assert_eq!(order_key(&VenueOrderId::new(other)), None, "{other}");
        }
    }

    // ── A submit of the ledger (spec §1.9 Apply, rows 1 to 3) ──────────

    #[test]
    fn m1a_crossing_ioc_fixture_maps_to_two_taker_fills() {
        let logs = fixture_logs(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/tx_2m7vZAmp.json"
        )));
        let out = submit(&logs);
        // P: order_id 17_782_742, qty 64_514_173 = 60_904_329 + 3_609_844.
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-17782742",
                "Filled 0-17782742 0-54698712 0.060904329 76.720000000 0.00000000 USDC",
                "Filled 0-17782742 0-54698713 0.003609844 76.717442637 0.00024600 USDC",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
    }

    #[test]
    fn fill_lines_naming_resting_orders_and_pool_are_ours_by_position() {
        // A tag-11 line before the place is not ours; after it, a resting
        // order's (client 13) and the pool's (client 0, order 0) both are.
        let out = submit(&logs(&[
            fill(13, 5, 1_000, 76_000_000_000, 9),
            place(700, 3_000, 10),
            fill(13, 690, 2_000, 76_720_000_000, 11),
            fill(0, 0, 1_000, 76_717_442_637, 12),
        ]));
        assert_eq!(out.anomaly, None);
        assert_eq!(kinds(&out), ["Accepted", "Filled", "Filled"]);
        let ids: Vec<_> = fills(&out).iter().map(|f| f.trade_id.to_string()).collect();
        assert_eq!(ids, ["0-11", "0-12"]);
    }

    #[test]
    fn fees_total_rides_the_last_fill_earlier_fills_zero() {
        let out = submit(&logs(&[
            place(700, 3_000, 10),
            fill(13, 690, 1_000, 76_000_000_000, 11),
            fill(14, 691, 1_000, 76_000_000_000, 12),
            fill(0, 0, 1_000, 76_000_000_000, 13),
            fees(100, 14),
            fees(23, 15),
        ]));
        assert_eq!(out.anomaly, None);
        let commissions: Vec<_> = fills(&out)
            .iter()
            .map(|f| f.commission.to_string())
            .collect();
        assert_eq!(
            commissions,
            ["0.00000000 USDC", "0.00000000 USDC", "0.00012300 USDC"]
        );
        assert!(fills(&out)
            .iter()
            .all(|f| f.commission.currency == Currency::USDC()));
    }

    #[test]
    fn trade_id_is_instr_dash_seq_no_within_36_chars() {
        let out = submit(&logs(&[place(1, 10, 1), fill(13, 2, 10, 1, 297_448_402)]));
        assert_eq!(fills(&out)[0].trade_id.to_string(), "0-297448402");

        // The widest: instrument `u32::MAX`, a maker's `-M`.
        let widest = HashMap::from([(u32::MAX, ctx())]);
        for seq_no in [i64::MAX, i64::MIN] {
            let mut table = OrderTable::default();
            let entry = Entry {
                side: 1,
                price: 1,
                quantity: 10,
                remaining: 10,
            };
            table.entries.insert((u32::MAX, 2), entry);
            let head = line(&SpotPlaceOrderReport {
                tag: log_type::SPOT_PLACE_ORDER,
                client_id: ClientId(13),
                instr_id: InstrId(u32::MAX),
                ..Default::default()
            });
            let lines = logs(&[head, fill_of_ours(1, 2, 10, 0, seq_no)]);
            let out = apply(&mut table, Some(C), Role::Other, &lines, &widest);
            let id = fills(&out)[0].trade_id.to_string();
            assert_eq!(id, format!("{}-{seq_no}-M", u32::MAX));
            assert!(id.len() <= 36, "{id} is {} chars", id.len());
        }
    }

    #[test]
    fn partial_fill_is_remainder_canceled() {
        let out = submit(&logs(&[
            place(700, 3_000, 10),
            fill(13, 690, 2_999, 76_000_000_000, 11),
            fees(5, 12),
        ]));
        assert_eq!(out.anomaly, None);
        // Σ F.qty 2_999 < P.qty 3_000.
        assert_eq!(kinds(&out), ["Accepted", "Filled", "Canceled"]);
        assert_eq!(shown(&out)[2], "Canceled 0-700");
    }

    #[test]
    fn place_only_is_accepted_then_canceled() {
        let out = submit(&logs(&[place(700, 3_000, 10)]));
        assert_eq!(shown(&out), ["Accepted 0-700", "Canceled 0-700"]);
        assert_eq!(out.anomaly, None);
    }

    #[test]
    fn no_place_no_fill_is_canceled_without_venue_id() {
        let out = submit(&logs(&[]));
        assert_eq!(shown(&out), ["Canceled"]);
        assert_eq!(out.anomaly, None);
    }

    #[test]
    fn an_order_with_something_left_rests_as_an_entry() {
        let mut table = OrderTable::default();
        let out = submit_on(
            &mut table,
            &logs(&[place_gtc(700, 3_000, 10), new_order(3_000, 11)]),
        );
        // Accepted, no terminal event; the wire price is P's: no update.
        assert_eq!(shown(&out), ["Accepted 0-700"]);
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        let entry = Entry {
            side: 0,
            price: PRICE,
            quantity: 3_000,
            remaining: 3_000,
        };
        assert_eq!(table.entries, BTreeMap::from([((0, 700), entry)]));
    }

    #[test]
    fn an_order_partly_filled_rests_for_what_is_left() {
        let mut table = OrderTable::default();
        let out = submit_on(
            &mut table,
            &logs(&[
                place_gtc(700, 3_000, 10),
                fill(13, 690, 1_000, 76_000_000_000, 11),
                new_order(2_000, 12),
                fees(5, 13),
            ]),
        );
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-700",
                "Filled 0-700 0-11 0.000001000 76.000000000 0.00000500 USDC"
            ]
        );
        assert_eq!(out.anomaly, None);
        let entry = table.entries[&(0, 700)];
        assert_eq!((entry.quantity, entry.remaining), (3_000, 2_000));
    }

    #[test]
    fn an_order_with_ioc_0_filled_whole_neither_rests_nor_cancels() {
        let mut table = OrderTable::default();
        let out = submit_on(
            &mut table,
            &logs(&[
                place_gtc(700, 3_000, 10),
                fill(13, 690, 3_000, 76_000_000_000, 11),
            ]),
        );
        assert_eq!(kinds(&out), ["Accepted", "Filled"]);
        assert_eq!(out.anomaly, None);
        assert!(table.entries.is_empty());
    }

    /// The venue places the order at another price than the one sent (a
    /// price off the step, a post-only price that would trade): the entry
    /// holds P's price, and the order is updated to it.
    #[test]
    fn an_order_that_rests_at_another_price_is_updated_to_it() {
        let mut table = OrderTable::default();
        let role = Role::Submit {
            wire_price: Some(PRICE + 10_000_000),
        };
        let lines = logs(&[
            place_gtc(700, 3_000, 10),
            fill(13, 690, 1_000, 76_000_000_000, 11),
            new_order(2_000, 12),
        ]);
        let out = apply(&mut table, Some(C), role, &lines, &ctxs());
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-700",
                "Filled 0-700 0-11 0.000001000 76.000000000 0.00000000 USDC",
                "Updated 0-700 0.000003000 77.500000000",
            ]
        );
        assert_eq!(table.entries[&(0, 700)].price, PRICE);

        // An IOC at another price leaves nothing to update.
        let out = apply(
            &mut OrderTable::default(),
            Some(C),
            role,
            &logs(&[place(701, 3_000, 10)]),
            &ctxs(),
        );
        assert_eq!(kinds(&out), ["Accepted", "Canceled"]);
    }

    #[test]
    fn new_line_after_place_is_anomaly() {
        let out = submit(&logs(&[
            place(700, 3_000, 10),
            fill(13, 690, 1_000, 76_000_000_000, 11),
            new_order(2_000, 12),
        ]));
        // `ioc = 1`: nothing of it rests.
        assert_eq!(kinds(&out), ["Accepted", "Filled"]);
        let reason = out.anomaly.expect("an anomaly");
        assert!(reason.contains("SpotNewOrder"), "{reason}");
    }

    /// The first row admits `N` iff `ioc = 0` and something is left, with
    /// `N.qty` equal to it. Any other shape is the anomaly row: accepted
    /// iff `P`, no entry, no terminal event.
    #[test]
    fn a_new_line_the_order_does_not_admit_and_a_missing_one_are_anomalies() {
        let rows = [
            // N.qty is not what is left.
            (
                vec![place_gtc(700, 3_000, 10), new_order(2_999, 11)],
                vec!["Accepted"],
            ),
            // Nothing is left.
            (
                vec![
                    place_gtc(700, 3_000, 10),
                    fill(13, 690, 3_000, 76_000_000_000, 11),
                    new_order(1, 12),
                ],
                vec!["Accepted", "Filled"],
            ),
            // Something is left of an order with `ioc = 0`, and no N.
            (vec![place_gtc(700, 3_000, 10)], vec!["Accepted"]),
            // No P.
            (vec![new_order(3_000, 11)], vec![]),
        ];
        for (lines, expected) in rows {
            let mut table = OrderTable::default();
            let out = submit_on(&mut table, &logs(&lines));
            assert_eq!(kinds(&out), expected);
            let reason = out.anomaly.expect("an anomaly");
            assert!(reason.contains("SpotNewOrder"), "{reason}");
            assert!(table.entries.is_empty(), "{reason}");
        }
    }

    #[test]
    fn fill_without_place_is_anomaly_with_no_fills() {
        let out = submit(&logs(&[
            fill(13, 690, 1_000, 76_000_000_000, 11),
            fees(5, 12),
        ]));
        assert_eq!(shown(&out), Vec::<String>::new());
        let reason = out.anomaly.expect("an anomaly");
        assert!(reason.contains("without a SpotPlaceOrder"), "{reason}");
    }

    #[test]
    fn truncated_logs_are_anomaly() {
        // The fill names an entry of ours: a truncated transaction moves
        // no entry.
        let mut entries = table(&[(690, 1, 3_000)]);
        let before = entries.clone();
        let out = submit_on(
            &mut entries,
            &truncated(&[place(700, 3_000, 10), fill_of_ours(1, 690, 3_000, 0, 11)]),
        );
        assert_eq!(kinds(&out), ["Accepted", "Filled"]);
        let reason = out.anomaly.expect("an anomaly");
        assert!(reason.contains("truncated"), "{reason}");
        assert_eq!(entries, before);
    }

    #[test]
    fn no_log_lines_are_an_anomaly() {
        let out = submit(&[]);
        assert_eq!(shown(&out), Vec::<String>::new());
        let reason = out.anomaly.expect("an anomaly");
        assert!(reason.contains("no log messages"), "{reason}");
    }

    #[test]
    fn quantities_prices_commission_are_exact() {
        let out = submit(&logs(&[
            place(700, 8_768_376, 10),
            fill(13, 690, 8_768_376, 106_847_151_627, 11),
            fees(47, 12),
        ]));
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-700",
                "Filled 0-700 0-11 0.008768376 106.847151627 0.00004700 USDC"
            ]
        );
        let f = fills(&out)[0];
        assert_eq!(f.qty, Quantity::from("0.008768376"));
        assert_eq!(f.px, Price::from("106.847151627"));
        assert_eq!(
            f.commission,
            Money::from_str("0.000047 USDC").expect("money")
        );
    }

    /// `i64::MIN` is the raw value Nautilus reads as its price error mark,
    /// and its checked constructor takes it: the fill was mapped, at a price
    /// that is none. The fills the mapping converts are emitted, the fees
    /// on the last of them.
    #[test]
    fn a_fill_at_the_raw_price_nautilus_reads_as_its_error_mark_is_an_anomaly() {
        let out = submit(&logs(&[
            place(700, 8_768_376, 10),
            fill(13, 690, 8_000_000, 106_847_151_627, 11),
            fill(13, 691, 768_376, i64::MIN, 12),
            fees(47, 13),
        ]));
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-700",
                "Filled 0-700 0-11 0.008000000 106.847151627 0.00004700 USDC"
            ]
        );
        let reason = out.anomaly.expect("an anomaly");
        assert!(reason.starts_with("unmappable SpotFillOrder"), "{reason}");
    }

    // ── Any transaction (spec §1.9 Apply, rows 4 to 7) ─────────────────

    #[test]
    fn a_fill_naming_an_entry_is_a_maker_fill_and_the_entry_goes_at_zero() {
        let mut entries = table(&[(690, 1, 3_000)]);
        // Another client's order matches our resting ask 690.
        let out = other(
            &mut entries,
            &logs(&[
                place_by(13, 1, 900, 1_000, 10),
                fill_of_ours(1, 690, 1_000, 7, 11),
                fees(3, 12),
            ]),
        );
        // The rebate is a negative commission; the taker's fees are not ours.
        assert_eq!(
            shown(&out),
            ["EntryFilled 0-690 0-11-M 0.000001000 76.000000000 -0.00000700 USDC"]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        let entry = entries.entries[&(0, 690)];
        assert_eq!((entry.quantity, entry.remaining), (3_000, 2_000));

        let out = other(
            &mut entries,
            &logs(&[
                place_by(13, 1, 901, 2_000, 13),
                fill_of_ours(1, 690, 2_000, 0, 14),
            ]),
        );
        assert_eq!(kinds(&out), ["EntryFilled"]);
        assert!(entries.entries.is_empty());
    }

    /// One line meets the first row and the fourth: our order matched
    /// against our own entry.
    #[test]
    fn an_own_order_matched_against_an_own_entry_fills_both() {
        let mut entries = table(&[(690, 1, 3_000)]);
        let out = submit_on(
            &mut entries,
            &logs(&[
                place(700, 3_000, 10),
                fill_of_ours(1, 690, 3_000, 2, 11),
                fees(9, 12),
            ]),
        );
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-700",
                "Filled 0-700 0-11 0.000003000 76.000000000 0.00000900 USDC",
                "EntryFilled 0-690 0-11-M 0.000003000 76.000000000 -0.00000200 USDC",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert!(entries.entries.is_empty());
    }

    #[test]
    fn a_fill_of_another_client_or_of_no_entry_moves_nothing() {
        let mut entries = table(&[(690, 1, 3_000)]);
        let before = entries.clone();
        let lines = logs(&[
            place_by(13, 1, 900, 2_000, 10),
            // Client 14's order 690, and an order of ours the table does
            // not hold.
            fill(14, 690, 1_000, 76_000_000_000, 11),
            fill_of_ours(1, 555, 1_000, 0, 12),
        ]);
        assert_eq!(other(&mut entries, &lines), Applied::default());
        // `c` not read yet: no line is ours.
        let ours = logs(&[
            place_by(13, 1, 900, 1_000, 10),
            fill_of_ours(1, 690, 1_000, 0, 11),
        ]);
        let out = apply(&mut entries, None, Role::Other, &ours, &ctxs());
        assert_eq!(out, Applied::default());
        assert_eq!(entries, before);
    }

    #[test]
    fn a_fill_an_entry_does_not_admit_is_one_error_and_the_other_lines_are_read() {
        let mut entries = table(&[(690, 1, 1_000), (691, 0, 1_000), (692, 0, 1_000)]);
        let out = other(
            &mut entries,
            &logs(&[
                place_by(13, 1, 900, 5_000, 10),
                // More than remains.
                fill_of_ours(1, 690, 1_001, 0, 11),
                // The other side.
                fill_of_ours(1, 691, 1_000, 0, 12),
                fill_of_ours(0, 692, 400, 0, 13),
            ]),
        );
        assert_eq!(kinds(&out), ["EntryFilled"]);
        assert_eq!(out.errors.len(), 2, "{:?}", out.errors);
        assert_eq!(out.anomaly, None);
        let remaining: Vec<i64> = entries.entries.values().map(|e| e.remaining).collect();
        assert_eq!(remaining, [1_000, 1_000, 600]);
    }

    #[test]
    fn a_line_of_ours_with_no_instrument_is_one_error() {
        let mut entries = table(&[(690, 1, 1_000), (691, 0, 1_000)]);
        let before = entries.clone();
        // No report before them carries an instrument (spec §1.5).
        let out = other(
            &mut entries,
            &logs(&[
                fill_of_ours(1, 690, 1_000, 0, 11),
                revoke(C, 691, 12),
                // Another client's: not ours to report.
                fill(13, 5, 1_000, 76_000_000_000, 13),
                revoke(13, 6, 14),
            ]),
        );
        assert_eq!(out.effects, vec![]);
        assert_eq!(out.errors.len(), 2, "{:?}", out.errors);
        assert_eq!(entries, before);
    }

    #[test]
    fn a_cancel_a_revoke_and_a_mass_cancel_of_ours_take_their_entries_off() {
        let mut entries = table(&[
            (690, 0, 1),
            (691, 0, 1),
            (692, 1, 1),
            (693, 1, 1),
            (694, 1, 1),
        ]);
        let out = other(
            &mut entries,
            &logs(&[
                cancel(C, 690, 20),
                // Another client's cancel, and one of ours naming no entry.
                cancel(13, 691, 21),
                cancel(C, 555, 22),
                // A revoke under the cancel's instrument.
                revoke(C, 692, 23),
                revoke(13, 691, 24),
                mass_head(C, 25),
                mass_cancel(693, 26),
                // Under another client's head.
                mass_head(13, 27),
                mass_cancel(691, 28),
                // Under no mass cancel's head.
                place_by(13, 1, 900, 1, 29),
                mass_cancel(694, 30),
            ]),
        );
        assert_eq!(
            shown(&out),
            [
                "EntryCanceled 0-690",
                "EntryCanceled 0-692",
                "EntryCanceled 0-693"
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert_eq!(order_ids(&entries), [691, 694]);
    }

    /// The fourth and fifth rows do not read a line below its instrument's
    /// `base.head`: the settled read already holds it.
    #[test]
    fn lines_below_the_base_head_are_not_read() {
        let mut entries = table(&[(690, 1, 3_000), (691, 0, 1_000), (692, 0, 1_000)]);
        entries.base.insert(0, (500, 100));
        let before = entries.clone();
        let out = other(
            &mut entries,
            &logs(&[
                place_by(13, 1, 900, 1_000, 97),
                fill_of_ours(1, 690, 1_000, 0, 98),
                cancel(C, 691, 99),
            ]),
        );
        assert_eq!(out, Applied::default());
        assert_eq!(entries, before);

        let out = other(
            &mut entries,
            &logs(&[
                place_by(13, 1, 901, 1_000, 99),
                fill_of_ours(1, 690, 1_000, 0, 100),
                cancel(C, 691, 101),
            ]),
        );
        assert_eq!(kinds(&out), ["EntryFilled", "EntryCanceled"]);

        // A cancel of the ledger: its line is read whatever its seq_no.
        let out = apply(
            &mut entries,
            Some(C),
            Role::Cancel,
            &logs(&[cancel(C, 692, 5)]),
            &ctxs(),
        );
        assert_eq!(shown(&out), ["EntryCanceled 0-692"]);
        assert_eq!(order_ids(&entries), [690]);
    }

    /// A cancel or a mass cancel of the ledger: each tag-13 or tag-17 line
    /// names the order it cancels, an entry or not (the caller holds the
    /// cache's order for the second). `c` is not needed for it.
    #[test]
    fn a_cancel_of_the_ledger_cancels_each_order_its_lines_name() {
        let mut entries = table(&[(700, 0, 1)]);
        let single = logs(&[cancel(C, 701, 20)]);
        assert_eq!(other(&mut entries, &single), Applied::default());
        let out = apply(&mut entries, None, Role::Cancel, &single, &ctxs());
        assert_eq!(shown(&out), ["EntryCanceled 0-701"]);
        assert_eq!(order_ids(&entries), [700]);

        let mass = logs(&[mass_head(C, 21), mass_cancel(700, 22), mass_cancel(702, 23)]);
        let out = apply(&mut entries, None, Role::Cancel, &mass, &ctxs());
        assert_eq!(shown(&out), ["EntryCanceled 0-700", "EntryCanceled 0-702"]);
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert!(entries.entries.is_empty());
    }

    /// Truncated or null logs of a transaction that is no submit: no line
    /// is read.
    #[test]
    fn truncated_or_null_logs_of_no_submit_read_no_line() {
        for role in [Role::Other, Role::Cancel] {
            let mut entries = table(&[(690, 0, 1)]);
            let before = entries.clone();
            let out = apply(
                &mut entries,
                Some(C),
                role,
                &truncated(&[cancel(C, 690, 20)]),
                &ctxs(),
            );
            assert_eq!(out.effects, vec![], "{role:?}");
            let reason = out.anomaly.expect("an anomaly");
            assert!(reason.contains("truncated"), "{reason}");

            let out = apply(&mut entries, Some(C), role, &[], &ctxs());
            assert_eq!(out.effects, vec![], "{role:?}");
            let reason = out.anomaly.expect("an anomaly");
            assert!(reason.contains("no log messages"), "{reason}");
            assert_eq!(entries, before);
        }
    }

    // ── spot_balances ──────────────────────────────────────────────────

    fn row(a: &str, b: &str, c: &str, d: &str) -> (String, String, String, String) {
        (a.to_string(), b.to_string(), c.to_string(), d.to_string())
    }

    /// Mainnet shape: instr 0 = asset token 2 (WSOL, 9 dp) / crncy token 1
    /// (USDC, 6 dp).
    fn dir() -> VenueDirectory {
        let token = |id: u32, mint: &str, decimals: u32| VenueToken {
            id,
            mint: Pubkey::from_str(mint).expect("mint"),
            ticker: crate::common::symbol::ticker_for_mint(mint),
            vault: Pubkey::new_from_array([id as u8; 32]),
            decimals,
            token2022: false,
        };
        VenueDirectory {
            program_id: Pubkey::new_from_array([8u8; 32]),
            version: 1,
            drvs_authority: Pubkey::new_from_array([9u8; 32]),
            root_account: Pubkey::new_from_array([10u8; 32]),
            community_account: Pubkey::new_from_array([11u8; 32]),
            tokens: BTreeMap::from([(1, token(1, USDC_MINT, 6)), (2, token(2, WSOL_MINT, 9))]),
            instruments: BTreeMap::from([(
                0,
                InstrMeta {
                    instr_id: 0,
                    account: Pubkey::new_from_array([5u8; 32]),
                    asset_token_id: 2,
                    crncy_token_id: 1,
                    asset_decs: 9,
                    crncy_decs: 6,
                    maps_address: Pubkey::new_from_array([6u8; 32]),
                    lut_address: Pubkey::new_from_array([7u8; 32]),
                },
            )]),
        }
    }

    fn token_row(token_id: u32, value: i64) -> AssetRecord {
        AssetRecord {
            asset_id: AssetType::Token as u32 | token_id,
            temp_id: 0,
            value,
        }
    }

    /// `spot_balances` reads the available and in-orders amounts only.
    fn info(avail: (i64, i64), in_orders: (i64, i64)) -> SpotClientInfo {
        SpotClientInfo {
            avail_asset_tokens: CappedI64 { value: avail.0 },
            avail_crncy_tokens: CappedI64 { value: avail.1 },
            in_orders_asset_tokens: CappedI64 { value: in_orders.0 },
            in_orders_crncy_tokens: CappedI64 { value: in_orders.1 },
            ..SpotClientInfo::zeroed()
        }
    }

    /// `(currency, total, locked, free)` as displayed, in output order.
    fn balances_shown(b: &[AccountBalance]) -> Vec<(String, String, String, String)> {
        b.iter()
            .map(|b| {
                (
                    b.currency.code.to_string(),
                    b.total.to_string(),
                    b.locked.to_string(),
                    b.free.to_string(),
                )
            })
            .collect()
    }

    #[test]
    fn balance_is_row_plus_avail_plus_in_orders() {
        let records = [token_row(2, 0), token_row(1, 13_674)];
        let infos = [(0, info((100_000_000, 5_425_042), (0, 0)))];
        let b = spot_balances(&records, &infos, &dir()).expect("balances");
        // Token order: 1 (USDC), 2 (WSOL).
        assert_eq!(
            balances_shown(&b),
            vec![
                row(
                    "USDC",
                    "5.43871600 USDC",
                    "0.00000000 USDC",
                    "5.43871600 USDC"
                ),
                row(
                    "WSOL",
                    "0.100000000 WSOL",
                    "0.000000000 WSOL",
                    "0.100000000 WSOL"
                ),
            ]
        );
        assert_eq!(b[1].total.currency.precision, 9);
    }

    /// An `infos` row whose instrument is not in the directory is `Err`,
    /// never a panic: the function is total over its inputs.
    #[test]
    fn info_outside_the_directory_is_err() {
        let infos = [(7, info((0, 0), (0, 0)))];
        let err = spot_balances(&[], &infos, &dir()).expect_err("not in the directory");
        assert!(err.to_string().contains('7'), "{err}");
    }

    #[test]
    fn in_orders_are_locked_and_free_is_row_plus_avail() {
        // No WSOL Token row (R = 0); USDC row 1_000_000.
        let records = [token_row(1, 1_000_000)];
        let infos = [(0, info((30_000_000, 250_000), (20_000_000, 2_000_000)))];
        let b = spot_balances(&records, &infos, &dir()).expect("balances");
        assert_eq!(
            balances_shown(&b),
            vec![
                // R 1.0 + A 0.25 free; O 2.0 locked; total 3.25.
                row(
                    "USDC",
                    "3.25000000 USDC",
                    "2.00000000 USDC",
                    "1.25000000 USDC"
                ),
                // R 0 + A 0.03 free; O 0.02 locked; total 0.05.
                row(
                    "WSOL",
                    "0.050000000 WSOL",
                    "0.020000000 WSOL",
                    "0.030000000 WSOL"
                ),
            ]
        );
    }

    // ── market_price_raw ───────────────────────────────────────────────

    #[test]
    fn market_price_buy_ceil_sell_floor_one_sided_none() {
        let (bid, ask) = (Some(76_717_442_637), Some(76_720_000_001));
        // 76_720_000_001 · 10_050 / 10_000 = 77_103_600_001.005 ⇒ ceil.
        assert_eq!(
            market_price_raw(bid, ask, OrderSide::Buy, 50),
            Some(77_103_600_002)
        );
        // 76_717_442_637 · 9_950 / 10_000 = 76_333_855_423.815 ⇒ floor.
        assert_eq!(
            market_price_raw(bid, ask, OrderSide::Sell, 50),
            Some(76_333_855_423)
        );
        // Exact products stay exact.
        assert_eq!(
            market_price_raw(Some(80_000), Some(100_000), OrderSide::Buy, 50),
            Some(100_500)
        );
        assert_eq!(
            market_price_raw(Some(80_000), Some(100_000), OrderSide::Sell, 50),
            Some(79_600)
        );
        // No two-sided book ⇒ None, whichever side is missing.
        for side in [OrderSide::Buy, OrderSide::Sell] {
            assert_eq!(market_price_raw(bid, None, side, 50), None);
            assert_eq!(market_price_raw(None, ask, side, 50), None);
            assert_eq!(market_price_raw(None, None, side, 50), None);
        }
    }

    /// The sell bound at the widest slippage a client is built with.
    #[test]
    fn market_price_sell_is_positive_at_9_999_bps() {
        // 76_717_442_637 · 1 / 10_000 = 7_671_744.2637 ⇒ floor.
        assert_eq!(
            market_price_raw(
                Some(76_717_442_637),
                Some(76_720_000_001),
                OrderSide::Sell,
                9_999
            ),
            Some(7_671_744)
        );
    }
}
