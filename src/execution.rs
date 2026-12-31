//! Spot execution (spec §2.4): IOC orders and resting LIMIT orders, their
//! cancel and mass cancel. The pure mapping from transaction logs, venue
//! account state and the instrument book to NT values: [`apply`] turns one
//! landed transaction's reports into events and moves the [`OrderTable`]
//! (spec §1.9), [`spot_balances`] maps the spot account state (spec §1.8),
//! [`market_price_raw`] is the MARKET bound (spec §1.4 `P_mkt`).
//! [`DeriverseExecutionClient`] is the `ExecutionClient` around them;
//! [`read_spot_state`] is one spec §1.8 read.
//!
//! [`read_order_state`] is one spec §1.8 order-state read; [`as_of`],
//! [`agrees`] and [`rebase`] settle it against the table (spec §1.9 Fill
//! path).
//!
//! # Submit (spec §1.4, §1.9)
//!
//! The DENIED rows are checked synchronously, before `OrderSubmitted`, in
//! this order: not connected; an instrument the cache holds as anything but
//! a `CurrencyPair`; an instrument outside the venue directory; `post_only`
//! on anything but (LIMIT, GTC); `reduce_only`; `quote_quantity`; a pair
//! other than (LIMIT, IOC | GTC), (MARKET, IOC | GTC); a wire quantity ≤ 0
//! (Invariant 13). Each reason is an `OrderDeniedReason`, rendered. An
//! admitted order's task prices it (LIMIT: the order's `Price` in raw units;
//! MARKET: `P_mkt` over a fresh book read), signs one `NewSpotOrder`
//! (`edge_price = 0`; (LIMIT, GTC): `ioc = 0`, and `order_type = 3` when
//! post-only; any other order: `ioc = 1`, `order_type = 0`), inserts its
//! ledger entry, logs `deriverse tx: client_order_id=… signature=… lvbh=…
//! blockhash=… context_slot=…`, then sends and confirms it (spec §1.6).
//!
//! Every event of one outcome, and every spec §1.8 `AccountState`, carries
//! one `ts_event`: the wall-clock time at which the response or the log
//! notification resolving it arrived (for a pre-send failure, the failure's
//! time; for a transaction applied at a later hand-over of a take-off wait,
//! below, that hand-over's time).
//!
//! | Outcome | NT events | Ledger (Inv 11) |
//! |---|---|---|
//! | pre-send failure: MARKET with no two-sided book; a book read, blockhash or build error (a transaction identical to a ledger entry's, and one whose `last_valid_block_height` is below the ledger's block height, included) | `OrderRejected(DERIVERSE_NO_QUOTE)` / `OrderRejected(DERIVERSE_SUBMIT_ERROR: <e>)`; nothing sent | none |
//! | `Rejected{err}` or `Confirmed{err}`, `err` = [`NO_TRADE_IOC`] at index [`FIRST_VENUE_IX`] (`{"InstructionError":[2,{"Custom":210}]}`); ahead of the rows below | `OrderCanceled`, no venue order id | terminal |
//! | `Rejected{reason}` | `OrderRejected(reason)`, the endpoint's text (spec §2.1) | terminal |
//! | `Expired` | `OrderCanceled`, no venue order id | pruned |
//! | `Confirmed{err: Some(e)}` | `OrderRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal |
//! | `Confirmed{err: None}` | the events [`apply`] gives for `Role::Submit` | terminal; retained on its anomaly |
//! | transport failure | none until a row above | retained |
//!
//! # Cancel (spec §1.9)
//!
//! `cancel_order` reads the entry the command names: the one its venue
//! order id names, else the one the cached order's venue order id names,
//! else the one whose order is its client order id. None:
//! `OrderCancelDenied(DERIVERSE_NOT_RESTING)`, nothing sent. Else one
//! `SpotOrderCancel { side, instr_id, order_id }` of the entry, logged as
//! `deriverse tx: cancel of <venue order id> signature=… lvbh=… blockhash=…
//! context_slot=…`.
//! `cancel_all_orders` targets the entries of the command's instrument, of
//! its side when it names one, with or without a known order: none,
//! nothing; with a side, one cancel per entry; with none, one
//! `SpotMassCancel { instr_id }`, whose rows are the cancel's for every
//! targeted entry. `batch_cancel_orders` is one cancel
//! per member. Every event below carries the command's id as `causation_id`.
//!
//! | Outcome | NT events | Ledger |
//! |---|---|---|
//! | not connected | `OrderCancelDenied(DERIVERSE_SUBMIT_ERROR: not connected)`; nothing sent | none |
//! | pre-send failure: a blockhash or build error, a signature equal to another entry's or a `last_valid_block_height` below the ledger's block height | `OrderCancelRejected(DERIVERSE_SUBMIT_ERROR: <e>)`; nothing sent | none |
//! | `Confirmed{err: None}` | after the take-off wait (Fill path): `OrderCanceled` per tag-13 or tag-17 line, or the entry's `CANCELED` report in its place when the line left less than the table held; a target with no such line in a whole transaction, `OrderCancelRejected(DERIVERSE_PROGRAM_ERROR: no cancel report)`, unless a replace of the ledger, open or applied, names it as a member's old order; in one not whole (spec §1.5), or with null logs: nothing, error logged | terminal; retained when not whole or null |
//! | `Confirmed{err}`, `err` = one of [`NOT_RESTING_CODES`] at index [`FIRST_VENUE_IX`]; the same error of the send's simulation decides nothing, and the transaction is sent again at once without one (spec §1.6) | `OrderCancelRejected(DERIVERSE_NOT_RESTING)` | terminal |
//! | any other `Rejected{reason}` | `OrderCancelRejected(reason)` | terminal |
//! | any other `Confirmed{err: Some(e)}` | `OrderCancelRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal |
//! | `Expired` | `OrderCancelRejected(DERIVERSE_EXPIRED)` | pruned |
//! | transport failure | none until a row above | retained |
//!
//! # Replace (spec §1.9)
//!
//! `modify_order` and `batch_modify_orders` send the venue's quote replace:
//! one `SpotQuotesReplace` per command, one quote per member in member
//! order, logged as `deriverse tx: replace of <venue order id>[,…]
//! signature=… lvbh=… blockhash=… context_slot=…`. A member's entry is the
//! one its command names, as a cancel's. The deny rows, in this order,
//! synchronous, nothing built or sent, one `OrderModifyDenied` per member
//! under its own command: not connected; members on two instruments, more
//! than 12, two naming one entry; a trigger price; no entry, or its order
//! absent from the cache or closed (`DERIVERSE_NOT_RESTING`); an entry
//! whose instrument is outside the directory; a member of an
//! open or unsent replace, or an entry of an instrument with an open or
//! unsent mass replace ([`DERIVERSE_MODIFY_IN_FLIGHT`]); a new quantity at or below
//! the filled one; post-only and plain members together, read only when no
//! member is denied before it. A member a
//! per-member row denies denies the batch, the others `DERIVERSE_NO_MODIFY:
//! another member was denied`. A member's `OrderModifyDenied`,
//! `OrderModifyRejected` and `OrderUpdated` carry its `ModifyOrder`'s id as
//! `causation_id`; the denial and the rejection name its old venue order id
//! (its entry's, else the command's), `OrderUpdated` its new one. Its taker
//! `OrderFilled`s and the old entry's status report carry no causation.
//!
//! | Outcome | NT events, each member | Ledger |
//! |---|---|---|
//! | pre-send failure (a price that is no `i64` count of `1/DF`, a blockhash or build error, a refused insert) | `OrderModifyRejected(DERIVERSE_SUBMIT_ERROR: <e>)`; nothing sent | none |
//! | `Confirmed{err: None}` | after the take-off wait: the old entry's report when its take-off line left less than the table held, `OrderUpdated` to the new venue order id, the quote's taker `OrderFilled`s | terminal; retained on its anomaly |
//! | `Rejected{err}` or `Confirmed{err}`, `err` = one of [`NOT_RESTING_CODES`] at index [`FIRST_VENUE_IX`] | `OrderModifyRejected(DERIVERSE_NOT_RESTING)` | terminal |
//! | any other `Rejected{reason}` | `OrderModifyRejected(reason)` | terminal |
//! | any other `Confirmed{err: Some(e)}` | `OrderModifyRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal |
//! | `Expired` | `OrderModifyRejected(DERIVERSE_EXPIRED)` | pruned |
//! | transport failure | none until a row above | retained |
//!
//! # Unsent (spec §1.9)
//!
//! Every command admitted is recorded as unsent, a replace and a list in the
//! step of their deny rows, until its ledger entry is inserted. Its pre-send
//! failure events go with that record, once: from its task, or from
//! `teardown`, which ends every command it finds unsent.
//!
//! # Ledger and table (spec Invariants 11, 20)
//!
//! One ledger entry per operation: a submit by its client order id, a
//! cancel and a mass cancel by their command and targets, a replace by its
//! command and members. A terminal entry
//! is not re-polled, and refuses an identical transaction, until a
//! block-height read passes its `last_valid_block_height`; it is pruned
//! then. The reads: a later operation's blockhash (block height = its
//! `last_valid_block_height` − 150, Solana `MAX_PROCESSING_AGE`) and an
//! `Expired` proof (block height > that entry's `last_valid_block_height`).
//! The ledger keeps the highest of them and refuses a transaction whose
//! `last_valid_block_height` is below it, as expired: a signature it held is
//! never admitted again (its own poll's resends apart, spec §1.6 step 7).
//!
//! The table moves only by an applied report, by a `connect` that finds
//! it empty and by a re-base; `stop`, `disconnect` and `dispose` keep it. A
//! transaction is applied once, by its signature, as what the ledger holds
//! it as, whichever feeder hands it over.
//!
//! An entry's events name the entry's order (spec §1.9 Table): the order of
//! the submit whose place report carried its order id; else the order the
//! node registered under its venue order id (`register_external_order`);
//! else the cache's order under that id at the client's last read of the
//! cache. The cache is read on the node's thread only, at `connect` and in
//! each command and report method; the tasks that apply transactions take
//! the last read. The client holds identifiers, not orders: the strategy,
//! instrument and client order id an event carries (an entry is a LIMIT
//! order on the entry's side). A line that names an entry with no order
//! moves the table all the same, and the entry's `OrderStatusReport` is
//! sent in its event's place, as the line leaves the entry: `CANCELED` for
//! a cancel, `FILLED` at nothing remaining, else `PARTIALLY_FILLED`.
//!
//! Each transaction is confirmed by its own poll, so a cancel or a mass
//! cancel can be applied before the submit of an order it took off the book.
//! Its line then names no entry. With no cached open order under that venue
//! order id either, and a submit on that instrument in the ledger that is
//! not applied yet, the order is held (`OrderTable::canceled`), with what
//! its line says was left of it, until the submit whose place report
//! carries its id is applied: `OrderAccepted`, its fills, `OrderCanceled`,
//! and no entry. A read taken between the two on chain holds the order: for
//! the table as of that read's head it is an entry from the submit's `N` to
//! the held line, which the submit's apply journals. An order is held only
//! while such a submit is left on its instrument: every apply drops the
//! others. `stop`, `disconnect`, `dispose` and `connect` keep the held
//! orders with the table, since `connect` polls that submit again.
//!
//! # Fill path (spec §1.9)
//!
//! Three feeders hand a transaction to [`apply`]: the poll of each ledger
//! entry; the hint; the scan.
//!
//! - Hint: the client's own websocket subscribes to the logs that mention
//!   the venue program. A notification is full when it has a slot, lines
//!   and no cut ([`notified_transaction`]). Every notification, whatever
//!   its `err` and lines, first goes to the registered polls of its
//!   signature in the session (spec §1.6 step 7): it ends the pause it
//!   comes in at once, or the next one at its start, and the poll after it
//!   takes it as its outcome when it is full or has a slot and an `err`
//!   that is not null, else begins with a notified read of the signature.
//!   A notification with `err = null` that holds a tag-11 or tag-14 line of
//!   ours, whose signature is no ledger entry's and is not applied, is the
//!   hint's: full, its slot and lines are handed over with no read; else a
//!   notified read ([`notified_read`]:
//!   `getTransaction` at once, then up to [`WAKE_REREADS`] more times
//!   [`WAKE_REREAD_MS`](crate::tx::send::WAKE_REREAD_MS) apart), then
//!   `getTransaction` up to [`HINT_ATTEMPTS`] − 1 more times
//!   `signature_poll_interval_ms` apart, while it returns nothing or fails,
//!   and the reply is handed over. Handed over, it is applied after the
//!   take-off wait (below), unless such a line of it names no entry: the
//!   transaction then stays unapplied, kept when the instrument of each
//!   such line has an open placement, else left for the scan. After each
//!   submit's or replace's outcome every kept transaction is handed over
//!   again, and applied at once when each such line names an entry, with
//!   no take-off wait; at most [`HINT_KEPT_MAX`] are kept, the oldest
//!   giving way, and `stop`, `disconnect` and `dispose` empty them.
//! - Read: at `connect`, after its account-state read, then every
//!   `order_state_interval_secs`, one [`read_order_state`] of each
//!   directory instrument that has an entry, or a `SpotOrders` row in the
//!   ClientPrimary account last read. A `connect` with an empty table takes
//!   its reads as the table, the orders of an instrument with an open
//!   placement left out, `base = (s, head)`. A read that fails at `connect` is
//!   `connect`'s `Err`; any other is logged and skipped. Each pass first
//!   drops the `base` and the unsettled read of every instrument no read is
//!   due of and with no open placement.
//! - Settle: a read is settled at the next read of its instrument, before
//!   that one is taken. One that is not past `base` (its slot at or before
//!   `base.slot`, or its head below `base.head`) is dropped, one `warn`:
//!   `base` never moves back. Else it is compared with the table as of its
//!   head ([`as_of`]: every applied report of `seq_no ≥ head` undone). Agreeing, `base` is
//!   the read. Else the scan, the comparison again, and the re-base when
//!   they still differ, unless the re-base would take an entry off and the
//!   instrument is not marked: the read is then dropped, one `warn`, and
//!   the instrument is marked. A read settled equal, a re-base, a pass that
//!   drops the `base`, a `connect` that takes a read as the table, and
//!   `stop`, `disconnect` and `dispose` unmark it.
//! - Scan of `(base.slot, s]`: one `getSignaturesForAddress` page of the
//!   instrument account ([`HISTORY_SCAN_MAX`]). A full page whose oldest
//!   entry is past `base.slot` is not scanned. Else each entry with `err =
//!   null`, a slot in the window and a signature not yet applied is read
//!   and applied, oldest first; one applied with an effect ([`Effect`]) is
//!   logged at `info` with its signature and slot (`[log:scan-apply]`). No
//!   `base`: no scan.
//! - Re-base ([`rebase`]): `remaining` moves by the difference and the
//!   entry's `OrderStatusReport` is sent, unless the read's is the one as
//!   of its head less the entry's first fills of the journal past that
//!   head, in `seq_no` order; an entry the difference leaves nothing of
//!   goes with that report, `FILLED`; an entry the read lacks goes: reported
//!   `FILLED` when the venue's count of the client's filled orders
//!   ([`count_ahead`]) says each such entry was filled in full, else with
//!   one `error` and no event; an
//!   order the table lacks and no movement of the journal names becomes an
//!   entry and is reported, once its instrument has no open placement. The
//!   journal: the table's movements by applied reports; settling a read
//!   drops its instrument's below its head, and a pass that drops the
//!   `base`, or a `connect` that takes a read as the table, all of them.
//!
//! A line that takes an entry off (tag 13, 14, 17) says what it left of the
//! order. Less than the table holds: a fill no feeder has applied came
//! before it. The take-off wait: a transaction that the poll of a cancel, of
//! a mass cancel or of a replace, or the hint, hands over, and whose apply to the table
//! as it is would take an entry off with less left than the table holds, is
//! not applied; it is handed over again `signature_poll_interval_ms` later,
//! [`HINT_ATTEMPTS`] hand-overs in all, and a later hand-over's events carry
//! its own time. A fill applied meanwhile is the entry's `OrderFilled`. The
//! last hand-over applies the transaction as it is: a line that still
//! leaves less sends the entry's `CANCELED` report, with that fill, in the
//! `OrderCanceled`'s place. The scan, a kept transaction's hand-over and a
//! submit's poll apply at once. A held order whose cancel's line left less
//! than its own submit did gets that report too, at the submit's apply.
//!
//! A fill reaches the node once: as the `OrderFilled` of one applied line
//! (a transaction is applied once, and a line below its instrument's
//! `base.head` is not read), or, where no line was applied, as the
//! difference a status report states (spec Invariant 19): a re-base's, or
//! the report of the line that took the entry off.
//!
//! The client records the `FillReport` of each `OrderFilled` it emits, the
//! newest [`FILL_REPORTS_MAX`] (spec §1.9 Fill record). Every
//! `OrderStatusReport` it sends carries the recorded `FillReport`s of its
//! venue order id, oldest first, as `ExecutionReport::OrderWithFills`; with
//! none, it is `ExecutionReport::Order`. A node books a fill report whose
//! trade id its order does not hold and skips one it holds, and refuses an
//! `OrderFilled` its order holds by trade id, side, quantity and price: an
//! `OrderFilled` and a later report of its order are booked once in either
//! order, and a node may handle the report first while its clients connect.
//! A fill the record has dropped is in no later report.
//!
//! # Account state (spec §1.8)
//!
//! A read is rounds of one `get_multiple_accounts` each, at most
//! [`ACCOUNT_STATE_ROUNDS`]: a round asks for the ClientPrimary account and,
//! per `SpotOrders` row `(i, temp_id)` of the round before with `i` in the
//! directory, `i`'s whole `SpotClientInfos` account; the first round asks for
//! the ClientPrimary account alone. The read is the first round whose
//! ClientPrimary rows are the rows its accounts were asked by, every account
//! decoded from that one reply; its slot is the reply's `context.slot`. No
//! such round is `Err`. An absent ClientPrimary emits no `AccountState` and
//! logs once at `warn`, naming the account. The balances are
//! [`spot_balances`]. A read that finds the account also gives `c`, the
//! client id [`apply`] reads lines by.
//!
//! A read is emitted (`reported = true`) iff its slot is ≥ the last emitted
//! read's slot and ≥ the highest slot of an own `Confirmed` outcome or of a
//! transaction whose spec §1.9 events are emitted. Reads run at connect,
//! after each own `Confirmed` outcome's spec §1.9 events, after a
//! transaction the hint or the scan handed over that gave an event, on
//! `query_account`, and every `ACCOUNT_STATE_INTERVAL_SECS` (spec §1.8, §4).
//!
//! # Tasks (spec Invariant 17)
//!
//! Every spawned task (an operation's send and poll, the account-state and
//! order-state intervals, the blockhash refresh (spec §1.6 step 3), the task
//! that reads the log notifications, each hint's read and hand-over, a
//! `query_account` read, a re-poll) is tracked; `stop`,
//! `disconnect` and `dispose` abort and drain them, and end the websocket
//! client; from that drain until `connect` opens the registry again, a task
//! asked for is not run. An aborted poll's ledger entry is retained. The next `connect`,
//! after its reads, starts the intervals, the blockhash refresh and the log
//! subscription again and
//! restarts the spec §1.6 step-7 poll of every ledger entry neither
//! terminal nor retained on a `Confirmed` transaction, and its outcome
//! resolves by the rows above.
//!
//! # Methods (spec §2.4)
//!
//! | Method | Behaviour | Spec |
//! |---|---|---|
//! | `submit_order` | §1.4 mapping, §1.9 events | §1.4, §1.9 |
//! | `submit_order_list` | with `deriverse_mass_replace` = `true`, one mass replace; any other list: `OrderDenied(UNSUPPORTED_ORDER_LIST: …)` per order, no `OrderSubmitted` | §1.9 Mass replace, §1.4 |
//! | `modify_order`, `batch_modify_orders` | Replace, above | §1.9 |
//! | `cancel_order`, `batch_cancel_orders`, `cancel_all_orders` | Cancel, above | §1.9 |
//! | `query_order` | no event; the order's §1.6 step-7 poll resolves it | §2.4, §4 |
//! | `query_account` | a §1.8 read | §1.8 |
//! | `register_external_order` | records the order the node registered under an entry's venue order id; no event | §1.9 Table |
//! | `generate_order_status_reports` | one `OrderStatusReport` per entry of the command's instrument, else per entry; `generate_order_status_report`: the entry's the command names, as a cancel's, else `Ok(None)`. `Err` while not connected | §1.9, Inv 16 |
//! | `generate_fill_reports` | the newest [`FILL_REPORTS_MAX`] of the `OrderFilled`s emitted since `new`, as `FillReport`s, filtered per the command | §2.4 |
//! | `generate_position_status_reports` | `Ok(vec![])` | §2.4 |
//! | `generate_mass_status` | the trait's default: the three report sets above; an `Err` propagates under a context naming its set | §2.4 |
//!
//! | `retain_unresolved_submissions` | `true`: a node closes no unacknowledged order of this client (spec Invariant 5) | §2.4 |
//! | `provides_bulk_position_coverage` | `false`: an absent position report is no evidence of a flat position | §2.4 |
//!
//! `query_order` and the report methods make no RPC call and build no
//! transaction (spec §2.4). A report states the table, never the chain
//! ahead of it (spec Invariant 19): the table moves, and the event of the
//! line that moved it is put on the event channel, under one lock, and a
//! report is built under that lock.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::ops::ControlFlow;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::Context;
use async_trait::async_trait;
use drv_models::log::{SpotFillOrderReport, SpotOrderCancelReport, SpotPlaceOrderReport};
use drv_models::state::spots::spot_infos::SpotClientInfo;
use drv_models::state::types::quote_status::MAX_QUOTE_ORDERS;
use drv_models::state::types::AssetRecord;
use ed25519_dalek::SigningKey;
use nautilus_common::clients::ExecutionClient;
use nautilus_common::live::runner::get_exec_event_sender;
use nautilus_common::live::runtime::get_runtime;
use nautilus_common::messages::execution::{
    BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
    GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
    ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
};
use nautilus_core::time::{get_atomic_clock_realtime, AtomicTime};
use nautilus_core::{Params, UnixNanos, UUID4};
use nautilus_live::{ExecutionClientCore, ExecutionEventEmitter};
use nautilus_model::accounts::AccountAny;
use nautilus_model::enums::{
    LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce,
};
use nautilus_model::events::{
    OrderAccepted, OrderCanceled, OrderDeniedReason, OrderEventAny, OrderFilled, OrderUpdated,
};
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
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::{AbortHandle, JoinHandle};

use crate::common::consts::{DERIVERSE_VENUE, INSTR_SNAPSHOT_LEN, PRICE_PRECISION};
use crate::common::symbol::token_currency;
use crate::config::DeriverseExecClientConfig;
use crate::data::{instrument_from_meta, neg_exponent, price_from_raw};
use crate::decode::client::{
    client_spot_token_balance, decode_client_primary, spot_orders_records,
};
use crate::decode::instr::decode_instr_account;
use crate::decode::logs::{decode_reports, invocations_closed, DeriverseLogEvent, LOG_TRUNCATED};
use crate::decode::spot::{client_orders, spot_client_info, RestingOrder};
use crate::rpc::ws::{DeriverseRpcSubscriptionClient, LogsNotification};
use crate::rpc::SolanaRpc;
use crate::tx::accounts::{
    resolve_directory, resolve_instrument_lut, shared_directory, spot_client_infos_address,
    spot_order_accounts, InstrMeta, VenueContext, VenueDirectory,
};
use crate::tx::build::{
    qty_to_raw, quote_ticks, Instruction, NewSpotOrderArgs, PackedQuote, QuoteArgs, ResolvedLut,
    SpotOrderCancelArgs, TxBuilder, VersionedTransaction, FIRST_VENUE_IX, MASS_REPLACE_MAX,
};
use crate::tx::keys::{load_signing_key, signer_pubkey};
use crate::tx::send::{
    check_blockhash_read, notified_read, notified_transaction, Fallback, SubmitOutcome, TxLedger,
    TxRecord, TxSender, Wakes, WAKE_REREADS,
};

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

/// The client's resting orders, and per instrument `base = (slot, head)`:
/// the last settled order-state read, else the one an entry's submit gives,
/// until a pass finds the instrument out of the read set (spec §1.9 Table,
/// Apply). [`apply`] moves `entries` and `canceled` and reads `base`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrderTable {
    pub entries: BTreeMap<OrderKey, Entry>,
    pub base: BTreeMap<u32, (u64, i64)>,
    /// The held orders: those a cancel or a mass cancel of the ledger took
    /// off the book that were no entry, each with its line's `(qty,
    /// seq_no)`: what was left of it then, and where in the instrument's
    /// report sequence it left. The transaction was applied before the
    /// submit that placed the order. That submit, applied, takes its order
    /// from here and is canceled in place of becoming an entry.
    pub canceled: BTreeMap<OrderKey, (i64, i64)>,
    /// The instruments whose `base` Apply's first row gave, no read having
    /// given it since: a submit applied later lowers it to its own.
    pub base_from_apply: BTreeSet<u32>,
    /// The venue's count of the client's filled orders in the last settled
    /// read of an instrument that carried one ([`OrderState::filled`]), with
    /// that read's head: the count as of `base` while `base.head` is that
    /// head (spec §1.9 Settle).
    pub counted: BTreeMap<u32, (i64, u32)>,
}

/// What the ledger holds an applied transaction as (spec §1.9 Apply).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Role {
    /// The submit of an order. `wire_price`: the LIMIT price sent, raw;
    /// `None` for a MARKET order, which is sent with `ioc = 1`.
    Submit { wire_price: Option<i64> },
    /// A cancel or a mass cancel.
    Cancel,
    /// A replace: the order each quote replaces, in quote order.
    Replace(Vec<OrderKey>),
    /// A mass replace: each order's side and wire price, raw, in quote
    /// order.
    MassReplace(Vec<(u8, i64)>),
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
/// `Accepted`, `Updated` and a submit's `Filled`, `Canceled` and
/// `CanceledShort` are the submit's own order's; `Replaced`, and a replace's
/// `Filled`, `Canceled` and `CanceledShort` under its `new`, a replace
/// member's; `Listed`, and a mass replace's `Filled`, `Updated`, `Canceled`
/// and `CanceledShort` under its `key`, a mass replace order's; the others
/// an entry's.
#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    /// `OrderAccepted(P.order_id)`.
    Accepted(OrderKey),
    /// A mass replace's order `order` (its index in quote order) is placed
    /// as venue order `key`, of `qty` (`P_k.qty`): its `OrderAccepted`.
    Listed {
        order: usize,
        key: OrderKey,
        qty: i64,
    },
    /// A replace member's `OrderUpdated`: its order moves from venue order
    /// `old` to `new`, `P`'s, on `side` (`P.side`: its taker fills'), of
    /// whole quantity `quantity` (what `old` had filled, `carried`, plus
    /// `P.qty`) at `price` (`P.price`), raw.
    Replaced {
        old: OrderKey,
        new: OrderKey,
        side: u8,
        quantity: i64,
        price: i64,
    },
    /// A replace's take-off line left less of `old` than the table held
    /// (`C.qty < remaining`): fills the client has not applied came before
    /// it. The entry's `OrderStatusReport` as an open order, the entry with
    /// `remaining` the line's `qty`.
    TakenOffShort(OrderKey, Entry),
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
    /// The submit's order was held, and its cancel's line left less than
    /// the submit's own lines did (`qty < N.qty`): fills the client has not
    /// applied came between. The order's `OrderStatusReport`, `CANCELED`,
    /// in the `OrderCanceled`'s place: side, price and quantity `P`'s,
    /// `remaining` the held line's `qty`.
    CanceledShort(OrderKey, Entry),
    /// `OrderFilled`, maker, of the entry, and the entry as the line leaves
    /// it (`remaining` 0: it went).
    EntryFilled(OrderKey, Fill, Entry),
    /// `OrderCanceled` of the entry, with the entry as it went.
    EntryCanceled(OrderKey, Entry),
    /// The entry went, and its line left less than the table held (`qty <
    /// remaining`): fills the client has not applied came before it. The
    /// entry's `OrderStatusReport`, `CANCELED`, in the `OrderCanceled`'s
    /// place: the entry with `remaining` the line's `qty`.
    EntryCanceledShort(OrderKey, Entry),
    /// A line of a cancel or a mass cancel of the ledger that names no
    /// entry: the order it names, and the `qty` the line says was left of
    /// it. The cancel of the order the cache held open under that venue
    /// order id, as that order's `OrderStatusReport`, `CANCELED`; else a
    /// held order, or nothing.
    NoEntryCanceled(OrderKey, i64),
}

impl Effect {
    /// A line that took an entry off with less left than the table held:
    /// the entry and what the line left (spec §1.9 Apply, the take-off
    /// wait).
    fn short(&self) -> Option<(OrderKey, i64)> {
        match self {
            Self::EntryCanceledShort(key, left) | Self::TakenOffShort(key, left) => {
                Some((*key, left.remaining))
            }
            _ => None,
        }
    }

    /// This takes `key`'s entry or order off: its cancel, as an event or as
    /// the report in the event's place.
    fn cancels(&self, key: OrderKey) -> bool {
        matches!(
            self,
            Self::EntryCanceled(k, _) | Self::EntryCanceledShort(k, _) | Self::NoEntryCanceled(k, _)
                if *k == key
        )
    }
}

/// How an applied report moved an entry (spec §1.9 Settle).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moved {
    /// It made the entry.
    Made,
    /// It took this much off the entry's `remaining`.
    Fill(i64),
    /// The entry went; it was this.
    Gone(Entry),
}

/// One movement of the table by an applied report, under the report's
/// `seq_no`: what [`as_of`] undoes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Move {
    pub seq_no: i64,
    pub key: OrderKey,
    pub moved: Moved,
}

/// Instrument `instr_id`'s entries as of `head` (spec §1.9 Settle): the
/// table with every applied report of `seq_no ≥ head` undone. `journal`
/// holds the table's movements in the order they were applied.
#[must_use]
pub fn as_of(
    table: &OrderTable,
    journal: &[Move],
    instr_id: u32,
    head: i64,
) -> BTreeMap<OrderKey, Entry> {
    let mut entries: BTreeMap<OrderKey, Entry> = table
        .entries
        .range((instr_id, i64::MIN)..=(instr_id, i64::MAX))
        .map(|(k, e)| (*k, *e))
        .collect();
    let past = journal
        .iter()
        .rev()
        .filter(|m| m.key.0 == instr_id && m.seq_no >= head);
    for m in past {
        match m.moved {
            Moved::Made => {
                entries.remove(&m.key);
            }
            Moved::Fill(qty) => {
                if let Some(entry) = entries.get_mut(&m.key) {
                    entry.remaining += qty;
                }
            }
            Moved::Gone(entry) => {
                entries.insert(m.key, entry);
            }
        }
    }
    entries
}

/// A read agrees with the table as of its head (spec §1.9 Settle): the same
/// orders, each with the same `remaining`.
#[must_use]
pub fn agrees(as_of: &BTreeMap<OrderKey, Entry>, instr_id: u32, read: &OrderState) -> bool {
    as_of.len() == read.orders.len()
        && read.orders.iter().all(|o| {
            as_of
                .get(&(instr_id, o.order_id))
                .is_some_and(|e| e.remaining == o.remaining)
        })
}

/// What a re-base did (spec §1.9 Re-base).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rebased {
    /// The entries whose `OrderStatusReport` is sent: one whose `remaining`
    /// moved, and one made of an order of the read.
    pub reported: Vec<OrderKey>,
    /// The orders of the read that became entries: among `reported`.
    pub made: Vec<OrderKey>,
    /// The entries the read does not hold: gone, with no event and one
    /// `error` each.
    pub gone: Vec<(OrderKey, Entry)>,
    /// The entries the read, less the fills applied past its head, leaves
    /// nothing of: gone, each as it went (`remaining` 0), for the
    /// `OrderStatusReport` that states it `FILLED`.
    pub filled: Vec<(OrderKey, Entry)>,
    /// The entries the read does not hold and the venue's count says were
    /// filled in full ([`count_ahead`] equal to their number): gone, each
    /// as the table held it, for the `OrderStatusReport` that states it
    /// `FILLED`.
    pub filled_by_count: Vec<(OrderKey, Entry)>,
    /// [`count_ahead`] of the read, before `base` moved to it.
    pub count_ahead: Option<u32>,
    /// What the read and the table cannot both hold: one `error` each.
    pub errors: Vec<String>,
    /// The orders of the read that the table does not hold and that were
    /// left out, for an open placement on the instrument: one `warn` for all.
    pub left_out: Vec<OrderKey>,
}

/// Re-base instrument `instr_id` on `read` against the table as of the
/// read's head (spec §1.9 Re-base), then `base = (s, head)`. An entry a
/// report of `seq_no ≥ head` made or removed stays as that report left it.
///
/// - An entry whose `remaining` as of `head` differs from the read's: its
///   `remaining` moves by the difference, unless the read's is the one as
///   of `head` less its first k ≥ 1 fills of `seq_no ≥ head` in `seq_no`
///   order (`left_by_fills_past`). A difference that leaves nothing: the
///   entry goes, filled in full (`Rebased::filled`); one that would leave
///   less than nothing: one error, and the entry stays as it is.
/// - An entry the read does not hold goes, unless `deferred` names it: the
///   old order of a member of an open replace, which that replace's own
///   take-off line takes off. With [`count_ahead`] equal to the number of
///   the entries that go, each was filled in full
///   (`Rebased::filled_by_count`); else `Rebased::gone`. With an entry
///   `deferred` names among those the read does not hold, the count may be
///   that order's: every entry that goes is `Rebased::gone`, and what the
///   count is ahead by, up to the number of such orders, is kept for the
///   read after (`OrderTable::carry`).
/// - An order of the read that the table as of `head` does not hold, and
///   that no movement of the journal names, becomes an entry, `quantity =
///   quantity_of(key, remaining)`, unless `open_placement`: a submit or a
///   replace on the instrument is still to be applied, and may be the one
///   that placed it.
///
/// The journal keeps the movements of `seq_no ≥ head`, which the next
/// settle may undo.
pub fn rebase(
    table: &mut OrderTable,
    journal: &mut Vec<Move>,
    instr_id: u32,
    read: &OrderState,
    open_placement: bool,
    deferred: &[OrderKey],
    quantity_of: impl Fn(&OrderKey, i64) -> i64,
) -> Rebased {
    let mut out = Rebased::default();
    let held = as_of(table, journal, instr_id, read.head);
    let past = |m: &Move| m.key.0 == instr_id && m.seq_no >= read.head;
    for o in &read.orders {
        let key = (instr_id, o.order_id);
        match held.get(&key) {
            Some(was) if was.remaining != o.remaining => {
                if left_by_fills_past(journal, key, read.head, was.remaining, o.remaining) {
                    continue;
                }
                let by = o.remaining - was.remaining;
                match table.entries.get_mut(&key) {
                    Some(entry) if entry.remaining + by > 0 => {
                        entry.remaining += by;
                        entry.quantity = entry.quantity.max(entry.remaining);
                        out.reported.push(key);
                    }
                    // The read, less the fills applied past its head, leaves
                    // nothing: the order is filled in full.
                    Some(entry) if entry.remaining + by == 0 => {
                        entry.remaining = 0;
                        let left = *entry;
                        out.filled.push((key, left));
                        table.entries.remove(&key);
                        // In the journal as the last of its fills past the
                        // head left it: what a later settle undoes, and
                        // what the count of emptied entries holds.
                        let last = journal
                            .iter()
                            .filter(|m| past(m) && m.key == key)
                            .filter(|m| matches!(m.moved, Moved::Fill(_)))
                            .map(|m| m.seq_no)
                            .max();
                        if let Some(seq_no) = last {
                            journal.push(Move {
                                seq_no,
                                key,
                                moved: Moved::Gone(left),
                            });
                        }
                        continue;
                    }
                    Some(entry) => {
                        out.errors.push(format!(
                            "{} held {} as of sequence head {} and the read holds {}: with \
                             the reports applied since, {} remains of it; left as it is",
                            venue_order_id(key),
                            was.remaining,
                            read.head,
                            o.remaining,
                            entry.remaining
                        ));
                        continue;
                    }
                    // A report past the head took it off: it stays off.
                    None => {}
                }
                // What a later settle undoes holds the entry as moved here.
                for m in journal.iter_mut().filter(|m| past(m) && m.key == key) {
                    if let Moved::Gone(entry) = &mut m.moved {
                        entry.remaining += by;
                    }
                }
            }
            Some(_) => {}
            None => {
                let untouched =
                    !table.entries.contains_key(&key) && !journal.iter().any(|m| m.key == key);
                if untouched && open_placement {
                    out.left_out.push(key);
                } else if untouched {
                    let entry = Entry {
                        side: o.side,
                        price: o.price,
                        quantity: quantity_of(&key, o.remaining).max(o.remaining),
                        remaining: o.remaining,
                    };
                    table.entries.insert(key, entry);
                    out.made.push(key);
                    out.reported.push(key);
                }
            }
        }
    }
    out.count_ahead = count_ahead(table, journal, instr_id, read);
    let going = going(table, &held, read, deferred);
    // The old orders of open replaces that the read lacks: the count may be
    // theirs, and their replaces' outcomes decide them.
    let waiting = lacking(table, &held, read)
        .filter(|key| deferred.contains(key))
        .count();
    // The venue counts one filled order more per entry that goes: each was
    // filled in full.
    let counted = waiting == 0
        && !going.is_empty()
        && out.count_ahead.and_then(|n| usize::try_from(n).ok()) == Some(going.len());
    for key in going {
        if let Some(entry) = table.entries.remove(&key) {
            if counted {
                out.filled_by_count.push((key, entry));
            } else {
                out.gone.push((key, entry));
            }
        }
    }
    settle_to(table, journal, instr_id, read);
    table.carry(instr_id, out.count_ahead, waiting);
    out
}

/// `read` is what `was`, the `remaining` of `key` as of `head`, less the
/// first k ≥ 1 of its fills applied at `seq_no ≥ head`, in `seq_no` order,
/// leaves (spec §1.9 Re-base, the first bullet).
fn left_by_fills_past(journal: &[Move], key: OrderKey, head: i64, was: i64, read: i64) -> bool {
    let mut fills: Vec<(i64, i64)> = journal
        .iter()
        .filter(|m| m.key == key && m.seq_no >= head)
        .filter_map(|m| match m.moved {
            Moved::Fill(qty) => Some((m.seq_no, qty)),
            Moved::Made | Moved::Gone(_) => None,
        })
        .collect();
    fills.sort_unstable();
    let mut left = was;
    fills.iter().any(|(_, qty)| {
        left -= qty;
        left == read
    })
}

/// The entries `read` lacks (spec §1.9 Re-base, the second bullet): each
/// that `held`, the table as of the read's head, holds and the read does
/// not, and that the table still holds.
fn lacking<'a>(
    table: &'a OrderTable,
    held: &'a BTreeMap<OrderKey, Entry>,
    read: &'a OrderState,
) -> impl Iterator<Item = OrderKey> + 'a {
    held.keys()
        .filter(|key| !read.orders.iter().any(|o| o.order_id == key.1))
        .filter(|key| table.entries.contains_key(key))
        .copied()
}

/// The entries a re-base on `read` takes off (spec §1.9 Re-base, the
/// second bullet): those it [`lacking`], but those `deferred` names: the
/// old orders of open replaces.
fn going(
    table: &OrderTable,
    held: &BTreeMap<OrderKey, Entry>,
    read: &OrderState,
    deferred: &[OrderKey],
) -> Vec<OrderKey> {
    lacking(table, held, read)
        .filter(|key| !deferred.contains(key))
        .collect()
}

/// `base = (s, head)` of a read that is settled (spec §1.9 Settle); the
/// journal drops the instrument's movements below `head`.
pub fn settle_to(
    table: &mut OrderTable,
    journal: &mut Vec<Move>,
    instr_id: u32,
    read: &OrderState,
) {
    table.base.insert(instr_id, (read.slot, read.head));
    table.base_from_apply.remove(&instr_id);
    table.count_at(instr_id, read);
    journal.retain(|m| m.key.0 != instr_id || m.seq_no >= read.head);
}

/// Settle `read`, which agrees with the table as of its head (spec §1.9
/// Settle): `base` is the read. Its [`count_ahead`], taken before, is
/// returned.
pub fn settle_agreed(
    table: &mut OrderTable,
    journal: &mut Vec<Move>,
    instr_id: u32,
    read: &OrderState,
) -> Option<u32> {
    let ahead = count_ahead(table, journal, instr_id, read);
    settle_to(table, journal, instr_id, read);
    ahead
}

/// The entries of `instr_id` that applied fills emptied at a `seq_no` in
/// `[from, to)`: each `Gone` of the journal beside a `Fill` of its key at
/// its `seq_no` (spec §1.9 Re-base, the count).
fn emptied_by_fills(journal: &[Move], instr_id: u32, from: i64, to: i64) -> u32 {
    let at = |m: &Move| m.key.0 == instr_id && (from..to).contains(&m.seq_no);
    let filled = |gone: &Move| {
        journal.iter().any(|m| {
            m.key == gone.key && m.seq_no == gone.seq_no && matches!(m.moved, Moved::Fill(_))
        })
    };
    let emptied = journal
        .iter()
        .filter(|m| at(m) && matches!(m.moved, Moved::Gone(_)) && filled(m));
    u32::try_from(emptied.count()).unwrap_or(u32::MAX)
}

/// How far the venue's count of the client's filled orders in `read` is
/// ahead of the count kept at `instr_id`'s `base` plus the entries the
/// applied fills emptied from that head to the read's (spec §1.9 Re-base,
/// the count): the resting orders filled in full with no fill line applied.
/// `None`: no count in `read`, or none kept at `base.head`.
#[must_use]
pub fn count_ahead(
    table: &OrderTable,
    journal: &[Move],
    instr_id: u32,
    read: &OrderState,
) -> Option<u32> {
    let (head, at_base) = *table.counted.get(&instr_id)?;
    let (_, base_head) = *table.base.get(&instr_id)?;
    if head != base_head {
        return None;
    }
    let own = emptied_by_fills(journal, instr_id, head, read.head);
    Some(read.filled?.wrapping_sub(at_base).wrapping_sub(own))
}

/// What applying a transaction gave (spec §1.9 Apply).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Applied {
    pub effects: Vec<Effect>,
    /// A submit's `P`: the order it names, and `P.qty`.
    pub placed: Option<(OrderKey, i64)>,
    /// How the table moved, in order.
    pub moves: Vec<Move>,
    /// A submit's anomaly row, or the null logs or the cut of any other
    /// transaction that is not whole (spec §1.5): why. One `error` record; a
    /// ledger entry is retained.
    pub anomaly: Option<String>,
    /// One per line that yields nothing (spec §1.9 Apply, last row): one
    /// `error` record each.
    pub errors: Vec<String>,
}

/// Apply one landed transaction with `err = null` (spec §1.9 Apply): `logs`
/// and `venue_instructions` as `getTransaction` returned them, `role` what
/// the ledger holds it as,
/// `c` the ClientPrimary id (`None`: not read yet, so no line is ours by its
/// `client_id`), `program_id` the venue program (a line is a report only
/// inside its invocation, spec §1.5), `ctxs` the directory's instruments by
/// `instr_id`.
///
/// A submit: `P` = the first tag-10 line; `F` = the tag-11 lines after `P`
/// (every tag-11 line when there is no `P`); `N` = a tag-12 line after `P`
/// (any tag-12 line when there is no `P`); `fees` = Σ tag-15 `fees`. A fill
/// is the submit's by its position after `P`: its `client_id` and `order_id`
/// name the matched resting order or the pool (spec §1.5). Every line read
/// is one of the transaction's lines: before its first `Log truncated` line,
/// its cut. A transaction is whole with no cut, or when as many venue
/// invocations open and close before its cut as `venue_instructions`
/// counts; no line at all is null logs.
///
/// | Lines | Effects |
/// |---|---|
/// | submit, whole: `P`, `F` × k ≥ 0 each convertible, and `N` iff `P.ioc = 0` and `P.qty − Σ F.qty > 0`, with `N.qty` equal to it | `Accepted`, `Filled` × k. With `N`: the entry `{P.side, P.price, P.qty, N.qty}`, and `Updated` iff `P.price ≠` the wire price. Without: `Canceled` iff `Σ F.qty < P.qty` |
/// | submit, whole, with log lines: no `P`, no `F`, no `N` | `Canceled(None)` |
/// | submit, any other logs (null, not whole, an `N` the first row does not admit or one it wants and does not find, `F` without `P`, an `F` not convertible) | `anomaly`: `Accepted` and one `Filled` per convertible `F` iff `P`; no terminal effect, no entry |
/// | any transaction: a tag-11 line of `c` naming an entry, on the entry's side, `F.qty ≤ remaining` | `EntryFilled`; `remaining −= F.qty`; at 0 the entry goes |
/// | any transaction: a tag-13 or tag-14 line of `c`, or a tag-17 line under a tag-16 line of `c`, naming an entry | `EntryCanceled`; the entry goes. A line whose `qty` is below the entry's `remaining`: `EntryCanceledShort` in its place; above it: one text in `errors` |
/// | a cancel of the ledger: each tag-13 line, and each tag-17 line under a tag-16 line | the row above for the entry it names, whatever its `seq_no`; for an order that is no entry, `NoEntryCanceled` with the line's `qty`, and the order goes to `table.canceled` with it |
/// | no submit, null logs | `anomaly`; no line is read |
/// | no submit, not whole | `anomaly`, naming the cut and the venue invocations that do not close before it; its lines are read by the rows of any transaction |
/// | any transaction: a tag-11 or tag-14 line of `c` with no instrument (spec §1.5), or a tag-11 line naming an entry that does not admit it | one text in `errors`; the other lines are read |
/// | a replace of old orders `o_1…o_n`, whole: each `C_i` names an entry; `n` tag-10 lines; each `P_i` with `ioc = 0` on `C_i`'s side; each `F_i` convertible; `N_i` iff `P_i.qty − Σ F_i.qty > 0`, with `N_i.qty` equal to it; `fees_i` convertible in a group with an `F_i` | per line, in log order: at `C_i` the entry `o_i` goes, with `TakenOffShort` when `C_i` left less than its `remaining`, one text in `errors` when more; at `P_i`, `Replaced` with `quantity = carried_i + P_i.qty`, `carried_i` = `o_i`'s `quantity − C_i.qty`; per `F_i`, `Filled` under `P_i`'s order (`fees_i` on the last); at `N_i`, the entry `{P_i.side, P_i.price, carried_i + P_i.qty, N_i.qty}`, or, for a held order, `Canceled` or `CanceledShort` in its place |
/// | a replace, any other logs (null: no line is read) | `anomaly`: each `C_i` takes its entry off as above; each member with `P_i` on its side, `Replaced` (`carried_i` from its entry, `quantity − remaining`, without `C_i`) and one `Filled` per convertible `F_i`; no entry |
///
/// | a mass replace of orders `o_1…o_n`, whole: `n` tag-10 lines, each `P_k` with `ioc = 0` on `o_k`'s side, each group admitted by the submit's first row | per order, `Listed` at `P_k`, `Filled` per `F_k`; after its group's last line, at `N_k` the entry `{P_k.side, P_k.price, P_k.qty, N_k.qty}` (a held order: `Canceled` or `CanceledShort` in its place) and `Updated` iff `P_k.price` is not `o_k`'s wire price; without `N_k`, `Canceled` iff `Σ F_k.qty < P_k.qty` |
/// | a mass replace, any other logs (null: no line is read) | `anomaly`: `Listed` and one `Filled` per convertible `F_k` for each order with its `P_k`; no entry |
///
/// A mass replace's tag-17 lines under its tag-16 line are read as a
/// cancel's of the ledger; its tag-10 lines in log order are its orders'
/// sorted by side, side 0 first, each side in quote order.
///
/// A replace's lines: `C_i` = the tag-13 line naming `o_i`, read whatever
/// its `client_id` and `seq_no`, never by the fifth row; the tag-10 lines in
/// log order are the members' sorted by side, bids first, then in quote
/// order, a member's side being its `C_i`'s, else its entry's; `P_i`'s
/// group = `P_i`, the tag-11 lines `F_i` up to the next tag-10 line, a
/// tag-12 line `N_i` among them, and `fees_i` = Σ their tag-15 `fees`.
///
/// The fourth and fifth rows do not read a line whose `seq_no` is below its
/// instrument's `base.head`. The caller applies a transaction once, by
/// signature.
///
/// A cancel of the ledger may be applied before the submit of an order it
/// took off the book: its line names no entry then, and the order is held
/// in `table.canceled` with its line's `qty` and `seq_no`. A submit takes
/// its `P`'s order out of there, whatever its row; on the first row with
/// `N`, the effect is `Canceled` with `P`'s order in place of the entry and
/// of `Updated`, or `CanceledShort` when the held `qty` is below `N.qty`.
/// For the table as of a head ([`as_of`]) that order is the entry
/// `{P.side, P.price, P.qty, N.qty}` from `N.seq_no` to the held line's
/// `seq_no`: `moves` holds its making and its leaving. The caller decides
/// which of these orders stay held between two transactions.
pub fn apply(
    table: &mut OrderTable,
    c: Option<u32>,
    role: Role,
    logs: &[String],
    venue_instructions: Option<u32>,
    program_id: &str,
    ctxs: &HashMap<u32, InstrCtx>,
) -> Applied {
    let mut out = Applied::default();
    let unread = if logs.is_empty() {
        Some("no log messages (meta.logMessages null): no line is read".to_owned())
    } else {
        not_whole(logs, venue_instructions, program_id)
    };
    let submit = matches!(role, Role::Submit { .. });
    if !submit && logs.is_empty() {
        out.anomaly = unread;
        return out;
    }
    let reports = decode_reports(logs, program_id);

    // The submit's own lines, and whether they are its first row's.
    let mut anomalies: Vec<String> = unread.clone().into_iter().collect();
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
    // An `N` the first row admits.
    let rests = match (place, new) {
        (Some(p), Some(n)) if p.ioc == 0 && left > 0 && i128::from(n.qty) == left => Some(n),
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
    out.placed = place.map(|p| ((p.instr_id.0, p.order_id), p.qty));
    // A mass replace's tag-13 and tag-17 lines are a cancel's and a mass
    // cancel's of the ledger.
    let of_ledger = matches!(role, Role::Cancel | Role::MassReplace(_));
    // A replace's members, and whether its lines are its first row's.
    let mut quotes = match &role {
        Role::Replace(olds) => quotes(table, olds, &reports, ctxs, &mut anomalies),
        _ => Vec::new(),
    };
    // A mass replace's orders (side, wire price) and their place groups.
    let wire: &[(u8, i64)] = match &role {
        Role::MassReplace(orders) => orders,
        _ => &[],
    };
    let mut groups = listed(wire, &reports, ctxs, &mut anomalies);
    let whole = anomalies.is_empty();
    // The mass replace order whose group the lines are in.
    let mut open: Option<usize> = None;
    // The tag-16 line the lines below it are under: its client and instrument.
    let mut mass = None;
    for (i, (event, instr)) in reports.iter().enumerate() {
        match event {
            DeriverseLogEvent::SpotPlaceOrder(p) => {
                mass = None;
                let placing = quotes.iter_mut().find_map(|q| {
                    let g = q.group.as_mut().filter(|g| g.at == i)?;
                    Some((q.old, q.carried, g))
                });
                if let Some((old, carried, group)) = placing {
                    let new = group.new_order();
                    group.held = table.canceled.remove(&new);
                    out.effects.push(Effect::Replaced {
                        old,
                        new,
                        side: p.side,
                        quantity: carried.saturating_add(p.qty),
                        price: p.price,
                    });
                }
                let at = groups
                    .iter()
                    .position(|g| g.as_ref().is_some_and(|g| g.at == i));
                if let Some(k) = at {
                    // The group before this one has had its last line.
                    if let Some(before) = open.replace(k).filter(|_| whole) {
                        close_listed(table, &mut groups, before, wire, &reports, ctxs, &mut out);
                    }
                    if let Some(group) = groups[k].as_mut() {
                        let key = group.new_order();
                        group.held = table.canceled.remove(&key);
                        out.effects.push(Effect::Listed {
                            order: k,
                            key,
                            qty: p.qty,
                        });
                    }
                }
            }
            DeriverseLogEvent::SwapOrder(_) => mass = None,
            DeriverseLogEvent::SpotFillOrder(f) => {
                if let (Some(key), true) = (own_key, place_at.is_some_and(|at| i > at)) {
                    if let Some(Some(fill)) = taker.next() {
                        out.effects.push(Effect::Filled(key, fill));
                    }
                }
                let quoted = quotes.iter().find_map(|q| {
                    let g = q.group.as_ref()?;
                    let (_, fill) = g.fills.iter().find(|(at, _)| *at == i)?;
                    Some((g.new_order(), fill.clone()?))
                });
                if let Some((new, fill)) = quoted {
                    out.effects.push(Effect::Filled(new, fill));
                }
                let listed_fill = groups.iter().flatten().find_map(|g| {
                    let (_, fill) = g.fills.iter().find(|(at, _)| *at == i)?;
                    Some((g.new_order(), fill.clone()?))
                });
                if let Some((key, fill)) = listed_fill {
                    out.effects.push(Effect::Filled(key, fill));
                }
                if c == Some(f.client_id.0) {
                    maker_fill(table, f, *instr, ctxs, &mut out);
                }
            }
            DeriverseLogEvent::SpotNewOrder(n) if whole => {
                let resting = quotes.iter_mut().find_map(|q| {
                    let g = q.group.as_mut().filter(|g| g.rests == Some(i))?;
                    Some((q.carried, g))
                });
                if let Some((carried, group)) = resting {
                    let p = group.place;
                    let rested = Entry {
                        side: p.side,
                        price: p.price,
                        quantity: carried.saturating_add(p.qty),
                        remaining: n.qty,
                    };
                    let key = group.new_order();
                    rest(table, key, rested, n.seq_no, group.held.take(), &mut out);
                }
            }
            DeriverseLogEvent::SpotOrderCancel(r) => {
                mass = None;
                match quotes.iter().find(|q| q.take_off == Some(i)) {
                    Some(q) => take_off(table, q.old, r, &mut out),
                    None => {
                        let (key, ours) = ((r.instr_id.0, r.order_id), c == Some(r.client_id.0));
                        cancel_line(table, key, (r.qty, r.seq_no), of_ledger, ours, &mut out);
                    }
                }
            }
            DeriverseLogEvent::SpotOrderRevoke(r) if c == Some(r.client_id.0) => match instr {
                Some(instr_id) => {
                    let key = (*instr_id, r.order_id);
                    cancel_line(table, key, (r.qty, r.seq_no), false, true, &mut out);
                }
                None => out.errors.push(format!(
                    "SpotOrderRevoke of our order {} (seq_no {}) has no instrument",
                    r.order_id, r.seq_no
                )),
            },
            DeriverseLogEvent::SpotPlaceMassCancel(h) => {
                mass = Some((h.client_id.0, h.instr_id.0));
            }
            DeriverseLogEvent::SpotMassCancel(r) => {
                if let Some((client, instr_id)) = mass {
                    let (key, ours) = ((instr_id, r.order_id), c == Some(client));
                    cancel_line(table, key, (r.qty, r.seq_no), of_ledger, ours, &mut out);
                }
            }
            _ => {}
        }
    }
    if let Some(last) = open.filter(|_| whole) {
        close_listed(table, &mut groups, last, wire, &reports, ctxs, &mut out);
    }

    let Role::Submit { wire_price } = role else {
        // No submit: the cut or null logs, and a replace's other causes.
        out.anomaly = (!anomalies.is_empty()).then(|| anomalies.join("; "));
        return out;
    };
    // A cancel of the ledger, applied before this submit, took its order off.
    let held = own_key.and_then(|key| table.canceled.remove(&key));
    if !anomalies.is_empty() {
        out.anomaly = Some(anomalies.join("; "));
        return out;
    }
    match (place, rests) {
        (Some(p), Some(n)) => {
            let key = (p.instr_id.0, p.order_id);
            let rested = Entry {
                side: p.side,
                price: p.price,
                quantity: p.qty,
                remaining: n.qty,
            };
            let entry = rest(table, key, rested, n.seq_no, held, &mut out);
            if entry && wire_price != Some(p.price) {
                updated(key, &p, wire_price, ctxs, &mut out);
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

/// The submit's first row's `Updated` of order `key`, which rests at
/// `P.price` where `wire_price` was sent (spec §1.9 Apply): `P.qty` at
/// `P.price`; one text in `errors` when they do not convert.
fn updated(
    key: OrderKey,
    p: &SpotPlaceOrderReport,
    wire_price: Option<i64>,
    ctxs: &HashMap<u32, InstrCtx>,
    out: &mut Applied,
) {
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

/// A placed order `key` rests as `rested`, its `N` at `n_seq_no` (spec §1.9
/// Apply, the first row and the replace rows); `true` when it became an
/// entry. `held`: a cancel of the ledger, applied before, took it off,
/// leaving `(qty, seq_no)`. Then no entry is made, and its cancel follows:
/// `CanceledShort` when the held line left less than `N` did, else
/// `Canceled`, one text in `errors` when it left more. As of a head between
/// its `N` and the held line it rested as `rested`: `out.moves` holds its
/// making and its leaving.
fn rest(
    table: &mut OrderTable,
    key: OrderKey,
    rested: Entry,
    n_seq_no: i64,
    held: Option<(i64, i64)>,
    out: &mut Applied,
) -> bool {
    let Some((left, left_at)) = held else {
        if let Some(old) = table.entries.insert(key, rested) {
            out.moves.push(Move {
                seq_no: n_seq_no,
                key,
                moved: Moved::Gone(old),
            });
        }
        out.moves.push(Move {
            seq_no: n_seq_no,
            key,
            moved: Moved::Made,
        });
        return true;
    };
    for (seq_no, moved) in [(n_seq_no, Moved::Made), (left_at, Moved::Gone(rested))] {
        out.moves.push(Move { seq_no, key, moved });
    }
    if (0..rested.remaining).contains(&left) {
        // Fills the client has not applied came before the cancel.
        let reported = Entry {
            remaining: left,
            ..rested
        };
        out.effects.push(Effect::CanceledShort(key, reported));
    } else {
        if left != rested.remaining {
            out.errors.push(format!(
                "{} was cancelled with {left} left by its line, and its own placement left {} \
                 of it",
                venue_order_id(key),
                rested.remaining
            ));
        }
        out.effects.push(Effect::Canceled(Some(key)));
    }
    false
}

/// One member of a replace (spec §1.9 Apply, the replace rows): the order
/// its quote replaces, and its lines.
struct Quote {
    old: OrderKey,
    /// `C`: the index of its take-off line.
    take_off: Option<usize>,
    /// Its side: its take-off line's, else its entry's.
    side: Option<u8>,
    /// What the old order had filled.
    carried: i64,
    /// Its place group, when it has one on its side.
    group: Option<Group>,
}

/// A replace's place group: `P`, and the indexes of its lines.
struct Group {
    /// `P`'s index.
    at: usize,
    place: SpotPlaceOrderReport,
    /// Each tag-11 line's index, and its taker fill when it converts.
    fills: Vec<(usize, Option<Fill>)>,
    /// The index of the `N` its quote admits.
    rests: Option<usize>,
    /// The new order is held: a cancel of the ledger, applied before, took
    /// it off (set at `P`).
    held: Option<(i64, i64)>,
}

impl Group {
    fn new_order(&self) -> OrderKey {
        (self.place.instr_id.0, self.place.order_id)
    }
}

/// A replace's members and their lines (spec §1.9 Apply, the replace rows):
/// `C_i` the tag-13 line naming `olds[i]`; the tag-10 lines in log order
/// are the members' sorted by side, bids first, each side in quote order;
/// a group runs to the next tag-10 line. Every reason its lines are not its
/// first row's goes to `anomalies`.
fn quotes(
    table: &OrderTable,
    olds: &[OrderKey],
    reports: &[(DeriverseLogEvent, Option<u32>)],
    ctxs: &HashMap<u32, InstrCtx>,
    anomalies: &mut Vec<String>,
) -> Vec<Quote> {
    let mut quotes: Vec<Quote> = olds
        .iter()
        .map(|old| {
            let take_off = reports.iter().position(|(e, _)| {
                matches!(e, DeriverseLogEvent::SpotOrderCancel(r)
                    if (r.instr_id.0, r.order_id) == *old)
            });
            let line = take_off.and_then(|at| match reports[at].0 {
                DeriverseLogEvent::SpotOrderCancel(r) => Some(r),
                _ => None,
            });
            let entry = table.entries.get(old);
            let id = venue_order_id(*old);
            match (line, entry) {
                (None, _) => anomalies.push(format!("no take-off line of {id}")),
                (Some(_), None) => {
                    anomalies.push(format!("the take-off line of {id} names no entry"))
                }
                (Some(_), Some(_)) => {}
            }
            let carried = match (line, entry) {
                (Some(r), Some(e)) => e.quantity.saturating_sub(r.qty),
                (None, Some(e)) => e.quantity - e.remaining,
                (_, None) => 0,
            };
            Quote {
                old: *old,
                take_off,
                side: line.map(|r| r.side).or(entry.map(|e| e.side)),
                carried,
                group: None,
            }
        })
        .collect();
    let places: Vec<usize> = (0..reports.len())
        .filter(|&at| matches!(reports[at].0, DeriverseLogEvent::SpotPlaceOrder(_)))
        .collect();
    if places.len() != quotes.len() {
        anomalies.push(format!(
            "{} SpotPlaceOrder line(s) for {} quotes",
            places.len(),
            quotes.len()
        ));
    }
    let mut by_side: Vec<usize> = (0..quotes.len())
        .filter(|&i| quotes[i].side.is_some())
        .collect();
    by_side.sort_by_key(|&i| quotes[i].side);
    for (g, (&at, &i)) in places.iter().zip(&by_side).enumerate() {
        let DeriverseLogEvent::SpotPlaceOrder(p) = reports[at].0 else {
            continue;
        };
        let new = venue_order_id((p.instr_id.0, p.order_id));
        let quote = &mut quotes[i];
        if quote.side != Some(p.side) {
            anomalies.push(format!(
                "the group of {new} is on side {}: it is not its member's, {} on side {:?}",
                p.side,
                venue_order_id(quote.old),
                quote.side
            ));
            continue;
        }
        if p.ioc != 0 {
            anomalies.push(format!("the place line of {new} has ioc = {}", p.ioc));
        }
        let span = (at + 1)..places.get(g + 1).copied().unwrap_or(reports.len());
        let mut fill_at = Vec::new();
        let mut lines = Vec::new();
        let (mut fees, mut new_order) = (0_i128, None);
        for j in span {
            match reports[j].0 {
                DeriverseLogEvent::SpotFillOrder(f) => {
                    fill_at.push(j);
                    lines.push(f);
                }
                DeriverseLogEvent::SpotNewOrder(n) if new_order.is_none() => {
                    new_order = Some((j, n));
                }
                DeriverseLogEvent::SpotFees(f) => fees += i128::from(f.fees),
                _ => {}
            }
        }
        let fills = own_fills(&lines, fees, p.instr_id.0, ctxs, anomalies);
        let left = i128::from(p.qty) - lines.iter().map(|f| i128::from(f.qty)).sum::<i128>();
        let rests = match new_order {
            Some((j, n)) if left > 0 && i128::from(n.qty) == left => Some(j),
            Some((_, n)) => {
                anomalies.push(format!(
                    "SpotNewOrder for {} in the group of {new}: its quote admits one only for \
                     the {left} it left",
                    n.qty
                ));
                None
            }
            None if left > 0 => {
                anomalies.push(format!("no SpotNewOrder for the {left} left of {new}"));
                None
            }
            None => None,
        };
        quote.group = Some(Group {
            at,
            place: p,
            fills: fill_at.into_iter().zip(fills).collect(),
            rests,
            held: None,
        });
    }
    quotes
}

/// A mass replace's place groups (spec §1.9 Apply, the mass replace rows),
/// one per order of `orders` (each order's side and wire price, in quote
/// order): the tag-10 lines in log order are the orders' sorted by side,
/// side 0 first, each side in quote order; a group runs to the next tag-10
/// line. `None` for an order with no group on its side. Every reason the
/// lines are not each order's first row goes to `anomalies`, in the texts
/// of [`quotes`]. No order, no group and no text.
fn listed(
    orders: &[(u8, i64)],
    reports: &[(DeriverseLogEvent, Option<u32>)],
    ctxs: &HashMap<u32, InstrCtx>,
    anomalies: &mut Vec<String>,
) -> Vec<Option<Group>> {
    let mut groups: Vec<Option<Group>> = orders.iter().map(|_| None).collect();
    if orders.is_empty() {
        return groups;
    }
    let places: Vec<usize> = (0..reports.len())
        .filter(|&at| matches!(reports[at].0, DeriverseLogEvent::SpotPlaceOrder(_)))
        .collect();
    if places.len() != orders.len() {
        anomalies.push(format!(
            "{} SpotPlaceOrder line(s) for {} quotes",
            places.len(),
            orders.len()
        ));
    }
    let mut by_side: Vec<usize> = (0..orders.len()).collect();
    by_side.sort_by_key(|&k| orders[k].0);
    for (g, (&at, &k)) in places.iter().zip(&by_side).enumerate() {
        let DeriverseLogEvent::SpotPlaceOrder(p) = reports[at].0 else {
            continue;
        };
        let new = venue_order_id((p.instr_id.0, p.order_id));
        if p.side != orders[k].0 {
            anomalies.push(format!(
                "the group of {new} is on side {}: it is not its order's, quote {k} on side {}",
                p.side, orders[k].0
            ));
            continue;
        }
        if p.ioc != 0 {
            anomalies.push(format!("the place line of {new} has ioc = {}", p.ioc));
        }
        let span = (at + 1)..places.get(g + 1).copied().unwrap_or(reports.len());
        let mut fill_at = Vec::new();
        let mut lines = Vec::new();
        let (mut fees, mut new_order) = (0_i128, None);
        for j in span {
            match reports[j].0 {
                DeriverseLogEvent::SpotFillOrder(f) => {
                    fill_at.push(j);
                    lines.push(f);
                }
                DeriverseLogEvent::SpotNewOrder(n) if new_order.is_none() => {
                    new_order = Some((j, n));
                }
                DeriverseLogEvent::SpotFees(f) => fees += i128::from(f.fees),
                _ => {}
            }
        }
        let fills = own_fills(&lines, fees, p.instr_id.0, ctxs, anomalies);
        let left = i128::from(p.qty) - lines.iter().map(|f| i128::from(f.qty)).sum::<i128>();
        let rests = match new_order {
            Some((j, n)) if left > 0 && i128::from(n.qty) == left => Some(j),
            Some((_, n)) => {
                anomalies.push(format!(
                    "SpotNewOrder for {} in the group of {new}: its quote admits one only for \
                     the {left} it left",
                    n.qty
                ));
                None
            }
            None if left > 0 => {
                anomalies.push(format!("no SpotNewOrder for the {left} left of {new}"));
                None
            }
            None => None,
        };
        groups[k] = Some(Group {
            at,
            place: p,
            fills: fill_at.into_iter().zip(fills).collect(),
            rests,
            held: None,
        });
    }
    groups
}

/// The effects of mass replace order `k`'s whole group after its last line
/// (spec §1.9 Apply, the mass replace rows; the submit's first row): with
/// `N`, the entry `{P.side, P.price, P.qty, N.qty}`, or, for a held order,
/// its held arm, and `Updated` iff it made the entry and `P.price` is not
/// the order's wire price; without, `Canceled` iff `Σ F.qty < P.qty`.
fn close_listed(
    table: &mut OrderTable,
    groups: &mut [Option<Group>],
    k: usize,
    wire: &[(u8, i64)],
    reports: &[(DeriverseLogEvent, Option<u32>)],
    ctxs: &HashMap<u32, InstrCtx>,
    out: &mut Applied,
) {
    let (Some(Some(group)), Some(&(_, wire_price))) = (groups.get_mut(k), wire.get(k)) else {
        return;
    };
    let p = group.place;
    let key = group.new_order();
    let new = group.rests.and_then(|j| match reports[j].0 {
        DeriverseLogEvent::SpotNewOrder(n) => Some(n),
        _ => None,
    });
    let Some(n) = new else {
        let filled: i128 = group
            .fills
            .iter()
            .filter_map(|(at, _)| match reports[*at].0 {
                DeriverseLogEvent::SpotFillOrder(f) => Some(i128::from(f.qty)),
                _ => None,
            })
            .sum();
        if filled < i128::from(p.qty) {
            out.effects.push(Effect::Canceled(Some(key)));
        }
        return;
    };
    let rested = Entry {
        side: p.side,
        price: p.price,
        quantity: p.qty,
        remaining: n.qty,
    };
    let entry = rest(table, key, rested, n.seq_no, group.held.take(), out);
    if entry && p.price != wire_price {
        updated(key, &p, Some(wire_price), ctxs, out);
    }
}

/// A replace's take-off line of `key` (spec §1.9 Apply, the replace rows):
/// the entry goes, with `TakenOffShort` when the line left less than its
/// `remaining` (fills the client has not applied came before it), one text
/// in `errors` when it left more. What a settle undoes is the entry as the
/// table held it.
fn take_off(
    table: &mut OrderTable,
    key: OrderKey,
    line: &SpotOrderCancelReport,
    out: &mut Applied,
) {
    let Some(entry) = table.entries.remove(&key) else {
        return;
    };
    out.moves.push(Move {
        seq_no: line.seq_no,
        key,
        moved: Moved::Gone(entry),
    });
    if (0..entry.remaining).contains(&line.qty) {
        let reported = Entry {
            remaining: line.qty,
            ..entry
        };
        out.effects.push(Effect::TakenOffShort(key, reported));
    } else if line.qty != entry.remaining {
        out.errors.push(format!(
            "{} was taken off by its replace with {} left (seq_no {}), and the table held {} of \
             it",
            venue_order_id(key),
            line.qty,
            line.seq_no,
            entry.remaining
        ));
    }
}

/// Why a transaction with a cut is not whole (spec §1.5), naming the cut
/// and the venue invocations that do not close before it; `None` for one
/// with no cut, or with as many venue invocations closed before its cut as
/// `venue_instructions` counts.
fn not_whole(logs: &[String], venue_instructions: Option<u32>, program_id: &str) -> Option<String> {
    let cut = logs.iter().position(|l| l == LOG_TRUNCATED)?;
    let at = format!("logs truncated at line {} of {}", cut + 1, logs.len());
    let closed = invocations_closed(logs, program_id);
    let Some(counted) = venue_instructions else {
        return Some(format!(
            "{at}: its venue instructions are not counted (meta.innerInstructions null); \
             its lines before the cut are read"
        ));
    };
    let counted = usize::try_from(counted).unwrap_or(usize::MAX);
    match counted.checked_sub(closed) {
        Some(0) => None,
        Some(unclosed) => Some(format!(
            "{at}: {unclosed} of {counted} venue invocations do not close before the cut; its \
             lines before the cut are read"
        )),
        None => Some(format!(
            "{at}: {closed} venue invocations close before the cut and {counted} are counted; \
             its lines before the cut are read"
        )),
    }
}

impl OrderTable {
    /// Keep the count of `read`, the read `base` is now, with its head; a
    /// read with no count leaves none (spec §1.9 Settle).
    fn count_at(&mut self, instr_id: u32, read: &OrderState) {
        match read.filled {
            Some(n) => self.counted.insert(instr_id, (read.head, n)),
            None => self.counted.remove(&instr_id),
        };
    }

    /// Keep what the count just kept was `ahead` by, up to `orders`, for
    /// the read after: the count kept is lower by that much (spec §1.9
    /// Re-base, the second bullet). A count that is not ahead keeps nothing.
    fn carry(&mut self, instr_id: u32, ahead: Option<u32>, orders: usize) {
        let ahead = ahead.map_or(0, u32::cast_signed).max(0).unsigned_abs();
        let kept = ahead.min(u32::try_from(orders).unwrap_or(u32::MAX));
        if let Some((_, count)) = self.counted.get_mut(&instr_id) {
            *count = count.wrapping_sub(kept);
        }
    }

    /// `seq_no` is below `instr_id`'s `base.head`: the settled read already
    /// holds its report (spec §1.9 Apply).
    fn below_head(&self, instr_id: u32, seq_no: i64) -> bool {
        self.base
            .get(&instr_id)
            .is_some_and(|(_, head)| seq_no < *head)
    }

    /// `read` is not past `instr_id`'s `base` (spec §1.9 Settle): its slot
    /// is at or before `base.slot`, or its head is below `base.head`. Such a
    /// read is dropped: `base` never moves back.
    #[must_use]
    pub fn behind_base(&self, instr_id: u32, read: &OrderState) -> bool {
        self.base
            .get(&instr_id)
            .is_some_and(|(slot, head)| read.slot <= *slot || read.head < *head)
    }
}

/// One `info` line when a settled read's count of filled orders is not the
/// client's own while no entry went unexplained: ahead, it holds an order
/// the table did not; behind (a negative number), the table emptied an
/// entry the venue did not count (`[log:filled-count-ahead]`).
fn note_count_ahead(instr_id: u32, read: &OrderState, ahead: Option<u32>) {
    let Some(n) = ahead.filter(|n| *n != 0) else {
        return;
    };
    // The difference is taken mod 2³²: one past 2³¹ is a count behind.
    let by = n.cast_signed();
    log::info!(
        "deriverse: order-state read of instrument {instr_id} at slot {} (sequence head {}): \
         the venue's count of filled orders is ahead of the client's by {by} \
         [log:filled-count-ahead]",
        read.slot,
        read.head
    );
}

/// The `warn` of orders of a read that are left out of the table while their
/// instrument has an open placement (spec §1.9 Read, Re-base): at a `connect`
/// with an empty table, and at a re-base. Until a settle takes them, this
/// client cannot cancel them, and a fill of one that leaves the book first
/// is not reported.
fn warn_left_out(instr_id: u32, orders: usize) {
    log::warn!(
        "deriverse: instrument {instr_id} has an open placement: {orders} order(s) of the read \
         are left out of the table until it resolves; they cannot be cancelled through this \
         client meanwhile [log:orders-left-out]"
    );
}

/// The `warn` of a read that is dropped for not being past its instrument's
/// `base` (spec §1.9 Settle).
fn warn_behind_base(table: &OrderTable, instr_id: u32, read: &OrderState) {
    log::warn!(
        "deriverse: order-state read of instrument {instr_id} at slot {} (sequence head {}) is \
         not past the instrument's base {:?}: dropped",
        read.slot,
        read.head,
        table.base.get(&instr_id)
    );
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
            let left = *entry;
            let mut moved = |moved| {
                out.moves.push(Move {
                    seq_no: f.seq_no,
                    key,
                    moved,
                });
            };
            moved(Moved::Fill(f.qty));
            if left.remaining == 0 {
                table.entries.remove(&key);
                moved(Moved::Gone(left));
            }
            out.effects.push(Effect::EntryFilled(key, fill, left));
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

/// A line that takes `key` off the book (spec §1.9 Apply, the fifth row),
/// and says `qty` was left of it. `of_ledger`: a tag-13 or tag-17 line of a
/// cancel or a mass cancel of the ledger, read whatever its `seq_no` and
/// whether or not `key` is an entry; an order that is no entry is held, in
/// `table.canceled`, with its `qty` and `seq_no`. Any other line is read iff
/// it is ours, at or past its instrument's base head, and names an entry.
///
/// The entry goes. With `qty` below its `remaining`, fills the client has
/// not applied came before the line: `EntryCanceledShort`, the entry's
/// report in the `OrderCanceled`'s place. With `qty` above it, or below
/// zero, one error. What a settle undoes is the entry as the table held it.
fn cancel_line(
    table: &mut OrderTable,
    key: OrderKey,
    (qty, seq_no): (i64, i64),
    of_ledger: bool,
    ours: bool,
    out: &mut Applied,
) {
    let entry = if of_ledger {
        let entry = table.entries.remove(&key);
        if entry.is_none() {
            table.canceled.insert(key, (qty, seq_no));
        }
        entry
    } else if !ours || table.below_head(key.0, seq_no) {
        return;
    } else {
        let Some(entry) = table.entries.remove(&key) else {
            return;
        };
        Some(entry)
    };
    let Some(entry) = entry else {
        out.effects.push(Effect::NoEntryCanceled(key, qty));
        return;
    };
    out.moves.push(Move {
        seq_no,
        key,
        moved: Moved::Gone(entry),
    });
    if (0..entry.remaining).contains(&qty) {
        let reported = Entry {
            remaining: qty,
            ..entry
        };
        out.effects.push(Effect::EntryCanceledShort(key, reported));
        return;
    }
    if qty != entry.remaining {
        out.errors.push(format!(
            "{} went with {qty} left by its line (seq_no {seq_no}), and the table held {} of it",
            venue_order_id(key),
            entry.remaining
        ));
    }
    out.effects.push(Effect::EntryCanceled(key, entry));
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
/// `getMultipleAccounts` rounds of one spec §1.8 account-state read at the
/// most (spec §4).
pub const ACCOUNT_STATE_ROUNDS: u32 = 3;
/// Entries of one scan: one `getSignaturesForAddress` page (spec §1.9 Scan,
/// §4).
pub const HISTORY_SCAN_MAX: usize = 1_000;
/// A hinted signature's notified read and the `getTransaction` reads after
/// it (spec §1.9 Hint, §4); and hand-overs of a transaction in a take-off
/// wait (spec §1.9 Apply).
pub const HINT_ATTEMPTS: u32 = 3;
/// Transactions the hint keeps for a submit's outcome (spec §1.9 Hint, §4).
pub const HINT_KEPT_MAX: usize = 64;
/// `FillReport`s the fill record keeps: the newest (spec §1.9 Fill record,
/// §4).
pub const FILL_REPORTS_MAX: usize = 10_000;
/// The age below which the cached blockhash read signs a transaction of a
/// client whose `blockhash_refresh_ms` is above 0 (spec §1.6 step 3, §4).
pub const BLOCKHASH_REUSE_MAX_AGE_MS: u64 = 5_000;
/// The most `blockhash_refresh_ms` takes: half of
/// [`BLOCKHASH_REUSE_MAX_AGE_MS`] (spec §2.5).
pub const BLOCKHASH_REFRESH_MS_MAX: u64 = BLOCKHASH_REUSE_MAX_AGE_MS / 2;
/// The least `blockhash_refresh_ms` above 0 takes (spec §2.5, §4).
pub const BLOCKHASH_REFRESH_MS_MIN: u64 = 100;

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
/// drv-errors `NodeWasNotFound` (`code = 175`): the order does not rest on
/// that side; `AssetNotFound` (`code = 212`): the client has no `SpotOrders`
/// row for the instrument (spec §1.4).
pub const NOT_RESTING_CODES: [u32; 2] = [175, 212];
/// A cancel whose venue order id names no resting order, or whose landed
/// transaction failed with one of [`NOT_RESTING_CODES`] (spec §1.9 Cancel);
/// a replace the venue refuses with one of them (spec §1.9 Replace).
pub const DERIVERSE_NOT_RESTING: &str = "DERIVERSE_NOT_RESTING";
/// A cancel whose transaction expired (spec §1.9 Cancel).
pub const DERIVERSE_EXPIRED: &str = "DERIVERSE_EXPIRED";
/// `DERIVERSE_NO_MODIFY: <detail>`: a modify the venue's quote replace
/// cannot carry (spec §1.9 Replace, the deny rows).
pub const DERIVERSE_NO_MODIFY: &str = "DERIVERSE_NO_MODIFY";
/// A modify of an order that is a member of an open replace, or whose
/// instrument has a mass replace unanswered (spec §1.9 Replace): retry after
/// that outcome.
pub const DERIVERSE_MODIFY_IN_FLIGHT: &str = "DERIVERSE_MODIFY_IN_FLIGHT";

/// `err`, a transaction error (compact JSON), is venue error `code` raised
/// by the venue instruction, index [`FIRST_VENUE_IX`] of its transaction.
fn is_venue_error(err: &str, code: u32) -> bool {
    serde_json::from_str::<serde_json::Value>(err).is_ok_and(|v| {
        v == serde_json::json!({"InstructionError": [FIRST_VENUE_IX, {"Custom": code}]})
    })
}

/// `err` is one of [`NOT_RESTING_CODES`], from the venue instruction.
fn is_not_resting(err: &str) -> bool {
    NOT_RESTING_CODES.iter().any(|c| is_venue_error(err, *c))
}

/// A `Price` in raw `DF` units, by integer arithmetic (spec §1.4). `Err`: a
/// price finer than `1/DF`, or past `i64`.
fn price_raw(price: Price) -> anyhow::Result<i64> {
    let decimal = price.as_decimal();
    u32::from(PRICE_PRECISION)
        .checked_sub(decimal.scale())
        .and_then(|up| decimal.mantissa().checked_mul(10_i128.pow(up)))
        .and_then(|raw| i64::try_from(raw).ok())
        .with_context(|| format!("price {price} is not an i64 count of 1/DF"))
}

/// The venue's side of an NT order side: 0 = bid, 1 = ask (spec §1.4).
fn venue_side(side: OrderSide) -> u8 {
    match side {
        OrderSide::Buy => 0,
        OrderSide::Sell => 1,
    }
}

/// One spec §1.8 account-state read.
#[derive(Clone)]
pub struct SpotState {
    /// The `context.slot` of the reply every account is decoded from.
    pub slot: u64,
    /// The ClientPrimary account's `id`: `c` (spec §1.9).
    pub client_id: u32,
    /// The ClientPrimary account's asset records.
    pub records: Vec<AssetRecord>,
    /// `(instr_id, row)` per read `SpotOrders` row.
    pub infos: Vec<(u32, SpotClientInfo)>,
    /// Wall-clock time at which that reply arrived.
    pub ts: UnixNanos,
}

/// Read the spot account state (spec §1.8): rounds of one
/// `getMultipleAccounts` each, at most [`ACCOUNT_STATE_ROUNDS`]. A round asks
/// for the ClientPrimary account and the `SpotClientInfos` account of each
/// `SpotOrders` row, of an instrument inside the venue directory, that the
/// round before read (the first round: none). The read is the first round
/// whose ClientPrimary rows are those rows, decoded wholly from its reply.
/// `Ok(None)`: no ClientPrimary account, logged once at warn. A `SpotOrders`
/// row whose instrument is outside the venue directory is skipped with a
/// warn. `Err`: no such round, a row owned by another client than the
/// header's `id`, an RPC failure, a failed decode.
pub async fn read_spot_state(
    rpc: &dyn SolanaRpc,
    ctx: &VenueContext,
    clock: &AtomicTime,
) -> anyhow::Result<Option<SpotState>> {
    let version = ctx.dir.version;
    let mut rows: Vec<(u32, u32)> = Vec::new();
    for _ in 0..ACCOUNT_STATE_ROUNDS {
        let asked: Vec<(u32, u32, Pubkey)> = rows
            .iter()
            .filter_map(|&(instr_id, temp_id)| {
                let meta = ctx.dir.instruments.get(&instr_id)?;
                Some((instr_id, temp_id, spot_client_infos_address(&ctx.dir, meta)))
            })
            .collect();
        let keys: Vec<String> = std::iter::once(ctx.client_primary)
            .chain(asked.iter().map(|(_, _, address)| *address))
            .map(|k| k.to_string())
            .collect();
        let (slot, accounts) = rpc.get_multiple_accounts(&keys).await?;
        let ts = clock.get_time_ns();
        let Some(primary) = accounts.first().and_then(Option::as_deref) else {
            log::warn!(
                "deriverse: no ClientPrimary account {}: no AccountState (run drv-setup)",
                keys[0]
            );
            return Ok(None);
        };
        let (header, records) = decode_client_primary(primary, version)?;
        let read = spot_orders_records(&records);
        if read != rows {
            rows = read;
            continue;
        }
        for (instr_id, temp_id) in &rows {
            if !ctx.dir.instruments.contains_key(instr_id) {
                log::warn!(
                    "deriverse: SpotOrders row of instr {instr_id} (temp_id {temp_id}) is \
                     outside the venue directory: skipped; its available and in-orders tokens \
                     are not in the AccountState, nor its resting orders in the status reports \
                     [log:outside-row-skip]"
                );
            }
        }
        let mut infos = Vec::new();
        for (at, (instr_id, temp_id, address)) in asked.into_iter().enumerate() {
            let bytes = accounts
                .get(at + 1)
                .and_then(Option::as_deref)
                .with_context(|| {
                    format!("no SpotClientInfos account {address} (instr {instr_id})")
                })?;
            let info = spot_client_info(bytes, version, instr_id, temp_id)?;
            anyhow::ensure!(
                info.client.0 == header.id.0,
                "SpotClientInfo of instr {instr_id} belongs to client {}, not {}",
                info.client.0,
                header.id.0
            );
            infos.push((instr_id, info));
        }
        return Ok(Some(SpotState {
            slot,
            client_id: header.id.0,
            records,
            infos,
            ts,
        }));
    }
    anyhow::bail!(
        "the ClientPrimary account's SpotOrders rows changed between every two of \
         {ACCOUNT_STATE_ROUNDS} getMultipleAccounts rounds: no AccountState"
    )
}

/// One spec §1.8 order-state read of an instrument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderState {
    /// The reply's one `context.slot`: `s`.
    pub slot: u64,
    /// The instrument header's `log_seq_no`: the `seq_no` its next report
    /// takes.
    pub head: i64,
    /// The client's resting orders: `R`.
    pub orders: Vec<RestingOrder>,
    /// The instruments of the ClientPrimary account's `SpotOrders` rows;
    /// `None`: no such account.
    pub rows: Option<Vec<u32>>,
    /// The venue's count of the client's resting orders filled in full, as
    /// of `slot` (spec §1.8): the ClientPrimary header's
    /// `spot_filled_orders` plus the instrument's row's `filled_orders`.
    /// `None`: no ClientPrimary account, or a `SpotOrders` row of another
    /// instrument, whose own count the header takes at the client's next
    /// transaction there.
    pub filled: Option<u32>,
}

/// Read the order state of instrument `meta` (spec §1.8): one
/// `getMultipleAccounts` of the ClientPrimary account and the instrument's
/// `Instr`, `SpotClientInfos`, `SpotBidOrders`, `SpotAskOrders` and
/// `SpotLines` accounts, all at the reply's slot. No ClientPrimary account,
/// or one with no `SpotOrders` row for the instrument: no order. `Err`: an
/// RPC failure, no instrument account, a row owned by another client than
/// the header's `id`, a failed decode or walk ([`client_orders`]).
pub async fn read_order_state(
    rpc: &dyn SolanaRpc,
    ctx: &VenueContext,
    meta: &InstrMeta,
) -> anyhow::Result<OrderState> {
    let version = ctx.dir.version;
    let instr_id = meta.instr_id;
    let [bids, asks, lines] = spot_order_accounts(&ctx.dir, meta);
    let keys = [
        ctx.client_primary,
        meta.account,
        spot_client_infos_address(&ctx.dir, meta),
        bids,
        asks,
        lines,
    ]
    .map(|k| k.to_string());
    let (slot, accounts) = rpc.get_multiple_accounts(&keys).await?;
    let account = |at: usize, name: &str| {
        accounts
            .get(at)
            .and_then(Option::as_deref)
            .with_context(|| format!("no {name} account {} (instr {instr_id})", keys[at]))
    };
    let instr = decode_instr_account(account(1, "instrument")?, slot, version)?;
    anyhow::ensure!(
        instr.header.instr_id.0 == instr_id,
        "instrument account {} is instr {}, not {instr_id}",
        keys[1],
        instr.header.instr_id.0
    );
    let head = instr.header.log_seq_no;
    let Some(primary) = accounts.first().and_then(Option::as_deref) else {
        return Ok(OrderState {
            slot,
            head,
            orders: Vec::new(),
            rows: None,
            filled: None,
        });
    };
    let (header, records) = decode_client_primary(primary, version)?;
    let rows = spot_orders_records(&records);
    let mut in_row = 0;
    let orders = match rows.iter().find(|(i, _)| *i == instr_id) {
        None => Vec::new(),
        Some((_, temp_id)) => {
            let info =
                spot_client_info(account(2, "SpotClientInfos")?, version, instr_id, *temp_id)?;
            anyhow::ensure!(
                info.client.0 == header.id.0,
                "SpotClientInfo of instr {instr_id} belongs to client {}, not {}",
                info.client.0,
                header.id.0
            );
            in_row = info.filled_orders;
            client_orders(
                &info,
                header.id.0,
                account(3, "SpotBidOrders")?,
                account(4, "SpotAskOrders")?,
                account(5, "SpotLines")?,
                version,
                instr_id,
            )?
        }
    };
    let filled = filled_count(&rows, instr_id, header.spot_filled_orders, in_row);
    Ok(OrderState {
        slot,
        head,
        orders,
        rows: Some(rows.into_iter().map(|(i, _)| i).collect()),
        filled,
    })
}

/// [`OrderState::filled`] of instrument `instr_id` (spec §1.8): the header's
/// count plus its row's; `None` while `rows`, the client's `SpotOrders` rows
/// as `(instrument, temp_id)`, hold one of another instrument.
fn filled_count(rows: &[(u32, u32)], instr_id: u32, in_header: u32, in_row: u32) -> Option<u32> {
    rows.iter()
        .all(|(i, _)| *i == instr_id)
        .then(|| in_header.wrapping_add(in_row))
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
    /// The venue program, as log lines name it.
    program_id: String,
    key: Arc<SigningKey>,
    /// The spot instruments.
    instruments: HashMap<InstrumentId, InstrMeta>,
    /// What [`apply`] scales each of them by, its LUT and its NT id, by
    /// `instr_id`: `open_transport` fills the four in one loop.
    ctxs: HashMap<u32, InstrCtx>,
    luts: HashMap<u32, ResolvedLut>,
    ids: HashMap<u32, InstrumentId>,
    sender: TxSender<dyn SolanaRpc>,
    /// With `blockhash_refresh_ms` above 0: the blockhash cache (spec §1.6
    /// step 3).
    blockhash: Option<Arc<Mutex<BlockhashCache>>>,
}

/// A `getLatestBlockhash` reply that is a blockhash read
/// ([`check_blockhash_read`]), and when its request was first sent, on the
/// monotonic clock and on the wall clock (spec §1.6 step 3).
#[derive(Clone)]
struct BlockhashRead {
    hash: String,
    last_valid_block_height: u64,
    /// The reply's `context.slot`.
    slot: u64,
    asked: tokio::time::Instant,
    asked_wall: SystemTime,
    /// The fallback endpoint's reply (spec §1.6 Fallback).
    by_fallback: bool,
}

impl BlockhashRead {
    /// One read of `rpc`. `Err`: the read fails, or its reply is no
    /// blockhash read.
    async fn of(rpc: &dyn SolanaRpc) -> anyhow::Result<Self> {
        let asked = tokio::time::Instant::now();
        let asked_wall = SystemTime::now();
        let (hash, last_valid_block_height, slot) = rpc.get_latest_blockhash().await?;
        check_blockhash_read(last_valid_block_height, slot)?;
        Ok(Self {
            hash,
            last_valid_block_height,
            slot,
            asked,
            asked_wall,
            by_fallback: false,
        })
    }

    /// Asked for less than [`BLOCKHASH_REUSE_MAX_AGE_MS`] ago on both
    /// clocks: the monotonic one stops while the host is suspended. Not
    /// young while the wall clock reads earlier than `asked_wall`.
    fn young(&self) -> bool {
        let max = Duration::from_millis(BLOCKHASH_REUSE_MAX_AGE_MS);
        let Ok(wall) = SystemTime::now().duration_since(self.asked_wall) else {
            return false;
        };
        self.asked.elapsed() < max && wall < max
    }
}

/// The blockhash cache (spec §1.6 step 3): the cached read.
#[derive(Default)]
struct BlockhashCache {
    read: Option<BlockhashRead>,
}

impl BlockhashCache {
    /// `read` becomes the cached read, unless the cached read is young and
    /// at a higher slot.
    fn offer(&mut self, read: BlockhashRead) {
        if let Some(cached) = &self.read {
            if cached.slot > read.slot && cached.young() {
                return;
            }
        }
        self.read = Some(read);
    }
}

impl Transport {
    /// [`entry_report`] of an entry of one of the spot instruments.
    fn entry_report(
        &self,
        account_id: AccountId,
        key: OrderKey,
        entry: &Entry,
        client_order_id: Option<ClientOrderId>,
        stated: Stated,
        ts: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        let (id, ctx) = self
            .ids
            .get(&key.0)
            .zip(self.ctxs.get(&key.0))
            .with_context(|| format!("instrument {} is not in the venue directory", key.0))?;
        entry_report(
            account_id,
            (*id, ctx),
            key,
            entry,
            client_order_id,
            stated,
            ts,
        )
    }

    /// [`cached_report`] of a cached order under a venue order id of one of
    /// the spot instruments. `Err` too when the order is of another spot
    /// instrument than the one its venue order id names.
    fn cached_report(
        &self,
        account_id: AccountId,
        key: OrderKey,
        cached: &CachedOrder,
        left: i64,
        ts: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        let quantity_known = cached.quantity.is_some();
        let (id, ctx) = self
            .ids
            .get(&key.0)
            .zip(self.ctxs.get(&key.0))
            .with_context(|| format!("instrument {} is not in the venue directory", key.0))?;
        // A known quantity is in the units of the cached order's own
        // instrument: a report of another instrument cannot state it. An
        // order whose quantity is not known (a perp, an instrument outside
        // the directory) is refused for that, by `cached_report`.
        anyhow::ensure!(
            !quantity_known || *id == cached.order.instrument_id,
            "the cached order is of {}, not of {id}",
            cached.order.instrument_id
        );
        cached_report(account_id, ctx, key, cached, left, ts)
    }
}

/// An order of the node, by the identifiers its events carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Ident {
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
}

impl Ident {
    fn of(order: &OrderAny) -> Self {
        Self {
            strategy_id: order.strategy_id(),
            instrument_id: order.instrument_id(),
            client_order_id: order.client_order_id(),
        }
    }
}

/// A cancel's target: an entry, and the order its `OrderCancelRejected`
/// names: the command's for a `cancel_order`, the entry's order (spec §1.9
/// Table) for a `cancel_all_orders`, which may know none.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Target {
    key: OrderKey,
    /// The entry's side: `SpotOrderCancel` names it.
    side: u8,
    order: Option<Ident>,
}

/// One cancel transaction (spec §1.9 Cancel) and the command it answers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Cancel {
    /// `SpotOrderCancel` of one entry.
    Order { command_id: UUID4, target: Target },
    /// `SpotMassCancel { instr_id }`, sent for `targets`: every entry of the
    /// instrument when the command came.
    Instrument {
        command_id: UUID4,
        instr_id: u32,
        targets: Vec<Target>,
    },
}

impl Cancel {
    fn command_id(&self) -> UUID4 {
        match self {
            Self::Order { command_id, .. } | Self::Instrument { command_id, .. } => *command_id,
        }
    }

    fn targets(&self) -> &[Target] {
        match self {
            Self::Order { target, .. } => std::slice::from_ref(target),
            Self::Instrument { targets, .. } => targets,
        }
    }
}

impl fmt::Display for Cancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Order { target, .. } => write!(f, "cancel of {}", venue_order_id(target.key)),
            Self::Instrument { instr_id, .. } => write!(f, "mass cancel of instrument {instr_id}"),
        }
    }
}

/// One member of a replace (spec §1.9 Replace): the `ModifyOrder` it
/// answers, that command's order, and the entry its quote replaces.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Member {
    /// The `ModifyOrder`'s id: its events' causation.
    command_id: UUID4,
    order: Ident,
    /// The entry its quote replaces, which its take-off line names.
    old: OrderKey,
}

/// One replace transaction (spec §1.9 Replace) and the command it answers:
/// a `BatchModifyOrders`, or a single `ModifyOrder`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Replace {
    command_id: UUID4,
    instr_id: u32,
    /// In quote order.
    members: Vec<Member>,
}

impl fmt::Display for Replace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let olds: Vec<String> = self
            .members
            .iter()
            .map(|m| venue_order_id(m.old).to_string())
            .collect();
        write!(f, "replace of {}", olds.join(","))
    }
}

/// The `submit_order_list` parameter that makes a list one mass replace
/// when it holds JSON `true` (spec §1.9 Mass replace).
const MASS_REPLACE_PARAM: &str = "deriverse_mass_replace";

/// `params` make a list one mass replace (spec §1.9 Mass replace).
fn is_mass_replace(params: Option<&Params>) -> bool {
    params.is_some_and(|p| p.get_bool(MASS_REPLACE_PARAM) == Some(true))
}

/// The `submit_order_list` parameter that names, by `ClientOrderId`, the
/// orders a mass replace takes off, every other order staying (spec §1.9
/// Mass replace).
const TAKE_OFF_PARAM: &str = "deriverse_take_off";

/// The orders `params` name under [`TAKE_OFF_PARAM`]: `Ok(None)` without
/// it; `Err` when it holds anything but an array of distinct ids.
fn take_off_ids(params: Option<&Params>) -> Result<Option<Vec<ClientOrderId>>, ()> {
    let Some(value) = params.and_then(|p| p.get(TAKE_OFF_PARAM)) else {
        return Ok(None);
    };
    let ids: Option<Vec<ClientOrderId>> = value.as_array().and_then(|ids| {
        ids.iter()
            .map(|id| ClientOrderId::new_checked(id.as_str()?).ok())
            .collect()
    });
    let ids = ids.ok_or(())?;
    let distinct: HashSet<&ClientOrderId> = ids.iter().collect();
    if distinct.len() < ids.len() {
        return Err(());
    }
    Ok(Some(ids))
}

/// One order of a mass replace and its quote.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Listed {
    order: Ident,
    quote: PackedQuote,
}

/// One mass replace transaction (spec §1.9 Mass replace) and the
/// `SubmitOrderList` it answers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct MassReplace {
    command_id: UUID4,
    instr_id: u32,
    /// In quote order.
    orders: Vec<Listed>,
    /// The venue order id each quote takes off, in quote order, 0 for none;
    /// `None`: every order of the client on the instrument goes.
    take_off: Option<Vec<i64>>,
}

impl fmt::Display for MassReplace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "mass replace of {} orders on instrument {}",
            self.orders.len(),
            self.instr_id
        )
    }
}

/// One operation of the ledger, its key (spec Invariant 11): the submit of
/// an order, one cancel or mass cancel, one replace, or one mass replace.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Operation {
    Submit(ClientOrderId),
    Cancel(Cancel),
    Replace(Replace),
    MassReplace(MassReplace),
}

impl fmt::Display for Operation {
    /// A submit shows as its client order id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Submit(client_order_id) => write!(f, "{client_order_id}"),
            Self::Cancel(cancel) => write!(f, "{cancel}"),
            Self::Replace(replace) => write!(f, "{replace}"),
            Self::MassReplace(replace) => write!(f, "{replace}"),
        }
    }
}

/// The replaces of the ledger that a poll can still resolve: neither
/// terminal nor retained on the anomaly row (spec §1.9 Table, an open
/// replace of an order).
fn open_replaces(
    ledger: &TxLedger<Operation>,
    anomalies: &Mutex<HashSet<Operation>>,
) -> Vec<Replace> {
    let anomalies = anomalies.lock().expect("anomalies lock");
    ledger
        .entries()
        .into_iter()
        .filter(|(op, _)| !anomalies.contains(op))
        .filter_map(|(op, _)| match op {
            Operation::Replace(replace) => Some(replace),
            Operation::Submit(_) | Operation::Cancel(_) | Operation::MassReplace(_) => None,
        })
        .collect()
}

/// Instrument `instr_id` has an open mass replace (spec §1.9 Re-base): a
/// mass replace of the ledger on it that a poll can still resolve, neither
/// terminal nor retained on the anomaly row.
fn open_mass_replace(
    ledger: &TxLedger<Operation>,
    anomalies: &Mutex<HashSet<Operation>>,
    instr_id: u32,
) -> bool {
    let anomalies = anomalies.lock().expect("anomalies lock");
    ledger.entries().iter().any(|(op, _)| {
        matches!(op, Operation::MassReplace(r) if r.instr_id == instr_id) && !anomalies.contains(op)
    })
}

/// Instrument `instr_id` has an open placement (spec §1.9 Table): a
/// submit, a replace or a mass replace entry of the ledger on it that a poll
/// can still resolve, neither terminal, nor retained on the anomaly row, nor
/// left unpolled at `connect` (spec Invariant 17). `submits` gives each
/// submit's instrument.
fn open_placement(
    ledger: &TxLedger<Operation>,
    anomalies: &Mutex<HashSet<Operation>>,
    unpolled: &Mutex<HashSet<Operation>>,
    submits: &HashMap<ClientOrderId, (u32, OrderAny)>,
    instr_id: u32,
) -> bool {
    let entries = ledger.entries();
    let anomalies = anomalies.lock().expect("anomalies lock");
    let unpolled = unpolled.lock().expect("unpolled lock");
    entries.iter().any(|(op, _)| {
        let on = match op {
            Operation::Submit(id) => submits.get(id).is_some_and(|s| s.0 == instr_id),
            Operation::Replace(replace) => replace.instr_id == instr_id,
            Operation::MassReplace(replace) => replace.instr_id == instr_id,
            Operation::Cancel(_) => false,
        };
        on && !anomalies.contains(op) && !unpolled.contains(op)
    })
}

/// The order a submit's place report named (spec §1.9 Table, the first
/// source of an entry's order).
#[derive(Clone, Copy, Debug)]
struct Placed {
    order: Ident,
    /// `P.qty`: the order's quantity.
    quantity: i64,
    /// The submit is retained on the anomaly row: it made no entry, and a
    /// re-base may.
    anomaly: bool,
}

/// One order of the node's cache, as the client last read it.
#[derive(Clone, Copy, Debug)]
struct CachedOrder {
    order: Ident,
    side: OrderSide,
    /// The order's quantity in raw asset units; `None` when its instrument
    /// is no spot instrument of the directory.
    quantity: Option<i64>,
    open: bool,
}

/// The `OrderStatusReport` of a cached order that is no entry (spec §1.9),
/// for a line of a cancel of the ledger that names it and left `left` of
/// it: `CANCELED`, `LIMIT`, `GTC`, no price, the cached order's client order
/// id, side and quantity, `filled_qty = quantity − left`. The client held
/// nothing of the order to compare `left` with: the node books what it has
/// not. `Err`: the cached order's quantity is not known, or `left` is
/// outside `[0, quantity]`.
fn cached_report(
    account_id: AccountId,
    ctx: &InstrCtx,
    key: OrderKey,
    cached: &CachedOrder,
    left: i64,
    ts: UnixNanos,
) -> anyhow::Result<OrderStatusReport> {
    let whole = cached.quantity.context(
        "the cached order's quantity is not known: its instrument is no spot instrument of \
         the directory",
    )?;
    anyhow::ensure!(
        (0..=whole).contains(&left),
        "its line left {left}, outside the cached order's quantity of {whole}"
    );
    Ok(OrderStatusReport::new(
        account_id,
        cached.order.instrument_id,
        Some(cached.order.client_order_id),
        venue_order_id(key),
        Some(cached.side),
        OrderType::Limit,
        TimeInForce::Gtc,
        OrderStatus::Canceled,
        quantity(whole, ctx)?,
        quantity(whole - left, ctx)?,
        ts,
        ts,
        ts,
        None,
    ))
}

/// The table, and what the client holds beside it (spec §1.9).
#[derive(Default)]
struct Resting {
    table: OrderTable,
    /// The order of the submit whose `P` carried an order id: the first
    /// source of an entry's order (spec §1.9 Table). Kept while the order is
    /// an entry, or its submit is retained on the anomaly row.
    placed: BTreeMap<OrderKey, Placed>,
    /// The order the node registered under an entry's venue order id
    /// (`register_external_order`): the second source.
    registered: BTreeMap<OrderKey, Ident>,
    /// The cache's orders by venue order id at the client's last read of the
    /// cache: its open orders, and its order under each entry's venue order
    /// id. The third source; the tasks that apply transactions take it, as
    /// the cache is read on the node's thread only.
    cached: HashMap<OrderKey, CachedOrder>,
    /// `c`, once a spec §1.8 read has seen the ClientPrimary account.
    client: Option<u32>,
    /// Each submit sent and not applied or resolved yet: its instrument and
    /// its order. The ledger keys a submit by its client order id alone.
    submits: HashMap<ClientOrderId, (u32, OrderAny)>,
    /// The signature of each applied transaction, and its slot: a
    /// transaction is applied once (spec §1.9 Apply).
    applied: HashMap<String, u64>,
    /// The directory instruments with a `SpotOrders` row in the ClientPrimary
    /// account the client last read (spec §1.9 Read).
    rows: BTreeSet<u32>,
    /// The order-state read of an instrument that is not settled yet: the
    /// last one taken (spec §1.9 Settle).
    reads: BTreeMap<u32, OrderState>,
    /// The table's movements by applied reports, in the order applied:
    /// those a settle may still undo ([`as_of`]).
    journal: Vec<Move>,
    /// The transactions the hint keeps for a submit's outcome, oldest
    /// first: [`HINT_KEPT_MAX`] at most (spec §1.9 Hint).
    kept: VecDeque<Kept>,
    /// The marked instruments: the last read of each that Settle came to
    /// was dropped for an entry the re-base would take off (spec §1.9
    /// Settle).
    marked: BTreeSet<u32>,
    /// The commands admitted whose ledger entry is not inserted yet, in the
    /// order admitted (spec §1.9 Unsent). The deny rows of a replace and of a
    /// list are one step with the record under this lock; the ledger entry
    /// cannot exist before the transaction's signature does.
    unsent: Vec<Unsent>,
}

/// A replace the deny rows admit (spec §1.9 Replace): the replace, its
/// order type, its quotes (`Err`: a price that is no `i64` count of
/// `1/DF`), and the transport.
type Admitted = (Replace, u8, anyhow::Result<Vec<QuoteArgs>>, Arc<Transport>);

/// A command admitted whose ledger entry is not inserted yet (spec §1.9
/// Unsent). Whoever takes the record under the `resting` lock answers for the
/// command: its task at the insert, or before its rejects when the send fails
/// earlier, or the session's end.
struct Unsent {
    op: Operation,
    /// A submit's instrument and order.
    submit: Option<(u32, OrderAny)>,
}

/// A transaction the hint keeps (spec §1.9 Hint): as `getTransaction`
/// returned it.
#[derive(Clone)]
struct Kept {
    signature: String,
    slot: u64,
    logs: Vec<String>,
    venue_instructions: Option<u32>,
}

impl Resting {
    /// Take `op`'s unsent record; `None` when it is taken already.
    fn take_unsent(&mut self, op: &Operation) -> Option<Unsent> {
        let at = self.unsent.iter().position(|u| u.op == *op)?;
        Some(self.unsent.remove(at))
    }

    /// Instrument `instr_id` has an unsent submit, replace or mass replace.
    fn unsent_placement(&self, instr_id: u32) -> bool {
        self.unsent.iter().any(|u| match &u.op {
            Operation::Submit(_) => u.submit.as_ref().is_some_and(|s| s.0 == instr_id),
            Operation::Replace(replace) => replace.instr_id == instr_id,
            Operation::MassReplace(replace) => replace.instr_id == instr_id,
            Operation::Cancel(_) => false,
        })
    }

    /// An entry's order (spec §1.9 Table): the first of the order of the
    /// submit whose `P` carried its order id, the order the node registered
    /// under its venue order id, and the cache's order under that id at the
    /// last cache read.
    fn order_of(&self, key: &OrderKey) -> Option<Ident> {
        let placed = self.placed.get(key).map(|p| p.order);
        placed
            .or_else(|| self.registered.get(key).copied())
            .or_else(|| self.cached.get(key).map(|c| c.order))
    }

    /// The entry a command names (spec §1.9 Table, the entry lookup): the
    /// one `venue_order_id` names; else the one `cached`, the venue order
    /// id of the cached order of `client_order_id`, names; else the one
    /// whose order is `client_order_id`; else none.
    fn entry_named(
        &self,
        venue_order_id: Option<VenueOrderId>,
        cached: Option<VenueOrderId>,
        client_order_id: Option<ClientOrderId>,
    ) -> Option<OrderKey> {
        let entries = &self.table.entries;
        let rests = |id: Option<VenueOrderId>| {
            id.as_ref()
                .and_then(order_key)
                .filter(|key| entries.contains_key(key))
        };
        rests(venue_order_id).or_else(|| rests(cached)).or_else(|| {
            let id = client_order_id?;
            entries
                .keys()
                .copied()
                .find(|key| self.order_of(key).is_some_and(|o| o.client_order_id == id))
        })
    }

    /// The quantity of an order a read finds resting for `remaining` and
    /// that no applied report placed in the table: its submit's `P.qty` or
    /// its replace's `carried + P.qty`, else the cached order's of its venue
    /// order id at the last cache read, each when at least `remaining`; else
    /// `remaining`.
    fn quantity_of(&self, key: &OrderKey, remaining: i64) -> i64 {
        quantity_of(&self.placed, &self.cached, key, remaining)
    }

    /// An order-state read is due of `instr_id` (spec §1.9 Read): it has an
    /// entry, or a `SpotOrders` row in the ClientPrimary account last read.
    fn due(&self, instr_id: u32) -> bool {
        self.rows.contains(&instr_id) || self.table.entries.keys().any(|k| k.0 == instr_id)
    }

    /// The applied signatures no feeder can hand over again are dropped: a
    /// scan reads past its instrument's `base.slot` only, and a line at or
    /// before that slot is below `base.head`. None is dropped while an
    /// instrument with an entry has no `base`.
    fn prune_applied(&mut self) {
        let table = &self.table;
        let instruments = table
            .entries
            .keys()
            .map(|k| k.0)
            .chain(table.base.keys().copied());
        let floor = instruments
            .map(|i| table.base.get(&i).map_or(0, |(slot, _)| *slot))
            .min()
            .unwrap_or(0);
        self.applied.retain(|_, slot| *slot > floor);
    }

    /// Keep a hinted transaction a line of ours in which names no entry, on
    /// an instrument with an open placement (spec §1.9 Hint); one kept already
    /// stays where it is. One more than [`HINT_KEPT_MAX`] takes the place
    /// of the oldest, which is left for the scan.
    fn keep(&mut self, tx: Kept) {
        if self.kept.iter().any(|k| k.signature == tx.signature) {
            return;
        }
        log::info!(
            "deriverse: hinted tx {} at slot {} holds a line of ours that names no entry, on \
             an instrument with an open placement: kept for the placement's outcome",
            tx.signature,
            tx.slot
        );
        self.kept.push_back(tx);
        if self.kept.len() > HINT_KEPT_MAX {
            if let Some(oldest) = self.kept.pop_front() {
                log::info!(
                    "deriverse: hinted tx {} at slot {}: {HINT_KEPT_MAX} transactions kept after \
                     it: left unapplied, for the scan",
                    oldest.signature,
                    oldest.slot
                );
            }
        }
    }

    /// Leave a hinted transaction a line of ours in which names no entry for
    /// the scan, kept or not: that line's instrument has no open placement, or
    /// the line none (spec §1.9 Hint).
    fn leave(&mut self, signature: &str, slot: u64) {
        self.kept.retain(|k| k.signature != signature);
        log::info!(
            "deriverse: hinted tx {signature} at slot {slot} holds a line of ours that names no \
             entry: left unapplied, for the scan"
        );
    }

    /// The read at a `connect` that found the table empty is the table
    /// (spec §1.9 Read): each order of `R` an entry, `base = (s, head)`,
    /// the instrument unmarked. `open_placement`: the instrument has one,
    /// which may have placed any of these orders: they are left out, to
    /// that submit's own apply and to the re-base of a later settle.
    fn take_as_table(&mut self, instr_id: u32, read: &OrderState, open_placement: bool) {
        self.journal.retain(|m| m.key.0 != instr_id);
        self.table.base.insert(instr_id, (read.slot, read.head));
        self.table.base_from_apply.remove(&instr_id);
        self.table.count_at(instr_id, read);
        self.marked.remove(&instr_id);
        if open_placement {
            if !read.orders.is_empty() {
                warn_left_out(instr_id, read.orders.len());
            }
            return;
        }
        for o in &read.orders {
            let key = (instr_id, o.order_id);
            let entry = Entry {
                side: o.side,
                price: o.price,
                quantity: self.quantity_of(&key, o.remaining),
                remaining: o.remaining,
            };
            self.table.entries.insert(key, entry);
        }
    }
}

/// [`Resting::quantity_of`], over the two sources it reads.
fn quantity_of(
    placed: &BTreeMap<OrderKey, Placed>,
    cached: &HashMap<OrderKey, CachedOrder>,
    key: &OrderKey,
    remaining: i64,
) -> i64 {
    let placed = placed.get(key).map(|p| p.quantity);
    let cached = cached.get(key).and_then(|c| c.quantity);
    placed
        .into_iter()
        .chain(cached)
        .find(|q| *q >= remaining)
        .unwrap_or(remaining)
}

/// How an entry's `OrderStatusReport` states it (spec §1.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stated {
    /// As the table holds it, or as a fill's line leaves it: `ACCEPTED`
    /// with nothing filled, `FILLED` with nothing remaining, else
    /// `PARTIALLY_FILLED`.
    Open,
    /// In place of a cancel's event: `CANCELED`.
    Canceled,
}

/// The `OrderStatusReport` of an entry (spec §1.9): `LIMIT`, `GTC`, its
/// side, price and quantity, `filled_qty = quantity − remaining`, under the
/// entry's venue order id and its order's client order id, if it has one.
fn entry_report(
    account_id: AccountId,
    (instrument_id, ctx): (InstrumentId, &InstrCtx),
    key: OrderKey,
    entry: &Entry,
    client_order_id: Option<ClientOrderId>,
    stated: Stated,
    ts: UnixNanos,
) -> anyhow::Result<OrderStatusReport> {
    let filled = entry
        .quantity
        .checked_sub(entry.remaining)
        .with_context(|| {
            format!(
                "quantity {} − remaining {}",
                entry.quantity, entry.remaining
            )
        })?;
    let status = match stated {
        Stated::Canceled => OrderStatus::Canceled,
        Stated::Open if entry.remaining == 0 => OrderStatus::Filled,
        Stated::Open if filled == 0 => OrderStatus::Accepted,
        Stated::Open => OrderStatus::PartiallyFilled,
    };
    let side = match entry.side {
        0 => OrderSide::Buy,
        _ => OrderSide::Sell,
    };
    Ok(OrderStatusReport::new(
        account_id,
        instrument_id,
        client_order_id,
        venue_order_id(key),
        Some(side),
        OrderType::Limit,
        TimeInForce::Gtc,
        status,
        quantity(entry.quantity, ctx)?,
        quantity(filled, ctx)?,
        ts,
        ts,
        ts,
        None,
    )
    .with_price(price_from_raw(entry.price, PRICE_PRECISION)?))
}

/// One account-state read and its emission, owned by the task that runs it.
#[derive(Clone)]
struct AccountReader {
    transport: Arc<Transport>,
    gate: Arc<Mutex<EmitGate>>,
    resting: Arc<Mutex<Resting>>,
    emitter: ExecutionEventEmitter,
    clock: &'static AtomicTime,
}

impl AccountReader {
    /// A spec §1.8 read, emitted (`reported = true`) iff its slot is ≥ the
    /// last emitted read's and ≥ the highest slot noted by
    /// `Runner::note_slot`. Every read that finds the ClientPrimary account
    /// records its `id` as `c`.
    async fn read_and_emit(&self) -> anyhow::Result<()> {
        let t = &self.transport;
        let Some(state) = read_spot_state(&*t.rpc, &t.ctx, self.clock).await? else {
            return Ok(());
        };
        {
            let mut resting = self.resting.lock().expect("resting lock");
            resting.client = Some(state.client_id);
            resting.rows = spot_orders_records(&state.records)
                .into_iter()
                .map(|(instr_id, _)| instr_id)
                .filter(|instr_id| t.ids.contains_key(instr_id))
                .collect();
        }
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

/// One operation's send path (spec §1.4, §1.6, §1.9), and what applies a
/// landed transaction; owned by the task that runs it.
#[derive(Clone)]
struct Runner {
    transport: Arc<Transport>,
    ledger: Arc<TxLedger<Operation>>,
    anomalies: Arc<Mutex<HashSet<Operation>>>,
    unpolled: Arc<Mutex<HashSet<Operation>>>,
    fills: Arc<Mutex<VecDeque<FillReport>>>,
    /// The spec §1.8 read after an applied transaction's events; its
    /// `resting` is the table [`apply`] moves.
    reader: AccountReader,
    emitter: ExecutionEventEmitter,
    clock: &'static AtomicTime,
    compute_unit_limit: u32,
    priority_fee_microlamports: u64,
    memo_tag: bool,
    market_slippage_bps: u32,
}

/// The reject reason of a command the session's end finds unsent (spec §1.9
/// Unsent).
fn session_ended() -> String {
    format!("{DERIVERSE_SUBMIT_ERROR}: the session ended before the send")
}

/// The spec §1.9 pre-send reason of a read, blockhash or build error.
fn submit_error(e: &anyhow::Error) -> String {
    format!("{DERIVERSE_SUBMIT_ERROR}: {e:#}")
}

/// The spec §1.9 reason of a transaction that landed with error `e`.
fn program_error(e: &str) -> String {
    format!("{DERIVERSE_PROGRAM_ERROR}: {e}")
}

/// What hands a transaction to Apply (spec §1.9 Fill path).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Feeder {
    /// The spec §1.6 step-7 poll of a ledger entry.
    Poll,
    /// The client's log subscription.
    Hint,
    /// The scan of a settle.
    Scan,
}

/// The order a tag-11 or tag-14 line names, when the line is client `c`'s:
/// what a hint is for (spec §1.9 Hint).
fn ours(event: &DeriverseLogEvent, c: Option<u32>) -> Option<i64> {
    match event {
        DeriverseLogEvent::SpotFillOrder(f) if c == Some(f.client_id.0) => Some(f.order_id),
        DeriverseLogEvent::SpotOrderRevoke(r) if c == Some(r.client_id.0) => Some(r.order_id),
        _ => None,
    }
}

/// The NT side of a venue side (spec §1.4).
fn order_side(side: u8) -> OrderSide {
    match side {
        0 => OrderSide::Buy,
        _ => OrderSide::Sell,
    }
}

impl Runner {
    /// An admitted order's send path: price, sign, record, send, confirm,
    /// then the outcome's events.
    async fn run_submit(self, order: OrderAny, meta: InstrMeta, wire_qty_raw: i64) {
        let op = Operation::Submit(order.client_order_id());
        let sent = match self.order_ix(&order, &meta, wire_qty_raw).await {
            Ok(ix) => self.send(&op, ix, meta.instr_id).await,
            Err(reason) => Err(reason),
        };
        let ts = self.clock.get_time_ns();
        match sent {
            Ok((signature, outcome)) => self.resolve_submit(&order, &signature, outcome, ts).await,
            Err(reason) => self.reject_unsent(&op, &reason, ts),
        }
    }

    /// The pre-send failure row of `op` (spec §1.9): its rejects, for
    /// `reason`. Its record taken already: none, the session's end gave them.
    fn reject_unsent(&self, op: &Operation, reason: &str, ts: UnixNanos) {
        let mut resting = self.reader.resting.lock().expect("resting lock");
        let unsent = resting.take_unsent(op);
        drop(resting);
        if let Some(unsent) = unsent {
            self.reject_taken(&unsent, reason, ts);
        }
    }

    /// The rejects of a command whose unsent record the caller took.
    fn reject_taken(&self, unsent: &Unsent, reason: &str, ts: UnixNanos) {
        match &unsent.op {
            Operation::Submit(_) => {
                if let Some((_, order)) = &unsent.submit {
                    self.emitter.emit_order_rejected(order, reason, ts, false);
                }
            }
            Operation::Cancel(cancel) => self.reject_cancel(cancel, cancel.targets(), reason, ts),
            Operation::Replace(replace) => self.reject_replace(replace, reason, ts),
            Operation::MassReplace(replace) => self.reject_listed(replace, reason, ts),
        }
    }

    /// A cancel's or a mass cancel's send path (spec §1.9 Cancel): sign,
    /// record, send, confirm, then the outcome's events.
    async fn run_cancel(self, cancel: Cancel) {
        let op = Operation::Cancel(cancel.clone());
        let sent = match self.cancel_ix(&cancel) {
            Ok((ix, instr_id)) => self.send(&op, ix, instr_id).await,
            Err(e) => Err(submit_error(&e)),
        };
        let ts = self.clock.get_time_ns();
        match sent {
            Ok((signature, outcome)) => self.resolve_cancel(&cancel, &signature, outcome, ts).await,
            Err(reason) => self.reject_unsent(&op, &reason, ts),
        }
    }

    /// The spec §1.6 step-7 poll of a sent order, then its outcome's events:
    /// the reconnect re-poll (spec Invariant 17).
    async fn poll_submit(&self, order: &OrderAny, signature: &str, lvbh: u64) {
        let outcome = self.transport.sender.poll_to_outcome(signature, lvbh).await;
        let ts = self.clock.get_time_ns();
        self.resolve_submit(order, signature, outcome.into(), ts)
            .await;
    }

    /// [`Self::poll_submit`] of a sent cancel or mass cancel.
    async fn poll_cancel(&self, cancel: &Cancel, signature: &str, lvbh: u64) {
        let outcome = self.transport.sender.poll_to_outcome(signature, lvbh).await;
        let ts = self.clock.get_time_ns();
        self.resolve_cancel(cancel, signature, outcome.into(), ts)
            .await;
    }

    /// A replace's send path (spec §1.9 Replace): build its
    /// `SpotQuotesReplace` of `quotes` (one per member, in member order;
    /// `Err`: a price that is no `i64` count of `1/DF`), sign, record, send,
    /// confirm, then the outcome's events.
    async fn run_replace(
        self,
        replace: Replace,
        order_type: u8,
        quotes: anyhow::Result<Vec<QuoteArgs>>,
    ) {
        let op = Operation::Replace(replace.clone());
        let ix = quotes.and_then(|quotes| {
            self.builder()
                .spot_quotes_replace_ix(replace.instr_id, order_type, &quotes)
        });
        let sent = match ix {
            Ok(ix) => self.send(&op, ix, replace.instr_id).await,
            Err(e) => Err(submit_error(&e)),
        };
        let ts = self.clock.get_time_ns();
        match sent {
            Ok((signature, outcome)) => {
                self.resolve_replace(&replace, &signature, outcome, ts)
                    .await;
            }
            Err(reason) => self.reject_unsent(&op, &reason, ts),
        }
    }

    /// [`Self::poll_submit`] of a sent replace.
    async fn poll_replace(&self, replace: &Replace, signature: &str, lvbh: u64) {
        let outcome = self.transport.sender.poll_to_outcome(signature, lvbh).await;
        let ts = self.clock.get_time_ns();
        self.resolve_replace(replace, signature, outcome.into(), ts)
            .await;
    }

    /// The spec §1.9 Replace row of a sent replace's outcome: its
    /// `OrderModifyRejected` goes to each member; landed with no error, it
    /// is handed over to Apply after its take-off wait. Then, whatever the
    /// row, the hint hands over each kept transaction again.
    async fn resolve_replace(
        &self,
        replace: &Replace,
        signature: &str,
        outcome: SubmitOutcome,
        ts: UnixNanos,
    ) {
        let op = Operation::Replace(replace.clone());
        let confirmed = self.note_confirmed(&outcome);
        match outcome {
            SubmitOutcome::Rejected { err: Some(e), .. }
            | SubmitOutcome::Confirmed { err: Some(e), .. }
                if is_not_resting(&e) =>
            {
                self.ledger.mark_terminal(&op);
                self.reject_replace(replace, DERIVERSE_NOT_RESTING, ts);
            }
            SubmitOutcome::Rejected { reason, .. } => {
                self.ledger.mark_terminal(&op);
                self.reject_replace(replace, &reason, ts);
            }
            SubmitOutcome::Expired => {
                self.prune_expired(&op);
                self.reject_replace(replace, DERIVERSE_EXPIRED, ts);
            }
            SubmitOutcome::Confirmed { err: Some(e), .. } => {
                self.ledger.mark_terminal(&op);
                self.reject_replace(replace, &program_error(&e), ts);
            }
            SubmitOutcome::Confirmed {
                slot,
                logs,
                err: None,
                venue_instructions,
            } => {
                let tx = (signature, slot, &logs[..], venue_instructions);
                self.hand_over(tx, Feeder::Poll, ts).await;
            }
        }
        let handed_over = self.hand_over_kept(ts);
        if confirmed || handed_over {
            self.reader.read_and_emit_logged().await;
        }
    }

    /// One `OrderModifyRejected(reason)` per member of a replace, under its
    /// own command, naming its old order.
    fn reject_replace(&self, replace: &Replace, reason: &str, ts: UnixNanos) {
        for m in &replace.members {
            self.emitter.emit_order_modify_rejected_event(
                m.order.strategy_id,
                m.order.instrument_id,
                m.order.client_order_id,
                Some(venue_order_id(m.old)),
                reason,
                ts,
                Some(m.command_id),
            );
        }
    }

    /// A mass replace's send path (spec §1.9 Mass replace): build its
    /// `SpotQuotesReplaceV2` of its orders' quotes, in quote order, sign,
    /// record, send, confirm, then the outcome's events.
    async fn run_mass_replace(self, replace: MassReplace) {
        let op = Operation::MassReplace(replace.clone());
        let quotes: Vec<PackedQuote> = replace.orders.iter().map(|o| o.quote).collect();
        let ix = match &replace.take_off {
            None => self
                .builder()
                .spot_mass_replace_ix(replace.instr_id, &quotes),
            Some(old_ids) => {
                self.builder()
                    .spot_partial_replace_ix(replace.instr_id, &quotes, old_ids)
            }
        };
        let sent = match ix {
            Ok(ix) => self.send(&op, ix, replace.instr_id).await,
            Err(e) => Err(submit_error(&e)),
        };
        let ts = self.clock.get_time_ns();
        match sent {
            Ok((signature, outcome)) => {
                self.resolve_mass_replace(&replace, &signature, outcome, ts)
                    .await;
            }
            Err(reason) => self.reject_unsent(&op, &reason, ts),
        }
    }

    /// [`Self::poll_submit`] of a sent mass replace.
    async fn poll_mass_replace(&self, replace: &MassReplace, signature: &str, lvbh: u64) {
        let outcome = self.transport.sender.poll_to_outcome(signature, lvbh).await;
        let ts = self.clock.get_time_ns();
        self.resolve_mass_replace(replace, signature, outcome.into(), ts)
            .await;
    }

    /// The spec §1.9 Submit row of a sent mass replace's outcome (spec §1.9
    /// Mass replace), its events per order, in quote order; landed with no
    /// error, it is handed over to Apply after its take-off wait. A terminal
    /// row marks its entry, a pruned row prunes it, before it emits. Then,
    /// whatever the row, the hint hands over each kept transaction again.
    async fn resolve_mass_replace(
        &self,
        replace: &MassReplace,
        signature: &str,
        outcome: SubmitOutcome,
        ts: UnixNanos,
    ) {
        let op = Operation::MassReplace(replace.clone());
        let confirmed = self.note_confirmed(&outcome);
        match outcome {
            SubmitOutcome::Rejected { err: Some(e), .. }
            | SubmitOutcome::Confirmed { err: Some(e), .. }
                if is_venue_error(&e, NO_TRADE_IOC) =>
            {
                self.ledger.mark_terminal(&op);
                self.cancel_listed(replace, ts);
            }
            SubmitOutcome::Rejected { reason, .. } => {
                self.ledger.mark_terminal(&op);
                self.reject_listed(replace, &reason, ts);
            }
            SubmitOutcome::Expired => {
                self.prune_expired(&op);
                self.cancel_listed(replace, ts);
            }
            SubmitOutcome::Confirmed { err: Some(e), .. } => {
                self.ledger.mark_terminal(&op);
                self.reject_listed(replace, &program_error(&e), ts);
            }
            SubmitOutcome::Confirmed {
                slot,
                logs,
                err: None,
                venue_instructions,
            } => {
                let tx = (signature, slot, &logs[..], venue_instructions);
                self.hand_over(tx, Feeder::Poll, ts).await;
            }
        }
        let handed_over = self.hand_over_kept(ts);
        if confirmed || handed_over {
            self.reader.read_and_emit_logged().await;
        }
    }

    /// One `OrderRejected(reason)` per order of a mass replace, in quote
    /// order.
    fn reject_listed(&self, replace: &MassReplace, reason: &str, ts: UnixNanos) {
        for o in &replace.orders {
            self.emitter.emit_order_rejected_event(
                o.order.strategy_id,
                o.order.instrument_id,
                o.order.client_order_id,
                reason,
                ts,
                false,
            );
        }
    }

    /// One `OrderCanceled`, with no venue order id, per order of a mass
    /// replace, in quote order.
    fn cancel_listed(&self, replace: &MassReplace, ts: UnixNanos) {
        for o in &replace.orders {
            self.emit_canceled(o.order, None, ts);
        }
    }

    fn builder(&self) -> TxBuilder<'_> {
        TxBuilder {
            ctx: &self.transport.ctx,
            compute_unit_limit: self.compute_unit_limit,
            compute_unit_price_microlamports: self.priority_fee_microlamports,
            memo_tag: self.memo_tag,
        }
    }

    /// The order's `NewSpotOrder` (spec §1.4): amount `wire_qty_raw`,
    /// `edge_price = 0`; the price is the order's for LIMIT and `P_mkt` for
    /// MARKET; `LIMIT` + `GTC` goes with `ioc = 0`, as the venue's
    /// `MakerOnly` (`order_type = 3`) when post-only, and every other order
    /// with `ioc = 1`. `Err` is the spec §1.9 pre-send reason.
    async fn order_ix(
        &self,
        order: &OrderAny,
        meta: &InstrMeta,
        wire_qty_raw: i64,
    ) -> Result<Instruction, String> {
        let wire_price = match order.order_type() {
            OrderType::Market => self.market_price_raw(order.order_side(), meta).await?,
            // `admit` passes LIMIT and MARKET only, and a LIMIT order
            // carries its price.
            _ => price_raw(order.price().expect("a LIMIT order's price"))
                .map_err(|e| submit_error(&e))?,
        };
        let rests =
            order.order_type() == OrderType::Limit && order.time_in_force() == TimeInForce::Gtc;
        let args = NewSpotOrderArgs {
            instr_id: meta.instr_id,
            side: venue_side(order.order_side()),
            ioc: u8::from(!rests),
            // `admit` passes post-only on LIMIT + GTC alone.
            order_type: if order.is_post_only() { 3 } else { 0 },
            // Not read: the raw price and quantity below are sent.
            price: 0.0,
            qty: 0.0,
            edge_price: 0.0,
        };
        self.builder()
            .new_spot_order_ix_raw(&args, wire_price, wire_qty_raw)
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

    /// The instruction of a cancel or a mass cancel, and its instrument.
    fn cancel_ix(&self, cancel: &Cancel) -> anyhow::Result<(Instruction, u32)> {
        let builder = self.builder();
        match cancel {
            Cancel::Order { target, .. } => {
                let (instr_id, order_id) = target.key;
                let args = SpotOrderCancelArgs {
                    instr_id,
                    side: target.side,
                    order_id,
                };
                Ok((builder.spot_order_cancel_ix(&args)?, instr_id))
            }
            Cancel::Instrument { instr_id, .. } => {
                Ok((builder.spot_mass_cancel_ix(*instr_id)?, *instr_id))
            }
        }
    }

    /// Sign `ix`, an instruction on instrument `instr_id`, against a
    /// blockhash read (spec §1.6 step 3: one made for it, or the blockhash
    /// cache's), insert the transaction as `op`'s ledger entry,
    /// log `deriverse tx: … signature=… lvbh=… blockhash=… context_slot=…`
    /// (a submit as `client_order_id=…`; `context_slot` the blockhash read's),
    /// then send and confirm it (spec §1.6): its
    /// signature and its outcome. The insert takes `op`'s unsent record, in
    /// one step under the `resting` lock; `Err` leaves the record to the
    /// caller. `Err`: the record taken by the session's end; the spec
    /// §1.9 pre-send reason of a blockhash or build error (a reply that is no
    /// blockhash read, [`check_blockhash_read`], included), of a signature
    /// another entry holds, or of a `last_valid_block_height` below the
    /// ledger's block height; nothing was sent and `op` has no entry. A send
    /// whose outcome is unknown is polled (spec §1.9 transport-failure row).
    async fn send(
        &self,
        op: &Operation,
        ix: Instruction,
        instr_id: u32,
    ) -> Result<(String, SubmitOutcome), String> {
        let t = &self.transport;
        let signed = async {
            let lut = t
                .luts
                .get(&instr_id)
                .with_context(|| format!("instrument {instr_id} is not in the venue directory"))?;
            let lut = std::slice::from_ref(lut);
            match &t.blockhash {
                None => {
                    let read = self.blockhash_for(op).await?;
                    let tx = self
                        .builder()
                        .build_signed_tx(&[ix], &t.key, &read.hash, lut)?;
                    anyhow::Ok((tx, read))
                }
                Some(cache) => self.sign_cached(cache, op, &ix, lut).await,
            }
        };
        let (tx, read) = signed.await.map_err(|e| submit_error(&e))?;
        let (hash, lvbh, hash_slot) = (read.hash, read.last_valid_block_height, read.slot);
        let signature = tx.signature_base58();
        let record = TxRecord {
            signature: signature.clone(),
            venue_order_id: None,
            last_valid_block_height: lvbh,
        };
        {
            // The entry and the submit's order go in under one lock: a
            // transaction the ledger holds as a submit has its order.
            let mut resting = self.reader.resting.lock().expect("resting lock");
            if !resting.unsent.iter().any(|u| u.op == *op) {
                return Err(session_ended());
            }
            if let Err(refusal) = self.ledger.insert_before_send(op.clone(), record) {
                let e = anyhow::anyhow!("{refusal} ({signature})");
                return Err(submit_error(&e));
            }
            // From here the ledger answers for the command.
            let submit = resting.take_unsent(op).and_then(|u| u.submit);
            if let (Operation::Submit(client_order_id), Some(submit)) = (op, submit) {
                resting.submits.insert(*client_order_id, submit);
            }
        }
        let what = match op {
            Operation::Submit(client_order_id) => format!("client_order_id={client_order_id}"),
            Operation::Cancel(_) | Operation::Replace(_) | Operation::MassReplace(_) => {
                op.to_string()
            }
        };
        log::info!(
            "deriverse tx: {what} signature={signature} lvbh={lvbh} blockhash={hash} \
             context_slot={hash_slot}"
        );
        let outcome = match op {
            // The simulated state can be older than the order (spec §1.6).
            Operation::Cancel(_) => {
                t.sender
                    .submit_leaving_to_chain(&tx, lvbh, read.by_fallback, is_not_resting)
                    .await
            }
            Operation::Submit(_) | Operation::Replace(_) | Operation::MassReplace(_) => {
                t.sender.submit_and_confirm(&tx, lvbh).await
            }
        };
        Ok((signature, outcome))
    }

    /// `ix` of `op`, signed against the cached read while it is young and
    /// the ledger would take that transaction as `op`'s entry; else against
    /// a read made for it, offered to `cache` first (spec §1.6 step 3). The
    /// ledger's insert decides the rest (spec Invariant 11): two identical
    /// transactions racing between this query and that insert end with one
    /// refused, never with a second send. `Err`: the read or the build
    /// fails.
    async fn sign_cached(
        &self,
        cache: &Mutex<BlockhashCache>,
        op: &Operation,
        ix: &Instruction,
        lut: &[ResolvedLut],
    ) -> anyhow::Result<(VersionedTransaction, BlockhashRead)> {
        let t = &self.transport;
        let build = |read: &BlockhashRead| {
            self.builder()
                .build_signed_tx(std::slice::from_ref(ix), &t.key, &read.hash, lut)
        };
        let young = cache
            .lock()
            .expect("blockhash cache lock")
            .read
            .clone()
            .filter(BlockhashRead::young);
        if let Some(read) = young {
            let tx = build(&read)?;
            let record = TxRecord {
                signature: tx.signature_base58(),
                venue_order_id: None,
                last_valid_block_height: read.last_valid_block_height,
            };
            if self.ledger.refusal(op, &record).is_none() {
                return Ok((tx, read));
            }
        }
        let read = self.blockhash_for(op).await?;
        if !read.by_fallback {
            cache
                .lock()
                .expect("blockhash cache lock")
                .offer(read.clone());
        }
        Ok((build(&read)?, read))
    }

    /// A blockhash read made for `op`: `rpc_url`'s. For a cancel or a mass
    /// cancel with a fallback endpoint (spec §1.6 Fallback), that one is
    /// asked too, at once when the first read fails and after
    /// `Fallback::after` when it is silent, and the first good answer is
    /// taken. `Err`: no endpoint asked gave one.
    async fn blockhash_for(&self, op: &Operation) -> anyhow::Result<BlockhashRead> {
        let t = &self.transport;
        let main = BlockhashRead::of(&*t.rpc);
        let fallback = match (&t.sender.fallback, op) {
            (Some(fallback), Operation::Cancel(_)) => fallback,
            _ => return main.await,
        };
        let spare = async {
            let mut read = BlockhashRead::of(&*fallback.rpc)
                .await
                .context("fallback_rpc_url")?;
            read.by_fallback = true;
            anyhow::Ok(read)
        };
        tokio::pin!(main);
        match tokio::time::timeout(fallback.after, &mut main).await {
            Ok(Ok(read)) => Ok(read),
            Ok(Err(e)) => {
                log::warn!(
                    "deriverse {op}: blockhash read failed ({e:#}): asking fallback_rpc_url"
                );
                spare.await.with_context(|| format!("rpc_url: {e:#}"))
            }
            Err(_) => {
                log::warn!(
                    "deriverse {op}: no blockhash in {} ms: asking fallback_rpc_url too",
                    fallback.after.as_millis()
                );
                tokio::pin!(spare);
                tokio::select! {
                    read = &mut main => match read {
                        Ok(read) => Ok(read),
                        Err(e) => spare.await.with_context(|| format!("rpc_url: {e:#}")),
                    },
                    read = &mut spare => match read {
                        Ok(read) => Ok(read),
                        Err(e) => main.await.with_context(|| format!("{e:#}; rpc_url")),
                    },
                }
            }
        }
    }

    /// `true` for a `Confirmed` outcome, whose slot raises
    /// `max_confirmed_slot` when the outcome arrives, before its events (a
    /// read emits under the gate lock, so none below the slot follows
    /// them): the caller runs one spec §1.8 read after them. A cancel's
    /// events can follow up to a take-off wait later ([`Self::hand_over`]);
    /// a read at that slot or later that completes meanwhile is emitted
    /// before them, one below it is not.
    fn note_confirmed(&self, outcome: &SubmitOutcome) -> bool {
        let SubmitOutcome::Confirmed { slot, .. } = outcome else {
            return false;
        };
        self.note_slot(*slot);
        true
    }

    /// `slot` is that of an own `Confirmed` outcome, or of a transaction
    /// whose spec §1.9 events are emitted.
    fn note_slot(&self, slot: u64) {
        let mut gate = self.reader.gate.lock().expect("emit gate lock");
        gate.max_confirmed_slot = gate.max_confirmed_slot.max(slot);
    }

    /// The pruned rows: the expiry proof read a block height past the
    /// entry's `last_valid_block_height`. The ledger is shown that height
    /// before the entry goes, so its signature is refused throughout.
    fn prune_expired(&self, op: &Operation) {
        if let Some(r) = self.ledger.get(op) {
            self.ledger.prune_passed(r.last_valid_block_height + 1);
        }
        self.ledger.prune_terminal(op);
    }

    /// The spec §1.9 Submit row of a sent order's outcome; every event
    /// carries `ts`. A terminal row marks its entry, a pruned row prunes it,
    /// before it emits.
    async fn resolve_submit(
        &self,
        order: &OrderAny,
        signature: &str,
        outcome: SubmitOutcome,
        ts: UnixNanos,
    ) {
        let op = Operation::Submit(order.client_order_id());
        let confirmed = self.note_confirmed(&outcome);
        match outcome {
            SubmitOutcome::Rejected { err: Some(e), .. }
            | SubmitOutcome::Confirmed { err: Some(e), .. }
                if is_venue_error(&e, NO_TRADE_IOC) =>
            {
                self.ledger.mark_terminal(&op);
                self.emitter.emit_order_canceled(order, None, ts);
            }
            SubmitOutcome::Rejected { reason, .. } => {
                self.ledger.mark_terminal(&op);
                self.emitter.emit_order_rejected(order, &reason, ts, false);
            }
            SubmitOutcome::Expired => {
                self.prune_expired(&op);
                self.emitter.emit_order_canceled(order, None, ts);
            }
            SubmitOutcome::Confirmed { err: Some(e), .. } => {
                self.ledger.mark_terminal(&op);
                self.emitter
                    .emit_order_rejected(order, &program_error(&e), ts, false);
            }
            SubmitOutcome::Confirmed {
                slot,
                logs,
                err: None,
                venue_instructions,
            } => {
                let tx = (signature, slot, &logs[..], venue_instructions);
                // A submit's own poll applies at once (spec §1.9 Apply).
                let _ = self.apply_tx(tx, Feeder::Poll, false, ts);
            }
        }
        {
            let mut resting = self.reader.resting.lock().expect("resting lock");
            resting.submits.remove(&order.client_order_id());
        }
        let handed_over = self.hand_over_kept(ts);
        if confirmed || handed_over {
            self.reader.read_and_emit_logged().await;
        }
    }

    /// After a submit's outcome, the hint hands over each kept transaction
    /// again, oldest first (spec §1.9 Hint); its events carry `ts`. `true`:
    /// one was applied and gave an event.
    fn hand_over_kept(&self, ts: UnixNanos) -> bool {
        let kept: Vec<Kept> = {
            let resting = self.reader.resting.lock().expect("resting lock");
            resting.kept.iter().cloned().collect()
        };
        let mut gave = false;
        for k in &kept {
            let tx = (&k.signature[..], k.slot, &k.logs[..], k.venue_instructions);
            let applied = self.apply_tx(tx, Feeder::Hint, false, ts);
            gave |= matches!(applied, ControlFlow::Break(Some(a)) if !a.effects.is_empty());
        }
        gave
    }

    /// The spec §1.9 Cancel row of a sent cancel's or mass cancel's outcome:
    /// its `OrderCancelRejected` goes to each target.
    async fn resolve_cancel(
        &self,
        cancel: &Cancel,
        signature: &str,
        outcome: SubmitOutcome,
        ts: UnixNanos,
    ) {
        let op = Operation::Cancel(cancel.clone());
        let targets = cancel.targets();
        let confirmed = self.note_confirmed(&outcome);
        match outcome {
            SubmitOutcome::Confirmed { err: Some(e), .. } if is_not_resting(&e) => {
                self.ledger.mark_terminal(&op);
                self.reject_cancel(cancel, targets, DERIVERSE_NOT_RESTING, ts);
            }
            SubmitOutcome::Rejected { reason, .. } => {
                self.ledger.mark_terminal(&op);
                self.reject_cancel(cancel, targets, &reason, ts);
            }
            SubmitOutcome::Expired => {
                self.prune_expired(&op);
                self.reject_cancel(cancel, targets, DERIVERSE_EXPIRED, ts);
            }
            SubmitOutcome::Confirmed { err: Some(e), .. } => {
                self.ledger.mark_terminal(&op);
                self.reject_cancel(cancel, targets, &program_error(&e), ts);
            }
            SubmitOutcome::Confirmed {
                slot,
                logs,
                err: None,
                venue_instructions,
            } => {
                let tx = (signature, slot, &logs[..], venue_instructions);
                self.hand_over(tx, Feeder::Poll, ts).await;
            }
        }
        if confirmed {
            self.reader.read_and_emit_logged().await;
        }
    }

    /// Hand a landed transaction to Apply from the poll of a cancel or of a
    /// mass cancel, or from the hint (spec §1.9 Apply, the take-off wait).
    /// While applying it to the table as it is would take an entry off with
    /// less left than the table holds ([`Effect::EntryCanceledShort`]), it
    /// is not applied, and is handed over again `signature_poll_interval_ms`
    /// later, [`HINT_ATTEMPTS`] hand-overs in all; the last applies it as it
    /// is. The first hand-over's events carry `ts`, a later one's the time
    /// it is made. What the applying hand-over gave; `None` as
    /// [`Self::apply_tx`].
    async fn hand_over(
        &self,
        tx: (&str, u64, &[String], Option<u32>),
        feeder: Feeder,
        mut ts: UnixNanos,
    ) -> Option<Applied> {
        let (signature, slot, _, _) = tx;
        let pause_ms = self.transport.sender.poll_interval_ms.max(1);
        let mut n = 1;
        loop {
            match self.apply_tx(tx, feeder, n < HINT_ATTEMPTS, ts) {
                ControlFlow::Continue(dry) => {
                    let short: Vec<String> = dry
                        .effects
                        .iter()
                        .filter_map(Effect::short)
                        .map(|(key, left)| format!("{} with {left} left", venue_order_id(key)))
                        .collect();
                    log::info!(
                        "deriverse: tx {signature} at slot {slot} would take {} off, less than \
                         the table holds: not applied, handed over again in {pause_ms} ms \
                         (hand-over {n} of {HINT_ATTEMPTS}) [log:take-off-wait]",
                        short.join(", ")
                    );
                }
                ControlFlow::Break(applied) => {
                    if n > 1 {
                        let how = match &applied {
                            None => {
                                "not applied by it: applied before, or kept or left by the hint"
                            }
                            Some(a) if a.effects.is_empty() => {
                                "applied with no event: nothing in it was left to apply"
                            }
                            Some(a) if a.effects.iter().any(|e| e.short().is_some()) => {
                                "applied as it is: a take-off still leaves less than the table \
                                 holds"
                            }
                            Some(_) => "applied: no take-off leaves less than the table holds",
                        };
                        log::info!(
                            "deriverse: tx {signature} at slot {slot}, hand-over {n} of \
                             {HINT_ATTEMPTS}: {how} [log:take-off-wait]"
                        );
                    }
                    return applied;
                }
            }
            tokio::time::sleep(Duration::from_millis(pause_ms)).await;
            ts = self.clock.get_time_ns();
            n += 1;
        }
    }

    /// One `OrderCancelRejected(reason)` per target, under the cancel's
    /// command. A target with no order to name gets none, and one `error`
    /// (spec §1.9 Table).
    fn reject_cancel<'a>(
        &self,
        cancel: &Cancel,
        targets: impl IntoIterator<Item = &'a Target>,
        reason: &str,
        ts: UnixNanos,
    ) {
        for t in targets {
            let id = venue_order_id(t.key);
            let Some(order) = t.order else {
                log::error!(
                    "deriverse: {cancel}: {id} has no order to name: \
                     OrderCancelRejected({reason}) is not emitted"
                );
                continue;
            };
            self.emitter.emit_order_cancel_rejected_event(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                Some(id),
                reason,
                ts,
                Some(cancel.command_id()),
            );
        }
    }

    /// The free [`open_placement`] over this runner's ledger.
    fn open_placement(
        &self,
        submits: &HashMap<ClientOrderId, (u32, OrderAny)>,
        instr_id: u32,
    ) -> bool {
        open_placement(
            &self.ledger,
            &self.anomalies,
            &self.unpolled,
            submits,
            instr_id,
        )
    }

    /// Apply the landed transaction `(signature, slot, logs,
    /// venue_instructions)` (spec §1.9 Apply), once, as what the ledger holds
    /// it as, and emit its events at `ts`; applied, it is kept no more:
    /// `Break(Some(applied))`. `Break(None)`: it was applied before, and
    /// nothing is done; or the hint handed it over and a tag-11 or tag-14
    /// line of ours in it names no entry: it stays unapplied, kept while the
    /// instrument of each such line has an open placement
    /// ([`Self::open_placement`]), else left for the scan (spec §1.9 Hint).
    /// `Continue(dry)`, with `wait` only: applying it to the table as it is
    /// would take an entry off with less left than the table holds
    /// ([`Effect::EntryCanceledShort`]); nothing is done, and `dry` is what
    /// [`apply`] gives on a copy of the table, under the same lock.
    ///
    /// A transaction of the ledger: before its events its entry is marked
    /// terminal, or, on an anomaly, logged at error, retained and recorded
    /// in `anomalies`. A cancel's target that no line cancels is rejected
    /// for want of its report, after the transaction's other events.
    ///
    /// An entry the submit's first row made, on an instrument with no
    /// `base`, gives it `base = (slot − 1, N.seq_no)`; on one whose `base`
    /// that row gave, no read having given it since, it lowers `base` to
    /// the least of each (spec §1.9 Apply).
    ///
    /// A submit's events name its order. An entry's name the entry's order
    /// (spec §1.9 Table); with none, the entry's `OrderStatusReport` is sent
    /// in the event's place. The cancel of an order that is no entry, in a
    /// cancel of the ledger, is that of the order the cache held open under
    /// that venue order id at the last cache read: its `OrderStatusReport`,
    /// `CANCELED`, with its quantity less what the line left as filled
    /// ([`Self::cancel_cached`]); with no such order, nothing is emitted and
    /// one error is logged.
    ///
    /// The exception is such a line while its instrument has an open placement
    /// ([`Self::open_placement`]): that submit may have placed the order. It
    /// stays in the table's `canceled` for the submit's own apply, and is
    /// logged at warn. Every apply drops from `canceled` the orders of an
    /// instrument with no open placement.
    fn apply_tx(
        &self,
        (signature, slot, logs, venue_instructions): (&str, u64, &[String], Option<u32>),
        feeder: Feeder,
        wait: bool,
        ts: UnixNanos,
    ) -> ControlFlow<Option<Applied>, Applied> {
        let t = &self.transport;
        let mut resting = self.reader.resting.lock().expect("resting lock");
        if resting.applied.contains_key(signature) {
            return ControlFlow::Break(None);
        }
        if feeder == Feeder::Hint {
            // A ledger entry's transaction is its own poll's, and the scan's.
            if self.ledger.holds_signature(signature) {
                return ControlFlow::Break(None);
            }
            let c = resting.client;
            let entries = &resting.table.entries;
            // The instrument of each line of ours that names no entry.
            let unnamed: Vec<Option<u32>> = decode_reports(logs, &t.program_id)
                .iter()
                .filter_map(|(event, instr)| ours(event, c).map(|order_id| (*instr, order_id)))
                .filter(|(instr, order_id)| {
                    !instr.is_some_and(|instr_id| entries.contains_key(&(instr_id, *order_id)))
                })
                .map(|(instr, _)| instr)
                .collect();
            if !unnamed.is_empty() {
                let open = |instr: &Option<u32>| {
                    instr.is_some_and(|instr_id| self.open_placement(&resting.submits, instr_id))
                };
                if unnamed.iter().all(open) {
                    resting.keep(Kept {
                        signature: signature.to_owned(),
                        slot,
                        logs: logs.to_vec(),
                        venue_instructions,
                    });
                } else {
                    resting.leave(signature, slot);
                }
                return ControlFlow::Break(None);
            }
        }
        let op = self
            .ledger
            .entries()
            .into_iter()
            .find(|(_, record)| record.signature == signature)
            .map(|(op, _)| op);
        if let Some(op) = &op {
            // Retained on its anomaly: applied, by this signature.
            if self.anomalies.lock().expect("anomalies lock").contains(op) {
                return ControlFlow::Break(None);
            }
        }
        let own = match &op {
            Some(Operation::Submit(id)) => {
                let Some((_, order)) = resting.submits.get(id) else {
                    log::error!(
                        "deriverse: tx {signature} is {id}'s submit and its order is not held: \
                         not applied"
                    );
                    return ControlFlow::Break(None);
                };
                Some(order.clone())
            }
            _ => None,
        };
        let role = match (&op, &own) {
            (_, Some(order)) => Role::Submit {
                wire_price: order.price().and_then(|p| price_raw(p).ok()),
            },
            (Some(Operation::Replace(replace)), None) => {
                Role::Replace(replace.members.iter().map(|m| m.old).collect())
            }
            (Some(Operation::MassReplace(replace)), None) => Role::MassReplace(
                replace
                    .orders
                    .iter()
                    .map(|o| (o.quote.side, o.quote.price_raw))
                    .collect(),
            ),
            (Some(Operation::Cancel(_) | Operation::Submit(_)), None) => Role::Cancel,
            (None, None) => Role::Other,
        };
        let at = match &op {
            Some(op) => format!("deriverse: {op} tx {signature} confirmed at slot {slot}"),
            None => format!("deriverse: tx {signature} at slot {slot}"),
        };
        let c = resting.client;
        let apply_to = |table: &mut OrderTable| {
            apply(
                table,
                c,
                role.clone(),
                logs,
                venue_instructions,
                &t.program_id,
                &t.ctxs,
            )
        };
        if wait {
            // The same apply, on a copy of the table, under the same lock.
            let dry = apply_to(&mut resting.table.clone());
            if dry.effects.iter().any(|e| e.short().is_some()) {
                return ControlFlow::Continue(dry);
            }
        }
        let applied = apply_to(&mut resting.table);
        resting.applied.insert(signature.to_owned(), slot);
        resting.kept.retain(|k| k.signature != signature);
        resting.journal.extend(applied.moves.iter().copied());
        let table = &mut resting.table;
        for m in &applied.moves {
            if m.moved != Moved::Made || !table.entries.contains_key(&m.key) {
                continue;
            }
            let (i, own) = (m.key.0, (slot.saturating_sub(1), m.seq_no));
            let base = match table.base.get(&i) {
                None => own,
                Some(&(s, h)) if table.base_from_apply.contains(&i) => (s.min(own.0), h.min(own.1)),
                Some(_) => continue,
            };
            table.base.insert(i, base);
            table.base_from_apply.insert(i);
        }
        match (&op, &applied.anomaly) {
            (Some(op), Some(reason)) => {
                log::error!("{at}: {reason}; no terminal event, ledger entry retained");
                self.anomalies
                    .lock()
                    .expect("anomalies lock")
                    .insert(op.clone());
            }
            (Some(op), None) => self.ledger.mark_terminal(op),
            (None, Some(reason)) => {
                log::error!("{at}: {reason}; the settling read decides");
            }
            (None, None) => {}
        }
        if let Some(Operation::Submit(id)) = &op {
            resting.submits.remove(id);
        }
        for e in &applied.errors {
            log::error!("{at}: {e}");
        }
        // The submit's order is the order of the venue order its `P` names.
        if let (Some(order), Some((key, quantity))) = (&own, applied.placed) {
            let placed = Placed {
                order: Ident::of(order),
                quantity,
                anomaly: applied.anomaly.is_some(),
            };
            resting.placed.insert(key, placed);
        }
        // A replace member's order is the order of the venue order its `P`
        // names; its events under that order are the member's.
        let members: HashMap<OrderKey, (&Member, u8)> = applied
            .effects
            .iter()
            .filter_map(|e| match (e, &op) {
                (Effect::Replaced { old, new, side, .. }, Some(Operation::Replace(r))) => {
                    let member = r.members.iter().find(|m| m.old == *old)?;
                    Some((*new, (member, *side)))
                }
                _ => None,
            })
            .collect();
        for e in &applied.effects {
            if let Effect::Replaced { new, quantity, .. } = e {
                if let Some((member, _)) = members.get(new) {
                    let placed = Placed {
                        order: member.order,
                        quantity: *quantity,
                        anomaly: applied.anomaly.is_some(),
                    };
                    resting.placed.insert(*new, placed);
                }
            }
        }
        // A mass replace order is the order of the venue order its `P`
        // names: its events under that order are the order's, by its side.
        let listed: HashMap<OrderKey, (Ident, u8)> = match &op {
            Some(Operation::MassReplace(r)) => applied
                .effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Listed { order, key, .. } => {
                        let o = r.orders.get(*order)?;
                        Some((*key, (o.order, o.quote.side)))
                    }
                    _ => None,
                })
                .collect(),
            _ => HashMap::new(),
        };
        for e in &applied.effects {
            if let Effect::Listed { key, qty, .. } = e {
                if let Some((order, _)) = listed.get(key) {
                    let placed = Placed {
                        order: *order,
                        quantity: *qty,
                        anomaly: applied.anomaly.is_some(),
                    };
                    resting.placed.insert(*key, placed);
                }
            }
        }
        // Held: no order to name, and a placement that may have placed it.
        let Resting {
            table,
            submits,
            cached,
            ..
        } = &mut *resting;
        table.canceled.retain(|key, _| {
            !cached.get(key).is_some_and(|c| c.open) && self.open_placement(submits, key.0)
        });
        if !applied.effects.is_empty() {
            self.note_slot(slot);
        }
        for effect in &applied.effects {
            let member = |key: &OrderKey| members.get(key).copied();
            match (effect, &own) {
                (Effect::Replaced { new, .. }, _) if members.contains_key(new) => {
                    self.emit_replaced(members[new].0, effect, ts);
                }
                (Effect::Filled(key, fill), _) if member(key).is_some() => {
                    let (m, side) = members[key];
                    self.emit_filled(
                        m.order,
                        *key,
                        order_side(side),
                        fill,
                        LiquiditySide::Taker,
                        ts,
                    );
                }
                (Effect::Canceled(Some(key)), _) if member(key).is_some() => {
                    self.emit_canceled(members[key].0.order, Some(*key), ts);
                }
                (Effect::CanceledShort(key, left), _) if member(key).is_some() => {
                    let order = Some(members[key].0.order);
                    self.send_entry_report(*key, left, order, Stated::Canceled, ts);
                }
                (Effect::Listed { key, .. }, _) if listed.contains_key(key) => {
                    self.emit_accepted(listed[key].0, *key, ts);
                }
                (Effect::Filled(key, fill), _) if listed.contains_key(key) => {
                    let (order, side) = listed[key];
                    let side = order_side(side);
                    self.emit_filled(order, *key, side, fill, LiquiditySide::Taker, ts);
                }
                (
                    Effect::Updated {
                        key,
                        quantity,
                        price,
                    },
                    _,
                ) if listed.contains_key(key) => {
                    self.emit_updated(listed[key].0, *key, *quantity, *price, ts);
                }
                (Effect::Canceled(Some(key)), _) if listed.contains_key(key) => {
                    self.emit_canceled(listed[key].0, Some(*key), ts);
                }
                (Effect::CanceledShort(key, left), _) if listed.contains_key(key) => {
                    let order = Some(listed[key].0);
                    self.send_entry_report(*key, left, order, Stated::Canceled, ts);
                }
                (Effect::Accepted(key), Some(order)) => {
                    self.emitter
                        .emit_order_accepted(order, venue_order_id(*key), ts);
                }
                (Effect::Filled(key, fill), Some(order)) => {
                    self.emit_fill(order, *key, fill, ts);
                }
                (
                    Effect::Updated {
                        key,
                        quantity,
                        price,
                    },
                    Some(order),
                ) => self.emitter.emit_order_updated(
                    order,
                    venue_order_id(*key),
                    *quantity,
                    Some(*price),
                    None,
                    None,
                    ts,
                ),
                (Effect::Canceled(key), Some(order)) => {
                    self.emitter
                        .emit_order_canceled(order, key.map(venue_order_id), ts);
                }
                (Effect::CanceledShort(key, left), Some(order)) => {
                    let order = Some(Ident::of(order));
                    self.send_entry_report(*key, left, order, Stated::Canceled, ts);
                }
                (Effect::EntryFilled(key, fill, left), _) => {
                    self.emit_entry(resting.order_of(key), *key, left, Some(fill), ts);
                }
                (Effect::EntryCanceled(key, entry), _) => {
                    self.emit_entry(resting.order_of(key), *key, entry, None, ts);
                }
                (Effect::EntryCanceledShort(key, left), _) => {
                    let order = resting.order_of(key);
                    self.send_entry_report(*key, left, order, Stated::Canceled, ts);
                }
                (Effect::TakenOffShort(key, left), _) => {
                    let order = resting.order_of(key);
                    self.send_entry_report(*key, left, order, Stated::Open, ts);
                }
                (effect @ Effect::Replaced { .. }, _) => {
                    log::error!("{at}: no member to name: {effect:?} is not emitted");
                }
                (effect @ Effect::Listed { .. }, _) => {
                    log::error!(
                        "{at}: no order of a mass replace to name: {effect:?} is not emitted"
                    );
                }
                (Effect::NoEntryCanceled(key, left), _) => {
                    let id = venue_order_id(*key);
                    match resting.cached.get(key).filter(|c| c.open) {
                        Some(cached) => self.cancel_cached(&at, *key, cached, *left, ts),
                        None if resting.table.canceled.contains_key(key) => log::warn!(
                            "{at}: {id} is no entry and no cached open order: held for a \
                             placement on its instrument that is not applied yet"
                        ),
                        None => log::error!(
                            "{at}: {id} is no entry and no cached open order: its \
                             OrderCanceled is not emitted"
                        ),
                    }
                }
                (effect, None) => {
                    log::error!("{at}: no order to name: {effect:?} is not emitted");
                }
            }
        }
        if let (Some(Operation::Cancel(cancel)), None) = (&op, &applied.anomaly) {
            // A target a replace of the ledger, open or applied, names as a
            // member's old order: its order's cancel is its new order's line.
            let replaced: Vec<OrderKey> = self
                .ledger
                .records()
                .into_iter()
                .filter_map(|(op, record, terminal)| match op {
                    Operation::Replace(r)
                        if !terminal || resting.applied.contains_key(&record.signature) =>
                    {
                        Some(r.members.into_iter().map(|m| m.old))
                    }
                    _ => None,
                })
                .flatten()
                .collect();
            let unreported = cancel.targets().iter().filter(|t| {
                !replaced.contains(&t.key) && !applied.effects.iter().any(|e| e.cancels(t.key))
            });
            let reason = format!("{DERIVERSE_PROGRAM_ERROR}: no cancel report");
            self.reject_cancel(cancel, unreported, &reason, ts);
        }
        // What is held beside the table follows it.
        let Resting {
            table,
            placed,
            registered,
            ..
        } = &mut *resting;
        placed.retain(|key, p| p.anomaly || table.entries.contains_key(key));
        registered.retain(|key, _| table.entries.contains_key(key));
        ControlFlow::Break(Some(applied))
    }

    /// The directory instruments an order-state read is due of (spec §1.9
    /// Read): each with an entry, or with a `SpotOrders` row in the
    /// ClientPrimary account the client last read; in `instr_id` order.
    fn instruments_to_read(&self) -> Vec<InstrMeta> {
        let t = &self.transport;
        let resting = self.reader.resting.lock().expect("resting lock");
        let dir = &t.ctx.dir.instruments;
        dir.values()
            .filter(|meta| t.ids.contains_key(&meta.instr_id))
            .filter(|meta| resting.due(meta.instr_id))
            .cloned()
            .collect()
    }

    /// Each instrument with no read due and no open placement loses its `base`,
    /// its unsettled read and its journal, and is unmarked (spec §1.9
    /// Table).
    fn drop_unread(&self) {
        let mut resting = self.reader.resting.lock().expect("resting lock");
        let left: Vec<u32> = resting
            .table
            .base
            .keys()
            .chain(resting.reads.keys())
            .copied()
            .filter(|i| !resting.due(*i) && !self.open_placement(&resting.submits, *i))
            .collect();
        for i in left {
            resting.table.base.remove(&i);
            resting.table.base_from_apply.remove(&i);
            resting.reads.remove(&i);
            resting.journal.retain(|m| m.key.0 != i);
            resting.marked.remove(&i);
        }
    }

    /// One order-state read of `meta` (spec §1.8). The `SpotOrders` rows it
    /// saw are the rows of the ClientPrimary account last read.
    async fn read_order_state(&self, meta: &InstrMeta) -> anyhow::Result<OrderState> {
        let t = &self.transport;
        let read = read_order_state(&*t.rpc, &t.ctx, meta).await?;
        if let Some(rows) = &read.rows {
            let mut resting = self.reader.resting.lock().expect("resting lock");
            resting.rows = rows
                .iter()
                .copied()
                .filter(|i| t.ids.contains_key(i))
                .collect();
        }
        Ok(read)
    }

    /// `connect`'s order-state reads (spec §1.9 Read): one per instrument
    /// due. `Err`: one failed.
    async fn read_at_connect(&self) -> anyhow::Result<Vec<(u32, OrderState)>> {
        let mut reads = Vec::new();
        for meta in self.instruments_to_read() {
            let read = self
                .read_order_state(&meta)
                .await
                .with_context(|| format!("order-state read of instrument {}", meta.instr_id))?;
            reads.push((meta.instr_id, read));
        }
        Ok(reads)
    }

    /// What `connect` does with its reads (spec §1.9 Read, Invariant 20):
    /// with an empty table they are the table, the orders of an instrument
    /// with an open placement left out; with any entry, each is its
    /// instrument's read to settle. A read left from the session before is
    /// dropped either way: the one that replaces it covers its window. A
    /// read that is not past the `base` the table kept is not taken as the
    /// table: `base` never moves back (spec §1.9 Settle).
    fn take_reads(&self, reads: Vec<(u32, OrderState)>) {
        let mut resting = self.reader.resting.lock().expect("resting lock");
        resting.reads.clear();
        let empty = resting.table.entries.is_empty();
        for (instr_id, read) in reads {
            if !empty {
                resting.reads.insert(instr_id, read);
            } else if resting.table.behind_base(instr_id, &read) {
                warn_behind_base(&resting.table, instr_id, &read);
            } else {
                let open = self.open_placement(&resting.submits, instr_id);
                resting.take_as_table(instr_id, &read, open);
            }
        }
    }

    /// One pass of the order-state interval (spec §1.9 Table, Read, Settle):
    /// the instruments out of the read set lose their `base`, then for each
    /// instrument due its last read is settled and a read is taken. A read
    /// that fails is logged at error and skipped.
    async fn order_state_pass(&self) {
        self.drop_unread();
        for meta in self.instruments_to_read() {
            let instr_id = meta.instr_id;
            let last = {
                let mut resting = self.reader.resting.lock().expect("resting lock");
                resting.reads.remove(&instr_id)
            };
            if let Some(read) = last {
                self.settle(&meta, &read).await;
            }
            match self.read_order_state(&meta).await {
                Ok(read) => {
                    let mut resting = self.reader.resting.lock().expect("resting lock");
                    resting.reads.insert(instr_id, read);
                }
                Err(e) => log::error!(
                    "deriverse: order-state read of instrument {instr_id} failed: {e:#}"
                ),
            }
        }
    }

    /// Settle `read` of instrument `meta` (spec §1.9 Settle). A read that is
    /// not past `base` is dropped, one `warn`. Else it is compared with the
    /// table as of its head; when they differ, the scan, then the comparison
    /// again, and [`Self::settle_or_rebase`].
    async fn settle(&self, meta: &InstrMeta, read: &OrderState) {
        {
            let resting = self.reader.resting.lock().expect("resting lock");
            if resting.table.behind_base(meta.instr_id, read) {
                warn_behind_base(&resting.table, meta.instr_id, read);
                return;
            }
        }
        if self.settle_if_agreed(meta.instr_id, read) {
            return;
        }
        self.scan(meta, read).await;
        self.settle_or_rebase(meta.instr_id, read);
    }

    /// `true`, with `base` the read, when `read` agrees with the table as
    /// of its head.
    fn settle_if_agreed(&self, instr_id: u32, read: &OrderState) -> bool {
        let mut resting = self.reader.resting.lock().expect("resting lock");
        let Resting { table, journal, .. } = &mut *resting;
        if !agrees(&as_of(table, journal, instr_id, read.head), instr_id, read) {
            return false;
        }
        let ahead = settle_agreed(table, journal, instr_id, read);
        note_count_ahead(instr_id, read, ahead);
        resting.marked.remove(&instr_id);
        resting.prune_applied();
        true
    }

    /// The scan of `(base.slot, s]` (spec §1.9 Scan): one
    /// `getSignaturesForAddress` page of the instrument account, its newest
    /// [`HISTORY_SCAN_MAX`] entries. A full page whose oldest entry is past
    /// `base.slot` is not scanned. Else each entry with `err = null`, a slot
    /// in the window and a signature not yet applied is read and applied,
    /// oldest first, one applied with an effect logged at info with its
    /// signature and slot; one that cannot be read is skipped, logged at
    /// error. An instrument with no `base` is not scanned.
    async fn scan(&self, meta: &InstrMeta, read: &OrderState) {
        let t = &self.transport;
        let instr_id = meta.instr_id;
        let base = {
            let resting = self.reader.resting.lock().expect("resting lock");
            resting.table.base.get(&instr_id).copied()
        };
        let Some((base_slot, _)) = base else {
            return;
        };
        let address = meta.account.to_string();
        let page = match t
            .rpc
            .get_signatures_for_address(&address, HISTORY_SCAN_MAX)
            .await
        {
            Ok(page) => page,
            Err(e) => {
                log::error!(
                    "deriverse: scan of instrument {instr_id} ({base_slot}, {}]: no signature \
                     page: {e:#}",
                    read.slot
                );
                return;
            }
        };
        let oldest = page.last().map(|(_, slot, _)| *slot);
        if page.len() >= HISTORY_SCAN_MAX && oldest.is_some_and(|slot| slot > base_slot) {
            log::warn!(
                "deriverse: scan of instrument {instr_id} ({base_slot}, {}]: the page's {} \
                 entries reach back to slot {oldest:?} only: not scanned",
                read.slot,
                page.len()
            );
            return;
        }
        let window = page
            .into_iter()
            .rev()
            .filter(|(_, slot, err)| err.is_none() && *slot > base_slot && *slot <= read.slot);
        for (signature, _, _) in window {
            let applied = {
                let resting = self.reader.resting.lock().expect("resting lock");
                resting.applied.contains_key(&signature)
            };
            if applied {
                continue;
            }
            match t.rpc.get_transaction(&signature).await {
                Ok(Some((slot, None, logs, venue_instructions))) => {
                    let ts = self.clock.get_time_ns();
                    let tx = (&signature[..], slot, &logs[..], venue_instructions);
                    self.apply_and_read(tx, Feeder::Scan, ts).await;
                }
                // A transaction is applied only with `err = null`.
                Ok(Some((_, Some(_), _, _))) => {}
                Ok(None) => log::error!(
                    "deriverse: scan of instrument {instr_id}: tx {signature} cannot be read: \
                     skipped"
                ),
                Err(e) => log::error!(
                    "deriverse: scan of instrument {instr_id}: tx {signature} cannot be read \
                     ({e:#}): skipped"
                ),
            }
        }
    }

    /// The hint takes a notification (spec §1.9 Hint): its transaction
    /// succeeded, it holds a tag-11 or tag-14 line of the venue program with
    /// `client_id = c`, and its signature is no ledger entry's and is not
    /// applied yet.
    fn hinted(&self, n: &LogsNotification) -> bool {
        if n.err.is_some() {
            return false;
        }
        let c = {
            let resting = self.reader.resting.lock().expect("resting lock");
            if resting.applied.contains_key(&n.signature) {
                return false;
            }
            resting.client
        };
        c.is_some()
            && !self.ledger.holds_signature(&n.signature)
            && decode_reports(&n.logs, &self.transport.program_id)
                .iter()
                .any(|(event, _)| ours(event, c).is_some())
    }

    /// Hand a hinted notification's transaction over to Apply (spec §1.9
    /// Hint): the one the notification gives, full
    /// ([`notified_transaction`]), at once; else, read: a
    /// [`notified_read`], then `getTransaction` up to [`HINT_ATTEMPTS`] − 1
    /// more times `signature_poll_interval_ms` apart while it returns
    /// nothing or fails, and the reply. Its hand-over ([`Self::hand_over`])
    /// when its `err` is null, then one spec §1.8 read when it gave an
    /// event. A transaction not read by then is left to the scan.
    async fn hand_over_hint(&self, notification: LogsNotification) {
        let t = &self.transport;
        let signature = notification.signature.as_str();
        let read = match notified_transaction(&notification) {
            Some(transaction) => Some(transaction),
            None => {
                let wait = Duration::from_millis(t.sender.poll_interval_ms.max(1));
                // The most reads a hint makes.
                let reads = WAKE_REREADS + HINT_ATTEMPTS;
                let mut read = notified_read(&*t.rpc, signature).await;
                let mut attempt = 1 + WAKE_REREADS;
                while read.is_none() && attempt < reads {
                    tokio::time::sleep(wait).await;
                    attempt += 1;
                    match t.rpc.get_transaction(signature).await {
                        Ok(reply) => read = reply,
                        Err(e) => {
                            log::warn!("deriverse: hinted tx {signature}: read failed ({e:#})")
                        }
                    }
                }
                if read.is_none() {
                    log::warn!(
                        "deriverse: hinted tx {signature} not read in {reads} attempts: left to \
                         the scan"
                    );
                }
                read
            }
        };
        let Some((slot, err, logs, venue_instructions)) = read else {
            return;
        };
        // A transaction is applied only with `err = null`.
        if err.is_none() {
            let ts = self.clock.get_time_ns();
            let tx = (signature, slot, &logs[..], venue_instructions);
            let applied = self.hand_over(tx, Feeder::Hint, ts).await;
            if applied.is_some_and(|a| !a.effects.is_empty()) {
                self.reader.read_and_emit_logged().await;
            }
        }
    }

    /// [`Self::apply_tx`] of a transaction the scan handed over, at once;
    /// when it gave an effect ([`Effect`]: an event, the report in its
    /// place, or a cancel line of the ledger that names no entry), one
    /// `info` line naming its signature, its slot and how many effects,
    /// then one spec §1.8 read. A cancel of the ledger whose lines name
    /// none of its targets gives no effect and no line: each target's
    /// `OrderCancelRejected` is its record.
    async fn apply_and_read(
        &self,
        tx: (&str, u64, &[String], Option<u32>),
        feeder: Feeder,
        ts: UnixNanos,
    ) {
        let (signature, slot, ..) = tx;
        let applied = self.apply_tx(tx, feeder, false, ts);
        let ControlFlow::Break(Some(a)) = applied else {
            return;
        };
        if a.effects.is_empty() {
            return;
        }
        log::info!(
            "deriverse: scan applied tx {signature} at slot {slot} to orders of ours: {} \
             effect(s) [log:scan-apply]",
            a.effects.len()
        );
        self.reader.read_and_emit_logged().await;
    }

    /// The comparison after the scan (spec §1.9 Settle); when `read` still
    /// differs from the table as of its head, the re-base on it ([`rebase`]):
    /// one `OrderStatusReport` per entry it moved or made, one `error` per
    /// entry it dropped; `base` is the read, and the instrument is unmarked.
    /// A read on which the re-base would take an entry off, of an
    /// instrument not marked, is dropped instead, one `warn` naming each
    /// such entry: nothing moves, and the instrument is marked.
    fn settle_or_rebase(&self, instr_id: u32, read: &OrderState) {
        let mut resting = self.reader.resting.lock().expect("resting lock");
        let open = self.open_placement(&resting.submits, instr_id);
        // The old orders of the open replaces: their own take-off lines
        // take them off (spec §1.9 Re-base, the deferral); every entry of an
        // instrument with an open mass replace, whose lines take off those it
        // does not leave.
        let mut deferred: Vec<OrderKey> = open_replaces(&self.ledger, &self.anomalies)
            .into_iter()
            .flat_map(|r| r.members.into_iter().map(|m| m.old))
            .collect();
        if open_mass_replace(&self.ledger, &self.anomalies, instr_id) {
            let on = resting.table.entries.keys().filter(|key| key.0 == instr_id);
            deferred.extend(on);
        }
        let Resting {
            table,
            journal,
            placed,
            cached,
            marked,
            ..
        } = &mut *resting;
        let held = as_of(table, journal, instr_id, read.head);
        if agrees(&held, instr_id, read) {
            let ahead = settle_agreed(table, journal, instr_id, read);
            note_count_ahead(instr_id, read, ahead);
            marked.remove(&instr_id);
            resting.prune_applied();
            return;
        }
        let going = going(table, &held, read, &deferred);
        if !going.is_empty() && marked.insert(instr_id) {
            let entries: Vec<String> = going
                .iter()
                .map(|key| format!("{} ({:?})", venue_order_id(*key), held[key]))
                .collect();
            log::warn!(
                "deriverse: order-state read of instrument {instr_id} at slot {} (sequence head \
                 {}) does not hold {}, which the table holds as of that head and no report read \
                 took off: the read is dropped, and the next read of the instrument decides",
                read.slot,
                read.head,
                entries.join(", ")
            );
            return;
        }
        marked.remove(&instr_id);
        let at = format!(
            "deriverse: re-base of instrument {instr_id} on the read at slot {} (sequence head \
             {})",
            read.slot, read.head
        );
        let rebased = rebase(
            table,
            journal,
            instr_id,
            read,
            open,
            &deferred,
            |key, remaining| quantity_of(placed, cached, key, remaining),
        );
        for e in &rebased.errors {
            log::error!("{at}: {e}");
        }
        if !rebased.left_out.is_empty() {
            warn_left_out(instr_id, rebased.left_out.len());
        }
        let ahead = rebased
            .count_ahead
            .map_or_else(|| "not known".to_owned(), |n| n.cast_signed().to_string());
        for (key, entry) in &rebased.gone {
            log::error!(
                "{at}: {} ({entry:?}) rests no more and no report of its leaving was read: \
                 the entry goes with no event (the venue's count of filled orders ahead of the \
                 client's: {ahead})",
                venue_order_id(*key)
            );
        }
        if rebased.gone.is_empty() && rebased.filled_by_count.is_empty() {
            note_count_ahead(instr_id, read, rebased.count_ahead);
        }
        // A submit retained on its anomaly whose order became an entry: its
        // order follows the entry from here on.
        for key in &rebased.made {
            if let Some(p) = placed.get_mut(key) {
                p.anomaly = false;
            }
        }
        let ts = self.clock.get_time_ns();
        // Before the tables below forget the orders of the entries that went.
        for (key, entry) in &rebased.filled {
            log::info!(
                "{at}: with the fills applied past that head the read leaves nothing of {}:                  the entry goes, reported FILLED [log:rebase-filled]",
                venue_order_id(*key)
            );
            self.send_entry_report(*key, entry, resting.order_of(key), Stated::Open, ts);
        }
        for (key, entry) in &rebased.filled_by_count {
            log::info!(
                "{at}: {} ({entry:?}) rests no more, no report of its leaving was read, and \
                 the venue's count of filled orders is ahead of the client's by the {} such \
                 entries: the entry goes, reported FILLED [log:rebase-filled-counted]",
                venue_order_id(*key),
                rebased.filled_by_count.len()
            );
            let filled = Entry {
                remaining: 0,
                ..*entry
            };
            self.send_entry_report(*key, &filled, resting.order_of(key), Stated::Open, ts);
        }
        let Resting {
            table,
            placed,
            registered,
            ..
        } = &mut *resting;
        placed.retain(|key, p| p.anomaly || table.entries.contains_key(key));
        registered.retain(|key, _| table.entries.contains_key(key));
        for key in &rebased.reported {
            if let Some(entry) = resting.table.entries.get(key) {
                self.send_entry_report(*key, entry, resting.order_of(key), Stated::Open, ts);
            }
        }
        resting.prune_applied();
    }

    /// Record the `FillReport` of an `OrderFilled` this client emits: the
    /// newest [`FILL_REPORTS_MAX`] are kept (spec §1.9 Fill record).
    fn record_fill(&self, report: FillReport) {
        let mut fills = self.fills.lock().expect("fills lock");
        if fills.len() >= FILL_REPORTS_MAX {
            fills.pop_front();
        }
        fills.push_back(report);
    }

    /// One taker `OrderFilled` of a submit's order and its `FillReport`.
    fn emit_fill(&self, order: &OrderAny, key: OrderKey, fill: &Fill, ts: UnixNanos) {
        let id = venue_order_id(key);
        self.record_fill(FillReport::new(
            self.emitter.account_id(),
            order.instrument_id(),
            id,
            fill.trade_id,
            order.order_side(),
            fill.qty,
            fill.px,
            fill.commission,
            LiquiditySide::Taker,
            Some(order.client_order_id()),
            None,
            ts,
            self.clock.get_time_ns(),
            None,
        ));
        self.emitter.emit_order_filled(
            order,
            id,
            None,
            fill.trade_id,
            fill.qty,
            fill.px,
            fill.commission.currency,
            Some(fill.commission),
            LiquiditySide::Taker,
            ts,
        );
    }

    /// The event of a line that names an entry (spec §1.9 Table): `entry`
    /// as the line leaves it, `fill` for a tag-11 line (the maker
    /// `OrderFilled` and its `FillReport`), `None` for a line that takes the
    /// order off the book (`OrderCanceled`). With no `order`, the entry's
    /// `OrderStatusReport` in the event's place.
    fn emit_entry(
        &self,
        order: Option<Ident>,
        key: OrderKey,
        entry: &Entry,
        fill: Option<&Fill>,
        ts: UnixNanos,
    ) {
        let Some(order) = order else {
            let stated = match fill {
                Some(_) => Stated::Open,
                None => Stated::Canceled,
            };
            self.send_entry_report(key, entry, None, stated, ts);
            return;
        };
        let Some(fill) = fill else {
            self.emit_canceled(order, Some(key), ts);
            return;
        };
        self.emit_filled(
            order,
            key,
            order_side(entry.side),
            fill,
            LiquiditySide::Maker,
            ts,
        );
    }

    /// One `OrderFilled` of `order`, a LIMIT order on `side`, under `key`'s
    /// venue order id, and its `FillReport`.
    fn emit_filled(
        &self,
        order: Ident,
        key: OrderKey,
        side: OrderSide,
        fill: &Fill,
        liquidity_side: LiquiditySide,
        ts: UnixNanos,
    ) {
        let id = venue_order_id(key);
        let ts_init = self.clock.get_time_ns();
        self.record_fill(FillReport::new(
            self.emitter.account_id(),
            order.instrument_id,
            id,
            fill.trade_id,
            side,
            fill.qty,
            fill.px,
            fill.commission,
            liquidity_side,
            Some(order.client_order_id),
            None,
            ts,
            ts_init,
            None,
        ));
        self.emitter
            .send_order_event(OrderEventAny::Filled(OrderFilled::new(
                self.emitter.trader_id(),
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                id,
                self.emitter.account_id(),
                fill.trade_id,
                side,
                OrderType::Limit,
                fill.qty,
                fill.px,
                fill.commission.currency,
                liquidity_side,
                UUID4::new(),
                ts,
                ts_init,
                false,
                None,
                Some(fill.commission),
                None,
            )));
    }

    /// A replace member's `OrderUpdated` (spec §1.9 Replace), of a
    /// [`Effect::Replaced`]: its order at the new venue order id, of the
    /// whole quantity and at the price of the effect, under the member's
    /// command (`causation_id`); `reconciliation = false`.
    fn emit_replaced(&self, member: &Member, replaced: &Effect, ts: UnixNanos) {
        let Effect::Replaced {
            new,
            quantity: whole,
            price,
            ..
        } = *replaced
        else {
            return;
        };
        let values = self
            .transport
            .ctxs
            .get(&new.0)
            .with_context(|| format!("instrument {} not in the venue directory", new.0))
            .and_then(|ctx| {
                Ok((
                    quantity(whole, ctx)?,
                    price_from_raw(price, PRICE_PRECISION)?,
                ))
            });
        let (whole, price) = match values {
            Ok(values) => values,
            Err(e) => {
                log::error!(
                    "deriverse: {} moves to {}: no OrderUpdated: {e:#}",
                    member.order.client_order_id,
                    venue_order_id(new)
                );
                return;
            }
        };
        let mut updated = OrderUpdated::new(
            self.emitter.trader_id(),
            member.order.strategy_id,
            member.order.instrument_id,
            member.order.client_order_id,
            whole,
            UUID4::new(),
            ts,
            self.clock.get_time_ns(),
            false,
            Some(venue_order_id(new)),
            Some(self.emitter.account_id()),
            Some(price),
            None,
            None,
            false,
        );
        updated.causation_id = Some(member.command_id);
        self.emitter
            .send_order_event(OrderEventAny::Updated(updated));
    }

    /// The cancel of a cached order that is no entry (spec §1.9 Apply): a
    /// line of a cancel of the ledger names it and left `left` of it. Its
    /// `OrderStatusReport`, `CANCELED` ([`cached_report`]); where that
    /// report cannot be built, one `error` and its `OrderCanceled`.
    fn cancel_cached(
        &self,
        at: &str,
        key: OrderKey,
        cached: &CachedOrder,
        left: i64,
        ts: UnixNanos,
    ) {
        let account_id = self.emitter.account_id();
        match self
            .transport
            .cached_report(account_id, key, cached, left, ts)
        {
            Ok(report) => self.send_report(report),
            Err(e) => {
                log::error!(
                    "{at}: {} is a cached order and no entry, and has no status report: \
                     {e:#}; OrderCanceled in its place",
                    venue_order_id(key)
                );
                self.emit_canceled(cached.order, Some(key), ts);
            }
        }
    }

    /// `OrderAccepted` of `order` under `key`'s venue order id;
    /// `reconciliation = false`.
    fn emit_accepted(&self, order: Ident, key: OrderKey, ts: UnixNanos) {
        self.emitter
            .send_order_event(OrderEventAny::Accepted(OrderAccepted::new(
                self.emitter.trader_id(),
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                venue_order_id(key),
                self.emitter.account_id(),
                UUID4::new(),
                ts,
                self.clock.get_time_ns(),
                false,
            )));
    }

    /// `OrderUpdated` of `order` under `key`'s venue order id, of `quantity`
    /// at `price`; no causation, `reconciliation = false`.
    fn emit_updated(
        &self,
        order: Ident,
        key: OrderKey,
        quantity: Quantity,
        price: Price,
        ts: UnixNanos,
    ) {
        let updated = OrderUpdated::new(
            self.emitter.trader_id(),
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            quantity,
            UUID4::new(),
            ts,
            self.clock.get_time_ns(),
            false,
            Some(venue_order_id(key)),
            Some(self.emitter.account_id()),
            Some(price),
            None,
            None,
            false,
        );
        self.emitter
            .send_order_event(OrderEventAny::Updated(updated));
    }

    /// `OrderCanceled` of `order` under `key`'s venue order id; with no
    /// `key`, under none.
    fn emit_canceled(&self, order: Ident, key: Option<OrderKey>, ts: UnixNanos) {
        self.emitter
            .send_order_event(OrderEventAny::Canceled(OrderCanceled::new(
                self.emitter.trader_id(),
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                UUID4::new(),
                ts,
                self.clock.get_time_ns(),
                false,
                key.map(venue_order_id),
                Some(self.emitter.account_id()),
                None,
            )));
    }

    /// Send the `OrderStatusReport` of `key`'s entry (spec §1.9).
    fn send_entry_report(
        &self,
        key: OrderKey,
        entry: &Entry,
        order: Option<Ident>,
        stated: Stated,
        ts: UnixNanos,
    ) {
        match self.transport.entry_report(
            self.emitter.account_id(),
            key,
            entry,
            order.map(|o| o.client_order_id),
            stated,
            ts,
        ) {
            Ok(report) => self.send_report(report),
            Err(e) => log::error!(
                "deriverse: no OrderStatusReport of {} ({entry:?}): {e:#}",
                venue_order_id(key)
            ),
        }
    }

    /// Send `report` with the `FillReport` of each `OrderFilled` the fill
    /// record holds under its venue order id, oldest first, as
    /// `OrderWithFills`; with none, alone (spec §1.9 Fill record).
    fn send_report(&self, report: OrderStatusReport) {
        let fills: Vec<FillReport> = self
            .fills
            .lock()
            .expect("fills lock")
            .iter()
            .filter(|f| f.venue_order_id == report.venue_order_id)
            .cloned()
            .collect();
        if fills.is_empty() {
            self.emitter.send_order_status_report(report);
        } else {
            self.emitter.send_order_with_fills(report, fills);
        }
    }
}

/// The tasks of one session, and whether the session takes more.
#[derive(Default)]
struct Tasks {
    /// `connect` opened the registry and no teardown has drained it since.
    open: bool,
    handles: Vec<JoinHandle<()>>,
}

/// Every task the client spawns (spec Invariant 17). Closed until `connect`
/// opens it, and again from the drain of `stop`, `disconnect` or `dispose`:
/// a task is spawned and registered under one lock, so none is registered
/// after a drain, and one asked for while the registry is closed never runs.
#[derive(Clone, Default)]
struct TaskRegistry(Arc<Mutex<Tasks>>);

impl TaskRegistry {
    /// Spawn on the calling runtime (NT's, in a node), else on NT's, while
    /// the registry is open. Closed: the session has ended, and `fut` is
    /// dropped unpolled.
    fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.0.lock().expect("task registry lock");
        if !tasks.open {
            return;
        }
        let handle = match tokio::runtime::Handle::try_current() {
            Ok(rt) => rt.spawn(fut),
            Err(_) => get_runtime().spawn(fut),
        };
        tasks.handles.retain(|h| !h.is_finished());
        tasks.handles.push(handle);
    }

    /// A session begins: its tasks are taken.
    fn open(&self) {
        self.0.lock().expect("task registry lock").open = true;
    }

    /// The session ends: abort and drain every task, and take no more.
    fn abort_all(&self) {
        let mut tasks = self.0.lock().expect("task registry lock");
        tasks.open = false;
        for h in tasks.handles.drain(..) {
            h.abort();
        }
    }

    /// The tasks not yet finished.
    fn count(&self) -> usize {
        let mut tasks = self.0.lock().expect("task registry lock");
        tasks.handles.retain(|h| !h.is_finished());
        tasks.handles.len()
    }

    fn abort_handles(&self) -> Vec<AbortHandle> {
        let tasks = self.0.lock().expect("task registry lock");
        tasks.handles.iter().map(JoinHandle::abort_handle).collect()
    }
}

/// One retained ledger entry whose poll `connect` restarts: its operation,
/// its signature and its `last_valid_block_height`.
enum Repoll {
    Submit(Box<OrderAny>, String, u64),
    Cancel(Cancel, String, u64),
    Replace(Replace, String, u64),
    MassReplace(MassReplace, String, u64),
}

/// A source of log notifications: one receiver per `connect`.
type HintSource = Box<dyn Fn() -> UnboundedReceiver<LogsNotification>>;

/// The clients of [`config_clients`].
struct Clients {
    rpc: Arc<dyn SolanaRpc>,
    send: Arc<dyn SolanaRpc>,
    fallback: Option<Arc<dyn SolanaRpc>>,
}

/// The clients `cfg` reads and sends through (spec §1.6 steps 6 and 7): the
/// read client, the send endpoint's client when `send_rpc_url` is set, else
/// the read client again, and the fallback endpoint's when one is in force.
/// What `open_transport` calls when no seam is set.
fn config_clients(cfg: &DeriverseExecClientConfig) -> anyhow::Result<Clients> {
    let rpc: Arc<dyn SolanaRpc> = Arc::new(cfg.rpc_client()?);
    let send: Arc<dyn SolanaRpc> = match cfg.send_rpc_client()? {
        Some(send) => Arc::new(send),
        None => Arc::clone(&rpc),
    };
    let fallback = cfg
        .fallback_rpc_client()?
        .map(|client| Arc::new(client) as Arc<dyn SolanaRpc>);
    Ok(Clients {
        rpc,
        send,
        fallback,
    })
}

/// The Deriverse spot execution client (spec §2.4).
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
    /// [`Self::with_send_rpc`]: the RPC client that sends on the seam's
    /// path, instead of the seam's.
    send_seam: Option<Arc<dyn SolanaRpc>>,
    /// [`Self::with_fallback_rpc`]: the fallback endpoint's client on the
    /// seam's path.
    fallback_seam: Option<Arc<dyn SolanaRpc>>,
    /// [`Self::with_hints`]: what each `connect` takes its log
    /// notifications from, instead of a websocket.
    hint_seam: Option<HintSource>,
    /// The session's websocket client: its log subscription (spec §1.9
    /// Hint).
    ws: Option<DeriverseRpcSubscriptionClient>,
    /// `Operation → TxRecord` (spec Invariant 11).
    ledger: Arc<TxLedger<Operation>>,
    /// Ledger entries a spec §1.9 retained row left on a `Confirmed`
    /// transaction.
    anomalies: Arc<Mutex<HashSet<Operation>>>,
    /// Submit entries the last `connect` left unpolled (spec Invariant 17):
    /// no poll can resolve them, so none is an open placement (spec §1.9).
    unpolled: Arc<Mutex<HashSet<Operation>>>,
    /// The resting orders (spec §1.9 Table). `stop`, `disconnect` and
    /// `dispose` keep them (spec Invariant 20).
    resting: Arc<Mutex<Resting>>,
    /// One `FillReport` per emitted `OrderFilled`: the newest
    /// [`FILL_REPORTS_MAX`], oldest first (spec §1.9 Fill record).
    fills: Arc<Mutex<VecDeque<FillReport>>>,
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
    /// §1.4 `P_mkt`); at an `order_state_interval_secs` past the clock's
    /// range: the order-state interval's first tick is at `now` plus it
    /// (spec §2.5); and at a `blockhash_refresh_ms` other than 0 below
    /// [`BLOCKHASH_REFRESH_MS_MIN`] or above [`BLOCKHASH_REFRESH_MS_MAX`]
    /// (spec §2.5).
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
        anyhow::ensure!(
            config.blockhash_refresh_ms == 0
                || (BLOCKHASH_REFRESH_MS_MIN..=BLOCKHASH_REFRESH_MS_MAX)
                    .contains(&config.blockhash_refresh_ms),
            "DeriverseExecClientConfig.blockhash_refresh_ms is {}: it is 0, or \
             {BLOCKHASH_REFRESH_MS_MIN} to {BLOCKHASH_REFRESH_MS_MAX}",
            config.blockhash_refresh_ms
        );
        anyhow::ensure!(
            tokio::time::Instant::now()
                .checked_add(Duration::from_secs(config.order_state_interval_secs))
                .is_some(),
            "DeriverseExecClientConfig.order_state_interval_secs is {}: past the clock's range",
            config.order_state_interval_secs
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
            send_seam: None,
            fallback_seam: None,
            hint_seam: None,
            ws: None,
            ledger: Arc::new(TxLedger::new()),
            anomalies: Arc::default(),
            unpolled: Arc::default(),
            resting: Arc::default(),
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

    /// With [`Self::with_rpc`], `connect` sends every transaction, its first
    /// send and its resends (spec §1.6 steps 6 and 7), through `send`, and
    /// reads through `with_rpc`'s client. Without `with_rpc` it is not read.
    #[must_use]
    pub fn with_send_rpc(mut self, send: Arc<dyn SolanaRpc>) -> Self {
        self.send_seam = Some(send);
        self
    }

    /// With [`Self::with_rpc`], `fallback` is the client of the fallback
    /// endpoint (spec §1.6 Fallback), at the config's `fallback_after_ms`.
    /// Without this, a client `with_rpc` made has none, whatever the config
    /// names; without `with_rpc` it is not read.
    #[must_use]
    pub fn with_fallback_rpc(mut self, fallback: Arc<dyn SolanaRpc>) -> Self {
        self.fallback_seam = Some(fallback);
        self
    }

    /// Each `connect` takes its log notifications (spec §1.9 Hint) from a
    /// receiver `subscribe` returns, and opens no websocket.
    #[must_use]
    pub fn with_hints(
        mut self,
        subscribe: impl Fn() -> UnboundedReceiver<LogsNotification> + 'static,
    ) -> Self {
        self.hint_seam = Some(Box::new(subscribe));
        self
    }

    /// Ledger entries not marked terminal (spec Invariant 11).
    #[doc(hidden)]
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.ledger.entries().len()
    }

    /// The connected session's registry of running polls (spec §1.6 step 7).
    #[doc(hidden)]
    #[must_use]
    pub fn poll_wakes(&self) -> Option<Wakes> {
        self.transport.as_ref().map(|t| t.sender.wakes.clone())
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

    /// The resting orders (spec §1.9 Table).
    #[doc(hidden)]
    #[must_use]
    pub fn table(&self) -> OrderTable {
        self.resting.lock().expect("resting lock").table.clone()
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

    /// The RPC client, the one that sends (spec §1.6 steps 6 and 7), the
    /// fallback endpoint's, the signer, the venue directory, the spot
    /// instruments and their LUTs.
    async fn open_transport(&self) -> anyhow::Result<Transport> {
        let cfg = &self.config;
        let (clients, key) = match &self.seam {
            Some((rpc, key)) => {
                let clients = Clients {
                    rpc: Arc::clone(rpc),
                    send: Arc::clone(self.send_seam.as_ref().unwrap_or(rpc)),
                    fallback: self.fallback_seam.clone(),
                };
                (clients, Arc::clone(key))
            }
            None => {
                let clients = config_clients(cfg)?;
                let path = cfg
                    .keypair_path
                    .as_deref()
                    .context("DeriverseExecClientConfig.keypair_path is not set")?;
                (clients, Arc::new(load_signing_key(path)?))
            }
        };
        let Clients {
            rpc,
            send,
            fallback,
        } = clients;
        let program_id = Pubkey::from_str(&cfg.effective_program_id())
            .context("program_id is not a base58 pubkey")?;
        let read = resolve_directory(&*rpc, &program_id, cfg.effective_program_version());
        let dir = match &self.seam {
            Some(_) => read.await?,
            None => shared_directory(cfg.directory_source(program_id), read).await?,
        };
        let ctx = Arc::new(VenueContext::new(dir, signer_pubkey(&key)));
        let ts_init = self.clock.get_time_ns();
        let mut instruments = HashMap::new();
        let mut ctxs = HashMap::new();
        let mut luts = HashMap::new();
        let mut ids = HashMap::new();
        for meta in ctx.dir.instruments.values() {
            let Some((id, instrument)) = instrument_from_meta(meta, &ctx.dir, ts_init) else {
                continue;
            };
            luts.insert(meta.instr_id, resolve_instrument_lut(&*rpc, meta).await?);
            let scale = InstrCtx {
                asset_decs: meta.asset_decs,
                crncy_decs: meta.crncy_decs,
                size_precision: instrument.size_precision(),
                quote: instrument.quote_currency(),
            };
            ctxs.insert(meta.instr_id, scale);
            ids.insert(meta.instr_id, id);
            instruments.insert(id, meta.clone());
        }
        Ok(Transport {
            sender: TxSender {
                rpc: Arc::clone(&rpc),
                send_rpc: send,
                fallback: fallback.map(|rpc| Fallback {
                    rpc,
                    after: Duration::from_millis(cfg.fallback_after_ms),
                }),
                poll_interval_ms: cfg.signature_poll_interval_ms,
                // The session's: its polls register there, its hint loop
                // hands them their notifications.
                wakes: Wakes::default(),
            },
            rpc,
            program_id: ctx.dir.program_id.to_string(),
            ctx,
            key,
            instruments,
            ctxs,
            luts,
            ids,
            blockhash: (cfg.blockhash_refresh_ms > 0).then(Arc::default),
        })
    }

    fn account_reader(&self, transport: &Arc<Transport>) -> AccountReader {
        AccountReader {
            transport: Arc::clone(transport),
            gate: Arc::clone(&self.emit_gate),
            resting: Arc::clone(&self.resting),
            emitter: self.emitter.clone(),
            clock: self.clock,
        }
    }

    /// The spec §1.4 DENIED rows, checked in this order; `Ok`: the
    /// transport, the instrument and the wire quantity of an admitted order.
    fn admit(
        &self,
        order: &OrderAny,
    ) -> Result<(Arc<Transport>, InstrMeta, i64), OrderDeniedReason> {
        let Some(transport) = &self.transport else {
            return Err(OrderDeniedReason::SubmitFailed {
                detail: "not connected".to_owned(),
            });
        };
        let id = order.instrument_id();
        if !matches!(
            self.core.cache().instrument(&id),
            None | Some(InstrumentAny::CurrencyPair(_))
        ) {
            return Err(OrderDeniedReason::ValidationFailed {
                detail: "not a spot instrument".to_owned(),
            });
        }
        let Some(meta) = transport.instruments.get(&id) else {
            return Err(OrderDeniedReason::InstrumentNotFound { instrument_id: id });
        };
        let tif = order.time_in_force();
        let limit = order.order_type() == OrderType::Limit;
        if order.is_post_only() && !(limit && tif == TimeInForce::Gtc) {
            return Err(OrderDeniedReason::unsupported_post_only());
        }
        if order.is_reduce_only() {
            return Err(OrderDeniedReason::UnsupportedReduceOnly);
        }
        if order.is_quote_quantity() {
            return Err(OrderDeniedReason::unsupported_quote_quantity());
        }
        match (order.order_type(), tif) {
            (OrderType::Limit | OrderType::Market, TimeInForce::Ioc | TimeInForce::Gtc) => {}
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
        Ok((Arc::clone(transport), meta.clone(), wire_qty_raw))
    }

    fn runner(&self, transport: Arc<Transport>) -> Runner {
        Runner {
            reader: self.account_reader(&transport),
            transport,
            ledger: Arc::clone(&self.ledger),
            anomalies: Arc::clone(&self.anomalies),
            unpolled: Arc::clone(&self.unpolled),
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

    /// The websocket client of this session's log subscription. `None`:
    /// [`Self::with_hints`] gives the notifications, or [`Self::with_rpc`]
    /// gave the RPC client and the config names no websocket. `Err` as
    /// `DeriverseExecClientConfig::subscription_client` is.
    fn subscription_client(&self) -> anyhow::Result<Option<DeriverseRpcSubscriptionClient>> {
        if self.hint_seam.is_some() || (self.seam.is_some() && self.config.ws_url.is_none()) {
            return Ok(None);
        }
        self.config.subscription_client().map(Some)
    }

    /// The task that reads the client's log notifications (spec §1.9 Hint):
    /// each one first goes to the session's registered polls of its
    /// signature, whatever it holds (spec §1.6 step 7); each one the hint
    /// takes then gets a task of its own for its read and hand-over (spec
    /// Invariant 17).
    fn spawn_hints(&self, runner: Runner, mut hints: UnboundedReceiver<LogsNotification>) {
        let tasks = self.tasks.clone();
        self.tasks.spawn(async move {
            while let Some(notification) = hints.recv().await {
                runner.transport.sender.wakes.wake(&notification);
                if !runner.hinted(&notification) {
                    continue;
                }
                let runner = runner.clone();
                tasks.spawn(async move {
                    runner.hand_over_hint(notification).await;
                });
            }
        });
    }

    /// An order-state pass every `order_state_interval_secs` (0 is read as
    /// 1), the first one period after connect's reads (spec §1.9 Read).
    fn spawn_order_state_interval(&self, runner: Runner) {
        let period = Duration::from_secs(self.config.order_state_interval_secs.max(1));
        self.tasks.spawn(async move {
            let mut every = tokio::time::interval(period);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            every.tick().await; // completes at once
            loop {
                every.tick().await;
                runner.order_state_pass().await;
            }
        });
    }

    /// With a blockhash cache, blockhash reads offered to the cache: the
    /// first at once, each later one `blockhash_refresh_ms` after the read
    /// before it ended; one that fails changes nothing (spec §1.6 step 3). The first failure of a
    /// run is logged at `warn`, the others at `debug`, and the first success
    /// after a run at `info`.
    fn spawn_blockhash_refresh(&self, transport: &Transport) {
        let Some(cache) = transport.blockhash.clone() else {
            return;
        };
        let rpc = Arc::clone(&transport.rpc);
        let period = Duration::from_millis(self.config.blockhash_refresh_ms);
        self.tasks.spawn(async move {
            let mut failing = false;
            loop {
                match BlockhashRead::of(&*rpc).await {
                    Ok(read) => {
                        if std::mem::replace(&mut failing, false) {
                            log::info!("deriverse: blockhash refresh is answered again");
                        }
                        cache.lock().expect("blockhash cache lock").offer(read);
                    }
                    Err(e) if failing => {
                        log::debug!("deriverse: blockhash refresh failed again ({e:#})");
                    }
                    Err(e) => {
                        failing = true;
                        log::warn!(
                            "deriverse: blockhash refresh failed ({e:#}): the cached read is \
                             kept; until one is answered, failures are logged at debug"
                        );
                    }
                }
                tokio::time::sleep(period).await;
            }
        });
    }

    /// What the retained ledger entries are to the session that begins (spec
    /// Invariant 17): the polls to restart, one per entry neither terminal
    /// nor in `anomalies`. A submit whose order is not cached, or whose
    /// instrument is not a spot instrument of `transport`, is logged,
    /// retained and recorded in `unpolled`: no poll resolves it, so it is no
    /// open placement (spec §1.9 Table). `unpolled` is this session's from here
    /// on: `connect` calls this before it takes its reads as the table.
    fn plan_repoll(&self, transport: &Transport) -> Vec<Repoll> {
        let anomalies = self.anomalies.lock().expect("anomalies lock").clone();
        let mut unpolled = HashSet::new();
        let mut polls = Vec::new();
        for (op, record) in self.ledger.entries() {
            if anomalies.contains(&op) {
                continue;
            }
            let signature = record.signature;
            let lvbh = record.last_valid_block_height;
            let cid = match op {
                Operation::Submit(cid) => cid,
                Operation::Cancel(cancel) => {
                    polls.push(Repoll::Cancel(cancel, signature, lvbh));
                    continue;
                }
                Operation::Replace(replace) => {
                    polls.push(Repoll::Replace(replace, signature, lvbh));
                    continue;
                }
                Operation::MassReplace(replace) => {
                    polls.push(Repoll::MassReplace(replace, signature, lvbh));
                    continue;
                }
            };
            let Some(order) = self.core.cache().order(&cid).map(|o| o.clone()) else {
                log::error!(
                    "deriverse: re-poll: {cid} (tx {signature}) is not in the cache: \
                     ledger entry retained"
                );
                unpolled.insert(Operation::Submit(cid));
                continue;
            };
            if order.is_closed() {
                log::warn!(
                    "deriverse: re-poll: {cid} (tx {signature}) is {} in the cache: NT \
                     will refuse its outcome events",
                    order.status()
                );
            }
            if !transport.instruments.contains_key(&order.instrument_id()) {
                log::error!(
                    "deriverse: re-poll: {cid} (tx {signature}): {} is not a spot \
                     instrument: ledger entry retained",
                    order.instrument_id()
                );
                unpolled.insert(Operation::Submit(cid));
                continue;
            }
            polls.push(Repoll::Submit(Box::new(order), signature, lvbh));
        }
        *self.unpolled.lock().expect("unpolled lock") = unpolled;
        polls
    }

    /// Restart the spec §1.6 step-7 poll of each of `polls` (spec Invariant
    /// 17). A cached in-flight Deriverse order with no ledger entry is
    /// logged.
    fn repoll(&self, transport: &Arc<Transport>, polls: Vec<Repoll>) {
        for poll in polls {
            let runner = self.runner(Arc::clone(transport));
            match poll {
                Repoll::Cancel(cancel, signature, lvbh) => {
                    log::info!("deriverse: re-polling {cancel}: signature={signature} lvbh={lvbh}");
                    self.tasks.spawn(async move {
                        runner.poll_cancel(&cancel, &signature, lvbh).await;
                    });
                }
                Repoll::Submit(order, signature, lvbh) => {
                    let cid = order.client_order_id();
                    log::info!("deriverse: re-polling {cid}: signature={signature} lvbh={lvbh}");
                    self.tasks.spawn(async move {
                        runner.poll_submit(&order, &signature, lvbh).await;
                    });
                }
                Repoll::Replace(replace, signature, lvbh) => {
                    log::info!(
                        "deriverse: re-polling {replace}: signature={signature} lvbh={lvbh}"
                    );
                    self.tasks.spawn(async move {
                        runner.poll_replace(&replace, &signature, lvbh).await;
                    });
                }
                Repoll::MassReplace(replace, signature, lvbh) => {
                    log::info!(
                        "deriverse: re-polling {replace}: signature={signature} lvbh={lvbh}"
                    );
                    self.tasks.spawn(async move {
                        runner.poll_mass_replace(&replace, &signature, lvbh).await;
                    });
                }
            }
        }
        let inflight =
            self.core
                .cache()
                .client_order_ids_inflight(Some(&*DERIVERSE_VENUE), None, None, None);
        let entries = self.ledger.records();
        for cid in inflight {
            // A ledger entry for the order: its submit, a cancel it is a
            // target of, a replace it is a member of, or a mass replace it is
            // an order of.
            let named = self.ledger.get(&Operation::Submit(cid)).is_some()
                || entries.iter().any(|(op, ..)| match op {
                    Operation::Replace(r) => {
                        r.members.iter().any(|m| m.order.client_order_id == cid)
                    }
                    Operation::MassReplace(r) => {
                        r.orders.iter().any(|o| o.order.client_order_id == cid)
                    }
                    Operation::Cancel(cancel) => cancel
                        .targets()
                        .iter()
                        .any(|t| t.order.is_some_and(|o| o.client_order_id == cid)),
                    Operation::Submit(_) => false,
                });
            if !named {
                log::warn!(
                    "deriverse: re-poll: {cid} is in flight with no ledger entry: this \
                     process sent nothing for it and emits no terminal; a node keeps it \
                     in flight (retain_unresolved_submissions) \
                     [log:in-flight-no-ledger-entry]"
                );
            }
        }
    }

    /// The entry a command names (spec §1.9 Table, the entry lookup): the
    /// one `venue_order_id` names; else the one the venue order id of the
    /// cached order of `client_order_id` names; else the one whose order
    /// (spec §1.9 Table) is `client_order_id`; else none. A command carries
    /// the venue order id the strategy knew of when it built it: the old
    /// one of an order a replace moved, until the node applied its
    /// `OrderUpdated`.
    fn entry_of(
        &self,
        venue_order_id: Option<VenueOrderId>,
        client_order_id: Option<ClientOrderId>,
    ) -> Option<OrderKey> {
        let cached = self.cached_venue_order_id(client_order_id);
        let resting = self.resting.lock().expect("resting lock");
        resting.entry_named(venue_order_id, cached, client_order_id)
    }

    /// The venue order id of the cache's order of `client_order_id`.
    fn cached_venue_order_id(
        &self,
        client_order_id: Option<ClientOrderId>,
    ) -> Option<VenueOrderId> {
        let id = client_order_id?;
        self.core.cache().order(&id)?.venue_order_id()
    }

    /// One `cancel_order` (spec §1.9 Cancel). The entry is the one the
    /// command names ([`Self::entry_of`]). None:
    /// `OrderCancelDenied(DERIVERSE_NOT_RESTING)` with the command's venue
    /// order id, else the cached order's; nothing sent. Else the entry's
    /// cancel is sent.
    fn cancel(&self, cmd: &CancelOrder) {
        let id = cmd.venue_order_id.or_else(|| {
            self.core
                .cache()
                .order(&cmd.client_order_id)
                .and_then(|o| o.venue_order_id())
        });
        let entry = self
            .entry_of(cmd.venue_order_id, Some(cmd.client_order_id))
            .and_then(|key| {
                let resting = self.resting.lock().expect("resting lock");
                Some((key, resting.table.entries.get(&key)?.side))
            });
        let Some((key, side)) = entry else {
            self.emitter.emit_order_cancel_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                id,
                DERIVERSE_NOT_RESTING,
                self.clock.get_time_ns(),
                Some(cmd.command_id),
            );
            return;
        };
        let target = Target {
            key,
            side,
            order: Some(Ident {
                strategy_id: cmd.strategy_id,
                instrument_id: cmd.instrument_id,
                client_order_id: cmd.client_order_id,
            }),
        };
        self.spawn_cancel(Cancel::Order {
            command_id: cmd.command_id,
            target,
        });
    }

    /// Record an admitted command as unsent (spec §1.9 Unsent).
    fn unsent(&self, op: Operation, submit: Option<(u32, OrderAny)>) {
        let mut resting = self.resting.lock().expect("resting lock");
        resting.unsent.push(Unsent { op, submit });
    }

    /// The task of one cancel transaction. Not connected: nothing is sent,
    /// and each target gets one `OrderCancelDenied(DERIVERSE_SUBMIT_ERROR:
    /// not connected)`.
    fn spawn_cancel(&self, cancel: Cancel) {
        let Some(transport) = &self.transport else {
            let reason = format!("{DERIVERSE_SUBMIT_ERROR}: not connected");
            for t in cancel.targets() {
                let id = venue_order_id(t.key);
                let Some(order) = t.order else {
                    log::error!(
                        "deriverse: {cancel}: {id} has no order to name: \
                         OrderCancelDenied({reason}) is not emitted"
                    );
                    continue;
                };
                self.emitter.emit_order_cancel_denied_event(
                    order.strategy_id,
                    order.instrument_id,
                    order.client_order_id,
                    Some(id),
                    &reason,
                    self.clock.get_time_ns(),
                    Some(cancel.command_id()),
                );
            }
            return;
        };
        let runner = self.runner(Arc::clone(transport));
        self.unsent(Operation::Cancel(cancel.clone()), None);
        self.tasks.spawn(runner.run_cancel(cancel));
    }

    /// Read the node's cache (spec §1.9 Table): its open orders of this
    /// venue, and its order under the venue order id of each entry and of
    /// each of `more`, by the venue order each names. On the node's thread
    /// only: `connect`, each command and each report method call it, and a
    /// task takes what the last call read.
    fn read_cache(&self, transport: Option<&Transport>, more: &[OrderKey]) {
        let cache = self.core.cache();
        let transport = transport.or(self.transport.as_deref());
        let cached = |order: &OrderAny| CachedOrder {
            order: Ident::of(order),
            side: order.order_side(),
            quantity: transport
                .and_then(|t| t.instruments.get(&order.instrument_id()))
                .map(|meta| qty_to_raw(order.quantity().as_f64(), meta.asset_decs)),
            open: order.is_open(),
        };
        let mut read: HashMap<OrderKey, CachedOrder> = cache
            .orders_open(Some(&*DERIVERSE_VENUE), None, None, None, None)
            .into_iter()
            .filter_map(|o| Some((order_key(&o.venue_order_id()?)?, cached(&o))))
            .collect();
        let mut resting = self.resting.lock().expect("resting lock");
        let keys: Vec<OrderKey> = resting.table.entries.keys().chain(more).copied().collect();
        for key in keys {
            if read.contains_key(&key) {
                continue;
            }
            let order = cache
                .client_order_id(&venue_order_id(key))
                .and_then(|id| cache.order(id));
            if let Some(order) = order {
                read.insert(key, cached(&order));
            }
        }
        resting.cached = read;
    }

    /// The `OrderStatusReport` of each entry `wanted` (spec §2.4): from the
    /// table, with no RPC call. `Err` while the client is not connected
    /// (spec Invariant 16), and for an entry whose instrument is no spot
    /// instrument of the directory.
    fn entry_reports(
        &self,
        wanted: impl Fn(&Transport, &OrderKey) -> bool,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let transport = self
            .transport
            .as_ref()
            .context("deriverse: not connected: no order-status report")?;
        let resting = self.resting.lock().expect("resting lock");
        let ts = self.clock.get_time_ns();
        let entries = resting.table.entries.iter();
        entries
            .filter(|(key, _)| wanted(transport, key))
            .map(|(key, entry)| {
                let order = resting.order_of(key).map(|o| o.client_order_id);
                let account_id = self.core.account_id;
                transport.entry_report(account_id, *key, entry, order, Stated::Open, ts)
            })
            .collect()
    }

    /// A modify as the venue's quote replace (spec §1.9 Replace), of
    /// `modifies` under command `command_id` (the batch's, or the single
    /// `ModifyOrder`'s). The deny rows, synchronous, nothing built or sent:
    /// one `OrderModifyDenied` per member, under its own command, naming its
    /// entry's venue order id, else the command's. Else the task of one
    /// replace transaction, one quote per member in member order: `side`
    /// the entry's; `new_price` the command's price, else the entry's;
    /// `new_qty` the command's quantity less what the order filled, else
    /// the entry's `remaining`; `old_id` the entry's; `order_type` 3 when
    /// the members are post-only. The entry lookup, the deny rows that read
    /// the table and the ledger, and the replace's unsent record are one step
    /// under the `resting` lock.
    fn replace(&self, command_id: UUID4, modifies: &[ModifyOrder]) {
        if modifies.is_empty() {
            return;
        }
        let ts = self.clock.get_time_ns();
        // The cache, read on the node's thread: each member's cached venue
        // order id, and its order when open: whether post-only.
        let cached: Vec<(Option<VenueOrderId>, Option<bool>)> = {
            let cache = self.core.cache();
            modifies
                .iter()
                .map(|m| {
                    let order = cache.order(&m.client_order_id);
                    let open = order.as_ref().filter(|o| !o.is_closed());
                    (
                        order.as_ref().and_then(|o| o.venue_order_id()),
                        open.map(|o| o.is_post_only()),
                    )
                })
                .collect()
        };
        let (keys, verdict) = {
            let mut resting = self.resting.lock().expect("resting lock");
            let keys: Vec<Option<OrderKey>> = modifies
                .iter()
                .zip(&cached)
                .map(|(m, (vid, _))| {
                    resting.entry_named(m.venue_order_id, *vid, Some(m.client_order_id))
                })
                .collect();
            let verdict = self.admit_replace(&mut resting, command_id, modifies, &keys, &cached);
            (keys, verdict)
        };
        let reasons = match verdict {
            Ok((replace, order_type, quotes, transport)) => {
                let runner = self.runner(transport);
                self.tasks
                    .spawn(runner.run_replace(replace, order_type, quotes));
                return;
            }
            Err(reasons) => reasons,
        };
        for ((m, key), reason) in modifies.iter().zip(&keys).zip(reasons) {
            self.emitter.emit_order_modify_denied_event(
                m.strategy_id,
                m.instrument_id,
                m.client_order_id,
                key.map(venue_order_id).or(m.venue_order_id),
                &reason,
                ts,
                Some(m.command_id),
            );
        }
    }

    /// The deny rows of a replace (spec §1.9 Replace) over `keys`, the
    /// entries the members name, and `cached`, each member's cached venue
    /// order id and, for an open order, whether it is post-only; read under
    /// the `resting` lock the caller holds. `Ok`: the replace, recorded here
    /// as unsent, its order type, its quotes (`Err`: a price that is no `i64`
    /// count of `1/DF`), and the transport. `Err`: one reason per member.
    fn admit_replace(
        &self,
        resting: &mut Resting,
        command_id: UUID4,
        modifies: &[ModifyOrder],
        keys: &[Option<OrderKey>],
        cached: &[(Option<VenueOrderId>, Option<bool>)],
    ) -> Result<Admitted, Vec<String>> {
        let every = |reason: String| vec![reason; modifies.len()];
        let no = |detail: &str| format!("{DERIVERSE_NO_MODIFY}: {detail}");
        let Some(transport) = &self.transport else {
            return Err(every(format!("{DERIVERSE_SUBMIT_ERROR}: not connected")));
        };
        let found: Vec<OrderKey> = keys.iter().flatten().copied().collect();
        let instruments: HashSet<InstrumentId> = modifies.iter().map(|m| m.instrument_id).collect();
        let entry_instruments: HashSet<u32> = found.iter().map(|key| key.0).collect();
        let distinct: HashSet<&OrderKey> = found.iter().collect();
        let batch = if instruments.len() > 1 || entry_instruments.len() > 1 {
            Some("members on two instruments")
        } else if modifies.len() > MAX_QUOTE_ORDERS {
            Some("more than 12 members")
        } else if distinct.len() < found.len() {
            Some("two members naming one entry")
        } else {
            None
        };
        if let Some(which) = batch {
            return Err(every(no(which)));
        }
        // In flight: a member of an open replace of the ledger, or of an
        // unsent one.
        let in_flight: Vec<ClientOrderId> = open_replaces(&self.ledger, &self.anomalies)
            .into_iter()
            .flat_map(|r| r.members.into_iter().map(|m| m.order.client_order_id))
            .collect();
        // Or any entry of an instrument with a mass replace unanswered: the
        // replace could land first and leave an order the list names on the
        // book, under another venue order id.
        let listed = entry_instruments.iter().any(|instr_id| {
            resting
                .unsent
                .iter()
                .any(|u| matches!(&u.op, Operation::MassReplace(r) if r.instr_id == *instr_id))
                || open_mass_replace(&self.ledger, &self.anomalies, *instr_id)
        });
        let replacing: HashSet<OrderKey> = resting
            .unsent
            .iter()
            .filter_map(|u| match &u.op {
                Operation::Replace(replace) => Some(replace),
                _ => None,
            })
            .flat_map(|replace| replace.members.iter().map(|m| m.old))
            .collect();
        let mut reasons = Vec::new();
        let mut members = Vec::new();
        let mut quotes = Vec::new();
        let mut post_only = HashSet::new();
        for ((m, key), (_, open)) in modifies.iter().zip(keys).zip(cached) {
            let rests = key.and_then(|key| Some((key, *resting.table.entries.get(&key)?)));
            // The asset decimals of the entry's instrument, when the
            // directory holds it.
            let decs = rests.and_then(|(key, _)| Some(transport.ctxs.get(&key.0)?.asset_decs));
            let reason = match (rests, decs, open) {
                _ if m.trigger_price.is_some() => Some(no("trigger price")),
                (Some(_), None, Some(_)) => Some(no("instrument outside the directory")),
                (Some((key, _)), Some(_), Some(_))
                    if listed
                        || in_flight.contains(&m.client_order_id)
                        || replacing.contains(&key) =>
                {
                    Some(DERIVERSE_MODIFY_IN_FLIGHT.to_owned())
                }
                (Some((key, entry)), Some(decs), Some(is_post_only)) => {
                    let filled = entry.quantity - entry.remaining;
                    let qty = m
                        .quantity
                        .map_or(entry.remaining, |q| qty_to_raw(q.as_f64(), decs) - filled);
                    if qty <= 0 {
                        Some(no("quantity at or below the filled quantity"))
                    } else {
                        post_only.insert(*is_post_only);
                        members.push(Member {
                            command_id: m.command_id,
                            order: Ident {
                                strategy_id: m.strategy_id,
                                instrument_id: m.instrument_id,
                                client_order_id: m.client_order_id,
                            },
                            old: key,
                        });
                        let price = m.price.map_or(Ok(entry.price), price_raw);
                        quotes.push(price.map(|price_raw| QuoteArgs {
                            side: entry.side,
                            price_raw,
                            qty_raw: qty,
                            old_id: key.1,
                        }));
                        None
                    }
                }
                _ => Some(DERIVERSE_NOT_RESTING.to_owned()),
            };
            reasons.push(reason);
        }
        if reasons.iter().any(Option::is_some) {
            let other = no("another member was denied");
            return Err(reasons
                .into_iter()
                .map(|r| r.unwrap_or_else(|| other.clone()))
                .collect());
        }
        if post_only.len() > 1 {
            return Err(every(no("one order type per replace")));
        }
        let replace = Replace {
            command_id,
            instr_id: members.first().map_or(0, |m| m.old.0),
            members,
        };
        let order_type = if post_only.contains(&true) { 3 } else { 0 };
        let quotes = quotes.into_iter().collect();
        resting.unsent.push(Unsent {
            op: Operation::Replace(replace.clone()),
            submit: None,
        });
        Ok((replace, order_type, quotes, Arc::clone(transport)))
    }

    /// A list as one mass replace (spec §1.9 Mass replace), of `orders` under
    /// `cmd`. The deny rows, synchronous, nothing built or sent: one
    /// `OrderDenied` per order. Else `OrderSubmitted` per order, in list
    /// order, and the task of one mass replace transaction, one quote per
    /// order: side 0 first, each side in list order. Rows 1 to 5 read the
    /// orders and the directory; rows 6 to 8 and its unsent record are one
    /// step under the `resting` lock.
    fn mass_replace(&self, cmd: &SubmitOrderList, orders: Vec<OrderAny>) {
        let deny = |reasons: Vec<String>| {
            for (order, reason) in orders.iter().zip(reasons) {
                self.emitter.emit_order_denied(order, &reason);
            }
        };
        let list = |detail: &str| {
            OrderDeniedReason::UnsupportedOrderList {
                detail: detail.to_owned(),
            }
            .to_string()
        };
        let every = |reason: String| vec![reason; orders.len()];
        if self.transport.is_none() {
            let reason = OrderDeniedReason::SubmitFailed {
                detail: "not connected".to_owned(),
            };
            return deny(every(reason.to_string()));
        }
        let instruments: HashSet<InstrumentId> = orders.iter().map(|o| o.instrument_id()).collect();
        if instruments.len() > 1 {
            return deny(every(list("orders on two instruments")));
        }
        if orders.len() > MASS_REPLACE_MAX {
            return deny(every(list(&format!("more than {MASS_REPLACE_MAX} orders"))));
        }
        let Ok(take_off) = take_off_ids(cmd.params.as_ref()) else {
            return deny(every(list(&format!(
                "{TAKE_OFF_PARAM} is not an array of distinct client order ids"
            ))));
        };
        // Each with the venue order id of the cache's order of that id.
        let take_off: Option<Vec<(ClientOrderId, Option<VenueOrderId>)>> = take_off.map(|ids| {
            ids.into_iter()
                .map(|id| (id, self.cached_venue_order_id(Some(id))))
                .collect()
        });
        let mut reasons = Vec::new();
        let mut admitted = Vec::new();
        for order in &orders {
            let reason = match self.admit(order) {
                Err(reason) => Some(reason.to_string()),
                Ok(_)
                    if !(order.order_type() == OrderType::Limit
                        && order.time_in_force() == TimeInForce::Gtc
                        && order.is_post_only()) =>
                {
                    Some(list("not a post-only GTC limit order"))
                }
                Ok(_)
                    if order.contingency_type().is_some() || order.parent_order_id().is_some() =>
                {
                    Some(list("contingent order"))
                }
                Ok((_, meta, wire_qty_raw)) => {
                    admitted.push((order, meta.instr_id, wire_qty_raw));
                    None
                }
            };
            reasons.push(reason);
        }
        if reasons.iter().any(Option::is_some) {
            let other = list("another order was denied");
            return deny(
                reasons
                    .into_iter()
                    .map(|r| r.unwrap_or_else(|| other.clone()))
                    .collect(),
            );
        }
        // Row 4 passes LIMIT orders alone, and a LIMIT order carries its price.
        let quoted: anyhow::Result<Vec<(OrderAny, PackedQuote)>> = admitted
            .iter()
            .map(|(order, _, wire_qty_raw)| {
                let price_raw = price_raw(order.price().expect("a LIMIT order's price"))?;
                let quote = PackedQuote {
                    side: venue_side(order.order_side()),
                    price_raw,
                    qty_raw: *wire_qty_raw,
                };
                Ok(((*order).clone(), quote))
            })
            .collect();
        let carried = quoted.ok().filter(|quoted| {
            let quotes: Vec<PackedQuote> = quoted.iter().map(|(_, q)| *q).collect();
            quote_ticks(&quotes).is_some()
        });
        let Some(mut quoted) = carried else {
            return deny(every(list("a price or a quantity the ticks cannot carry")));
        };
        // Quote order: side 0 first, each side in list order (a stable sort).
        quoted.sort_by_key(|(_, q)| q.side);
        let instr_id = admitted.first().map_or(0, |(_, instr_id, _)| *instr_id);
        let verdict = {
            let mut resting = self.resting.lock().expect("resting lock");
            let take_off = take_off.as_deref();
            self.admit_mass_replace(&mut resting, cmd.command_id, instr_id, quoted, take_off)
        };
        match verdict {
            Ok((replace, transport)) => {
                for order in &orders {
                    self.emitter.emit_order_submitted(order);
                }
                let runner = self.runner(transport);
                self.tasks.spawn(runner.run_mass_replace(replace));
            }
            Err(reason) => deny(every(reason)),
        }
    }

    /// Rows 6 to 8 of a mass replace's deny rows (spec §1.9 Mass replace)
    /// on instrument `instr_id`, over `admitted`, its orders and their
    /// quotes in quote order, and `take_off`, the orders the list names to
    /// take off, each with its cached venue order id; read under the
    /// `resting` lock the caller holds. A name that is no entry of the
    /// instrument takes nothing off. `Ok`: the mass replace, recorded here as
    /// unsent, and the transport. `Err`: the reason of every order.
    fn admit_mass_replace(
        &self,
        resting: &mut Resting,
        command_id: UUID4,
        instr_id: u32,
        admitted: Vec<(OrderAny, PackedQuote)>,
        take_off: Option<&[(ClientOrderId, Option<VenueOrderId>)]>,
    ) -> Result<(MassReplace, Arc<Transport>), String> {
        let list = |detail: &str| {
            OrderDeniedReason::UnsupportedOrderList {
                detail: detail.to_owned(),
            }
            .to_string()
        };
        let Some(transport) = &self.transport else {
            let reason = OrderDeniedReason::SubmitFailed {
                detail: "not connected".to_owned(),
            };
            return Err(reason.to_string());
        };
        let open = open_placement(
            &self.ledger,
            &self.anomalies,
            &self.unpolled,
            &resting.submits,
            instr_id,
        );
        if open || resting.unsent_placement(instr_id) {
            return Err(list("a placement open on the instrument"));
        }
        let entries = resting
            .table
            .entries
            .keys()
            .filter(|(i, _)| *i == instr_id)
            .count();
        // The entries named, each with its side.
        let named: Option<Vec<(OrderKey, u8)>> = take_off.map(|names| {
            names
                .iter()
                .filter_map(|(id, cached)| resting.entry_named(None, *cached, Some(*id)))
                .filter(|key| key.0 == instr_id)
                .filter_map(|key| Some((key, resting.table.entries.get(&key)?.side)))
                .collect()
        });
        // What the list takes off when it names none, what rests after it
        // when it names some: a later mass replace has to take it off.
        let most = named
            .as_ref()
            .map_or(entries, |n| entries - n.len() + admitted.len());
        if most > MASS_REPLACE_MAX {
            return Err(list(&format!(
                "more than {MASS_REPLACE_MAX} orders resting"
            )));
        }
        // A quote takes off an order of its own side: the first named with
        // the side's first quote, and so on.
        let mut old_ids = named.as_ref().map(|_| vec![0_i64; admitted.len()]);
        if let (Some(named), Some(old_ids)) = (&named, &mut old_ids) {
            for side in [0, 1] {
                let mut quotes = (0..admitted.len()).filter(|&i| admitted[i].1.side == side);
                for (key, _) in named.iter().filter(|(_, s)| *s == side) {
                    let Some(quote) = quotes.next() else {
                        return Err(list("more orders to take off than to place on a side"));
                    };
                    old_ids[quote] = key.1;
                }
            }
        }
        let replace = MassReplace {
            command_id,
            instr_id,
            orders: admitted
                .iter()
                .map(|(order, quote)| Listed {
                    order: Ident::of(order),
                    quote: *quote,
                })
                .collect(),
            take_off: old_ids,
        };
        resting.unsent.push(Unsent {
            op: Operation::MassReplace(replace.clone()),
            submit: None,
        });
        Ok((replace, Arc::clone(transport)))
    }

    /// Abort and drain the task registry, end the websocket client, empty
    /// the kept transactions (spec §1.9 Hint), unmark every instrument
    /// (spec §1.9 Settle), reject every unsent command (spec §1.9 Unsent),
    /// drop the transport (spec Invariant 17).
    /// Idempotent.
    fn teardown(&mut self) {
        self.tasks.abort_all();
        if let Some(ws) = self.ws.take() {
            ws.disconnect();
        }
        let unsent = {
            let mut resting = self.resting.lock().expect("resting lock");
            resting.kept.clear();
            resting.marked.clear();
            std::mem::take(&mut resting.unsent)
        };
        if let Some(transport) = self.transport.take() {
            let runner = self.runner(transport);
            let ts = self.clock.get_time_ns();
            for command in &unsent {
                runner.reject_taken(command, &session_ended(), ts);
            }
        }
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

    /// Record the order the node registered under an entry's venue order id
    /// (spec §1.9 Table, §2.4): that entry's events name it from here on,
    /// unless a submit's place report named the order. No event. A venue
    /// order id that names no entry is not recorded: the node registers an
    /// order after a report of this client, and a report sent as its line
    /// took the entry off leaves none to name.
    fn register_external_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        _ts_init: UnixNanos,
    ) {
        let mut resting = self.resting.lock().expect("resting lock");
        let entry = order_key(&venue_order_id).filter(|k| resting.table.entries.contains_key(k));
        let Some(key) = entry else {
            log::debug!(
                "deriverse: register_external_order {client_order_id}: {venue_order_id} names \
                 no entry"
            );
            return;
        };
        let order = Ident {
            strategy_id,
            instrument_id,
            client_order_id,
        };
        resting.registered.insert(key, order);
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
    /// and their LUTs, one spec §1.8 account-state read, the order-state
    /// read of each instrument due (the table, when the table is empty, the
    /// orders of an instrument with an open placement left out: spec §1.9
    /// Read), the log subscription on the client's own websocket, the two
    /// intervals, the blockhash refresh (spec §1.6 step 3) and the task that
    /// reads the notifications, then the re-poll
    /// of the retained ledger entries (spec Invariant 17). A
    /// read that fails, and a websocket the config cannot build, are `Err`,
    /// and no task is started.
    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected() {
            return Ok(());
        }
        let ws = self.subscription_client()?;
        let transport = Arc::new(self.open_transport().await?);
        let reader = self.account_reader(&transport);
        reader.read_and_emit().await?;
        let runner = self.runner(Arc::clone(&transport));
        let reads = runner.read_at_connect().await?;
        let found: Vec<OrderKey> = reads
            .iter()
            .flat_map(|(i, read)| read.orders.iter().map(|o| (*i, o.order_id)))
            .collect();
        self.read_cache(Some(&transport), &found);
        // Which submits this session polls again, before the reads are
        // taken: an open placement holds its instrument's orders out of the
        // table, and one left unpolled is none.
        let polls = self.plan_repoll(&transport);
        runner.take_reads(reads);
        // The log subscription, on the client's own websocket.
        let hints = match (&self.hint_seam, &ws) {
            (Some(subscribe), _) => Some(subscribe()),
            (None, Some(ws)) => {
                let hints = ws.logs_subscribe(transport.program_id.clone());
                ws.connect();
                Some(hints)
            }
            (None, None) => None,
        };
        self.ws = ws;
        // Every fallible step is behind: the session takes its tasks.
        self.tasks.open();
        self.spawn_account_interval(reader);
        self.spawn_order_state_interval(runner.clone());
        self.spawn_blockhash_refresh(&transport);
        if let Some(hints) = hints {
            self.spawn_hints(runner, hints);
        }
        self.repoll(&transport, polls);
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
        self.read_cache(None, &[]);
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
            Ok((transport, meta, wire_qty_raw)) => {
                self.unsent(
                    Operation::Submit(order.client_order_id()),
                    Some((meta.instr_id, order.clone())),
                );
                self.emitter.emit_order_submitted(&order);
                let runner = self.runner(transport);
                self.tasks
                    .spawn(runner.run_submit(order, meta, wire_qty_raw));
            }
            Err(reason) => self.emitter.emit_order_denied(&order, &reason.to_string()),
        }
        Ok(())
    }

    /// A list whose `params` hold `deriverse_mass_replace` = `true`: one mass
    /// replace (spec §1.9 Mass replace). Any other list:
    /// `OrderDenied(UNSUPPORTED_ORDER_LIST: …)` per order (spec §1.4).
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        let orders = self.core.get_orders_for_list(&cmd.order_list)?;
        if is_mass_replace(cmd.params.as_ref()) {
            self.mass_replace(&cmd, orders);
            return Ok(());
        }
        let reason = OrderDeniedReason::UnsupportedOrderList {
            detail: "one order per transaction".to_owned(),
        }
        .to_string();
        for order in orders {
            self.emitter.emit_order_denied(&order, &reason);
        }
        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        let Some(transport) = &self.transport else {
            log::warn!("deriverse: query_account while disconnected: no account read");
            return Ok(());
        };
        let reader = self.account_reader(transport);
        self.tasks
            .spawn(async move { reader.read_and_emit_logged().await });
        Ok(())
    }

    /// Spec §1.9 Replace: one `SpotQuotesReplace` of one quote.
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        self.replace(cmd.command_id, std::slice::from_ref(&cmd));
        Ok(())
    }

    /// Spec §1.9 Replace: one `SpotQuotesReplace` of one quote per member,
    /// in member order: the members land or fail together.
    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        self.replace(cmd.command_id, &cmd.modifies);
        Ok(())
    }

    /// Spec §1.9 Cancel.
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        self.cancel(&cmd);
        Ok(())
    }

    /// The entries of the command's instrument, of its side when it names
    /// one, with or without a known order (spec §1.9 Cancel). None:
    /// nothing. With a side: one cancel per entry. With none: one mass
    /// cancel.
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        let side = cmd.order_side.map(venue_side);
        let (targets, untabled): (Vec<Target>, usize) = {
            let resting = self.resting.lock().expect("resting lock");
            // The command's instrument, as the table keys it; while not
            // connected, an entry is of it by its order's instrument.
            let instr_id = self
                .transport
                .as_ref()
                .and_then(|t| t.instruments.get(&cmd.instrument_id))
                .map(|meta| meta.instr_id);
            let entries = resting.table.entries.iter();
            let targets: Vec<Target> = entries
                .map(|(key, entry)| Target {
                    key: *key,
                    side: entry.side,
                    order: resting.order_of(key),
                })
                .filter(|t| match (instr_id, t.order) {
                    (Some(instr_id), _) => t.key.0 == instr_id,
                    (None, Some(order)) => order.instrument_id == cmd.instrument_id,
                    (None, None) => false,
                })
                .filter(|t| side.is_none_or(|side| side == t.side))
                .collect();
            // The orders the node holds open there that the table lacks.
            let untabled = resting
                .cached
                .iter()
                .filter(|(key, o)| o.open && !resting.table.entries.contains_key(*key))
                .filter(|(key, o)| match instr_id {
                    Some(instr_id) => key.0 == instr_id,
                    None => o.order.instrument_id == cmd.instrument_id,
                })
                .filter(|(_, o)| side.is_none_or(|side| side == venue_side(o.side)))
                .count();
            (targets, untabled)
        };
        let Some(instr_id) = targets.first().map(|t| t.key.0) else {
            if untabled == 0 {
                log::info!(
                    "deriverse: cancel_all_orders {} {:?}: no resting order",
                    cmd.instrument_id,
                    cmd.order_side
                );
            } else {
                log::warn!(
                    "deriverse: cancel_all_orders {} {:?}: no resting order in the client's \
                     table, and the node holds {untabled} open order(s) there that the table \
                     lacks (closed a moment ago, or not read yet): nothing is sent for them \
                     [log:mass-cancel-untabled]",
                    cmd.instrument_id,
                    cmd.order_side
                );
            }
            return Ok(());
        };
        let command_id = cmd.command_id;
        if side.is_some() {
            for target in targets {
                self.spawn_cancel(Cancel::Order { command_id, target });
            }
        } else {
            self.spawn_cancel(Cancel::Instrument {
                command_id,
                instr_id,
                targets,
            });
        }
        Ok(())
    }

    /// One `cancel_order` per member (spec §1.9 Cancel).
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        for c in &cmd.cancels {
            self.cancel(c);
        }
        Ok(())
    }

    /// No event and no RPC: the order's spec §1.6 step-7 poll resolves it
    /// (spec §2.4).
    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        self.read_cache(None, &[]);
        log::debug!(
            "deriverse: query_order {}: its confirm poll resolves it",
            cmd.client_order_id
        );
        Ok(())
    }

    /// The report of the entry the command names ([`Self::entry_of`]), else
    /// `Ok(None)`; from the table, no RPC. `Err` while not connected (spec
    /// §2.4, Invariant 16).
    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.read_cache(None, &[]);
        let named = self.entry_of(cmd.venue_order_id, cmd.client_order_id);
        let reports = self.entry_reports(|_, key| Some(*key) == named)?;
        Ok(reports.into_iter().next())
    }

    /// One report per entry of the command's instrument, else per entry;
    /// from the table, no RPC. `Err` while not connected (spec §2.4,
    /// Invariant 16).
    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.read_cache(None, &[]);
        self.entry_reports(|transport, key| {
            cmd.instrument_id
                .is_none_or(|id| transport.ids.get(&key.0) == Some(&id))
        })
    }

    /// The newest [`FILL_REPORTS_MAX`] `FillReport`s (one per `OrderFilled`
    /// emitted since `new`) of the command's instrument and venue order id,
    /// `ts_event` within `[start, end]`; no RPC (spec §2.4).
    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.read_cache(None, &[]);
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
        self.read_cache(None, &[]);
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
    use crate::common::consts::{PROGRAM_ID, USDC_MINT, WSOL_MINT};
    use crate::decode::logs::{LOG_TRUNCATED, PROGRAM_DATA_PREFIX};
    use crate::tx::accounts::{InstrMeta, VenueToken};

    /// What `open_transport` reads and sends through with no seam (spec
    /// §1.6 steps 6 and 7): with `send_rpc_url`, a send reaches that
    /// endpoint only and a read `rpc_url`'s only; without it, the send goes
    /// to `rpc_url`'s; `send_api_key_path` without `send_rpc_url` is `Err`.
    #[tokio::test]
    async fn the_configured_clients_send_through_the_send_endpoint_and_read_through_rpc_url() {
        use crate::rpc::http::tests::spawn_capture_server;
        const SLOT: &str = r#"{"jsonrpc":"2.0","id":1,"result":7}"#;
        const SIGNATURE: &str = r#"{"jsonrpc":"2.0","id":1,"result":"sig111"}"#;
        let methods = |bodies: &std::sync::Mutex<Vec<String>>| -> Vec<String> {
            let bodies = bodies.lock().expect("bodies");
            bodies
                .iter()
                .map(|b| {
                    let request: serde_json::Value = serde_json::from_str(b).expect("a request");
                    request["method"].as_str().unwrap_or_default().to_string()
                })
                .collect()
        };

        let (read_url, read_bodies, _) = spawn_capture_server(vec![SLOT.to_string()]).await;
        let (send_url, send_bodies, _) = spawn_capture_server(vec![SIGNATURE.to_string()]).await;
        let (spare_url, spare_bodies, _) = spawn_capture_server(vec![SLOT.to_string()]).await;
        let all = DeriverseExecClientConfig {
            rpc_url: Some(read_url),
            send_rpc_url: Some(send_url),
            fallback_rpc_url: Some(spare_url),
            ..Default::default()
        };
        let Clients {
            rpc,
            send,
            fallback,
        } = config_clients(&all).expect("clients");
        let fallback = fallback.expect("a fallback endpoint in force");
        assert_eq!(fallback.get_slot().await.expect("read"), 7);
        assert_eq!(methods(&spare_bodies), ["getSlot"]);
        assert_eq!(send.send_transaction("AQID").await.expect("sent"), "sig111");
        assert_eq!(rpc.get_slot().await.expect("read"), 7);
        assert_eq!(methods(&read_bodies), ["getSlot"]);
        assert_eq!(methods(&send_bodies), ["sendTransaction"]);

        let (one_url, one_bodies, _) = spawn_capture_server(vec![SIGNATURE.to_string()]).await;
        let one = DeriverseExecClientConfig {
            rpc_url: Some(one_url),
            fallback_rpc_url: None,
            ..Default::default()
        };
        let Clients { send, fallback, .. } = config_clients(&one).expect("clients");
        assert!(fallback.is_none(), "turned off");
        assert_eq!(send.send_transaction("AQID").await.expect("sent"), "sig111");
        assert_eq!(methods(&one_bodies), ["sendTransaction"]);

        let keyed_nowhere = DeriverseExecClientConfig {
            send_api_key_path: Some("/nonexistent/send-key".into()),
            ..Default::default()
        };
        let err = config_clients(&keyed_nowhere)
            .map(|_| ())
            .expect_err("a send key and no send endpoint");
        assert!(
            err.to_string().starts_with("send_api_key_path is set"),
            "{err}"
        );
    }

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

    /// Tag 13: `client`'s cancel of `order_id` on instrument 0, which left
    /// `qty`.
    fn cancel(client: u32, order_id: i64, qty: i64, seq_no: i64) -> String {
        line(&SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            client_id: ClientId(client),
            instr_id: InstrId(0),
            order_id,
            qty,
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 14: the program took `client`'s `order_id` off the book, which
    /// left `qty`.
    fn revoke(client: u32, order_id: i64, qty: i64, seq_no: i64) -> String {
        line(&SpotOrderRevokeReport {
            tag: log_type::SPOT_ORDER_REVOKE,
            client_id: ClientId(client),
            order_id,
            qty,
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

    /// Tag 17: one order a mass cancel took off, which left `qty`.
    fn mass_cancel(order_id: i64, qty: i64, seq_no: i64) -> String {
        line(&SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            order_id,
            qty,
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
            ..Default::default()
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
        apply(table, Some(C), role, logs, None, PROGRAM_ID, &ctxs())
    }

    /// `logs` applied as a transaction the ledger does not hold.
    fn other(table: &mut OrderTable, logs: &[String]) -> Applied {
        apply(table, Some(C), Role::Other, logs, None, PROGRAM_ID, &ctxs())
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
                Effect::Listed { order, key, qty } => {
                    format!("Listed {order} {} {qty}", venue_order_id(*key))
                }
                Effect::Replaced {
                    old,
                    new,
                    quantity,
                    price,
                    ..
                } => format!(
                    "Replaced {} {} {quantity} {price}",
                    venue_order_id(*old),
                    venue_order_id(*new)
                ),
                Effect::TakenOffShort(k, left) => {
                    format!("TakenOffShort {} {}", venue_order_id(*k), left.remaining)
                }
                Effect::Filled(k, f) => format!("Filled {} {}", venue_order_id(*k), fill(f)),
                Effect::Updated {
                    key,
                    quantity,
                    price,
                } => format!("Updated {} {quantity} {price}", venue_order_id(*key)),
                Effect::Canceled(Some(k)) => format!("Canceled {}", venue_order_id(*k)),
                Effect::CanceledShort(k, left) => {
                    format!("CanceledShort {} {}", venue_order_id(*k), left.remaining)
                }
                Effect::Canceled(None) => "Canceled".to_string(),
                Effect::EntryFilled(k, f, _) => {
                    format!("EntryFilled {} {}", venue_order_id(*k), fill(f))
                }
                Effect::EntryCanceled(k, _) => format!("EntryCanceled {}", venue_order_id(*k)),
                Effect::NoEntryCanceled(k, left) => {
                    format!("NoEntryCanceled {} {left}", venue_order_id(*k))
                }
                Effect::EntryCanceledShort(k, left) => {
                    format!(
                        "EntryCanceledShort {} {}",
                        venue_order_id(*k),
                        left.remaining
                    )
                }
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
                Effect::Filled(_, f) | Effect::EntryFilled(_, f, _) => Some(f),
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

    // ── The task registry (spec Invariant 17) ───────────────────────────

    /// Spec §1.6 step 3: a read is young on both clocks only. Its wall-clock
    /// stamp past the max age makes it old though its monotonic stamp is
    /// fresh (the monotonic clock stops while the host is suspended); so
    /// does a wall clock stepped back before the stamp.
    #[test]
    fn a_blockhash_read_past_the_max_age_on_the_wall_clock_is_not_young() {
        let read = |asked_wall: SystemTime| BlockhashRead {
            hash: String::new(),
            last_valid_block_height: 0,
            slot: 0,
            asked: tokio::time::Instant::now(),
            asked_wall,
            by_fallback: false,
        };
        let now = SystemTime::now();
        let max = Duration::from_millis(BLOCKHASH_REUSE_MAX_AGE_MS);
        assert!(read(now).young());
        assert!(
            !read(now - max - Duration::from_secs(1)).young(),
            "suspended"
        );
        assert!(
            !read(now + Duration::from_secs(3_600)).young(),
            "stepped back"
        );
    }

    /// Spec Invariant 17: `stop`, `disconnect` and `dispose` abort and drain
    /// every task. A task of the session that ended can still reach `spawn`
    /// (the task that reads the notifications, aborted between a
    /// notification and the spawn of its read): what it spawns after the
    /// drain never runs and is not counted. `connect` opens the registry
    /// again.
    #[tokio::test]
    async fn a_task_spawned_after_the_registry_is_drained_does_not_run() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let ran = Arc::new(AtomicUsize::new(0));
        let task = |ran: &Arc<AtomicUsize>| {
            let ran = Arc::clone(ran);
            async move {
                ran.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
        };
        let settle = || async {
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
        };
        let tasks = TaskRegistry::default();
        tasks.open();
        tasks.spawn(task(&ran));
        settle().await;
        assert_eq!((ran.load(Ordering::SeqCst), tasks.count()), (1, 1));

        tasks.abort_all();
        settle().await;
        assert_eq!(tasks.count(), 0);
        tasks.spawn(task(&ran));
        settle().await;
        assert_eq!(
            ran.load(Ordering::SeqCst),
            1,
            "spawned after the drain, and ran"
        );
        assert_eq!(tasks.count(), 0, "and is counted");

        tasks.open();
        tasks.spawn(task(&ran));
        settle().await;
        assert_eq!((ran.load(Ordering::SeqCst), tasks.count()), (2, 1));
        tasks.abort_all();
    }

    // ── An entry's order and its report (spec §1.9 Table) ───────────────

    fn ident(client_order_id: &str) -> Ident {
        Ident {
            strategy_id: StrategyId::from("S-001"),
            instrument_id: InstrumentId::from("WSOL-USDC.DERIVERSE"),
            client_order_id: ClientOrderId::from(client_order_id),
        }
    }

    /// Spec §1.9 Table: an entry's order is the first of the submit's whose
    /// place report carried its order id, the one the node registered under
    /// its venue order id, and the cache's under that id at the last read.
    #[test]
    fn an_entry_s_order_is_the_submit_s_then_the_registered_then_the_cached() {
        let key = (0, 700);
        let mut resting = Resting::default();
        assert_eq!(resting.order_of(&key), None);
        let cached = CachedOrder {
            order: ident("O-CACHED"),
            side: OrderSide::Buy,
            quantity: Some(5),
            open: false,
        };
        resting.cached.insert(key, cached);
        assert_eq!(resting.order_of(&key), Some(ident("O-CACHED")));
        resting.registered.insert(key, ident("O-REGISTERED"));
        assert_eq!(resting.order_of(&key), Some(ident("O-REGISTERED")));
        let placed = Placed {
            order: ident("O-SUBMIT"),
            quantity: 5,
            anomaly: false,
        };
        resting.placed.insert(key, placed);
        assert_eq!(resting.order_of(&key), Some(ident("O-SUBMIT")));
        // Another order's sources name nothing here.
        assert_eq!(resting.order_of(&(0, 701)), None);
        assert_eq!(resting.order_of(&(1, 700)), None);
    }

    /// Spec §1.9, the report of a cached order that is no entry: `CANCELED`,
    /// `LIMIT`, `GTC`, no price, the cached order's client order id, side
    /// and quantity, `filled_qty` = that quantity less what the line left. A
    /// line that left more than the quantity, or less than nothing, and a
    /// cached order of unknown quantity have no report.
    #[test]
    fn a_cached_order_s_report_states_its_quantity_less_what_the_line_left() {
        let cached = |quantity| CachedOrder {
            order: ident("O-CACHED"),
            side: OrderSide::Sell,
            quantity,
            open: true,
        };
        let account = AccountId::from("DERIVERSE-001");
        let ts = UnixNanos::from(7);
        let report =
            |quantity, left| cached_report(account, &ctx(), (0, 705), &cached(quantity), left, ts);
        for (left, filled) in [
            (3_000, "0.000000000"),
            (1_200, "0.000001800"),
            (0, "0.000003000"),
        ] {
            let r = report(Some(3_000), left).expect("a report");
            assert_eq!(
                (
                    r.order_status,
                    r.quantity.to_string(),
                    r.filled_qty.to_string()
                ),
                (
                    OrderStatus::Canceled,
                    "0.000003000".to_string(),
                    filled.to_string()
                ),
                "left {left}"
            );
            assert_eq!(
                (r.client_order_id, r.order_side, r.price, r.avg_px),
                (
                    Some(ClientOrderId::from("O-CACHED")),
                    Some(OrderSide::Sell),
                    None,
                    None
                )
            );
            assert_eq!(
                (r.order_type, r.time_in_force, r.venue_order_id.as_str()),
                (OrderType::Limit, TimeInForce::Gtc, "0-705")
            );
            assert_eq!(r.instrument_id, InstrumentId::from("WSOL-USDC.DERIVERSE"));
        }
        for (quantity, left) in [(Some(3_000), 3_001), (Some(3_000), -1), (None, 0)] {
            assert!(report(quantity, left).is_err(), "{quantity:?} {left}");
        }
    }

    /// `(status, quantity, filled_qty)` of the report of an ask of 3 000 at
    /// `PRICE` with `remaining` left.
    fn reported(remaining: i64, stated: Stated) -> (OrderStatus, String, String) {
        let entry = Entry {
            side: 1,
            price: PRICE,
            quantity: 3_000,
            remaining,
        };
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        let account = AccountId::from("DERIVERSE-001");
        let cid = Some(ClientOrderId::from("O-1"));
        let ts = UnixNanos::from(7);
        let r = entry_report(account, (id, &ctx()), (0, 700), &entry, cid, stated, ts)
            .expect("a report");
        assert_eq!(
            (r.account_id, r.instrument_id, r.client_order_id),
            (account, id, cid)
        );
        assert_eq!(r.venue_order_id.as_str(), "0-700");
        assert_eq!(
            (r.order_side, r.order_type, r.time_in_force),
            (Some(OrderSide::Sell), OrderType::Limit, TimeInForce::Gtc)
        );
        assert_eq!(r.price.map(|p| p.to_string()), Some("77.500000000".into()));
        assert_eq!((r.avg_px, r.ts_last), (None, ts));
        (
            r.order_status,
            r.quantity.to_string(),
            r.filled_qty.to_string(),
        )
    }

    /// Spec §1.9: an entry's report is `ACCEPTED` iff nothing of it is
    /// filled, else `PARTIALLY_FILLED`; sent in place of a line's event it
    /// is `CANCELED` for a cancel and `FILLED` at `remaining = 0`.
    /// `filled_qty = quantity − remaining`.
    #[test]
    fn an_entry_s_report_states_what_the_table_holds_of_it() {
        let shown = |status, filled: &str| (status, "0.000003000".to_string(), filled.to_string());
        assert_eq!(
            reported(3_000, Stated::Open),
            shown(OrderStatus::Accepted, "0.000000000")
        );
        assert_eq!(
            reported(1_000, Stated::Open),
            shown(OrderStatus::PartiallyFilled, "0.000002000")
        );
        assert_eq!(
            reported(0, Stated::Open),
            shown(OrderStatus::Filled, "0.000003000")
        );
        assert_eq!(
            reported(1_000, Stated::Canceled),
            shown(OrderStatus::Canceled, "0.000002000")
        );
        assert_eq!(
            reported(3_000, Stated::Canceled),
            shown(OrderStatus::Canceled, "0.000000000")
        );
        // A bid; and an entry the table could not hold has no report.
        let bid = Entry {
            side: 0,
            price: PRICE,
            quantity: 10,
            remaining: 11,
        };
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        let account = AccountId::from("DERIVERSE-001");
        let ts = UnixNanos::default();
        assert!(entry_report(account, (id, &ctx()), (0, 1), &bid, None, Stated::Open, ts).is_err());
        let bid = Entry {
            remaining: 10,
            ..bid
        };
        let r = entry_report(account, (id, &ctx()), (0, 1), &bid, None, Stated::Open, ts)
            .expect("a report");
        assert_eq!(
            (r.order_side, r.client_order_id),
            (Some(OrderSide::Buy), None)
        );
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
            let out = apply(
                &mut table,
                Some(C),
                Role::Other,
                &lines,
                None,
                PROGRAM_ID,
                &widest,
            );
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
        let out = apply(
            &mut table,
            Some(C),
            role.clone(),
            &lines,
            None,
            PROGRAM_ID,
            &ctxs(),
        );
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
            None,
            PROGRAM_ID,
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

    /// Spec §1.5, §1.9 Apply: a submit whose logs are cut inside its venue
    /// invocation is not whole: the anomaly row, and its lines before the
    /// cut are read by the rows of any transaction, so its fill of our entry
    /// 690 moves that entry. Not counted, it is not whole either. Cut after
    /// its invocation closed, as many as the reply counts, it is whole: read
    /// as untruncated logs.
    #[test]
    fn a_submit_not_whole_is_the_anomaly_row_and_its_lines_before_the_cut_are_read() {
        let lines = [place(700, 3_000, 10), fill_of_ours(1, 690, 3_000, 0, 11)];
        let role = Role::Submit {
            wire_price: Some(PRICE),
        };
        let cut = truncated(&lines);
        for (count, reason) in [
            (
                Some(1),
                "logs truncated at line 4 of 4: 1 of 1 venue invocations do not close",
            ),
            (
                None,
                "logs truncated at line 4 of 4: its venue instructions are not counted",
            ),
        ] {
            let mut entries = table(&[(690, 1, 3_000)]);
            let out = apply(
                &mut entries,
                Some(C),
                role.clone(),
                &cut,
                count,
                PROGRAM_ID,
                &ctxs(),
            );
            assert_eq!(kinds(&out), ["Accepted", "Filled", "EntryFilled"]);
            let anomaly = out.anomaly.expect("an anomaly");
            assert!(anomaly.contains(reason), "{anomaly}");
            assert_eq!(order_ids(&entries), Vec::<i64>::new());
        }

        let mut whole = logs(&lines);
        whole.push(LOG_TRUNCATED.to_string());
        let mut entries = table(&[(690, 1, 3_000)]);
        let out = apply(
            &mut entries,
            Some(C),
            role,
            &whole,
            Some(1),
            PROGRAM_ID,
            &ctxs(),
        );
        assert_eq!(out.anomaly, None);
        assert_eq!(kinds(&out), ["Accepted", "Filled", "EntryFilled"]);
        assert_eq!(order_ids(&entries), Vec::<i64>::new());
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
        let out = apply(
            &mut entries,
            None,
            Role::Other,
            &ours,
            None,
            PROGRAM_ID,
            &ctxs(),
        );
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
                revoke(C, 691, 1, 12),
                // Another client's: not ours to report.
                fill(13, 5, 1_000, 76_000_000_000, 13),
                revoke(13, 6, 1, 14),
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
                cancel(C, 690, 1, 20),
                // Another client's cancel, and one of ours naming no entry.
                cancel(13, 691, 1, 21),
                cancel(C, 555, 1, 22),
                // A revoke under the cancel's instrument.
                revoke(C, 692, 1, 23),
                revoke(13, 691, 1, 24),
                mass_head(C, 25),
                mass_cancel(693, 1, 26),
                // Under another client's head.
                mass_head(13, 27),
                mass_cancel(691, 1, 28),
                // Under no mass cancel's head.
                place_by(13, 1, 900, 1, 29),
                mass_cancel(694, 1, 30),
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

    /// Spec §1.9 Apply, the fifth row: a line that takes an entry off says
    /// what was left of it. Less than the table holds: fills the client has
    /// not applied came before the line, and the entry's report takes the
    /// `OrderCanceled`'s place, with `remaining` the line's `qty`. As much:
    /// the `OrderCanceled`. More, or below zero: one error, and the
    /// `OrderCanceled`. The entry goes in every case, and what the table
    /// held of it is what a settle undoes. By tag 13, tag 14 and tag 17, in
    /// a transaction of the ledger and in any other.
    #[test]
    fn a_line_that_takes_an_entry_off_is_read_for_what_it_left() {
        let lines = |left: i64| {
            [
                (Role::Other, logs(&[cancel(C, 690, left, 20)])),
                (
                    Role::Other,
                    logs(&[place_by(13, 1, 900, 1, 19), revoke(C, 690, left, 20)]),
                ),
                (
                    Role::Other,
                    logs(&[mass_head(C, 19), mass_cancel(690, left, 20)]),
                ),
                (Role::Cancel, logs(&[cancel(C, 690, left, 20)])),
                (
                    Role::Cancel,
                    logs(&[mass_head(C, 19), mass_cancel(690, left, 20)]),
                ),
            ]
        };
        let held = table(&[(690, 1, 3_000)]).entries[&(0, 690)];
        for (left, shows, errors) in [
            (2_000, "EntryCanceledShort 0-690 2000", 0),
            (0, "EntryCanceledShort 0-690 0", 0),
            (3_000, "EntryCanceled 0-690", 0),
            (3_001, "EntryCanceled 0-690", 1),
            (-1, "EntryCanceled 0-690", 1),
        ] {
            for (n, (role, lines)) in lines(left).into_iter().enumerate() {
                let mut t = table(&[(690, 1, 3_000)]);
                let out = apply(&mut t, Some(C), role, &lines, None, PROGRAM_ID, &ctxs());
                assert_eq!(shown(&out), [shows], "left {left}, case {n}");
                assert_eq!(
                    out.errors.len(),
                    errors,
                    "left {left}, case {n}: {:?}",
                    out.errors
                );
                assert_eq!(out.anomaly, None);
                assert!(t.entries.is_empty(), "left {left}, case {n}");
                let gone = Move {
                    seq_no: 20,
                    key: (0, 690),
                    moved: Moved::Gone(held),
                };
                assert_eq!(out.moves, [gone], "left {left}, case {n}");
                // The report's entry is the table's, but for what is left.
                if let Effect::EntryCanceledShort(_, reported) = &out.effects[0] {
                    assert_eq!(
                        *reported,
                        Entry {
                            remaining: left,
                            ..held
                        }
                    );
                }
            }
        }
    }

    /// Spec §1.9 Apply: a held order keeps its line's `qty`. The submit
    /// whose `P` names it, on the first row with `N`: with less left by the
    /// cancel's line than by the submit's own (`qty < N.qty`), the order's
    /// report takes the `OrderCanceled`'s place, after the `OrderAccepted`
    /// and the taker fills; with as much, the `OrderCanceled`. No entry
    /// either way.
    #[test]
    fn a_held_order_is_reported_for_what_its_cancel_left_of_it() {
        // P 3 000, one taker fill of 1 000, N 2 000.
        let submit = logs(&[
            place_gtc(701, 3_000, 10),
            fill(13, 690, 1_000, 76_000_000_000, 11),
            new_order(2_000, 12),
            fees(5, 13),
        ]);
        let filled = "Filled 0-701 0-11 0.000001000 76.000000000 0.00000500 USDC";
        for (left, last, errors) in [
            (1_200, "CanceledShort 0-701 1200", 0),
            (0, "CanceledShort 0-701 0", 0),
            (2_000, "Canceled 0-701", 0),
            (2_001, "Canceled 0-701", 1),
        ] {
            let mut t = OrderTable::default();
            let role = Role::Cancel;
            let mass = mass_of_700_and_701(left);
            apply(&mut t, Some(C), role, &mass, None, PROGRAM_ID, &ctxs());
            assert_eq!(
                t.canceled,
                BTreeMap::from([((0, 700), (1, 22)), ((0, 701), (left, 23))])
            );
            let out = submit_on(&mut t, &submit);
            assert_eq!(shown(&out), ["Accepted 0-701", filled, last], "left {left}");
            assert_eq!(out.errors.len(), errors, "left {left}: {:?}", out.errors);
            // Journal only: made at its `N`, gone at the held line, with
            // what `N` left, whatever the held line left.
            let rested = Entry {
                side: 0,
                price: PRICE,
                quantity: 3_000,
                remaining: 2_000,
            };
            let pair = [(12, Moved::Made), (23, Moved::Gone(rested))]
                .map(|(seq_no, moved)| Move {
                    seq_no,
                    key: (0, 701),
                    moved,
                })
                .to_vec();
            assert_eq!((out.anomaly, out.moves), (None, pair), "left {left}");
            assert!(t.entries.is_empty());
            assert_eq!(
                t.canceled,
                BTreeMap::from([((0, 700), (1, 22))]),
                "taken out"
            );
            if let Effect::CanceledShort(_, reported) = &out.effects[2] {
                let of_p = Entry {
                    remaining: left,
                    ..rested
                };
                assert_eq!(*reported, of_p);
            }
        }
        // The anomaly row takes the held order out and gives no terminal
        // effect, whatever its line left.
        let mut t = OrderTable {
            canceled: BTreeMap::from([((0, 701), (1_200, 23))]),
            ..Default::default()
        };
        let out = submit_on(&mut t, &truncated(&[place_gtc(701, 3_000, 10)]));
        assert_eq!(kinds(&out), ["Accepted"]);
        assert_eq!(out.moves, [], "no entry as of any head");
        assert_eq!(t, OrderTable::default());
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
                cancel(C, 691, 1_000, 99),
            ]),
        );
        assert_eq!(out, Applied::default());
        assert_eq!(entries, before);

        let out = other(
            &mut entries,
            &logs(&[
                place_by(13, 1, 901, 1_000, 99),
                fill_of_ours(1, 690, 1_000, 0, 100),
                cancel(C, 691, 1_000, 101),
            ]),
        );
        assert_eq!(kinds(&out), ["EntryFilled", "EntryCanceled"]);

        // A cancel of the ledger: its line is read whatever its seq_no.
        let out = apply(
            &mut entries,
            Some(C),
            Role::Cancel,
            &logs(&[cancel(C, 692, 1_000, 5)]),
            None,
            PROGRAM_ID,
            &ctxs(),
        );
        assert_eq!(shown(&out), ["EntryCanceled 0-692"]);
        assert_eq!(order_ids(&entries), [690]);
    }

    // ── Settle and re-base (spec §1.9 Fill path) ────────────────────────

    /// A read of instrument 0 at `slot` with sequence head `head`: `orders`
    /// as `(order_id, side, remaining)`, each at 76.
    fn read(slot: u64, head: i64, orders: &[(i64, u8, i64)]) -> OrderState {
        OrderState {
            slot,
            head,
            orders: orders
                .iter()
                .map(|&(order_id, side, remaining)| RestingOrder {
                    order_id,
                    side,
                    remaining,
                    price: 76_000_000_000,
                })
                .collect(),
            rows: Some(vec![0]),
            filled: None,
        }
    }

    /// `r` with the venue's count of the client's filled orders at `n`.
    fn counting(mut r: OrderState, n: u32) -> OrderState {
        r.filled = Some(n);
        r
    }

    /// `(order_id, remaining)` of each entry.
    fn remaining(entries: &BTreeMap<OrderKey, Entry>) -> Vec<(i64, i64)> {
        entries.iter().map(|(k, e)| (k.1, e.remaining)).collect()
    }

    /// A table and its journal after: our order 700 rests for 3 000 (its
    /// `N` at `seq_no` 11); a fill of 1 000 of it (21); a fill of the 500 of
    /// ask 690, which goes (31); our cancel of bid 691 (41).
    fn moved_table() -> (OrderTable, Vec<Move>) {
        let mut t = table(&[(690, 1, 500), (691, 0, 800)]);
        let mut journal = Vec::new();
        let out = submit_on(
            &mut t,
            &logs(&[place_gtc(700, 3_000, 10), new_order(3_000, 11)]),
        );
        journal.extend(out.moves);
        for lines in [
            [
                place_by(13, 1, 900, 1_000, 20),
                fill_of_ours(0, 700, 1_000, 0, 21),
            ],
            [
                place_by(13, 1, 901, 500, 30),
                fill_of_ours(1, 690, 500, 0, 31),
            ],
            [place_by(13, 1, 902, 1, 40), cancel(C, 691, 800, 41)],
        ] {
            journal.extend(other(&mut t, &logs(&lines)).moves);
        }
        assert_eq!(remaining(&t.entries), [(700, 2_000)]);
        (t, journal)
    }

    /// Spec §1.9 Settle: the table as of a head is the table with every
    /// applied report of `seq_no ≥ head` undone, whatever it did: made an
    /// entry, filled one, or took one off.
    #[test]
    fn the_table_as_of_a_head_undoes_every_report_at_or_past_it() {
        let (t, journal) = moved_table();
        let at = |head| remaining(&as_of(&t, &journal, 0, head));
        assert_eq!(at(42), [(700, 2_000)], "nothing to undo");
        assert_eq!(at(41), [(691, 800), (700, 2_000)], "the cancel");
        assert_eq!(at(32), [(691, 800), (700, 2_000)]);
        assert_eq!(
            at(31),
            [(690, 500), (691, 800), (700, 2_000)],
            "the last fill"
        );
        assert_eq!(at(21), [(690, 500), (691, 800), (700, 3_000)], "the fill");
        assert_eq!(at(12), [(690, 500), (691, 800), (700, 3_000)]);
        assert_eq!(
            at(11),
            [(690, 500), (691, 800)],
            "the order did not rest yet"
        );
        // An entry undone is whole: its side, price and quantity.
        assert_eq!(
            as_of(&t, &journal, 0, 31)[&(0, 690)],
            table(&[(690, 1, 500)]).entries[&(0, 690)]
        );
        // Another instrument's view holds none of it.
        assert!(as_of(&t, &journal, 1, 0).is_empty());
        // The table itself is not moved.
        assert_eq!(remaining(&t.entries), [(700, 2_000)]);
    }

    /// Spec §1.9 Settle: a read agrees with the table as of its head when
    /// both hold the same orders with the same `remaining`.
    #[test]
    fn a_read_agrees_with_the_table_as_of_its_head_or_does_not() {
        let (t, journal) = moved_table();
        let agree = |r: &OrderState| agrees(&as_of(&t, &journal, 0, r.head), 0, r);
        assert!(agree(&read(9, 42, &[(700, 0, 2_000)])));
        assert!(agree(&read(
            9,
            31,
            &[(700, 0, 2_000), (690, 1, 500), (691, 0, 800)]
        )));
        assert!(!agree(&read(9, 42, &[(700, 0, 1_999)])), "remaining");
        assert!(!agree(&read(9, 42, &[])), "an entry the read lacks");
        assert!(
            !agree(&read(9, 42, &[(700, 0, 2_000), (701, 0, 5)])),
            "an order the table lacks"
        );
        assert!(!agree(&read(9, 42, &[(701, 0, 2_000)])), "another order");
    }

    /// Spec §1.9 Settle: a read is past the base when its slot is past
    /// `base.slot` and its head is not below `base.head`. An instrument with
    /// no base has no read behind it.
    #[test]
    fn a_read_is_behind_the_base_at_its_slot_or_below_its_head() {
        let mut t = OrderTable::default();
        assert!(!t.behind_base(0, &read(1, 0, &[])), "no base");
        t.base.insert(0, (910, 5_002));
        for (slot, head, behind) in [
            (911, 5_002, false),
            (911, 5_003, false),
            (910, 5_002, true),
            (909, 5_010, true),
            (911, 5_001, true),
        ] {
            assert_eq!(
                t.behind_base(0, &read(slot, head, &[])),
                behind,
                "{slot} {head}"
            );
        }
        assert!(!t.behind_base(1, &read(1, 0, &[])), "another instrument");
    }

    /// Spec §1.9 Re-base: an entry whose `remaining` as of the head differs
    /// from the read's moves by the difference and is reported; a report
    /// applied past the head is kept on top of it.
    #[test]
    fn a_re_base_moves_an_entry_by_the_difference_as_of_the_head() {
        // As of head 21 the table holds 3 000 of 700, the read 2 400: 600
        // went that no applied report took. The fill at 21 is past the head.
        let (mut t, mut journal) = moved_table();
        let r = read(77, 21, &[(700, 0, 2_400), (690, 1, 500), (691, 0, 800)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out.reported, [(0, 700)]);
        assert_eq!((out.made, out.gone, out.errors), (vec![], vec![], vec![]));
        assert_eq!(remaining(&t.entries), [(700, 1_400)]);
        assert_eq!(t.entries[&(0, 700)].quantity, 3_000);
        assert_eq!(t.base[&0], (77, 21));
        // The journal keeps what the next settle may undo, moved alike.
        assert_eq!(
            remaining(&as_of(&t, &journal, 0, 31)),
            [(690, 500), (691, 800), (700, 1_400)]
        );
        assert_eq!(
            remaining(&as_of(&t, &journal, 0, 21)),
            [(690, 500), (691, 800), (700, 2_400)]
        );
        assert!(journal.iter().all(|m| m.seq_no >= 21));
    }

    /// Spec §1.9 Re-base: an entry the read does not hold goes; an order of
    /// the read the table does not hold becomes an entry, of the quantity
    /// given for it, and is reported.
    #[test]
    fn a_re_base_drops_what_the_read_lacks_and_takes_what_the_table_lacks() {
        let (mut t, mut journal) = moved_table();
        let r = read(77, 42, &[(705, 1, 40)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |key, q| {
            assert_eq!((*key, q), ((0, 705), 40));
            100
        });
        assert_eq!(
            (out.reported.clone(), out.made),
            (vec![(0, 705)], vec![(0, 705)])
        );
        assert_eq!(
            out.gone
                .iter()
                .map(|(k, e)| (k.1, e.remaining))
                .collect::<Vec<_>>(),
            [(700, 2_000)]
        );
        let made = Entry {
            side: 1,
            price: 76_000_000_000,
            quantity: 100,
            remaining: 40,
        };
        assert_eq!(t.entries, BTreeMap::from([((0, 705), made)]));
        assert_eq!(t.base[&0], (77, 42));
        assert!(journal.is_empty());
    }

    /// Spec §1.9 Re-base: while a submit on the instrument is open, an order
    /// of the read that the table does not hold is left for that submit's
    /// own apply.
    #[test]
    fn a_re_base_makes_no_entry_while_a_submit_on_the_instrument_is_open() {
        let (mut t, mut journal) = moved_table();
        let r = read(77, 42, &[(700, 0, 2_000), (705, 1, 40)]);
        let out = rebase(&mut t, &mut journal, 0, &r, true, &[], |_, q| q);
        let left_out = Rebased {
            left_out: vec![(0, 705)],
            ..Default::default()
        };
        assert_eq!(out, left_out, "left out, and counted for the warn");
        assert_eq!(remaining(&t.entries), [(700, 2_000)]);
        assert_eq!(t.base[&0], (77, 42), "the read is settled all the same");
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out.made, [(0, 705)]);
    }

    /// Spec §1.9 Re-base: an entry a report of `seq_no ≥ head` made or
    /// removed stays as that report left it.
    #[test]
    fn a_re_base_leaves_what_a_report_past_the_head_made_or_removed() {
        // Head 11: the read is from before order 700 rested (its `N` is
        // report 11), and before 690 and 691 went (31, 41). It holds 690 for
        // less than the table did.
        let (mut t, mut journal) = moved_table();
        let r = read(77, 11, &[(690, 1, 300), (691, 0, 800)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out, Rebased::default());
        assert_eq!(
            remaining(&t.entries),
            [(700, 2_000)],
            "700 stays, 690 and 691 stay gone"
        );
        assert_eq!(t.base[&0], (77, 11));
        // As of that head again, 690 holds what the read said of it.
        assert_eq!(
            remaining(&as_of(&t, &journal, 0, 11)),
            [(690, 300), (691, 800)]
        );
    }

    /// Spec §1.9 Re-base, the first bullet: an entry the read holds with its
    /// `remaining` as of the head less its first fills applied past the
    /// head, in `seq_no` order, does not move. Two more fills of 700 are
    /// applied, 200 at 51, then 300 at 45: past head 21 its fills are 1 000
    /// (21), 300 (45) and 200 (51). A read of any moment between them (2 000,
    /// 1 700, 1 500) moves nothing; one of 1 800, the first two in the order
    /// applied, moves `remaining` by the difference.
    #[test]
    fn a_re_base_moves_no_entry_the_read_holds_as_its_first_fills_past_the_head_left_it() {
        let (mut t, mut journal) = moved_table();
        for (taker, qty, seq_no) in [(903, 200, 51), (904, 300, 45)] {
            let lines = [
                place_by(13, 1, taker, qty, seq_no - 1),
                fill_of_ours(0, 700, qty, 0, seq_no),
            ];
            journal.extend(other(&mut t, &logs(&lines)).moves);
        }
        assert_eq!(remaining(&t.entries), [(700, 1_500)]);
        let at = |left| read(77, 21, &[(700, 0, left), (690, 1, 500), (691, 0, 800)]);
        for left in [2_000, 1_700, 1_500] {
            let (mut t, mut journal) = (t.clone(), journal.clone());
            let out = rebase(&mut t, &mut journal, 0, &at(left), false, &[], |_, q| q);
            assert_eq!(out, Rebased::default(), "{left}");
            assert_eq!(remaining(&t.entries), [(700, 1_500)], "{left}");
        }
        let out = rebase(&mut t, &mut journal, 0, &at(1_800), false, &[], |_, q| q);
        assert_eq!(out.reported, [(0, 700)]);
        assert_eq!(remaining(&t.entries), [(700, 300)]);
    }

    /// Spec §1.9 Re-base, the third bullet: an order of the read that the
    /// table as of the head does not hold, and that a movement of the
    /// journal names, becomes no entry. A read at head 42 whose order
    /// accounts still hold 690, which a fill emptied at 31, and 691, which
    /// our cancel took off at 41. The settle drops those movements from the
    /// journal: a later read that holds such an order makes it an entry.
    #[test]
    fn a_re_base_makes_no_entry_of_an_order_a_movement_of_the_journal_names() {
        let (mut t, mut journal) = moved_table();
        let r = read(77, 42, &[(700, 0, 2_000), (690, 1, 500), (691, 0, 800)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out, Rebased::default());
        assert_eq!(remaining(&t.entries), [(700, 2_000)]);
        assert!(journal.is_empty(), "settled at head 42");
        let r = read(78, 42, &[(700, 0, 2_000), (691, 0, 800)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out.made, [(0, 691)]);
    }

    /// A read that, with the fills applied past its head, leaves nothing of
    /// an entry: the order is filled in full. The entry goes, and is handed
    /// back with `remaining` 0 for its report. KNOWN LIMIT: the same numbers
    /// are those of a reply whose order accounts are past its header (they
    /// hold the fill at 21) and hold one fill of 1 000 the client did not
    /// read, of an order that rests for 1 000. The re-base takes a read as
    /// of one moment and cannot tell the two apart.
    #[test]
    fn a_re_base_that_leaves_nothing_of_an_entry_takes_it_off_as_filled() {
        // As of head 21: 3 000 of 700; the read says 1 000, so 2 000 went
        // that no applied report took. The fill of 1 000 past the head is
        // the rest of it.
        let (mut t, mut journal) = moved_table();
        let r = read(77, 21, &[(700, 0, 1_000), (690, 1, 500), (691, 0, 800)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(
            (out.reported, out.gone, out.errors),
            (vec![], vec![], vec![])
        );
        let filled: Vec<(OrderKey, i64, i64)> = out
            .filled
            .iter()
            .map(|(k, e)| (*k, e.quantity, e.remaining))
            .collect();
        assert_eq!(filled, [((0, 700), 3_000, 0)]);
        assert!(t.entries.is_empty());
        assert_eq!(t.base[&0], (77, 21));
        // A later read of the same head still holds the order: the journal
        // names it, so it does not become an entry again.
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out, Rebased::default());
        assert!(t.entries.is_empty());
    }

    /// The entries of the moved table and the journal's movements, settled
    /// on a read at head 12 that counts `n` filled orders: 700 rests for
    /// 3 000, and 690 and 691 rest too.
    fn counted_table(n: u32) -> (OrderTable, Vec<Move>) {
        let mut t = table(&[(690, 1, 500), (691, 0, 800)]);
        let mut journal = Vec::new();
        let out = submit_on(
            &mut t,
            &logs(&[place_gtc(700, 3_000, 10), new_order(3_000, 11)]),
        );
        journal.extend(out.moves);
        let r = counting(
            read(60, 12, &[(700, 0, 3_000), (690, 1, 500), (691, 0, 800)]),
            n,
        );
        settle_to(&mut t, &mut journal, 0, &r);
        (t, journal)
    }

    /// Spec §1.9 Re-base, the second bullet: an entry the read lacks, with
    /// no report of its leaving, was filled in full when the venue's count
    /// of the client's filled orders is ahead of the one kept at the base by
    /// the entries the applied fills emptied since and by one more for each
    /// such entry. It is handed back as the table held it, for its report.
    #[test]
    fn a_re_base_takes_an_entry_the_read_lacks_as_filled_when_the_venue_counts_it() {
        let (mut t, mut journal) = counted_table(40);
        // A fill empties 690 at 21: applied, so the client counts it.
        let lines = [
            place_by(13, 1, 901, 500, 20),
            fill_of_ours(1, 690, 500, 0, 21),
        ];
        journal.extend(other(&mut t, &logs(&lines)).moves);
        // The read lacks 700 too. The venue counts 42: 690 and one more.
        let r = counting(read(77, 30, &[(691, 0, 800)]), 42);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!((out.gone, out.errors), (vec![], vec![]));
        let filled: Vec<(OrderKey, i64)> = out
            .filled_by_count
            .iter()
            .map(|(k, e)| (*k, e.remaining))
            .collect();
        assert_eq!(filled, [((0, 700), 3_000)]);
        assert_eq!(out.count_ahead, Some(1));
        assert_eq!(remaining(&t.entries), [(691, 800)]);
        assert_eq!(t.counted[&0], (30, 42), "the base keeps the read's count");
        // A placement in flight on the instrument changes nothing of it.
        let (mut t, mut journal) = counted_table(40);
        let r = counting(read(77, 30, &[(690, 1, 500), (691, 0, 800)]), 41);
        let out = rebase(&mut t, &mut journal, 0, &r, true, &[], |_, q| q);
        assert_eq!(out.filled_by_count.len(), 1);
        assert_eq!(t.counted[&0], (30, 41));
        // Two entries the read lacks, and a count ahead by two: both.
        let (mut t, mut journal) = counted_table(40);
        let r = counting(read(77, 30, &[(691, 0, 800)]), 42);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        let filled: Vec<OrderKey> = out.filled_by_count.iter().map(|(k, _)| *k).collect();
        assert_eq!(filled, [(0, 690), (0, 700)]);
        assert!(out.gone.is_empty());
    }

    /// The same read with a count that is not ahead by the entries it lacks:
    /// the entry goes with no event, as before. So does it with no count in
    /// the read, and with a count kept at another head than the base's.
    #[test]
    fn a_re_base_drops_an_entry_the_read_lacks_when_the_count_does_not_say_filled() {
        let lacking = |n| counting(read(77, 30, &[(690, 1, 500), (691, 0, 800)]), n);
        // (the count kept at the base, the read, open placement)
        for (label, kept, r, open) in [
            ("not ahead", 40, lacking(40), false),
            ("ahead by two for one entry", 40, lacking(42), false),
            ("behind", 40, lacking(39), false),
            ("ahead by two, a placement in flight", 40, lacking(42), true),
            (
                "no count in the read",
                40,
                read(77, 30, &[(690, 1, 500), (691, 0, 800)]),
                false,
            ),
        ] {
            let (mut t, mut journal) = counted_table(kept);
            let out = rebase(&mut t, &mut journal, 0, &r, open, &[], |_, q| q);
            assert!(out.filled_by_count.is_empty(), "{label}");
            let gone: Vec<OrderKey> = out.gone.iter().map(|(k, _)| *k).collect();
            assert_eq!(gone, [(0, 700)], "{label}");
            // The count kept is the read's own: nothing of it waits for
            // the read after.
            let kept_after = r.filled.map(|n| (30, n));
            assert_eq!(t.counted.get(&0), kept_after.as_ref(), "{label}");
        }
        // A count kept at a head that is not the base's says nothing.
        let (mut t, mut journal) = counted_table(40);
        t.counted.insert(0, (11, 40));
        let out = rebase(&mut t, &mut journal, 0, &lacking(41), false, &[], |_, q| q);
        assert_eq!(out.count_ahead, None);
        assert_eq!(out.gone.len(), 1);
        // Two entries the read lacks, and a count ahead by one: neither.
        let (mut t, mut journal) = counted_table(40);
        let r = counting(read(77, 30, &[(691, 0, 800)]), 41);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert!(out.filled_by_count.is_empty());
        assert_eq!(out.gone.len(), 2);
        assert_eq!(out.count_ahead, Some(1));
    }

    /// Spec §1.9 Re-base, the second bullet: with the old order of an open
    /// replace among the entries the read lacks, the count is not read for
    /// the entries that go, since it may be that order's. What it is ahead
    /// by, up to the number of such orders, is kept for the read after:
    /// there the order, its replace failed, goes as filled.
    #[test]
    fn a_count_ahead_beside_the_old_order_of_an_open_replace_is_kept_for_that_order() {
        // 700 is the old order of an open replace. The read lacks it and
        // 690, and the venue counts one order more.
        let (mut t, mut journal) = counted_table(40);
        let r = counting(read(77, 30, &[(691, 0, 800)]), 41);
        let out = rebase(&mut t, &mut journal, 0, &r, true, &[(0, 700)], |_, q| q);
        assert!(out.filled_by_count.is_empty());
        let gone: Vec<OrderKey> = out.gone.iter().map(|(k, _)| *k).collect();
        assert_eq!(gone, [(0, 690)]);
        assert_eq!(remaining(&t.entries), [(691, 800), (700, 3_000)]);
        assert_eq!(t.counted[&0], (30, 40), "one of the count is kept for 700");
        // Its replace failed. The next read lacks 700 still: filled.
        let r = counting(read(99, 40, &[(691, 0, 800)]), 41);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        let filled: Vec<OrderKey> = out.filled_by_count.iter().map(|(k, _)| *k).collect();
        assert_eq!(filled, [(0, 700)]);
        assert_eq!(t.counted[&0], (40, 41));
        // The read's count -> the count kept: nothing of a count that is not
        // ahead, and no more than one per such order.
        for (n, kept) in [(40, 40), (41, 40), (42, 41), (39, 39)] {
            let (mut t, mut journal) = counted_table(40);
            let r = counting(read(77, 30, &[(690, 1, 500), (691, 0, 800)]), n);
            let out = rebase(&mut t, &mut journal, 0, &r, true, &[(0, 700)], |_, q| q);
            assert!(out.gone.is_empty() && out.filled_by_count.is_empty());
            assert_eq!(t.counted[&0], (30, kept), "{n}");
        }
    }

    /// Spec §1.9 Settle: a read that agrees with the table settles with its
    /// own count kept, whatever the count kept before; how far it was ahead
    /// is returned for the one `info` line, a count behind as `-1` mod 2³².
    #[test]
    fn a_read_settled_equal_keeps_its_count_and_returns_how_far_it_was_ahead() {
        let orders = [(700, 0, 3_000), (690, 1, 500), (691, 0, 800)];
        for (n, ahead) in [(41, 1), (40, 0), (39, u32::MAX)] {
            let (mut t, mut journal) = counted_table(40);
            let r = counting(read(90, 20, &orders), n);
            assert_eq!(settle_agreed(&mut t, &mut journal, 0, &r), Some(ahead));
            assert_eq!(t.counted[&0], (20, n));
            assert_eq!(t.base[&0], (90, 20));
        }
        assert_eq!(u32::MAX.cast_signed(), -1);
    }

    /// Spec §1.8: the venue's count for an instrument is the header's plus
    /// its row's; none while the client has an orders row elsewhere.
    #[test]
    fn the_count_of_filled_orders_needs_the_wallet_s_rows_on_one_instrument() {
        assert_eq!(filled_count(&[(0, 7)], 0, 6_248, 1), Some(6_249));
        assert_eq!(filled_count(&[], 0, 6_248, 0), Some(6_248));
        assert_eq!(filled_count(&[(0, 7), (2, 1)], 0, 6_248, 1), None);
        assert_eq!(filled_count(&[(2, 1)], 0, 6_248, 0), None);
        assert_eq!(filled_count(&[(0, 7)], 0, u32::MAX, 2), Some(1));
    }

    /// An entry a re-base takes off as filled (the difference left nothing)
    /// is in the journal as the last of its fills past the head left it:
    /// the table as of a head restores it, and the count of the entries the
    /// applied fills emptied holds it once the venue's does.
    #[test]
    fn an_entry_a_re_base_takes_off_as_filled_is_journaled_as_its_last_fill_left_it() {
        let (mut t, mut journal) = moved_table();
        let r = counting(
            read(77, 21, &[(700, 0, 1_000), (690, 1, 500), (691, 0, 800)]),
            40,
        );
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out.filled.len(), 1);
        assert_eq!(
            remaining(&as_of(&t, &journal, 0, 21)),
            [(690, 500), (691, 800), (700, 1_000)],
            "as the read holds it"
        );
        assert!(remaining(&as_of(&t, &journal, 0, 22))
            .iter()
            .all(|(id, _)| *id != 700));
        // Past the fills, the venue counts 700 and 690 (filled at 31): 42.
        // The client counts both, so the count is ahead by nothing.
        let r = counting(read(90, 42, &[]), 42);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!(out.count_ahead, Some(0));
    }

    /// A read and a table that cannot both be right: `remaining` would fall
    /// below nothing. The entry is left as it is, with one error.
    #[test]
    fn a_re_base_that_would_leave_less_than_nothing_of_an_entry_is_an_error() {
        // As of head 21: 3 000 of 700; the read says 900, so 2 100 went. The
        // fill of 1 000 past the head leaves 2 000, and 2 000 − 2 100 < 0.
        let (mut t, mut journal) = moved_table();
        let r = read(77, 21, &[(700, 0, 900), (690, 1, 500), (691, 0, 800)]);
        let out = rebase(&mut t, &mut journal, 0, &r, false, &[], |_, q| q);
        assert_eq!((out.reported, out.errors.len()), (vec![], 1));
        assert!(out.filled.is_empty());
        assert!(out.errors[0].contains("0-700"), "{}", out.errors[0]);
        assert_eq!(remaining(&t.entries), [(700, 2_000)]);
    }

    /// The table and its journal after: our mass cancel is applied first,
    /// its line of order 701 (`seq_no` 23) leaving `left` and naming no
    /// entry; then the submit that placed 701: `P` 3 000 (`seq_no` 10), `N`
    /// 3 000 (`seq_no` 12).
    fn held_then_submitted(left: i64) -> (OrderTable, Vec<Move>) {
        let mut t = OrderTable::default();
        let mass = mass_of_700_and_701(left);
        let held = apply(
            &mut t,
            Some(C),
            Role::Cancel,
            &mass,
            None,
            PROGRAM_ID,
            &ctxs(),
        );
        assert_eq!(held.moves, [], "a held line moves no entry");
        let submit = logs(&[place_gtc(701, 3_000, 10), new_order(3_000, 12)]);
        let journal = submit_on(&mut t, &submit).moves;
        assert!(t.entries.is_empty(), "left {left}: no entry");
        (t, journal)
    }

    /// Spec §1.9 Apply, for the table as of a head: an order a held line
    /// took out at its submit is an entry `{P.side, P.price, P.qty, N.qty}`
    /// from `N.seq_no` to the held line's `seq_no`, whether that line left
    /// as much as `N` or less. The table itself holds no entry.
    #[test]
    fn a_held_order_its_submit_took_out_is_an_entry_as_of_a_head_from_its_n_to_its_line() {
        let rested = Entry {
            side: 0,
            price: PRICE,
            quantity: 3_000,
            remaining: 3_000,
        };
        for left in [3_000, 1_200] {
            let (t, journal) = held_then_submitted(left);
            let at = |head| as_of(&t, &journal, 0, head);
            for head in [0, 12] {
                assert_eq!(at(head), BTreeMap::new(), "left {left}, head {head}");
            }
            for head in [13, 23] {
                let between = BTreeMap::from([((0, 701), rested)]);
                assert_eq!(at(head), between, "left {left}, head {head}");
            }
            assert_eq!(at(24), BTreeMap::new(), "left {left}: past its line");
        }
    }

    /// The held line left less than `N`: the fill between reached the node
    /// by the report at the submit's apply. A read between that holds the
    /// order with what was left differs from the table as of its head, and
    /// the re-base on it has no entry to move: nothing is reported, made or
    /// dropped, and the reads after it agree.
    #[test]
    fn a_read_between_of_a_held_order_filled_before_its_line_re_bases_onto_no_entry() {
        let (mut t, mut journal) = held_then_submitted(1_200);
        let between = read(77, 15, &[(701, 0, 1_200)]);
        assert!(!agrees(&as_of(&t, &journal, 0, 15), 0, &between));
        let out = rebase(&mut t, &mut journal, 0, &between, false, &[], |_, q| q);
        assert_eq!(out, Rebased::default());
        assert!(t.entries.is_empty());
        assert_eq!(t.base[&0], (77, 15));
        let later = read(78, 20, &[(701, 0, 1_200)]);
        assert!(agrees(&as_of(&t, &journal, 0, 20), 0, &later));
        assert!(agrees(&as_of(&t, &journal, 0, 24), 0, &read(79, 24, &[])));
    }

    /// A cancel or a mass cancel of the ledger: each tag-13 or tag-17 line
    /// names the order it cancels, an entry or not (the caller holds the
    /// cache's order for the second). `c` is not needed for it.
    #[test]
    fn a_cancel_of_the_ledger_cancels_each_order_its_lines_name() {
        let mut entries = table(&[(700, 0, 1)]);
        let single = logs(&[cancel(C, 701, 1, 20)]);
        assert_eq!(other(&mut entries, &single), Applied::default());
        let out = apply(
            &mut entries,
            None,
            Role::Cancel,
            &single,
            None,
            PROGRAM_ID,
            &ctxs(),
        );
        // 701 is no entry: the line's order, and what it left of it.
        assert_eq!(shown(&out), ["NoEntryCanceled 0-701 1"]);
        assert_eq!(order_ids(&entries), [700]);

        let mass = logs(&[
            mass_head(C, 21),
            mass_cancel(700, 1, 22),
            mass_cancel(702, 1, 23),
        ]);
        let out = apply(
            &mut entries,
            None,
            Role::Cancel,
            &mass,
            None,
            PROGRAM_ID,
            &ctxs(),
        );
        assert_eq!(
            shown(&out),
            ["EntryCanceled 0-700", "NoEntryCanceled 0-702 1"]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert!(entries.entries.is_empty());
    }

    /// Our mass cancel of instrument 0 that took orders 700 and 701 off,
    /// the second with `left_701` of it left.
    fn mass_of_700_and_701(left_701: i64) -> Vec<String> {
        logs(&[
            mass_head(C, 21),
            mass_cancel(700, 1, 22),
            mass_cancel(701, left_701, 23),
        ])
    }

    /// A mass cancel of the ledger applied before the submit of an order it
    /// took off (the two are confirmed by separate polls): its line names no
    /// entry. The submit, applied after it, is accepted, filled by its own
    /// lines and canceled, and makes no entry.
    #[test]
    fn a_cancel_of_the_ledger_applied_before_a_submit_cancels_its_order_when_applied() {
        let mut entries = table(&[(700, 0, 1)]);
        let out = apply(
            &mut entries,
            Some(C),
            Role::Cancel,
            &mass_of_700_and_701(2_000),
            None,
            PROGRAM_ID,
            &ctxs(),
        );
        assert_eq!(
            shown(&out),
            ["EntryCanceled 0-700", "NoEntryCanceled 0-701 2000"]
        );
        // Held, with what its line says was left of it.
        assert_eq!(entries.canceled, BTreeMap::from([((0, 701), (2_000, 23))]));

        let out = submit_on(
            &mut entries,
            &logs(&[
                place_gtc(701, 3_000, 10),
                fill(13, 690, 1_000, 76_000_000_000, 11),
                new_order(2_000, 12),
                fees(5, 13),
            ]),
        );
        assert_eq!(
            shown(&out),
            [
                "Accepted 0-701",
                "Filled 0-701 0-11 0.000001000 76.000000000 0.00000500 USDC",
                "Canceled 0-701",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        // No entry, and the order is no longer held as canceled.
        assert_eq!(entries, OrderTable::default());
    }

    /// The same two transactions applied in the order they landed: the
    /// submit makes an entry and the mass cancel's line takes it off. No
    /// order is held as canceled ahead of its submit.
    #[test]
    fn a_submit_applied_before_the_cancel_of_the_ledger_is_canceled_as_an_entry() {
        let mut entries = table(&[(700, 0, 1)]);
        let out = submit_on(
            &mut entries,
            &logs(&[place_gtc(701, 3_000, 10), new_order(3_000, 11)]),
        );
        assert_eq!(shown(&out), ["Accepted 0-701"]);
        assert_eq!(order_ids(&entries), [700, 701]);

        let out = apply(
            &mut entries,
            Some(C),
            Role::Cancel,
            &mass_of_700_and_701(3_000),
            None,
            PROGRAM_ID,
            &ctxs(),
        );
        assert_eq!(shown(&out), ["EntryCanceled 0-700", "EntryCanceled 0-701"]);
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert_eq!(entries, OrderTable::default());
    }

    /// An order held as canceled ahead of its submit goes with the submit
    /// whose place report carries its id, whatever that submit's row; the
    /// submit of another order leaves it.
    #[test]
    fn an_order_canceled_ahead_of_its_submit_goes_with_the_submit_that_carries_its_id() {
        let canceled_701 = || OrderTable {
            canceled: BTreeMap::from([((0, 701), (3_000, 23))]),
            ..Default::default()
        };
        let mut entries = canceled_701();
        let out = submit_on(
            &mut entries,
            &logs(&[place_gtc(702, 3_000, 10), new_order(3_000, 11)]),
        );
        assert_eq!(shown(&out), ["Accepted 0-702"]);
        assert_eq!(order_ids(&entries), [702]);
        assert_eq!(entries.canceled, BTreeMap::from([((0, 701), (3_000, 23))]));

        let rows = [
            // The anomaly row: accepted, no terminal effect.
            (truncated(&[place_gtc(701, 3_000, 10)]), vec!["Accepted"]),
            // An IOC that traded nothing: its own row's cancel.
            (logs(&[place(701, 3_000, 10)]), vec!["Accepted", "Canceled"]),
        ];
        for (lines, expected) in rows {
            let mut entries = canceled_701();
            let out = submit_on(&mut entries, &lines);
            assert_eq!(kinds(&out), expected);
            assert_eq!(out.moves, [], "no `N`: nothing rested");
            assert_eq!(entries, OrderTable::default());
        }
    }

    /// Spec §1.5, §1.9 Apply: a transaction that is no submit and not whole
    /// reads its lines before the cut (our cancel line takes entry 690 off)
    /// and is an anomaly naming the cut; cut after the venue's invocation
    /// closed it is whole, and no anomaly. Null logs: no line is read.
    #[test]
    fn a_transaction_not_whole_reads_its_lines_before_the_cut_and_null_logs_none() {
        let line = [cancel(C, 690, 1, 20)];
        let mut whole = logs(&line);
        whole.push(LOG_TRUNCATED.to_string());
        for role in [Role::Other, Role::Cancel] {
            for (lines, count, anomaly) in [
                (
                    truncated(&line),
                    Some(1),
                    Some("1 of 1 venue invocations do not close"),
                ),
                (
                    truncated(&line),
                    None,
                    Some("its venue instructions are not counted"),
                ),
                (whole.clone(), Some(1), None),
            ] {
                let mut entries = table(&[(690, 0, 1)]);
                let out = apply(
                    &mut entries,
                    Some(C),
                    role.clone(),
                    &lines,
                    count,
                    PROGRAM_ID,
                    &ctxs(),
                );
                assert_eq!(kinds(&out), ["EntryCanceled"], "{role:?} {count:?}");
                match (out.anomaly, anomaly) {
                    (Some(got), Some(want)) => assert!(got.contains(want), "{got}"),
                    (got, want) => assert_eq!(got.as_deref(), want),
                }
                assert_eq!(order_ids(&entries), Vec::<i64>::new());
            }

            let mut entries = table(&[(690, 0, 1)]);
            let before = entries.clone();
            let out = apply(
                &mut entries,
                Some(C),
                role.clone(),
                &[],
                None,
                PROGRAM_ID,
                &ctxs(),
            );
            assert_eq!(out.effects, vec![], "{role:?}");
            let reason = out.anomaly.expect("an anomaly");
            assert!(reason.contains("no log messages"), "{reason}");
            assert_eq!(entries, before);
        }
    }

    // ── A replace of the ledger (spec §1.9 Apply, the replace rows) ─────

    /// Tag 10 of a replace's quote: our new order `order_id` on `side`, `qty`
    /// at `price`, `ioc = 0`.
    fn quote(order_id: i64, side: u8, qty: i64, price: i64, seq_no: i64) -> String {
        line(&SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            side,
            client_id: ClientId(C),
            order_id,
            qty,
            price,
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 13 of a replace: the take-off of our order `order_id` on `side`
    /// of instrument 0, which left `qty` of it.
    fn take_off(order_id: i64, side: u8, qty: i64, seq_no: i64) -> String {
        line(&SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            side,
            client_id: ClientId(C),
            instr_id: InstrId(0),
            order_id,
            qty,
            seq_no,
            ..Default::default()
        })
    }

    /// Tag 12 on `side`: `qty` of the quote before it rests.
    fn rests(side: u8, qty: i64, seq_no: i64) -> String {
        line(&SpotNewOrderReport {
            tag: log_type::SPOT_NEW_ORDER,
            side,
            qty,
            seq_no,
            ..Default::default()
        })
    }

    /// `logs` applied as our replace of instrument 0's orders `olds`, in
    /// quote order.
    fn replace_on(table: &mut OrderTable, olds: &[i64], logs: &[String]) -> Applied {
        let role = Role::Replace(olds.iter().map(|o| (0, *o)).collect());
        apply(table, Some(C), role, logs, None, PROGRAM_ID, &ctxs())
    }

    /// The log lines of a whole `getTransaction` reply.
    fn reply_logs(reply: &str) -> Vec<String> {
        let v: serde_json::Value = serde_json::from_str(reply).expect("reply json");
        assert!(v["result"]["meta"]["err"].is_null());
        v["result"]["meta"]["logMessages"]
            .as_array()
            .expect("logMessages")
            .iter()
            .map(|l| l.as_str().expect("log line").to_string())
            .collect()
    }

    /// An entry of instrument 0 resting whole: `(order_id, side, qty,
    /// price)`.
    fn whole_entry((order_id, side, qty, price): (i64, u8, i64, i64)) -> (OrderKey, Entry) {
        let entry = Entry {
            side,
            price,
            quantity: qty,
            remaining: qty,
        };
        ((0, order_id), entry)
    }

    /// Spec §1.9 Apply, the replace rows, on the replies of the mainnet runs
    /// of 2026-12-11 (`tests/fixtures/mainnet_tx/`): a bid (run 1, run 3b at
    /// a post-only price the venue moved to the best bid, run 8 at a size
    /// that locks the whole balance), an ask as quote 0 and a bid as quote 1
    /// (run 2: the take-off lines in quote order, the place groups bids
    /// first), two bids (run 2b: the groups in quote order), and a bid that
    /// crosses and fills whole against the pool (run 10: 13, 10, 11, 15, no
    /// 12). Each old entry goes; each member moves to the order of the group
    /// of its side, at the price and of the quantity its lines carry; a
    /// quote that rests becomes an entry. No cancel, no anomaly.
    #[test]
    fn the_mainnet_replaces_move_each_member_to_the_order_its_group_places() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mainnet_tx/");
        let runs = [
            (
                "5BVEwCi2HXyQJCiuL92fRywR3LRVdnAPtXByBumSDSjTu2uE2zMMR8TeiMHCjNJfgN1xGDqUufaYmxHhrn2FxGJz",
                vec![(171_371_209, 0, 20_000_000, 54_405_000_000)],
                vec!["Replaced 0-171371209 0-171371409 20000000 53830000000"],
                vec![(171_371_409, 0, 20_000_000, 53_830_000_000)],
            ),
            (
                "2RrjAbzf2TF2rgeKj9YqjE3uTqh1kT1u91YndWYvSiTstuNE6ikLESf6hJtfxWUmR4H1yS9aWrwwD8tu6tMJhqFL",
                vec![
                    (171_371_563, 1, 20_000_000, 60_160_000_000),
                    (171_371_409, 0, 20_000_000, 53_830_000_000),
                ],
                vec![
                    "Replaced 0-171371409 0-171371667 20000000 53255000000",
                    "Replaced 0-171371563 0-171371668 20000000 60765000000",
                ],
                vec![
                    (171_371_667, 0, 20_000_000, 53_255_000_000),
                    (171_371_668, 1, 20_000_000, 60_765_000_000),
                ],
            ),
            (
                "2VhnWK4ehgLCVnqHmLaqeWdBLv5zqn8QE4eaRohkTepcL1wKQdCdrSh1qsMFgf2fpoK2zkCD6NjmbyzNPsyzAuQ8",
                vec![
                    (171_371_885, 0, 20_000_000, 52_900_000_000),
                    (171_371_886, 0, 20_000_000, 53_600_000_000),
                ],
                vec![
                    "Replaced 0-171371885 0-171371971 20000000 53300000000",
                    "Replaced 0-171371886 0-171371972 20000000 52600000000",
                ],
                vec![
                    (171_371_971, 0, 20_000_000, 53_300_000_000),
                    (171_371_972, 0, 20_000_000, 52_600_000_000),
                ],
            ),
            (
                "27LxHpK3k6TPjR8e8dfCCg4DU9NCHSW6jBXLHa2iKmXgkjsJX23oHn7CkuesPZCsBuM3SESGQbJp8ASCQ1PzTUFs",
                vec![(171_372_088, 0, 20_000_000, 52_750_000_000)],
                vec!["Replaced 0-171372088 0-171372654 20000000 57265000000"],
                vec![(171_372_654, 0, 20_000_000, 57_265_000_000)],
            ),
            (
                "3YRP799yS73FFxW2Ma8CYm9MeKmqin1CjUpEdygWmyzYHdVjxWCUMrNe3yXbnpN5NwSX4jAZjSw4anvU856XCt3t",
                vec![(171_374_085, 0, 1_850_000_000, 54_415_000_000)],
                vec!["Replaced 0-171374085 0-171374086 1850000000 54000000000"],
                vec![(171_374_086, 0, 1_850_000_000, 54_000_000_000)],
            ),
            (
                "2DxHYGj7BTPNZC8UFFCPG8wkVaCzBFTWjsU7ztKqtcuxBxtxNX2DbYA7av3nUgN9JpNF6ufuNvCMMuWJx119Msq2",
                vec![(171_371_971, 0, 20_000_000, 53_300_000_000)],
                vec![
                    "Replaced 0-171371971 0-171373202 20000000 57400000000",
                    "Filled 0-171373202 0-521027736 0.020000000 57.275650000 0.00010500 USDC",
                ],
                vec![],
            ),
        ];
        for (signature, before, effects, after) in runs {
            let reply = std::fs::read_to_string(format!("{dir}{signature}.json")).expect("fixture");
            let mut t = OrderTable {
                entries: before.iter().copied().map(whole_entry).collect(),
                ..Default::default()
            };
            let olds: Vec<i64> = before.iter().map(|o| o.0).collect();
            let out = replace_on(&mut t, &olds, &reply_logs(&reply));
            assert_eq!(shown(&out), effects, "{signature}");
            assert_eq!((&out.anomaly, &out.errors), (&None, &vec![]), "{signature}");
            let entries: BTreeMap<OrderKey, Entry> =
                after.iter().copied().map(whole_entry).collect();
            assert_eq!(t.entries, entries, "{signature}");
            let gone = out
                .moves
                .iter()
                .filter(|m| matches!(m.moved, Moved::Gone(_)))
                .map(|m| m.key.1);
            assert_eq!(
                gone.collect::<Vec<_>>(),
                olds,
                "{signature}: in quote order"
            );
            let made = out.moves.iter().filter(|m| m.moved == Moved::Made);
            assert_eq!(made.count(), after.len(), "{signature}");
        }
    }

    /// The pairing rule for more than two quotes of mixed sides: the place
    /// groups come bids first, then asks, each side in quote order. Quotes
    /// ask 700, bid 701, ask 702: groups bid (701's), ask (700's), ask
    /// (702's). A group whose side is not its member's is the anomaly row.
    #[test]
    fn a_replace_pairs_its_place_groups_bids_first_then_asks_each_in_quote_order() {
        let mut t = OrderTable {
            entries: [(700, 1, 10, 80), (701, 0, 20, 70), (702, 1, 30, 81)]
                .into_iter()
                .map(whole_entry)
                .collect(),
            ..Default::default()
        };
        let lines = logs(&[
            take_off(700, 1, 10, 20),
            take_off(701, 0, 20, 21),
            take_off(702, 1, 30, 22),
            quote(811, 0, 21, 71, 23),
            rests(0, 21, 24),
            quote(810, 1, 11, 82, 25),
            rests(1, 11, 26),
            quote(812, 1, 31, 83, 27),
            rests(1, 31, 28),
        ]);
        let out = replace_on(&mut t, &[700, 701, 702], &lines);
        assert_eq!(
            shown(&out),
            [
                "Replaced 0-701 0-811 21 71",
                "Replaced 0-700 0-810 11 82",
                "Replaced 0-702 0-812 31 83",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert_eq!(order_ids(&t), [810, 811, 812]);
    }

    /// Spec §1.9 Table, an entry's `quantity`: the new order carries what
    /// its old order filled, `carried = quantity − C.qty`. Entry 700: 3 000,
    /// of which 1 000 filled by an applied fill. Its take-off line leaves
    /// 2 000: the order's whole quantity is 1 000 + `P.qty`. Leaves 1 500 (a
    /// fill of 500 no feeder applied came first): the old entry's report as
    /// an open order with 1 500 left, before the `Replaced`, and 1 500 +
    /// `P.qty`. Leaves 2 001: one error. What a settle undoes is the entry as
    /// the table held it.
    #[test]
    fn a_replaced_order_carries_what_its_old_order_filled() {
        let was = Entry {
            side: 0,
            price: 76_000_000_000,
            quantity: 3_000,
            remaining: 2_000,
        };
        for (left, effects, quantity, errors) in [
            (
                2_000,
                vec!["Replaced 0-700 0-800 3500 77500000000"],
                3_500,
                0,
            ),
            (
                1_500,
                vec![
                    "TakenOffShort 0-700 1500",
                    "Replaced 0-700 0-800 4000 77500000000",
                ],
                4_000,
                0,
            ),
            (
                2_001,
                vec!["Replaced 0-700 0-800 3499 77500000000"],
                3_499,
                1,
            ),
        ] {
            let mut t = OrderTable {
                entries: BTreeMap::from([((0, 700), was)]),
                ..Default::default()
            };
            let lines = logs(&[
                take_off(700, 0, left, 20),
                quote(800, 0, 2_500, PRICE, 21),
                rests(0, 2_500, 22),
            ]);
            let out = replace_on(&mut t, &[700], &lines);
            assert_eq!(shown(&out), effects, "left {left}");
            assert_eq!(out.errors.len(), errors, "left {left}: {:?}", out.errors);
            assert_eq!(out.anomaly, None);
            if let Effect::TakenOffShort(_, reported) = &out.effects[0] {
                assert_eq!(
                    *reported,
                    Entry {
                        remaining: left,
                        ..was
                    }
                );
            }
            let made = Entry {
                side: 0,
                price: PRICE,
                quantity,
                remaining: 2_500,
            };
            assert_eq!(t.entries, BTreeMap::from([((0, 800), made)]), "left {left}");
            let moves = [
                Move {
                    seq_no: 20,
                    key: (0, 700),
                    moved: Moved::Gone(was),
                },
                Move {
                    seq_no: 22,
                    key: (0, 800),
                    moved: Moved::Made,
                },
            ];
            assert_eq!(out.moves, moves, "left {left}");
        }
    }

    /// A quote that crosses: the tag-11 lines of its group are its taker
    /// fills, under its new order, and the tag-15 fees of its group ride its
    /// last fill. The other member's group has none.
    #[test]
    fn a_crossing_quote_s_fills_and_fees_are_its_own_group_s() {
        let mut t = table(&[(700, 0, 3_000), (701, 1, 2_000)]);
        let lines = logs(&[
            take_off(700, 0, 3_000, 20),
            take_off(701, 1, 2_000, 21),
            quote(800, 0, 3_000, PRICE, 22),
            fill(13, 690, 1_000, 76_000_000_000, 23),
            fill(0, 0, 500, 76_100_000_000, 24),
            fees(7, 25),
            rests(0, 1_500, 26),
            quote(801, 1, 2_000, PRICE + 1_000_000_000, 27),
            rests(1, 2_000, 28),
        ]);
        let out = replace_on(&mut t, &[700, 701], &lines);
        assert_eq!(
            shown(&out),
            [
                "Replaced 0-700 0-800 3000 77500000000",
                "Filled 0-800 0-23 0.000001000 76.000000000 0.00000000 USDC",
                "Filled 0-800 0-24 0.000000500 76.100000000 0.00000700 USDC",
                "Replaced 0-701 0-801 2000 78500000000",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        let remaining: Vec<(i64, i64, i64)> = t
            .entries
            .iter()
            .map(|(k, e)| (k.1, e.quantity, e.remaining))
            .collect();
        assert_eq!(remaining, [(800, 3_000, 1_500), (801, 2_000, 2_000)]);
    }

    /// An own match: a quote that crosses our own resting ask 690. Its line
    /// is the quote's taker fill and the entry's maker fill (Apply, the
    /// fourth row), in that order.
    #[test]
    fn a_replace_s_quote_matched_against_an_own_entry_fills_both() {
        let mut t = table(&[(700, 0, 3_000), (690, 1, 1_000)]);
        let lines = logs(&[
            take_off(700, 0, 3_000, 20),
            quote(800, 0, 3_000, PRICE, 21),
            fill_of_ours(1, 690, 1_000, 9, 22),
            rests(0, 2_000, 23),
        ]);
        let out = replace_on(&mut t, &[700], &lines);
        assert_eq!(
            shown(&out),
            [
                "Replaced 0-700 0-800 3000 77500000000",
                "Filled 0-800 0-22 0.000001000 76.000000000 0.00000000 USDC",
                "EntryFilled 0-690 0-22-M 0.000001000 76.000000000 -0.00000900 USDC",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert_eq!(order_ids(&t), [800]);
    }

    /// Spec §1.9 Apply, the replace rows: a cancel of the ledger applied
    /// before the replace took the new order off (held). The member moves to
    /// it, its fills follow, then its `OrderCanceled`, or the order's
    /// `CANCELED` report when the held line left less than `N` did. No
    /// entry; as of a head between its `N` and the held line it rested.
    #[test]
    fn a_held_new_order_is_canceled_after_its_fills_and_makes_no_entry() {
        let filled = "Filled 0-800 0-22 0.000001000 76.000000000 0.00000000 USDC";
        for (left, last, errors) in [
            (2_000, "Canceled 0-800", 0),
            (1_200, "CanceledShort 0-800 1200", 0),
            (2_001, "Canceled 0-800", 1),
        ] {
            let mut t = table(&[(700, 0, 3_000)]);
            t.canceled.insert((0, 800), (left, 40));
            let lines = logs(&[
                take_off(700, 0, 3_000, 20),
                quote(800, 0, 3_000, PRICE, 21),
                fill(13, 690, 1_000, 76_000_000_000, 22),
                rests(0, 2_000, 23),
            ]);
            let out = replace_on(&mut t, &[700], &lines);
            assert_eq!(
                shown(&out),
                ["Replaced 0-700 0-800 3000 77500000000", filled, last],
                "left {left}"
            );
            assert_eq!(out.errors.len(), errors, "left {left}: {:?}", out.errors);
            assert_eq!(out.anomaly, None);
            assert_eq!(t, OrderTable::default(), "left {left}");
            let rested = Entry {
                side: 0,
                price: PRICE,
                quantity: 3_000,
                remaining: 2_000,
            };
            if let Effect::CanceledShort(_, reported) = &out.effects[2] {
                assert_eq!(
                    *reported,
                    Entry {
                        remaining: left,
                        ..rested
                    }
                );
            }
            let moved: Vec<(i64, i64, Moved)> = out
                .moves
                .iter()
                .map(|m| (m.seq_no, m.key.1, m.moved))
                .collect();
            let was = table(&[(700, 0, 3_000)]).entries[&(0, 700)];
            assert_eq!(
                moved,
                [
                    (20, 700, Moved::Gone(was)),
                    (23, 800, Moved::Made),
                    (40, 800, Moved::Gone(rested)),
                ]
            );
        }
    }

    /// Spec §1.9 Apply, the replace's anomaly row, cause by cause, on a bid
    /// 700 (3 000) and an ask 701 (2 000) replaced by 800 and 801. Null
    /// logs: no line is read. Any other cause: each take-off line read takes
    /// its entry off, each member with its group moves to its new order
    /// (`Replaced`) with the fills the mapping converts, and no entry is
    /// made. A group whose side is not its member's is no member's.
    #[test]
    fn each_anomaly_cause_retains_the_replace_and_moves_what_its_lines_read() {
        let c0 = take_off(700, 0, 3_000, 20);
        let c1 = take_off(701, 1, 2_000, 21);
        let p0 = quote(800, 0, 3_000, PRICE, 22);
        let n0 = rests(0, 3_000, 23);
        let p1 = quote(801, 1, 2_000, PRICE, 24);
        let n1 = rests(1, 2_000, 25);
        let r0 = "Replaced 0-700 0-800 3000 77500000000";
        let r1 = "Replaced 0-701 0-801 2000 77500000000";
        let ioc = line(&SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            ioc: 1,
            side: 1,
            client_id: ClientId(C),
            order_id: 801,
            qty: 2_000,
            price: PRICE,
            seq_no: 24,
            ..Default::default()
        });
        let no_price = fill(13, 690, 1_000, i64::MIN, 30);
        let both = || table(&[(700, 0, 3_000), (701, 1, 2_000)]);
        let cases = vec![
            (
                "null logs",
                both(),
                vec![],
                vec![],
                "no log messages",
                vec![700, 701],
            ),
            (
                "no take-off of 701",
                both(),
                logs(&[c0.clone(), p0.clone(), n0.clone(), p1.clone(), n1.clone()]),
                vec![r0, "Replaced 0-701 0-801 2000 77500000000"],
                "no take-off line of 0-701",
                vec![701],
            ),
            (
                "a take-off naming no entry",
                table(&[(700, 0, 3_000)]),
                logs(&[
                    c0.clone(),
                    c1.clone(),
                    p0.clone(),
                    n0.clone(),
                    p1.clone(),
                    n1.clone(),
                ]),
                vec![r0, r1],
                "names no entry",
                vec![],
            ),
            (
                "one place line for two quotes",
                both(),
                logs(&[c0.clone(), c1.clone(), p0.clone(), n0.clone()]),
                vec![r0],
                "1 SpotPlaceOrder line(s) for 2 quotes",
                vec![],
            ),
            (
                "ioc",
                both(),
                logs(&[
                    c0.clone(),
                    c1.clone(),
                    p0.clone(),
                    n0.clone(),
                    ioc,
                    n1.clone(),
                ]),
                vec![r0, r1],
                "ioc",
                vec![],
            ),
            (
                "sides crossed",
                both(),
                logs(&[
                    c0.clone(),
                    c1.clone(),
                    quote(800, 1, 3_000, PRICE, 22),
                    rests(1, 3_000, 23),
                    quote(801, 0, 2_000, PRICE, 24),
                    rests(0, 2_000, 25),
                ]),
                vec![],
                "is not its member's",
                vec![],
            ),
            (
                "an N the quote does not admit",
                both(),
                logs(&[
                    c0.clone(),
                    c1.clone(),
                    p0.clone(),
                    rests(0, 2_999, 23),
                    p1.clone(),
                    n1.clone(),
                ]),
                vec![r0, r1],
                "SpotNewOrder",
                vec![],
            ),
            (
                "no N",
                both(),
                logs(&[c0.clone(), c1.clone(), p0.clone(), p1.clone(), n1.clone()]),
                vec![r0, r1],
                "no SpotNewOrder",
                vec![],
            ),
            (
                "a fill not convertible",
                both(),
                logs(&[
                    c0.clone(),
                    c1.clone(),
                    p0.clone(),
                    no_price,
                    rests(0, 2_000, 31),
                    p1.clone(),
                    n1.clone(),
                ]),
                vec![r0, r1],
                "unmappable SpotFillOrder",
                vec![],
            ),
            (
                "not whole",
                both(),
                truncated(&[c0.clone(), c1.clone(), p0.clone(), n0.clone()]),
                vec![r0],
                "do not close",
                vec![],
            ),
        ];
        for (case, mut t, lines, effects, anomaly, left) in cases {
            let role = Role::Replace(vec![(0, 700), (0, 701)]);
            let out = apply(&mut t, Some(C), role, &lines, Some(1), PROGRAM_ID, &ctxs());
            assert_eq!(shown(&out), effects, "{case}");
            let reason = out.anomaly.unwrap_or_else(|| panic!("{case}: an anomaly"));
            assert!(reason.contains(anomaly), "{case}: {reason}");
            assert_eq!(order_ids(&t), left, "{case}: no entry made");
            assert!(out.moves.iter().all(|m| m.moved != Moved::Made), "{case}");
        }
    }

    /// Spec §1.9 Settle across a replace: as of a head before its take-off
    /// lines the table holds the old orders; between its take-off lines and
    /// a quote's `N`, neither; past the `N`s, the new ones.
    #[test]
    fn the_table_as_of_a_head_undoes_a_replace_s_moves() {
        let mut t = table(&[(700, 0, 3_000), (701, 1, 2_000)]);
        let lines = logs(&[
            take_off(700, 0, 3_000, 20),
            take_off(701, 1, 2_000, 21),
            quote(800, 0, 3_000, PRICE, 22),
            rests(0, 3_000, 23),
            quote(801, 1, 2_000, PRICE, 24),
            rests(1, 2_000, 25),
        ]);
        let journal = replace_on(&mut t, &[700, 701], &lines).moves;
        let at = |head| remaining(&as_of(&t, &journal, 0, head));
        assert_eq!(at(20), [(700, 3_000), (701, 2_000)]);
        assert_eq!(at(21), [(701, 2_000)]);
        assert_eq!(at(22), []);
        assert_eq!(at(24), [(800, 3_000)]);
        assert_eq!(at(26), [(800, 3_000), (801, 2_000)]);
        let agree = |r: &OrderState| agrees(&as_of(&t, &journal, 0, r.head), 0, r);
        assert!(agree(&read(9, 20, &[(700, 0, 3_000), (701, 1, 2_000)])));
        assert!(agree(&read(9, 26, &[(800, 0, 3_000), (801, 1, 2_000)])));
    }

    /// Spec §1.9 Re-base, the deferral: a read made after a replace landed
    /// and before it was applied lacks the old orders and holds the new
    /// ones. While the replace is open, an old order it names stays as it
    /// is, with no error, and a new order is left out (an open placement):
    /// nothing goes. Without the deferral the old entries would go.
    #[test]
    fn a_re_base_keeps_the_old_orders_of_an_open_replace() {
        let r = read(77, 26, &[(800, 0, 3_000), (801, 1, 2_000)]);
        let deferred = [(0, 700), (0, 701)];
        let mut t = table(&[(700, 0, 3_000), (701, 1, 2_000)]);
        let mut journal = Vec::new();
        let out = rebase(&mut t, &mut journal, 0, &r, true, &deferred, |_, q| q);
        let left_out = Rebased {
            left_out: vec![(0, 800), (0, 801)],
            ..Default::default()
        };
        assert_eq!(out, left_out);
        assert_eq!(order_ids(&t), [700, 701]);
        assert_eq!(t.base[&0], (77, 26));
        // Not deferred: they go.
        let mut t = table(&[(700, 0, 3_000), (701, 1, 2_000)]);
        let out = rebase(&mut t, &mut journal, 0, &r, true, &[], |_, q| q);
        assert_eq!(out.gone.len(), 2);
        assert!(t.entries.is_empty());
    }

    /// Mainnet run 11 (`3aTchbLJ…`): two bids replaced together, both
    /// through the best ask. Each quote's fill lines and its one fee line
    /// fall inside its own group: the first member one fill with its fee
    /// (104 raw), the second two fills, its fee (104 raw) on the last.
    /// Neither rests: no entry.
    #[test]
    fn each_crossing_quote_of_mainnet_run_11_takes_its_own_fills_and_fee() {
        let reply = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mainnet_tx/3aTchbLJubpTNWtpwJ2oH5Lku7yZ7mryENTdSuAy8cYJWuXg1tbbjPwNe9ek9bF5xT9Jpn81tmQR32tL5ZD4KDpp.json"
        ));
        let mut t = OrderTable {
            entries: [
                (171_438_716, 0, 20_000_000, 54_375_000_000),
                (171_438_984, 0, 20_000_000, 53_785_000_000),
            ]
            .into_iter()
            .map(whole_entry)
            .collect(),
            ..Default::default()
        };
        let out = replace_on(&mut t, &[171_438_716, 171_438_984], &reply_logs(reply));
        assert_eq!(
            shown(&out),
            [
                "Replaced 0-171438716 0-171438987 20000000 57600000000",
                "Filled 0-171438987 0-521227048 0.020000000 57.223800000 0.00010400 USDC",
                "Replaced 0-171438984 0-171438988 20000000 57610000000",
                "Filled 0-171438988 0-521227051 0.010075902 57.225000000 0.00000000 USDC",
                "Filled 0-171438988 0-521227052 0.009924098 57.224747276 0.00010400 USDC",
            ]
        );
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert!(t.entries.is_empty());
    }

    /// A replace applied after a settle moved `base.head` past its lines
    /// (the read held the new order, which was left out, and not the old,
    /// which the deferral kept): its take-off line, below the head, still
    /// takes the old entry off, its new order becomes the entry, and the
    /// next read agrees: nothing is reported, and nothing twice.
    #[test]
    fn a_replace_applied_after_a_settle_past_its_lines_moves_the_table_once() {
        let mut t = table(&[(700, 0, 3_000)]);
        let mut journal = Vec::new();
        let r = read(77, 26, &[(800, 0, 3_000)]);
        let out = rebase(&mut t, &mut journal, 0, &r, true, &[(0, 700)], |_, q| q);
        assert_eq!(out.left_out, [(0, 800)]);
        assert_eq!((order_ids(&t), t.base[&0]), (vec![700], (77, 26)));

        let lines = logs(&[
            take_off(700, 0, 3_000, 20),
            quote(800, 0, 3_000, PRICE, 21),
            rests(0, 3_000, 22),
        ]);
        let applied = replace_on(&mut t, &[700], &lines);
        assert_eq!(shown(&applied), ["Replaced 0-700 0-800 3000 77500000000"]);
        assert_eq!((applied.anomaly, applied.errors), (None, vec![]));
        assert_eq!(order_ids(&t), [800]);
        journal.extend(applied.moves);
        let next = read(78, 26, &[(800, 0, 3_000)]);
        assert!(agrees(&as_of(&t, &journal, 0, next.head), 0, &next));
        let out = rebase(&mut t, &mut journal, 0, &next, false, &[], |_, q| q);
        assert_eq!(out, Rebased::default());
    }

    /// The deferral keeps an entry the read lacks. An old order of an open
    /// replace that the read holds, for less than the table does, is moved
    /// by the first bullet like any entry: reported, `remaining` the read's.
    #[test]
    fn a_re_base_moves_a_deferred_entry_the_read_holds_for_less() {
        let mut t = table(&[(700, 0, 3_000)]);
        let mut journal = Vec::new();
        let r = read(77, 26, &[(700, 0, 2_000)]);
        let out = rebase(&mut t, &mut journal, 0, &r, true, &[(0, 700)], |_, q| q);
        assert_eq!((out.reported, out.gone), (vec![(0, 700)], vec![]));
        assert_eq!(remaining(&t.entries), [(700, 2_000)]);
        assert_eq!(t.entries[&(0, 700)].quantity, 3_000);
    }

    /// A replace's take-off line is read whatever its `client_id` and its
    /// `seq_no`: here another client's id, below `base.head`.
    #[test]
    fn a_take_off_line_is_read_whatever_its_client_id_and_seq_no() {
        let mut t = table(&[(700, 0, 3_000)]);
        t.base.insert(0, (50, 100));
        let other = line(&SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            client_id: ClientId(13),
            instr_id: InstrId(0),
            order_id: 700,
            qty: 3_000,
            seq_no: 20,
            ..Default::default()
        });
        let lines = logs(&[other, quote(800, 0, 3_000, PRICE, 21), rests(0, 3_000, 22)]);
        let out = replace_on(&mut t, &[700], &lines);
        assert_eq!(shown(&out), ["Replaced 0-700 0-800 3000 77500000000"]);
        assert_eq!((out.anomaly, out.errors), (None, vec![]));
        assert_eq!(order_ids(&t), [800]);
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
