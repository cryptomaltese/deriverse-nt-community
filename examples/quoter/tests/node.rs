//! The quoter inside a `LiveNode`, offline: the Deriverse execution client
//! over the adapter's scripted RPC (`tests/common`, mounted from the root),
//! the venue's quotes and the reference's ticks from scripted data clients
//! registered as `DERIVERSE` and `HYPERLIQUID`, and the quoter with its
//! default seams (`HyperliquidPerp`, `AdmitAll`).
//!
//! NautilusTrader's clock reads real time while the node's timers run on the
//! (paused) tokio clock: the quoter's own time rules cannot be driven here.
//! Each test's config therefore sets every wait and staleness bound far past
//! the test, a zero action gap and warm-up, and an hour-long decision timer:
//! the quoter decides on each venue quote the test pushes, and on nothing
//! else. Expected prices come from the quoter's own `desired_orders`.

#[path = "../../../tests/common/mod.rs"]
mod common;

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use serde_json::{json, Value};
use solana_pubkey::Pubkey;

use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::DataClient;
use nautilus_common::clock::Clock;
use nautilus_common::enums::Environment;
use nautilus_common::factories::{ClientConfig, DataClientFactory};
use nautilus_common::live::runner::get_data_event_sender;
use nautilus_common::messages::data::SubscribeQuotes;
use nautilus_common::messages::DataEvent;
use nautilus_common::msgbus::{self, TypedHandler};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_core::UnixNanos;
use nautilus_live::config::{LiveExecutionEngineConfig, LiveRiskEngineConfig};
use nautilus_live::node::LiveNode;
use nautilus_model::data::{Data, QuoteTick};
use nautilus_model::enums::OrderSide;
use nautilus_model::events::OrderEventAny;
use nautilus_model::identifiers::{ClientId, InstrumentId, Venue as NtVenue};
use nautilus_model::types::{Price, Quantity};

use deriverse_nt::common::consts::{PROGRAM_ID, PROGRAM_VERSION};
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::rpc::SendError;
use deriverse_nt::tx::accounts::{resolve_directory, VenueContext};
use deriverse_nt::tx::keys::signer_pubkey;
use drv_models::log::{
    log_type, SpotMassCancelReport, SpotOrderCancelReport, SpotPlaceMassCancelReport,
};
use drv_models::new_types::client::ClientId as VenueClientId;
use drv_models::new_types::instrument::InstrId;

use deriverse_quoter::config::{self, Config};
use deriverse_quoter::gate::AdmitAll;
use deriverse_quoter::harness::INSTRUMENT_ID;
use deriverse_quoter::inventory::Band;
use deriverse_quoter::ladder::Quote;
use deriverse_quoter::ladder_mode::{self, Balances, Inputs};
use deriverse_quoter::oneshot::{OneShot, Report, Task};
use deriverse_quoter::price::{desired_orders, to_raw, Desired, QuoteInput};
use deriverse_quoter::quoter::{Outcome, Quoter, QuoterArgs};
use deriverse_quoter::reference::{
    HyperliquidPerp, RefQuote, Reference, HYPERLIQUID_CLIENT, REFERENCE_INSTRUMENT,
};
use deriverse_quoter::run::{strategy_core, QUOTER_ID};
use deriverse_quoter::runlog::{RunLog, Writer};
use deriverse_quoter::steer::parse_steer;
use deriverse_quoter::stop_after::{count_file, saved, Tally};

use common::{
    account_id, confirmed_status, mass_replace_lines, partial_replace_lines, program_data_lines,
    script_order_state_holding, sent_instructions, signing_key, trader_id, HintFeed, Resting,
    ScriptedRpc, SendScript, Seq, BLOCKHASH_LVBH,
};

use common::node::{
    kinds, play, replace_lines, rest_logs, swap_logs, swap_logs_on, until, HintedFactory, Seen,
    Venue,
};

/// A process holds one `LiveNode` at a time.
static ONE_NODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Each order's quantity, raw (0.05 SOL).
const Q: i64 = 50_000_000;
/// The wallet's SOL when the node starts, raw (1 SOL): the target.
const SOL0: i64 = 1_000_000_000;
/// The venue's touch, constant through every test: mid 76.75.
const VENUE_BID: &str = "76.600000000";
const VENUE_ASK: &str = "76.900000000";
/// R before any move: the venue's mid, so the basis is 0 and F = R.
const R0: f64 = 76.75;

/// The quoter's config in these tests (module doc): the money keys, no skew,
/// a basis that does not move, a one-step requote by replace; `pause_move_bps`
/// as given.
fn test_config(pause_move_bps: f64) -> Config {
    test_config_by(pause_move_bps, "replace")
}

/// [`test_config`], requoting by `requote_by`.
fn test_config_by(pause_move_bps: f64, requote_by: &str) -> Config {
    config::parse(&test_config_text(pause_move_bps, requote_by)).expect("the test config parses")
}

/// The text of [`test_config_by`].
fn test_config_text(pause_move_bps: f64, requote_by: &str) -> String {
    format!(
        "quantity_sol = 0.05\ntarget_sol = 1.0\nband_sol = 0.5\n\
         loss_total_usd = 100.0\nloss_hour_usd = 100.0\nrebalance_max_sol = 1.0\n\
         duration_s = 86400\nskew_bps = 0.0\nbasis_half_life_s = 1e9\nwarmup_s = 0.0\n\
         requote_steps = 1\nrequote_by = \"{requote_by}\"\nmin_action_gap_ms = 0\n\
         pause_move_bps = {pause_move_bps:?}\npause_window_s = 2.0\npause_calm_s = 3600.0\n\
         ref_stale_s = 3600.0\nvenue_stale_s = 3600.0\nanswer_wait_s = 3600.0\n\
         tick_ms = 3600000\nexit_wait_s = 3600.0\nstart_wait_s = 3600.0\n\
         max_fair_gap_bps = 1000.0\n"
    )
}

/// The ladder mode's config in these tests: [`test_config`]'s keys at a
/// `pause_move_bps` of 1000 without the three the ladder mode refuses, then
/// `extra`, then a `[ladder]` table of three bids of 4.8 USDC and three asks
/// of 0.06 SOL, each side flat on levels 1 to 3.
fn ladder_config(extra: &str) -> Config {
    let mut text = test_config_text(1000.0, "replace");
    for line in [
        "quantity_sol = 0.05\n",
        "skew_bps = 0.0\n",
        "requote_by = \"replace\"\n",
    ] {
        assert!(text.contains(line), "{line}");
        text = text.replace(line, "");
    }
    let text = format!(
        "{text}{extra}[ladder]\n[ladder.bid]\nnear = 1\nfar = 3\ntilt = 10000\ncount = 3\n\
         budget = 4.8\n[ladder.ask]\nnear = 1\nfar = 3\ntilt = 10000\ncount = 3\nbudget = 0.06\n"
    );
    config::parse(&text).expect("the ladder config parses")
}

// ── The scripted data clients ──

/// `(client, instrument)` of each quote subscription the clients received.
#[derive(Clone, Debug, Default)]
struct Subscribed(Rc<RefCell<Vec<(String, String)>>>);

/// A data client that only takes subscriptions; the test sends the quotes.
struct ScriptedQuotes {
    client_id: ClientId,
    venue: NtVenue,
    connected: bool,
    subscribed: Subscribed,
}

#[async_trait::async_trait(?Send)]
impl DataClient for ScriptedQuotes {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<NtVenue> {
        Some(self.venue)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn is_disconnected(&self) -> bool {
        !self.connected
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        self.connected = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        let client = self.client_id.to_string();
        let mut seen = self.subscribed.0.borrow_mut();
        seen.extend(
            cmd.instrument_ids
                .iter()
                .map(|id| (client.clone(), id.to_string())),
        );
        Ok(())
    }
}

#[derive(Debug)]
struct QuotesConfig {
    venue: &'static str,
}

impl ClientConfig for QuotesConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug)]
struct QuotesFactory {
    subscribed: Subscribed,
}

impl DataClientFactory for QuotesFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let venue = config
            .as_any()
            .downcast_ref::<QuotesConfig>()
            .context("a QuotesConfig")?
            .venue;
        Ok(Box::new(ScriptedQuotes {
            client_id: ClientId::from(name),
            venue: NtVenue::from(venue),
            connected: false,
            subscribed: self.subscribed.clone(),
        }))
    }

    fn name(&self) -> &str {
        "SCRIPTED-QUOTES"
    }

    fn config_type(&self) -> &str {
        "QuotesConfig"
    }
}

/// Now on the clock NautilusTrader stamps with.
fn realtime_ns() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64()
}

/// Sends `quote` into the node, as a data client does.
fn send_quote(quote: QuoteTick) {
    get_data_event_sender()
        .send(DataEvent::Data(Data::Quote(quote)))
        .expect("the node takes data");
}

/// The venue's quote of instrument 0 (the touch of `VENUE_BID`/`VENUE_ASK`):
/// each one is a decision of the quoter.
fn venue_quote() {
    let now = UnixNanos::from(realtime_ns());
    send_quote(QuoteTick::new(
        InstrumentId::from(INSTRUMENT_ID),
        Price::from(VENUE_BID),
        Price::from(VENUE_ASK),
        Quantity::from("1.000000000"),
        Quantity::from("1.000000000"),
        now,
        now,
    ));
}

/// The reference's tick: the SOL perpetual's book 0.001 wide around `mid`,
/// of the venue's time `ts_event`, received now.
fn reference_tick(mid: f64, ts_event: u64) {
    let px = |p: f64| Price::from(format!("{p:.4}").as_str());
    send_quote(QuoteTick::new(
        InstrumentId::from(REFERENCE_INSTRUMENT),
        px(mid - 0.0005),
        px(mid + 0.0005),
        Quantity::from("10.00"),
        Quantity::from("10.00"),
        UnixNanos::from(ts_event),
        UnixNanos::from(realtime_ns()),
    ));
}

/// Pushes a venue quote (one decision) every 100 ms of the node's clock
/// until `cond` holds, 60 s at most; whether it did.
async fn decide_until(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !cond() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        venue_quote();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    true
}

// ── The venue's logs ──

/// The logs of our mass cancel on instrument 0 that takes `orders`, `Q`
/// left of each: its head line at `seq_no`, one line per order after it.
fn mass_cancel_logs(orders: &[i64], seq_no: i64) -> Vec<String> {
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: VenueClientId(65),
        instr_id: InstrId(0),
        seq_no,
        ..Default::default()
    };
    let lines: Vec<SpotMassCancelReport> = orders
        .iter()
        .zip(1_i64..)
        .map(|(order_id, k)| SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            order_id: *order_id,
            qty: Q,
            seq_no: seq_no + k,
            ..Default::default()
        })
        .collect();
    let mut reports: Vec<&[u8]> = vec![bytemuck::bytes_of(&head)];
    reports.extend(lines.iter().map(bytemuck::bytes_of));
    program_data_lines(&reports)
}

/// The logs of our cancel of our order `order_id` on `side`, `Q` left: its
/// line at `seq_no`.
fn cancel_logs_on(order_id: i64, side: u8, seq_no: i64) -> Vec<String> {
    let line = SpotOrderCancelReport {
        tag: log_type::SPOT_ORDER_CANCEL,
        side,
        client_id: VenueClientId(65),
        order_id,
        qty: Q,
        seq_no,
        ..Default::default()
    };
    program_data_lines(&[bytemuck::bytes_of(&line)])
}

/// What an order-state read finds from now on: `orders` resting, at `slot`
/// and sequence head `head`, and `sol` (raw) of SOL in the wallet's row.
fn rests(venue: &Venue, slot: u64, head: i64, orders: &[Resting], sol: i64) {
    script_order_state_holding(
        &venue.rpc,
        &venue.primary,
        slot,
        head,
        orders,
        [sol, 0, 0, 0],
    );
}

// ── The node ──

/// What a test reads its node by: the scripted venue, the order events, the
/// quoter's outcome and run log, and its interrupt.
struct Run {
    venue: Venue,
    seen: Seen,
    outcome: Rc<RefCell<Outcome>>,
    interrupt: Arc<AtomicBool>,
    writer: Writer,
    run_dir: PathBuf,
    subscribed: Subscribed,
    cfg: Config,
}

/// A node around the client over a scripted venue whose wallet holds 12.34
/// USDC and `SOL0`, the two scripted data clients, and the quoter, its run
/// log under the test target's temporary directory, in `test`.
async fn stage(test: &str, cfg: Config, sends: Vec<SendScript>) -> (LiveNode, Run) {
    stage_with(test, cfg, sends, LiveExecutionEngineConfig::default()).await
}

/// [`stage`] with the node's execution engine at `exec_engine`.
async fn stage_with(
    test: &str,
    cfg: Config,
    sends: Vec<SendScript>,
    exec_engine: LiveExecutionEngineConfig,
) -> (LiveNode, Run) {
    let reference = Box::new(HyperliquidPerp::sol());
    stage_ref(test, cfg, sends, exec_engine, reference).await
}

/// [`stage_with`] with the quoter reading R from `reference`.
async fn stage_ref(
    test: &str,
    cfg: Config,
    sends: Vec<SendScript>,
    exec_engine: LiveExecutionEngineConfig,
    reference: Box<dyn Reference>,
) -> (LiveNode, Run) {
    let risk = LiveRiskEngineConfig::default();
    stage_full(test, cfg, sends, exec_engine, risk, Command::Run, reference).await
}

/// The command a test runs the quoter as.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Command {
    DryRun,
    Run,
    /// `run --cancel-resting`.
    CancelResting,
}

/// A node with no strategy: around the client over a scripted venue whose
/// wallet holds 12.34 USDC and `SOL0`, with the two scripted data clients
/// and the instrument in its cache.
async fn node_over(
    sends: Vec<SendScript>,
    exec_engine: LiveExecutionEngineConfig,
    risk: LiveRiskEngineConfig,
) -> (LiveNode, Venue, Subscribed) {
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
    rests(&venue, 900, 5_000, &[], SOL0);
    rpc.set_send_scripts(sends);
    // A fresh blockhash per read, as a chain gives: an order the quoter sends
    // again at the same price and size (a bid after its fill) signs other
    // bytes, which the client's ledger takes as another transaction.
    let blockhashes = (1..=200_u8).map(|k| (bs58::encode([k; 32]).into_string(), BLOCKHASH_LVBH));
    rpc.set_blockhashes(Seq::of(blockhashes));

    // The data engine routes the venue's subscription by the
    // client's venue and the reference's by client id; a quote needs no
    // instrument in the cache (nautilus-data `engine/dispatch.rs`).
    let subscribed = Subscribed::default();
    let quotes = |venue: &'static str| {
        (
            Box::new(QuotesFactory {
                subscribed: subscribed.clone(),
            }),
            Box::new(QuotesConfig { venue }),
        )
    };
    let (deriverse, deriverse_cfg) = quotes("DERIVERSE");
    let (hyperliquid, hyperliquid_cfg) = quotes("HYPERLIQUID");
    let factory = HintedFactory {
        rpc,
        feed: venue.feed.clone(),
    };
    let node = LiveNode::builder(trader_id(), Environment::Live)
        .expect("builder")
        .with_exec_engine_config(exec_engine)
        .with_risk_engine_config(risk)
        .add_data_client(Some("DERIVERSE".to_owned()), deriverse, deriverse_cfg)
        .expect("venue quotes")
        .add_data_client(
            Some(HYPERLIQUID_CLIENT.to_owned()),
            hyperliquid,
            hyperliquid_cfg,
        )
        .expect("reference ticks")
        .add_exec_client(
            None,
            Box::new(factory),
            Box::new(DeriverseExecClientConfig::default()),
        )
        .expect("execution client")
        .build()
        .expect("node");
    let (instrument_id, instrument) =
        instrument_from_meta(&ctx.dir.instruments[&0], &ctx.dir, UnixNanos::default())
            .expect("spot instrument");
    assert_eq!(instrument_id, InstrumentId::from(INSTRUMENT_ID));
    let cache: Rc<RefCell<Cache>> = node.kernel().cache();
    cache
        .borrow_mut()
        .add_instrument(instrument)
        .expect("cache instrument");
    (node, venue, subscribed)
}

/// Every order event the node publishes from now on.
fn order_events() -> Seen {
    let seen = Seen::default();
    let log = seen.clone();
    msgbus::subscribe_order_events(
        "events.order.*".into(),
        TypedHandler::from(move |e: &OrderEventAny| log.borrow_mut().push(e.clone())),
        None,
    );
    seen
}

/// [`stage_ref`] with the node's risk engine at `risk`, the quoter run as
/// `command`.
async fn stage_full(
    test: &str,
    cfg: Config,
    sends: Vec<SendScript>,
    exec_engine: LiveExecutionEngineConfig,
    risk: LiveRiskEngineConfig,
    command: Command,
    reference: Box<dyn Reference>,
) -> (LiveNode, Run) {
    let (mut node, venue, subscribed) = node_over(sends, exec_engine, risk).await;
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("quoter-node")
        .join(test);
    let _ = std::fs::remove_dir_all(&root);
    let (log, writer) = RunLog::create(&root, realtime_ns()).expect("run log");
    let run_dir = log.dir().to_path_buf();
    let interrupt = Arc::new(AtomicBool::new(false));
    let outcome = Rc::new(RefCell::new(Outcome::default()));
    let steer_file = cfg.ladder.as_ref().and_then(|l| l.steer_file.as_deref());
    let count = steer_file.map_or_else(Tally::default, |p| saved(&count_file(p)).expect("a count"));
    node.add_strategy(Quoter::new(
        strategy_core(QUOTER_ID),
        QuoterArgs {
            dry_run: command == Command::DryRun,
            cancel_resting: command == Command::CancelResting,
            cfg: cfg.clone(),
            instrument_id: InstrumentId::from(INSTRUMENT_ID),
            account_id: account_id(),
            reference,
            gate: Box::new(AdmitAll),
            interrupt: interrupt.clone(),
            outcome: outcome.clone(),
            log,
            count,
        },
    ))
    .expect("strategy");

    let run = Run {
        venue,
        seen: order_events(),
        outcome,
        interrupt,
        writer,
        run_dir,
        subscribed,
        cfg,
    };
    (node, run)
}

// ── What a test reads ──

/// The quoter's orders on `side`, by client order id, in the order it
/// created them.
fn orders_on(seen: &Seen, side: OrderSide) -> Vec<String> {
    let seen = seen.borrow();
    seen.iter()
        .filter_map(|e| match e {
            OrderEventAny::Initialized(o) if o.order_side == side => {
                Some(o.client_order_id.to_string())
            }
            _ => None,
        })
        .collect()
}

/// `kinds` without `PendingCancel`, which a mass cancel emits or not by
/// the node's timing.
fn shown(seen: &Seen, cid: &str) -> Vec<&'static str> {
    let all = kinds(seen, cid);
    all.into_iter().filter(|k| *k != "PendingCancel").collect()
}

/// The lines of one of the run's `.jsonl` files.
fn lines(run_dir: &Path, file: &str) -> Vec<Value> {
    let text = std::fs::read_to_string(run_dir.join(file)).expect("run file");
    let parse = |l: &str| serde_json::from_str(l).expect("a JSON line");
    text.lines().map(parse).collect()
}

/// The run's events of `kind`.
fn events_of(run_dir: &Path, kind: &str) -> Vec<Value> {
    let all = lines(run_dir, "events.jsonl");
    all.into_iter().filter(|e| e["kind"] == kind).collect()
}

/// The desired orders at fair value `f`, inventory `inventory` (raw), the
/// venue's touch and the quoter's own live prices `own`.
fn desired(cfg: &Config, f: f64, inventory: i64, own: (Option<i64>, Option<i64>)) -> Desired {
    let raw = |p: &str| (Price::from(p).as_f64() * 1e9).round() as i64;
    desired_orders(&QuoteInput {
        f,
        inventory,
        band: Band {
            target: cfg.target,
            half_width: cfg.band,
        },
        qty: cfg.quantity,
        size_increment: 1,
        half_spread_bps: cfg.half_spread_bps,
        skew_k_bps: cfg.skew_bps,
        venue_bid: raw(VENUE_BID),
        venue_ask: raw(VENUE_ASK),
        own_bid: own.0,
        own_ask: own.1,
    })
}

/// The smallest move of R, in steps of 0.0005 up to 0.01, after which the
/// desired order on `side` moves and the other does not, both clear of a
/// step boundary; and the desired orders then.
fn one_sided_move(
    cfg: &Config,
    inventory: i64,
    own: (Option<i64>, Option<i64>),
    side: OrderSide,
) -> (f64, Desired) {
    let before = desired(cfg, R0, inventory, own);
    for k in 1..=20 {
        let delta = f64::from(k) * 0.0005;
        let after = desired(cfg, R0 + delta, inventory, own);
        let stable = [-1e-7, 1e-7]
            .iter()
            .all(|e| desired(cfg, R0 + delta + e, inventory, own) == after);
        let (bid_moved, ask_moved) = (after.bid != before.bid, after.ask != before.ask);
        let wanted = match side {
            OrderSide::Buy => bid_moved && !ask_moved,
            _ => ask_moved && !bid_moved,
        };
        if stable && wanted {
            return (delta, after);
        }
    }
    panic!("no move of R up to 0.01 moves only the {side:?}");
}

/// After the node stopped: the node disposed, the run log flushed; the
/// quoter's summary.
fn ended(mut node: LiveNode, run: &mut Run) -> Value {
    node.dispose();
    drop(node);
    assert!(
        run.writer.close(Duration::from_secs(10)),
        "the run log flushed"
    );
    let summary = run.outcome.borrow().summary.clone();
    summary.expect("a summary")
}

/// The two first orders resting: R and the venue's touch, decisions until
/// both are accepted, then the venue showing both. Their raw prices.
async fn both_rest(run: &Run, ts0: u64) -> (i64, i64) {
    let start = desired(&run.cfg, R0, SOL0, (None, None));
    let (bid, ask) = (start.bid.expect("a bid").0, start.ask.expect("an ask").0);
    // A tick sent before the strategy subscribed would reach no handler.
    let subscribed = || {
        let seen = run.subscribed.0.borrow();
        seen.iter().any(|(client, _)| client == HYPERLIQUID_CLIENT)
    };
    assert!(
        until(subscribed).await,
        "the strategy subscribed the reference"
    );
    reference_tick(R0, ts0);
    let accepted = |side| {
        let ids = orders_on(&run.seen, side);
        ids.first()
            .is_some_and(|id| kinds(&run.seen, id).contains(&"Accepted"))
    };
    assert!(decide_until(|| accepted(OrderSide::Buy) && accepted(OrderSide::Sell)).await);
    rests(
        &run.venue,
        907,
        5_004,
        &[(700, 0, Q, bid), (701, 1, Q, ask)],
        SOL0,
    );
    (bid, ask)
}

/// Interrupts the quoter, as Ctrl-C does, and decides until its exit ends.
async fn interrupt_and_exit(run: &Run) {
    run.interrupt.store(true, Relaxed);
    assert!(
        decide_until(|| run.outcome.borrow().done).await,
        "the exit ended"
    );
}

/// The sends of the two first orders, at the prices `desired` gives at R0.
fn first_two(cfg: &Config) -> Vec<SendScript> {
    let start = desired(cfg, R0, SOL0, (None, None));
    let (bid, ask) = (start.bid.expect("a bid").0, start.ask.expect("an ask").0);
    vec![
        SendScript::confirmed(905, rest_logs(700, 0, Q, bid, 5_000)),
        SendScript::confirmed(906, rest_logs(701, 1, Q, ask, 5_002)),
    ]
}

// ── The tests ──

/// Both sides rest, priced from R and the venue's touch; R moves 0.02 and
/// one `modify_orders` moves both (one quote replace, `together`); Ctrl-C
/// sends one mass cancel and the exit ends with nothing outstanding. The
/// reference was subscribed on the Hyperliquid client, the venue's quotes
/// on the Deriverse one.
#[tokio::test(start_paused = true)]
async fn both_sides_rest_one_modify_orders_moves_both_and_a_stop_is_one_mass_cancel() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = test_config(1000.0);
    // A compute budget of the config's own: 5 000 + 40 000 × 5 000 / 10⁶ =
    // 5 200 lamports a transaction.
    cfg.compute_unit_limit = 40_000;
    cfg.priority_fee_microlamports = 5_000;
    let start = desired(&cfg, R0, SOL0, (None, None));
    let (bid0, ask0) = (start.bid.expect("bid").0, start.ask.expect("ask").0);
    let moved = desired(&cfg, R0 + 0.02, SOL0, (Some(bid0), Some(ask0)));
    let (bid1, ask1) = (moved.bid.expect("bid").0, moved.ask.expect("ask").0);
    assert!(bid1 != bid0 && ask1 != ask0, "0.02 moves both sides");
    let mut sends = first_two(&cfg);
    sends.push(SendScript::confirmed(
        910,
        replace_lines(
            &[(700, 0, Q), (701, 1, Q)],
            &[(800, 0, Q, bid1), (801, 1, Q, ask1)],
            5_004,
        ),
    ));
    sends.push(SendScript::confirmed(
        914,
        mass_cancel_logs(&[800, 801], 5_020),
    ));
    let (mut node, mut run) = stage("both-sides", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        reference_tick(R0 + 0.02, ts0 + 500_000_000);
        let updated = |side| {
            let ids = orders_on(&run.seen, side);
            ids.first()
                .is_some_and(|id| kinds(&run.seen, id).contains(&"Updated"))
        };
        assert!(decide_until(|| updated(OrderSide::Buy) && updated(OrderSide::Sell)).await);
        rests(
            &run.venue,
            911,
            5_010,
            &[(800, 0, Q, bid1), (801, 1, Q, ask1)],
            SOL0,
        );
        interrupt_and_exit(&run).await;
        rests(&run.venue, 915, 5_023, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let moved_once = [
        "Initialized",
        "Submitted",
        "Accepted",
        "PendingUpdate",
        "Updated",
        "Canceled",
    ];
    for side in [OrderSide::Buy, OrderSide::Sell] {
        let ids = orders_on(seen, side);
        assert_eq!(ids.len(), 1, "{side:?}: {ids:?}");
        assert_eq!(shown(seen, &ids[0]), moved_once, "{side:?}");
    }
    let modifies = events_of(run_dir, "modify");
    assert_eq!(modifies.len(), 2);
    assert!(
        modifies.iter().all(|m| m["together"] == true),
        "{modifies:?}"
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["submits"], 2);
    assert_eq!(summary["modifies"], 2);
    assert_eq!(summary["modify_transactions"], 1);
    assert_eq!(summary["mass_cancels"], 1);
    assert_eq!(summary["transactions"], 4);
    let f_at_end = summary["f_at_end"].as_f64().expect("a last fair value");
    let network = summary["network_fees_usd"].as_f64().expect("fees");
    assert!(
        (network - 4.0 * 5_200e-9 * f_at_end).abs() < 1e-12,
        "{network} at {f_at_end}"
    );
    assert_eq!(summary["reference"], REFERENCE_INSTRUMENT);
    assert_eq!(run.venue.rpc.sent().len(), 4);
    let subscriptions = run.subscribed.0.borrow().clone();
    assert!(subscriptions.contains(&("DERIVERSE".to_owned(), INSTRUMENT_ID.to_owned())));
    assert!(subscriptions.contains(&(
        HYPERLIQUID_CLIENT.to_owned(),
        REFERENCE_INSTRUMENT.to_owned()
    )));
}

/// The bid is filled whole by another trader's swap: one maker `OrderFilled`,
/// and a new bid at its desired price. R then moves so that only the ask's
/// desired price moves: one `modify_order` of the ask alone. The venue's
/// account holds the start plus the fill; Ctrl-C's mass cancel takes both
/// orders. The start plus the fills equals the strategy's inventory and the
/// account's SOL, as the soak kit's watcher reconciles a run.
#[tokio::test(start_paused = true)]
async fn a_fill_a_one_sided_modify_and_the_account_reconciles_with_the_start_plus_the_fills() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = test_config(1000.0);
    let start = desired(&cfg, R0, SOL0, (None, None));
    let (bid0, ask0) = (start.bid.expect("bid").0, start.ask.expect("ask").0);
    let sol1 = SOL0 + Q;
    let rebid = desired(&cfg, R0, sol1, (None, Some(ask0)))
        .bid
        .expect("bid")
        .0;
    let (delta, moved) = one_sided_move(&cfg, sol1, (Some(rebid), Some(ask0)), OrderSide::Sell);
    let ask1 = moved.ask.expect("ask").0;
    let mut sends = first_two(&cfg);
    sends.push(SendScript::confirmed(
        911,
        rest_logs(702, 0, Q, rebid, 5_008),
    ));
    sends.push(SendScript::confirmed(
        915,
        replace_lines(&[(701, 1, Q)], &[(801, 1, Q, ask1)], 5_010),
    ));
    // After the reads of the 31 s wait (one slot each, from 916).
    sends.push(SendScript::confirmed(
        930,
        mass_cancel_logs(&[702, 801], 5_020),
    ));
    let (mut node, mut run) = stage("fill-and-modify", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        let swap = swap_logs(700, bid0, Q, 5_004);
        run.venue.lands("SWAP-BID", 908, &swap);
        rests(&run.venue, 909, 5_007, &[(701, 1, Q, ask0)], SOL0);
        run.venue.hints("SWAP-BID", 908, &swap);
        let rebid_accepted = || {
            let bids = orders_on(&run.seen, OrderSide::Buy);
            bids.len() == 2 && kinds(&run.seen, &bids[1]).contains(&"Accepted")
        };
        assert!(
            decide_until(rebid_accepted).await,
            "a new bid after the fill"
        );
        rests(
            &run.venue,
            912,
            5_010,
            &[(702, 0, Q, rebid), (701, 1, Q, ask0)],
            SOL0,
        );
        reference_tick(R0 + delta, ts0 + 500_000_000);
        let ask = orders_on(&run.seen, OrderSide::Sell)[0].clone();
        assert!(decide_until(|| kinds(&run.seen, &ask).contains(&"Updated")).await);
        rests(
            &run.venue,
            916,
            5_013,
            &[(702, 0, Q, rebid), (801, 1, Q, ask1)],
            sol1,
        );
        // The account-state read, every 30 s, finds the wallet's SOL after
        // the fill.
        tokio::time::sleep(Duration::from_secs(31)).await;
        interrupt_and_exit(&run).await;
        rests(&run.venue, 931, 5_023, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let bids = orders_on(seen, OrderSide::Buy);
    assert_eq!(bids.len(), 2, "{bids:?}");
    assert_eq!(
        shown(seen, &bids[0]),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    let filled = events_of(run_dir, "filled");
    assert_eq!(filled.len(), 1, "{filled:?}");
    assert_eq!(filled[0]["liquidity_side"], "MAKER");
    assert_eq!(filled[0]["reconciliation"], false);
    let modifies = events_of(run_dir, "modify");
    assert_eq!(modifies.len(), 1, "{modifies:?}");
    assert_eq!(modifies[0]["side"], "ask");
    assert_eq!(modifies[0]["together"], false);
    assert_eq!(summary["submits"], 3);
    assert_eq!(summary["modifies"], 1);
    assert_eq!(summary["modify_transactions"], 1);
    assert_eq!(summary["buy"]["fills"], 1);
    assert_eq!(summary["mass_cancels"], 1);
    assert_eq!(run.venue.rpc.sent().len(), 5);

    // The reconcile: the start, plus the fills up to the last equity line,
    // is the strategy's inventory there and the account's SOL.
    let inv0 = events_of(run_dir, "trading")[0]["inventory0_sol"]
        .as_f64()
        .expect("inventory0_sol");
    let equity = lines(run_dir, "equity.jsonl");
    let last = equity.last().expect("an equity line");
    let at = last["ts"].as_u64().expect("ts");
    let fills: f64 = filled
        .iter()
        .filter(|f| f["ts"].as_u64().is_some_and(|t| t <= at))
        .map(|f| {
            let qty = f["last_qty"].as_f64().expect("last_qty");
            if f["fill_side"] == "BUY" {
                qty
            } else {
                -qty
            }
        })
        .sum();
    let inventory = last["inventory_sol"].as_f64().expect("inventory_sol");
    let account = last["account_sol"].as_f64().expect("account_sol");
    assert!((inv0 - 1.0).abs() < 1e-9, "{inv0}");
    assert!((fills - 0.05).abs() < 1e-9, "{fills}");
    assert!(
        (inv0 + fills - inventory).abs() < 1e-9,
        "{inv0} + {fills} != {inventory}"
    );
    assert!(
        (inventory - account).abs() < 1e-9,
        "{inventory} != {account}"
    );
}

/// Another trader's swap fills the ask whole; before its notification, R
/// moves so that only the ask's desired price moves, and the quoter modifies
/// the ask: the venue refuses the replace at preflight (175, the order no
/// longer rests), `OrderModifyRejected(DERIVERSE_NOT_RESTING)`. The fill's
/// notification then closes the order, and the quoter rests a new ask.
#[tokio::test(start_paused = true)]
async fn a_modify_refused_because_the_order_was_just_filled_leaves_the_order_to_its_fill() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = test_config(1000.0);
    let start = desired(&cfg, R0, SOL0, (None, None));
    let (bid0, ask0) = (start.bid.expect("bid").0, start.ask.expect("ask").0);
    let (delta, _) = one_sided_move(&cfg, SOL0, (Some(bid0), Some(ask0)), OrderSide::Sell);
    let sol1 = SOL0 - Q;
    let reask = desired(&cfg, R0 + delta, sol1, (Some(bid0), None))
        .ask
        .expect("ask")
        .0;
    let mut sends = first_two(&cfg);
    // The modify: refused at its send (`push_send` below), never confirmed.
    sends.push(SendScript::default());
    sends.push(SendScript::confirmed(
        912,
        rest_logs(702, 1, Q, reask, 5_008),
    ));
    sends.push(SendScript::confirmed(
        914,
        mass_cancel_logs(&[700, 702], 5_020),
    ));
    let (mut node, mut run) = stage("refused-modify", cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Err(SendError::Definitive {
        reason: "custom program error: 0xaf".to_owned(),
        err: Some(serde_json::json!({"InstructionError": [2, {"Custom": 175}]})),
    }));
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        let ask = orders_on(&run.seen, OrderSide::Sell)[0].clone();
        // The swap lands; the venue's reads keep the ask until its fill is
        // applied.
        let swap = swap_logs_on(1, 701, ask0, Q, 5_004);
        run.venue.lands("SWAP-ASK", 908, &swap);
        reference_tick(R0 + delta, ts0 + 500_000_000);
        // One decision: one modify. Another before the fill would modify again.
        venue_quote();
        assert!(until(|| kinds(&run.seen, &ask).contains(&"ModifyRejected")).await);
        rests(&run.venue, 909, 5_007, &[(700, 0, Q, bid0)], sol1);
        run.venue.hints("SWAP-ASK", 908, &swap);
        assert!(until(|| kinds(&run.seen, &ask).contains(&"Filled")).await);
        let reask_accepted = || {
            let asks = orders_on(&run.seen, OrderSide::Sell);
            asks.len() == 2 && kinds(&run.seen, &asks[1]).contains(&"Accepted")
        };
        assert!(
            decide_until(reask_accepted).await,
            "a new ask after the fill"
        );
        rests(
            &run.venue,
            913,
            5_010,
            &[(700, 0, Q, bid0), (702, 1, Q, reask)],
            sol1,
        );
        interrupt_and_exit(&run).await;
        rests(&run.venue, 915, 5_023, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let asks = orders_on(seen, OrderSide::Sell);
    assert_eq!(asks.len(), 2, "{asks:?}");
    assert_eq!(
        shown(seen, &asks[0]),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "PendingUpdate",
            "ModifyRejected",
            "Filled"
        ]
    );
    let refused = events_of(run_dir, "modify_rejected");
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0]["reason"], "DERIVERSE_NOT_RESTING");
    assert_eq!(summary["modify_rejects"], 1);
    assert_eq!(summary["modify_timeouts"], 0);
    assert_eq!(summary["modify_transactions"], 1);
    assert_eq!(summary["sell"]["fills"], 1);
    assert_eq!(run.venue.rpc.sent().len(), 5);
}

/// One refused modify in a row is allowed (`max_cancel_refused_in_row` = 1),
/// and one blockhash. The venue refuses the ask's modify at preflight; the
/// next ones are the same transaction, which the client does not send. They
/// are no refusals: the run goes on, and once the endpoint serves another
/// blockhash the modify moves the ask.
#[tokio::test(start_paused = true)]
async fn modifies_identical_to_a_refused_one_are_one_refusal() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = test_config(1000.0);
    cfg.max_cancel_refused_in_row = 1;
    let start = desired(&cfg, R0, SOL0, (None, None));
    let (bid0, ask0) = (start.bid.expect("bid").0, start.ask.expect("ask").0);
    let (delta, moved) = one_sided_move(&cfg, SOL0, (Some(bid0), Some(ask0)), OrderSide::Sell);
    let ask1 = moved.ask.expect("ask").0;
    let mut sends = first_two(&cfg);
    // The first modify: refused at its send (`push_send` below).
    sends.push(SendScript::default());
    sends.push(SendScript::confirmed(
        912,
        replace_lines(&[(701, 1, Q)], &[(801, 1, Q, ask1)], 5_004),
    ));
    sends.push(SendScript::confirmed(
        916,
        mass_cancel_logs(&[700, 801], 5_020),
    ));
    let (mut node, mut run) = stage("identical-modify", cfg, sends).await;
    one_blockhash(&run.venue, 201);
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Err(SendError::Definitive {
        reason: "custom program error: 0xaf".to_owned(),
        err: Some(serde_json::json!({"InstructionError": [2, {"Custom": 175}]})),
    }));
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        let ask = orders_on(&run.seen, OrderSide::Sell)[0].clone();
        let had = |kind: &str| {
            let all = kinds(&run.seen, &ask);
            all.iter().filter(|k| **k == kind).count()
        };
        reference_tick(R0 + delta, ts0 + 500_000_000);
        assert!(
            decide_until(|| had("ModifyRejected") >= 3).await,
            "the first refused, and two not sent"
        );
        one_blockhash(&run.venue, 202);
        assert!(decide_until(|| had("Updated") == 1).await, "the ask moves");
        rests(
            &run.venue,
            913,
            5_010,
            &[(700, 0, Q, bid0), (801, 1, Q, ask1)],
            SOL0,
        );
        interrupt_and_exit(&run).await;
        rests(&run.venue, 917, 5_023, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    let refused = events_of(&run.run_dir, "modify_rejected");
    assert_eq!(refused[0]["reason"], "DERIVERSE_NOT_RESTING");
    assert!(
        refused[1..].iter().all(|r| r["reason"]
            .as_str()
            .is_some_and(|r| r.contains("identical"))),
        "{refused:?}"
    );
    assert_eq!(summary["reason"], "interrupted");
    // The two orders, the refused modify, the modify, the mass cancel.
    assert_eq!(run.venue.rpc.sent().len(), 5);
}

/// R moves 6 bps within the pause window (5 bps): the decision that sees it
/// pauses quoting with one mass cancel, which takes both orders; while the
/// pause holds, decisions send nothing; Ctrl-C ends the run, its mass cancel
/// finding no order.
#[tokio::test(start_paused = true)]
async fn a_reference_move_pauses_quoting_with_one_mass_cancel() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = test_config(5.0);
    let mut sends = first_two(&cfg);
    sends.push(SendScript::confirmed(
        910,
        mass_cancel_logs(&[700, 701], 5_020),
    ));
    let (mut node, mut run) = stage("pause", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        reference_tick(R0 * 1.0006, ts0 + 500_000_000);
        let canceled = |side| {
            let ids = orders_on(&run.seen, side);
            ids.first()
                .is_some_and(|id| kinds(&run.seen, id).contains(&"Canceled"))
        };
        assert!(decide_until(|| canceled(OrderSide::Buy) && canceled(OrderSide::Sell)).await);
        rests(&run.venue, 911, 5_023, &[], SOL0);
        for _ in 0..5 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(run.venue.rpc.sent().len(), 3, "nothing sent while paused");
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    for side in [OrderSide::Buy, OrderSide::Sell] {
        let ids = orders_on(seen, side);
        assert_eq!(ids.len(), 1, "{side:?}: {ids:?}");
        assert_eq!(
            shown(seen, &ids[0]),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{side:?}"
        );
    }
    assert_eq!(events_of(run_dir, "pause").len(), 1);
    assert_eq!(summary["pauses"], 1);
    assert_eq!(summary["mass_cancels"], 2);
    assert_eq!(summary["submits"], 2);
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// R moves by more than `pause_move_bps` in a tick whose own time is an hour
/// ahead of the clock: the pause's window counts the tick at its receive
/// time, beside the one before it, and the move pauses quoting. The window
/// is ten minutes here: the first tick's time is read before the node
/// starts, and a slow host must not age it out of the window.
#[tokio::test(start_paused = true)]
async fn a_reference_move_stamped_ahead_of_the_clock_still_pauses() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = test_config(5.0);
    cfg.pause_window_s = 600.0;
    let mut sends = first_two(&cfg);
    sends.push(SendScript::confirmed(
        910,
        mass_cancel_logs(&[700, 701], 5_020),
    ));
    let (mut node, mut run) = stage("pause-ahead", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        reference_tick(R0 * 1.0006, ts0 + 3_600_000_000_000);
        let paused = || !events_of(&run.run_dir, "pause").is_empty();
        let _ = decide_until(paused).await;
        rests(&run.venue, 911, 5_023, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    assert_eq!(events_of(&run.run_dir, "pause").len(), 1);
    assert_eq!(summary["pauses"], 1);
    assert_eq!(summary["modifies"], 0);
}

/// By cancel, R moves the ask; its cancel does not confirm before the node's
/// in-flight check gives up (here shortened): `OrderCancelRejected` naming
/// `INFLIGHT_TIMEOUT`. That is no refusal: the side stays cancelling, a
/// `cancel_timeout` line is written and counted, and nothing more is sent
/// for the ask. The cancel then lands: `OrderCanceled`, and the replacement
/// rests.
#[tokio::test(start_paused = true)]
async fn a_cancel_the_node_times_out_leaves_the_side_cancelling_until_the_cancel_lands() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = test_config_by(1000.0, "cancel");
    let start = desired(&cfg, R0, SOL0, (None, None));
    let (bid0, ask0) = (start.bid.expect("bid").0, start.ask.expect("ask").0);
    let (delta, _) = one_sided_move(&cfg, SOL0, (Some(bid0), Some(ask0)), OrderSide::Sell);
    let ask1 = desired(&cfg, R0 + delta, SOL0, (Some(bid0), None))
        .ask
        .expect("ask")
        .0;
    let mut late = SendScript::confirmed(912, cancel_logs_on(701, 1, 5_004));
    let mut statuses = vec![None; 16];
    statuses.push(Some(confirmed_status(912, None)));
    late.status = Seq::of(statuses);
    let mut sends = first_two(&cfg);
    sends.push(late);
    sends.push(SendScript::confirmed(
        914,
        rest_logs(702, 1, Q, ask1, 5_005),
    ));
    sends.push(SendScript::confirmed(
        916,
        mass_cancel_logs(&[700, 702], 5_020),
    ));
    let exec_engine = LiveExecutionEngineConfig {
        reconciliation_startup_delay_secs: 0.0,
        inflight_check_interval_ms: 100,
        inflight_check_threshold_ms: 300,
        inflight_check_retries: 2,
        ..Default::default()
    };
    let (mut node, mut run) = stage_with("cancel-timeout", cfg, sends, exec_engine).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        let ask = orders_on(&run.seen, OrderSide::Sell)[0].clone();
        reference_tick(R0 + delta, ts0 + 500_000_000);
        assert!(decide_until(|| kinds(&run.seen, &ask).contains(&"CancelRejected")).await);
        assert!(decide_until(|| kinds(&run.seen, &ask).contains(&"Canceled")).await);
        rests(&run.venue, 913, 5_005, &[(700, 0, Q, bid0)], SOL0);
        let reask_accepted = || {
            let asks = orders_on(&run.seen, OrderSide::Sell);
            asks.len() == 2 && kinds(&run.seen, &asks[1]).contains(&"Accepted")
        };
        assert!(decide_until(reask_accepted).await, "the replacement rests");
        rests(
            &run.venue,
            915,
            5_007,
            &[(700, 0, Q, bid0), (702, 1, Q, ask1)],
            SOL0,
        );
        interrupt_and_exit(&run).await;
        rests(&run.venue, 917, 5_023, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let asks = orders_on(seen, OrderSide::Sell);
    assert_eq!(asks.len(), 2, "{asks:?}");
    assert_eq!(
        shown(seen, &asks[0]),
        [
            "Initialized",
            "Submitted",
            "Accepted",
            "CancelRejected",
            "Canceled"
        ]
    );
    let timeouts = events_of(run_dir, "cancel_timeout");
    assert_eq!(timeouts.len(), 1, "{timeouts:?}");
    assert_eq!(timeouts[0]["reason"], "INFLIGHT_TIMEOUT");
    assert!(events_of(run_dir, "cancel_rejected").is_empty());
    assert_eq!(summary["cancel_timeouts"], 1);
    assert_eq!(summary["cancels_refused"], 0);
    assert_eq!(summary["cancels"], 1);
    assert_eq!(summary["submits"], 3);
    assert_eq!(run.venue.rpc.sent().len(), 5);
}

/// The default reference until its second tick: `on_quote` panics there, and
/// `latest` at every read after it.
struct BreaksOnSecondTick {
    inner: HyperliquidPerp,
    ticks: u32,
}

impl Reference for BreaksOnSecondTick {
    fn quote_subscriptions(&self) -> Vec<(InstrumentId, Option<ClientId>)> {
        self.inner.quote_subscriptions()
    }

    fn on_quote(&mut self, quote: &QuoteTick) {
        self.ticks += 1;
        assert!(self.ticks < 2, "the reference broke");
        self.inner.on_quote(quote);
    }

    fn latest(&self) -> Option<RefQuote> {
        assert!(self.ticks < 2, "the reference is broken");
        self.inner.latest()
    }

    fn name(&self) -> String {
        self.inner.name()
    }
}

/// Both sides rest; the reference's `on_quote` then panics on a tick, and
/// its `latest` at every decision after. The run stops with reason `panic`,
/// its exit sends one mass cancel that takes both orders, and it ends with
/// nothing outstanding: a reference that cannot be read does not hold the
/// exit.
#[tokio::test(start_paused = true)]
async fn a_panic_in_the_reference_stops_the_run_with_one_mass_cancel() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = test_config(1000.0);
    let mut sends = first_two(&cfg);
    sends.push(SendScript::confirmed(
        910,
        mass_cancel_logs(&[700, 701], 5_020),
    ));
    let reference = Box::new(BreaksOnSecondTick {
        inner: HyperliquidPerp::sol(),
        ticks: 0,
    });
    let engine = LiveExecutionEngineConfig::default();
    let (mut node, mut run) = stage_ref("reference-panic", cfg, sends, engine, reference).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        reference_tick(R0, ts0 + 500_000_000);
        assert!(
            decide_until(|| run.outcome.borrow().done).await,
            "the exit ended"
        );
        rests(&run.venue, 911, 5_023, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let seen = &run.seen;

    for side in [OrderSide::Buy, OrderSide::Sell] {
        let ids = orders_on(seen, side);
        assert_eq!(ids.len(), 1, "{side:?}: {ids:?}");
        assert_eq!(
            shown(seen, &ids[0]),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{side:?}"
        );
    }
    assert_eq!(summary["reason"], "panic");
    assert_eq!(summary["mass_cancels"], 1);
    assert_eq!(summary["submits"], 2);
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

// ── The ladder mode ──

/// The wallet's balances when the node starts: `SOL0` and 12.34 USDC.
const WALLET: Balances = Balances {
    sol: SOL0,
    usdc: 12_340_000,
    behind: false,
};

/// The raw price of the venue's `p`.
fn venue_raw(p: &str) -> i64 {
    to_raw(Price::from(p).as_f64())
}

/// The ladder the quoter draws at fair value `f`, inventory `inventory`
/// (raw) and `balances` (none in dry-run), on the venue's touch.
fn drawn(cfg: &Config, f: f64, inventory: i64, balances: Option<Balances>) -> Vec<Quote> {
    let ladder = cfg.ladder.as_ref().expect("a ladder config");
    let d = ladder_mode::draw_ladder(&Inputs {
        centre: to_raw(f),
        venue_bid: venue_raw(VENUE_BID),
        venue_ask: venue_raw(VENUE_ASK),
        venue_bid_size: 1_000_000_000,
        venue_ask_size: 1_000_000_000,
        own_bid: None,
        own_ask: None,
        inventory,
        band: Band {
            target: cfg.target,
            half_width: cfg.band,
        },
        balances,
        left: [None; 2],
        numbers: ladder.numbers,
    });
    assert!(d.crossing.is_empty() && d.dropped.is_empty(), "{d:?}");
    d.quotes
}

/// `quotes` as a mass replace places them, `(order_id, side, qty, price)`,
/// venue order ids from `first`; also what an order-state read finds of
/// them resting whole.
fn placed(quotes: &[Quote], first: i64) -> Vec<Resting> {
    quotes
        .iter()
        .zip(first..)
        .map(|(q, id)| (id, q.side, q.size, q.price))
        .collect()
}

/// The take-off lines of `orders`, each `(order_id, side, qty left)`.
fn taken_off(orders: &[Resting]) -> Vec<(i64, u8, i64)> {
    orders
        .iter()
        .map(|(id, side, qty, _)| (*id, *side, *qty))
        .collect()
}

/// The logs of our mass cancel on instrument 0 that takes `orders`: its head
/// line at `seq_no`, one take-off line per order, of its quantity left.
fn ladder_cancel_logs(orders: &[Resting], seq_no: i64) -> Vec<String> {
    mass_replace_lines(65, 0, &taken_off(orders), &[], seq_no)
}

/// Every order the quoter created, by client order id, in creation order.
fn all_orders(seen: &Seen) -> Vec<String> {
    let seen = seen.borrow();
    seen.iter()
        .filter_map(|e| match e {
            OrderEventAny::Initialized(o) => Some(o.client_order_id.to_string()),
            _ => None,
        })
        .collect()
}

/// The orders `from..from + n` the quoter created, once it created them.
fn list_of(seen: &Seen, from: usize, n: usize) -> Option<Vec<String>> {
    let ids = all_orders(seen);
    (ids.len() >= from + n).then(|| ids[from..from + n].to_vec())
}

/// Whether the orders `from..from + n` the quoter created each had `kind`.
fn each_had(seen: &Seen, from: usize, n: usize, kind: &str) -> bool {
    list_of(seen, from, n).is_some_and(|ids| ids.iter().all(|id| kinds(seen, id).contains(&kind)))
}

/// The run's `ladder` events' triggers.
fn triggers(run_dir: &Path) -> Vec<String> {
    events_of(run_dir, "ladder")
        .iter()
        .map(|l| l["trigger"].as_str().expect("a trigger").to_owned())
        .collect()
}

/// The quotes of a `ladder` event, raw.
fn line_quotes(line: &Value) -> Vec<Quote> {
    let quotes = line["quotes"].as_array().expect("quotes");
    quotes
        .iter()
        .map(|q| Quote {
            side: if q["side"] == "bid" { 0 } else { 1 },
            price: to_raw(q["price"].as_f64().expect("a price")),
            size: (q["size"].as_f64().expect("a size") * 1e9).round() as i64,
        })
        .collect()
}

/// R and the venue's touch, then decisions until the first `n` orders are
/// accepted.
async fn first_list_rests(run: &Run, ts0: u64, n: usize) {
    let subscribed = || {
        let seen = run.subscribed.0.borrow();
        seen.iter().any(|(client, _)| client == HYPERLIQUID_CLIENT)
    };
    assert!(
        until(subscribed).await,
        "the strategy subscribed the reference"
    );
    reference_tick(R0, ts0);
    assert!(
        decide_until(|| each_had(&run.seen, 0, n, "Accepted")).await,
        "the first list rests"
    );
}

/// List A rests as one mass replace; R moves two steps and list B replaces
/// it, one transaction, A's orders canceled by B's take-off lines; while
/// nothing moves, no list; another trader's swap fills B's nearest bid whole
/// and list C replaces B's other five; Ctrl-C's mass cancel takes C.
#[tokio::test(start_paused = true)]
async fn ladder_rests_as_one_list_and_a_centre_move_replaces_it_once() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = ladder_config("");
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&cfg, R0 + 0.01, SOL0, Some(WALLET)), 811);
    assert_eq!((a.len(), b.len()), (6, 6));
    // B's nearest bid: the first of its quotes.
    let hit = b[0];
    assert_eq!(hit.1, 0);
    let sol1 = SOL0 + hit.2;
    let c = placed(&drawn(&cfg, R0 + 0.01, sol1, Some(WALLET)), 821);
    let b_left = b[1..].to_vec();
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(
            925,
            mass_replace_lines(65, 0, &taken_off(&b_left), &c, 5_060),
        ),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_100)),
    ];
    let (mut node, mut run) = stage("ladder-replace", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        assert!(decide_until(|| each_had(&run.seen, 6, 6, "Accepted")).await);
        rests(&run.venue, 916, 5_039, &b, SOL0);
        for _ in 0..20 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            all_orders(&run.seen).len(),
            12,
            "no list while nothing moves"
        );
        let swap = swap_logs_on(0, hit.0, hit.3, hit.2, 5_040);
        run.venue.lands("SWAP-BID", 918, &swap);
        rests(&run.venue, 919, 5_043, &b_left, sol1);
        run.venue.hints("SWAP-BID", 918, &swap);
        assert!(decide_until(|| each_had(&run.seen, 12, 6, "Accepted")).await);
        rests(&run.venue, 926, 5_079, &c, sol1);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    assert_eq!(ids.len(), 18, "{ids:?}");
    let replaced = ["Initialized", "Submitted", "Accepted", "Canceled"];
    for id in &ids[..6] {
        assert_eq!(shown(seen, id), replaced, "{id}");
    }
    assert_eq!(
        shown(seen, &ids[6]),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    for id in ids[7..].iter() {
        assert_eq!(shown(seen, id), replaced, "{id}");
    }
    assert_eq!(triggers(run_dir), ["nothing_rests", "centre", "closed"]);
    let quotes: Vec<Vec<Quote>> = events_of(run_dir, "ladder")
        .iter()
        .map(line_quotes)
        .collect();
    let as_quotes = |p: &[Resting]| {
        p.iter()
            .map(|(_, side, size, price)| Quote {
                side: *side,
                price: *price,
                size: *size,
            })
            .collect::<Vec<Quote>>()
    };
    assert_eq!(quotes, [as_quotes(&a), as_quotes(&b), as_quotes(&c)]);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["transactions"], 4);
    assert_eq!(summary["ladder"]["lists"], 3);
    assert_eq!(summary["ladder"]["quotes"], 18);
    assert_eq!(summary["ladder"]["lists_refused"], 0);
    assert_eq!(summary["buy"]["fills"], 1);
    assert_eq!(summary["submits"], 0);
    assert_eq!(summary["mass_cancels"], 1);
    assert_eq!(summary["requote_by"], Value::Null);
    let start = &events_of(run_dir, "start")[0];
    assert_eq!(
        (&start["ladder"], &start["requote_by"]),
        (&json!(true), &Value::Null)
    );
    assert_eq!(run.venue.rpc.sent().len(), 4);
}

/// List A rests; R moves and list B is refused at its send (130): six
/// `OrderRejected`, one refusal, A left resting. The next decision draws
/// against A's list: list C, which takes A off.
#[tokio::test(start_paused = true)]
async fn ladder_a_refused_list_of_six_is_one_refusal_and_the_next_is_drawn_against_the_resting_ladder(
) {
    let _one_node = ONE_NODE.lock().await;
    let cfg = ladder_config("");
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let c = placed(&drawn(&cfg, R0 + 0.01, SOL0, Some(WALLET)), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        // B: refused at its send (`push_send` below), never confirmed.
        SendScript::default(),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&a), &c, 5_020)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_100)),
    ];
    let (mut node, mut run) = stage("ladder-refused", cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Err(SendError::Definitive {
        reason: "custom program error: 0x82".to_owned(),
        err: Some(json!({"InstructionError": [2, {"Custom": 130}]})),
    }));
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        assert!(decide_until(|| each_had(&run.seen, 6, 6, "Rejected")).await);
        assert!(decide_until(|| each_had(&run.seen, 12, 6, "Accepted")).await);
        rests(&run.venue, 926, 5_039, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    assert_eq!(ids.len(), 18, "{ids:?}");
    for id in &ids[..6] {
        assert_eq!(
            shown(seen, id),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{id}"
        );
    }
    for id in &ids[6..12] {
        assert_eq!(
            shown(seen, id),
            ["Initialized", "Submitted", "Rejected"],
            "{id}"
        );
    }
    assert_eq!(triggers(run_dir), ["nothing_rests", "centre", "centre"]);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["rejected"], 6);
    assert_eq!(summary["ladder"]["lists"], 3);
    assert_eq!(summary["ladder"]["lists_refused"], 1);
    assert_eq!(summary["transactions"], 4);
}

/// Each order of a list is above the node's notional limit per order: the
/// node denies each list whole, nothing is sent; the second denied list is
/// the second refusal in a row, past `max_rejects_in_row` = 1.
#[tokio::test(start_paused = true)]
async fn ladder_two_denied_lists_stop_the_run_with_no_transaction() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = ladder_config("max_rejects_in_row = 1\n");
    let risk = LiveRiskEngineConfig {
        max_notional_per_order: HashMap::from([(INSTRUMENT_ID.to_owned(), "1.0".to_owned())]),
        ..Default::default()
    };
    let engine = LiveExecutionEngineConfig::default();
    let reference = Box::new(HyperliquidPerp::sol());
    let (mut node, mut run) = stage_full(
        "ladder-denied",
        cfg,
        Vec::new(),
        engine,
        risk,
        Command::Run,
        reference,
    )
    .await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        let subscribed = || {
            let seen = run.subscribed.0.borrow();
            seen.iter().any(|(client, _)| client == HYPERLIQUID_CLIENT)
        };
        assert!(until(subscribed).await);
        reference_tick(R0, ts0);
        assert!(
            decide_until(|| run.outcome.borrow().done).await,
            "the run stopped"
        );
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    assert_eq!(ids.len(), 12, "{ids:?}");
    for id in &ids {
        assert_eq!(shown(seen, id), ["Initialized", "Denied"], "{id}");
    }
    assert_eq!(summary["reason"], "rejects");
    assert_eq!(summary["denied"], 12);
    // Denied whole: not sent.
    assert_eq!(summary["ladder"]["lists"], 0);
    assert_eq!(summary["ladder"]["quotes"], 0);
    assert_eq!(summary["ladder"]["lists_refused"], 2);
    assert_eq!(summary["transactions"], 0);
    assert_eq!(triggers(run_dir), ["nothing_rests", "nothing_rests"]);
    assert!(run.venue.rpc.sent().is_empty());
}

/// Dry-run: one `ladder` line per list a run would send, each list taken as
/// resting at once; at I = T and no balance cap; nothing sent.
#[tokio::test(start_paused = true)]
async fn ladder_a_dry_run_writes_one_ladder_line_per_list_it_would_send() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = ladder_config("");
    let at_r0 = drawn(&cfg, R0, cfg.target, None);
    let moved = drawn(&cfg, R0 + 0.01, cfg.target, None);
    let engine = LiveExecutionEngineConfig::default();
    let risk = LiveRiskEngineConfig::default();
    let reference = Box::new(HyperliquidPerp::sol());
    let (mut node, mut run) = stage_full(
        "ladder-dry-run",
        cfg,
        Vec::new(),
        engine,
        risk,
        Command::DryRun,
        reference,
    )
    .await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        let subscribed = || {
            let seen = run.subscribed.0.borrow();
            seen.iter().any(|(client, _)| client == HYPERLIQUID_CLIENT)
        };
        assert!(until(subscribed).await);
        reference_tick(R0, ts0);
        for _ in 0..5 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        for _ in 0..5 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let ladders = events_of(run_dir, "ladder");
    assert_eq!(triggers(run_dir), ["nothing_rests", "centre"]);
    let quotes: Vec<Vec<Quote>> = ladders.iter().map(line_quotes).collect();
    assert_eq!(quotes, [at_r0, moved]);
    assert_eq!(summary["mode"], "dry-run");
    assert!(all_orders(&run.seen).is_empty());
    assert!(run.venue.rpc.sent().is_empty());
}

/// `logs` confirmed at `slot` at the script's third status read: the list
/// stays in flight for two of the client's polls.
fn held(slot: u64, logs: Vec<String>) -> SendScript {
    SendScript {
        status: Seq::of([None, None, Some(confirmed_status(slot, None))]),
        ..SendScript::confirmed(slot, logs)
    }
}

/// Once the strategy subscribed the reference: R at `R0`.
async fn reference_at_r0(run: &Run, ts0: u64) {
    let subscribed = || {
        let seen = run.subscribed.0.borrow();
        seen.iter().any(|(client, _)| client == HYPERLIQUID_CLIENT)
    };
    assert!(
        until(subscribed).await,
        "the strategy subscribed the reference"
    );
    reference_tick(R0, ts0);
}

/// List A is in flight when R moves past `pause_move_bps`: the pause's mass
/// cancel covers none of it (the adapter's table holds no order of it, and
/// nothing is sent). A then lands and rests uncovered; the pause's next
/// decision mass cancels it. No list is sent while the pause holds.
#[tokio::test(start_paused = true)]
async fn ladder_a_list_in_flight_when_a_pause_begins_is_cancelled_once_it_lands() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.pause_move_bps = 5.0;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        held(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-pause", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        reference_at_r0(&run, ts0).await;
        assert!(decide_until(|| each_had(&run.seen, 0, 6, "Submitted")).await);
        // One decision: the pause, and its mass cancel.
        reference_tick(R0 + 0.1, ts0 + 500_000_000);
        venue_quote();
        assert!(
            until(|| each_had(&run.seen, 0, 6, "Accepted")).await,
            "list A lands"
        );
        rests(&run.venue, 906, 5_014, &a, SOL0);
        assert!(decide_until(|| each_had(&run.seen, 0, 6, "Canceled")).await);
        rests(&run.venue, 911, 5_027, &[], SOL0);
        for _ in 0..5 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    assert_eq!(ids.len(), 6, "{ids:?}");
    for id in &ids {
        assert_eq!(
            shown(seen, id),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{id}"
        );
    }
    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(
        whys,
        [
            "pause",
            "pause: a list landed after the mass cancel",
            "interrupted"
        ]
    );
    let ladders = events_of(run_dir, "ladder");
    assert_eq!(ladders.len(), 1);
    let paused_at = events_of(run_dir, "pause")[0]["ts"].as_u64().expect("ts");
    assert!(ladders[0]["ts"].as_u64().expect("ts") < paused_at);
    assert_eq!(summary["pauses"], 1);
    assert_eq!(summary["transactions"], 2);
    assert_eq!(run.venue.rpc.sent().len(), 2);
}

/// Ctrl-C while list A is in flight: the stop's mass cancel covers none of
/// it; once A lands, its orders are open and uncovered, and the exit sends
/// one more mass cancel, which takes them. The exit ends with nothing
/// outstanding.
#[tokio::test(start_paused = true)]
async fn ladder_a_stop_with_a_list_in_flight_cancels_the_list_once_it_lands() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = ladder_config("");
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        held(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-stop-in-flight", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        reference_at_r0(&run, ts0).await;
        assert!(decide_until(|| each_had(&run.seen, 0, 6, "Submitted")).await);
        // One decision: the stop, and its mass cancel.
        run.interrupt.store(true, Relaxed);
        venue_quote();
        assert!(
            until(|| each_had(&run.seen, 0, 6, "Accepted")).await,
            "list A lands"
        );
        rests(&run.venue, 906, 5_014, &a, SOL0);
        assert!(
            decide_until(|| run.outcome.borrow().done).await,
            "the exit ended"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let open = node
        .kernel()
        .cache()
        .borrow()
        .orders_open(None, None, None, None, None)
        .len();
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    assert_eq!(open, 0);
    let ids = all_orders(seen);
    assert_eq!(ids.len(), 6, "{ids:?}");
    for id in &ids {
        assert_eq!(
            shown(seen, id),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{id}"
        );
    }
    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(whys, ["interrupted", "exit: an order is still open"]);
    assert_eq!(events_of(run_dir, "exit_clear").len(), 1);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["mass_cancels"], 2);
    assert_eq!(summary["transactions"], 2);
    assert_eq!(run.venue.rpc.sent().len(), 2);
}

/// Pushes a venue quote (one decision), then sleeps 100 ms of the node's
/// clock and 20 ms of real time, until `cond` holds, 10 s of real time at
/// most; whether it did. The steer file's reader and the run log's writer
/// are threads of real time.
async fn decide_until_real(cond: impl FnMut() -> bool) -> bool {
    until_real(venue_quote, cond).await
}

/// [`decide_until_real`] with `each` in the place of the venue quote.
async fn until_real(each: impl Fn(), mut cond: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !cond() {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        each();
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

/// `bytes` written to `path` by a temp file renamed onto it, as a writer of
/// the steer file writes it.
fn put(path: &Path, bytes: &[u8]) {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes).expect("the temp file");
    std::fs::rename(&tmp, path).expect("the rename");
}

/// The steer document of the test: the config's numbers but two asks.
const STEER_7: &str = r#"{"seq": 7,
  "bid": {"near": 1, "far": 3, "tilt": 10000, "count": 3, "budget": 4.8},
  "ask": {"near": 1, "far": 3, "tilt": 10000, "count": 2, "budget": 0.06}}"#;

/// No steer file: list A of the config's numbers. A valid steer document
/// (seq 7): one `steer` event and one list, B, of its numbers. A document
/// cut short: one `steer_refused` event and no list. The file removed: no
/// event and no list.
#[tokio::test(start_paused = true)]
async fn ladder_a_steer_file_version_sends_one_list_and_a_refused_one_changes_nothing() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer";
    let steer_file = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("quoter-node")
        .join(test)
        .join("steer.json");
    let mut cfg = ladder_config("");
    if let Some(l) = cfg.ladder.as_mut() {
        l.steer_file = Some(steer_file.clone());
        l.steer_poll_ms = 10;
    }
    let doc = parse_steer(STEER_7.as_bytes()).expect("the steer document");
    assert_eq!(doc.seq, 7);
    let mut steered = cfg.clone();
    if let Some(l) = steered.ladder.as_mut() {
        l.numbers = doc.numbers;
    }
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    assert_eq!(b.iter().filter(|q| q.1 == 0).count(), 3);
    assert_eq!(b.iter().filter(|q| q.1 == 1).count(), 2);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, ladder_cancel_logs(&b, 5_050)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();
    let rounds = || async {
        for _ in 0..20 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, STEER_7.as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        put(&steer_file, b"{\"seq\": 8, \"bid\": ");
        assert!(
            decide_until_real(|| !events_of(&run.run_dir, "steer_refused").is_empty()).await,
            "the cut document refused"
        );
        rounds().await;
        assert_eq!(
            all_orders(&run.seen).len(),
            11,
            "no list for a refused document"
        );
        std::fs::remove_file(&steer_file).expect("removed");
        rounds().await;
        assert_eq!(
            all_orders(&run.seen).len(),
            11,
            "no list for a removed file"
        );
        interrupt_and_exit(&run).await;
        rests(&run.venue, 926, 5_056, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let steers = events_of(run_dir, "steer");
    assert_eq!(steers.len(), 1, "{steers:?}");
    assert_eq!(steers[0]["seq"], 7);
    assert_eq!(steers[0]["ask"]["count"], 2);
    assert_eq!(events_of(run_dir, "steer_refused").len(), 1);
    let ladders = events_of(run_dir, "ladder");
    let seqs: Vec<Value> = ladders.iter().map(|l| l["seq"].clone()).collect();
    assert_eq!(seqs, [Value::Null, json!(7)]);
    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers"]);
    let as_quotes = |p: &[Resting]| {
        p.iter()
            .map(|(_, side, size, price)| Quote {
                side: *side,
                price: *price,
                size: *size,
            })
            .collect::<Vec<Quote>>()
    };
    let quotes: Vec<Vec<Quote>> = ladders.iter().map(line_quotes).collect();
    assert_eq!(quotes, [as_quotes(&a), as_quotes(&b)]);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 2);
    assert_eq!(summary["ladder"]["steer_versions"], 1);
    assert_eq!(summary["ladder"]["steer_refused"], 1);
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// `cfg` with the steer file of `test`, read every 10 ms; the file's path;
/// and that config with the numbers of [`STEER_7`] as its table's.
fn steered_by(test: &str, mut cfg: Config) -> (Config, PathBuf, Config) {
    let steer_file = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("quoter-node")
        .join(test)
        .join("steer.json");
    let ladder = cfg.ladder.as_mut().expect("a ladder config");
    ladder.steer_file = Some(steer_file.clone());
    ladder.steer_poll_ms = 10;
    let mut steered = cfg.clone();
    let doc = parse_steer(STEER_7.as_bytes()).expect("the steer document");
    steered.ladder.as_mut().expect("a ladder config").numbers = doc.numbers;
    (cfg, steer_file, steered)
}

/// [`STEER_7`] with `field` after its `seq`.
fn steer_7_with(field: &str) -> Vec<u8> {
    let text = STEER_7.replace("\"seq\": 7,", &format!("\"seq\": 7, {field},"));
    assert_ne!(text, STEER_7);
    text.into_bytes()
}

/// Twenty decisions, over 400 ms of real time.
async fn decide_twenty_real() {
    for _ in 0..20 {
        venue_quote();
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `(requote_steps, min_action_gap_ms)` of each `steer` event.
fn steered_settings(run_dir: &Path) -> Vec<(Value, Value)> {
    events_of(run_dir, "steer")
        .iter()
        .map(|s| (s["requote_steps"].clone(), s["min_action_gap_ms"].clone()))
        .collect()
}

/// The config's `requote_steps` is 1. List A rests; a steer document with
/// `requote_steps` 3: list B, of its numbers. R moves two steps: no list.
/// The same document without the field: list C, at R.
#[tokio::test(start_paused = true)]
async fn ladder_a_steered_requote_steps_is_in_force_until_a_document_without_it() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer-steps";
    let (cfg, steer_file, steered) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    let c = placed(&drawn(&steered, R0 + 0.01, SOL0, Some(WALLET)), 821);
    assert_eq!((a.len(), b.len(), c.len()), (6, 5, 5));
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&b), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_060)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, &steer_7_with("\"requote_steps\": 3"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 11, "no list two steps away");
        put(&steer_file, STEER_7.as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 11, 5, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_056, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_066, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers", "numbers"]);
    assert_eq!(
        steered_settings(run_dir),
        [(json!(3), json!(0)), (json!(1), json!(0))]
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
    assert_eq!(summary["ladder"]["steer_versions"], 2);
}

/// List A rests; a steer document of `side` alone, two orders, its limit 1%
/// farther than R: list B, at the limit. R moves four steps, two toward the
/// limit and two away: no list. The limit 20% away: the mass cancel takes B
/// off, one `waiting` event, nothing is placed and the run goes on. Ctrl-C:
/// nothing rests, nothing is sent.
async fn a_side_waits_at_its_limit(test: &str, side: u8) {
    let _one_node = ONE_NODE.lock().await;
    let (cfg, steer_file, mut steered) = steered_by(test, ladder_config(""));
    let bid = side == 0;
    let doc = |seq: u64, limit: f64| {
        let side = |count: u32, budget: f64, limit: Value| {
            json!({"near": 1, "far": 3, "tilt": 10000, "count": count,
                   "budget": budget, "limit": limit})
        };
        let (bids, asks) = if bid {
            (side(2, 4.8, json!(limit)), side(0, 0.0, Value::Null))
        } else {
            (side(0, 0.0, Value::Null), side(2, 0.06, json!(limit)))
        };
        json!({"seq": seq, "bid": bids, "ask": asks}).to_string()
    };
    let (near, far) = if bid { (76.0, 61.4) } else { (77.5, 92.1) };
    let parsed = parse_steer(doc(8, near).as_bytes()).expect("the steer document");
    steered.ladder.as_mut().expect("a ladder config").numbers = parsed.numbers;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    let away = if bid { -2 } else { 2 } * 5_000_000;
    let at: Vec<(u8, i64)> = b.iter().map(|o| (o.1, o.3)).collect();
    assert_eq!(at, [(side, to_raw(near)), (side, to_raw(near) + away)]);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, ladder_cancel_logs(&b, 5_040)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, doc(8, near).as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 2, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        for (k, r) in [R0 + 0.01, R0 - 0.01].into_iter().enumerate() {
            reference_tick(r, ts0 + (k as u64 + 1) * 500_000_000);
            decide_twenty_real().await;
            assert_eq!(all_orders(&run.seen).len(), 8, "no list at {r}");
        }
        put(&steer_file, doc(9, far).as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 2, "Canceled")).await,
            "B is taken off"
        );
        rests(&run.venue, 926, 5_050, &[], SOL0);
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 8, "nothing out of reach");
        assert!(run.outcome.borrow().reason.is_none(), "the run goes on");
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers"]);
    let ladders = events_of(run_dir, "ladder");
    let none = json!({"bid": false, "ask": false});
    let this = json!({"bid": bid, "ask": !bid});
    assert_eq!(ladders[0]["at_limit"], none);
    assert_eq!(ladders[1]["at_limit"], this);
    let waiting = events_of(run_dir, "waiting");
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(
        (&waiting[0]["bid"], &waiting[0]["ask"]),
        (&this["bid"], &this["ask"])
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 2);
}

#[tokio::test(start_paused = true)]
async fn ladder_the_asks_wait_at_their_limit_and_off_the_book_when_it_is_too_far() {
    a_side_waits_at_its_limit("ladder-limit-ask", 1).await;
}

#[tokio::test(start_paused = true)]
async fn ladder_the_bids_wait_at_their_limit_and_off_the_book_when_it_is_too_far() {
    a_side_waits_at_its_limit("ladder-limit-bid", 0).await;
}

/// The config's `min_action_gap_ms` is 0. List A rests; a steer document
/// with a gap of a day: list B, of its numbers, at once. R moves two steps:
/// no list. The same document without the field: list C.
#[tokio::test(start_paused = true)]
async fn ladder_a_steered_min_action_gap_ms_holds_a_redraw_until_a_document_without_it() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer-gap";
    let (cfg, steer_file, steered) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    let c = placed(&drawn(&steered, R0 + 0.01, SOL0, Some(WALLET)), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&b), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_060)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(
            &steer_file,
            &steer_7_with("\"min_action_gap_ms\": 86400000"),
        );
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 11, "no redraw within the gap");
        put(&steer_file, STEER_7.as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 11, 5, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_056, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_066, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers", "numbers"]);
    assert_eq!(
        steered_settings(run_dir),
        [(json!(1), json!(86_400_000)), (json!(1), json!(0))]
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
}

/// The config's `min_action_gap_ms` is 0. List A rests; a steer document with
/// `requote_taken` 1 and a gap of a day: list B, of its numbers, at once. R
/// moves two steps: no list, within the day. Another trader's swap takes half
/// of B's nearest ask: no list. A second one takes the other half: list C
/// (`taken`), within the day, at R and the inventory after both. B's nearest
/// bid and its other ask are at a price and of a size of C's: they stay, with
/// their order ids, and C takes off the two other bids and places three
/// orders.
#[tokio::test(start_paused = true)]
async fn ladder_under_requote_taken_a_fill_redraws_at_the_mark_and_the_gap_holds_the_price_alone() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer-taken";
    let (cfg, steer_file, steered) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    // B's nearest ask, the first after its three bids.
    let hit = b[3];
    assert_eq!((b.len(), b[2].1, hit.1, hit.2 % 2), (5, 0, 1, 0));
    let half = hit.2 / 2;
    let mut b_part = b.clone();
    b_part[3].2 = half;
    let b_left: Vec<Resting> = b.iter().copied().filter(|o| o.0 != hit.0).collect();
    let (sol1, sol2) = (SOL0 - half, SOL0 - hit.2);
    let c = placed(&drawn(&steered, R0 + 0.01, sol2, Some(WALLET)), 821);
    assert_eq!(c.len(), 5);
    // Two steps up: C's farthest bid is B's nearest, C's nearest ask B's other.
    let same = |x: Resting, y: Resting| (x.1, x.2, x.3) == (y.1, y.2, y.3);
    assert!(same(b[0], c[2]) && same(b[4], c[3]), "{b:?} {c:?}");
    let new: Vec<Resting> = [c[0], c[1], c[4]]
        .into_iter()
        .zip(821..)
        .map(|((_, side, qty, price), id)| (id, side, qty, price))
        .collect();
    let mut c_rests = vec![b[0], b[4]];
    c_rests.extend(&new);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(
            925,
            partial_replace_lines(65, 0, &taken_off(&b[1..3]), &new, 5_050),
        ),
        SendScript::confirmed(935, ladder_cancel_logs(&c_rests, 5_070)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(
            &steer_file,
            &steer_7_with("\"requote_taken\": 1, \"min_action_gap_ms\": 86400000"),
        );
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 11, "the price waits the gap");

        let ask = all_orders(&run.seen)[9].clone();
        let fills = |n: usize| {
            let all = kinds(&run.seen, &ask);
            all.iter().filter(|k| **k == "Filled").count() == n
        };
        let swap = swap_logs_on(1, hit.0, hit.3, half, 5_040);
        run.venue.lands("SWAP-1", 918, &swap);
        rests(&run.venue, 919, 5_043, &b_part, sol1);
        run.venue.hints("SWAP-1", 918, &swap);
        assert!(until(|| fills(1)).await, "half of the ask filled");
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 11, "no redraw under the mark");

        let swap = swap_logs_on(1, hit.0, hit.3, half, 5_044);
        run.venue.lands("SWAP-2", 921, &swap);
        rests(&run.venue, 922, 5_047, &b_left, sol2);
        run.venue.hints("SWAP-2", 921, &swap);
        assert!(until(|| fills(2)).await, "the ask filled");
        assert!(
            decide_until_real(|| each_had(&run.seen, 11, 3, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_058, &c_rests, sol2);
        decide_twenty_real().await;
        let all = all_orders(&run.seen);
        assert_eq!(all.len(), 14, "{all:?}");
        let sent = run.venue.rpc.sent();
        let off: Vec<Option<Vec<i64>>> = sent[..3].iter().map(|tx| named_off(tx)).collect();
        assert_eq!(off, [None, None, Some(vec![b[1].0, b[2].0])]);
        // B's bids, then its asks; the first ask is the one filled.
        for (id, off) in all[6..11].iter().zip([false, true, true, false, false]) {
            assert_eq!(kinds(&run.seen, id).contains(&"Canceled"), off, "{id}");
        }
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_076, &[], sol2);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers", "taken"]);
    let display = |raw: i64| raw as f64 / 1e9;
    let steer = &events_of(run_dir, "steer")[0];
    assert_eq!(steer["requote_taken"], 1.0);
    let taken: Vec<(Value, Value, Value)> = events_of(run_dir, "taken")
        .iter()
        .map(|t| (t["side"].clone(), t["taken"].clone(), t["mark"].clone()))
        .collect();
    let of = |raw: i64| (json!("ask"), json!(display(raw)), json!(display(hit.2)));
    assert_eq!(taken, [of(half), of(hit.2)]);
    let ladders = events_of(run_dir, "ladder");
    let nearest = |l: &[Resting]| json!({"bid": display(l[0].2), "ask": display(l[3].2)});
    assert_eq!(ladders[0]["mark"], Value::Null);
    assert_eq!(ladders[1]["mark"], nearest(&b));
    assert_eq!(ladders[2]["mark"], nearest(&c));
    assert_eq!(ladders[2]["moved"], json!({"bid": 2, "ask": 2}));
    assert_eq!(
        ladders[2]["taken"],
        json!({"bid": 0.0, "ask": display(hit.2)})
    );
    assert_eq!(line_quotes(&ladders[2]), quotes_of(&c));
    // A's asks are at three prices, B's at two, each of more: B keeps none.
    assert_eq!(
        ladders[1]["orders"],
        orders_line([0, 0, 3, 3], [0, 0, 2, 3])
    );
    assert_eq!(
        ladders[2]["orders"],
        orders_line([1, 0, 2, 2], [1, 0, 1, 0])
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["sell"]["fills"], 2);
    assert_eq!(summary["ladder"]["lists"], 3);
}

/// The venue order ids the list of a sent transaction names to come off, or
/// `None` when it takes every order off: the instruction's flags at byte 3
/// (bit 0: every order), its number of quotes at byte 12, then from byte 32
/// 8 B a quote and, of a list that names orders, 8 B an id (0: none).
fn named_off(tx: &str) -> Option<Vec<i64>> {
    let ixs = sent_instructions(tx);
    let mut lists = ixs.iter().map(|(_, _, data)| data).filter(|d| d[0] == 88);
    let (Some(data), None) = (lists.next(), lists.next()) else {
        panic!("one instruction 88: {ixs:?}");
    };
    let (ids, rest) = data[32 + 8 * usize::from(data[12])..].as_chunks::<8>();
    assert_eq!(rest, [0; 0], "whole ids");
    let ids = ids.iter().map(|id| i64::from_le_bytes(*id));
    let mut ids: Vec<i64> = ids.filter(|id| *id != 0).collect();
    ids.sort_unstable();
    if data[3] & 1 == 1 {
        assert_eq!(ids, [0; 0], "a list that takes every order off names none");
        return None;
    }
    Some(ids)
}

/// The `orders` of a `ladder` event: each side's `[stayed, filled_up, new,
/// canceled]`.
fn orders_line(bid: [usize; 4], ask: [usize; 4]) -> Value {
    let side = |[stayed, filled_up, new, canceled]: [usize; 4]| json!({"stayed": stayed, "filled_up": filled_up, "new": new, "canceled": canceled});
    json!({"bid": side(bid), "ask": side(ask)})
}

/// List A rests. A steer document of A's own numbers with `requote_taken` 1,
/// then 2: a `ladder` event each, its marks the version's, and nothing sent,
/// every order being right. R moves two steps: list B, which keeps an order a
/// side, is refused at its send. The next list, C, keeps none.
#[tokio::test(start_paused = true)]
async fn ladder_already_right_sends_nothing_and_a_refused_list_that_kept_orders_is_followed_by_a_whole_one(
) {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer-stands";
    let (cfg, steer_file, _) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let c = placed(&drawn(&cfg, R0 + 0.01, SOL0, Some(WALLET)), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        // B: refused at its send (`push_send` below), never confirmed.
        SendScript::default(),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&a), &c, 5_020)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_100)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Err(SendError::Definitive {
        reason: "custom program error: 0x82".to_owned(),
        err: Some(json!({"InstructionError": [2, {"Custom": 130}]})),
    }));
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        for taken in [1, 2] {
            let doc = String::from_utf8(steer_7_with(&format!("\"requote_taken\": {taken}")))
                .expect("utf-8")
                .replace("\"count\": 2", "\"count\": 3");
            put(&steer_file, doc.as_bytes());
            decide_twenty_real().await;
        }
        assert_eq!(all_orders(&run.seen).len(), 6, "every order is right");
        assert_eq!(run.venue.rpc.sent().len(), 1);

        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        assert!(decide_until_real(|| each_had(&run.seen, 6, 4, "Rejected")).await);
        assert!(decide_until_real(|| each_had(&run.seen, 10, 6, "Accepted")).await);
        rests(&run.venue, 926, 5_039, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(
        triggers(run_dir),
        ["nothing_rests", "numbers", "numbers", "centre", "centre"]
    );
    let ladders = events_of(run_dir, "ladder");
    let orders: Vec<Value> = ladders.iter().map(|l| l["orders"].clone()).collect();
    let both = |of: [usize; 4]| orders_line(of, of);
    assert_eq!(
        orders,
        [
            both([0, 0, 3, 0]),
            both([3, 0, 0, 0]),
            both([3, 0, 0, 0]),
            both([1, 0, 2, 2]),
            both([0, 0, 3, 3]),
        ]
    );
    let display = |raw: i64| raw as f64 / 1e9;
    let nearest = |n: usize| {
        let sum = |from: usize| a[from..from + n].iter().map(|o| o.2).sum();
        json!({"bid": display(sum(0)), "ask": display(sum(3))})
    };
    assert_eq!(ladders[1]["mark"], nearest(1));
    assert_eq!(ladders[2]["mark"], nearest(2));
    for id in &all_orders(&run.seen)[..6] {
        assert_eq!(
            shown(&run.seen, id),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{id}"
        );
    }
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
    assert_eq!(summary["ladder"]["lists_refused"], 1);
    assert_eq!(summary["transactions"], 4);
}

/// The config's `min_action_gap_ms` is 0. List A rests; a steer document of
/// both counts 0 and a gap of a day: one mass cancel, at once.
#[tokio::test(start_paused = true)]
async fn ladder_counts_of_0_mass_cancel_under_a_steered_min_action_gap_ms_of_a_day() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer-gap-pull";
    let (cfg, steer_file, _) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        let pull = String::from_utf8(steer_7_with("\"min_action_gap_ms\": 86400000"))
            .expect("utf-8")
            .replace("\"count\": 3", "\"count\": 0")
            .replace("\"count\": 2", "\"count\": 0");
        put(&steer_file, pull.as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the mass cancel takes A"
        );
        rests(&run.venue, 916, 5_027, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(whys, ["ladder: nothing to quote", "interrupted"]);
    assert_eq!(triggers(run_dir), ["nothing_rests"]);
    assert_eq!(steered_settings(run_dir), [(json!(1), json!(86_400_000))]);
    assert_eq!(summary["reason"], "interrupted");
}

/// The price step is 0.005. List A rests; a steer document with a range up to
/// 76.77, levels 1 to 3: list B, of its numbers alone. R moves to 0.004 from
/// the max, nearer than level 1: one mass cancel. R goes back and forth
/// between there and 0.01, nearer than level 3: nothing more. R moves to 0.02
/// from the max: list C, B's quotes.
#[tokio::test(start_paused = true)]
async fn ladder_a_range_pauses_at_the_nearest_level_and_resumes_at_the_farthest() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-range";
    let (cfg, steer_file, steered) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    let c = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, ladder_cancel_logs(&b, 5_040)),
        SendScript::confirmed(935, mass_replace_lines(65, 0, &[], &c, 5_060)),
        SendScript::confirmed(945, ladder_cancel_logs(&c, 5_080)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, &steer_7_with("\"range\": {\"max\": 76.77}"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        let mut ts = ts0;
        let mut to = |mid| {
            ts += 200_000_000;
            reference_tick(mid, ts);
        };
        to(76.766);
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Canceled")).await,
            "the mass cancel takes B"
        );
        rests(&run.venue, 926, 5_046, &[], SOL0);
        for _ in 0..3 {
            to(76.76);
            decide_twenty_real().await;
            to(76.766);
            decide_twenty_real().await;
        }
        assert_eq!(all_orders(&run.seen).len(), 11, "no list while paused");
        to(R0);
        assert!(
            decide_until_real(|| each_had(&run.seen, 11, 5, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 936, 5_077, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 946, 5_086, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(whys, ["range", "interrupted"]);
    assert_eq!(
        triggers(run_dir),
        ["nothing_rests", "numbers", "nothing_rests"]
    );
    let range = json!({"min": null, "max": 76.77});
    assert_eq!(events_of(run_dir, "steer")[0]["range"], range);
    for (kind, centre) in [("range_pause", 76.766), ("range_resume", R0)] {
        let events = events_of(run_dir, kind);
        assert_eq!(events.len(), 1, "{kind}: {events:?}");
        assert_eq!(events[0]["centre"], centre);
        assert_eq!(events[0]["range"], range);
        assert_eq!(events[0]["pause_steps"], 1);
        assert_eq!(events[0]["resume_steps"], 3);
    }
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
    assert_eq!(summary["ladder"]["range_pauses"], 1);
}

/// The range of the test above, paused; R moves to 0.01 from the max, where a
/// paused ladder stays paused. The same document under a new `seq`: list C.
#[tokio::test(start_paused = true)]
async fn ladder_a_new_version_between_the_range_s_two_lines_resumes() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-range-version";
    let (cfg, steer_file, steered) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    let c = placed(&drawn(&steered, 76.76, SOL0, Some(WALLET)), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, ladder_cancel_logs(&b, 5_040)),
        SendScript::confirmed(935, mass_replace_lines(65, 0, &[], &c, 5_060)),
        SendScript::confirmed(945, ladder_cancel_logs(&c, 5_080)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        let doc = steer_7_with("\"range\": {\"max\": 76.77}");
        put(&steer_file, &doc);
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        reference_tick(76.766, ts0 + 200_000_000);
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Canceled")).await,
            "the mass cancel takes B"
        );
        rests(&run.venue, 926, 5_046, &[], SOL0);
        reference_tick(76.76, ts0 + 400_000_000);
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 11, "no list while paused");
        let next = String::from_utf8(doc).expect("utf-8");
        put(
            &steer_file,
            next.replace("\"seq\": 7", "\"seq\": 8").as_bytes(),
        );
        assert!(
            decide_until_real(|| each_had(&run.seen, 11, 5, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 936, 5_077, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 946, 5_086, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    for kind in ["range_pause", "range_resume"] {
        assert_eq!(events_of(&run.run_dir, kind).len(), 1, "{kind}");
    }
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
    assert_eq!(summary["ladder"]["steer_versions"], 2);
}

/// A steer document of one ask of 0.06 SOL on level 1 and no bid, `seq` and
/// the `stop_after` given.
fn one_ask(seq: u64, stop_after: &str) -> Vec<u8> {
    format!(
        "{{\"seq\": {seq}, \"stop_after\": {stop_after},\n\
         \"bid\": {{\"near\": 1, \"far\": 1, \"tilt\": 10000, \"count\": 0, \"budget\": 4.8}},\n\
         \"ask\": {{\"near\": 1, \"far\": 1, \"tilt\": 10000, \"count\": 1, \"budget\": 0.06}}}}"
    )
    .into_bytes()
}

/// The one ask of [`one_ask`] at `R0` when its budget is `size` nano-SOL.
fn the_ask(cfg: &Config, inventory: i64, size: i64) -> Vec<Quote> {
    let mut cfg = cfg.clone();
    let mut numbers = parse_steer(&one_ask(1, "null"))
        .expect("a document")
        .numbers;
    numbers.ask.budget = size;
    cfg.ladder.as_mut().expect("a ladder config").numbers = numbers;
    let quotes = drawn(&cfg, R0, inventory, Some(WALLET));
    assert_eq!(quotes.iter().map(|q| q.size).collect::<Vec<_>>(), [size]);
    quotes
}

/// The run's `stop_after` events: each `(id, sol, sold, used_up.ask, done)`.
fn counts_of(run_dir: &Path) -> Vec<Value> {
    events_of(run_dir, "stop_after")
        .iter()
        .map(|e| json!([e["id"], e["sol"], e["sold"], e["used_up"]["ask"], e["done"]]))
        .collect()
}

/// The count's file holds one line, the run's last `stop_after` event.
fn file_is_the_last_count(steer_file: &Path, run_dir: &Path) {
    let text = std::fs::read_to_string(count_file(steer_file)).expect("the count's file");
    let line: Value = serde_json::from_str(&text).expect("one JSON line");
    assert_eq!(Some(&line), events_of(run_dir, "stop_after").last());
}

/// List A rests; a steer document of one ask of 0.06 SOL that may sell 0.05
/// in all: list B, one ask of 0.05. Its whole fill leaves nothing to sell:
/// done, and no list. The same count with 0.1 SOL: list C, one ask of the
/// 0.05 left.
#[tokio::test(start_paused = true)]
async fn ladder_a_side_that_sold_its_total_amount_rests_nothing_until_it_has_more() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-stop-after";
    let (cfg, steer_file, _) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&the_ask(&cfg, SOL0, Q), 811);
    let hit = b[0];
    let sol1 = SOL0 - Q;
    let c = placed(&the_ask(&cfg, sol1, Q), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &[], &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_050)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, &one_ask(1, "{\"id\": 1, \"sol\": 0.05}"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 1, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_029, &b, SOL0);
        let swap = swap_logs_on(1, hit.0, hit.3, hit.2, 5_030);
        run.venue.lands("SWAP-ASK", 918, &swap);
        rests(&run.venue, 919, 5_033, &[], sol1);
        run.venue.hints("SWAP-ASK", 918, &swap);
        assert!(
            until(|| each_had(&run.seen, 6, 1, "Filled")).await,
            "B's ask filled"
        );
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 7, "no list once sold");
        put(&steer_file, &one_ask(2, "{\"id\": 1, \"sol\": 0.1}"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 7, 1, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_043, &c, sol1);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_052, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let quotes: Vec<Vec<Quote>> = events_of(run_dir, "ladder")
        .iter()
        .map(line_quotes)
        .collect();
    assert_eq!(quotes, [quotes_of(&a), quotes_of(&b), quotes_of(&c)]);
    assert_eq!(
        counts_of(run_dir),
        [
            json!([1, 0.05, 0.0, false, false]),
            json!([1, 0.05, 0.05, false, false]),
            json!([1, 0.05, 0.05, true, true]),
            json!([1, 0.1, 0.05, true, true]),
            json!([1, 0.1, 0.05, false, false]),
        ]
    );
    let last = events_of(run_dir, "stop_after").pop().expect("an event");
    let got = (hit.3 as f64 * Q as f64 / 1e12).round() / 1e6;
    assert_eq!((&last["got"], &last["paid"]), (&json!(got), &json!(0.0)));
    file_is_the_last_count(&steer_file, run_dir);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["sell"]["fills"], 1);
    assert_eq!(summary["mass_cancels"], 1);
}

/// The config's `min_action_gap_ms` is 0. List A rests; a steer document of
/// one bid and one ask of 0.06 SOL that may sell 0.06 in all, with a gap of a
/// day: list B. A fill of 0.05 of the ask leaves 0.01, under one minimum
/// order: list C, the bid alone, without waiting that gap.
#[tokio::test(start_paused = true)]
async fn ladder_a_side_used_up_leaves_the_book_without_waiting_the_steered_gap() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-stop-after-gap";
    let (cfg, steer_file, _) = steered_by(test, ladder_config(""));
    let doc = "{\"seq\": 1, \"min_action_gap_ms\": 86400000,\n\
         \"stop_after\": {\"id\": 1, \"sol\": 0.06},\n\
         \"bid\": {\"near\": 1, \"far\": 1, \"tilt\": 10000, \"count\": 1, \"budget\": 4.8},\n\
         \"ask\": {\"near\": 1, \"far\": 1, \"tilt\": 10000, \"count\": 1, \"budget\": 0.06}}";
    let mut steered = cfg.clone();
    let numbers = parse_steer(doc.as_bytes()).expect("a document").numbers;
    steered.ladder.as_mut().expect("a ladder config").numbers = numbers;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    assert_eq!(b.iter().map(|o| o.1).collect::<Vec<_>>(), [0, 1]);
    let hit = b[1];
    let left = [b[0], (hit.0, hit.1, hit.2 - Q, hit.3)];
    let c = [(821, b[0].1, b[0].2, b[0].3)];
    let sol1 = SOL0 - Q;
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&left), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_050)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, doc.as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 2, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_031, &b, SOL0);
        let swap = swap_logs_on(1, hit.0, hit.3, Q, 5_032);
        run.venue.lands("SWAP-ASK", 918, &swap);
        rests(&run.venue, 919, 5_035, &left, sol1);
        run.venue.hints("SWAP-ASK", 918, &swap);
        assert!(
            decide_until_real(|| each_had(&run.seen, 8, 1, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_044, &c, sol1);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_052, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers", "closed"]);
    let last = events_of(run_dir, "ladder").pop().expect("a list");
    assert_eq!(line_quotes(&last), quotes_of(&c));
    assert_eq!(
        counts_of(run_dir),
        [
            json!([1, 0.06, 0.0, false, false]),
            json!([1, 0.06, 0.05, false, false]),
            json!([1, 0.06, 0.05, true, false]),
        ]
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
}

/// List A rests; a steer document of one ask of 0.05 SOL that may sell 0.1 in
/// all: list B. The count's file can then not be written: the ask's whole
/// fill changes the count, and the run stops, saying so; the file holds the
/// count from before the fill.
#[tokio::test(start_paused = true)]
async fn ladder_a_count_that_cannot_be_written_stops_the_run() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-stop-after-unsaved";
    let (cfg, steer_file, _) = steered_by(test, ladder_config(""));
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&the_ask(&cfg, SOL0, Q), 811);
    let hit = b[0];
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();
    let file = count_file(&steer_file);

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, &one_ask(1, "{\"id\": 1, \"sol\": 0.05}"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 1, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_029, &b, SOL0);
        assert!(decide_until_real(|| file.exists()).await, "a first count");
        // The file is first written beside itself, where a directory now is.
        let mut beside = file.clone().into_os_string();
        beside.push(".tmp");
        std::fs::create_dir(&beside).expect("the directory");
        let swap = swap_logs_on(1, hit.0, hit.3, hit.2, 5_030);
        run.venue.lands("SWAP-ASK", 918, &swap);
        rests(&run.venue, 919, 5_033, &[], SOL0 - Q);
        run.venue.hints("SWAP-ASK", 918, &swap);
        assert!(
            decide_until_real(|| run.outcome.borrow().done).await,
            "the run stopped"
        );
    })
    .await;
    ran.expect("node run");
    node.dispose();
    drop(node);
    assert!(!run.writer.close(Duration::from_secs(10)), "a write failed");
    assert!(!run.writer.replaced());
    let summary = run.outcome.borrow().summary.clone().expect("a summary");

    assert_eq!(summary["reason"], "count_unsaved");
    assert_eq!(summary["sell"]["fills"], 1);
    let held = saved(&file).expect("a count").line(0).expect("a line");
    assert_eq!((&held["id"], &held["sold"]), (&json!(1), &json!(0.0)));
    let last = events_of(&run.run_dir, "stop_after").pop();
    assert_eq!(last.expect("an event")["sold"], 0.05);
}

/// The count's file, of an earlier run, holds 0.03 SOL sold under id 1. A
/// steer document of that id and 0.06 SOL: list B, one ask of the 0.03 left.
/// Another id: list C, one ask of the whole 0.06.
#[tokio::test(start_paused = true)]
async fn ladder_a_run_goes_on_from_the_count_s_file_until_another_id() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-stop-after-saved";
    // Beside the run's directory, which `stage` empties.
    let (cfg, steer_file, _) = steered_by("ladder-stop-after-saved-steer", ladder_config(""));
    let dir = steer_file.parent().expect("a directory");
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).expect("the directory");
    let earlier = "{\"id\": 1, \"paid\": 0, \"got\": 2.3, \"bought\": 0, \"sold\": 0.03}";
    put(&count_file(&steer_file), earlier.as_bytes());
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&the_ask(&cfg, SOL0, 30_000_000), 811);
    let c = placed(&the_ask(&cfg, SOL0, 60_000_000), 821);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&b), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_050)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, &one_ask(1, "{\"id\": 1, \"sol\": 0.06}"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 1, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_029, &b, SOL0);
        put(&steer_file, &one_ask(2, "{\"id\": 2, \"sol\": 0.06}"));
        assert!(
            decide_until_real(|| each_had(&run.seen, 7, 1, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_044, &c, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_052, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let quotes: Vec<Vec<Quote>> = events_of(run_dir, "ladder")
        .iter()
        .map(line_quotes)
        .collect();
    assert_eq!(quotes, [quotes_of(&a), quotes_of(&b), quotes_of(&c)]);
    assert_eq!(
        counts_of(run_dir),
        [
            json!([1, 0.06, 0.03, false, false]),
            json!([2, 0.06, 0.0, false, false]),
        ]
    );
    file_is_the_last_count(&steer_file, run_dir);
    assert_eq!(summary["reason"], "interrupted");
}

/// Dry-run under a steer document with a total amount: the ladder is drawn
/// within it, and the count's file, a run's, is not written.
#[tokio::test(start_paused = true)]
async fn ladder_a_dry_run_does_not_write_the_count_s_file() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-stop-after-dry-run";
    let (cfg, steer_file, _) = steered_by(test, ladder_config(""));
    let ask = the_ask(&cfg, cfg.target, Q);
    let engine = LiveExecutionEngineConfig::default();
    let risk = LiveRiskEngineConfig::default();
    let reference = Box::new(HyperliquidPerp::sol());
    let (mut node, mut run) = stage_full(
        test,
        cfg,
        Vec::new(),
        engine,
        risk,
        Command::DryRun,
        reference,
    )
    .await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        reference_at_r0(&run, ts0).await;
        put(&steer_file, &one_ask(1, "{\"id\": 1, \"sol\": 0.05}"));
        decide_twenty_real().await;
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    ended(node, &mut run);
    let run_dir = &run.run_dir;

    let ladders = events_of(run_dir, "ladder");
    assert_eq!(ladders.last().map(line_quotes), Some(ask));
    assert_eq!(counts_of(run_dir), [json!([1, 0.05, 0.0, false, false])]);
    assert!(!count_file(&steer_file).exists());
}

/// The config's `min_action_gap_ms` is 0. List A rests, and a steer document
/// of the config's numbers has a gap of a day; R moves past
/// `pause_move_bps`, and the pause's mass cancel is refused at its send:
/// sent again at once, and that one takes the ladder.
#[tokio::test(start_paused = true)]
async fn ladder_a_refused_mass_cancel_does_not_wait_the_steered_min_action_gap_ms() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-steer-gap-refused";
    let (mut cfg, steer_file, steered) = steered_by(test, ladder_config(""));
    cfg.pause_move_bps = 5.0;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&steered, R0, SOL0, Some(WALLET)), 811);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        // The pause's mass cancel: refused at its send (`push_send` below).
        SendScript::default(),
        SendScript::confirmed(920, ladder_cancel_logs(&b, 5_040)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(mass_cancel_refused());
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(
            &steer_file,
            &steer_7_with("\"min_action_gap_ms\": 86400000"),
        );
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Accepted")).await,
            "list B rests, under the gap of a day"
        );
        rests(&run.venue, 916, 5_037, &b, SOL0);
        reference_tick(R0 + 0.1, ts0 + 500_000_000);
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 5, "Canceled")).await,
            "the mass cancel sent again"
        );
        rests(&run.venue, 921, 5_047, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(
        whys,
        ["pause", "pause: a mass cancel was refused", "interrupted"]
    );
    assert_eq!(triggers(run_dir), ["nothing_rests", "numbers"]);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(run.venue.rpc.sent().len(), 4);
}

/// `logs` confirmed at `slot` at the script's ninth status read: the list
/// stays in flight for eight of the client's polls.
fn held_long(slot: u64, logs: Vec<String>) -> SendScript {
    let mut statuses = vec![None; 8];
    statuses.push(Some(confirmed_status(slot, None)));
    SendScript {
        status: Seq::of(statuses),
        ..SendScript::confirmed(slot, logs)
    }
}

/// The quotes of `orders`.
fn quotes_of(orders: &[Resting]) -> Vec<Quote> {
    orders
        .iter()
        .map(|(_, side, size, price)| Quote {
            side: *side,
            price: *price,
            size: *size,
        })
        .collect()
}

/// A band of 0.09 SOL: the asks are capped at the room above its lower edge.
/// List A rests; R moves two steps and list B is sent, drawn at that
/// inventory. While B is in flight another trader's swap fills A's nearest
/// ask whole, and the fill is booked. B lands sized for the inventory before
/// the fill; the next decision sends list C (`closed`), whose asks sum to at
/// most the room at the inventory after the fill.
#[tokio::test(start_paused = true)]
async fn ladder_a_fill_of_the_replaced_ladder_before_the_list_lands_redraws_on_the_inventory_after_it(
) {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.band = 90_000_000;
    if let Some(l) = cfg.ladder.as_mut() {
        l.numbers.ask.budget = 120_000_000;
    }
    let room = |inventory: i64| inventory - (cfg.target - cfg.band);
    let asks = |qs: &[Quote]| -> i64 { qs.iter().filter(|q| q.side == 1).map(|q| q.size).sum() };
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&cfg, R0 + 0.01, SOL0, Some(WALLET)), 811);
    // A's nearest ask: the first of its asks.
    let hit = a[3];
    assert_eq!(hit.1, 1);
    let a_left: Vec<Resting> = a.iter().copied().filter(|o| o.0 != hit.0).collect();
    let sol1 = SOL0 - hit.2;
    let c = placed(&drawn(&cfg, R0 + 0.01, sol1, Some(WALLET)), 821);
    assert_eq!(
        asks(&quotes_of(&b)),
        room(SOL0),
        "B fills the room before the fill"
    );
    assert!(asks(&quotes_of(&b)) > room(sol1));
    let room_after = room(sol1);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        held_long(
            915,
            mass_replace_lines(65, 0, &taken_off(&a_left), &b, 5_020),
        ),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&b), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_100)),
    ];
    let (mut node, mut run) = stage("ladder-fill-in-flight", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        // One decision: list B, in flight.
        venue_quote();
        assert!(
            until(|| each_had(&run.seen, 6, 6, "Submitted")).await,
            "list B is sent"
        );
        let ask = all_orders(&run.seen)[3].clone();
        let swap = swap_logs_on(1, hit.0, hit.3, hit.2, 5_015);
        run.venue.lands("SWAP-ASK", 908, &swap);
        rests(&run.venue, 909, 5_018, &a_left, sol1);
        run.venue.hints("SWAP-ASK", 908, &swap);
        assert!(
            until(|| kinds(&run.seen, &ask).contains(&"Filled")).await,
            "A's ask filled"
        );
        assert!(!each_had(&run.seen, 6, 6, "Accepted"), "B not landed yet");
        assert!(
            until(|| each_had(&run.seen, 6, 6, "Accepted")).await,
            "list B lands"
        );
        rests(&run.venue, 916, 5_038, &b, sol1);
        assert!(
            decide_until(|| each_had(&run.seen, 12, 6, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_059, &c, sol1);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    assert_eq!(ids.len(), 18, "{ids:?}");
    assert_eq!(
        shown(seen, &ids[3]),
        ["Initialized", "Submitted", "Accepted", "Filled"]
    );
    assert_eq!(triggers(run_dir), ["nothing_rests", "centre", "closed"]);
    let quotes: Vec<Vec<Quote>> = events_of(run_dir, "ladder")
        .iter()
        .map(line_quotes)
        .collect();
    assert_eq!(quotes, [quotes_of(&a), quotes_of(&b), quotes_of(&c)]);
    assert!(
        asks(&quotes[2]) <= room_after,
        "{} > {room_after}",
        asks(&quotes[2])
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["sell"]["fills"], 1);
    assert_eq!(summary["ladder"]["lists"], 3);
}

/// Both sides wait at their limits, the asks at half the SOL balance. Another
/// trader's swap fills the nearest bid whole; before the account is read again a
/// decision sends list B (`closed`), its asks at half the balance before the
/// fill. Once the account is read, list C (`balance`): its asks at half the
/// balance after it, with the market still. Then no more.
#[tokio::test(start_paused = true)]
async fn ladder_a_side_at_its_limit_is_sized_on_the_balance_after_a_fill() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.band = 900_000_000;
    if let Some(l) = cfg.ladder.as_mut() {
        l.numbers.ask.budget = 800_000_000;
        l.numbers.limits = [Some(to_raw(76.5)), Some(to_raw(77.0))];
    }
    let asks = |qs: &[Resting]| -> i64 { qs.iter().filter(|q| q.1 == 1).map(|q| q.2).sum() };
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let hit = a[0];
    assert_eq!((hit.1, hit.3), (0, to_raw(76.5)));
    let a_left = a[1..].to_vec();
    let sol1 = SOL0 + hit.2;
    let b = placed(&drawn(&cfg, R0, sol1, Some(WALLET)), 811);
    let after = Balances {
        sol: sol1,
        ..WALLET
    };
    let c = placed(&drawn(&cfg, R0, sol1, Some(after)), 821);
    assert!(asks(&b) <= SOL0 / 2 && asks(&c) > asks(&b) && asks(&c) <= sol1 / 2);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(
            915,
            mass_replace_lines(65, 0, &taken_off(&a_left), &b, 5_020),
        ),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&b), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c, 5_100)),
    ];
    let (mut node, mut run) = stage("ladder-limit-balance", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        let bid = all_orders(&run.seen)[0].clone();
        let swap = swap_logs_on(0, hit.0, hit.3, hit.2, 5_015);
        run.venue.lands("SWAP-BID", 908, &swap);
        run.venue.hints("SWAP-BID", 908, &swap);
        assert!(
            until(|| kinds(&run.seen, &bid).contains(&"Filled")).await,
            "the bid filled"
        );
        // The account still reads as at slot 906.
        assert!(
            decide_until(|| each_had(&run.seen, 6, 6, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_038, &b, sol1);
        assert!(
            decide_until(|| each_had(&run.seen, 12, 6, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_059, &c, sol1);
        decide_twenty_real().await;
        assert_eq!(all_orders(&run.seen).len(), 18, "no list after C");
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], sol1);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "closed", "balance"]);
    let quotes: Vec<Vec<Quote>> = events_of(run_dir, "ladder")
        .iter()
        .map(line_quotes)
        .collect();
    assert_eq!(quotes, [quotes_of(&a), quotes_of(&b), quotes_of(&c)]);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 3);
}

/// The same race under a steer file's `min_action_gap_ms` of a day. List B is
/// the file's first; it lands after A's nearest ask was filled, and its asks,
/// filled whole, would take the inventory below the band: list C goes without
/// waiting the day. C's asks fill the room to the band; a fill of one while C
/// rests leaves them inside it, and the day holds: no list.
#[tokio::test(start_paused = true)]
async fn ladder_a_side_past_the_band_does_not_wait_the_steered_gap() {
    let _one_node = ONE_NODE.lock().await;
    let test = "ladder-past-band";
    let mut cfg = ladder_config("");
    cfg.band = 90_000_000;
    if let Some(l) = cfg.ladder.as_mut() {
        l.numbers.ask.budget = 120_000_000;
    }
    let (cfg, steer_file, _) = steered_by(test, cfg);
    let doc = r#"{"seq": 1, "min_action_gap_ms": 86400000,
      "bid": {"near": 1, "far": 3, "tilt": 10000, "count": 3, "budget": 4.8},
      "ask": {"near": 1, "far": 3, "tilt": 10000, "count": 3, "budget": 0.12}}"#;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 811);
    // The nearest ask of a ladder, and the ladder without it.
    let without = |l: &[Resting]| -> (Resting, Vec<Resting>) {
        assert_eq!((l[2].1, l[3].1), (0, 1));
        let left = l.iter().copied().filter(|o| o.0 != l[3].0).collect();
        (l[3], left)
    };
    let (hit_a, a_left) = without(&a);
    let sol1 = SOL0 - hit_a.2;
    let c = placed(&drawn(&cfg, R0, sol1, Some(WALLET)), 821);
    let (hit_c, c_left) = without(&c);
    let sol2 = sol1 - hit_c.2;
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        held_long(
            915,
            mass_replace_lines(65, 0, &taken_off(&a_left), &b, 5_020),
        ),
        SendScript::confirmed(925, mass_replace_lines(65, 0, &taken_off(&b), &c, 5_040)),
        SendScript::confirmed(935, ladder_cancel_logs(&c_left, 5_100)),
    ];
    let (mut node, mut run) = stage(test, cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        put(&steer_file, doc.as_bytes());
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 6, "Submitted")).await,
            "list B is sent"
        );
        let filled = |k: usize| kinds(&run.seen, &all_orders(&run.seen)[k]).contains(&"Filled");
        let swap = swap_logs_on(1, hit_a.0, hit_a.3, hit_a.2, 5_015);
        run.venue.lands("SWAP-A", 908, &swap);
        rests(&run.venue, 909, 5_018, &a_left, sol1);
        run.venue.hints("SWAP-A", 908, &swap);
        assert!(until(|| filled(3)).await, "A's ask filled");
        assert!(!each_had(&run.seen, 6, 6, "Accepted"), "B not landed yet");
        assert!(
            until(|| each_had(&run.seen, 6, 6, "Accepted")).await,
            "list B lands"
        );
        rests(&run.venue, 916, 5_038, &b, sol1);
        assert!(
            decide_until_real(|| each_had(&run.seen, 12, 6, "Accepted")).await,
            "list C rests"
        );
        rests(&run.venue, 926, 5_059, &c, sol1);
        let swap = swap_logs_on(1, hit_c.0, hit_c.3, hit_c.2, 5_060);
        run.venue.lands("SWAP-C", 928, &swap);
        rests(&run.venue, 929, 5_063, &c_left, sol2);
        run.venue.hints("SWAP-C", 928, &swap);
        assert!(until(|| filled(15)).await, "C's ask filled");
        decide_twenty_real().await;
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], sol2);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    assert_eq!(
        triggers(&run.run_dir),
        ["nothing_rests", "numbers", "closed"]
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["sell"]["fills"], 2);
    assert_eq!(run.venue.rpc.sent().len(), 4);
}

/// The venue's refusal of a mass cancel at its send: one
/// `OrderCancelRejected` per order it covered.
fn mass_cancel_refused() -> Result<(), SendError> {
    Err(SendError::Definitive {
        reason: "custom program error: 0x65".to_owned(),
        err: Some(json!({"InstructionError": [2, {"Custom": 101}]})),
    })
}

/// List A rests; R moves past `pause_move_bps`, and the pause's mass cancel
/// is refused at its send. The next decision under the pause sends it again
/// (no gap here), and that one takes A; nothing more while the pause holds.
#[tokio::test(start_paused = true)]
async fn ladder_a_refused_mass_cancel_under_a_pause_is_sent_again() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.pause_move_bps = 5.0;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        // The pause's mass cancel: refused at its send (`push_send` below).
        SendScript::default(),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-mass-cancel-refused", cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(mass_cancel_refused());
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        // One decision: the pause, and its mass cancel.
        reference_tick(R0 + 0.1, ts0 + 500_000_000);
        venue_quote();
        assert!(
            until(|| each_had(&run.seen, 0, 6, "CancelRejected")).await,
            "the mass cancel refused"
        );
        assert!(
            decide_until(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the mass cancel sent again"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
        for _ in 0..5 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    assert_eq!(ids.len(), 6, "{ids:?}");
    for id in &ids {
        assert_eq!(
            shown(seen, id),
            [
                "Initialized",
                "Submitted",
                "Accepted",
                "CancelRejected",
                "Canceled"
            ],
            "{id}"
        );
    }
    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(
        whys,
        ["pause", "pause: a mass cancel was refused", "interrupted"]
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["cancels_refused"], 6);
    assert_eq!(summary["mass_cancels"], 3);
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// `max_cancel_refused_in_row` = 1: the pause's mass cancel is refused, and
/// so is the one the next decision sends; the decision after stops the run
/// with `cancel_refused`, and the exit's mass cancel takes A.
#[tokio::test(start_paused = true)]
async fn ladder_more_refused_mass_cancels_in_a_row_than_the_limit_stop_the_run() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("max_cancel_refused_in_row = 1\n");
    cfg.pause_move_bps = 5.0;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        // Two mass cancels refused at their send (`push_send` below).
        SendScript::default(),
        SendScript::default(),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-cancel-refused-stop", cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(mass_cancel_refused());
    run.venue.rpc.push_send(mass_cancel_refused());
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        reference_tick(R0 + 0.1, ts0 + 500_000_000);
        assert!(
            decide_until(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the exit's mass cancel takes A"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
        assert!(
            decide_until(|| run.outcome.borrow().done).await,
            "the exit ended"
        );
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    for id in &all_orders(seen) {
        let refused = kinds(seen, id)
            .iter()
            .filter(|k| **k == "CancelRejected")
            .count();
        assert_eq!(refused, 2, "{id}");
    }
    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(
        whys,
        [
            "pause",
            "pause: a mass cancel was refused",
            "cancel_refused"
        ]
    );
    assert_eq!(summary["reason"], "cancel_refused");
    assert_eq!(summary["cancels_refused"], 12);
    assert_eq!(events_of(run_dir, "exit_clear").len(), 1);
}

/// The stop's mass cancel is refused at its send and list A still rests: the
/// exit sends another five seconds after it (of real time, the quoter's
/// clock), whatever `min_action_gap_ms` is (a day here), and that one takes
/// A.
#[tokio::test(start_paused = true)]
async fn ladder_a_mass_cancel_refused_at_the_exit_is_sent_again() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.min_action_gap_ms = 86_400_000;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        // The stop's mass cancel: refused at its send (`push_send` below).
        SendScript::default(),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-exit-refused", cfg, sends).await;
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(mass_cancel_refused());
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        // One decision: the stop, and its mass cancel.
        run.interrupt.store(true, Relaxed);
        venue_quote();
        assert!(
            until(|| each_had(&run.seen, 0, 6, "CancelRejected")).await,
            "the mass cancel refused"
        );
        assert!(
            decide_until_real(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the mass cancel sent again"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
        assert!(
            decide_until(|| run.outcome.borrow().done).await,
            "the exit ended"
        );
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(whys, ["interrupted", "exit: an order is still open"]);
    assert_eq!(events_of(run_dir, "exit_clear").len(), 1);
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// The bid of a process before this one, on the book when the node starts:
/// the node holds it as an external order, whose events no strategy hears.
fn a_bid_of_before(venue: &Venue) {
    let bid = (700, 0, Q, venue_raw(VENUE_BID));
    rests(venue, 900, 5_000, &[bid], SOL0);
}

/// `run --cancel-resting` over a bid of a process before it: the clearing
/// mass cancel is refused at its send, and another one takes the bid five
/// seconds after it.
#[tokio::test(start_paused = true)]
async fn a_clearing_mass_cancel_refused_at_the_start_is_sent_again() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = test_config(1000.0);
    // Cleared, the quoter warms up until the test stops it.
    cfg.warmup_s = 3600.0;
    let sends = vec![
        SendScript::default(),
        SendScript::confirmed(910, mass_cancel_logs(&[700], 5_010)),
    ];
    let engine = LiveExecutionEngineConfig::default();
    let risk = LiveRiskEngineConfig::default();
    let reference = Box::new(HyperliquidPerp::sol());
    let command = Command::CancelResting;
    let test = "cancel-resting-refused";
    let (mut node, mut run) = stage_full(test, cfg, sends, engine, risk, command, reference).await;
    a_bid_of_before(&run.venue);
    run.venue.rpc.push_send(mass_cancel_refused());
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        reference_at_r0(&run, ts0).await;
        let had = |kind| kinds(&run.seen, "0-700").contains(&kind);
        assert!(
            decide_until(|| had("CancelRejected")).await,
            "the mass cancel refused"
        );
        assert!(
            decide_until_real(|| had("Canceled")).await,
            "the mass cancel sent again"
        );
        rests(&run.venue, 911, 5_012, &[], SOL0);
        for _ in 0..5 {
            venue_quote();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    ended(node, &mut run);
    let run_dir = &run.run_dir;

    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(
        whys,
        [
            "cancel-resting at start",
            "cancel-resting: an order is still open"
        ]
    );
    assert_eq!(events_of(run_dir, "cleared").len(), 1);
    assert_eq!(run.venue.rpc.sent().len(), 2);
}

/// `cancel-all` over the same bid: its mass cancel is refused at its send,
/// and another one takes the bid five seconds after it.
#[tokio::test(start_paused = true)]
async fn a_cancel_all_refused_is_sent_again() {
    let _one_node = ONE_NODE.lock().await;
    let sends = vec![
        SendScript::default(),
        SendScript::confirmed(910, mass_cancel_logs(&[700], 5_010)),
    ];
    let engine = LiveExecutionEngineConfig::default();
    let (mut node, venue, _) = node_over(sends, engine, LiveRiskEngineConfig::default()).await;
    a_bid_of_before(&venue);
    venue.rpc.push_send(mass_cancel_refused());
    let report = Rc::new(RefCell::new(Report::default()));
    node.add_strategy(OneShot::new(
        strategy_core("CANCEL-ALL-001"),
        Task::CancelAll,
        InstrumentId::from(INSTRUMENT_ID),
        account_id(),
        Arc::new(AtomicBool::new(false)),
        report.clone(),
    ))
    .expect("strategy");
    let seen = order_events();

    let ran = play(&mut node, async {
        // The command decides on its own timer.
        let canceled = || kinds(&seen, "0-700").contains(&"Canceled");
        assert!(
            until_real(|| (), canceled).await,
            "the mass cancel sent again"
        );
        rests(&venue, 911, 5_012, &[], SOL0);
        assert!(until_real(|| (), || report.borrow().done).await, "the end");
    })
    .await;
    ran.expect("node run");
    node.dispose();

    let report = report.borrow();
    assert_eq!(
        report.lines,
        [
            "open before the mass cancel: [\"0-700\"]",
            "mass cancel sent again: [\"0-700\"] open",
            "nothing open after the mass cancel",
        ]
    );
    assert!(report.ok);
    assert_eq!(venue.rpc.sent().len(), 2);
}

/// The endpoint's blockhash is the `k`th from now on: two mass cancels signed
/// under it are one transaction.
fn one_blockhash(venue: &Venue, k: u8) {
    let hash = bs58::encode([k; 32]).into_string();
    venue.rpc.set_blockhashes(Seq::of([(hash, BLOCKHASH_LVBH)]));
}

/// Sent, and never seen again: its blockhash does not expire either.
fn lost() -> SendScript {
    SendScript {
        status: Seq::of([None]),
        ..SendScript::default()
    }
}

/// Whether the orders `from..from + 6` each had `n` `CancelRejected` or more.
fn refused_times(seen: &Seen, from: usize, n: usize) -> bool {
    let refused = |id: &String| {
        let all = kinds(seen, id);
        all.iter().filter(|k| **k == "CancelRejected").count()
    };
    list_of(seen, from, 6).is_some_and(|ids| ids.iter().all(|id| refused(id) >= n))
}

/// The run's mass cancels: when, and why.
fn mass_cancels_of(run_dir: &Path) -> Vec<(u64, String)> {
    let of = |m: &Value| {
        let why = m["why"].as_str().expect("a why").to_owned();
        (m["ts"].as_u64().expect("a time"), why)
    };
    events_of(run_dir, "mass_cancel").iter().map(of).collect()
}

/// Two bounds a move of R crosses one after the other: a pause at 5 bps, a
/// fair-value gap at 20.
fn two_bounds(cfg: &mut Config) {
    cfg.pause_move_bps = 5.0;
    cfg.max_fair_gap_bps = 20.0;
}

/// Under [`two_bounds`], with `sent` transactions out: R moves 13 bps, one
/// decision, and the pause's mass cancel goes out.
async fn a_pause_starts(run: &Run, ts0: u64, sent: usize) {
    reference_tick(R0 + 0.1, ts0 + 500_000_000);
    venue_quote();
    assert!(
        until(|| run.venue.rpc.sent().len() == sent + 1).await,
        "the pause's mass cancel"
    );
}

/// Then R moves to 26 bps from the venue's mid, one decision: a second
/// suspension, and its mass cancel.
fn a_gap_starts(ts0: u64) {
    reference_tick(R0 + 0.2, ts0 + 600_000_000);
    venue_quote();
}

/// No refused mass cancel is allowed (`max_cancel_refused_in_row` = 0), and
/// one blockhash. A fair-value gap starts while the pause's mass cancel is
/// in flight: its own is the same transaction, which the client does not
/// send. That is no refusal: the run goes on, and the first one takes A.
#[tokio::test(start_paused = true)]
async fn ladder_a_mass_cancel_identical_to_the_one_in_flight_is_no_refusal() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    two_bounds(&mut cfg);
    cfg.max_cancel_refused_in_row = 0;
    cfg.min_action_gap_ms = 86_400_000;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        held(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-identical", cfg, sends).await;
    one_blockhash(&run.venue, 201);
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        a_pause_starts(&run, ts0, 1).await;
        a_gap_starts(ts0);
        assert!(
            decide_until(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the first mass cancel takes A"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    assert!(refused_times(&run.seen, 0, 1), "the second was not sent");
    assert_eq!(summary["reason"], "interrupted");
    // The pause's, the gap's, the stop's.
    assert_eq!(mass_cancels_of(&run.run_dir).len(), 3);
    assert_eq!(run.venue.rpc.sent().len(), 2);
}

/// The same two suspensions, and the first mass cancel is lost: once the
/// endpoint serves another blockhash, a third one takes A.
#[tokio::test(start_paused = true)]
async fn ladder_a_third_mass_cancel_goes_when_the_one_in_flight_is_lost() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    two_bounds(&mut cfg);
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        lost(),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-identical-lost", cfg, sends).await;
    one_blockhash(&run.venue, 201);
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        a_pause_starts(&run, ts0, 1).await;
        a_gap_starts(ts0);
        assert!(
            until(|| refused_times(&run.seen, 0, 1)).await,
            "the second is not sent"
        );
        one_blockhash(&run.venue, 202);
        assert!(
            decide_until(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the third takes A"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// One refused mass cancel is allowed. The endpoint refuses the pause's; the
/// ones after it under the same blockhash are the same transaction, not
/// sent, and do not make a second refusal in a row. Under another blockhash
/// the next one takes A.
#[tokio::test(start_paused = true)]
async fn ladder_mass_cancels_identical_to_a_refused_one_are_one_refusal() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    two_bounds(&mut cfg);
    cfg.max_cancel_refused_in_row = 1;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        // The pause's mass cancel: refused at its send (`push_send` below).
        SendScript::default(),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-identical-refused", cfg, sends).await;
    one_blockhash(&run.venue, 201);
    run.venue.rpc.push_send(Ok(()));
    run.venue.rpc.push_send(mass_cancel_refused());
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        a_pause_starts(&run, ts0, 1).await;
        assert!(until(|| refused_times(&run.seen, 0, 1)).await, "refused");
        a_gap_starts(ts0);
        assert!(
            decide_until(|| refused_times(&run.seen, 0, 4)).await,
            "three more, not sent"
        );
        one_blockhash(&run.venue, 202);
        assert!(
            decide_until(|| each_had(&run.seen, 0, 6, "Canceled")).await,
            "the next takes A"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// An action gap of 300 ms. List B is in flight when the pause's mass cancel
/// goes out over A, and is lost. B lands: its mass cancel goes at once, the
/// same transaction as the first, not sent; another goes no sooner than the
/// gap after it, and takes B.
#[tokio::test(start_paused = true)]
async fn ladder_a_landed_list_s_mass_cancel_not_sent_goes_again_after_the_gap() {
    const GAP_NS: u64 = 300_000_000;
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    two_bounds(&mut cfg);
    cfg.min_action_gap_ms = GAP_NS / 1_000_000;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    let b = placed(&drawn(&cfg, R0 + 0.01, SOL0, Some(WALLET)), 811);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        held_long(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        lost(),
        SendScript::confirmed(920, ladder_cancel_logs(&b, 5_060)),
    ];
    let (mut node, mut run) = stage("ladder-identical-landed", cfg, sends).await;
    one_blockhash(&run.venue, 201);
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        reference_tick(R0 + 0.01, ts0 + 400_000_000);
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 6, "Submitted")).await,
            "list B is sent"
        );
        a_pause_starts(&run, ts0, 2).await;
        assert!(
            until(|| each_had(&run.seen, 6, 6, "Accepted")).await,
            "list B lands"
        );
        rests(&run.venue, 916, 5_038, &b, SOL0);
        venue_quote();
        assert!(
            until(|| refused_times(&run.seen, 6, 1)).await,
            "its mass cancel is not sent"
        );
        one_blockhash(&run.venue, 202);
        assert!(
            decide_until_real(|| each_had(&run.seen, 6, 6, "Canceled")).await,
            "another takes B"
        );
        rests(&run.venue, 921, 5_067, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    let sent = mass_cancels_of(&run.run_dir);
    let whys: Vec<&str> = sent.iter().map(|(_, why)| why.as_str()).collect();
    assert_eq!(
        whys,
        [
            "pause",
            "pause: a list landed after the mass cancel",
            "pause: a mass cancel was refused",
            "interrupted"
        ]
    );
    assert!(sent[2].0 - sent[1].0 >= GAP_NS, "{sent:?}");
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(run.venue.rpc.sent().len(), 4);
}

/// The one-order mode, no refused cancel allowed, one blockhash: the second
/// suspension's mass cancel is not sent, the run goes on, and the first one
/// takes both orders.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_identical_to_the_one_in_flight_is_no_refusal() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = test_config(5.0);
    two_bounds(&mut cfg);
    cfg.max_cancel_refused_in_row = 0;
    cfg.min_action_gap_ms = 86_400_000;
    let mut sends = first_two(&cfg);
    sends.push(held(910, mass_cancel_logs(&[700, 701], 5_020)));
    let (mut node, mut run) = stage("identical", cfg, sends).await;
    one_blockhash(&run.venue, 201);
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        both_rest(&run, ts0).await;
        a_pause_starts(&run, ts0, 2).await;
        a_gap_starts(ts0);
        assert!(
            decide_until(|| each_had(&run.seen, 0, 2, "Canceled")).await,
            "the first mass cancel takes both"
        );
        rests(&run.venue, 911, 5_023, &[], SOL0);
        interrupt_and_exit(&run).await;
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);

    assert!(
        each_had(&run.seen, 0, 2, "CancelRejected"),
        "the second was not sent"
    );
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(run.venue.rpc.sent().len(), 3);
}

/// List A lands with logs the runtime cut after its third quote's lines:
/// `OrderAccepted` for its three bids, no event for its three asks. The run
/// stops with `no_answer` once that has held for about a second of real
/// time, not after `answer_wait_s`, and its exit sends the mass cancel.
/// That one finds no entry in the client's table (the root README,
/// "Known limits"); once the order-state read holds A's
/// six orders, the asks come back as external orders, and the exit's next
/// mass cancel takes all six.
#[tokio::test(start_paused = true)]
async fn ladder_a_list_landed_in_part_stops_the_run_without_waiting_for_its_answers() {
    let _one_node = ONE_NODE.lock().await;
    let cfg = ladder_config("");
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    assert_eq!(a.iter().filter(|o| o.1 == 0).count(), 3);
    // The invoke line, the head line, then two lines per quote.
    let mut cut = mass_replace_lines(65, 0, &[], &a, 5_001);
    cut.truncate(2 + 3 * 2);
    cut.push("Log truncated".to_owned());
    let sends = vec![
        SendScript::confirmed(905, cut),
        SendScript::confirmed(910, ladder_cancel_logs(&a, 5_020)),
    ];
    let (mut node, mut run) = stage("ladder-part-landed", cfg, sends).await;
    let ts0 = realtime_ns();
    let stopped = || run.outcome.borrow().reason.is_some();

    let ran = play(&mut node, async {
        reference_at_r0(&run, ts0).await;
        assert!(
            decide_until(|| each_had(&run.seen, 0, 3, "Accepted")).await,
            "the three bids land"
        );
        rests(&run.venue, 906, 5_014, &a, SOL0);
        assert!(decide_until_real(stopped).await, "the run stops");
        assert!(
            decide_until(|| each_had(&run.seen, 0, 3, "Canceled")).await,
            "the exit's mass cancel takes the three bids"
        );
        rests(&run.venue, 911, 5_027, &[], SOL0);
    })
    .await;
    // The node's own stop names the orders that never had an answer.
    let unresolved = format!("{:#}", ran.expect_err("orders without an answer"));
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    let ids = all_orders(seen);
    // A's six, then its three asks back as external orders.
    assert_eq!(ids[6..], ["0-804", "0-805", "0-806"], "{ids:?}");
    for id in &ids[3..6] {
        assert!(!kinds(seen, id).contains(&"Accepted"), "{id}");
        assert!(unresolved.contains(id.as_str()), "{unresolved}");
    }
    assert_eq!(summary["reason"], "no_answer");
    let detail = summary["detail"].as_str().expect("a detail");
    assert!(
        detail.starts_with("the list of 6 orders landed with 3 unanswered"),
        "{detail}"
    );
    let whys: Vec<Value> = events_of(run_dir, "mass_cancel")
        .iter()
        .map(|m| m["why"].clone())
        .collect();
    assert_eq!(
        whys[..2],
        [json!("no_answer"), json!("exit: an order is still open")],
        "{whys:?}"
    );
    assert_eq!(run.venue.rpc.sent().len(), 2);
}

/// The venue's quote of instrument 0 at `bid` and `ask`, of `bid_size` and
/// `ask_size`: a decision of the quoter.
fn venue_quote_at(bid: &str, ask: &str, bid_size: &str, ask_size: &str) {
    let now = UnixNanos::from(realtime_ns());
    send_quote(QuoteTick::new(
        InstrumentId::from(INSTRUMENT_ID),
        Price::from(bid),
        Price::from(ask),
        Quantity::from(bid_size),
        Quantity::from(ask_size),
        now,
        now,
    ));
}

/// [`decide_until`], each decision on the venue quote `quote` sends.
async fn decide_on_until(quote: impl Fn(), mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !cond() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        quote();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    true
}

/// `near` = 1 and `requote_steps` = 2. List A rests; the venue's ask is then
/// A's nearest ask alone, 76.755. R moves two steps up, toward it: list B's
/// nearest bid is at 76.755, where the list takes A's ask off first, and
/// stays; B's `ladder` event has no quote taken out as crossing.
#[tokio::test(start_paused = true)]
async fn ladder_a_bid_at_our_own_ask_alone_at_the_touch_is_not_taken_out_as_crossing() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.requote_steps = 2;
    let a = placed(&drawn(&cfg, R0, SOL0, Some(WALLET)), 801);
    // A's nearest ask: the first of its asks.
    let own = a[3];
    assert_eq!((own.1, own.3), (1, venue_raw("76.755000000")));
    let ladder = cfg.ladder.as_ref().expect("a ladder config");
    let d = ladder_mode::draw_ladder(&Inputs {
        centre: to_raw(R0 + 0.01),
        venue_bid: venue_raw(VENUE_BID),
        venue_ask: own.3,
        venue_bid_size: 1_000_000_000,
        venue_ask_size: own.2,
        own_bid: Some((a[0].3, a[0].2)),
        own_ask: Some((own.3, own.2)),
        inventory: SOL0,
        band: Band {
            target: cfg.target,
            half_width: cfg.band,
        },
        balances: Some(WALLET),
        left: [None; 2],
        numbers: ladder.numbers,
    });
    assert!(d.crossing.is_empty() && d.dropped.is_empty(), "{d:?}");
    let b = placed(&d.quotes, 811);
    // B's three bids, the nearest at A's ask.
    assert_eq!(b.iter().filter(|o| o.1 == 0).count(), 3);
    assert_eq!(b[0].3, own.3);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(915, mass_replace_lines(65, 0, &taken_off(&a), &b, 5_020)),
        SendScript::confirmed(925, ladder_cancel_logs(&b, 5_050)),
    ];
    let (mut node, mut run) = stage("ladder-own-touch", cfg, sends).await;
    let ts0 = realtime_ns();
    let own_touch = || venue_quote_at(VENUE_BID, "76.755000000", "1.000000000", "0.020000000");

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, 6).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        for _ in 0..5 {
            own_touch();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(all_orders(&run.seen).len(), 6, "no list while R holds");
        reference_tick(R0 + 0.01, ts0 + 500_000_000);
        assert!(
            decide_on_until(own_touch, || each_had(&run.seen, 6, 6, "Accepted")).await,
            "list B rests"
        );
        rests(&run.venue, 916, 5_039, &b, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 926, 5_057, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let run_dir = &run.run_dir;

    assert_eq!(triggers(run_dir), ["nothing_rests", "centre"]);
    let ladders = events_of(run_dir, "ladder");
    assert_eq!(ladders[1]["crossing"], json!([]));
    assert_eq!(line_quotes(&ladders[1]), quotes_of(&b));
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["lists"], 2);
}

/// A target 0.455 SOL above the wallet's SOL: 0.045 SOL of room above the
/// band's lower edge caps the three asks of 0.06 SOL, whose shares, 0.015,
/// are each under the minimum. Far from the upper edge and under half the
/// USDC, the bids are not capped. List A, of the three bids whole and fewer
/// asks than three, rests; Ctrl-C's mass cancel takes it.
#[tokio::test(start_paused = true)]
async fn ladder_a_capped_side_under_the_minimum_at_its_count_rests_fewer_quotes() {
    let _one_node = ONE_NODE.lock().await;
    let mut cfg = ladder_config("");
    cfg.target = SOL0 + 455_000_000;
    let count = cfg
        .ladder
        .as_ref()
        .expect("a ladder config")
        .numbers
        .ask
        .count;
    let quotes = drawn(&cfg, R0, SOL0, Some(WALLET));
    let of = |qs: &[Quote], side: u8| -> Vec<Quote> {
        qs.iter().copied().filter(|q| q.side == side).collect()
    };
    let asks = of(&quotes, 1).len();
    assert!(asks >= 1 && asks < count as usize, "{quotes:?}");
    // The bids of the config's own target, where no side is capped.
    let whole = of(&drawn(&ladder_config(""), R0, SOL0, Some(WALLET)), 0);
    assert_eq!(whole.len(), 3);
    assert_eq!(of(&quotes, 0), whole);
    let a = placed(&quotes, 801);
    let sends = vec![
        SendScript::confirmed(905, mass_replace_lines(65, 0, &[], &a, 5_001)),
        SendScript::confirmed(935, ladder_cancel_logs(&a, 5_100)),
    ];
    let (mut node, mut run) = stage("ladder-capped-side", cfg, sends).await;
    let ts0 = realtime_ns();

    let ran = play(&mut node, async {
        first_list_rests(&run, ts0, a.len()).await;
        rests(&run.venue, 906, 5_014, &a, SOL0);
        interrupt_and_exit(&run).await;
        rests(&run.venue, 936, 5_107, &[], SOL0);
    })
    .await;
    ran.expect("node run");
    let summary = ended(node, &mut run);
    let (seen, run_dir) = (&run.seen, &run.run_dir);

    assert_eq!(orders_on(seen, OrderSide::Buy).len(), 3);
    assert_eq!(orders_on(seen, OrderSide::Sell).len(), asks);
    for id in &all_orders(seen) {
        assert_eq!(
            shown(seen, id),
            ["Initialized", "Submitted", "Accepted", "Canceled"],
            "{id}"
        );
    }
    let ladders = events_of(run_dir, "ladder");
    assert_eq!(ladders.len(), 1);
    assert_eq!(line_quotes(&ladders[0]), quotes);
    assert_eq!(ladders[0]["dropped"], json!([]));
    assert_eq!(summary["reason"], "interrupted");
    assert_eq!(summary["ladder"]["quotes"], 3 + asks);
}
