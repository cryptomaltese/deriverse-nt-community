//! Deriverse live `DataClient` (spec §2.4): `accountSubscribe` on the
//! instrument account → `QuoteTick` from the spot ladders' level 0.
//!
//! Invariants (spec §3):
//! 1. Per-instrument `last_slot` strictly monotone — `slot ≤ last_slot`
//!    drops the notification, no emit. `ts_event` = wall-clock receive time
//!    (NT QuoteTick carries no slot field); slot never enters the tick.
//! 2. Degraded flag, LOUD: the slotSubscribe heartbeat is silent, or the
//!    socket is not serving the subscription (interval reads contradict
//!    it and it notifies nothing between them). The execution client's MARKET
//!    bound (spec §1.4 `P_mkt`) does not read this handle: it takes its own
//!    `get_account_info` of the instrument account per submit.
//! 3. WS is a latency hint, never truth. A subscription's first quote is a
//!    REST read (`get_account_info`, dataSlice (0, 2344)) made as its
//!    drain starts; a REST reconcile reads every subscription each
//!    `reconcile_interval_secs`. A read whose top prices differ from the
//!    last quote's at a slot newer than `last_slot` is a divergence: counted,
//!    and emitted as the quote when its top is one. At a slot not newer it
//!    is dropped (Invariant 1).

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use solana_pubkey::Pubkey;
use tokio_util::sync::CancellationToken;

use nautilus_common::clients::{execute_instrument_subscriptions, DataClient};
use nautilus_common::live::runner::get_data_event_sender;
use nautilus_common::live::runtime::get_runtime;
use nautilus_common::live::sender::EventSender;
use nautilus_common::messages::data::{
    DataResponse, InstrumentResponse, InstrumentsResponse, RequestInstrument, RequestInstruments,
    SubscribeQuotes,
};
use nautilus_common::messages::DataEvent;
use nautilus_core::datetime::datetime_to_unix_nanos;
use nautilus_core::time::{get_atomic_clock_realtime, AtomicTime};
use nautilus_core::UnixNanos;
use nautilus_model::data::{Data, QuoteTick};
use nautilus_model::identifiers::{ClientId, InstrumentId, Symbol, Venue};
use nautilus_model::instruments::{CurrencyPair, Instrument, InstrumentAny};
use nautilus_model::types::{Price, Quantity};

use crate::common::consts::{DERIVERSE_VENUE, INSTR_SNAPSHOT_LEN, PRICE_PRECISION};
use crate::common::symbol::{spot_symbol, token_currency};
use crate::config::DeriverseDataClientConfig;
use crate::decode::instr::{decode_instr_account, InstrSnapshot};
use crate::rpc::ws::{AccountNotification, DeriverseRpcSubscriptionClient};
use crate::rpc::SolanaRpc;
use crate::tx::accounts::{resolve_directory, shared_directory, InstrMeta, VenueDirectory};

/// The ceiling of mainnet's mean time per block (spec §4).
const SLOT_TIME_MAX: Duration = Duration::from_millis(600);
/// The interval reads that contradict the socket, with no notification
/// since the first, before it is reported as not serving the subscription
/// (spec §4). One may be a read that raced a notification in flight.
const UNSERVED_AFTER: u32 = 2;

// ── FeedFreshness ──────────────────────────────────────────────────────────

#[derive(Default)]
struct FreshnessInner {
    heartbeat_slot: AtomicU64,
    per_instrument: RwLock<HashMap<InstrumentId, u64>>,
    degraded: RwLock<HashMap<InstrumentId, bool>>,
    last_tob: RwLock<HashMap<InstrumentId, (i64, i64)>>,
    contradictions: RwLock<HashMap<InstrumentId, u32>>,
    quotes_emitted: AtomicU64,
    drops_stale: AtomicU64,
    reconcile_agreements: AtomicU64,
    reconcile_divergences: AtomicU64,
    staleness_threshold_slots: AtomicU64,
}

/// Clone-cheap shared freshness handle (spec §2.4): the data client is this
/// handle's only writer and reader. The
/// execution client's MARKET bound (spec §1.4 `P_mkt`) reads the
/// instrument account directly on each submit, never this handle.
#[derive(Clone)]
pub struct FeedFreshness {
    inner: Arc<FreshnessInner>,
}

impl std::fmt::Debug for FeedFreshness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedFreshness")
            .field("heartbeat_slot", &self.heartbeat_slot())
            .field("quotes_emitted", &self.quotes_emitted_count())
            .finish_non_exhaustive()
    }
}

impl FeedFreshness {
    /// `Err` for a threshold of 0: a heartbeat is silent after that many
    /// slots, so every subscription would be degraded.
    pub fn new(staleness_threshold_slots: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            staleness_threshold_slots > 0,
            "staleness_threshold_slots is 0"
        );
        Ok(Self {
            inner: Arc::new(FreshnessInner {
                staleness_threshold_slots: AtomicU64::new(staleness_threshold_slots),
                ..FreshnessInner::default()
            }),
        })
    }

    /// Strictly-monotone advance; `false` ⇒ `slot` is not newer than the
    /// last ⇒ the caller DROPS the notification or the read it came with
    /// (Invariant 1), and the drop is counted.
    pub fn try_advance(&self, id: InstrumentId, slot: u64) -> bool {
        let mut map = self.inner.per_instrument.write().expect("freshness lock");
        match map.get(&id) {
            Some(last) if slot <= *last => {
                self.inner.drops_stale.fetch_add(1, Ordering::Relaxed);
                false
            }
            _ => {
                map.insert(id, slot);
                true
            }
        }
    }

    #[must_use]
    pub fn last_slot(&self, id: &InstrumentId) -> Option<u64> {
        self.inner
            .per_instrument
            .read()
            .expect("freshness lock")
            .get(id)
            .copied()
    }

    pub fn note_heartbeat(&self, slot: u64) {
        self.inner.heartbeat_slot.fetch_max(slot, Ordering::Relaxed);
    }

    #[must_use]
    pub fn heartbeat_slot(&self) -> u64 {
        self.inner.heartbeat_slot.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn staleness_threshold_slots(&self) -> u64 {
        self.inner.staleness_threshold_slots.load(Ordering::Relaxed)
    }

    pub fn set_degraded(&self, id: InstrumentId, degraded: bool) {
        self.inner
            .degraded
            .write()
            .expect("freshness lock")
            .insert(id, degraded);
    }

    #[must_use]
    pub fn is_degraded(&self, id: &InstrumentId) -> bool {
        self.inner
            .degraded
            .read()
            .expect("freshness lock")
            .get(id)
            .copied()
            .unwrap_or(false)
    }

    pub fn set_last_tob(&self, id: InstrumentId, bid_px: i64, ask_px: i64) {
        self.inner
            .last_tob
            .write()
            .expect("freshness lock")
            .insert(id, (bid_px, ask_px));
    }

    #[must_use]
    pub fn last_tob(&self, id: &InstrumentId) -> Option<(i64, i64)> {
        self.inner
            .last_tob
            .read()
            .expect("freshness lock")
            .get(id)
            .copied()
    }

    /// An interval read of a slot newer than `last_slot` diverged from the
    /// last quote of `id`: the socket had not shown it.
    pub fn contradict(&self, id: InstrumentId) {
        let mut map = self.inner.contradictions.write().expect("freshness lock");
        let count = map.entry(id).or_insert(0);
        *count = count.saturating_add(1);
    }

    /// The socket delivered a notification for `id`.
    pub fn clear_contradictions(&self, id: &InstrumentId) {
        self.inner
            .contradictions
            .write()
            .expect("freshness lock")
            .remove(id);
    }

    /// Whether the socket is not serving `id` (Invariant 2):
    /// [`UNSERVED_AFTER`] interval reads contradicted it, with no
    /// notification delivered since the first.
    #[must_use]
    pub fn is_unserved(&self, id: &InstrumentId) -> bool {
        self.inner
            .contradictions
            .read()
            .expect("freshness lock")
            .get(id)
            .is_some_and(|count| *count >= UNSERVED_AFTER)
    }

    /// A new session's socket takes every subscription over: no read has
    /// contradicted it, and no quote is that session's to compare a read
    /// with. `last_slot` stays (Invariant 1). Apart from
    /// `forget_instruments`, which also drops `last_slot` and the flag.
    pub fn begin_session(&self) {
        let inner = &self.inner;
        inner
            .contradictions
            .write()
            .expect("freshness lock")
            .clear();
        inner.last_tob.write().expect("freshness lock").clear();
    }

    /// Forget every per-instrument value. The heartbeat and the counters
    /// stay.
    pub fn forget_instruments(&self) {
        let inner = &self.inner;
        inner
            .per_instrument
            .write()
            .expect("freshness lock")
            .clear();
        inner.degraded.write().expect("freshness lock").clear();
        inner.last_tob.write().expect("freshness lock").clear();
        inner
            .contradictions
            .write()
            .expect("freshness lock")
            .clear();
    }

    pub fn count_quote(&self) {
        self.inner.quotes_emitted.fetch_add(1, Ordering::Relaxed);
    }
    pub fn count_reconcile_agreement(&self) {
        self.inner
            .reconcile_agreements
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn count_reconcile_divergence(&self) {
        self.inner
            .reconcile_divergences
            .fetch_add(1, Ordering::Relaxed);
    }
    #[must_use]
    pub fn quotes_emitted_count(&self) -> u64 {
        self.inner.quotes_emitted.load(Ordering::Relaxed)
    }
    /// Notifications and REST reads dropped at a slot not newer than
    /// `last_slot` (Invariant 1): a read that lost to the socket counts as
    /// a stale notification does.
    #[must_use]
    pub fn drops_stale_count(&self) -> u64 {
        self.inner.drops_stale.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn reconcile_agreement_count(&self) -> u64 {
        self.inner.reconcile_agreements.load(Ordering::Relaxed)
    }
    /// Interval reads at a slot newer than `last_slot` whose top prices
    /// differ from the last quote's (Invariant 3).
    #[must_use]
    pub fn reconcile_divergence_count(&self) -> u64 {
        self.inner.reconcile_divergences.load(Ordering::Relaxed)
    }
}

// ── QuoteTick mapping ──────────────────────────────────────────────────────

/// Raw prices divide by `DF = 10^9` (spec §1.3); the sign-flipped exponent of
/// [`PRICE_PRECISION`], derived from it rather than duplicated.
const DF_EXPONENT: i8 = -(PRICE_PRECISION as i8);

/// A raw price as a `Price` of `precision`. `Err` past Nautilus's range, and
/// for the raw value its checked constructor takes without a range check:
/// the one it reads as its error mark (`PRICE_ERROR`).
pub(crate) fn price_from_raw(raw: i64, precision: u8) -> anyhow::Result<Price> {
    let price = Price::from_mantissa_exponent_checked(raw, DF_EXPONENT, precision)?;
    anyhow::ensure!(!price.is_error(), "price {raw} is Nautilus's error mark");
    Ok(price)
}

/// The exponent of a raw amount of `decs` decimals.
pub(crate) fn neg_exponent(decs: u32) -> anyhow::Result<i8> {
    Ok(-i8::try_from(decs).with_context(|| format!("{decs} decimals"))?)
}

/// Spot ladders' level 0 → QuoteTick (spec §1.3). `None` when either side
/// is empty (a one-sided book emits nothing — QuoteTick needs both sides),
/// and when Nautilus cannot represent a level-0 price or size, which is
/// logged. `ts` is BOTH ts_event and ts_init (wall-clock receive time;
/// Invariant 1).
#[must_use]
pub fn snapshot_to_quote(
    snap: &InstrSnapshot,
    instrument_id: InstrumentId,
    price_precision: u8,
    size_precision: u8,
    size_decs: u32,
    ts: UnixNanos,
) -> Option<QuoteTick> {
    let bid = snap.spot_bids.top()?;
    let ask = snap.spot_asks.top()?;
    let px = |raw: i64| price_from_raw(raw, price_precision);
    let qty = |raw: i64| -> anyhow::Result<Quantity> {
        let mantissa = u64::try_from(raw).with_context(|| format!("size {raw}"))?;
        let exponent = neg_exponent(size_decs)?;
        Ok(Quantity::from_mantissa_exponent_checked(
            mantissa,
            exponent,
            size_precision,
        )?)
    };
    let quote = || -> anyhow::Result<QuoteTick> {
        // Both prices carry one precision, and both sizes: `new` checks no
        // more than that.
        Ok(QuoteTick::new(
            instrument_id,
            px(bid.px)?,
            px(ask.px)?,
            qty(bid.qty)?,
            qty(ask.qty)?,
            ts,
            ts,
        ))
    };
    quote()
        .map_err(|e| log::error!("deriverse top of book of {instrument_id} is no quote: {e:#}"))
        .ok()
}

// ── Instrument construction ────────────────────────────────────────────────

/// One spot CurrencyPair per instrument (spec §1.8). Price precision from
/// DF (9 dp); size precision from asset_token_decs_count (clamped to NT's
/// fixed-point limit).
pub fn instrument_from_meta(
    meta: &InstrMeta,
    dir: &VenueDirectory,
    ts_init: UnixNanos,
) -> Option<(InstrumentId, InstrumentAny)> {
    let asset = dir.tokens.get(&meta.asset_token_id)?;
    let crncy = dir.tokens.get(&meta.crncy_token_id)?;
    let symbol = spot_symbol(&asset.ticker, &crncy.ticker);
    let instrument_id = InstrumentId::from(format!("{symbol}.{}", *DERIVERSE_VENUE).as_str());
    let size_precision = meta.asset_decs.min(9) as u8;
    let pair = CurrencyPair::builder()
        .instrument_id(instrument_id)
        .raw_symbol(Symbol::from(symbol.as_str()))
        .base_currency(token_currency(&asset.ticker, asset.decimals))
        .quote_currency(token_currency(&crncy.ticker, crncy.decimals))
        .price_precision(PRICE_PRECISION)
        .size_precision(size_precision)
        .price_increment(Price::new(1e-9, PRICE_PRECISION))
        .size_increment(Quantity::new(
            10f64.powi(-i32::from(size_precision)),
            size_precision,
        ))
        .ts_event(ts_init)
        .ts_init(ts_init)
        .build()
        .map_err(|e| log::error!("instrument build failed for {symbol}: {e}"))
        .ok()?;
    Some((instrument_id, InstrumentAny::CurrencyPair(pair)))
}

// ── Data client ────────────────────────────────────────────────────────────

pub struct DeriverseDataClient {
    client_id: ClientId,
    config: DeriverseDataClientConfig,
    rpc: Arc<dyn SolanaRpc>,
    /// [`Self::with_rpc`] gave `rpc`: its directory reads are not shared.
    rpc_given: bool,
    ws: Arc<DeriverseRpcSubscriptionClient>,
    freshness: FeedFreshness,
    directory: Arc<RwLock<Option<VenueDirectory>>>,
    instruments: Arc<RwLock<HashMap<InstrumentId, InstrumentAny>>>,
    /// InstrumentId → (account pubkey, instr meta) for subscribed markets.
    subscriptions: Arc<RwLock<HashMap<InstrumentId, InstrMeta>>>,
    is_connected: AtomicBool,
    cancel: CancellationToken,
    clock: &'static AtomicTime,
}

impl std::fmt::Debug for DeriverseDataClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeriverseDataClient")
            .field("client_id", &self.client_id)
            .field("is_connected", &self.is_connected.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl DeriverseDataClient {
    /// `Err` as the two endpoint clients and `FeedFreshness::new` are, and
    /// at a `reconcile_interval_secs` past the clock's range: the reconcile
    /// task's first tick is at `now` plus it.
    pub fn new(client_id: ClientId, config: DeriverseDataClientConfig) -> anyhow::Result<Self> {
        let rpc: Arc<dyn SolanaRpc> = Arc::new(config.rpc_client()?);
        let ws = Arc::new(config.subscription_client()?);
        let freshness = FeedFreshness::new(config.staleness_threshold_slots)?;
        anyhow::ensure!(
            tokio::time::Instant::now()
                .checked_add(Duration::from_secs(config.reconcile_interval_secs))
                .is_some(),
            "DeriverseDataClientConfig.reconcile_interval_secs is {}: past the clock's range",
            config.reconcile_interval_secs
        );
        Ok(Self {
            client_id,
            config,
            rpc,
            rpc_given: false,
            ws,
            freshness,
            directory: Arc::new(RwLock::new(None)),
            instruments: Arc::new(RwLock::new(HashMap::new())),
            subscriptions: Arc::new(RwLock::new(HashMap::new())),
            is_connected: AtomicBool::new(false),
            cancel: CancellationToken::new(),
            clock: get_atomic_clock_realtime(),
        })
    }

    /// Share an external FeedFreshness (call before connect(); `drv-probe
    /// soak` reads its counters). The data client is this handle's only reader; the
    /// execution client's MARKET bound (spec §1.4 `P_mkt`) reads the
    /// instrument account directly per submit, never this handle.
    #[must_use]
    pub fn with_freshness(mut self, freshness: FeedFreshness) -> Self {
        self.freshness = freshness;
        self
    }

    /// Read the venue through `rpc` instead of the configured HTTP endpoint
    /// (call before connect()): the seam `DeriverseExecutionClient::with_rpc`
    /// is for execution.
    #[must_use]
    pub fn with_rpc(mut self, rpc: Arc<dyn SolanaRpc>) -> Self {
        self.rpc = rpc;
        self.rpc_given = true;
        self
    }

    fn expected_version(&self) -> u32 {
        self.config.effective_program_version()
    }

    /// The id of the venue's instrument `instr_id`, from the directory the
    /// last `connect` read.
    #[must_use]
    pub fn instrument_id(&self, instr_id: u32) -> Option<InstrumentId> {
        let dir = self.directory.read().expect("directory lock");
        let dir = dir.as_ref()?;
        let meta = dir.instruments.get(&instr_id)?;
        instrument_from_meta(meta, dir, UnixNanos::default()).map(|(id, _)| id)
    }

    /// One instrument's quote subscription: its drain, on its directory row.
    /// A subscription already held keeps its one drain.
    fn subscribe_one(&self, id: InstrumentId) -> anyhow::Result<()> {
        if self
            .subscriptions
            .read()
            .expect("subs lock")
            .contains_key(&id)
        {
            return Ok(());
        }
        let meta = {
            let dir = self.directory.read().expect("directory lock");
            let dir = dir.as_ref().ok_or_else(|| {
                anyhow::anyhow!("subscribe_quotes before connect(): no venue directory")
            })?;
            // Find the instrument whose constructed id matches.
            let ts = UnixNanos::default();
            dir.instruments
                .values()
                .find(|m| {
                    instrument_from_meta(m, dir, ts).is_some_and(|(built_id, _)| built_id == id)
                })
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("unknown instrument: {id}"))?
        };
        self.subscriptions
            .write()
            .expect("subs lock")
            .insert(id, meta.clone());
        // Made outside a session, it is held: `connect` starts its drain.
        if self.is_connected() {
            self.spawn_quote_drain(id, meta);
        }
        log::debug!("Subscribed quotes: {id}");
        Ok(())
    }

    fn bootstrap_instruments(&self, dir: &VenueDirectory) {
        let sender = get_data_event_sender();
        let ts_init = self.clock.get_time_ns();
        let mut map = self.instruments.write().expect("instruments lock");
        // The directory's instruments only: one an earlier `connect` built
        // and this directory drops is answered no more.
        map.clear();
        let mut built = 0usize;
        for meta in dir.instruments.values() {
            let Some((id, instrument)) = instrument_from_meta(meta, dir, ts_init) else {
                continue;
            };
            map.insert(id, instrument.clone());
            if let Err(e) = sender.send(DataEvent::Data(instrument.into())) {
                log::warn!("deriverse: failed to emit instrument: {e}");
            }
            built += 1;
        }
        log::info!("bootstrapped {built} Deriverse instruments");
    }

    /// End the session `connect` began: its tasks stop and its socket
    /// closes. The subscriptions are kept; the next `connect` feeds them.
    fn end_session(&mut self) {
        self.cancel.cancel();
        self.ws.disconnect();
        self.cancel = CancellationToken::new();
        self.is_connected.store(false, Ordering::Release);
    }

    /// Subscribe `meta`'s instrument account on this session's socket and
    /// turn its notifications into quotes of `id`. The account is read once
    /// for the subscription's first quote (Invariant 3: a notification comes
    /// on a change only), in a task of its own: the read does not hold the
    /// notifications back.
    fn spawn_quote_drain(&self, id: InstrumentId, meta: InstrMeta) {
        let rx = self.ws.account_subscribe(meta.account.to_string());
        let rpc = Arc::clone(&self.rpc);
        let freshness = self.freshness.clone();
        let instruments = Arc::clone(&self.instruments);
        let cancel = self.cancel.clone();
        let clock = self.clock;
        let expected_version = self.expected_version();
        let sender = get_data_event_sender();
        let first_meta = meta.clone();
        get_runtime().spawn(async move {
            let meta = first_meta;
            // Not compared with the last quote: it is the quote.
            let first = read_snapshot(rpc.as_ref(), &cancel, id, &meta, expected_version).await;
            if let Some(snap) = first {
                if freshness.try_advance(id, snap.slot) {
                    emit_read(&snap, id, &meta, &freshness, &instruments, &sender, clock);
                }
            }
        });
        self.drain_quotes(id, meta, rx);
    }

    /// Turn the notifications of `rx` into quotes of `id` until this session
    /// ends. Apart from `spawn_quote_drain` so that a test hands it a
    /// receiver with a notification already queued.
    fn drain_quotes(
        &self,
        id: InstrumentId,
        meta: InstrMeta,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<AccountNotification>,
    ) {
        let sender = get_data_event_sender();
        let freshness = self.freshness.clone();
        let instruments = Arc::clone(&self.instruments);
        let cancel = self.cancel.clone();
        let clock = self.clock;
        let expected_version = self.expected_version();
        get_runtime().spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    maybe = rx.recv() => {
                        let Some(n) = maybe else { break };
                        // The socket is serving the subscription, whatever
                        // the slot it shows.
                        freshness.clear_contradictions(&id);
                        // Invariant 1: strictly monotone slot, drop stale.
                        if !freshness.try_advance(id, n.slot) {
                            continue;
                        }
                        let snap = match decode_instr_account(&n.bytes, n.slot, expected_version) {
                            Ok(s) => s,
                            Err(e) => {
                                log::error!("deriverse account decode failed for {id}: {e}");
                                continue;
                            }
                        };
                        let (pp, sp, decs) = precision_of(&instruments, &id, &meta);
                        let ts = clock.get_time_ns(); // wall-clock receive time
                        if let Some(tick) = snapshot_to_quote(&snap, id, pp, sp, decs, ts) {
                            if let (Some(b), Some(a)) = (snap.spot_bids.top(), snap.spot_asks.top()) {
                                freshness.set_last_tob(id, b.px, a.px);
                            }
                            freshness.count_quote();
                            if let Err(e) = sender.send(DataEvent::Data(Data::Quote(tick))) {
                                log::error!("deriverse: failed to emit quote: {e}");
                                break;
                            }
                        }
                    }
                }
            }
            log::debug!("deriverse quote drain stopped for {id}");
        });
    }

    /// Heartbeat + watchdog (§3 Invariant 2). A heartbeat silent for
    /// `staleness_threshold_slots` × [`SLOT_TIME_MAX`] degrades every
    /// subscription: the chain has advanced by the threshold or more since
    /// the slot it last named. A subscription the socket is not serving
    /// (`FeedFreshness::is_unserved`) is degraded alone.
    fn spawn_heartbeat_and_watchdog(&self) {
        let mut slot_rx = self.ws.slot_subscribe();
        let freshness = self.freshness.clone();
        let cancel = self.cancel.clone();
        get_runtime().spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    maybe = slot_rx.recv() => {
                        let Some(slot) = maybe else { break };
                        freshness.note_heartbeat(slot);
                    }
                }
            }
        });
        let freshness = self.freshness.clone();
        let subscriptions = Arc::clone(&self.subscriptions);
        let cancel = self.cancel.clone();
        get_runtime().spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(2));
            // The heartbeat slot last seen to change, and when.
            let mut beat = (freshness.heartbeat_slot(), tokio::time::Instant::now());
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    _ = tick.tick() => {
                        let hb = freshness.heartbeat_slot();
                        if hb != beat.0 {
                            beat = (hb, tokio::time::Instant::now());
                        }
                        let threshold = freshness.staleness_threshold_slots();
                        let silent = beat.1.elapsed()
                            >= SLOT_TIME_MAX.saturating_mul(u32::try_from(threshold).unwrap_or(u32::MAX));
                        let ids: Vec<InstrumentId> =
                            subscriptions.read().expect("subs lock").keys().copied().collect();
                        for id in ids {
                            let degraded = silent || freshness.is_unserved(&id);
                            if degraded && !freshness.is_degraded(&id) {
                                if silent {
                                    log::error!(
                                        "deriverse feed DEGRADED for {id}: no slot heartbeat for {} s",
                                        beat.1.elapsed().as_secs()
                                    );
                                } else {
                                    log::error!(
                                        "deriverse feed DEGRADED for {id}: {UNSERVED_AFTER} reads \
                                         contradict the socket, which has notified nothing since the first"
                                    );
                                }
                            } else if !degraded && freshness.is_degraded(&id) {
                                log::warn!("deriverse feed recovered for {id}");
                            }
                            freshness.set_degraded(id, degraded);
                        }
                    }
                }
            }
        });
    }

    /// REST reconcile (§3 Invariant 3): every reconcile_interval_secs fetch
    /// the snapshot region. A read whose top prices differ from the last
    /// quote's is a divergence when its slot is newer than `last_slot`:
    /// counted, logged, and emitted as the quote when its top is one. One
    /// whose slot is not newer is dropped and logged, and counted as a stale
    /// drop only.
    /// The first pass is one interval after `connect`, where each
    /// subscription held is read as its drain starts.
    fn spawn_reconcile(&self) {
        let rpc = Arc::clone(&self.rpc);
        let freshness = self.freshness.clone();
        let subscriptions = Arc::clone(&self.subscriptions);
        let instruments = Arc::clone(&self.instruments);
        let cancel = self.cancel.clone();
        let interval = Duration::from_secs(self.config.reconcile_interval_secs.max(1));
        let expected_version = self.expected_version();
        let sender = get_data_event_sender();
        let clock = self.clock;
        get_runtime().spawn(async move {
            let mut tick =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    _ = tick.tick() => {
                        let subs: Vec<(InstrumentId, InstrMeta)> = subscriptions
                            .read().expect("subs lock")
                            .iter().map(|(k, v)| (*k, v.clone())).collect();
                        for (id, meta) in subs {
                            // The session's end stops the pass at its read
                            // (Invariant 18): nothing is emitted after it.
                            let Some(snap) =
                                read_snapshot(rpc.as_ref(), &cancel, id, &meta, expected_version).await
                            else {
                                continue;
                            };
                            let rest_tob = match (snap.spot_bids.top(), snap.spot_asks.top()) {
                                (Some(b), Some(a)) => (b.px, a.px),
                                _ => continue,
                            };
                            match freshness.last_tob(&id) {
                                // The last quote may be a read's own: an
                                // agreement says nothing about the socket.
                                Some(ws_tob) if ws_tob == rest_tob => {
                                    freshness.count_reconcile_agreement();
                                }
                                last => {
                                    // With no quote yet there is nothing it
                                    // diverges from: it is emitted as the first.
                                    let slot = snap.slot;
                                    let (bid, ask) = rest_tob;
                                    let shown = |s: Option<u64>| {
                                        s.map_or_else(|| "none".to_owned(), |s| s.to_string())
                                    };
                                    // At most the `last_slot` the test below
                                    // compares with: within a session it only
                                    // grows.
                                    let before = freshness.last_slot(&id);
                                    if freshness.try_advance(id, slot) {
                                        if let Some((last_bid, last_ask)) = last {
                                            freshness.count_reconcile_divergence();
                                            freshness.contradict(id);
                                            let before = shown(before);
                                            log::warn!(
                                                "deriverse reconcile divergence for {id}: read at slot {slot}, \
                                                 newer than last_slot {before}; top bid/ask {bid}/{ask}, \
                                                 last quote {last_bid}/{last_ask} (raw)"
                                            );
                                        }
                                        emit_read(&snap, id, &meta, &freshness, &instruments, &sender, clock);
                                    } else if let Some((last_bid, last_ask)) = last {
                                        // Dropped, and counted as a stale drop
                                        // by `try_advance`. Read after the
                                        // drop, `last_slot` is `slot` or newer.
                                        let after = shown(freshness.last_slot(&id));
                                        log::warn!(
                                            "deriverse reconcile read of {id} dropped: slot {slot} \
                                             not newer than last_slot {after}; top bid/ask {bid}/{ask}, \
                                             last quote {last_bid}/{last_ask} (raw)"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    fn venue(&self) -> Venue {
        *DERIVERSE_VENUE
    }
}

/// One REST read of `id`'s snapshot region, decoded. `None` when the
/// session ended before the answer (Invariant 18), and when the read or its
/// decode failed, which is logged.
async fn read_snapshot(
    rpc: &dyn SolanaRpc,
    cancel: &CancellationToken,
    id: InstrumentId,
    meta: &InstrMeta,
    expected_version: u32,
) -> Option<InstrSnapshot> {
    let account = meta.account.to_string();
    let fetched = tokio::select! {
        biased;
        () = cancel.cancelled() => return None,
        fetched = rpc.get_account_info(&account, Some((0, INSTR_SNAPSHOT_LEN as u64))) => fetched,
    };
    let (slot, bytes) = match fetched {
        Ok(Some(account)) => account,
        Ok(None) => {
            log::warn!("deriverse account read for {id}: no such account");
            return None;
        }
        Err(_) => {
            log::warn!("deriverse account read failed for {id}");
            return None;
        }
    };
    decode_instr_account(&bytes, slot, expected_version)
        .map_err(|e| log::error!("deriverse account read decode failed for {id}: {e}"))
        .ok()
}

/// Emit a REST read as `id`'s quote, and record it as the last one. A
/// one-sided book emits nothing.
fn emit_read(
    snap: &InstrSnapshot,
    id: InstrumentId,
    meta: &InstrMeta,
    freshness: &FeedFreshness,
    instruments: &Arc<RwLock<HashMap<InstrumentId, InstrumentAny>>>,
    sender: &EventSender<DataEvent>,
    clock: &AtomicTime,
) {
    let (pp, sp, decs) = precision_of(instruments, &id, meta);
    let ts = clock.get_time_ns();
    let Some(tick) = snapshot_to_quote(snap, id, pp, sp, decs, ts) else {
        return;
    };
    if let (Some(b), Some(a)) = (snap.spot_bids.top(), snap.spot_asks.top()) {
        freshness.set_last_tob(id, b.px, a.px);
    }
    freshness.count_quote();
    let _ = sender.send(DataEvent::Data(Data::Quote(tick)));
}

fn precision_of(
    instruments: &Arc<RwLock<HashMap<InstrumentId, InstrumentAny>>>,
    id: &InstrumentId,
    meta: &InstrMeta,
) -> (u8, u8, u32) {
    let sp = instruments
        .read()
        .expect("instruments lock")
        .get(id)
        .map_or(meta.asset_decs.min(9) as u8, |i| i.size_precision());
    (PRICE_PRECISION, sp, meta.asset_decs)
}

#[async_trait(?Send)]
impl DataClient for DeriverseDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(self.venue())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        log::info!("Started: client_id={}", self.client_id);
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        log::info!("Stopping {}", self.client_id);
        self.end_session();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.end_session();
        self.subscriptions.write().expect("subs lock").clear();
        self.freshness.forget_instruments();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        // Discovery first: instruments must be in the engine cache before
        // any subscribe.
        let program_id = Pubkey::from_str(&self.config.effective_program_id())?;
        let read = resolve_directory(self.rpc.as_ref(), &program_id, self.expected_version());
        let dir = if self.rpc_given {
            read.await?
        } else {
            shared_directory(self.config.directory_source(program_id), read).await?
        };
        self.bootstrap_instruments(&dir);
        *self.directory.write().expect("directory lock") = Some(dir);
        // One subscription client per session: the one `end_session` stopped
        // does not start again.
        self.ws = Arc::new(self.config.subscription_client()?);
        self.ws.connect();
        // Ahead of the watchdog, whose first pass is immediate and reads
        // the counts: the session before left its own.
        self.freshness.begin_session();
        self.spawn_heartbeat_and_watchdog();
        self.spawn_reconcile();
        // The engine forwards a quote subscription once
        // (`DataClientAdapter::subscribe_quotes`) and not again after a
        // reconnect: the ones held from the session before are fed here.
        let held: Vec<(InstrumentId, InstrMeta)> = self
            .subscriptions
            .read()
            .expect("subs lock")
            .iter()
            .map(|(id, meta)| (*id, meta.clone()))
            .collect();
        for (id, meta) in held {
            self.spawn_quote_drain(id, meta);
        }
        self.is_connected.store(true, Ordering::Release);
        log::info!("Connected: client_id={}", self.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if self.is_disconnected() {
            return Ok(());
        }
        self.end_session();
        log::info!("Disconnected: client_id={}", self.client_id);
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.is_connected.load(Ordering::Relaxed)
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| self.subscribe_one(id))
    }

    /// The venue keeps no history of its definitions: the answer is every
    /// instrument, and carries no bound. The engine would trim it to the
    /// bounds it carries by `ts_init`, the time of the last `connect`.
    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        if request.start.is_some() || request.end.is_some() {
            log::warn!(
                "deriverse: request_instruments: `start` and `end` have no effect: the venue \
                 keeps no history of its instruments; answering with the current ones"
            );
        }
        let instruments: Vec<InstrumentAny> = {
            let map = self.instruments.read().expect("instruments lock");
            map.values().cloned().collect()
        };
        let response = DataResponse::Instruments(InstrumentsResponse::new(
            request.request_id,
            request.client_id.unwrap_or(self.client_id),
            self.venue(),
            instruments,
            None,
            None,
            self.clock.get_time_ns(),
            request.params,
        ));
        if let Err(e) = get_data_event_sender().send(DataEvent::Response(response)) {
            log::error!("failed to send instruments response: {e}");
        }
        Ok(())
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let instrument = {
            let map = self.instruments.read().expect("instruments lock");
            map.get(&id).cloned()
        }
        .ok_or_else(|| anyhow::anyhow!("instrument not found: {id} (connect() bootstraps)"))?;
        let response = DataResponse::Instrument(Box::new(InstrumentResponse::new(
            request.request_id,
            request.client_id.unwrap_or(self.client_id),
            instrument.id(),
            instrument,
            datetime_to_unix_nanos(request.start),
            datetime_to_unix_nanos(request.end),
            self.clock.get_time_ns(),
            request.params,
        )));
        if let Err(e) = get_data_event_sender().send(DataEvent::Response(response)) {
            log::error!("failed to send instrument response: {e}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::instr::{Ladder, Level};
    use drv_models::state::instrument::InstrAccountHeader;

    fn snap_with_tob(bid: Option<(i64, i64)>, ask: Option<(i64, i64)>) -> InstrSnapshot {
        let mk = |side: Option<(i64, i64)>| {
            let mut l = Ladder::default();
            if let Some((px, qty)) = side {
                l.levels[0] = Level { px, qty };
                l.len = 1;
            }
            l
        };
        InstrSnapshot {
            slot: 1,
            header: InstrAccountHeader::default(),
            spot_bids: mk(bid),
            spot_asks: mk(ask),
            perp_bids: Ladder::default(),
            perp_asks: Ladder::default(),
        }
    }

    #[test]
    fn snapshot_to_quote_maps_ladder_level_zero() {
        let snap = snap_with_tob(
            Some((152_250_000_000, 33_000_000)),
            Some((152_350_000_000, 12_000_000)),
        );
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        let tick = snapshot_to_quote(&snap, id, 9, 9, 9, UnixNanos::from(7u64)).expect("tick");
        assert_eq!(tick.bid_price.as_f64(), 152.25);
        assert_eq!(tick.ask_price.as_f64(), 152.35);
        assert_eq!(tick.bid_size.as_f64(), 0.033);
        assert_eq!(tick.ask_size.as_f64(), 0.012);
        assert_eq!(tick.ts_event, UnixNanos::from(7u64));
    }

    #[test]
    fn one_sided_book_emits_nothing() {
        let snap = snap_with_tob(Some((1_000_000_000, 1)), None);
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        assert!(snapshot_to_quote(&snap, id, 9, 9, 9, UnixNanos::default()).is_none());
    }

    #[test]
    fn freshness_is_strictly_monotone() {
        let f = FeedFreshness::new(50).expect("threshold");
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        assert!(f.try_advance(id, 100));
        assert!(!f.try_advance(id, 100), "equal slot must drop");
        assert!(!f.try_advance(id, 99), "older slot must drop");
        assert!(f.try_advance(id, 101));
        assert_eq!(f.drops_stale_count(), 2);
        assert_eq!(f.last_slot(&id), Some(101));
    }

    #[test]
    fn instrument_currencies_follow_token_decimals() {
        use crate::common::consts::{USDC_MINT, WSOL_MINT};
        use crate::tx::accounts::{InstrMeta, VenueDirectory, VenueToken};
        use std::collections::BTreeMap;

        let mut tokens = BTreeMap::new();
        tokens.insert(
            0,
            VenueToken {
                id: 0,
                mint: Pubkey::from_str(WSOL_MINT).expect("wsol mint"),
                ticker: "WSOL".into(),
                vault: Pubkey::new_from_array([2u8; 32]),
                decimals: 9,
                token2022: false,
            },
        );
        tokens.insert(
            1,
            VenueToken {
                id: 1,
                mint: Pubkey::from_str(USDC_MINT).expect("usdc mint"),
                ticker: "USDC".into(),
                vault: Pubkey::new_from_array([4u8; 32]),
                decimals: 6,
                token2022: false,
            },
        );
        let meta = InstrMeta {
            instr_id: 0,
            account: Pubkey::new_from_array([5u8; 32]),
            asset_token_id: 0,
            crncy_token_id: 1,
            asset_decs: 9,
            crncy_decs: 6,
            maps_address: Pubkey::new_from_array([6u8; 32]),
            lut_address: Pubkey::new_from_array([7u8; 32]),
        };
        let dir = VenueDirectory {
            program_id: Pubkey::new_from_array([8u8; 32]),
            version: 1,
            drvs_authority: Pubkey::new_from_array([9u8; 32]),
            root_account: Pubkey::new_from_array([10u8; 32]),
            community_account: Pubkey::new_from_array([11u8; 32]),
            tokens,
            instruments: BTreeMap::new(),
        };
        let (_id, instrument) =
            instrument_from_meta(&meta, &dir, UnixNanos::default()).expect("builds");
        assert_eq!(
            instrument.base_currency().expect("base currency").precision,
            9
        );
    }

    /// A notification is queued when the session ends. The drain polls the
    /// session's end before its queue and reads nothing; polling the two in
    /// random order, it read the notification in about half the sessions.
    #[tokio::test]
    async fn a_quote_drain_reads_nothing_queued_at_the_session_end() {
        use nautilus_common::live::runner::replace_data_event_sender;

        let (events, mut emitted) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        replace_data_event_sender(events);
        let mut client = DeriverseDataClient::new(
            ClientId::from("DERIVERSE"),
            DeriverseDataClientConfig::default(),
        )
        .expect("data client");
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        let meta = InstrMeta {
            instr_id: 0,
            account: Pubkey::new_from_array([5u8; 32]),
            asset_token_id: 0,
            crncy_token_id: 1,
            asset_decs: 9,
            crncy_decs: 6,
            maps_address: Pubkey::new_from_array([6u8; 32]),
            lut_address: Pubkey::new_from_array([7u8; 32]),
        };
        // A two-sided mainnet book: read, it becomes a quote.
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/instr0_mainnet.bin"
        ));
        const SESSIONS: u64 = 64;
        for session in 0..SESSIONS {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            tx.send(AccountNotification {
                slot: 1 + session,
                bytes: bytes.to_vec(),
            })
            .expect("queued");
            client.cancel.cancel();
            client.drain_quotes(id, meta.clone(), rx);
            // The drain dropped its receiver: it has stopped.
            tx.closed().await;
            client.cancel = CancellationToken::new();
        }
        let quotes = std::iter::from_fn(|| emitted.try_recv().ok())
            .filter(|event| matches!(event, DataEvent::Data(Data::Quote(_))))
            .count();
        assert_eq!(
            (quotes, client.freshness.last_slot(&id)),
            (0, None),
            "quotes emitted after the session's end, in {SESSIONS} sessions, and the last slot read"
        );
    }

    /// A threshold of 0 degraded every subscription for good: the config's,
    /// or the one `FeedFreshness::default()` gave.
    #[test]
    fn a_threshold_of_zero_is_refused() {
        assert!(FeedFreshness::new(0).is_err());
        let config = DeriverseDataClientConfig {
            staleness_threshold_slots: 0,
            ..DeriverseDataClientConfig::default()
        };
        let error = DeriverseDataClient::new(ClientId::from("DERIVERSE"), config)
            .expect_err("a threshold of 0");
        assert_eq!(error.to_string(), "staleness_threshold_slots is 0");
    }

    /// The reconcile task's first tick is at `now + reconcile_interval_secs`.
    /// Past the clock's range that sum has no value, and the task ended by
    /// panic: no client is built there, by hand or by the factory.
    #[test]
    fn a_reconcile_interval_past_the_clocks_range_is_refused() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use nautilus_common::cache::{Cache, CacheView};
        use nautilus_common::clock::VirtualClock;
        use nautilus_common::factories::DataClientFactory;

        use crate::factories::DeriverseDataClientFactory;

        for (secs, builds) in [(0, true), (30, true), (u64::MAX, false)] {
            let config = DeriverseDataClientConfig {
                reconcile_interval_secs: secs,
                ..DeriverseDataClientConfig::default()
            };
            let by_hand =
                DeriverseDataClient::new(ClientId::from("DERIVERSE"), config.clone()).map(|_| ());
            let by_factory = DeriverseDataClientFactory
                .create(
                    "DERIVERSE",
                    &config,
                    CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                    Rc::new(RefCell::new(VirtualClock::new())),
                )
                .map(|_| ());
            for (how, built) in [("new", by_hand), ("factory", by_factory)] {
                assert_eq!(built.is_ok(), builds, "{how} at {secs}");
                if let Err(e) = built {
                    let text = e.to_string();
                    assert!(
                        text.contains("reconcile_interval_secs")
                            && text.contains(&secs.to_string()),
                        "{how}: {text}"
                    );
                }
            }
        }
    }

    /// One read that contradicts the socket may have raced a notification
    /// in flight: the subscription is unserved at the second.
    #[test]
    fn a_subscription_is_unserved_at_its_second_contradiction() {
        let f = FeedFreshness::new(50).expect("threshold");
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        assert!(!f.is_unserved(&id));
        f.contradict(id);
        assert!(!f.is_unserved(&id));
        f.clear_contradictions(&id);
        f.contradict(id);
        assert!(!f.is_unserved(&id));
        f.contradict(id);
        assert!(f.is_unserved(&id));
        f.clear_contradictions(&id);
        assert!(!f.is_unserved(&id));
    }

    #[test]
    fn forgetting_the_instruments_keeps_the_heartbeat_and_the_counters() {
        let f = FeedFreshness::new(50).expect("threshold");
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        f.note_heartbeat(10);
        assert!(f.try_advance(id, 9));
        f.set_last_tob(id, 1, 2);
        f.set_degraded(id, true);
        f.contradict(id);
        f.contradict(id);
        f.count_quote();
        f.forget_instruments();
        assert_eq!(
            (
                f.last_slot(&id),
                f.last_tob(&id),
                f.is_degraded(&id),
                f.is_unserved(&id)
            ),
            (None, None, false, false)
        );
        assert_eq!((f.heartbeat_slot(), f.quotes_emitted_count()), (10, 1));
    }

    #[test]
    fn degraded_flag_round_trips_and_heartbeat_maxes() {
        let f = FeedFreshness::new(50).expect("threshold");
        let id = InstrumentId::from("WSOL-USDC.DERIVERSE");
        assert!(!f.is_degraded(&id));
        f.set_degraded(id, true);
        assert!(f.is_degraded(&id));
        f.note_heartbeat(10);
        f.note_heartbeat(9); // regression must not lower it
        assert_eq!(f.heartbeat_slot(), 10);
    }
}
