//! §1.6 steps 6–7: send + confirm by signature polling. The in-flight state
//! machine is three-valued — Pending (unknown), Confirmed(slot, logs, err),
//! Expired — and Pending is "unknown": the transaction may still land any
//! time until expiry is PROVEN past (`getEpochInfo` block height >
//! last_valid_block_height, then a ledger-backed status re-check answered
//! from `context.slot ≥ slot_A + ROOTING_MARGIN_SLOTS` with no status).
//! Expiry is the only cancel-by-timeout the transport offers (Invariant 5).
//! The poll that follows a send resends the transaction's bytes while it
//! sees no status, until slot_A is recorded. A refusal at preflight that the
//! caller leaves to the chain ([`TxSender::submit_leaving_to_chain`]) is no
//! outcome: the bytes are sent again at once, skipping preflight.
//!
//! The polls of a signature are registered in [`Wakes`] from before its send,
//! or from their restart at `connect` ([`TxSender::poll_to_outcome`]), until
//! their outcome. The first poll follows the send by a pause of
//! `poll_interval_ms` and is at once at the restart; each next one follows
//! the poll before it by such a pause. [`Wakes::wake`] hands the
//! registration a log notification of its signature: it ends the pause it
//! comes in at once, and the next pause at its start when it comes during
//! the send or a poll; the registration keeps the latest one no poll took.
//! A poll begins by taking it (spec §1.6 step 7): the transaction it gives
//! ([`notified_transaction`]: it has a slot, and an `err` that is not null
//! or full lines) is the outcome, `Confirmed` with its slot, lines and `err`
//! (spec §1.9 Apply, Invariant 4); any other starts a [`notified_read`] of
//! the signature, whose reply is the outcome. With neither, the poll goes on
//! to its status read. With a [`Fallback`], its endpoint is polled beside the
//! first one once that one failed (spec §1.6 Fallback).

use std::collections::HashMap;
use std::convert::Infallible;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::decode::logs::logs_truncated;
use crate::rpc::ws::LogsNotification;
use crate::rpc::{endpoint_text, SendError, SolanaRpc, TransactionRead, ENDPOINT_TEXT_CHARS};
use crate::tx::build::VersionedTransaction;

/// Terminal transport outcome for a sent transaction.
///
/// `Confirmed` means LANDED on-chain, not success: `err` carries the
/// on-chain transaction error (`getSignatureStatuses` `err`, the `err` of
/// the log notification that is the outcome, or that of the
/// `getTransaction` reply that is a notified read's outcome, compact JSON
/// as endpoint text, spec §2.1) when the program failed. A failed
/// transaction changes no program state (Solana txs are atomic); callers
/// MUST branch on `err` before treating a confirmation as success.
#[derive(Clone, Debug, PartialEq)]
pub enum TxOutcome {
    Confirmed {
        slot: u64,
        logs: Vec<String>,
        err: Option<String>,
        /// `getTransaction`'s count of venue instructions (spec §2.1);
        /// `None` from a log notification.
        venue_instructions: Option<u32>,
    },
    Expired,
}

/// submit_and_confirm's result: transport outcome or a definitive RPC
/// reject (reason the endpoint's text — spec §1.6, §2.1). `Confirmed.err`
/// as on `TxOutcome`; `Rejected.err` is the simulation's transaction error
/// in the same form.
#[derive(Clone, Debug, PartialEq)]
pub enum SubmitOutcome {
    Confirmed {
        slot: u64,
        logs: Vec<String>,
        err: Option<String>,
        venue_instructions: Option<u32>,
    },
    Expired,
    Rejected {
        reason: String,
        err: Option<String>,
    },
}

impl From<TxOutcome> for SubmitOutcome {
    fn from(outcome: TxOutcome) -> Self {
        match outcome {
            TxOutcome::Confirmed {
                slot,
                logs,
                err,
                venue_instructions,
            } => Self::Confirmed {
                slot,
                logs,
                err,
                venue_instructions,
            },
            TxOutcome::Expired => Self::Expired,
        }
    }
}

/// Client-local record for one sent transaction (spec §1.5). `venue_order_id`
/// binds when the confirmed tx's own logs yield the place report; ids are
/// i64 end to end (Invariant 8).
#[derive(Clone, Debug)]
pub struct TxRecord {
    pub signature: String,
    pub venue_order_id: Option<i64>,
    pub last_valid_block_height: u64,
}

/// Insert-before-send map (Invariant 11). Keyed generically: bins key by a
/// local label; the execution client keys by `ClientOrderId`. A record
/// marked terminal stays, refusing its signature, until a block-height read
/// passes its `last_valid_block_height`; a record not marked terminal stays
/// until it is pruned by key. The ledger keeps the highest block height it
/// was shown, and refuses a record whose `last_valid_block_height` is below
/// it: a signature it held is never admitted again after a height read
/// passed it.
#[derive(Debug, Default)]
pub struct TxLedger<K: Eq + Hash + Clone> {
    inner: Mutex<Records<K>>,
}

#[derive(Debug)]
struct Records<K> {
    /// Each record, and whether it is marked terminal.
    by_key: HashMap<K, (TxRecord, bool)>,
    /// The highest block height shown to the ledger; it only grows.
    block_height: u64,
}

impl<K> Default for Records<K> {
    fn default() -> Self {
        Self {
            by_key: HashMap::new(),
            block_height: 0,
        }
    }
}

/// A record stays at ledger height `height`: it is not terminal, or its
/// `last_valid_block_height` is not below `height`.
fn stays(record: &TxRecord, terminal: bool, height: u64) -> bool {
    !terminal || record.last_valid_block_height >= height
}

impl<K> Records<K> {
    /// A block height read at `block_height`: the ledger's height rises to
    /// it, and every terminal record whose `last_valid_block_height` is
    /// below the ledger's height is dropped.
    fn show(&mut self, block_height: u64) {
        self.block_height = self.block_height.max(block_height);
        let height = self.block_height;
        self.by_key
            .retain(|_, (r, terminal)| stays(r, *terminal, height));
    }
}

impl<K: Eq + Clone> Records<K> {
    /// Why an insert of `record` under `key` is refused, changing nothing:
    /// `Expired`, its `last_valid_block_height` is below the ledger's
    /// height; `Identical(holder)`, a record under another key holds its
    /// signature and stays when the ledger is shown the record's blockhash
    /// height, `last_valid_block_height − MAX_PROCESSING_AGE`.
    fn refusal(&self, key: &K, record: &TxRecord) -> Option<Refusal<K>> {
        if record.last_valid_block_height < self.block_height {
            return Some(Refusal::Expired {
                last_valid_block_height: record.last_valid_block_height,
                block_height: self.block_height,
            });
        }
        let height = self.block_height.max(
            record
                .last_valid_block_height
                .saturating_sub(MAX_PROCESSING_AGE),
        );
        self.by_key
            .iter()
            .find(|(k, (r, terminal))| {
                *k != key && r.signature == record.signature && stays(r, *terminal, height)
            })
            .map(|(k, _)| Refusal::Identical(k.clone()))
    }
}

/// What the text of [`Refusal::Identical`] starts with. The reason of an
/// order event that holds it says that the transaction was not sent.
pub const IDENTICAL: &str = "transaction identical to ";

/// Why [`TxLedger::insert_before_send`] refused a record; nothing was
/// inserted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal<K> {
    /// Another key's record, terminal or not, holds the same signature (an
    /// identical transaction).
    Identical(K),
    /// The record's `last_valid_block_height` is below `block_height`, the
    /// highest block height the ledger was shown: its blockhash is expired,
    /// and the transaction can never land.
    Expired {
        last_valid_block_height: u64,
        block_height: u64,
    },
}

impl<K: std::fmt::Display> std::fmt::Display for Refusal<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Identical(holder) => write!(f, "{IDENTICAL}{holder}'s"),
            Self::Expired {
                last_valid_block_height,
                block_height,
            } => write!(
                f,
                "blockhash expired: its last valid block height {last_valid_block_height} is \
                 below block height {block_height}, already read"
            ),
        }
    }
}

/// Solana `MAX_PROCESSING_AGE` (spec §4): a `getLatestBlockhash` answer's
/// `last_valid_block_height` is the answering bank's block height plus this.
const MAX_PROCESSING_AGE: u64 = 150;

/// `Err` unless a `getLatestBlockhash` reply of `last_valid_block_height`
/// and `context_slot` is a blockhash read (spec §1.6 step 3): its
/// `last_valid_block_height` is at most `context_slot + MAX_PROCESSING_AGE`,
/// a block height being never above its slot.
pub fn check_blockhash_read(last_valid_block_height: u64, context_slot: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        last_valid_block_height <= context_slot.saturating_add(MAX_PROCESSING_AGE),
        "getLatestBlockhash: last valid block height {last_valid_block_height} is above context \
         slot {context_slot} + {MAX_PROCESSING_AGE}"
    );
    Ok(())
}

impl<K: Eq + Hash + Clone> TxLedger<K> {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Records::default()),
        }
    }

    /// MUST be called before the send hits the wire (Invariant 11). The
    /// record's blockhash read shows block height `last_valid_block_height −
    /// MAX_PROCESSING_AGE`, which the ledger is shown unless the record is
    /// refused as `Expired`: its `last_valid_block_height` is below the
    /// highest block height the ledger was shown. Then refused as
    /// `Identical(holder)`: another key's record, terminal or not, holds the
    /// same signature. Refused, nothing is inserted. The checks, the height
    /// and the insert share one lock.
    pub fn insert_before_send(&self, key: K, record: TxRecord) -> Result<(), Refusal<K>> {
        let mut inner = self.inner.lock().expect("ledger lock");
        let refusal = inner.refusal(&key, &record);
        if !matches!(refusal, Some(Refusal::Expired { .. })) {
            inner.show(
                record
                    .last_valid_block_height
                    .saturating_sub(MAX_PROCESSING_AGE),
            );
        }
        if let Some(refusal) = refusal {
            return Err(refusal);
        }
        inner.by_key.insert(key, (record, false));
        Ok(())
    }

    /// What [`Self::insert_before_send`] of `record` under `key` would
    /// refuse it as now; `None`: it would take it. The ledger is shown no
    /// height and changes nothing.
    #[must_use]
    pub fn refusal(&self, key: &K, record: &TxRecord) -> Option<Refusal<K>> {
        self.inner.lock().expect("ledger lock").refusal(key, record)
    }

    pub fn bind_order_id(&self, key: &K, venue_order_id: i64) {
        if let Some((r, _)) = self.inner.lock().expect("ledger lock").by_key.get_mut(key) {
            r.venue_order_id = Some(venue_order_id);
        }
    }

    /// Mark the key's record terminal: [`Self::entries`] omits it, and it
    /// stays until a block-height read passes its `last_valid_block_height`.
    pub fn mark_terminal(&self, key: &K) {
        if let Some((_, terminal)) = self.inner.lock().expect("ledger lock").by_key.get_mut(key) {
            *terminal = true;
        }
    }

    /// A block height read at `block_height`: the ledger is shown it, and
    /// every terminal record whose `last_valid_block_height` is below the
    /// highest height shown is pruned.
    pub fn prune_passed(&self, block_height: u64) {
        self.inner.lock().expect("ledger lock").show(block_height);
    }

    /// Remove the key's record.
    pub fn prune_terminal(&self, key: &K) -> Option<TxRecord> {
        self.inner
            .lock()
            .expect("ledger lock")
            .by_key
            .remove(key)
            .map(|(r, _)| r)
    }

    #[must_use]
    pub fn get(&self, key: &K) -> Option<TxRecord> {
        self.inner
            .lock()
            .expect("ledger lock")
            .by_key
            .get(key)
            .map(|(r, _)| r.clone())
    }

    /// A record, terminal or not, holds `signature`.
    #[must_use]
    pub fn holds_signature(&self, signature: &str) -> bool {
        let inner = self.inner.lock().expect("ledger lock");
        inner.by_key.values().any(|(r, _)| r.signature == signature)
    }

    /// Every entry not marked terminal, in no particular order.
    #[must_use]
    pub fn entries(&self) -> Vec<(K, TxRecord)> {
        self.inner
            .lock()
            .expect("ledger lock")
            .by_key
            .iter()
            .filter(|(_, (_, terminal))| !terminal)
            .map(|(k, (r, _))| (k.clone(), r.clone()))
            .collect()
    }

    /// Every record, terminal or not, with whether it is marked terminal, in
    /// no particular order.
    #[must_use]
    pub fn records(&self) -> Vec<(K, TxRecord, bool)> {
        self.inner
            .lock()
            .expect("ledger lock")
            .by_key
            .iter()
            .map(|(k, (r, terminal))| (k.clone(), r.clone(), *terminal))
            .collect()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().expect("ledger lock").by_key.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Slot margin the expiry proof requires between the height-proving node's
/// bank slot (slot_A, from `getEpochInfo.absoluteSlot`) and the searched
/// status node's `context.slot`. Residual assumption (spec Invariant 5): the
/// answering node, at processed slot ≥ slot_A + this margin, has itself
/// rooted through slot_A.
///
/// The execution client reads at `confirmed` or `finalized`, which are one
/// level with the root (agave v4.4.2 `core/src/commitment_service.rs:184-205`;
/// the root is the highest finalized block, `votor/src/event_handler.rs:927-990`).
/// So the height proof is read on a finalized bank: every block ≤ lvbh is
/// final when slot_A is recorded, and the searched read finds a rooted
/// transaction (`rpc/src/rpc.rs:1687-1750`).
///
/// A node's root trails its tip by 1 to 2 slots (measured 2026-11-30, two
/// endpoints). 512 slots is about 110 s at that day's 214 ms slot. It is a
/// count of slots, not a time: the property is a node's progress past a
/// finalization.
pub const ROOTING_MARGIN_SLOTS: u64 = 512;

/// The least wait from a transaction's last send to its resend (spec §1.6
/// step 7, §4): agave's own retry cadence, the send-transaction service's
/// `DEFAULT_RETRY_RATE_MS`.
pub const REBROADCAST_INTERVAL_MS: u64 = 2_000;

/// The pause from a reply of a notified read to its next `getTransaction`
/// (spec §1.9 Hint, §4).
pub const WAKE_REREAD_MS: u64 = 20;

/// `getTransaction` reads of a notified read after its first (spec §1.9
/// Hint, §4).
pub const WAKE_REREADS: u32 = 3;

/// `error.data.err` of a send refused at preflight by a node that does not
/// hold the transaction's blockhash: nothing was forwarded (spec §1.6).
const BLOCKHASH_NOT_FOUND: &str = "BlockhashNotFound";

/// A notified read of `signature` (spec §1.9 Hint): `getTransaction` at
/// once and, while it returns nothing or fails, again [`WAKE_REREAD_MS`]
/// after each reply, [`WAKE_REREADS`] more times at the most. The first
/// reply that holds the transaction; `None` when no read did. A read that
/// fails is logged and counts as one that returned nothing.
pub async fn notified_read<R: SolanaRpc + ?Sized>(
    rpc: &R,
    signature: &str,
) -> Option<TransactionRead> {
    for attempt in 1..=1 + WAKE_REREADS {
        if attempt > 1 {
            tokio::time::sleep(Duration::from_millis(WAKE_REREAD_MS)).await;
        }
        match rpc.get_transaction(signature).await {
            Ok(Some(read)) => return Some(read),
            Ok(None) => {}
            Err(e) => {
                log::warn!("deriverse: notified read of {signature}: getTransaction failed ({e:#})")
            }
        }
    }
    None
}

/// A transaction error as an outcome carries it: compact JSON, as endpoint
/// text (spec §2.1).
fn error_text(err: &serde_json::Value) -> String {
    endpoint_text([&*err.to_string()], ENDPOINT_TEXT_CHARS)
}

/// The transaction a log notification gives (spec §1.6 step 7, §1.9 Apply,
/// Hint): its slot, `err` and lines, and no venue instructions, when it has
/// a slot and either an `err` that is not null or is full: it has lines, and
/// none of them is [`LOG_TRUNCATED`](crate::decode::logs::LOG_TRUNCATED).
/// `None`: the transaction is to be read.
#[must_use]
pub fn notified_transaction(notification: &LogsNotification) -> Option<TransactionRead> {
    let slot = notification.slot?;
    let full = !notification.logs.is_empty() && !logs_truncated(&notification.logs);
    (notification.err.is_some() || full).then(|| {
        (
            slot,
            notification.err.clone(),
            notification.logs.clone(),
            None,
        )
    })
}

/// The registered polls a caller hands log notifications to, by signature
/// (spec §1.6 step 7): one registration per signature's polls, made before
/// the send (or at the restart at `connect`) and removed at their outcome,
/// their future dropped included. A clone is the same registry.
#[derive(Clone, Default)]
pub struct Wakes(Arc<Mutex<HashMap<String, Arc<Wake>>>>);

/// One registration's notifications: at most one stored permit, and the
/// latest notification of its signature that no poll took.
#[derive(Default)]
struct Wake {
    permit: Notify,
    latest: Mutex<Option<LogsNotification>>,
}

impl Wakes {
    /// With a registration of `notification.signature`: the notification is
    /// its latest, in place of any it held, and it ends the registration's
    /// pause at once, or its next pause at its start when none runs. With no
    /// registration of that signature: nothing.
    pub fn wake(&self, notification: &LogsNotification) {
        let wake = self
            .0
            .lock()
            .expect("wakes lock")
            .get(&notification.signature)
            .cloned();
        if let Some(wake) = wake {
            *wake.latest.lock().expect("wake lock") = Some(notification.clone());
            wake.permit.notify_one();
        }
    }

    /// The polls registered.
    #[must_use]
    pub fn polls(&self) -> usize {
        self.0.lock().expect("wakes lock").len()
    }

    /// Register the polls of `signature` until the registration drops.
    fn register(&self, signature: &str) -> Registration<'_> {
        let wake = Arc::new(Wake::default());
        self.0
            .lock()
            .expect("wakes lock")
            .insert(signature.to_string(), Arc::clone(&wake));
        Registration {
            wakes: self,
            signature: signature.to_string(),
            wake,
        }
    }
}

/// A signature's registration in [`Wakes`]; dropped, it is removed.
struct Registration<'a> {
    wakes: &'a Wakes,
    signature: String,
    wake: Arc<Wake>,
}

impl Registration<'_> {
    /// The latest notification that no earlier take took, spending a stored
    /// permit: the poll about to begin takes it.
    fn take(&self) -> Option<LogsNotification> {
        let _ = self.wake.permit.notified().now_or_never();
        self.wake.latest.lock().expect("wake lock").take()
    }

    /// Ends when there is a notification that no take took.
    async fn untaken(&self) {
        loop {
            self.wake.permit.notified().await;
            // A permit whose notification the last take already had is spent.
            if self.wake.latest.lock().expect("wake lock").is_some() {
                return;
            }
        }
    }

    /// A pause of `period`, ended at once by a notification.
    async fn pause(&self, period: Duration) {
        tokio::select! {
            biased;
            () = self.wake.permit.notified() => {}
            () = tokio::time::sleep(period) => {}
        }
    }
}

impl Drop for Registration<'_> {
    /// Removes this registration, and not a later one of the same signature.
    fn drop(&mut self) {
        let mut polls = self.wakes.0.lock().expect("wakes lock");
        if polls
            .get(&self.signature)
            .is_some_and(|wake| Arc::ptr_eq(wake, &self.wake))
        {
            polls.remove(&self.signature);
        }
    }
}

/// The endpoint a [`TxSender`] asks when another fails (spec §1.6
/// Fallback).
pub struct Fallback<R: SolanaRpc + ?Sized> {
    pub rpc: Arc<R>,
    /// How long an endpoint is waited for before the other is asked.
    pub after: Duration,
}

/// The endpoint the next send goes to, and the one that takes its place when
/// it fails.
type Route<'a, R> = (&'a R, Option<&'a R>);

/// The other endpoint of `route` in place of the next one; no change without
/// one.
fn turn<R: ?Sized>(route: &mut Route<'_, R>) {
    if let (asked, Some(other)) = route {
        std::mem::swap(asked, other);
    }
}

/// A sent transaction's signed bytes and its sends, which the poll that
/// follows its send resends from.
struct Sent<'a, R: SolanaRpc + ?Sized> {
    bytes: &'a str,
    /// Where the next resend goes.
    route: Route<'a, R>,
    /// The first send.
    first: Instant,
    /// The last send; `None` after a first send that forwarded nothing.
    last: Option<Instant>,
    /// The first send forwarded nothing, or failed and has another endpoint
    /// to go to: it is repeated before the first poll.
    at_once: bool,
    /// Resends so far.
    resends: u32,
}

/// Whether a send of `signature` so answered failed at its endpoint: no
/// answer, another transaction's signature, or a refusal that names no error
/// of the transaction (a rate limit, a refused key, a node behind). Another
/// endpoint can still take the transaction.
fn endpoint_failed(reply: &Result<String, SendError>, signature: &str) -> bool {
    match reply {
        Ok(echoed) => echoed != signature,
        Err(SendError::Transport(_)) => true,
        Err(SendError::Definitive { err, .. }) => err.is_none(),
    }
}

/// `request`, dropped after `after` when it is set. `Err`: it had not ended
/// by then, in words.
async fn within<T>(
    after: Option<Duration>,
    request: impl std::future::Future<Output = T>,
) -> Result<T, String> {
    match after {
        None => Ok(request.await),
        Some(after) => tokio::time::timeout(after, request)
            .await
            .map_err(|_| format!("no answer in {} ms", after.as_millis())),
    }
}

/// Send `bytes` again through `route`, skipping preflight, at each
/// notification of `resend`, then clear `unanswered`; each waits `after` for
/// its answer when that is set. A reply decides nothing but where the next
/// goes: to the other endpoint after one that failed ([`endpoint_failed`]).
async fn resends<R: SolanaRpc + ?Sized>(
    signature: &str,
    bytes: &str,
    mut route: Route<'_, R>,
    after: Option<Duration>,
    unanswered: &AtomicBool,
    resend: &Notify,
) -> Infallible {
    loop {
        resend.notified().await;
        let reply = within(after, route.0.resend_transaction(bytes))
            .await
            .unwrap_or_else(|silence| Err(SendError::Transport(silence)));
        log::debug!("deriverse tx: resend of signature={signature} answered: {reply:?}");
        if endpoint_failed(&reply, signature) {
            turn(&mut route);
        }
        unanswered.store(false, Ordering::SeqCst);
    }
}

/// `send_rpc` takes the first send and every resend (spec §1.6 steps 6 and
/// 7); `rpc` every read. With `fallback`, its endpoint is polled too once a
/// poll of `rpc` failed, and a send of [`Self::submit_leaving_to_chain`] that
/// fails is followed by one through the other (spec §1.6 Fallback). A signature's
/// polls are registered in `wakes`
/// (`Wakes::default()`: a registry no caller hands a notification).
pub struct TxSender<R: SolanaRpc + ?Sized> {
    pub rpc: Arc<R>,
    pub send_rpc: Arc<R>,
    pub fallback: Option<Fallback<R>>,
    pub poll_interval_ms: u64,
    pub wakes: Wakes,
}

impl<R: SolanaRpc + ?Sized> TxSender<R> {
    /// Send, then poll to a terminal outcome, resending the same bytes
    /// while the poll sees no status (spec §1.6). The signature's polls are
    /// registered in `wakes` before the send (module doc). The send's reply
    /// is `send_rpc`'s. Error taxonomy:
    /// - a definitive RPC error response → `Rejected` (reason the
    ///   endpoint's text), but one whose `err` is `"BlockhashNotFound"`:
    ///   nothing was forwarded, and the poll resends at its first iteration,
    ///   unless that iteration's height read records slot_A (the blockhash
    ///   was expired): then nothing is resent and the proof decides;
    /// - a transport-level send failure, or a reply naming another
    ///   signature → the tx may have reached the leader: enter the
    ///   Pending/expiry path, never a terminal event at send time.
    pub async fn submit_and_confirm(
        &self,
        tx: &VersionedTransaction,
        last_valid_block_height: u64,
    ) -> SubmitOutcome {
        let sends = (&*self.send_rpc, None);
        self.submit(tx, last_valid_block_height, sends, false, |_| false)
            .await
    }

    /// How long a send through `route` is waited for: `Fallback::after` with
    /// another endpoint to take its place, else as long as it takes.
    fn patience(&self, route: &Route<'_, R>) -> Option<Duration> {
        route.1.and(self.fallback.as_ref()).map(|f| f.after)
    }

    /// [`Self::submit_and_confirm`], but a definitive RPC error response
    /// whose `err`, as compact JSON, `to_chain` picks is no outcome either:
    /// the simulated state can be older than the one `tx` was made for.
    /// Nothing was forwarded; the bytes are sent again at once, skipping
    /// preflight, and the landed transaction or the expiry proof decides.
    ///
    /// With `fallback`, a first send that fails at its endpoint
    /// ([`endpoint_failed`]; no answer after `Fallback::after` is one) is
    /// repeated at once through the other endpoint, and a resend that fails
    /// is followed by one through the other. `by_fallback`: the endpoint of
    /// `rpc` failed for this transaction already: `fallback`'s takes its
    /// first send, and both are polled from the first poll.
    pub async fn submit_leaving_to_chain(
        &self,
        tx: &VersionedTransaction,
        last_valid_block_height: u64,
        by_fallback: bool,
        to_chain: impl Fn(&str) -> bool,
    ) -> SubmitOutcome {
        let mut sends: Route<'_, R> = (
            &*self.send_rpc,
            self.fallback.as_ref().map(|fallback| &*fallback.rpc),
        );
        if by_fallback {
            turn(&mut sends);
        }
        self.submit(tx, last_valid_block_height, sends, by_fallback, to_chain)
            .await
    }

    async fn submit(
        &self,
        tx: &VersionedTransaction,
        last_valid_block_height: u64,
        mut sends: Route<'_, R>,
        by_fallback: bool,
        to_chain: impl Fn(&str) -> bool,
    ) -> SubmitOutcome {
        let signature = tx.signature_base58();
        let bytes = tx.base64();
        // Registered before the send: a notification that comes during it
        // is the first poll's.
        let registration = self.wakes.register(&signature);
        let first = Instant::now();
        let mut last = Some(first);
        let reply = within(self.patience(&sends), sends.0.send_transaction(&bytes))
            .await
            .unwrap_or_else(|silence| Err(SendError::Transport(silence)));
        let mut at_once = sends.1.is_some() && endpoint_failed(&reply, &signature);
        if at_once {
            log::warn!(
                "deriverse send of {signature}: failed at its endpoint; sending it again through \
                 the other"
            );
            turn(&mut sends);
        }
        match reply {
            Ok(sig) if sig == signature => {}
            Ok(sig) => log::warn!(
                "deriverse send of {signature}: the node echoed a foreign signature ({sig}); \
                 outcome unknown — polling to expiry"
            ),
            Err(e) if at_once => log::warn!("deriverse send of {signature}: {e}"),
            Err(SendError::Definitive { err: Some(err), .. }) if err == BLOCKHASH_NOT_FOUND => {
                log::info!(
                    "deriverse tx: signature={signature} send refused at preflight: \
                     {BLOCKHASH_NOT_FOUND}; pending"
                );
                last = None;
            }
            Err(SendError::Definitive { reason, err }) => {
                let err = err.as_ref().map(error_text);
                let Some(err) = err.as_deref().filter(|e| to_chain(e)) else {
                    return SubmitOutcome::Rejected { reason, err };
                };
                log::info!(
                    "deriverse tx: signature={signature} send refused at preflight: {err}; \
                     left to the chain"
                );
                last = None;
                at_once = true;
            }
            Err(SendError::Transport(e)) => {
                log::warn!(
                    "deriverse send transport failure ({e}); outcome unknown — polling to expiry"
                );
            }
        }
        let sent = Sent {
            bytes: &bytes,
            route: sends,
            first,
            last,
            at_once,
            resends: 0,
        };
        self.poll(
            registration,
            last_valid_block_height,
            by_fallback,
            Some(sent),
        )
        .await
        .into()
    }

    /// Poll `getSignatureStatuses` until `confirmed`/`finalized` (then fetch
    /// logs via `getTransaction`) or until expiry is PROVEN, in like units:
    /// `getEpochInfo` shows `block_height > last_valid_block_height`
    /// (height vs height, one node — its `absoluteSlot` recorded once, as
    /// slot_A, and the height not read again), then a ledger-backed status
    /// re-check, in that iteration or a later one, answered by a node at
    /// `context.slot ≥ slot_A + ROOTING_MARGIN_SLOTS` (slot vs slot) comes
    /// back absent. Never expires early.
    ///
    /// Expiry-race guard: the status read and the height read are not
    /// atomic — the transaction can land in a block ≤ lvbh between them.
    /// Only a status read taken after the height proof is proof of absence.
    /// The slot gate must never compare `context.slot` against lvbh:
    /// cumulative skipped slots put every node's slot far above any block
    /// height, so that comparison always passes and rejects nothing.
    ///
    /// Lifecycle edges: the ONLY exits are `Confirmed` and
    /// proven `Expired` (Invariant 5 — no code path fabricates a terminal
    /// state for a transaction still in flight). Transient RPC failures and
    /// a confirmed-but-not-yet-fetchable transaction log loudly and keep
    /// polling.
    ///
    /// DELIBERATELY UNBOUNDED: this loop never gives up on its own —
    /// cancellation is the caller's responsibility. Attended bins rely on
    /// operator interrupt; the execution client aborts the polling task at
    /// teardown, retains its ledger entry and restarts the poll at the next
    /// `connect` (spec Invariant 17). This poll holds no bytes and sends
    /// nothing.
    ///
    /// The polls are registered in `wakes` until the outcome. The first is
    /// at once; each next one follows a pause of `poll_interval_ms`, which a
    /// notification of `signature` ends at once, and a poll begins by taking
    /// the latest notification no poll took: the transaction it gives is the
    /// outcome, any other starts a notified read (module doc). With
    /// `fallback`, its endpoint is polled too, every `poll_interval_ms`, once
    /// a poll failed or had no answer for `Fallback::after`, and a
    /// notification ends the poll of `rpc` it comes in.
    pub async fn poll_to_outcome(
        &self,
        signature: &str,
        last_valid_block_height: u64,
    ) -> TxOutcome {
        self.poll(
            self.wakes.register(signature),
            last_valid_block_height,
            false,
            None,
        )
        .await
    }

    /// [`Self::poll_to_outcome`], resending `sent`'s bytes (spec §1.6 step
    /// 7): after an iteration whose latest answered status read, if any,
    /// returned no status, with slot_A not recorded,
    /// `REBROADCAST_INTERVAL_MS` or more after the last send (at once after
    /// a send that forwarded nothing), and no resend unanswered; and before
    /// the first pause, with `sent.at_once`. A resend
    /// runs beside the poll, which never waits for it; its reply is logged
    /// and decides only where the next one goes. With `sent`, the first
    /// iteration follows a pause.
    ///
    /// `rpc` is polled until the outcome. `fallback`'s endpoint is polled
    /// beside it from the first iteration on with `by_fallback`, else once an
    /// iteration failed, or one, or several in a row that a notification
    /// each dropped, had no answer for `Fallback::after`. The first outcome
    /// of the two is the outcome; the two share slot_A and the latest
    /// answered status read. `registration`, of the signature polled, is
    /// dropped when this returns or is dropped.
    async fn poll(
        &self,
        registration: Registration<'_>,
        last_valid_block_height: u64,
        by_fallback: bool,
        sent: Option<Sent<'_, R>>,
    ) -> TxOutcome {
        let signature = registration.signature.as_str();
        let again = sent.as_ref().map(|s| (s.bytes, s.route));
        let at_once = sent.as_ref().map(|s| s.at_once);
        let sent = Mutex::new(sent);
        let unanswered = AtomicBool::new(false);
        let resend = Notify::new();
        // 0 is read as 1 (spec §2.5), matching reconcile_interval_secs.
        let period = Duration::from_millis(self.poll_interval_ms.max(1));
        let slot_a = OnceLock::new();
        let seen = AtomicBool::new(false);
        // Resends when one is due, at once with `now`.
        let send_again = |now: bool| {
            let mut sent = sent.lock().expect("sent lock");
            let Some(s) = sent.as_mut() else { return };
            let due = s.last.is_none_or(|last| {
                last.elapsed() >= Duration::from_millis(REBROADCAST_INTERVAL_MS)
            });
            let unseen = !seen.load(Ordering::SeqCst) && slot_a.get().is_none();
            if !(now || due && unseen && !unanswered.load(Ordering::SeqCst)) {
                return;
            }
            s.resends += 1;
            s.last = Some(Instant::now());
            log::info!(
                "deriverse tx: resend {} of signature={signature}, {} ms after its first send",
                s.resends,
                s.first.elapsed().as_millis()
            );
            unanswered.store(true, Ordering::SeqCst);
            resend.notify_one();
        };
        // `fallback`'s polls start at its permit.
        let beside = Notify::new();
        let after = self.fallback.as_ref().map(|fallback| fallback.after);
        let polls = async {
            if let Some(at_once) = at_once {
                if at_once {
                    send_again(true);
                }
                registration.pause(period).await;
            }
            // Whether `fallback`'s endpoint is still to be asked.
            let mut alone = after.is_some();
            let mut ask_beside = |why: &str| {
                if std::mem::take(&mut alone) {
                    log::info!(
                        "deriverse tx: signature={signature} is polled at the fallback endpoint \
                         too: {why}"
                    );
                    beside.notify_one();
                }
            };
            if by_fallback {
                ask_beside("its blockhash is that endpoint's");
            }
            // Since when an iteration waits, those a notification dropped
            // included.
            let mut asked = None;
            loop {
                let notified = registration.take();
                let poll = self.poll_once(
                    &self.rpc,
                    signature,
                    last_valid_block_height,
                    &slot_a,
                    &seen,
                    notified,
                );
                let mut poll = std::pin::pin!(poll);
                let since = *asked.get_or_insert_with(Instant::now);
                let mut waited = false;
                let polled = loop {
                    tokio::select! {
                        biased;
                        polled = &mut poll => break Some(polled),
                        () = registration.untaken(), if after.is_some() => break None,
                        () = tokio::time::sleep_until(since + after.unwrap_or_default()),
                            if after.is_some() && !waited =>
                        {
                            waited = true;
                            ask_beside("the first one is silent");
                        }
                    }
                };
                let Some(polled) = polled else { continue };
                asked = None;
                match polled {
                    Ok(Some(outcome)) => return outcome,
                    Ok(None) => {}
                    Err(e) => {
                        log::warn!(
                            "deriverse confirm poll transient failure for {signature} ({e}); \
                             tx still in flight — retrying"
                        );
                        ask_beside("a poll of the first one failed");
                    }
                }
                send_again(false);
                registration.pause(period).await;
            }
        };
        let polls_beside = async {
            let Some(fallback) = &self.fallback else {
                return std::future::pending().await;
            };
            beside.notified().await;
            loop {
                let polled = self.poll_once(
                    &fallback.rpc,
                    signature,
                    last_valid_block_height,
                    &slot_a,
                    &seen,
                    None,
                );
                match polled.await {
                    Ok(Some(outcome)) => return outcome,
                    Ok(None) => {}
                    Err(e) => log::warn!(
                        "deriverse confirm poll of the fallback endpoint failed for {signature} \
                         ({e}); tx still in flight — retrying"
                    ),
                }
                send_again(false);
                tokio::time::sleep(period).await;
            }
        };
        let resends = async {
            match again {
                Some((bytes, route)) => {
                    let after = self.patience(&route);
                    resends(signature, bytes, route, after, &unanswered, &resend).await
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            outcome = polls => outcome,
            outcome = polls_beside => outcome,
            never = resends => match never {},
        }
    }

    /// One poll iteration: `Ok(Some(_))` = proven outcome, `Ok(None)` = still
    /// in flight, `Err` = transient RPC failure (the outer loop retries).
    /// `slot_a` is empty until the height proof; the iteration that makes
    /// it records slot_A there, and every later iteration reads it. `seen`
    /// is whether the latest answered status read returned a status.
    /// `notified`: the latest notification of `signature` that no earlier
    /// iteration took. The transaction it gives ([`notified_transaction`])
    /// is the outcome; one that gives none starts the iteration with a
    /// [`notified_read`]. Every read is `rpc`'s.
    async fn poll_once(
        &self,
        rpc: &R,
        signature: &str,
        last_valid_block_height: u64,
        slot_a: &OnceLock<u64>,
        seen: &AtomicBool,
        notified: Option<LogsNotification>,
    ) -> anyhow::Result<Option<TxOutcome>> {
        if let Some(notification) = notified {
            let read = match notified_transaction(&notification) {
                Some(transaction) => Some(transaction),
                None => notified_read(rpc, signature).await,
            };
            if let Some((slot, err, logs, venue_instructions)) = read {
                return Ok(Some(TxOutcome::Confirmed {
                    slot,
                    logs,
                    err: err.as_ref().map(error_text),
                    venue_instructions,
                }));
            }
        }
        let mut status = rpc.get_signature_status(signature).await?;
        seen.store(status.is_some(), Ordering::SeqCst);
        if status.is_none() {
            if slot_a.get().is_none() {
                // One atomic response: height (vs lvbh, like units) and the
                // same node's bank slot (slot_A, anchoring the slot-to-slot
                // acceptance gate below).
                let (absolute_slot, block_height) = rpc.get_epoch_info().await?;
                if block_height > last_valid_block_height {
                    log::info!(
                        "deriverse tx: signature={signature} block height {block_height} > \
                         lvbh={last_valid_block_height}: slot_A={absolute_slot}"
                    );
                    // The other endpoint's iteration can have recorded one
                    // meanwhile: that one stays.
                    let _ = slot_a.set(absolute_slot);
                }
            }
            if let Some(&slot_a) = slot_a.get() {
                // Re-check AFTER the height proof (see doc comment), and the
                // proof of absence must be LEDGER-backed: the recent-status
                // cache evicts ~150 blocks past lvbh and this loop
                // deliberately survives long outages, so a cache-backed None
                // here could false-Expire a landed (possibly FILLED)
                // transaction. Present = it landed in the gap — fall through
                // and handle the status.
                let (node_slot, searched) = rpc.get_signature_status_searched(signature).await?;
                match searched {
                    // Height and status are separate POSTs through a pooled
                    // client — behind a load balancer they can answer from
                    // different backends. The proof must be self-contained
                    // in like units: the ANSWERING node's context.slot must
                    // be ≥ slot_A + ROOTING_MARGIN_SLOTS, i.e. far enough
                    // past the height-proving node's bank slot to have
                    // rooted every block ≤ lvbh. (Never compare slot to
                    // lvbh: slots run tens of millions above block heights,
                    // so that gate is vacuous.)
                    None if node_slot >= slot_a.saturating_add(ROOTING_MARGIN_SLOTS) => {
                        log::info!(
                            "deriverse tx: signature={signature} expired: a searched read at \
                             context.slot={node_slot} (slot_A={slot_a}) holds no status"
                        );
                        return Ok(Some(TxOutcome::Expired));
                    }
                    None => {}
                    Some(s) => status = Some(s),
                }
            }
        }
        if let Some(status) = status {
            if matches!(
                status.confirmation_status.as_str(),
                "confirmed" | "finalized"
            ) {
                // On-chain error travels WITH the confirmation: a landed-
                // but-failed transaction must never read as success.
                let err = status.err.as_ref().map(error_text);
                if let Some((slot, _, logs, venue_instructions)) =
                    rpc.get_transaction(signature).await?
                {
                    return Ok(Some(TxOutcome::Confirmed {
                        slot,
                        logs,
                        err,
                        venue_instructions,
                    }));
                }
                // getTransaction may lag status by a beat; the tx is PROVEN
                // landed, so never manufacture an error — keep polling.
                log::warn!(
                    "deriverse: {signature} confirmed but getTransaction still empty — retrying"
                );
            }
            // Landed at `processed` commitment: keep polling — it either
            // confirms, or its block is dropped and expiry re-proves.
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::{SignatureEntry, SignatureStatus, TransactionRead};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Mock RPC: one node. Its slot advances `slot_step` after each answer
    /// that reports it (`getEpochInfo`'s `absoluteSlot`, the searched
    /// read's `context.slot`), riding 20M slots above the block height
    /// (realistic skipped-slot gap), which advances one per
    /// `get_epoch_info` call. The cache read is always absent; the searched
    /// read is absent until the node reaches `appears`'s slot, then serves
    /// its status.
    struct NodeRpc {
        slot: AtomicU64,
        slot_step: u64,
        height: AtomicU64,
        appears: Option<(u64, SignatureStatus)>,
        /// Every `get_epoch_info` answer: `(absolute_slot, block_height)`.
        epochs: Mutex<Vec<(u64, u64)>>,
        /// The node slot of every searched answer.
        searched: Mutex<Vec<u64>>,
    }

    impl NodeRpc {
        fn new(height: u64, slot_step: u64) -> Self {
            Self {
                slot: AtomicU64::new(height + 20_000_000),
                slot_step,
                height: AtomicU64::new(height),
                appears: None,
                epochs: Mutex::new(Vec::new()),
                searched: Mutex::new(Vec::new()),
            }
        }

        fn next_slot(&self) -> u64 {
            self.slot.fetch_add(self.slot_step, Ordering::SeqCst)
        }

        /// slot_A: the `absoluteSlot` of the first `getEpochInfo` answer
        /// past `lvbh`.
        fn anchor(&self, lvbh: u64) -> u64 {
            self.epochs
                .lock()
                .unwrap()
                .iter()
                .find(|(_, height)| *height > lvbh)
                .expect("a height past lvbh")
                .0
        }

        fn epoch_calls(&self) -> usize {
            self.epochs.lock().unwrap().len()
        }

        fn searched_slots(&self) -> Vec<u64> {
            self.searched.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl SolanaRpc for NodeRpc {
        async fn get_account_info(
            &self,
            _p: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_program_accounts(
            &self,
            _m: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
            unimplemented!("not used")
        }
        async fn get_block_height(&self) -> anyhow::Result<u64> {
            unimplemented!("not used: the proving sequence reads getEpochInfo")
        }
        async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
            let answer = (self.next_slot(), self.height.fetch_add(1, Ordering::SeqCst));
            self.epochs.lock().unwrap().push(answer);
            Ok(answer)
        }
        async fn get_slot(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_balance(&self, _p: &str) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_signature_status(&self, _s: &str) -> anyhow::Result<Option<SignatureStatus>> {
            Ok(None)
        }
        async fn get_signature_status_searched(
            &self,
            _s: &str,
        ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
            let slot = self.next_slot();
            self.searched.lock().unwrap().push(slot);
            let status = self
                .appears
                .as_ref()
                .filter(|(at, _)| slot >= *at)
                .map(|(_, status)| status.clone());
            Ok((slot, status))
        }
        async fn send_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn resend_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn get_transaction(&self, _s: &str) -> anyhow::Result<Option<TransactionRead>> {
            Ok(self.appears.as_ref().map(|(_, status)| {
                (
                    status.slot,
                    status.err.clone(),
                    vec!["Program log: landed".to_string()],
                    Some(0),
                )
            }))
        }
        async fn get_multiple_accounts(
            &self,
            _p: &[String],
        ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
            unimplemented!("not used")
        }
        async fn get_signatures_for_address(
            &self,
            _a: &str,
            _l: usize,
        ) -> anyhow::Result<Vec<SignatureEntry>> {
            unimplemented!("not used")
        }
    }

    /// The generic transport accepts `dyn SolanaRpc`
    /// (the execution client's `Transport` holds `Arc<dyn SolanaRpc>`,
    /// spec C2) — this must COMPILE, not just run.
    #[tokio::test(start_paused = true)]
    async fn tx_sender_accepts_dyn_rpc() {
        let rpc: Arc<dyn SolanaRpc> = Arc::new(NodeRpc::new(100, 2));
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert_eq!(outcome, TxOutcome::Expired);
    }

    /// Pending → Expired only after block height passes
    /// last_valid_block_height. Heights returned: 100, 101, ..., lvbh
    /// (=105, still pending), 106 → slot_A, then Expired at the rooting
    /// margin.
    #[tokio::test(start_paused = true)]
    async fn expiry_fires_exactly_when_height_passes_lvbh_never_before() {
        let rpc = Arc::new(NodeRpc::new(100, 2));
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let lvbh = 105u64;
        let outcome = sender.poll_to_outcome("sig111", lvbh).await;
        assert_eq!(outcome, TxOutcome::Expired);
        // Heights seen: 100..=106 — seven height reads. The one at
        // height == lvbh (105) proved nothing; 106 (> lvbh) recorded
        // slot_A, and no height was read after it.
        assert_eq!(rpc.epoch_calls(), 7);
    }

    /// `poll_interval_ms = 0` is read as 1 (spec §2.5): without the clamp,
    /// `sleep(0)` advances no paused time and the loop busy-polls.
    #[tokio::test(start_paused = true)]
    async fn a_poll_interval_of_zero_waits_one_millisecond_between_polls() {
        let rpc = Arc::new(NodeRpc::new(100, 2));
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 0,
            wakes: Wakes::default(),
        };
        let start = tokio::time::Instant::now();
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert_eq!(outcome, TxOutcome::Expired);
        // Same seven height reads as the sibling: six sleeps of 1 ms each
        // between them, then more for the rooting-margin status polls.
        assert!(
            start.elapsed() >= Duration::from_millis(6),
            "elapsed {:?} — a zero interval would leave paused time at zero",
            start.elapsed()
        );
        assert_eq!(rpc.epoch_calls(), 7);
    }

    #[tokio::test(start_paused = true)]
    async fn height_equal_to_lvbh_is_still_pending() {
        // One-shot: mock pinned AT lvbh forever would loop; assert the
        // predicate directly at the boundary by giving exactly two heights.
        let rpc = Arc::new(NodeRpc::new(105, 2));
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: rpc,
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        // heights: 105 (== lvbh ⇒ pending), 106 (> lvbh ⇒ slot_A; expired
        // at the rooting margin)
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert_eq!(outcome, TxOutcome::Expired);
    }

    /// Virtual-time bound on the paused-clock polls below: thousands of
    /// iterations at `poll_interval_ms` = 1.
    const POLL_BOUND: Duration = Duration::from_secs(5);

    /// `poll_to_outcome` over `rpc`; `Err` when it has no outcome within
    /// `POLL_BOUND`.
    async fn bounded_poll(
        rpc: &Arc<NodeRpc>,
        lvbh: u64,
    ) -> Result<TxOutcome, tokio::time::error::Elapsed> {
        let sender = TxSender {
            rpc: Arc::clone(rpc),
            send_rpc: Arc::clone(rpc),
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        tokio::time::timeout(POLL_BOUND, sender.poll_to_outcome("sig111", lvbh)).await
    }

    /// A node moving 2 slots per call: the height proof records slot_A
    /// once, and `Expired` comes at the first searched read whose node
    /// slot reaches slot_A + ROOTING_MARGIN_SLOTS, never earlier.
    #[tokio::test(start_paused = true)]
    async fn expiry_proven_at_first_read_reaching_slot_a_plus_margin() {
        let lvbh = 105u64;
        let rpc = Arc::new(NodeRpc::new(lvbh - 1, 2));
        let outcome = bounded_poll(&rpc, lvbh).await;
        let anchor = rpc.anchor(lvbh);
        let searched = rpc.searched_slots();
        assert_eq!(
            outcome,
            Ok(TxOutcome::Expired),
            "{} searched reads, the last at slot_A + {}",
            searched.len(),
            searched.last().map_or(0, |s| s - anchor)
        );
        assert_eq!(searched.last(), Some(&(anchor + ROOTING_MARGIN_SLOTS)));
        assert!(searched[..searched.len() - 1]
            .iter()
            .all(|s| *s < anchor + ROOTING_MARGIN_SLOTS));
        // Heights 104 and 105 pending, 106 records slot_A; no height read
        // after it.
        assert_eq!(rpc.epoch_calls(), 3);
    }

    /// A node moving 1 slot per call: its searched read at slot_A + 511 is
    /// no proof; the next, at slot_A + 512, is.
    #[tokio::test(start_paused = true)]
    async fn node_at_slot_a_plus_511_is_not_expiry_proof() {
        let lvbh = 105u64;
        let rpc = Arc::new(NodeRpc::new(lvbh, 1));
        let outcome = bounded_poll(&rpc, lvbh).await;
        let anchor = rpc.anchor(lvbh);
        let offsets: Vec<u64> = rpc.searched_slots().iter().map(|s| s - anchor).collect();
        assert_eq!(
            outcome,
            Ok(TxOutcome::Expired),
            "{} searched reads, the last at slot_A + {:?}",
            offsets.len(),
            offsets.last()
        );
        assert_eq!(
            offsets[offsets.len() - 2..],
            [ROOTING_MARGIN_SLOTS - 1, ROOTING_MARGIN_SLOTS]
        );
    }

    /// A status the ledger shows only after slot_A (landed in a block ≤
    /// lvbh, visible late), before slot_A + ROOTING_MARGIN_SLOTS: it
    /// confirms, nothing expires.
    #[tokio::test(start_paused = true)]
    async fn status_appearing_before_the_margin_confirms_never_expires() {
        let lvbh = 105u64;
        let mut node = NodeRpc::new(lvbh + 1, 2);
        // The first height read is past lvbh: slot_A is the starting slot.
        let anchor = node.slot.load(Ordering::SeqCst);
        node.appears = Some((
            anchor + 300,
            SignatureStatus {
                slot: anchor - 5,
                confirmation_status: "confirmed".to_string(),
                err: None,
            },
        ));
        let rpc = Arc::new(node);
        let outcome = bounded_poll(&rpc, lvbh).await;
        assert_eq!(rpc.anchor(lvbh), anchor);
        assert!(
            matches!(outcome, Ok(TxOutcome::Confirmed { slot, .. }) if slot == anchor - 5),
            "{outcome:?}"
        );
        let last = *rpc.searched_slots().last().expect("a searched read");
        assert!((anchor + 300..anchor + ROOTING_MARGIN_SLOTS).contains(&last));
    }

    /// Mock RPC reproducing both the expiry race AND cache eviction: the
    /// cheap cache read ALWAYS returns None (landed in the status/height gap
    /// or evicted after a long outage); only the ledger-backed searched read
    /// finds the confirmed transaction. Block height is already past lvbh.
    struct RaceRpc {
        status_calls: AtomicU64,
    }

    #[async_trait::async_trait]
    impl SolanaRpc for RaceRpc {
        async fn get_account_info(
            &self,
            _p: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_program_accounts(
            &self,
            _m: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
            unimplemented!("not used")
        }
        async fn get_block_height(&self) -> anyhow::Result<u64> {
            unimplemented!("not used: the proving sequence reads getEpochInfo")
        }
        async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
            Ok((360_000_000, 200)) // height already past lvbh
        }
        async fn get_slot(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_balance(&self, _p: &str) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_signature_status(&self, _s: &str) -> anyhow::Result<Option<SignatureStatus>> {
            self.status_calls.fetch_add(1, Ordering::SeqCst);
            Ok(None) // cache read: not visible (gap landing / evicted)
        }
        async fn get_signature_status_searched(
            &self,
            _s: &str,
        ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
            Ok((
                360_001_000,
                Some(SignatureStatus {
                    slot: 99,
                    confirmation_status: "confirmed".to_string(),
                    err: None,
                }),
            ))
        }
        async fn send_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn resend_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn get_transaction(&self, _s: &str) -> anyhow::Result<Option<TransactionRead>> {
            Ok(Some((
                99,
                None,
                vec!["Program log: landed".to_string()],
                Some(0),
            )))
        }
        async fn get_multiple_accounts(
            &self,
            _p: &[String],
        ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
            unimplemented!("not used")
        }
        async fn get_signatures_for_address(
            &self,
            _a: &str,
            _l: usize,
        ) -> anyhow::Result<Vec<SignatureEntry>> {
            unimplemented!("not used")
        }
    }

    /// A transaction landing between the status read
    /// and the height read must resolve Confirmed, never Expired — expiry is
    /// proven only by a status read taken AFTER height > lvbh.
    #[tokio::test]
    async fn landing_between_status_and_height_reads_is_confirmed_not_expired() {
        let rpc = Arc::new(RaceRpc {
            status_calls: AtomicU64::new(0),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: rpc,
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert!(
            matches!(outcome, TxOutcome::Confirmed { slot: 99, .. }),
            "false Expired on the status/height race: {outcome:?}"
        );
    }

    /// The proving re-check must be the LEDGER-backed
    /// read. RaceRpc's cache read returns None on every call (as it does
    /// after recent-status-cache eviction, ~150 blocks past lvbh); only the
    /// searched read finds the landed transaction. A cache-backed re-check
    /// would false-Expire a landed — possibly filled — order.
    #[tokio::test]
    async fn evicted_cache_status_never_proves_expiry() {
        let rpc = Arc::new(RaceRpc {
            status_calls: AtomicU64::new(0),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert!(
            matches!(outcome, TxOutcome::Confirmed { slot: 99, .. }),
            "cache None past lvbh must not read as expiry: {outcome:?}"
        );
        assert!(
            rpc.status_calls.load(Ordering::SeqCst) >= 1,
            "hot poll still uses the cheap cache read"
        );
    }

    /// Mock RPC for the load-balancer split, with REALISTIC mainnet-shaped
    /// numbers (slots ~3.6e8 run tens of millions above heights ~3.4e8):
    /// the epoch-info node proves height past lvbh at bank slot slot_A =
    /// 360_000_000; the first `lagging` searched reads answer from a node
    /// whose slot (360_000_200) is HUGE — far above lvbh = 340_000_000, so
    /// the retired `slot > lvbh` gate would have accepted it (the unit
    /// conflation this mock pins) — but below slot_A + ROOTING_MARGIN_SLOTS,
    /// so its None is NOT proof.
    struct LaggingNodeRpc {
        lagging: u64,
        searched_calls: AtomicU64,
    }

    #[async_trait::async_trait]
    impl SolanaRpc for LaggingNodeRpc {
        async fn get_account_info(
            &self,
            _p: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_program_accounts(
            &self,
            _m: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
            unimplemented!("not used")
        }
        async fn get_block_height(&self) -> anyhow::Result<u64> {
            unimplemented!("not used: the proving sequence reads getEpochInfo")
        }
        async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
            // Fresh backend: height 340_000_100 > lvbh, bank slot slot_A.
            Ok((360_000_000, 340_000_100))
        }
        async fn get_slot(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_balance(&self, _p: &str) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_signature_status(&self, _s: &str) -> anyhow::Result<Option<SignatureStatus>> {
            Ok(None)
        }
        async fn get_signature_status_searched(
            &self,
            _s: &str,
        ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
            if self.searched_calls.fetch_add(1, Ordering::SeqCst) < self.lagging {
                // Lagging backend: slot ≫ lvbh (the vacuous unit-conflated
                // gate would accept) but < slot_A + ROOTING_MARGIN_SLOTS —
                // its None is no proof.
                Ok((360_000_200, None))
            } else {
                // Caught-up backend: ≥ slot_A + margin — absence IS proof.
                Ok((360_000_600, None))
            }
        }
        async fn send_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn resend_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn get_transaction(&self, _s: &str) -> anyhow::Result<Option<TransactionRead>> {
            Ok(None)
        }
        async fn get_multiple_accounts(
            &self,
            _p: &[String],
        ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
            unimplemented!("not used")
        }
        async fn get_signatures_for_address(
            &self,
            _a: &str,
            _l: usize,
        ) -> anyhow::Result<Vec<SignatureEntry>> {
            unimplemented!("not used")
        }
    }

    /// The acceptance gate must compare
    /// slot to slot, never slot to block height. A lagging backend's None —
    /// answered at a slot far above lvbh (as every mainnet slot is) but
    /// below slot_A + ROOTING_MARGIN_SLOTS — is not proof; the loop keeps
    /// polling until a node past the slot threshold answers absent.
    #[tokio::test]
    async fn lagging_backend_none_is_not_expiry_proof() {
        let rpc = Arc::new(LaggingNodeRpc {
            lagging: 2,
            searched_calls: AtomicU64::new(0),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let lvbh = 340_000_000u64; // block-height units; slots run ~2e7 above
        let outcome = sender.poll_to_outcome("sig111", lvbh).await;
        assert_eq!(outcome, TxOutcome::Expired);
        assert_eq!(
            rpc.searched_calls.load(Ordering::SeqCst),
            3,
            "two lagging-node Nones (slot ≫ lvbh yet < slot_A + margin) \
             rejected, third (past the slot threshold) accepted"
        );
    }

    /// `lvbh` and slot_A of [`ResendRpc`].
    const RESEND_LVBH: u64 = 340_000_000;
    const RESEND_SLOT_A: u64 = 360_000_000;

    /// Mock RPC for the resend rule (spec §1.6 step 7), on the paused clock
    /// from its creation. The status read at time `t` is the last of
    /// `statuses` that starts at or before `t` (ms); `getEpochInfo` shows the
    /// block height past `RESEND_LVBH` from `height_past` on, at
    /// `RESEND_SLOT_A`; the searched read answers one slot short of the
    /// rooting margin until `proof`, at it after, with no status. The first
    /// send answers `send` (none: the signature), `send_delay` after it is
    /// recorded; each resend the next of
    /// `resend_replies` (the signature when none is left), or never with
    /// `resends_held`. Every send and resend is recorded with its time, and
    /// every status read and `getTransaction` with the time it was asked; a
    /// status read takes `status_delay` to answer. A `getTransaction` at time
    /// `t` returns the transaction when the status at `t` is `confirmed` or
    /// `finalized`, with that status' slot and `err`, else nothing; the first
    /// `transaction_failures` of them fail.
    struct ResendRpc {
        start: tokio::time::Instant,
        signature: String,
        statuses: Vec<(u64, Option<SignatureStatus>)>,
        height_past: Duration,
        proof: Duration,
        send: Mutex<Option<Result<String, SendError>>>,
        send_delay: Duration,
        resend_replies: Mutex<std::collections::VecDeque<Result<String, SendError>>>,
        resends_held: bool,
        sends: Mutex<Vec<(Duration, String)>>,
        resends: Mutex<Vec<(Duration, String)>>,
        status_delay: Duration,
        transaction_delay: Duration,
        transaction_failures: usize,
        reads: Mutex<Vec<(Duration, Read)>>,
    }

    /// A read a [`ResendRpc`] answered.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Read {
        Status,
        Transaction,
    }
    use Read::{Status as S, Transaction as T};

    impl ResendRpc {
        fn new(statuses: Vec<(u64, Option<SignatureStatus>)>) -> Self {
            Self {
                start: tokio::time::Instant::now(),
                signature: resend_tx().signature_base58(),
                statuses,
                height_past: Duration::from_secs(3_600),
                proof: Duration::from_secs(3_600),
                send: Mutex::new(None),
                send_delay: Duration::ZERO,
                resend_replies: Mutex::new(std::collections::VecDeque::new()),
                resends_held: false,
                sends: Mutex::new(Vec::new()),
                resends: Mutex::new(Vec::new()),
                status_delay: Duration::ZERO,
                transaction_delay: Duration::ZERO,
                transaction_failures: 0,
                reads: Mutex::new(Vec::new()),
            }
        }

        fn at(&self) -> Duration {
            self.start.elapsed()
        }

        /// The status now: the last of `statuses` that starts at or before.
        fn status(&self) -> Option<SignatureStatus> {
            let at = self.at().as_millis();
            self.statuses
                .iter()
                .rev()
                .find(|(from, _)| u128::from(*from) <= at)
                .and_then(|(_, status)| status.clone())
        }

        /// Records a read of `read` now; the reads of that kind so far.
        fn read(&self, read: Read) -> usize {
            let mut reads = self.reads.lock().unwrap();
            reads.push((self.at(), read));
            reads.iter().filter(|(_, r)| *r == read).count()
        }

        /// Every read, with its time (ms), in order.
        fn reads_ms(&self) -> Vec<(u128, Read)> {
            let reads = self.reads.lock().unwrap();
            reads.iter().map(|(at, r)| (at.as_millis(), *r)).collect()
        }

        /// The ms of each resend, and whether each carried the first
        /// send's bytes.
        fn resend_ms(&self) -> Vec<u128> {
            let sends = self.sends.lock().unwrap();
            let resends = self.resends.lock().unwrap();
            assert_eq!(sends.len(), 1, "one first send");
            assert!(
                resends.iter().all(|(_, bytes)| *bytes == sends[0].1),
                "a resend carries the first send's bytes"
            );
            resends.iter().map(|(at, _)| at.as_millis()).collect()
        }
    }

    #[async_trait::async_trait]
    impl SolanaRpc for ResendRpc {
        async fn get_account_info(
            &self,
            _p: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_program_accounts(
            &self,
            _m: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
            unimplemented!("not used")
        }
        async fn get_block_height(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
            let past = self.at() >= self.height_past;
            Ok((RESEND_SLOT_A, RESEND_LVBH + u64::from(past)))
        }
        async fn get_slot(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_balance(&self, _p: &str) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_signature_status(&self, _s: &str) -> anyhow::Result<Option<SignatureStatus>> {
            self.read(S);
            if !self.status_delay.is_zero() {
                tokio::time::sleep(self.status_delay).await;
            }
            Ok(self.status())
        }
        async fn get_signature_status_searched(
            &self,
            _s: &str,
        ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
            let proven = self.at() >= self.proof;
            let margin = ROOTING_MARGIN_SLOTS - u64::from(!proven);
            Ok((RESEND_SLOT_A + margin, None))
        }
        async fn send_transaction(&self, t: &str) -> Result<String, SendError> {
            self.sends.lock().unwrap().push((self.at(), t.to_string()));
            if !self.send_delay.is_zero() {
                tokio::time::sleep(self.send_delay).await;
            }
            let reply = self.send.lock().unwrap().take();
            reply.unwrap_or_else(|| Ok(self.signature.clone()))
        }
        async fn resend_transaction(&self, t: &str) -> Result<String, SendError> {
            self.resends
                .lock()
                .unwrap()
                .push((self.at(), t.to_string()));
            if self.resends_held {
                std::future::pending::<()>().await;
            }
            let reply = self.resend_replies.lock().unwrap().pop_front();
            reply.unwrap_or_else(|| Ok(self.signature.clone()))
        }
        async fn get_transaction(&self, _s: &str) -> anyhow::Result<Option<TransactionRead>> {
            if self.read(T) <= self.transaction_failures {
                anyhow::bail!("transient: connection reset by peer");
            }
            if !self.transaction_delay.is_zero() {
                tokio::time::sleep(self.transaction_delay).await;
            }
            Ok(self
                .status()
                .filter(|s| matches!(s.confirmation_status.as_str(), "confirmed" | "finalized"))
                .map(|s| {
                    (
                        s.slot,
                        s.err,
                        vec!["Program log: landed".to_string()],
                        Some(0),
                    )
                }))
        }
        async fn get_multiple_accounts(
            &self,
            _p: &[String],
        ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
            unimplemented!("not used")
        }
        async fn get_signatures_for_address(
            &self,
            _a: &str,
            _l: usize,
        ) -> anyhow::Result<Vec<SignatureEntry>> {
            unimplemented!("not used")
        }
    }

    /// The transaction the resend tests send.
    fn resend_tx() -> VersionedTransaction {
        VersionedTransaction {
            signatures: vec![[7u8; 64]],
            message: vec![0x80, 1, 2, 3],
        }
    }

    fn status(confirmation_status: &str) -> Option<SignatureStatus> {
        Some(SignatureStatus {
            slot: 42,
            confirmation_status: confirmation_status.to_string(),
            err: None,
        })
    }

    /// `submit_and_confirm` of [`resend_tx`] over `rpc`, polled every
    /// 500 ms: its outcome, and when it came (ms).
    async fn submit_polled(rpc: ResendRpc) -> (Arc<ResendRpc>, SubmitOutcome, u128) {
        let rpc = Arc::new(rpc);
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let outcome = sender.submit_and_confirm(&resend_tx(), RESEND_LVBH).await;
        let at = rpc.at().as_millis();
        (rpc, outcome, at)
    }

    fn is_confirmed(outcome: &SubmitOutcome) -> bool {
        matches!(outcome, SubmitOutcome::Confirmed { slot: 42, .. })
    }

    /// A transaction no status read sees is sent again at the first poll
    /// `REBROADCAST_INTERVAL_MS` after the last send, until slot_A is
    /// recorded (9 s) and never after; `Expired` comes by the proof (15 s).
    #[tokio::test(start_paused = true)]
    async fn an_unseen_transaction_is_sent_again_every_interval_until_slot_a() {
        let mut rpc = ResendRpc::new(vec![(0, None)]);
        rpc.height_past = Duration::from_secs(9);
        rpc.proof = Duration::from_secs(15);
        let (rpc, outcome, at) = submit_polled(rpc).await;
        assert_eq!((outcome, at), (SubmitOutcome::Expired, 15_000));
        assert_eq!(rpc.resend_ms(), [2_000, 4_000, 6_000, 8_000]);
    }

    /// No latch: a status seen (processed) holds the resends back; read
    /// absent again (its block skipped), the resends resume.
    #[tokio::test(start_paused = true)]
    async fn resending_resumes_when_a_seen_status_is_gone_again() {
        let rpc = ResendRpc::new(vec![
            (0, None),
            (2_500, status("processed")),
            (4_500, None),
            (7_000, status("confirmed")),
        ]);
        let (rpc, outcome, at) = submit_polled(rpc).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 7_000);
        assert_eq!(rpc.resend_ms(), [2_000, 4_500, 6_500]);
    }

    /// A resend that never answers holds back the next resend, never the
    /// poll: the outcome comes at the poll that sees it.
    #[tokio::test(start_paused = true)]
    async fn a_resend_that_never_answers_holds_back_no_poll_and_no_second_resend() {
        let mut rpc = ResendRpc::new(vec![(0, None), (5_000, status("confirmed"))]);
        rpc.resends_held = true;
        let (rpc, outcome, at) = submit_polled(rpc).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 5_000);
        assert_eq!(rpc.resend_ms(), [2_000]);
    }

    /// A first send refused at preflight with `BlockhashNotFound` forwarded
    /// nothing: the transaction is pending, never rejected, and is sent
    /// again at the first poll, one pause after the send, then at the
    /// interval.
    #[tokio::test(start_paused = true)]
    async fn a_blockhash_not_found_reply_is_pending_and_sent_again_at_the_first_poll() {
        let rpc = ResendRpc::new(vec![(0, None), (3_000, status("confirmed"))]);
        *rpc.send.lock().unwrap() = Some(Err(SendError::Definitive {
            reason: "Transaction simulation failed: Blockhash not found".to_string(),
            err: Some(serde_json::json!("BlockhashNotFound")),
        }));
        let (rpc, outcome, at) = submit_polled(rpc).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 3_000);
        assert_eq!(rpc.resend_ms(), [500, 2_500]);
    }

    /// `submit_leaving_to_chain` of [`resend_tx`] over `rpc`, its first send
    /// refused with venue error `code`, 175 left to the chain; polled every
    /// 500 ms.
    async fn refused_at_preflight(
        rpc: ResendRpc,
        code: u32,
    ) -> (Arc<ResendRpc>, SubmitOutcome, u128) {
        let err = |code: u32| serde_json::json!({"InstructionError": [2, {"Custom": code}]});
        *rpc.send.lock().unwrap() = Some(Err(SendError::Definitive {
            reason: "simulation failed".to_string(),
            err: Some(err(code)),
        }));
        let rpc = Arc::new(rpc);
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let left = err(175).to_string();
        let outcome = sender
            .submit_leaving_to_chain(&resend_tx(), RESEND_LVBH, false, |e| e == left)
            .await;
        let at = rpc.at().as_millis();
        (rpc, outcome, at)
    }

    /// A refusal at preflight the caller leaves to the chain is no outcome:
    /// the bytes are sent again at once, before the first poll, then at the
    /// interval; the landed transaction is the outcome.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_left_to_the_chain_is_sent_again_at_once() {
        let rpc = ResendRpc::new(vec![(0, None), (4_500, status("confirmed"))]);
        let (rpc, outcome, at) = refused_at_preflight(rpc, 175).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 4_500);
        assert_eq!(rpc.resend_ms(), [0, 2_000, 4_000]);
    }

    /// That resend holds back no poll when it is never answered.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_left_to_the_chain_is_polled_beside_its_resend() {
        let mut rpc = ResendRpc::new(vec![(0, None), (1_000, status("confirmed"))]);
        rpc.resends_held = true;
        let (rpc, outcome, at) = refused_at_preflight(rpc, 175).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 1_000);
        assert_eq!(rpc.resend_ms(), [0]);
    }

    /// A sender through `main`, with `spare` its fallback after 2 s, that
    /// polls every 500 ms.
    fn with_fallback(main: &Arc<ResendRpc>, spare: &Arc<ResendRpc>) -> TxSender<ResendRpc> {
        TxSender {
            rpc: Arc::clone(main),
            send_rpc: Arc::clone(main),
            fallback: Some(Fallback {
                rpc: Arc::clone(spare),
                after: Duration::from_secs(2),
            }),
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        }
    }

    /// `submit_leaving_to_chain` of [`resend_tx`], nothing left to the chain,
    /// by the sender of [`with_fallback`].
    async fn submit_with_fallback(
        main: ResendRpc,
        spare: ResendRpc,
        by_fallback: bool,
    ) -> (Arc<ResendRpc>, Arc<ResendRpc>, SubmitOutcome, u128) {
        let (main, spare) = (Arc::new(main), Arc::new(spare));
        let outcome = with_fallback(&main, &spare)
            .submit_leaving_to_chain(&resend_tx(), RESEND_LVBH, by_fallback, |_| false)
            .await;
        let at = main.at().as_millis();
        (main, spare, outcome, at)
    }

    /// The ms of each of `sends`.
    fn ms(sends: &Mutex<Vec<(Duration, String)>>) -> Vec<u128> {
        let sends = sends.lock().unwrap();
        sends.iter().map(|(at, _)| at.as_millis()).collect()
    }

    /// Spec §1.6 Fallback: a first send that fails at its endpoint, by a
    /// transport failure, a refusal that names no error of the transaction
    /// or another transaction's signature, goes again at once through the
    /// fallback endpoint, the same bytes, and so do the resends after it.
    #[tokio::test(start_paused = true)]
    async fn a_first_send_that_fails_goes_at_once_through_the_fallback() {
        for reply in [
            Err(SendError::Transport("HTTP 522".to_string())),
            Err(SendError::Definitive {
                reason: "HTTP 429: slow down".to_string(),
                err: None,
            }),
            Ok("5foreignSignature".to_string()),
        ] {
            let case = format!("{reply:?}");
            let main = ResendRpc::new(vec![(0, None), (3_000, status("confirmed"))]);
            *main.send.lock().unwrap() = Some(reply);
            let spare = ResendRpc::new(vec![(0, None)]);
            let (main, spare, outcome, at) = submit_with_fallback(main, spare, false).await;
            assert!(is_confirmed(&outcome), "{case}: {outcome:?}");
            assert_eq!(at, 3_000, "{case}");
            assert_eq!(main.resend_ms(), [0_u128; 0], "{case}");
            assert_eq!(ms(&spare.sends), [0_u128; 0], "{case}");
            assert_eq!(ms(&spare.resends), [0, 2_000], "{case}");
            assert_eq!(
                spare.resends.lock().unwrap()[0].1,
                main.sends.lock().unwrap()[0].1,
                "{case}: the same bytes"
            );
        }
    }

    /// A refusal that names an error of the transaction is the chain's
    /// answer, not a failure of the endpoint: it rejects, and the fallback
    /// endpoint is not asked.
    #[tokio::test(start_paused = true)]
    async fn a_refused_transaction_does_not_go_through_the_fallback() {
        let main = ResendRpc::new(vec![(0, None)]);
        *main.send.lock().unwrap() = Some(Err(SendError::Definitive {
            reason: "simulation failed".to_string(),
            err: Some(serde_json::json!({"InstructionError": [2, {"Custom": 100}]})),
        }));
        let spare = ResendRpc::new(vec![(0, None)]);
        let (_, spare, outcome, _) = submit_with_fallback(main, spare, false).await;
        assert!(
            matches!(outcome, SubmitOutcome::Rejected { .. }),
            "{outcome:?}"
        );
        assert!(ms(&spare.resends).is_empty() && spare.reads_ms().is_empty());
    }

    /// A first send with no answer goes again through the fallback endpoint
    /// after `Fallback::after`.
    #[tokio::test(start_paused = true)]
    async fn a_first_send_without_an_answer_goes_through_the_fallback_after_its_wait() {
        let mut main = ResendRpc::new(vec![(0, None), (3_000, status("confirmed"))]);
        main.send_delay = Duration::from_secs(15);
        let spare = ResendRpc::new(vec![(0, None)]);
        let (main, spare, outcome, at) = submit_with_fallback(main, spare, false).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 3_000);
        assert_eq!(main.resend_ms(), [0_u128; 0]);
        assert_eq!(ms(&spare.resends), [2_000]);
    }

    /// A resend that fails at its endpoint is followed by one through the
    /// other.
    #[tokio::test(start_paused = true)]
    async fn a_resend_that_fails_is_followed_by_one_through_the_fallback() {
        for reply in [
            Err(SendError::Transport("connection refused".to_string())),
            Ok("5foreignSignature".to_string()),
        ] {
            let case = format!("{reply:?}");
            let main = ResendRpc::new(vec![(0, None), (5_000, status("confirmed"))]);
            main.resend_replies.lock().unwrap().push_back(reply);
            let spare = ResendRpc::new(vec![(0, None)]);
            let (main, spare, outcome, _) = submit_with_fallback(main, spare, false).await;
            assert!(is_confirmed(&outcome), "{case}: {outcome:?}");
            assert_eq!(main.resend_ms(), [2_000], "{case}");
            assert_eq!(ms(&spare.resends), [4_000], "{case}");
        }
    }

    /// Spec §1.6 Fallback: an endpoint that goes silent after it took the
    /// first send holds back neither the polls nor the resends: the fallback
    /// is polled after `Fallback::after`, every `poll_interval_ms`, and the
    /// resend the silent one does not answer is followed by one through the
    /// fallback.
    #[tokio::test(start_paused = true)]
    async fn an_endpoint_silent_after_the_send_holds_nothing_back() {
        let mut main = ResendRpc::new(vec![(0, None)]);
        main.status_delay = Duration::from_secs(15);
        main.resends_held = true;
        let spare = ResendRpc::new(vec![(0, None), (6_000, status("confirmed"))]);
        let (main, spare, outcome, at) = submit_with_fallback(main, spare, false).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 6_000);
        assert_eq!(main.reads_ms(), [(500, S)]);
        assert_eq!(main.resend_ms(), [2_500]);
        assert_eq!(spare.reads_ms()[..2], [(2_500, S), (3_000, S)]);
        assert_eq!(ms(&spare.resends), [5_000]);
    }

    /// Spec §1.6 Fallback: a main endpoint slower than `Fallback::after` is
    /// heard as soon as it answers, whether the fallback is as slow or
    /// answers and never shows the transaction.
    #[tokio::test(start_paused = true)]
    async fn a_slow_main_endpoint_is_heard_when_it_answers() {
        for spare_delay in [Duration::ZERO, Duration::from_secs(3)] {
            let mut main = ResendRpc::new(vec![(0, status("confirmed"))]);
            main.status_delay = Duration::from_secs(3);
            let mut spare = ResendRpc::new(vec![(0, None)]);
            spare.status_delay = spare_delay;
            let submitted = submit_with_fallback(main, spare, false);
            let (main, spare, outcome, at) =
                tokio::time::timeout(Duration::from_secs(60), submitted)
                    .await
                    .expect("an outcome");
            assert!(is_confirmed(&outcome), "{outcome:?}");
            assert_eq!(at, 3_500);
            assert_eq!(main.reads_ms(), [(500, S), (3_500, T)]);
            assert_eq!(spare.reads_ms()[0], (2_500, S));
        }
    }

    /// Spec §1.6 Fallback: a main endpoint that failed once and answers
    /// again from an old state does not hide the outcome the fallback has.
    #[tokio::test(start_paused = true)]
    async fn a_main_endpoint_that_is_behind_does_not_hide_the_outcome() {
        let mut main = ResendRpc::new(vec![(0, status("confirmed")), (600, None)]);
        main.transaction_failures = 1;
        let spare = ResendRpc::new(vec![(0, None), (5_000, status("confirmed"))]);
        let submitted = submit_with_fallback(main, spare, false);
        let (main, spare, outcome, at) = tokio::time::timeout(Duration::from_secs(60), submitted)
            .await
            .expect("an outcome");
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 5_000);
        assert_eq!(main.reads_ms()[..3], [(500, S), (500, T), (1_000, S)]);
        assert_eq!(spare.reads_ms()[0], (500, S));
    }

    /// A first send through the fallback endpoint that fails there goes
    /// again at once to the send endpoint.
    #[tokio::test(start_paused = true)]
    async fn a_first_send_the_fallback_refuses_goes_at_once_to_the_send_endpoint() {
        let main = ResendRpc::new(vec![(0, None)]);
        let spare = ResendRpc::new(vec![(0, None), (1_000, status("confirmed"))]);
        *spare.send.lock().unwrap() = Some(Err(SendError::Definitive {
            reason: "HTTP 429: slow down".to_string(),
            err: None,
        }));
        let (main, spare, outcome, at) = submit_with_fallback(main, spare, true).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 1_000);
        assert_eq!(ms(&spare.sends), [0]);
        assert_eq!(ms(&main.resends), [0]);
        assert!(ms(&main.sends).is_empty() && ms(&spare.resends).is_empty());
    }

    /// A transaction whose blockhash the fallback endpoint gave is sent
    /// there and polled at both from its first poll, and its resends keep
    /// their interval, whether the main endpoint is silent or answers and
    /// does not see it.
    #[tokio::test(start_paused = true)]
    async fn by_the_fallback_the_sends_are_its_and_both_are_polled() {
        for main_silent in [true, false] {
            let mut main = ResendRpc::new(vec![(0, None)]);
            if main_silent {
                main.status_delay = Duration::from_secs(15);
            }
            let spare = ResendRpc::new(vec![(0, None), (7_000, status("confirmed"))]);
            let (main, spare, outcome, at) = submit_with_fallback(main, spare, true).await;
            assert!(is_confirmed(&outcome), "{outcome:?}");
            assert_eq!(at, 7_000);
            assert_eq!(ms(&spare.sends), [0]);
            assert_eq!(ms(&spare.resends), [2_000, 4_000, 6_000]);
            assert!(ms(&main.sends).is_empty() && ms(&main.resends).is_empty());
            assert_eq!(main.reads_ms()[0], (500, S));
            assert_eq!(spare.reads_ms()[0], (500, S));
        }
    }

    /// `submit_and_confirm` sends nothing through the fallback endpoint,
    /// whatever its own answers.
    #[tokio::test(start_paused = true)]
    async fn an_order_is_never_sent_through_the_fallback() {
        let main = ResendRpc::new(vec![(0, None), (3_000, status("confirmed"))]);
        *main.send.lock().unwrap() = Some(Err(SendError::Transport("HTTP 522".to_string())));
        main.resend_replies
            .lock()
            .unwrap()
            .push_back(Err(SendError::Transport("HTTP 522".to_string())));
        let (main, spare) = (Arc::new(main), Arc::new(ResendRpc::new(vec![(0, None)])));
        let sender = with_fallback(&main, &spare);
        let outcome = sender.submit_and_confirm(&resend_tx(), RESEND_LVBH).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(main.resend_ms(), [2_000]);
        assert!(ms(&spare.sends).is_empty() && ms(&spare.resends).is_empty());
    }

    /// Spec §1.6 Fallback: a notification that comes while an endpoint is
    /// silent, the main one or the fallback, is the outcome at once.
    #[tokio::test(start_paused = true)]
    async fn a_notification_does_not_wait_for_a_silent_endpoint() {
        for (main_silent, at_ms) in [(true, 700), (false, 1_200)] {
            let mut main = ResendRpc::new(vec![(0, status("confirmed"))]);
            let mut spare = ResendRpc::new(vec![(0, None)]);
            if main_silent {
                main.status_delay = Duration::from_secs(15);
            } else {
                // Every poll of it fails; the fallback is polled from 500 ms.
                main.transaction_failures = usize::MAX;
                spare.status_delay = Duration::from_secs(15);
            }
            let (main, spare) = (Arc::new(main), Arc::new(spare));
            let sender = with_fallback(&main, &spare);
            let landed = notification(&["Program log: landed"], None);
            let tx = resend_tx();
            let outcome = tokio::select! {
                outcome = sender.submit_and_confirm(&tx, RESEND_LVBH) => outcome,
                () = async {
                    tokio::time::sleep(Duration::from_millis(at_ms)).await;
                    sender.wakes.wake(&landed);
                    std::future::pending().await
                } => unreachable!("the wake never ends"),
            };
            let of_notification = matches!(outcome, SubmitOutcome::Confirmed { slot: 905, .. });
            assert!(of_notification, "{at_ms}: {outcome:?}");
            assert_eq!(main.at().as_millis(), u128::from(at_ms));
            let asked = spare.reads_ms().len();
            assert_eq!(asked, usize::from(!main_silent), "{at_ms}: no other poll");
        }
    }

    /// Spec §1.6 Fallback: a main endpoint that failed one poll is asked
    /// again at the next, beside a fallback that shows nothing.
    #[tokio::test(start_paused = true)]
    async fn a_main_endpoint_that_failed_a_poll_is_asked_again_at_the_next() {
        let mut main = ResendRpc::new(vec![(0, status("confirmed"))]);
        main.transaction_failures = 1;
        let spare = ResendRpc::new(vec![(0, None)]);
        let (main, spare, outcome, at) = submit_with_fallback(main, spare, false).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 1_000);
        assert_eq!(
            main.reads_ms(),
            [(500, S), (500, T), (1_000, S), (1_000, T)]
        );
        assert_eq!(spare.reads_ms(), [(500, S)]);
    }

    /// Spec §1.6 Fallback: a notification whose lines are cut, that comes
    /// during a poll of a silent main endpoint, does not start the wait for
    /// the fallback again: the outcome is read there when it ends.
    #[tokio::test(start_paused = true)]
    async fn a_cut_notification_does_not_put_off_the_fallback() {
        let mut main = ResendRpc::new(vec![(0, None)]);
        main.status_delay = Duration::from_secs(15);
        main.transaction_delay = Duration::from_secs(15);
        // The notified read of the main endpoint hangs too.
        main.statuses = vec![(0, status("confirmed"))];
        let spare = ResendRpc::new(vec![(0, status("confirmed"))]);
        let (main, spare) = (Arc::new(main), Arc::new(spare));
        let sender = with_fallback(&main, &spare);
        let cut = notification(&["Program log: landed", "Log truncated"], None);
        let tx = resend_tx();
        let outcome = tokio::select! {
            outcome = sender.submit_and_confirm(&tx, RESEND_LVBH) => outcome,
            () = async {
                tokio::time::sleep(Duration::from_millis(1_900)).await;
                sender.wakes.wake(&cut);
                std::future::pending().await
            } => unreachable!("the wake never ends"),
        };
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(main.at().as_millis(), 2_500);
        assert_eq!(main.reads_ms(), [(500, S), (1_900, T)]);
        assert_eq!(spare.reads_ms(), [(2_500, S), (2_500, T)]);
    }

    /// A refusal left to the chain that never lands is `Expired`, by the
    /// proof.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_left_to_the_chain_that_never_lands_expires() {
        let mut rpc = ResendRpc::new(vec![(0, None)]);
        rpc.height_past = Duration::from_secs(3);
        rpc.proof = Duration::from_secs(5);
        let (rpc, outcome, at) = refused_at_preflight(rpc, 175).await;
        assert_eq!((outcome, at), (SubmitOutcome::Expired, 5_000));
        assert_eq!(rpc.resend_ms(), [0, 2_000]);
    }

    /// A refusal the caller does not leave to the chain is `Rejected` at the
    /// send, and nothing is sent again.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_not_left_to_the_chain_is_rejected() {
        let (rpc, outcome, at) = refused_at_preflight(ResendRpc::new(vec![(0, None)]), 132).await;
        let SubmitOutcome::Rejected { reason, err } = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!((reason.as_str(), at), ("simulation failed", 0));
        assert!(err.unwrap().contains("132"));
        assert_eq!(rpc.resend_ms(), Vec::<u128>::new());
    }

    /// A resend's reply enters no outcome. A resend skips preflight, so the
    /// errors it can get are those before it: a gateway's refusal, a node
    /// whose processed bank lacks the lookup table (agave's `-32602 invalid
    /// transaction`), a transport failure. The transaction still confirms.
    #[tokio::test(start_paused = true)]
    async fn a_resend_answered_with_an_error_changes_nothing() {
        let rpc = ResendRpc::new(vec![(0, None), (7_000, status("confirmed"))]);
        rpc.resend_replies.lock().unwrap().extend([
            Err(SendError::Definitive {
                reason: "HTTP 429: rate limit exceeded".to_string(),
                err: None,
            }),
            Err(SendError::Definitive {
                reason: "invalid transaction: Transaction loads an address table account that \
                         doesn't exist"
                    .to_string(),
                err: None,
            }),
            Err(SendError::Transport("connection reset".to_string())),
        ]);
        let (rpc, outcome, at) = submit_polled(rpc).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 7_000);
        assert_eq!(rpc.resend_ms(), [2_000, 4_000, 6_000]);
    }

    /// A send answered with another signature, or lost in transport, may
    /// have been forwarded: its poll holds the bytes and resends from the
    /// send.
    #[tokio::test(start_paused = true)]
    async fn a_send_of_unknown_outcome_is_sent_again_from_its_send() {
        let replies = [
            Ok("5foreignSignature".to_string()),
            Err(SendError::Transport("operation timed out".to_string())),
        ];
        for reply in replies {
            let rpc = ResendRpc::new(vec![(0, None), (3_000, status("confirmed"))]);
            *rpc.send.lock().unwrap() = Some(reply);
            let (rpc, outcome, at) = submit_polled(rpc).await;
            assert!(is_confirmed(&outcome), "{outcome:?}");
            assert_eq!(at, 3_000);
            assert_eq!(rpc.resend_ms(), [2_000]);
        }
    }

    /// A transaction a status read sees before `REBROADCAST_INTERVAL_MS`
    /// has passed since its send is sent once: confirmed at its first read,
    /// or processed from 1.5 s and confirmed at 2.5 s.
    #[tokio::test(start_paused = true)]
    async fn a_transaction_seen_within_the_interval_is_sent_once() {
        let cases = [
            vec![(0, status("confirmed"))],
            vec![
                (0, None),
                (1_500, status("processed")),
                (2_500, status("confirmed")),
            ],
        ];
        for statuses in cases {
            let (rpc, outcome, _) = submit_polled(ResendRpc::new(statuses)).await;
            assert!(is_confirmed(&outcome), "{outcome:?}");
            assert_eq!(rpc.resend_ms(), Vec::<u128>::new());
        }
    }

    /// The poll with no bytes (the re-poll at `connect`) sends nothing.
    #[tokio::test(start_paused = true)]
    async fn a_poll_without_its_bytes_sends_nothing() {
        let rpc = Arc::new(ResendRpc::new(vec![
            (0, None),
            (5_000, status("confirmed")),
        ]));
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let outcome = sender
            .poll_to_outcome(&resend_tx().signature_base58(), RESEND_LVBH)
            .await;
        assert!(matches!(outcome, TxOutcome::Confirmed { slot: 42, .. }));
        assert!(rpc.sends.lock().unwrap().is_empty());
        assert!(rpc.resends.lock().unwrap().is_empty());
    }

    /// Spec §1.6 step 7: the polls of a signature are registered from before
    /// its send, here answered 300 ms after it is sent, to their outcome,
    /// the first poll one pause after the send's reply. A send rejected
    /// leaves no registration.
    #[tokio::test(start_paused = true)]
    async fn a_poll_is_registered_from_before_its_send_to_its_outcome() {
        let mut rpc = ResendRpc::new(vec![(0, None), (1_000, status("confirmed"))]);
        rpc.send_delay = Duration::from_millis(300);
        let rpc = Arc::new(rpc);
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let probe = async {
            tokio::time::sleep_until(rpc.start + Duration::from_millis(100)).await;
            assert_eq!(rpc.sends.lock().unwrap().len(), 1, "sent, not answered");
            sender.wakes.polls()
        };
        let tx = resend_tx();
        let (outcome, during) = tokio::join!(sender.submit_and_confirm(&tx, RESEND_LVBH), probe);
        assert_eq!(during, 1, "registered during the send");
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(rpc.at().as_millis(), 1_300);
        assert_eq!(sender.wakes.polls(), 0, "after the outcome");

        let rpc = ResendRpc::new(vec![(0, None)]);
        *rpc.send.lock().unwrap() = Some(Err(SendError::Definitive {
            reason: "x".to_string(),
            err: None,
        }));
        let rpc = Arc::new(rpc);
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let outcome = sender.submit_and_confirm(&resend_tx(), RESEND_LVBH).await;
        assert_eq!(
            outcome,
            SubmitOutcome::Rejected {
                reason: "x".to_string(),
                err: None
            }
        );
        assert_eq!(sender.wakes.polls(), 0, "after the rejection");
    }

    /// Spec §1.6 step 7, Pace: with no notification, the first poll after a
    /// send follows it by a pause of `poll_interval_ms`.
    #[tokio::test(start_paused = true)]
    async fn after_a_send_the_first_read_comes_one_interval_later() {
        let (rpc, outcome, at) =
            submit_polled(ResendRpc::new(vec![(0, status("confirmed"))])).await;
        assert!(is_confirmed(&outcome), "{outcome:?}");
        assert_eq!(at, 500);
        assert_eq!(rpc.reads_ms(), [(500, S), (500, T)]);
    }

    /// A notification of [`resend_tx`]'s signature at slot 905, with `logs`
    /// and `err`.
    fn notification(logs: &[&str], err: Option<serde_json::Value>) -> LogsNotification {
        LogsNotification {
            slot: Some(905),
            signature: resend_tx().signature_base58(),
            err,
            logs: logs.iter().map(ToString::to_string).collect(),
        }
    }

    /// The lines of a full notification: some, and no cut.
    const FULL: &[&str] = &["Program log: notified"];

    /// `notification`'s outcome, `Confirmed` with its slot, lines and `err`
    /// and no venue instructions.
    fn notified(notification: &LogsNotification) -> TxOutcome {
        TxOutcome::Confirmed {
            slot: 905,
            logs: notification.logs.clone(),
            err: notification.err.as_ref().map(ToString::to_string),
            venue_instructions: None,
        }
    }

    /// Two registrations of one signature in one registry: the first one's
    /// drop leaves the second registered, its pause ended by a notification
    /// of that signature, which it then takes; the second one's drop leaves
    /// none.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_registration_leaves_a_later_one_of_its_signature() {
        let wakes = Wakes::default();
        let first = wakes.register("sig111");
        let second = wakes.register("sig111");
        drop(first);
        assert_eq!(wakes.polls(), 1);
        let mut seven = notification(&[], None);
        (seven.signature, seven.slot) = ("sig111".to_string(), Some(7));
        wakes.wake(&seven);
        let start = tokio::time::Instant::now();
        second.pause(Duration::from_secs(60)).await;
        assert_eq!(start.elapsed(), Duration::ZERO, "the pause ended at once");
        assert_eq!(second.take().and_then(|n| n.slot), Some(7));
        drop(second);
        assert_eq!(wakes.polls(), 0);
    }

    /// Spec §1.6 step 7: a registration holds the latest notification of its
    /// signature until a poll takes it, and two notifications before a pause
    /// end it as one; taken, nothing is left.
    #[tokio::test(start_paused = true)]
    async fn a_registration_keeps_the_latest_notification_until_taken() {
        let wakes = Wakes::default();
        let registration = wakes.register("sig111");
        for slot in [7, 8] {
            let mut n = notification(FULL, None);
            (n.signature, n.slot) = ("sig111".to_string(), Some(slot));
            wakes.wake(&n);
        }
        let start = tokio::time::Instant::now();
        registration.pause(Duration::from_secs(60)).await;
        assert_eq!(start.elapsed(), Duration::ZERO, "the pause ended at once");
        assert_eq!(registration.take().and_then(|n| n.slot), Some(8));
        assert!(registration.take().is_none(), "taken once");
        registration.pause(Duration::from_secs(60)).await;
        assert_eq!(start.elapsed(), Duration::from_secs(60), "a whole pause");
    }

    /// A poll of [`resend_tx`] over `rpc` whose pause is 500 ms, handed each
    /// of `wakes` at its time (ms, in order), up to 1 450 ms: its outcome and
    /// when it came (ms), when it came by then, and every read `rpc`
    /// answered.
    async fn woken_poll(
        rpc: ResendRpc,
        wakes: &[(u64, LogsNotification)],
    ) -> (Option<(TxOutcome, u128)>, Vec<(u128, Read)>) {
        let rpc = Arc::new(rpc);
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let signature = resend_tx().signature_base58();
        let outcome = tokio::select! {
            outcome = sender.poll_to_outcome(&signature, RESEND_LVBH) => {
                Some((outcome, rpc.at().as_millis()))
            }
            () = notify(&rpc, &sender.wakes, wakes) => None,
        };
        (outcome, rpc.reads_ms())
    }

    /// Hands `wakes` each of `notifications` at its time (ms from `rpc`'s
    /// start, in order), then waits up to 1 450 ms.
    async fn notify(rpc: &ResendRpc, wakes: &Wakes, notifications: &[(u64, LogsNotification)]) {
        for (at, notification) in notifications {
            // Notifications at one time come back to back, with no await
            // between.
            let due = rpc.start + Duration::from_millis(*at);
            if tokio::time::Instant::now() < due {
                tokio::time::sleep_until(due).await;
            }
            wakes.wake(notification);
        }
        tokio::time::sleep_until(rpc.start + Duration::from_millis(1_450)).await;
    }

    /// [`woken_poll`] of a transaction never seen, whose status reads take
    /// 100 ms each, handed an empty notification at each of `wakes_at`: its
    /// reads.
    async fn woken_reads(wakes_at: &[u64]) -> Vec<(u128, Read)> {
        let mut rpc = ResendRpc::new(vec![(0, None)]);
        rpc.status_delay = Duration::from_millis(100);
        let wakes: Vec<_> = wakes_at
            .iter()
            .map(|at| (*at, notification(&[], None)))
            .collect();
        let (outcome, reads) = woken_poll(rpc, &wakes).await;
        assert_eq!(outcome, None, "an outcome of a transaction never seen");
        reads
    }

    /// `submit_and_confirm` of [`resend_tx`] over `rpc`, polled every
    /// 500 ms, handed each of `wakes` at its time (ms), up to 1 450 ms: its
    /// outcome and when it came (ms), when it came by then, and every read
    /// `rpc` answered.
    async fn notified_submit(
        rpc: ResendRpc,
        wakes: &[(u64, LogsNotification)],
    ) -> (
        Arc<ResendRpc>,
        Option<(SubmitOutcome, u128)>,
        Vec<(u128, Read)>,
    ) {
        let rpc = Arc::new(rpc);
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 500,
            wakes: Wakes::default(),
        };
        let tx = resend_tx();
        let outcome = tokio::select! {
            outcome = sender.submit_and_confirm(&tx, RESEND_LVBH) => {
                Some((outcome, rpc.at().as_millis()))
            }
            () = notify(&rpc, &sender.wakes, wakes) => None,
        };
        let reads = rpc.reads_ms();
        (rpc, outcome, reads)
    }

    /// The outcome of [`ResendRpc`]'s transaction, landed with `err`.
    fn landed(err: Option<String>) -> TxOutcome {
        TxOutcome::Confirmed {
            slot: 42,
            logs: vec!["Program log: landed".to_string()],
            err,
            venue_instructions: Some(0),
        }
    }

    /// Spec §1.6 step 7, Pace: an empty notification during a pause ends it
    /// at once, and the poll after it takes it and begins with a notified
    /// read, here empty: four `getTransaction` reads 20 ms apart, then the
    /// status read. One that comes during a poll (during its 100 ms status
    /// read, or during its notified read) ends the pause after that poll at
    /// once; the notifications no poll took yet are one, the latest: two at
    /// once in a pause, two or three during one read. With none, the polls
    /// are a status read and a pause apart, and read no transaction.
    #[tokio::test(start_paused = true)]
    async fn a_wake_ends_a_pause_at_once_and_wakes_during_one_poll_are_one() {
        assert_eq!((WAKE_REREAD_MS, WAKE_REREADS), (20, 3));
        let after_300: &[(u128, Read)] = &[
            (0, S),
            (300, T),
            (320, T),
            (340, T),
            (360, T),
            (360, S),
            (960, S),
        ];
        let during_the_first: &[(u128, Read)] = &[
            (0, S),
            (100, T),
            (120, T),
            (140, T),
            (160, T),
            (160, S),
            (760, S),
            (1_360, S),
        ];
        assert_eq!(woken_reads(&[]).await, [(0, S), (600, S), (1_200, S)]);
        for wakes_at in [&[300][..], &[300, 300]] {
            assert_eq!(
                woken_reads(wakes_at).await,
                after_300,
                "woken at {wakes_at:?}"
            );
        }
        // The second wake comes during the notified read.
        assert_eq!(
            woken_reads(&[300, 330]).await,
            [
                (0, S),
                (300, T),
                (320, T),
                (340, T),
                (360, T),
                (360, S),
                (460, T),
                (480, T),
                (500, T),
                (520, T),
                (520, S),
                (1_120, S),
            ]
        );
        for wakes_at in [&[50][..], &[30, 60], &[20, 40, 60]] {
            assert_eq!(
                woken_reads(wakes_at).await,
                during_the_first,
                "woken at {wakes_at:?}"
            );
        }
    }

    /// Spec §1.6 step 7, §1.9 Hint: a poll that an empty notification starts
    /// begins with a notified read. Its first `getTransaction` returns the
    /// transaction: that is the outcome, at once, and the poll makes no
    /// status read.
    #[tokio::test(start_paused = true)]
    async fn a_poll_an_empty_notification_starts_reads_the_transaction_first() {
        let rpc = ResendRpc::new(vec![(0, None), (100, status("confirmed"))]);
        let (outcome, reads) = woken_poll(rpc, &[(100, notification(&[], None))]).await;
        assert_eq!(outcome, Some((landed(None), 100)));
        assert_eq!(reads, [(0, S), (100, T)]);
    }

    /// Spec §1.6 step 7, §1.9 Hint: a notification whose lines hold the cut
    /// is not full; the poll it starts reads the transaction as after an
    /// empty one, and the reply is the outcome.
    #[tokio::test(start_paused = true)]
    async fn a_poll_a_cut_notification_starts_reads_the_transaction_first() {
        let rpc = ResendRpc::new(vec![(0, None), (100, status("confirmed"))]);
        let cut = notification(&["Program log: notified", "Log truncated"], None);
        let (outcome, reads) = woken_poll(rpc, &[(100, cut)]).await;
        assert_eq!(outcome, Some((landed(None), 100)));
        assert_eq!(reads, [(0, S), (100, T)]);
    }

    /// Spec §1.6 step 7, §1.9 Apply: a full notification that starts a poll
    /// is its outcome, `Confirmed` with the notification's slot, lines and
    /// `err` and no venue instructions, with no read.
    #[tokio::test(start_paused = true)]
    async fn a_poll_a_full_notification_starts_takes_it_as_the_outcome() {
        let full = notification(FULL, None);
        let (outcome, reads) = woken_poll(ResendRpc::new(vec![(0, None)]), &[(100, full)]).await;
        assert_eq!(
            outcome,
            Some((
                TxOutcome::Confirmed {
                    slot: 905,
                    logs: vec!["Program log: notified".to_string()],
                    err: None,
                    venue_instructions: None,
                },
                100
            ))
        );
        assert_eq!(reads, [(0, S)]);
    }

    /// Spec §1.6 step 7, §1.9 Apply: a notification with an `err` that is
    /// not null is the outcome of the poll it starts, whatever its lines (none,
    /// full, cut): `Confirmed` with its slot, its lines and its `err`,
    /// verbatim compact JSON, with no read.
    #[tokio::test(start_paused = true)]
    async fn a_notification_with_an_error_is_the_outcome_whatever_its_lines() {
        let on_chain_err = serde_json::json!({"InstructionError": [2, {"Custom": 133}]});
        let cut = &["Program log: notified", "Log truncated"][..];
        for lines in [&[][..], FULL, cut] {
            let failed = notification(lines, Some(on_chain_err.clone()));
            let (outcome, reads) =
                woken_poll(ResendRpc::new(vec![(0, None)]), &[(100, failed)]).await;
            let want = TxOutcome::Confirmed {
                slot: 905,
                logs: lines.iter().map(ToString::to_string).collect(),
                err: Some(r#"{"InstructionError":[2,{"Custom":133}]}"#.to_string()),
                venue_instructions: None,
            };
            assert_eq!(outcome, Some((want, 100)), "{lines:?}");
            assert_eq!(reads, [(0, S)], "{lines:?}");
        }
    }

    /// Spec §1.6 step 7, §1.9 Hint, §2.1: a notification with no slot is not
    /// full and never an outcome, whatever its `err`: full or failed, the
    /// poll it starts reads the transaction (one `getTransaction`), and the
    /// outcome is the reply's, at the reply's slot.
    #[tokio::test(start_paused = true)]
    async fn a_notification_without_a_slot_is_read_and_the_outcome_takes_the_reply_s_slot() {
        let on_chain_err = serde_json::json!({"InstructionError": [2, {"Custom": 133}]});
        for err in [None, Some(on_chain_err)] {
            let landed_status = SignatureStatus {
                slot: 42,
                confirmation_status: "confirmed".to_string(),
                err: err.clone(),
            };
            let rpc = ResendRpc::new(vec![(0, None), (100, Some(landed_status))]);
            let mut slotless = notification(FULL, err.clone());
            slotless.slot = None;
            let (outcome, reads) = woken_poll(rpc, &[(100, slotless)]).await;
            let want = landed(err.as_ref().map(ToString::to_string));
            assert_eq!(outcome, Some((want, 100)), "{err:?}");
            assert_eq!(reads, [(0, S), (100, T)], "{err:?}");
        }
    }

    /// Spec §1.6 step 7, Pace: a full notification in the first pause after
    /// a send ends it at once and is the outcome, with no read and no
    /// resend.
    #[tokio::test(start_paused = true)]
    async fn a_notification_in_the_first_pause_after_a_send_is_the_outcome_with_no_read() {
        let full = notification(FULL, None);
        let (rpc, outcome, reads) =
            notified_submit(ResendRpc::new(vec![(0, None)]), &[(200, full.clone())]).await;
        assert_eq!(outcome, Some((notified(&full).into(), 200)));
        assert_eq!(reads, []);
        assert_eq!(rpc.resend_ms(), Vec::<u128>::new());
    }

    /// Spec §1.6 step 7: a full notification that comes during the send,
    /// before its reply, is the first poll's: the pause after the reply ends
    /// at its start, and the notification is the outcome, with no read.
    #[tokio::test(start_paused = true)]
    async fn a_notification_before_the_send_s_reply_is_the_outcome() {
        let full = notification(FULL, None);
        let mut rpc = ResendRpc::new(vec![(0, None)]);
        rpc.send_delay = Duration::from_millis(300);
        let (_rpc, outcome, reads) = notified_submit(rpc, &[(100, full.clone())]).await;
        assert_eq!(outcome, Some((notified(&full).into(), 300)));
        assert_eq!(reads, []);
    }

    /// Spec §1.9 Hint: an empty reply of a notified read is read again
    /// `WAKE_REREAD_MS` later. The second reply holds the transaction: the
    /// outcome comes then, after no pause of the poll interval and with no
    /// status read.
    #[tokio::test(start_paused = true)]
    async fn a_woken_poll_reads_again_after_an_empty_reply_and_confirms_with_no_interval_pause() {
        assert_eq!(WAKE_REREAD_MS, 20);
        let rpc = ResendRpc::new(vec![(0, None), (110, status("confirmed"))]);
        let (outcome, reads) = woken_poll(rpc, &[(100, notification(&[], None))]).await;
        assert_eq!(outcome, Some((landed(None), 120)));
        assert_eq!(reads, [(0, S), (100, T), (120, T)]);
    }

    /// Spec §1.6 step 7, §1.9 Hint: a notified read that stays empty is
    /// `1 + WAKE_REREADS` `getTransaction` reads, `WAKE_REREAD_MS` apart;
    /// the poll then reads the status, and the next poll follows a whole
    /// pause.
    #[tokio::test(start_paused = true)]
    async fn a_woken_poll_whose_notified_read_stays_empty_reads_the_status_then_pauses() {
        assert_eq!((WAKE_REREAD_MS, WAKE_REREADS), (20, 3));
        let empty = [(100, notification(&[], None))];
        let (outcome, reads) = woken_poll(ResendRpc::new(vec![(0, None)]), &empty).await;
        assert_eq!(outcome, None);
        let transaction_reads = reads.iter().filter(|(_, read)| *read == T).count();
        assert_eq!(transaction_reads, 1 + WAKE_REREADS as usize);
        assert_eq!(
            reads,
            [
                (0, S),
                (100, T),
                (120, T),
                (140, T),
                (160, T),
                (160, S),
                (660, S),
                (1_160, S)
            ]
        );
    }

    /// Spec §1.6 step 7: a poll no notification started reads the status
    /// first, and `getTransaction` only after a `confirmed` status.
    #[tokio::test(start_paused = true)]
    async fn a_poll_no_wake_started_reads_the_status_before_the_transaction() {
        let rpc = ResendRpc::new(vec![(0, None), (1_000, status("confirmed"))]);
        let (outcome, reads) = woken_poll(rpc, &[]).await;
        assert_eq!(outcome, Some((landed(None), 1_000)));
        assert_eq!(reads, [(0, S), (500, S), (1_000, S), (1_000, T)]);
    }

    /// Spec §1.6 step 7: a full notification that comes while a poll's
    /// status path is in flight (its status read said `confirmed`, its
    /// `getTransaction`, 100 ms long, not answered) is no outcome of that
    /// poll: the reply is the one outcome, and the notification goes with
    /// the registration.
    #[tokio::test(start_paused = true)]
    async fn a_notification_during_the_status_path_leaves_the_reply_the_one_outcome() {
        let mut rpc = ResendRpc::new(vec![(0, status("confirmed"))]);
        rpc.transaction_delay = Duration::from_millis(100);
        let (outcome, reads) = woken_poll(rpc, &[(50, notification(FULL, None))]).await;
        assert_eq!(outcome, Some((landed(None), 100)));
        assert_eq!(reads, [(0, S), (0, T)]);
    }

    /// Spec §1.6 step 7, §2.5: `poll_interval_ms = 0` is read as 1. After a
    /// send the first status read comes 1 ms later, not at once, and the
    /// next ones 1 ms apart, never two in one millisecond; a notification
    /// ends the pause it comes in, and the poll after it takes it as its
    /// outcome.
    #[tokio::test(start_paused = true)]
    async fn a_poll_interval_of_zero_after_a_send_is_one_ms_and_a_notification_ends_it() {
        let rpc = Arc::new(ResendRpc::new(vec![(0, None)]));
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 0,
            wakes: Wakes::default(),
        };
        let full = notification(FULL, None);
        let wakes = [(10, full.clone())];
        let tx = resend_tx();
        let outcome = tokio::select! {
            outcome = sender.submit_and_confirm(&tx, RESEND_LVBH) => {
                Some((outcome, rpc.at().as_millis()))
            }
            () = notify(&rpc, &sender.wakes, &wakes) => None,
        };
        assert_eq!(outcome, Some((notified(&full).into(), 10)));
        assert_eq!(sender.wakes.polls(), 0);
        let reads = rpc.reads_ms();
        assert!(reads.iter().all(|(_, read)| *read == S), "{reads:?}");
        let at: Vec<u128> = reads.iter().map(|(at, _)| *at).collect();
        // The poll at 10 ms reads the status or takes the notification,
        // whichever of the two comes first there.
        assert!((9..=10).contains(&at.len()), "{at:?}");
        let every_ms: Vec<u128> = (1..=9).collect();
        assert_eq!(at[..9], every_ms, "{at:?}");
    }

    /// Spec §1.6 step 7, §1.9 Apply: a transaction that landed with an
    /// error, read by the notified read an empty notification starts, is
    /// `Confirmed` with the reply's `err`, verbatim compact JSON, and no
    /// status read.
    #[tokio::test(start_paused = true)]
    async fn a_notified_read_of_a_failed_transaction_confirms_with_the_reply_s_error() {
        let on_chain_err = serde_json::json!({"InstructionError": [2, {"Custom": 133}]});
        let failed = SignatureStatus {
            slot: 42,
            confirmation_status: "confirmed".to_string(),
            err: Some(on_chain_err.clone()),
        };
        let rpc = ResendRpc::new(vec![(0, None), (100, Some(failed))]);
        let (outcome, reads) = woken_poll(rpc, &[(100, notification(&[], None))]).await;
        assert_eq!(outcome, Some((landed(Some(on_chain_err.to_string())), 100)));
        assert_eq!(reads, [(0, S), (100, T)]);
    }

    /// Spec §1.9 Hint: a `getTransaction` of a notified read that fails
    /// counts as an empty reply: it is read again `WAKE_REREAD_MS` later,
    /// and after the last such read the poll goes on to its status read.
    /// Here every read of the notified read fails; the status read finds the
    /// transaction `confirmed`, and its `getTransaction` returns it.
    #[tokio::test(start_paused = true)]
    async fn a_failing_read_of_a_notified_read_counts_as_empty_and_the_status_read_follows() {
        assert_eq!((WAKE_REREAD_MS, WAKE_REREADS), (20, 3));
        let mut rpc = ResendRpc::new(vec![(0, None), (100, status("confirmed"))]);
        rpc.transaction_failures = 1 + WAKE_REREADS as usize;
        let (outcome, reads) = woken_poll(rpc, &[(100, notification(&[], None))]).await;
        assert_eq!(outcome, Some((landed(None), 160)));
        assert_eq!(
            reads,
            [
                (0, S),
                (100, T),
                (120, T),
                (140, T),
                (160, T),
                (160, S),
                (160, T)
            ]
        );
    }

    /// Mock RPC for the lifecycle edges: the first
    /// `status_errors` status reads fail at transport level, then confirmed;
    /// the first `tx_lags` getTransaction reads return None, then serve.
    struct FlakyRpc {
        status_errors: u64,
        tx_lags: u64,
        status_calls: AtomicU64,
        tx_calls: AtomicU64,
    }

    #[async_trait::async_trait]
    impl SolanaRpc for FlakyRpc {
        async fn get_account_info(
            &self,
            _p: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_program_accounts(
            &self,
            _m: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
            unimplemented!("not used")
        }
        async fn get_block_height(&self) -> anyhow::Result<u64> {
            unimplemented!("not used: status never returns None here")
        }
        async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
            unimplemented!("not used: status never returns None here")
        }
        async fn get_slot(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_balance(&self, _p: &str) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_signature_status(&self, _s: &str) -> anyhow::Result<Option<SignatureStatus>> {
            if self.status_calls.fetch_add(1, Ordering::SeqCst) < self.status_errors {
                anyhow::bail!("transient: connection reset by peer")
            }
            Ok(Some(SignatureStatus {
                slot: 55,
                confirmation_status: "confirmed".to_string(),
                err: None,
            }))
        }
        async fn get_signature_status_searched(
            &self,
            _s: &str,
        ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
            unimplemented!("not used: cheap read never returns None here")
        }
        async fn send_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn resend_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn get_transaction(&self, _s: &str) -> anyhow::Result<Option<TransactionRead>> {
            if self.tx_calls.fetch_add(1, Ordering::SeqCst) < self.tx_lags {
                Ok(None)
            } else {
                Ok(Some((
                    55,
                    None,
                    vec!["Program log: late".to_string()],
                    Some(0),
                )))
            }
        }
        async fn get_multiple_accounts(
            &self,
            _p: &[String],
        ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
            unimplemented!("not used")
        }
        async fn get_signatures_for_address(
            &self,
            _a: &str,
            _l: usize,
        ) -> anyhow::Result<Vec<SignatureEntry>> {
            unimplemented!("not used")
        }
    }

    /// A transient RPC failure mid-poll must not
    /// abandon an in-flight transaction — the loop rides through to proof.
    #[tokio::test]
    async fn transient_rpc_failure_rides_through_to_confirmed() {
        let rpc = Arc::new(FlakyRpc {
            status_errors: 3,
            tx_lags: 0,
            status_calls: AtomicU64::new(0),
            tx_calls: AtomicU64::new(0),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: rpc,
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert!(
            matches!(outcome, TxOutcome::Confirmed { slot: 55, .. }),
            "transient RPC errors must never abandon the in-flight tx: {outcome:?}"
        );
    }

    /// A PROVEN-landed transaction whose
    /// getTransaction lags must resolve Confirmed, never a fabricated error
    /// (the old code bailed after 10 fetch attempts).
    #[tokio::test]
    async fn confirmed_with_lagging_get_transaction_still_confirms() {
        let rpc = Arc::new(FlakyRpc {
            status_errors: 0,
            tx_lags: 15, // outlives the old 10-fetch bound
            status_calls: AtomicU64::new(0),
            tx_calls: AtomicU64::new(0),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: Arc::clone(&rpc),
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert!(matches!(outcome, TxOutcome::Confirmed { slot: 55, .. }));
        assert!(
            rpc.tx_calls.load(Ordering::SeqCst) > 10,
            "must outlive the old 10-fetch bail bound"
        );
    }

    /// Mock RPC: transaction lands (confirmed) with a configurable on-chain
    /// error; `get_transaction` serves logs immediately.
    struct LandsRpc {
        err: Option<serde_json::Value>,
    }

    #[async_trait::async_trait]
    impl SolanaRpc for LandsRpc {
        async fn get_account_info(
            &self,
            _p: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_program_accounts(
            &self,
            _m: &str,
            _d: Option<(u64, u64)>,
        ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
            unimplemented!("not used")
        }
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
            unimplemented!("not used")
        }
        async fn get_block_height(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
            unimplemented!("not used: status never returns None here")
        }
        async fn get_slot(&self) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_balance(&self, _p: &str) -> anyhow::Result<u64> {
            unimplemented!("not used")
        }
        async fn get_signature_status(&self, _s: &str) -> anyhow::Result<Option<SignatureStatus>> {
            Ok(Some(SignatureStatus {
                slot: 42,
                confirmation_status: "confirmed".to_string(),
                err: self.err.clone(),
            }))
        }
        async fn get_signature_status_searched(
            &self,
            _s: &str,
        ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
            unimplemented!("not used: cheap read never returns None here")
        }
        async fn send_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn resend_transaction(&self, _t: &str) -> Result<String, SendError> {
            unimplemented!("not used")
        }
        async fn get_transaction(&self, _s: &str) -> anyhow::Result<Option<TransactionRead>> {
            Ok(Some((
                42,
                self.err.clone(),
                vec!["Program log: x".to_string()],
                Some(0),
            )))
        }
        async fn get_multiple_accounts(
            &self,
            _p: &[String],
        ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
            unimplemented!("not used")
        }
        async fn get_signatures_for_address(
            &self,
            _a: &str,
            _l: usize,
        ) -> anyhow::Result<Vec<SignatureEntry>> {
            unimplemented!("not used")
        }
    }

    /// A transaction that LANDS but whose program errors must
    /// surface the on-chain error on Confirmed — never read as success.
    #[tokio::test]
    async fn confirmed_with_program_error_carries_err_verbatim() {
        let on_chain_err = serde_json::json!({"InstructionError": [1, {"Custom": 132}]});
        let rpc = Arc::new(LandsRpc {
            err: Some(on_chain_err.clone()),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: rpc,
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        match outcome {
            TxOutcome::Confirmed {
                slot, logs, err, ..
            } => {
                assert_eq!(slot, 42);
                assert!(!logs.is_empty());
                // Verbatim compact JSON of the status `err` member.
                assert_eq!(err.as_deref(), Some(on_chain_err.to_string().as_str()));
            }
            other => panic!("expected Confirmed, got {other:?}"),
        }
    }

    /// Spec §2.1: a character of the error that moves or splits a line is
    /// carried as its escape. JSON escapes the C0 range itself.
    #[tokio::test]
    async fn an_error_is_carried_as_endpoint_text() {
        let on_chain_err = serde_json::json!({"Other": "a\u{7f}b\u{85}c\u{2028}d\u{202e}e"});
        let rpc = Arc::new(LandsRpc {
            err: Some(on_chain_err),
        });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: rpc,
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let TxOutcome::Confirmed { err: Some(err), .. } =
            sender.poll_to_outcome("sig111", 105).await
        else {
            panic!("a landed transaction with an error");
        };
        assert_eq!(err, r#"{"Other":"a\u{7f}b\u{85}c\u{2028}d\u{202e}e"}"#);
    }

    #[tokio::test]
    async fn confirmed_without_error_has_err_none() {
        let rpc = Arc::new(LandsRpc { err: None });
        let sender = TxSender {
            rpc: Arc::clone(&rpc),
            send_rpc: rpc,
            fallback: None,
            poll_interval_ms: 1,
            wakes: Wakes::default(),
        };
        let outcome = sender.poll_to_outcome("sig111", 105).await;
        assert!(matches!(outcome, TxOutcome::Confirmed { err: None, .. }));
    }

    #[test]
    fn ledger_prunes_only_terminal() {
        let ledger: TxLedger<String> = TxLedger::new();
        ledger
            .insert_before_send(
                "local-1".to_string(),
                TxRecord {
                    signature: "s".into(),
                    venue_order_id: None,
                    last_valid_block_height: 9,
                },
            )
            .expect("no identical in-flight transaction");
        assert_eq!(ledger.len(), 1);
        ledger.bind_order_id(&"local-1".to_string(), 424_242);
        assert_eq!(
            ledger.get(&"local-1".to_string()).unwrap().venue_order_id,
            Some(424_242)
        );
        // Intermediate statuses never remove; only an explicit terminal prune.
        let pruned = ledger.prune_terminal(&"local-1".to_string()).unwrap();
        assert_eq!(pruned.venue_order_id, Some(424_242));
        assert!(ledger.is_empty());
    }

    /// A `getLatestBlockhash` reply is a blockhash read up to `context.slot`
    /// + MAX_PROCESSING_AGE, and not one above.
    #[test]
    fn a_blockhash_read_s_lvbh_is_at_most_its_slot_plus_the_processing_age() {
        let slot = 360_000_000;
        check_blockhash_read(slot + MAX_PROCESSING_AGE, slot).expect("at the limit");
        check_blockhash_read(340_000_150, slot).expect("a mainnet-shaped read");
        let err = check_blockhash_read(slot + MAX_PROCESSING_AGE + 1, slot).unwrap_err();
        assert_eq!(
            err.to_string(),
            "getLatestBlockhash: last valid block height 360000151 is above context slot \
             360000000 + 150"
        );
        check_blockhash_read(u64::MAX, u64::MAX).expect("no overflow");
    }

    fn record(signature: &str, lvbh: u64) -> TxRecord {
        TxRecord {
            signature: signature.to_string(),
            venue_order_id: None,
            last_valid_block_height: lvbh,
        }
    }

    /// The ledger refuses a record whose lvbh is below the highest block
    /// height it was shown (`prune_passed`, or an insert's blockhash at its
    /// lvbh − MAX_PROCESSING_AGE), and admits one at or above it; a lower
    /// height shown later lowers nothing.
    #[test]
    fn a_record_below_a_height_shown_is_refused_and_the_height_only_grows() {
        let ledger: TxLedger<&str> = TxLedger::new();
        ledger.prune_passed(200);
        ledger.prune_passed(150);
        assert_eq!(
            ledger.insert_before_send("below", record("x", 199)),
            Err(Refusal::Expired {
                last_valid_block_height: 199,
                block_height: 200
            })
        );
        assert!(ledger.is_empty(), "nothing inserted");
        ledger.insert_before_send("at", record("y", 200)).unwrap();

        // A blockhash read at height 250, then one from a node behind it.
        ledger
            .insert_before_send("fresh", record("z", 400))
            .unwrap();
        ledger
            .insert_before_send("behind", record("v", 300))
            .unwrap();
        assert_eq!(
            ledger.insert_before_send("stale", record("w", 249)),
            Err(Refusal::Expired {
                last_valid_block_height: 249,
                block_height: 250
            })
        );
        ledger
            .insert_before_send("valid", record("u", 250))
            .unwrap();
        assert_eq!(ledger.len(), 4);
    }

    /// A terminal record refuses its signature until a block-height read
    /// passes its lvbh: a later insert's blockhash (height = its lvbh −
    /// MAX_PROCESSING_AGE) or `prune_passed`; that height then refuses the
    /// same bytes as expired. A record not marked terminal is never pruned
    /// by height.
    #[test]
    fn a_signature_is_refused_by_its_record_then_by_the_height_that_passed_it() {
        let ledger: TxLedger<&str> = TxLedger::new();
        ledger.insert_before_send("done", record("s", 100)).unwrap();
        ledger
            .insert_before_send("pending", record("p", 100))
            .unwrap();
        ledger.mark_terminal(&"done");
        assert_eq!(
            ledger.entries().iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            ["pending"]
        );
        assert_eq!(
            ledger.insert_before_send("again", record("s", 100)),
            Err(Refusal::Identical("done"))
        );

        // Blockhash at height 100 = lvbh: not passed.
        ledger
            .insert_before_send("a", record("a", 100 + MAX_PROCESSING_AGE))
            .unwrap();
        assert_eq!(
            ledger.insert_before_send("again", record("s", 100)),
            Err(Refusal::Identical("done"))
        );
        // Blockhash at height 101: passed.
        ledger
            .insert_before_send("b", record("b", 101 + MAX_PROCESSING_AGE))
            .unwrap();
        assert!(ledger.get(&"done").is_none());
        assert!(ledger.get(&"pending").is_some());
        assert_eq!(
            ledger.insert_before_send("again", record("s", 100)),
            Err(Refusal::Expired {
                last_valid_block_height: 100,
                block_height: 101
            })
        );

        ledger.insert_before_send("late", record("l", 300)).unwrap();
        ledger.mark_terminal(&"late");
        ledger.prune_passed(300);
        assert!(ledger.get(&"late").is_some(), "height 300 = lvbh");
        ledger.prune_passed(301);
        assert!(ledger.get(&"late").is_none());
        assert!(ledger.get(&"pending").is_some());
    }

    /// `refusal` answers what `insert_before_send` of the record under the
    /// key would: `Identical` for a signature another key's record holds, in
    /// flight or terminal; nothing under that record's own key, once the
    /// record is pruned by key, or for a signature no record holds;
    /// `Expired` below a height shown, a pruned-by-height record's signature
    /// included. It shows the ledger no height.
    #[test]
    fn the_refusal_query_answers_as_the_insert_and_changes_nothing() {
        let ledger: TxLedger<&str> = TxLedger::new();
        ledger
            .insert_before_send("flying", record("f", 100))
            .unwrap();
        ledger.insert_before_send("done", record("d", 100)).unwrap();
        ledger.mark_terminal(&"done");
        ledger.insert_before_send("gone", record("g", 100)).unwrap();
        ledger.prune_terminal(&"gone");
        let identical = |holder| Some(Refusal::Identical(holder));
        assert_eq!(
            ledger.refusal(&"new", &record("f", 100)),
            identical("flying"),
            "in flight"
        );
        assert_eq!(
            ledger.refusal(&"new", &record("d", 100)),
            identical("done"),
            "terminal"
        );
        assert_eq!(
            ledger.refusal(&"flying", &record("f", 100)),
            None,
            "same key"
        );
        assert_eq!(
            ledger.refusal(&"new", &record("g", 100)),
            None,
            "pruned by key"
        );
        assert_eq!(ledger.refusal(&"new", &record("x", 100)), None, "absent");

        // A query shows no height: a record at lvbh 400 leaves the height at
        // 0, and one at lvbh 100 is still taken after it.
        assert_eq!(ledger.refusal(&"high", &record("h", 400)), None);
        assert_eq!(ledger.refusal(&"low", &record("l", 100)), None);

        ledger.prune_passed(101);
        assert!(ledger.get(&"done").is_none());
        let expired = Some(Refusal::Expired {
            last_valid_block_height: 100,
            block_height: 101,
        });
        assert_eq!(
            ledger.refusal(&"new", &record("d", 100)),
            expired,
            "pruned by height"
        );
        assert_eq!(
            ledger.refusal(&"new", &record("x", 100)),
            expired,
            "expired by height"
        );
        for (key, signature, lvbh) in [("new", "f", 100), ("new", "x", 101)] {
            assert_eq!(
                ledger.refusal(&key, &record(signature, lvbh)),
                ledger
                    .insert_before_send(key, record(signature, lvbh))
                    .err(),
                "the insert answers as the query: {signature} at {lvbh}"
            );
        }

        // A terminal holder of the signature whose lvbh is below the
        // record's blockhash height (lvbh − 150) and not below the ledger's:
        // the insert's own height drops it, so neither the query nor the
        // insert refuses.
        ledger.insert_before_send("old", record("o", 200)).unwrap();
        ledger.mark_terminal(&"old");
        assert_eq!(ledger.refusal(&"again", &record("o", 400)), None);
        ledger
            .insert_before_send("again", record("o", 400))
            .unwrap();
        assert!(ledger.get(&"old").is_none());
    }

    /// An insert refused as `Expired` shows the ledger no height: a terminal
    /// record below the height stays, and the height does not move.
    #[test]
    fn an_insert_refused_as_expired_shows_no_height() {
        let ledger: TxLedger<&str> = TxLedger::new();
        ledger.insert_before_send("P", record("p", 100)).unwrap();
        ledger.insert_before_send("H", record("h", 400)).unwrap();
        ledger.mark_terminal(&"P");
        assert_eq!(
            ledger.insert_before_send("late", record("l", 249)),
            Err(Refusal::Expired {
                last_valid_block_height: 249,
                block_height: 250
            })
        );
        assert!(ledger.get(&"P").is_some(), "not pruned");
        ledger
            .insert_before_send("at", record("a", 250))
            .expect("the height is still 250");
    }

    /// An insert refused as `Identical` still shows the ledger its record's
    /// blockhash height: a terminal record below it is pruned, and a later
    /// record below it is refused as expired.
    #[test]
    fn an_insert_refused_as_identical_shows_its_height() {
        let ledger: TxLedger<&str> = TxLedger::new();
        ledger.insert_before_send("P", record("p", 100)).unwrap();
        ledger.insert_before_send("H", record("s", 400)).unwrap();
        ledger.mark_terminal(&"P");
        assert_eq!(
            ledger.insert_before_send("X", record("s", 400)),
            Err(Refusal::Identical("H"))
        );
        assert!(ledger.get(&"P").is_none(), "pruned at height 250");
        assert_eq!(
            ledger.insert_before_send("late", record("l", 249)),
            Err(Refusal::Expired {
                last_valid_block_height: 249,
                block_height: 250
            })
        );
        // At a higher lvbh, the refused insert raises the height.
        assert_eq!(
            ledger.insert_before_send("Y", record("s", 500)),
            Err(Refusal::Identical("H"))
        );
        assert_eq!(
            ledger.insert_before_send("late", record("l", 349)),
            Err(Refusal::Expired {
                last_valid_block_height: 349,
                block_height: 350
            })
        );
    }
}
