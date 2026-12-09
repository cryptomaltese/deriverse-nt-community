//! §1.6 steps 6–7: send + confirm by signature polling. The in-flight state
//! machine is three-valued — Pending (unknown), Confirmed(slot, logs, err),
//! Expired — and Pending is "unknown": the transaction may still land any
//! time until expiry is PROVEN past (`getEpochInfo` block height >
//! last_valid_block_height, then a ledger-backed status re-check answered
//! from `context.slot ≥ slot_A + ROOTING_MARGIN_SLOTS` with no status).
//! Expiry is the only cancel-by-timeout the transport offers (Invariant 5).

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::rpc::{SendError, SolanaRpc};
use crate::tx::build::VersionedTransaction;

/// Terminal transport outcome for a sent transaction.
///
/// `Confirmed` means LANDED on-chain, not success: `err` carries the
/// on-chain transaction error (`getSignatureStatuses` `err`, verbatim
/// compact JSON) when the program failed. A failed transaction changes no
/// program state (Solana txs are atomic); callers MUST branch on `err`
/// before treating a confirmation as success.
#[derive(Clone, Debug, PartialEq)]
pub enum TxOutcome {
    Confirmed {
        slot: u64,
        logs: Vec<String>,
        err: Option<String>,
        /// `getTransaction`'s count of venue instructions (spec §2.1).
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

/// Session-local record for one sent transaction (spec §1.5). `venue_order_id`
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
/// until it is pruned by key.
#[derive(Debug, Default)]
pub struct TxLedger<K: Eq + Hash + Clone> {
    /// Each record, and whether it is marked terminal.
    inner: Mutex<HashMap<K, (TxRecord, bool)>>,
}

/// Solana `MAX_PROCESSING_AGE` (spec §4): a `getLatestBlockhash` answer's
/// `last_valid_block_height` is the answering bank's block height plus this.
const MAX_PROCESSING_AGE: u64 = 150;

/// Drop every terminal record whose `last_valid_block_height` is below
/// `block_height`, a block height read.
fn drop_passed<K>(inner: &mut HashMap<K, (TxRecord, bool)>, block_height: u64) {
    inner.retain(|_, (r, terminal)| !*terminal || r.last_valid_block_height >= block_height);
}

impl<K: Eq + Hash + Clone> TxLedger<K> {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
        }
    }

    /// MUST be called before the send hits the wire (Invariant 11). The
    /// record's blockhash read shows block height `last_valid_block_height −
    /// MAX_PROCESSING_AGE`; the terminal records that height passed are
    /// pruned first. `Err(holder)`, nothing inserted: another key's record,
    /// terminal or not, holds the same signature (an identical
    /// transaction). The prune, the check and the insert share one lock.
    pub fn insert_before_send(&self, key: K, record: TxRecord) -> Result<(), K> {
        let mut inner = self.inner.lock().expect("ledger lock");
        drop_passed(
            &mut inner,
            record
                .last_valid_block_height
                .saturating_sub(MAX_PROCESSING_AGE),
        );
        if let Some(holder) = inner
            .iter()
            .find(|(k, (r, _))| **k != key && r.signature == record.signature)
            .map(|(k, _)| k.clone())
        {
            return Err(holder);
        }
        inner.insert(key, (record, false));
        Ok(())
    }

    pub fn bind_order_id(&self, key: &K, venue_order_id: i64) {
        if let Some((r, _)) = self.inner.lock().expect("ledger lock").get_mut(key) {
            r.venue_order_id = Some(venue_order_id);
        }
    }

    /// Mark the key's record terminal: [`Self::entries`] omits it, and it
    /// stays until a block-height read passes its `last_valid_block_height`.
    pub fn mark_terminal(&self, key: &K) {
        if let Some((_, terminal)) = self.inner.lock().expect("ledger lock").get_mut(key) {
            *terminal = true;
        }
    }

    /// A block height read at `block_height`: every terminal record whose
    /// `last_valid_block_height` is below it is pruned.
    pub fn prune_passed(&self, block_height: u64) {
        drop_passed(&mut self.inner.lock().expect("ledger lock"), block_height);
    }

    /// Remove the key's record.
    pub fn prune_terminal(&self, key: &K) -> Option<TxRecord> {
        self.inner
            .lock()
            .expect("ledger lock")
            .remove(key)
            .map(|(r, _)| r)
    }

    #[must_use]
    pub fn get(&self, key: &K) -> Option<TxRecord> {
        self.inner
            .lock()
            .expect("ledger lock")
            .get(key)
            .map(|(r, _)| r.clone())
    }

    /// A record, terminal or not, holds `signature`.
    #[must_use]
    pub fn holds_signature(&self, signature: &str) -> bool {
        let inner = self.inner.lock().expect("ledger lock");
        inner.values().any(|(r, _)| r.signature == signature)
    }

    /// Every entry not marked terminal, in no particular order.
    #[must_use]
    pub fn entries(&self) -> Vec<(K, TxRecord)> {
        self.inner
            .lock()
            .expect("ledger lock")
            .iter()
            .filter(|(_, (_, terminal))| !terminal)
            .map(|(k, (r, _))| (k.clone(), r.clone()))
            .collect()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().expect("ledger lock").len()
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

pub struct TxSender<R: SolanaRpc + ?Sized> {
    pub rpc: Arc<R>,
    pub poll_interval_ms: u64,
}

impl<R: SolanaRpc + ?Sized> TxSender<R> {
    /// Send, then poll to a terminal outcome. Error taxonomy (spec §1.6):
    /// - definitive RPC error response → `Rejected` (reason the endpoint's text);
    /// - transport-level send failure → the tx may have reached the leader:
    ///   enter the Pending/expiry path, never a terminal event at send time.
    pub async fn submit_and_confirm(
        &self,
        tx: &VersionedTransaction,
        last_valid_block_height: u64,
    ) -> anyhow::Result<SubmitOutcome> {
        let signature = tx.signature_base58();
        match self.rpc.send_transaction(&tx.base64()).await {
            Ok(sig) => {
                anyhow::ensure!(sig == signature, "node echoed foreign signature: {sig}");
            }
            Err(SendError::Definitive { reason, err }) => {
                let err = err.as_ref().map(ToString::to_string);
                return Ok(SubmitOutcome::Rejected { reason, err });
            }
            Err(SendError::Transport(e)) => {
                log::warn!(
                    "deriverse send transport failure ({e}); outcome unknown — polling to expiry"
                );
            }
        }
        Ok(self
            .poll_to_outcome(&signature, last_valid_block_height)
            .await
            .into())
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
    /// `connect` (spec Invariant 17).
    pub async fn poll_to_outcome(
        &self,
        signature: &str,
        last_valid_block_height: u64,
    ) -> TxOutcome {
        let mut slot_a = None;
        loop {
            match self
                .poll_once(signature, last_valid_block_height, &mut slot_a)
                .await
            {
                Ok(Some(outcome)) => return outcome,
                Ok(None) => {}
                Err(e) => log::warn!(
                    "deriverse confirm poll transient failure for {signature} ({e}); \
                     tx still in flight — retrying"
                ),
            }
            // 0 is read as 1 (spec §2.5), matching reconcile_interval_secs.
            tokio::time::sleep(Duration::from_millis(self.poll_interval_ms.max(1))).await;
        }
    }

    /// One poll iteration: `Ok(Some(_))` = proven outcome, `Ok(None)` = still
    /// in flight, `Err` = transient RPC failure (the outer loop retries).
    /// `slot_a` is `None` until the height proof; the iteration that makes
    /// it records slot_A there, and every later iteration reads it.
    async fn poll_once(
        &self,
        signature: &str,
        last_valid_block_height: u64,
        slot_a: &mut Option<u64>,
    ) -> anyhow::Result<Option<TxOutcome>> {
        let mut status = self.rpc.get_signature_status(signature).await?;
        if status.is_none() {
            if slot_a.is_none() {
                // One atomic response: height (vs lvbh, like units) and the
                // same node's bank slot (slot_A, anchoring the slot-to-slot
                // acceptance gate below).
                let (absolute_slot, block_height) = self.rpc.get_epoch_info().await?;
                if block_height > last_valid_block_height {
                    *slot_a = Some(absolute_slot);
                }
            }
            if let Some(slot_a) = *slot_a {
                // Re-check AFTER the height proof (see doc comment), and the
                // proof of absence must be LEDGER-backed: the recent-status
                // cache evicts ~150 blocks past lvbh and this loop
                // deliberately survives long outages, so a cache-backed None
                // here could false-Expire a landed (possibly FILLED)
                // transaction. Present = it landed in the gap — fall through
                // and handle the status.
                let (node_slot, searched) =
                    self.rpc.get_signature_status_searched(signature).await?;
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
                let err = status.err.as_ref().map(ToString::to_string);
                if let Some((slot, _, logs, venue_instructions)) =
                    self.rpc.get_transaction(signature).await?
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
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64)> {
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
            poll_interval_ms: 1,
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
            poll_interval_ms: 1,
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
            poll_interval_ms: 0,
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
            rpc,
            poll_interval_ms: 1,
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
            poll_interval_ms: 1,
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
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64)> {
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
        let sender = TxSender {
            rpc: Arc::new(RaceRpc {
                status_calls: AtomicU64::new(0),
            }),
            poll_interval_ms: 1,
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
            poll_interval_ms: 1,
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
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64)> {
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
            poll_interval_ms: 1,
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
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64)> {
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
        let sender = TxSender {
            rpc: Arc::new(FlakyRpc {
                status_errors: 3,
                tx_lags: 0,
                status_calls: AtomicU64::new(0),
                tx_calls: AtomicU64::new(0),
            }),
            poll_interval_ms: 1,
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
            poll_interval_ms: 1,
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
        async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64)> {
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
        let sender = TxSender {
            rpc: Arc::new(LandsRpc {
                err: Some(on_chain_err.clone()),
            }),
            poll_interval_ms: 1,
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

    #[tokio::test]
    async fn confirmed_without_error_has_err_none() {
        let sender = TxSender {
            rpc: Arc::new(LandsRpc { err: None }),
            poll_interval_ms: 1,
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

    /// A terminal record refuses its signature until a block-height read
    /// passes its lvbh: a later insert's blockhash (height = its lvbh −
    /// MAX_PROCESSING_AGE) or `prune_passed`. A record not marked terminal
    /// is never pruned by height.
    #[test]
    fn terminal_record_refuses_its_signature_until_a_height_read_passes_its_lvbh() {
        let record = |signature: &str, lvbh: u64| TxRecord {
            signature: signature.to_string(),
            venue_order_id: None,
            last_valid_block_height: lvbh,
        };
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
            Err("done")
        );

        // Blockhash at height 100 = lvbh: not passed.
        ledger
            .insert_before_send("a", record("a", 100 + MAX_PROCESSING_AGE))
            .unwrap();
        assert_eq!(
            ledger.insert_before_send("again", record("s", 100)),
            Err("done")
        );
        // Blockhash at height 101: passed.
        ledger
            .insert_before_send("b", record("b", 101 + MAX_PROCESSING_AGE))
            .unwrap();
        assert!(ledger.get(&"done").is_none());
        assert!(ledger.get(&"pending").is_some());
        ledger
            .insert_before_send("again", record("s", 100))
            .unwrap();

        ledger.mark_terminal(&"again");
        ledger.prune_passed(100);
        assert!(ledger.get(&"again").is_some(), "height 100 = lvbh");
        ledger.prune_passed(101);
        assert!(ledger.get(&"again").is_none());
        assert!(ledger.get(&"pending").is_some());
    }
}
