//! Offline venue for the execution-client tests (`tests/exec_client.rs`,
//! `tests/node_contract.rs`, `tests/node_resting.rs`):
//! `ScriptedRpc`, a `SolanaRpc` whose every answer is scripted, the byte
//! builders for the accounts and logs it serves, and `test_client`, a
//! started client over it with a per-thread event channel and log capture.
//!
//! `ScriptedRpc::mainnet()` serves the venue directory (`resolve_directory`
//! runs offline): the token registry (tag 4: USDC id 1 at 6 dp, WSOL id 2 at
//! 9 dp) and instrument 0 (tag 7: `fixtures/instr0_mainnet.bin`), whose
//! account is also readable by `get_account_info` at its capture slot.
//! `mainnet_6dp()` patches the instrument header's `asset_token_decs_count`
//! to 6; the token registry is unchanged. Instrument 0's order accounts
//! (`SpotBidOrders`, `SpotAskOrders`, `SpotLines`) are served empty;
//! `script_order_state` writes a client's resting orders into them.
//!
//! `get_multiple_accounts` answers from the same accounts, all at one slot.
//! A reply that asks for an instrument account (an order-state read) answers
//! at `SLOT_A` at first or the slot `set_multi_slot` gives, and one slot on
//! with every such reply, as a chain's reads are; any other reply (an
//! account-state read) at the least next slot of the accounts it asks, each
//! account's slots moving on as at `get_account_info`. A change
//! `land_after_reads_of` scripts lands after a reply, between two reads.
//! `get_transaction` reads
//! the confirm script of a signature the mock was sent, else the
//! transaction `set_transaction` scripted under it, else `None`.
//! `get_signatures_for_address` serves the page `set_signatures` scripted.
//!
//! `node` is the harness of the tests that run the client inside a `LiveNode`.
//!
//! Confirm path: each `send_transaction` takes the next send result (empty
//! script ⇒ `Ok`, the tx's own signature) and records the sent base64. Send
//! `k` gets its own copy of confirm script `k` (the last one for later
//! sends; `SendScript::default()` when none is set). `get_signature_status`,
//! `get_signature_status_searched` and `get_transaction` read the script of
//! the signature they name; `get_epoch_info`, which names none, reads the
//! script of the latest `get_signature_status` signature. Each
//! `resend_transaction` records the base64 it was sent and takes the next
//! resend result (empty ⇒ `Ok`); it moves no script.

#![allow(dead_code)] // each test crate mounting this module uses a subset

pub mod node;

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::mem::offset_of;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::{mpsc, Arc, Mutex, Once};
use std::time::Duration;

use base64::Engine as _;
use bytemuck::Zeroable;
use drv_models::constants::nulls::NULL_ORDER;
use drv_models::instruction_data::NewSpotOrderData;
use drv_models::log::{
    log_type, SpotMassCancelReport, SpotNewOrderReport, SpotOrderCancelReport,
    SpotPlaceMassCancelReport, SpotPlaceOrderReport,
};
use drv_models::new_types::client::ClientId;
use drv_models::new_types::instrument::InstrId;
use drv_models::state::client_primary_account_header::ClientPrimaryAccountHeader;
use drv_models::state::instrument::InstrAccountHeader;
use drv_models::state::spots::spot_infos::SpotClientInfo;
use drv_models::state::types::account_type::AccountType;
use drv_models::state::types::{AssetRecord, AssetType, CappedI64, Order, PxOrders};
use ed25519_dalek::SigningKey;
use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::ExecutionClient;
use nautilus_common::live::runner::replace_exec_event_sender;
use nautilus_common::messages::ExecutionEvent;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::identifiers::{AccountId, TraderId};
use solana_pubkey::Pubkey;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use deriverse_nt::common::consts::{
    INSTR_HEADER_LEN, MARKET_DEPTH, PROGRAM_ID, PROGRAM_VERSION, USDC_MINT, WSOL_MINT,
};
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::decode::logs::PROGRAM_DATA_PREFIX;
use deriverse_nt::decode::spot::SPOT_TRADE_HEADER_LEN;
use deriverse_nt::decode::token::TOKEN_STATE_LEN;
use deriverse_nt::execution::DeriverseExecutionClient;
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use deriverse_nt::rpc::ws::LogsNotification;
use deriverse_nt::rpc::{SendError, SignatureEntry, SignatureStatus, SolanaRpc, TransactionRead};
use deriverse_nt::tx::accounts::{
    derive_drvs_authority, discriminator_memcmp_base58, instr_account_by_tag, program_token_account,
};
use deriverse_nt::tx::send::ROOTING_MARGIN_SLOTS;

/// Token-registry ids of mainnet instrument 0 (crncy, asset).
pub const USDC_TOKEN_ID: u32 = 1;
pub const WSOL_TOKEN_ID: u32 = 2;
/// `last_valid_block_height` of the scripted blockhash.
pub const BLOCKHASH_LVBH: u64 = 340_000_000;
/// `context.slot` of every scripted `getLatestBlockhash` reply.
pub const BLOCKHASH_SLOT: u64 = 359_999_800;
/// `getEpochInfo.absoluteSlot` of the default scripts (slot_A).
pub const SLOT_A: u64 = 360_000_000;
/// Slot of the default confirmed transaction.
pub const TX_SLOT: u64 = 360_000_010;

const INSTR0_JSON: &str = include_str!("../fixtures/instr0_mainnet.json");
const INSTR0_BIN: &[u8] = include_bytes!("../fixtures/instr0_mainnet.bin");

/// The scripted blockhash (base58 of 32 × 0x5a).
#[must_use]
pub fn blockhash() -> String {
    bs58::encode([0x5a_u8; 32]).into_string()
}

fn instr0_json() -> serde_json::Value {
    serde_json::from_str(INSTR0_JSON).expect("instr0_mainnet.json")
}

/// Mainnet instrument 0's account address.
#[must_use]
pub fn instr0_pubkey() -> String {
    instr0_json()["pubkey"]
        .as_str()
        .expect("pubkey")
        .to_string()
}

fn instr0_slot() -> u64 {
    instr0_json()["slot"].as_u64().expect("slot")
}

/// RPC methods, for the per-method call counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Method {
    GetAccountInfo,
    GetProgramAccounts,
    GetLatestBlockhash,
    GetBlockHeight,
    GetEpochInfo,
    GetSlot,
    GetBalance,
    GetSignatureStatus,
    GetSignatureStatusSearched,
    SendTransaction,
    ResendTransaction,
    GetTransaction,
    GetMultipleAccounts,
    GetSignaturesForAddress,
}

/// Scripted answer sequence: each read takes the next value; the last
/// value repeats.
#[derive(Clone, Debug)]
pub struct Seq<T: Clone>(VecDeque<T>);

impl<T: Clone> Seq<T> {
    pub fn of(values: impl IntoIterator<Item = T>) -> Self {
        let q: VecDeque<T> = values.into_iter().collect();
        assert!(!q.is_empty(), "a scripted sequence needs a value");
        Self(q)
    }

    fn next(&mut self) -> T {
        if self.0.len() > 1 {
            self.0.pop_front().expect("non-empty")
        } else {
            self.0[0].clone()
        }
    }
}

/// `SignatureStatus` at `confirmed` commitment.
#[must_use]
pub fn confirmed_status(slot: u64, err: Option<serde_json::Value>) -> SignatureStatus {
    SignatureStatus {
        slot,
        confirmation_status: "confirmed".to_string(),
        err,
    }
}

/// Confirm-path answers for one sent transaction.
#[derive(Clone, Debug)]
pub struct SendScript {
    pub status: Seq<Option<SignatureStatus>>,
    /// `get_transaction`: `(slot, err, logs, venue_instructions)`.
    pub transaction: Seq<Option<TransactionRead>>,
    /// `get_epoch_info`: `(absolute_slot, block_height)`.
    pub epoch: Seq<(u64, u64)>,
    /// `get_signature_status_searched`: `(node_slot, status)`.
    pub searched: Seq<(u64, Option<SignatureStatus>)>,
}

impl SendScript {
    /// Confirmed at `slot` with no on-chain error; `get_transaction`
    /// serves `logs`.
    #[must_use]
    pub fn confirmed(slot: u64, logs: Vec<String>) -> Self {
        Self::confirmed_err(slot, logs, None)
    }

    /// Confirmed at `slot` with on-chain error `err`.
    #[must_use]
    pub fn confirmed_err(slot: u64, logs: Vec<String>, err: Option<serde_json::Value>) -> Self {
        let count = venue_invocations(&logs);
        Self {
            status: Seq::of([Some(confirmed_status(slot, err.clone()))]),
            transaction: Seq::of([Some((slot, err, logs, count))]),
            epoch: Seq::of([(SLOT_A, BLOCKHASH_LVBH)]),
            searched: Seq::of([(SLOT_A, None)]),
        }
    }

    /// Never lands: height past `BLOCKHASH_LVBH` at slot_A, and the
    /// ledger read is absent at `SLOT_A + ROOTING_MARGIN_SLOTS`.
    #[must_use]
    pub fn expires() -> Self {
        Self {
            status: Seq::of([None]),
            transaction: Seq::of([None]),
            epoch: Seq::of([(SLOT_A, BLOCKHASH_LVBH + 1)]),
            searched: Seq::of([(SLOT_A + ROOTING_MARGIN_SLOTS, None)]),
        }
    }
}

impl Default for SendScript {
    /// Confirmed at `TX_SLOT` with no logs.
    fn default() -> Self {
        Self::confirmed(TX_SLOT, Vec::new())
    }
}

/// What a transaction leaves the accounts it writes holding: `(account,
/// bytes)` each.
pub type Change = Vec<(String, Vec<u8>)>;

struct Account {
    slots: Seq<u64>,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct State {
    accounts: HashMap<String, Account>,
    failing_accounts: Vec<String>,
    account_calls: Vec<(String, Option<(u64, u64)>)>,
    /// `get_account_info` calls waiting at the gate (`hold_account_reads`).
    account_reads_waiting: usize,
    program_accounts: HashMap<String, Vec<(String, Vec<u8>)>>,
    blockhash_fails: bool,
    /// `get_latest_blockhash` answers `(blockhash, last_valid_block_height,
    /// context.slot)`; `None` serves the one scripted blockhash.
    blockhashes: Option<Seq<(String, u64, u64)>>,
    /// How long `get_latest_blockhash` takes to answer.
    blockhash_delay: Duration,
    /// What the next `get_latest_blockhash` holds its thread for
    /// (`block_next_blockhash_read`).
    blockhash_gate: Option<mpsc::Receiver<()>>,
    send_results: VecDeque<Result<(), SendError>>,
    /// How long `send_transaction` takes to answer.
    send_delay: Duration,
    sent: Vec<String>,
    resend_results: VecDeque<Result<(), SendError>>,
    resent: Vec<String>,
    templates: Vec<SendScript>,
    live: HashMap<String, SendScript>,
    /// The signature of every `get_signature_status` call, in order.
    status_calls: Vec<String>,
    answers: Vec<(Method, u64)>,
    /// `get_multiple_accounts`: the `context.slot` of the next order-state
    /// reply (`None`: `SLOT_A`), whether it fails, and the accounts each call
    /// asked.
    multi_slot: Option<u64>,
    multi_fails: bool,
    multi_calls: Vec<Vec<String>>,
    /// Transactions of the chain the mock was not sent, by signature.
    chain: HashMap<String, Seq<Option<TransactionRead>>>,
    /// `get_signatures_for_address` pages by address, newest first, and
    /// whether the call fails.
    signatures: HashMap<String, Vec<SignatureEntry>>,
    signatures_fail: bool,
    /// The signature of every `get_transaction` call, in order.
    transaction_calls: Vec<String>,
    /// How long `get_transaction` takes to answer.
    transaction_delay: Duration,
    /// `land_after_reads_of`: the account whose replies the changes follow,
    /// and the changes left.
    landings: Option<(String, VecDeque<Change>)>,
}

impl State {
    /// After a reply that held the accounts `read`: the next change
    /// `land_after_reads_of` scripted, when `read` holds its account.
    fn land_after(&mut self, read: &[String]) {
        let Some((pubkey, changes)) = self.landings.as_mut() else {
            return;
        };
        if !read.contains(pubkey) {
            return;
        }
        for (account, bytes) in changes.pop_front().unwrap_or_default() {
            self.accounts
                .get_mut(&account)
                .expect("a change lands on an account the mock serves")
                .bytes = bytes;
        }
    }

    fn template(&self, index: usize) -> SendScript {
        self.templates
            .get(index)
            .or(self.templates.last())
            .cloned()
            .unwrap_or_default()
    }

    /// The live script of `sig`, which the mock was sent: every poll
    /// follows a send.
    fn script(&mut self, sig: &str) -> &mut SendScript {
        self.live
            .get_mut(sig)
            .expect("a signature the mock was sent")
    }

    /// The next `get_transaction` answer for `sig`.
    fn transaction(&mut self, sig: &str) -> Option<TransactionRead> {
        if let Some(script) = self.live.get_mut(sig) {
            return script.transaction.next();
        }
        self.chain.get_mut(sig).and_then(Seq::next)
    }

    fn answered(&mut self, m: Method) {
        self.answers
            .push((m, get_atomic_clock_realtime().get_time_ns().as_u64()));
    }
}

fn slice(bytes: &[u8], data_slice: Option<(u64, u64)>) -> Vec<u8> {
    match data_slice {
        None => bytes.to_vec(),
        Some((offset, len)) => {
            let start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(bytes.len());
            let end = start
                .saturating_add(usize::try_from(len).unwrap_or(usize::MAX))
                .min(bytes.len());
            bytes[start..end].to_vec()
        }
    }
}

/// The signature of a serialized transaction (bytes `[1..65]`: one
/// signature after its shortvec count).
#[must_use]
pub fn tx_signature(tx_base64: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(tx_base64)
        .expect("transaction base64");
    assert_eq!(bytes[0], 1, "one signature");
    bs58::encode(&bytes[1..65]).into_string()
}

pub struct ScriptedRpc {
    state: Mutex<State>,
    /// While `true`, `get_account_info` records its call and waits.
    account_reads_held: tokio::sync::watch::Sender<bool>,
}

impl ScriptedRpc {
    /// No accounts, no program accounts, default scripts.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            state: Mutex::new(State::default()),
            account_reads_held: tokio::sync::watch::Sender::new(false),
        }
    }

    /// Token registry + mainnet instrument 0 (module doc).
    #[must_use]
    pub fn mainnet() -> Self {
        Self::venue(INSTR0_BIN.to_vec())
    }

    /// `mainnet()` with instrument 0 at 6 asset decimals.
    #[must_use]
    pub fn mainnet_6dp() -> Self {
        let mut instr = INSTR0_BIN.to_vec();
        let at = offset_of!(InstrAccountHeader, asset_token_decs_count);
        instr[at..at + 4].copy_from_slice(&6u32.to_le_bytes());
        Self::venue(instr)
    }

    fn venue(instr: Vec<u8>) -> Self {
        let rpc = Self::empty();
        let program_id = Pubkey::from_str(PROGRAM_ID).expect("program id");
        let auth = derive_drvs_authority(&program_id);
        for (id, mint, decimals) in [(USDC_TOKEN_ID, USDC_MINT, 6), (WSOL_TOKEN_ID, WSOL_MINT, 9)] {
            let mint = Pubkey::from_str(mint).expect("mint");
            let vault = program_token_account(&program_id, PROGRAM_VERSION, &mint, &auth);
            rpc.set_token(id, &mint, &vault, decimals);
        }
        rpc.set_program_accounts(
            AccountType::Instr as u32,
            vec![(instr0_pubkey(), instr.clone())],
        );
        rpc.set_account(&instr0_pubkey(), &[instr0_slot()], instr);
        for (address, tag) in order_account_addresses().into_iter().zip([
            AccountType::SpotBidOrders,
            AccountType::SpotAskOrders,
            AccountType::SpotLines,
        ]) {
            rpc.set_account(&address, &[instr0_slot()], spot_trade_account(tag, &[]));
        }
        rpc
    }

    fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("scripted rpc lock")
    }

    /// Serve `bytes` at `pubkey`; read `i` of it (a `get_account_info`, or
    /// an account-state `get_multiple_accounts`) answers at `slots[i]` (the
    /// last slot repeats). Replaces any earlier account at `pubkey`.
    pub fn set_account(&self, pubkey: &str, slots: &[u64], bytes: Vec<u8>) {
        self.st().accounts.insert(
            pubkey.to_string(),
            Account {
                slots: Seq::of(slots.iter().copied()),
                bytes,
            },
        );
    }

    /// `get_account_info(pubkey)` returns `Err` while `failing`, and so does
    /// a `get_multiple_accounts` that asks for `pubkey`.
    pub fn set_account_info_failure(&self, pubkey: &str, failing: bool) {
        let mut st = self.st();
        st.failing_accounts.retain(|p| p != pubkey);
        if failing {
            st.failing_accounts.push(pubkey.to_string());
        }
    }

    /// The `getProgramAccounts` answer for discriminator `(tag, PROGRAM_VERSION)`.
    pub fn set_program_accounts(&self, tag: u32, accounts: Vec<(String, Vec<u8>)>) {
        self.st()
            .program_accounts
            .insert(discriminator_memcmp_base58(tag, PROGRAM_VERSION), accounts);
    }

    /// Serve token `id`'s registry account at its address.
    pub fn set_token(&self, id: u32, mint: &Pubkey, vault: &Pubkey, decimals: u32) {
        self.set_account(
            &token_account(mint),
            &[SLOT_A],
            token_state_bytes(id, mint, vault, decimals),
        );
    }

    /// `get_latest_blockhash` returns `Err` from now on.
    pub fn fail_blockhash(&self) {
        self.st().blockhash_fails = true;
    }

    /// `get_latest_blockhash` answers again.
    pub fn restore_blockhash(&self) {
        self.st().blockhash_fails = false;
    }

    /// `get_latest_blockhash` answers `(blockhash, last_valid_block_height)`
    /// from `answers`, one per read that does not fail (the last repeats),
    /// at `BLOCKHASH_SLOT`.
    pub fn set_blockhashes(&self, answers: Seq<(String, u64)>) {
        let at_slot = answers
            .0
            .into_iter()
            .map(|(hash, lvbh)| (hash, lvbh, BLOCKHASH_SLOT));
        self.st().blockhashes = Some(Seq(at_slot.collect()));
    }

    /// [`Self::set_blockhashes`] with each answer's `context.slot`.
    pub fn set_blockhash_reads(&self, answers: Seq<(String, u64, u64)>) {
        self.st().blockhashes = Some(answers);
    }

    /// Each `get_latest_blockhash` is counted (`calls`) when it is sent and
    /// answered `delay` later.
    pub fn delay_blockhash_reads(&self, delay: Duration) {
        self.st().blockhash_delay = delay;
    }

    /// The next `get_latest_blockhash` is counted (`calls`) when it is sent,
    /// then holds its thread until the sender returned here is used or
    /// dropped: its task is running, so an abort does not stop it there.
    /// On a multi-threaded runtime only.
    pub fn block_next_blockhash_read(&self) -> mpsc::Sender<()> {
        let (release, gate) = mpsc::channel();
        self.st().blockhash_gate = Some(gate);
        release
    }

    /// Each `send_transaction` is recorded in `sent` when it is called and
    /// answered `delay` later.
    pub fn delay_sends(&self, delay: Duration) {
        self.st().send_delay = delay;
    }

    /// Each `get_transaction` is recorded in `transaction_calls` when it is
    /// called and answered `delay` later.
    pub fn delay_transactions(&self, delay: Duration) {
        self.st().transaction_delay = delay;
    }

    /// Queue a `send_transaction` result: sends take them in order; an
    /// empty queue answers `Ok`.
    pub fn push_send(&self, result: Result<(), SendError>) {
        self.st().send_results.push_back(result);
    }

    /// Queue a `resend_transaction` result: resends take them in order; an
    /// empty queue answers `Ok`.
    pub fn push_resend(&self, result: Result<(), SendError>) {
        self.st().resend_results.push_back(result);
    }

    /// Confirm scripts by send index (module doc).
    pub fn set_send_scripts(&self, scripts: Vec<SendScript>) {
        self.st().templates = scripts;
    }

    #[must_use]
    pub fn calls(&self, m: Method) -> u64 {
        self.st().answers.iter().filter(|(am, _)| *am == m).count() as u64
    }

    /// Every RPC call the mock answered.
    #[must_use]
    pub fn total_calls(&self) -> u64 {
        self.st().answers.len() as u64
    }

    /// Realtime-clock nanos (the clock NT's emitter reads) at each answer
    /// of `m`, in call order.
    #[must_use]
    pub fn answer_times(&self, m: Method) -> Vec<u64> {
        self.st()
            .answers
            .iter()
            .filter(|(am, _)| *am == m)
            .map(|(_, t)| *t)
            .collect()
    }

    /// `(pubkey, data_slice)` of every `get_account_info` call, in order.
    #[must_use]
    pub fn account_calls(&self) -> Vec<(String, Option<(u64, u64)>)> {
        self.st().account_calls.clone()
    }

    /// While held, a `get_account_info` call waits before it is answered;
    /// releasing answers every waiter from the accounts as they are then.
    pub fn hold_account_reads(&self, held: bool) {
        self.account_reads_held.send_replace(held);
    }

    /// `get_account_info` calls that found the gate held, their caller
    /// still waiting or gone.
    #[must_use]
    pub fn account_reads_waiting(&self) -> usize {
        self.st().account_reads_waiting
    }

    /// The `get_signature_status` calls for `signature`.
    #[must_use]
    pub fn status_calls(&self, signature: &str) -> usize {
        self.st()
            .status_calls
            .iter()
            .filter(|s| *s == signature)
            .count()
    }

    /// The base64 of every `send_transaction` call, whatever its result.
    #[must_use]
    pub fn sent(&self) -> Vec<String> {
        self.st().sent.clone()
    }

    /// The base64 of every `resend_transaction` call, whatever its result.
    #[must_use]
    pub fn resent(&self) -> Vec<String> {
        self.st().resent.clone()
    }

    /// The `context.slot` of the next order-state `get_multiple_accounts`
    /// reply; each such reply after it is one slot on.
    pub fn set_multi_slot(&self, slot: u64) {
        self.st().multi_slot = Some(slot);
    }

    /// Transactions that land between two reads: after each of the next
    /// replies that hold `pubkey` (a `get_account_info` of it, a
    /// `get_multiple_accounts` that asks for it), the next of `changes`
    /// lands, each `(account, bytes)` of it served from then on at that
    /// account's slots.
    pub fn land_after_reads_of(&self, pubkey: &str, changes: Vec<Change>) {
        self.st().landings = Some((pubkey.to_string(), changes.into()));
    }

    /// `get_multiple_accounts` returns `Err` while `failing`.
    pub fn fail_multiple_accounts(&self, failing: bool) {
        self.st().multi_fails = failing;
    }

    /// The accounts each `get_multiple_accounts` call asked, in order.
    #[must_use]
    pub fn multi_calls(&self) -> Vec<Vec<String>> {
        self.st().multi_calls.clone()
    }

    /// The order-state reads of instrument 0: the `get_multiple_accounts`
    /// calls that asked for its account.
    #[must_use]
    pub fn order_state_reads(&self) -> u64 {
        let instr = instr0_pubkey();
        self.st()
            .multi_calls
            .iter()
            .filter(|keys| keys.contains(&instr))
            .count() as u64
    }

    /// The accounts each `get_multiple_accounts` call of an account-state
    /// read asked, in order: the calls that asked for neither the
    /// instrument-0 account nor USDC's registry account (the directory's
    /// read).
    #[must_use]
    pub fn account_state_calls(&self) -> Vec<Vec<String>> {
        let instr = instr0_pubkey();
        let usdc = token_account(&Pubkey::from_str(USDC_MINT).expect("mint"));
        self.st()
            .multi_calls
            .iter()
            .filter(|keys| !keys.contains(&instr) && !keys.contains(&usdc))
            .cloned()
            .collect()
    }

    /// A transaction of the chain that this mock was not sent:
    /// `get_transaction(signature)` takes the next of `reads` (the last
    /// repeats).
    pub fn set_transaction(&self, signature: &str, reads: Seq<Option<TransactionRead>>) {
        self.st().chain.insert(signature.to_string(), reads);
    }

    /// The `get_signatures_for_address(address)` page, newest first.
    pub fn set_signatures(&self, address: &str, page: Vec<SignatureEntry>) {
        self.st().signatures.insert(address.to_string(), page);
    }

    /// `get_signatures_for_address` returns `Err` while `failing`.
    pub fn fail_signatures(&self, failing: bool) {
        self.st().signatures_fail = failing;
    }

    /// The signature of every `get_transaction` call, in order.
    #[must_use]
    pub fn transaction_calls(&self) -> Vec<String> {
        self.st().transaction_calls.clone()
    }
}

#[async_trait::async_trait]
impl SolanaRpc for ScriptedRpc {
    async fn get_account_info(
        &self,
        pubkey: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
        self.st()
            .account_calls
            .push((pubkey.to_string(), data_slice));
        let mut held = self.account_reads_held.subscribe();
        if *held.borrow_and_update() {
            self.st().account_reads_waiting += 1;
            while *held.borrow_and_update() {
                held.changed().await.expect("the mock outlives its calls");
            }
        }
        let mut st = self.st();
        let answer = if st.failing_accounts.iter().any(|p| p == pubkey) {
            Err(anyhow::anyhow!(
                "scripted getAccountInfo failure for {pubkey}"
            ))
        } else {
            let read = st
                .accounts
                .get_mut(pubkey)
                .map(|a| (a.slots.next(), slice(&a.bytes, data_slice)));
            st.land_after(&[pubkey.to_string()]);
            Ok(read)
        };
        st.answered(Method::GetAccountInfo);
        answer
    }

    async fn get_program_accounts(
        &self,
        memcmp_offset0_base58: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
        let mut st = self.st();
        let answer = st
            .program_accounts
            .get(memcmp_offset0_base58)
            .map(|accounts| {
                accounts
                    .iter()
                    .map(|(p, b)| (p.clone(), slice(b, data_slice)))
                    .collect()
            })
            .unwrap_or_default();
        st.answered(Method::GetProgramAccounts);
        Ok(answer)
    }

    async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
        let (delay, gate) = {
            let mut st = self.st();
            st.answered(Method::GetLatestBlockhash);
            (st.blockhash_delay, st.blockhash_gate.take())
        };
        if let Some(gate) = gate {
            // Released or dropped alike.
            let _ = gate.recv();
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut st = self.st();
        let fails = st.blockhash_fails;
        if fails {
            anyhow::bail!("scripted getLatestBlockhash failure");
        }
        Ok(match st.blockhashes.as_mut() {
            Some(answers) => answers.next(),
            None => (blockhash(), BLOCKHASH_LVBH, BLOCKHASH_SLOT),
        })
    }

    async fn get_block_height(&self) -> anyhow::Result<u64> {
        self.st().answered(Method::GetBlockHeight);
        Ok(BLOCKHASH_LVBH)
    }

    async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
        let mut st = self.st();
        let sig = st
            .status_calls
            .last()
            .cloned()
            .expect("a status read precedes the height proof");
        let answer = st.script(&sig).epoch.next();
        st.answered(Method::GetEpochInfo);
        Ok(answer)
    }

    async fn get_slot(&self) -> anyhow::Result<u64> {
        self.st().answered(Method::GetSlot);
        Ok(SLOT_A)
    }

    async fn get_balance(&self, _pubkey: &str) -> anyhow::Result<u64> {
        self.st().answered(Method::GetBalance);
        Ok(0)
    }

    async fn get_signature_status(
        &self,
        signature: &str,
    ) -> anyhow::Result<Option<SignatureStatus>> {
        let mut st = self.st();
        st.status_calls.push(signature.to_string());
        let answer = st.script(signature).status.next();
        st.answered(Method::GetSignatureStatus);
        Ok(answer)
    }

    async fn get_signature_status_searched(
        &self,
        signature: &str,
    ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
        let mut st = self.st();
        let answer = st.script(signature).searched.next();
        st.answered(Method::GetSignatureStatusSearched);
        Ok(answer)
    }

    async fn send_transaction(&self, tx_base64: &str) -> Result<String, SendError> {
        let sig = tx_signature(tx_base64);
        let delay = {
            let mut st = self.st();
            let index = st.sent.len();
            st.sent.push(tx_base64.to_string());
            let script = st.template(index);
            st.live.insert(sig.clone(), script);
            st.send_delay
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut st = self.st();
        let answer = st.send_results.pop_front().unwrap_or(Ok(())).map(|()| sig);
        st.answered(Method::SendTransaction);
        answer
    }

    async fn resend_transaction(&self, tx_base64: &str) -> Result<String, SendError> {
        let mut st = self.st();
        st.resent.push(tx_base64.to_string());
        let sig = tx_signature(tx_base64);
        let answer = st
            .resend_results
            .pop_front()
            .unwrap_or(Ok(()))
            .map(|()| sig);
        st.answered(Method::ResendTransaction);
        answer
    }

    async fn get_transaction(&self, signature: &str) -> anyhow::Result<Option<TransactionRead>> {
        let delay = {
            let mut st = self.st();
            st.transaction_calls.push(signature.to_string());
            st.transaction_delay
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut st = self.st();
        let answer = st.transaction(signature);
        st.answered(Method::GetTransaction);
        Ok(answer)
    }

    async fn get_multiple_accounts(
        &self,
        pubkeys: &[String],
    ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
        let mut st = self.st();
        st.multi_calls.push(pubkeys.to_vec());
        st.answered(Method::GetMultipleAccounts);
        anyhow::ensure!(!st.multi_fails, "scripted getMultipleAccounts failure");
        if let Some(p) = pubkeys.iter().find(|p| st.failing_accounts.contains(p)) {
            anyhow::bail!("scripted getMultipleAccounts failure for {p}");
        }
        let instr_tag = (AccountType::Instr as u32).to_le_bytes();
        let order_state = pubkeys.iter().any(|p| {
            st.accounts
                .get(p)
                .is_some_and(|a| a.bytes.starts_with(&instr_tag))
        });
        let slot = if order_state {
            let slot = st.multi_slot.unwrap_or(SLOT_A);
            st.multi_slot = Some(slot + 1);
            slot
        } else {
            pubkeys
                .iter()
                .filter_map(|p| st.accounts.get_mut(p).map(|a| a.slots.next()))
                .min()
                .unwrap_or(SLOT_A)
        };
        let accounts = pubkeys
            .iter()
            .map(|p| st.accounts.get(p).map(|a| a.bytes.clone()))
            .collect();
        st.land_after(pubkeys);
        Ok((slot, accounts))
    }

    async fn get_signatures_for_address(
        &self,
        address: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<SignatureEntry>> {
        let mut st = self.st();
        st.answered(Method::GetSignaturesForAddress);
        anyhow::ensure!(
            !st.signatures_fail,
            "scripted getSignaturesForAddress failure"
        );
        let page = st.signatures.get(address).cloned().unwrap_or_default();
        Ok(page.into_iter().take(limit).collect())
    }
}

// ── Execution client ──

/// The test signer (seed 32 × 0x07).
#[must_use]
pub fn signing_key() -> SigningKey {
    SigningKey::from_bytes(&[7u8; 32])
}

#[must_use]
pub fn trader_id() -> TraderId {
    TraderId::from("TESTER-001")
}

#[must_use]
pub fn account_id() -> AccountId {
    AccountId::from("DERIVERSE-001")
}

/// A started execution client over `rpc` and `signing_key()`, built on the
/// factory's core, with a fresh execution-event channel for this thread.
pub fn test_client(
    rpc: Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    test_client_with(rpc, DeriverseExecClientConfig::default())
}

/// [`test_client`] with `config`.
pub fn test_client_with(
    rpc: Arc<ScriptedRpc>,
    config: DeriverseExecClientConfig,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let (sender, rx) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = DeriverseExecutionClientFactory::new(account_id()).core(
        trader_id(),
        "DERIVERSE",
        CacheView::new(cache.clone()),
    );
    let mut client = DeriverseExecutionClient::new(core, config)
        .expect("client")
        .with_rpc(rpc, signing_key());
    client.start().expect("start");
    (client, rx, cache)
}

/// What a client built with `test_client_hinted` takes its log
/// notifications from (spec §1.9 Hint): each `connect` subscribes anew.
#[derive(Clone, Default)]
pub struct HintFeed(Rc<RefCell<Vec<UnboundedSender<LogsNotification>>>>);

impl HintFeed {
    /// What a client's `with_hints` calls at each `connect`.
    pub fn subscribe(&self) -> UnboundedReceiver<LogsNotification> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.0.borrow_mut().push(tx);
        rx
    }

    /// The subscriptions made so far: one per `connect`.
    #[must_use]
    pub fn subscriptions(&self) -> usize {
        self.0.borrow().len()
    }

    /// Whether the newest subscription is still read.
    #[must_use]
    pub fn open(&self) -> bool {
        self.0.borrow().last().is_some_and(|tx| !tx.is_closed())
    }

    /// One notification on the newest subscription. `false`: nobody reads
    /// it.
    pub fn send(&self, notification: LogsNotification) -> bool {
        let subscriptions = self.0.borrow();
        let newest = subscriptions.last().expect("a subscription");
        newest.send(notification).is_ok()
    }

    /// A transaction that succeeded: `signature` at `slot` with `logs`.
    pub fn notify(&self, signature: &str, slot: u64, logs: Vec<String>) -> bool {
        self.send(LogsNotification {
            slot: Some(slot),
            signature: signature.to_string(),
            err: None,
            logs,
        })
    }
}

/// [`test_client`] whose log notifications come from the `HintFeed`.
pub fn test_client_hinted(
    rpc: Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
    HintFeed,
) {
    let feed = HintFeed::default();
    let (sender, rx) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = DeriverseExecutionClientFactory::new(account_id()).core(
        trader_id(),
        "DERIVERSE",
        CacheView::new(cache.clone()),
    );
    let subscriber = feed.clone();
    let mut client = DeriverseExecutionClient::new(core, DeriverseExecClientConfig::default())
        .expect("client")
        .with_rpc(rpc, signing_key())
        .with_hints(move || subscriber.subscribe());
    client.start().expect("start");
    (client, rx, cache, feed)
}

/// Every event already in `rx`.
pub fn drain(rx: &mut UnboundedReceiver<ExecutionEvent>) -> Vec<ExecutionEvent> {
    let mut v = Vec::new();
    while let Ok(e) = rx.try_recv() {
        v.push(e);
    }
    v
}

/// Wait (2 s at most) until `cond` holds.
pub async fn eventually(mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not met within 2 s"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

thread_local! {
    static LOG_RECORDS: RefCell<Vec<(log::Level, String)>> = const { RefCell::new(Vec::new()) };
}

/// Keeps every log record on the thread that logged it.
struct ThreadLogCapture;

impl log::Log for ThreadLogCapture {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        LOG_RECORDS.with(|v| {
            v.borrow_mut()
                .push((record.level(), record.args().to_string()));
        });
    }

    fn flush(&self) {}
}

static LOG_CAPTURE: ThreadLogCapture = ThreadLogCapture;

/// Install the per-thread log capture (once per process) and clear this
/// thread's records.
pub fn capture_logs() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        log::set_logger(&LOG_CAPTURE).expect("one logger per test binary");
        log::set_max_level(log::LevelFilter::Debug);
    });
    LOG_RECORDS.with(|v| v.borrow_mut().clear());
}

/// The records this thread logged since `capture_logs()`.
#[must_use]
pub fn captured_logs() -> Vec<(log::Level, String)> {
    LOG_RECORDS.with(|v| v.borrow().clone())
}

// ── Byte builders ──

/// The address of `mint`'s token-registry account.
#[must_use]
pub fn token_account(mint: &Pubkey) -> String {
    let program_id = Pubkey::from_str(PROGRAM_ID).expect("program id");
    let auth = derive_drvs_authority(&program_id);
    program_token_account(&program_id, PROGRAM_VERSION, mint, &auth).to_string()
}

/// One 88-B `TokenState` (`decode/token.rs`): tag/version, mint@8,
/// vault@40, id@72, mask@76 with the decimals in its low byte.
#[must_use]
pub fn token_state_bytes(id: u32, mint: &Pubkey, vault: &Pubkey, decimals: u32) -> Vec<u8> {
    let mut b = vec![0u8; TOKEN_STATE_LEN];
    b[0..4].copy_from_slice(&(AccountType::Token as u32).to_le_bytes());
    b[4..8].copy_from_slice(&PROGRAM_VERSION.to_le_bytes());
    b[8..40].copy_from_slice(mint.as_ref());
    b[40..72].copy_from_slice(vault.as_ref());
    b[72..76].copy_from_slice(&id.to_le_bytes());
    b[76..80].copy_from_slice(&decimals.to_le_bytes());
    b
}

/// The venue instructions a `getTransaction` reply of `logs` counts when no
/// line is lost: one per `Program <PROGRAM_ID> invoke` line (spec §2.1).
#[must_use]
pub fn venue_invocations(logs: &[String]) -> Option<u32> {
    let invoke = format!("Program {PROGRAM_ID} invoke [");
    let count = logs.iter().filter(|l| l.starts_with(&invoke)).count();
    Some(u32::try_from(count).expect("invocations"))
}

/// The program's invoke/success frame around one `Program data:` line per
/// report (each report = its Pod bytes).
#[must_use]
pub fn program_data_lines(reports: &[&[u8]]) -> Vec<String> {
    let mut v = vec![format!("Program {PROGRAM_ID} invoke [1]")];
    v.extend(reports.iter().map(|r| {
        format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode(r)
        )
    }));
    v.push(format!("Program {PROGRAM_ID} success"));
    v
}

/// The lines of a landed `SpotQuotesReplaceV2` with `MassCancel` of client
/// `client_id` on instrument `instr_id`: its tag-16 line; one tag-17 line
/// per `removed` `(order_id, side, qty)`; then per `placed` `(order_id,
/// side, qty, price)` a tag-10 line (`ioc` 0, `order_type` 0) and a tag-12
/// line of `qty`. `seq_no` rises by one per line from `seq_no`.
#[must_use]
pub fn mass_replace_lines(
    client_id: u32,
    instr_id: u32,
    removed: &[(i64, u8, i64)],
    placed: &[(i64, u8, i64, i64)],
    seq_no: i64,
) -> Vec<String> {
    let mut seq = seq_no..;
    let mut next = || seq.next().expect("seq_no");
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: ClientId(client_id),
        instr_id: InstrId(instr_id),
        seq_no: next(),
        ..Default::default()
    };
    let mut reports = vec![bytemuck::bytes_of(&head).to_vec()];
    for &(order_id, side, qty) in removed {
        let line = SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            side,
            order_id,
            qty,
            seq_no: next(),
            ..Default::default()
        };
        reports.push(bytemuck::bytes_of(&line).to_vec());
    }
    reports.extend(placed_reports(client_id, instr_id, placed, &mut next));
    let reports: Vec<&[u8]> = reports.iter().map(Vec::as_slice).collect();
    program_data_lines(&reports)
}

/// The lines of a landed `SpotQuotesReplaceV2` without `MassCancel`, which
/// names orders: one tag-13 line per `removed` `(order_id, side, qty)`, then
/// `placed` as [`mass_replace_lines`] has them.
#[must_use]
pub fn partial_replace_lines(
    client_id: u32,
    instr_id: u32,
    removed: &[(i64, u8, i64)],
    placed: &[(i64, u8, i64, i64)],
    seq_no: i64,
) -> Vec<String> {
    let mut seq = seq_no..;
    let mut next = || seq.next().expect("seq_no");
    let mut reports = Vec::new();
    for &(order_id, side, qty) in removed {
        let line = SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            side,
            client_id: ClientId(client_id),
            order_id,
            qty,
            seq_no: next(),
            instr_id: InstrId(instr_id),
            ..Default::default()
        };
        reports.push(bytemuck::bytes_of(&line).to_vec());
    }
    reports.extend(placed_reports(client_id, instr_id, placed, &mut next));
    let reports: Vec<&[u8]> = reports.iter().map(Vec::as_slice).collect();
    program_data_lines(&reports)
}

/// A tag-10 and a tag-12 report per `placed`, [`mass_replace_lines`]'s.
fn placed_reports(
    client_id: u32,
    instr_id: u32,
    placed: &[(i64, u8, i64, i64)],
    next: &mut impl FnMut() -> i64,
) -> Vec<Vec<u8>> {
    let mut reports = Vec::new();
    for &(order_id, side, qty, price) in placed {
        let place = SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            ioc: 0,
            side,
            order_type: 0,
            client_id: ClientId(client_id),
            order_id,
            qty,
            price,
            instr_id: InstrId(instr_id),
            seq_no: next(),
            ..Default::default()
        };
        let new = SpotNewOrderReport {
            tag: log_type::SPOT_NEW_ORDER,
            side,
            qty,
            seq_no: next(),
            ..Default::default()
        };
        reports.push(bytemuck::bytes_of(&place).to_vec());
        reports.push(bytemuck::bytes_of(&new).to_vec());
    }
    reports
}

/// A `ClientPrimary` account (`PROGRAM_VERSION`) with header id 65, the
/// tests' own client, and `records` (the pattern of `decode/client.rs`
/// `synthetic_account`).
#[must_use]
pub fn client_primary_bytes(records: &[AssetRecord]) -> Vec<u8> {
    client_primary_counting(records, 0)
}

/// [`client_primary_bytes`], the header's `spot_filled_orders` at `filled`.
#[must_use]
pub fn client_primary_counting(records: &[AssetRecord], filled: u32) -> Vec<u8> {
    let mut h = ClientPrimaryAccountHeader::zeroed();
    h.id = ClientId(65);
    h.spot_filled_orders = filled;
    h.assets_count = u32::try_from(records.len()).expect("records");
    let mut b = bytemuck::bytes_of(&h).to_vec();
    b[0..4].copy_from_slice(&(AccountType::ClientPrimary as u32).to_le_bytes());
    b[4..8].copy_from_slice(&PROGRAM_VERSION.to_le_bytes());
    for r in records {
        b.extend_from_slice(bytemuck::bytes_of(r));
    }
    b
}

/// Instrument 0's `SpotClientInfos` account (`PROGRAM_VERSION`): the
/// `SPOT_TRADE_HEADER_LEN` header (tag 12, version, `instr_id` 0 at 8) then
/// `rows`, 64 B each.
#[must_use]
pub fn spot_client_infos_bytes(rows: &[SpotClientInfo]) -> Vec<u8> {
    let mut b = vec![0u8; SPOT_TRADE_HEADER_LEN];
    b[0..4].copy_from_slice(&(AccountType::SpotClientInfos as u32).to_le_bytes());
    b[4..8].copy_from_slice(&PROGRAM_VERSION.to_le_bytes());
    for r in rows {
        b.extend_from_slice(bytemuck::bytes_of(r));
    }
    b
}

/// The fixture venue's directory facts of instrument 0: program, authority
/// and its two token ids.
fn instr0_account(tag: AccountType) -> String {
    let program_id = Pubkey::from_str(PROGRAM_ID).expect("program id");
    instr_account_by_tag(
        &program_id,
        PROGRAM_VERSION,
        tag as u32,
        WSOL_TOKEN_ID,
        USDC_TOKEN_ID,
        &derive_drvs_authority(&program_id),
    )
    .to_string()
}

/// Instrument 0's `SpotBidOrders`, `SpotAskOrders` and `SpotLines` accounts.
#[must_use]
pub fn order_account_addresses() -> [String; 3] {
    [
        AccountType::SpotBidOrders,
        AccountType::SpotAskOrders,
        AccountType::SpotLines,
    ]
    .map(instr0_account)
}

/// A spot trade account of instrument 0 (`PROGRAM_VERSION`): the
/// `SPOT_TRADE_HEADER_LEN` header, then `rows`.
#[must_use]
pub fn spot_trade_account(tag: AccountType, rows: &[u8]) -> Vec<u8> {
    let mut b = vec![0u8; SPOT_TRADE_HEADER_LEN];
    b[0..4].copy_from_slice(&(tag as u32).to_le_bytes());
    b[4..8].copy_from_slice(&PROGRAM_VERSION.to_le_bytes());
    b.extend_from_slice(rows);
    b
}

/// One resting order of the tests' client on instrument 0: `(order_id,
/// side, remaining, price)`, raw.
pub type Resting = (i64, u8, i64, i64);

/// Script what a spec §1.8 order-state read of instrument 0 finds at
/// `slot`: the header's `log_seq_no` = `head`, and `orders` resting for
/// client 65. Writes the instrument account, the ClientPrimary account at
/// `primary` (12.34 USDC, and instrument 0's `SpotOrders` row at `temp_id`
/// 1 while `orders` holds any; with none, as mainnet shows a client with no
/// order on the instrument, a record of asset id 0 in the row's place,
/// `temp_id` 1, value `slot`), that row with each side's head and count, the
/// two orders accounts (a side's orders chained by `cl_next` in the order
/// given) and the lines account (one line per order); the next order-state
/// `get_multiple_accounts` answers at `slot`, and each one after it one slot
/// on.
pub fn script_order_state(
    rpc: &ScriptedRpc,
    primary: &str,
    slot: u64,
    head: i64,
    orders: &[Resting],
) {
    script_orders(
        rpc,
        primary,
        (slot, head),
        orders,
        !orders.is_empty(),
        [0; 4],
        (0, 0),
    );
}

/// [`script_order_state`] with instrument 0's `SpotOrders` row whether or
/// not `orders` holds any: the row a client still holds after another
/// party's transaction filled its last order there.
pub fn script_order_state_row_kept(
    rpc: &ScriptedRpc,
    primary: &str,
    slot: u64,
    head: i64,
    orders: &[Resting],
) {
    script_orders(rpc, primary, (slot, head), orders, true, [0; 4], (0, 0));
}

/// The tokens of a `SpotClientInfo` row, raw: `[avail_asset_tokens,
/// avail_crncy_tokens, in_orders_asset_tokens, in_orders_crncy_tokens]`.
pub type RowTokens = [i64; 4];

/// [`script_order_state_row_kept`], the row holding `tokens`.
pub fn script_order_state_holding(
    rpc: &ScriptedRpc,
    primary: &str,
    slot: u64,
    head: i64,
    orders: &[Resting],
    tokens: RowTokens,
) {
    script_orders(rpc, primary, (slot, head), orders, true, tokens, (0, 0));
}

/// [`script_order_state_row_kept`], the venue counting the client's filled
/// orders: `(header, row)`, the ClientPrimary header's `spot_filled_orders`
/// and the row's `filled_orders`.
pub fn script_order_state_counting(
    rpc: &ScriptedRpc,
    primary: &str,
    slot: u64,
    head: i64,
    orders: &[Resting],
    filled: (u32, u32),
) {
    script_orders(rpc, primary, (slot, head), orders, true, [0; 4], filled);
}

fn script_orders(
    rpc: &ScriptedRpc,
    primary: &str,
    (slot, head): (u64, i64),
    orders: &[Resting],
    row: bool,
    [avail_asset, avail_crncy, in_orders_asset, in_orders_crncy]: RowTokens,
    (filled_in_header, filled_in_row): (u32, u32),
) {
    let mut instr = INSTR0_BIN.to_vec();
    let at = offset_of!(InstrAccountHeader, log_seq_no);
    instr[at..at + 8].copy_from_slice(&head.to_le_bytes());
    rpc.set_account(&instr0_pubkey(), &[slot], instr);
    let row = if row {
        AssetRecord {
            asset_id: AssetType::SpotOrders as u32,
            temp_id: 1,
            value: 0,
        }
    } else {
        AssetRecord {
            asset_id: 0,
            temp_id: 1,
            value: i64::try_from(slot).expect("slot"),
        }
    };
    let records = [
        AssetRecord {
            asset_id: AssetType::Token as u32 | USDC_TOKEN_ID,
            temp_id: 0,
            value: 12_340_000,
        },
        row,
    ];
    rpc.set_account(
        primary,
        &[slot],
        client_primary_counting(&records, filled_in_header),
    );

    let mut lines = Vec::new();
    let mut entries = [0u32, 0u32];
    let mut accounts = [Vec::new(), Vec::new()];
    for side in [0u8, 1] {
        let of_side: Vec<&Resting> = orders.iter().filter(|o| o.1 == side).collect();
        let count = u32::try_from(of_side.len()).expect("orders");
        entries[usize::from(side)] = (count << 16) | if count == 0 { NULL_ORDER } else { 0 };
        for (i, (order_id, _, remaining, price)) in of_side.iter().enumerate() {
            let i = u32::try_from(i).expect("orders");
            let order = Order {
                qty: CappedI64 { value: *remaining },
                order_id: *order_id,
                orig_client_id: ClientId(65),
                line: u32::try_from(lines.len()).expect("lines"),
                cl_next: if i + 1 == count { NULL_ORDER } else { i + 1 },
                ..Order::zeroed()
            };
            accounts[usize::from(side)].extend_from_slice(bytemuck::bytes_of(&order));
            lines.push(PxOrders {
                price: *price,
                ..PxOrders::zeroed()
            });
        }
    }
    let row = SpotClientInfo {
        client: ClientId(65),
        filled_orders: filled_in_row,
        bids_entry: entries[0],
        asks_entry: entries[1],
        avail_asset_tokens: CappedI64 { value: avail_asset },
        avail_crncy_tokens: CappedI64 { value: avail_crncy },
        in_orders_asset_tokens: CappedI64 {
            value: in_orders_asset,
        },
        in_orders_crncy_tokens: CappedI64 {
            value: in_orders_crncy,
        },
        ..SpotClientInfo::zeroed()
    };
    rpc.set_account(
        &instr0_account(AccountType::SpotClientInfos),
        &[slot],
        spot_client_infos_bytes(&[SpotClientInfo::zeroed(), row]),
    );
    let [bids, asks, lines_at] = order_account_addresses();
    let [bid_rows, ask_rows] = accounts;
    rpc.set_account(
        &bids,
        &[slot],
        spot_trade_account(AccountType::SpotBidOrders, &bid_rows),
    );
    rpc.set_account(
        &asks,
        &[slot],
        spot_trade_account(AccountType::SpotAskOrders, &ask_rows),
    );
    rpc.set_account(
        &lines_at,
        &[slot],
        spot_trade_account(AccountType::SpotLines, bytemuck::cast_slice(&lines)),
    );
    rpc.set_multi_slot(slot);
}

/// Mainnet instrument 0 with spot level-0 px `bid_raw` / `ask_raw` (spec
/// §1.3; header `best_bid`/`best_ask` set alike). A zero px empties that
/// ladder.
#[must_use]
pub fn instr_snapshot_with_tob(bid_raw: i64, ask_raw: i64) -> Vec<u8> {
    let mut b = INSTR0_BIN.to_vec();
    for (ladder, header_field, px) in [
        (0, offset_of!(InstrAccountHeader, best_bid), bid_raw),
        (1, offset_of!(InstrAccountHeader, best_ask), ask_raw),
    ] {
        let level0 = INSTR_HEADER_LEN + ladder * MARKET_DEPTH * 16;
        b[level0..level0 + 8].copy_from_slice(&px.to_le_bytes());
        b[header_field..header_field + 8].copy_from_slice(&px.to_le_bytes());
    }
    b
}

/// The `logs` of `tests/fixtures/<name>.json`.
#[must_use]
pub fn fixture_logs(name: &str) -> Vec<String> {
    let path = format!("{}/tests/fixtures/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("fixture file"))
            .expect("fixture json");
    v["logs"]
        .as_array()
        .expect("logs array")
        .iter()
        .map(|l| l.as_str().expect("log line").to_string())
        .collect()
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let s = &self.b[self.at..self.at + n];
        self.at += n;
        s
    }

    fn byte(&mut self) -> u8 {
        self.take(1)[0]
    }

    fn shortvec(&mut self) -> usize {
        let mut v = 0usize;
        let mut shift = 0;
        loop {
            let b = self.byte();
            v |= usize::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return v;
            }
            shift += 7;
        }
    }
}

/// The recent blockhash a sent transaction was signed against (base58):
/// the 32 bytes after the v0 message's account keys.
#[must_use]
pub fn sent_blockhash(tx_b64: &str) -> String {
    let tx = base64::engine::general_purpose::STANDARD
        .decode(tx_b64)
        .expect("tx base64");
    let mut r = Reader { b: &tx, at: 0 };
    let signatures = r.shortvec();
    r.take(64 * signatures);
    assert_eq!(r.byte(), 0x80, "v0 message prefix");
    r.take(3);
    let keys = r.shortvec();
    r.take(32 * keys);
    bs58::encode(r.take(32)).into_string()
}

/// The instructions of a sent transaction, each as (program, number of
/// accounts, data): a minimal v0 walk (signatures, 0x80, header, shortvec
/// keys, blockhash, instructions). Every program is a static key.
#[must_use]
pub fn sent_instructions(tx_b64: &str) -> Vec<(Pubkey, usize, Vec<u8>)> {
    let tx = base64::engine::general_purpose::STANDARD
        .decode(tx_b64)
        .expect("tx base64");
    let mut r = Reader { b: &tx, at: 0 };
    let signatures = r.shortvec();
    r.take(64 * signatures);
    assert_eq!(r.byte(), 0x80, "v0 message prefix");
    r.take(3);
    let keys: Vec<Pubkey> = (0..r.shortvec())
        .map(|_| Pubkey::new_from_array(r.take(32).try_into().expect("32")))
        .collect();
    r.take(32);
    (0..r.shortvec())
        .map(|_| {
            let program = keys[usize::from(r.byte())];
            let accounts = r.shortvec();
            r.take(accounts);
            let len = r.shortvec();
            (program, accounts, r.take(len).to_vec())
        })
        .collect()
}

/// The `NewSpotOrderData` of a sent transaction: the one Deriverse
/// instruction whose 32-B data begins with tag 12.
#[must_use]
pub fn sent_new_spot_order(tx_b64: &str) -> NewSpotOrderData {
    let program = Pubkey::from_str(PROGRAM_ID).expect("program id");
    let found: Vec<NewSpotOrderData> = sent_instructions(tx_b64)
        .iter()
        .filter(|(p, _, data)| *p == program && data.len() == 32 && data[0] == 12)
        .map(|(_, _, data)| bytemuck::pod_read_unaligned(data))
        .collect();
    assert_eq!(found.len(), 1, "exactly one NewSpotOrder instruction");
    found[0]
}
