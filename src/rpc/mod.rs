//! Solana JSON-RPC transport (spec §2.1): HTTP client + WS subscription
//! client. `SolanaRpc` is the mockable seam — `tx/send.rs`'s expiry test
//! runs against a mock impl, and the execution-client
//! tests (`tests/exec_client.rs`) against `tests/common/mod.rs`'s
//! `ScriptedRpc`.

pub mod auth;
pub mod http;
pub mod ws;

pub use auth::{ApiKey, API_KEY_HEADER};
pub use http::{decode_account_data, DeriverseRpcClient};

use tokio_tungstenite::tungstenite::http::Uri;

pub(crate) const HTTP_SCHEMES: [&str; 2] = ["http", "https"];
pub(crate) const WS_SCHEMES: [&str; 2] = ["ws", "wss"];

/// `<host>[:<port>]` of `url`, an absolute URL of one of `schemes`: the
/// host only, since a URL's user, path and query may hold a credential.
/// `Err` for any other value, naming `field` and nothing of the value: a
/// key given where the URL goes parses as a host name, and the HTTP
/// client's error for a URL it cannot use holds the URL. A value passes as
/// the transports open it: `ws` and `wss` as typed (the websocket library
/// matches them case-sensitively; `Uri` and the HTTP client read `http` and
/// `https` in any case), a port that is a `u16` (any other reads as no
/// port, and the scheme's default is opened), and a host that is not empty.
pub(crate) fn endpoint_host(field: &str, url: &str, schemes: [&str; 2]) -> anyhow::Result<String> {
    let host = || {
        let uri = url.parse::<Uri>().ok()?;
        if !schemes.contains(&uri.scheme_str()?) {
            return None;
        }
        let authority = uri.authority()?;
        let host = authority.host();
        if host.is_empty() {
            return None;
        }
        match authority.port_u16() {
            Some(port) => Some(format!("{host}:{port}")),
            None if authority.as_str().rsplit('@').next() == Some(host) => Some(host.to_string()),
            None => None,
        }
    };
    host().ok_or_else(|| {
        anyhow::anyhow!(
            "{field} is not an absolute {} or {} URL",
            schemes[0],
            schemes[1]
        )
    })
}

/// One `warn` record for a transport built on a plain scheme. `host` is
/// [`endpoint_host`]'s of `url`.
pub(crate) fn warn_plain_scheme(field: &str, url: &str, host: &str) {
    let uri = url.parse::<Uri>().ok();
    if let Some(scheme @ ("http" | "ws")) = uri.as_ref().and_then(Uri::scheme_str) {
        log::warn!(
            "deriverse: {field} is plain {scheme} ({host}): nothing sent or received on it is \
             encrypted or authenticated"
        );
    }
}

/// The most characters of the endpoint's text that an error, a reject
/// reason or a log record carries, an HTTP error body apart (spec §2.1). A
/// node at agave's default keeps under 10 000 bytes of a transaction's logs
/// (`svm-log-collector`, `LOG_MESSAGES_BYTES_LIMIT`).
pub(crate) const ENDPOINT_TEXT_CHARS: usize = 16_384;

/// The endpoint's text as an error, a reject reason or a log record carries
/// it (spec §2.1): `pieces`, each after the first on a line of its own, and
/// every character of theirs that moves or splits a line ([`is_escaped`]) as
/// its escape (`\n`, `\u{1b}`). No more than their first `max` characters: a
/// cut is followed by `… (<size> bytes)`, the size of the whole.
pub(crate) fn endpoint_text<'a>(pieces: impl IntoIterator<Item = &'a str>, max: usize) -> String {
    let (mut out, mut kept, mut size, mut cut) = (String::new(), 0, 0, false);
    for (n, piece) in pieces.into_iter().enumerate() {
        let line = if n == 0 { "" } else { "\n  " };
        size += line.len() + piece.len();
        let ours = line.chars().map(|c| (c, true));
        for (c, ours) in ours.chain(piece.chars().map(|c| (c, false))) {
            if kept == max {
                cut = true;
                break;
            }
            kept += 1;
            if ours || !is_escaped(c) {
                out.push(c);
            } else {
                out.extend(c.escape_default());
            }
        }
    }
    if cut {
        out.push_str(&format!("… ({size} bytes)"));
    }
    out
}

/// A control character, a line or paragraph separator, or a bidirectional
/// format character.
fn is_escaped(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{2028}'
                | '\u{2029}'
                | '\u{61c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// The `error` member of the JSON-RPC reply `v`. A `null` one is none: a
/// gateway can put it beside the `result` of a success.
pub(crate) fn reply_error(v: &serde_json::Value) -> Option<&serde_json::Value> {
    v.get("error").filter(|e| !e.is_null())
}

/// One entry of `getSignatureStatuses`.
#[derive(Clone, Debug)]
pub struct SignatureStatus {
    pub slot: u64,
    pub confirmation_status: String,
    pub err: Option<serde_json::Value>,
}

/// Send-error split (spec §1.6): a definitive RPC error response (preflight
/// or program error; skip_preflight = false) is terminal — reason the node's
/// text ([`endpoint_text`]), `err` the simulation's transaction error (`error.data.err`, as
/// `SignatureStatus.err`) when the node returns one — but one whose `err` is
/// `"BlockhashNotFound"`, or that a cancel leaves to the chain or takes to
/// its other endpoint (`TxSender::submit_leaving_to_chain`), which forwarded
/// nothing and stays Pending; a
/// transport-level failure is UNKNOWN (the tx may have reached the leader)
/// and resolves only via the Pending/expiry path (Invariant 5).
#[derive(Debug)]
pub enum SendError {
    Definitive {
        reason: String,
        err: Option<serde_json::Value>,
    },
    Transport(String),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Definitive { reason, .. } => write!(f, "definitive RPC reject: {reason}"),
            Self::Transport(m) => write!(f, "transport failure (outcome unknown): {m}"),
        }
    }
}
impl std::error::Error for SendError {}

/// A `getTransaction` reply: `(slot, err, log_messages, venue_instructions)`,
/// `err` the transaction's own error (`meta.err`), `None` for one that
/// succeeded; `venue_instructions` the number of its instructions whose
/// program is the venue program, top-level and inner, `None` when the reply
/// holds no inner instructions (`meta.innerInstructions` null; spec §2.1).
pub type TransactionRead = (u64, Option<serde_json::Value>, Vec<String>, Option<u32>);

/// One `getSignaturesForAddress` entry: `(signature, slot, err)`.
pub type SignatureEntry = (String, u64, Option<serde_json::Value>);

#[async_trait::async_trait]
pub trait SolanaRpc: Send + Sync {
    /// `getAccountInfo` with `encoding: base64+zstd` (+ optional dataSlice).
    /// `Ok(None)` = account does not exist. Returns `(slot, bytes)`.
    async fn get_account_info(
        &self,
        pubkey: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Option<(u64, Vec<u8>)>>;
    /// `getProgramAccounts` filtered by a memcmp at offset 0 (base58 of the
    /// 8-byte discriminator: tag u32 LE ++ version u32 LE — NOT the PDA seed
    /// order). Returns `(pubkey_base58, bytes)` per account.
    async fn get_program_accounts(
        &self,
        memcmp_offset0_base58: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Vec<(String, Vec<u8>)>>;
    /// `(blockhash_base58, last_valid_block_height, context_slot)`, the
    /// last the reply's `context.slot`; a reply without one is an `Err`.
    async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)>;
    async fn get_block_height(&self) -> anyhow::Result<u64>;
    /// `getEpochInfo` → `(absolute_slot, block_height)` — one atomic
    /// response, so BOTH readings come from the same answering node. The
    /// expiry proving sequence keys on this pairing: `block_height` is
    /// compared against `last_valid_block_height` (like units), and
    /// `absolute_slot` anchors the slot-to-slot acceptance gate for the
    /// searched status re-check.
    async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)>;
    async fn get_slot(&self) -> anyhow::Result<u64>;
    /// Lamports.
    async fn get_balance(&self, pubkey: &str) -> anyhow::Result<u64>;
    /// `getSignatureStatuses` with `searchTransactionHistory: false` — a
    /// RECENT-STATUS-CACHE read (evicts ~150 blocks past the blockhash's
    /// last valid height). Cheap; the hot confirm poll uses it. `None` from
    /// this read is NEVER proof of absence.
    async fn get_signature_status(
        &self,
        signature: &str,
    ) -> anyhow::Result<Option<SignatureStatus>>;
    /// `getSignatureStatuses` with `searchTransactionHistory: true` — a
    /// LEDGER-backed read that survives cache eviction. Returns the
    /// answering node's `context.slot` alongside the status. More expensive;
    /// used ONLY for the expiry proof-of-absence re-check, never the hot
    /// poll.
    async fn get_signature_status_searched(
        &self,
        signature: &str,
    ) -> anyhow::Result<(u64, Option<SignatureStatus>)>;
    /// `sendTransaction`: a first send (spec §1.6 step 6), base64,
    /// skipPreflight = false at the client's commitment, or skipPreflight =
    /// true alone on a client built to skip it.
    async fn send_transaction(&self, tx_base64: &str) -> Result<String, SendError>;
    /// `sendTransaction` of a transaction already sent (base64,
    /// skipPreflight = true, maxRetries = 0): a resend (spec §1.6 step 7),
    /// whose reply no outcome reads.
    async fn resend_transaction(&self, tx_base64: &str) -> Result<String, SendError>;
    /// `(slot, err, log_messages, venue_instructions)` of a confirmed
    /// transaction, of version 0 or 1 (spec §2.1); `Ok(None)` if the node does not (yet) know the
    /// signature. `meta.logMessages` is null when
    /// the node did not record the transaction's logs (Solana JSON-RPC
    /// `getTransaction`: `logMessages: <array|null>`); it reads as an empty
    /// list, and an executed transaction's recorded logs are never empty
    /// (each top-level instruction logs its `invoke`).
    async fn get_transaction(&self, signature: &str) -> anyhow::Result<Option<TransactionRead>>;
    /// `getMultipleAccounts`: `(context.slot, accounts)`, the accounts in
    /// the order asked and all at that one slot; `None` for an account that
    /// does not exist.
    async fn get_multiple_accounts(
        &self,
        pubkeys: &[String],
    ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)>;
    /// `getSignaturesForAddress`: one page of the address's transactions,
    /// newest first, `limit` entries at the most (spec §2.1).
    async fn get_signatures_for_address(
        &self,
        address: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<SignatureEntry>>;
}
