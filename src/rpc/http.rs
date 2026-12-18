//! JSON-RPC over HTTP via `nautilus_network::http::HttpClient`. Every call
//! POSTs a `{"jsonrpc":"2.0",...}` envelope
//! to the URL the client was built with. A JSON-RPC `error` member on
//! `sendTransaction` maps to `SendError::Definitive` with the RPC error
//! text (spec §1.6) and the simulation's transaction error, and
//! so does a send answered HTTP 401, 403 or 429 (refused before any node
//! saw it); every other transport/HTTP failure maps to
//! `SendError::Transport` (send) or `anyhow` errors (reads). A read answered
//! HTTP 429 is waited out and sent again, a bounded number of times.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use nautilus_network::http::{HttpClient, Method};
use serde_json::{json, Value};

use crate::common::enums::Commitment;
use crate::rpc::{
    endpoint_text, ApiKey, SendError, SignatureEntry, SignatureStatus, SolanaRpc, TransactionRead,
    API_KEY_HEADER, ENDPOINT_TEXT_CHARS,
};

/// The most data a Solana account holds, in bytes:
/// `solana_system_interface::MAX_PERMITTED_DATA_LENGTH` (10 MiB).
const ACCOUNT_DATA_MAX: usize = 10 * 1024 * 1024;

/// Decode an RPC account `data` field: `["<b64>", "base64"]` or
/// `["<b64>", "base64+zstd"]`. `Err` for data longer than
/// [`ACCOUNT_DATA_MAX`]: decompression stops one byte past it, whatever
/// the reply would expand to.
pub fn decode_account_data(data: &Value) -> anyhow::Result<Vec<u8>> {
    let arr = data
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("account data is not an array"))?;
    let (b64, enc) = (
        arr.first().and_then(Value::as_str).unwrap_or_default(),
        arr.get(1).and_then(Value::as_str).unwrap_or("base64"),
    );
    let raw = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| anyhow::anyhow!("account data base64: {e}"))?;
    let bytes = match enc {
        "base64" => raw,
        "base64+zstd" => {
            let mut bytes = Vec::new();
            zstd::stream::read::Decoder::with_buffer(&raw[..])
                .and_then(|decoder| {
                    decoder
                        .take(ACCOUNT_DATA_MAX as u64 + 1)
                        .read_to_end(&mut bytes)
                })
                .map_err(|e| anyhow::anyhow!("zstd: {e}"))?;
            bytes
        }
        other => anyhow::bail!(
            "unsupported account encoding: {}",
            endpoint_text([other], ENDPOINT_TEXT_CHARS)
        ),
    };
    anyhow::ensure!(
        bytes.len() <= ACCOUNT_DATA_MAX,
        "account data is longer than the {ACCOUNT_DATA_MAX} bytes an account holds"
    );
    Ok(bytes)
}

/// Times a read is sent while each answer is HTTP 429.
const RATE_LIMIT_ATTEMPTS: u32 = 3;
/// The wait before a retry when the 429 names none.
const RETRY_AFTER_DEFAULT: Duration = Duration::from_secs(1);
/// The longest wait before a retry, whatever the 429 names.
const RETRY_AFTER_MAX: Duration = Duration::from_secs(5);

/// The response header a 429's wait is read from. The framework's client
/// hands back only the response headers it was built to keep.
const RETRY_AFTER_HEADER: &str = "retry-after";
/// Characters of an HTTP error body carried into an error or a reject
/// reason: a fronted provider's refusal is a page of HTML.
const BODY_EXCERPT_CHARS: usize = 200;

/// `body` as [`endpoint_text`]: whole, or its first [`BODY_EXCERPT_CHARS`]
/// characters and its size.
fn body_excerpt(body: &[u8]) -> String {
    endpoint_text([&*String::from_utf8_lossy(body)], BODY_EXCERPT_CHARS)
}

/// The wait a 429 asks for: `Retry-After` in whole seconds, capped at
/// [`RETRY_AFTER_MAX`]; [`RETRY_AFTER_DEFAULT`] when the header is absent or
/// not a number of seconds (an HTTP date).
fn retry_after(headers: &HashMap<String, String>) -> Duration {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(RETRY_AFTER_HEADER))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map_or(RETRY_AFTER_DEFAULT, |secs| {
            Duration::from_secs(secs).min(RETRY_AFTER_MAX)
        })
}

#[derive(Debug)]
pub struct DeriverseRpcClient {
    rpc_url: String,
    program_id: String,
    commitment: Commitment,
    /// The level of the first send's preflight and of
    /// `get_multiple_accounts_at_event` (spec §2.1).
    event_commitment: Commitment,
    client: HttpClient,
    /// Sent with each request, never held by `client`: its `Debug` prints
    /// the headers it holds.
    api_key: Option<ApiKey>,
    /// `send_transaction` skips preflight (spec §1.6 step 6).
    skip_preflight: bool,
    next_id: AtomicU64,
}

impl DeriverseRpcClient {
    /// `api_key`, when given, authenticates every request by header; the
    /// URL is sent as given. `Err` when `rpc_url` is not an absolute `http`
    /// or `https` URL, and at a `timeout_secs` of 0: the HTTP client ends a
    /// request at `now + timeout`, so every call would fail with a timeout
    /// while its request may still reach the endpoint. `send_transaction`
    /// is preflighted ([`Self::with_skip_preflight`]).
    pub fn new(
        rpc_url: String,
        program_id: String,
        commitment: Commitment,
        timeout_secs: u64,
        api_key: Option<ApiKey>,
    ) -> anyhow::Result<Self> {
        Self::of_field(
            "rpc_url",
            rpc_url,
            program_id,
            commitment,
            timeout_secs,
            api_key,
        )
    }

    /// [`Self::new`] of the URL the config field `field` names: an error
    /// and the plain-scheme `warn` record name `field`.
    pub(crate) fn of_field(
        field: &str,
        rpc_url: String,
        program_id: String,
        commitment: Commitment,
        timeout_secs: u64,
        api_key: Option<ApiKey>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            timeout_secs > 0,
            "http_timeout_secs is 0: every request would time out"
        );
        let host = super::endpoint_host(field, &rpc_url, super::HTTP_SCHEMES)?;
        super::warn_plain_scheme(field, &rpc_url, &host);
        let mut headers = HashMap::new();
        headers.insert("Content-Type".to_string(), "application/json".to_string());
        let kept = vec![RETRY_AFTER_HEADER.to_string()];
        let client = HttpClient::builder()
            .headers(headers)
            .header_keys(kept)
            .timeout_secs(timeout_secs)
            .build()
            .map_err(|e| anyhow::anyhow!("failed to create HTTP client: {e}"))?;
        Ok(Self {
            rpc_url,
            program_id,
            commitment,
            event_commitment: commitment,
            client,
            api_key,
            skip_preflight: false,
            next_id: AtomicU64::new(1),
        })
    }

    /// This client, its `send_transaction` skipping preflight or not (spec
    /// §1.6 step 6).
    #[must_use]
    pub fn with_skip_preflight(mut self, skip_preflight: bool) -> Self {
        self.skip_preflight = skip_preflight;
        self
    }

    /// This client, its first send's preflight and
    /// `get_multiple_accounts_at_event` at `event_commitment` (spec §2.1;
    /// [`Self::new`]: its `commitment`).
    #[must_use]
    pub fn with_event_commitment(mut self, event_commitment: Commitment) -> Self {
        self.event_commitment = event_commitment;
        self
    }

    /// `getMultipleAccounts` of `pubkeys` at `commitment`: `(context.slot,
    /// accounts)`, as [`SolanaRpc::get_multiple_accounts`].
    async fn multiple_accounts(
        &self,
        pubkeys: &[String],
        commitment: Commitment,
    ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
        let cfg = json!({"encoding": "base64+zstd", "commitment": commitment.as_str()});
        let result = self
            .call("getMultipleAccounts", json!([pubkeys, cfg]))
            .await?;
        let slot = result["context"]["slot"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("getMultipleAccounts: no context.slot"))?;
        let values = result["value"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("getMultipleAccounts: non-array value"))?;
        anyhow::ensure!(
            values.len() == pubkeys.len(),
            "getMultipleAccounts: {} accounts answered for {} asked",
            values.len(),
            pubkeys.len()
        );
        let accounts = values
            .iter()
            .map(|value| match value {
                Value::Null => Ok(None),
                value => decode_account_data(&value["data"]).map(Some),
            })
            .collect::<anyhow::Result<_>>()?;
        Ok((slot, accounts))
    }

    /// The number of a `getTransaction` reply's instructions whose program
    /// is `program_id`, top-level and inner, each program read at its
    /// `programIdIndex` in `accountKeys` followed by `meta.loadedAddresses`
    /// `writable` then `readonly` (spec §2.1); `None` when the reply holds
    /// no inner instructions or an index past those keys.
    fn venue_instructions(&self, tx: &Value) -> Option<u32> {
        let loaded = &tx["meta"]["loadedAddresses"];
        let keys: Vec<&str> = [
            &tx["transaction"]["message"]["accountKeys"],
            &loaded["writable"],
            &loaded["readonly"],
        ]
        .into_iter()
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(Value::as_str)
        .collect();
        let inner = tx["meta"]["innerInstructions"].as_array()?;
        let instructions = tx["transaction"]["message"]["instructions"]
            .as_array()?
            .iter()
            .chain(
                inner
                    .iter()
                    .filter_map(|group| group["instructions"].as_array())
                    .flatten(),
            );
        let mut count = 0u32;
        for ix in instructions {
            let at = usize::try_from(ix["programIdIndex"].as_u64()?).ok()?;
            count += u32::from(*keys.get(at)? == self.program_id);
        }
        Some(count)
    }

    /// The headers of one request: the API key, when there is one.
    fn auth_headers(&self) -> Option<HashMap<String, String>> {
        self.api_key
            .as_ref()
            .map(|key| HashMap::from([(API_KEY_HEADER.to_string(), key.expose().to_string())]))
    }

    /// POST one JSON-RPC read; returns the `result` member. A JSON-RPC
    /// `error` member becomes `Err` carrying [`rpc_error_text`]. An
    /// HTTP 429 is waited out ([`retry_after`]) and the read sent again, up
    /// to [`RATE_LIMIT_ATTEMPTS`] sends; the last 429 is an `Err` like any
    /// other HTTP status ≥ 400.
    async fn call(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = serde_json::to_vec(
            &json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}),
        )?;
        let mut attempt = 1;
        let resp = loop {
            let resp = self
                .client
                .request(
                    Method::POST,
                    self.rpc_url.clone(),
                    None,
                    self.auth_headers(),
                    Some(body.clone()),
                    None,
                    None,
                )
                .await
                .map_err(|e| anyhow::anyhow!("rpc {method}: {e}"))?;
            if resp.status.as_u16() != 429 || attempt == RATE_LIMIT_ATTEMPTS {
                break resp;
            }
            let wait = retry_after(&resp.headers);
            log::warn!(
                "deriverse rpc {method}: HTTP 429, attempt {attempt} of {RATE_LIMIT_ATTEMPTS}; \
                 retrying in {} ms",
                wait.as_millis()
            );
            tokio::time::sleep(wait).await;
            attempt += 1;
        };
        let status = resp.status.as_u16();
        anyhow::ensure!(
            status < 400,
            "rpc {method} HTTP {status}: {}",
            body_excerpt(&resp.body)
        );
        let v: Value = serde_json::from_slice(&resp.body)
            .map_err(|e| anyhow::anyhow!("rpc {method} decode: {e}"))?;
        if let Some(err) = v.get("error") {
            anyhow::bail!("{}", rpc_error_text(err));
        }
        v.get("result")
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("rpc {method}: no result member"))
    }

    /// POST one `sendTransaction` of `tx_base64` with `config`, sent once.
    async fn send(&self, tx_base64: &str, config: Value) -> Result<String, SendError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({
            "jsonrpc": "2.0", "id": id, "method": "sendTransaction", "params": [tx_base64, config],
        });
        let resp = self
            .client
            .request(
                Method::POST,
                self.rpc_url.clone(),
                None,
                self.auth_headers(),
                Some(serde_json::to_vec(&body).map_err(|e| SendError::Transport(e.to_string()))?),
                None,
                None,
            )
            .await
            .map_err(|e| SendError::Transport(e.to_string()))?;
        let status = resp.status.as_u16();
        if matches!(status, 401 | 403 | 429) {
            // Refused at the door (credential, rate limit): no node saw the
            // transaction. Definitive, never retried here; the sender reads
            // it as a reject unless its `data.err` is `BlockhashNotFound`
            // (spec §1.6).
            let rpc_error = serde_json::from_slice::<Value>(&resp.body)
                .ok()
                .and_then(|v| v.get("error").cloned());
            return Err(match rpc_error {
                Some(err) => definitive_reject(&err),
                None => SendError::Definitive {
                    reason: format!("HTTP {status}: {}", body_excerpt(&resp.body)),
                    err: None,
                },
            });
        }
        if status >= 500 {
            // Gateway/edge failure — the tx may still have reached the leader.
            return Err(SendError::Transport(format!(
                "HTTP {status}: {}",
                body_excerpt(&resp.body)
            )));
        }
        // A body that is not JSON: under a status that is not 2xx (a page
        // at a wrong path), the status and the body; the outcome is unknown
        // either way.
        let v: Value = serde_json::from_slice(&resp.body).map_err(|e| {
            SendError::Transport(if (200..300).contains(&status) {
                format!("decode: {e}")
            } else {
                format!("HTTP {status}: {}", body_excerpt(&resp.body))
            })
        })?;
        if let Some(err) = v.get("error") {
            return Err(definitive_reject(err));
        }
        // The signature, which the sender repeats in an error when it is
        // not the transaction's.
        v.get("result")
            .and_then(Value::as_str)
            .map(|signature| endpoint_text([signature], ENDPOINT_TEXT_CHARS))
            .ok_or_else(|| SendError::Transport("sendTransaction: no result signature".into()))
    }
}

/// A JSON-RPC `error` member's `message`, or the member itself as JSON when
/// it holds none.
fn rpc_error_message(err: &Value) -> Cow<'_, str> {
    err.get("message")
        .and_then(Value::as_str)
        .map_or_else(|| Cow::Owned(err.to_string()), Cow::Borrowed)
}

/// A JSON-RPC `error` member as [`endpoint_text`]: its message (spec §1.6).
fn rpc_error_text(err: &Value) -> String {
    endpoint_text([&*rpc_error_message(err)], ENDPOINT_TEXT_CHARS)
}

/// A `sendTransaction` JSON-RPC `error` member: the node's definitive
/// answer (preflight/program error under skip_preflight = false). The
/// simulation logs (`error.data.logs`) carry the program's own formatted
/// message (e.g. the InvalidPrice acceptable range) — each follows the
/// message on a line of its own, the whole one [`endpoint_text`];
/// `error.data.err` is the simulation's transaction error.
#[must_use]
pub fn definitive_reject(err: &Value) -> SendError {
    let message = rpc_error_message(err);
    let logs = err["data"]["logs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str);
    let tx_err = &err["data"]["err"];
    SendError::Definitive {
        reason: endpoint_text(std::iter::once(&*message).chain(logs), ENDPOINT_TEXT_CHARS),
        err: (!tx_err.is_null()).then(|| tx_err.clone()),
    }
}

fn data_slice_json(ds: Option<(u64, u64)>) -> Value {
    ds.map_or(
        Value::Null,
        |(offset, length)| json!({"offset": offset, "length": length}),
    )
}

/// `getSignatureStatuses` params. `search_transaction_history = false` is
/// the recent-status-cache read (hot poll); `true` is the ledger-backed
/// read the expiry proof-of-absence requires (the cache evicts ~150 blocks
/// past the blockhash's last valid height — a cache-backed `None` is never
/// proof).
fn signature_status_params(signature: &str, search_transaction_history: bool) -> Value {
    json!([[signature], {"searchTransactionHistory": search_transaction_history}])
}

/// One row of a `getSignatureStatuses` response `value` array.
fn parse_signature_status(result: &Value) -> Option<SignatureStatus> {
    match &result["value"][0] {
        Value::Null => None,
        s => Some(SignatureStatus {
            slot: s["slot"].as_u64().unwrap_or_default(),
            confirmation_status: s["confirmationStatus"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            err: (!s["err"].is_null()).then(|| s["err"].clone()),
        }),
    }
}

#[async_trait::async_trait]
impl SolanaRpc for DeriverseRpcClient {
    async fn get_account_info(
        &self,
        pubkey: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
        let mut cfg = json!({"encoding": "base64+zstd", "commitment": self.commitment.as_str()});
        if data_slice.is_some() {
            cfg["dataSlice"] = data_slice_json(data_slice);
        }
        let result = self.call("getAccountInfo", json!([pubkey, cfg])).await?;
        let slot = result["context"]["slot"].as_u64().unwrap_or_default();
        match &result["value"] {
            Value::Null => Ok(None),
            value => Ok(Some((slot, decode_account_data(&value["data"])?))),
        }
    }

    async fn get_program_accounts(
        &self,
        memcmp_offset0_base58: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
        let mut cfg = json!({
            "encoding": "base64",
            "commitment": self.commitment.as_str(),
            "filters": [{"memcmp": {"offset": 0, "bytes": memcmp_offset0_base58, "encoding": "base58"}}],
        });
        if data_slice.is_some() {
            cfg["dataSlice"] = data_slice_json(data_slice);
        }
        let result = self
            .call("getProgramAccounts", json!([self.program_id, cfg]))
            .await?;
        let rows = result
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("getProgramAccounts: non-array result"))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let pubkey = row["pubkey"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("getProgramAccounts: missing pubkey"))?
                .to_string();
            out.push((pubkey, decode_account_data(&row["account"]["data"])?));
        }
        Ok(out)
    }

    async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
        let result = self
            .call(
                "getLatestBlockhash",
                json!([{"commitment": self.commitment.as_str()}]),
            )
            .await?;
        let v = &result["value"];
        Ok((
            v["blockhash"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("no blockhash"))?
                .to_string(),
            v["lastValidBlockHeight"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("no lastValidBlockHeight"))?,
            result["context"]["slot"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("getLatestBlockhash: no context.slot"))?,
        ))
    }

    async fn get_block_height(&self) -> anyhow::Result<u64> {
        self.call(
            "getBlockHeight",
            json!([{"commitment": self.commitment.as_str()}]),
        )
        .await?
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("getBlockHeight: non-numeric"))
    }

    async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
        let result = self
            .call(
                "getEpochInfo",
                json!([{"commitment": self.commitment.as_str()}]),
            )
            .await?;
        let absolute_slot = result["absoluteSlot"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("getEpochInfo: no absoluteSlot"))?;
        let block_height = result["blockHeight"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("getEpochInfo: no blockHeight"))?;
        Ok((absolute_slot, block_height))
    }

    async fn get_slot(&self) -> anyhow::Result<u64> {
        self.call("getSlot", json!([{"commitment": self.commitment.as_str()}]))
            .await?
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("getSlot: non-numeric"))
    }

    async fn get_balance(&self, pubkey: &str) -> anyhow::Result<u64> {
        let result = self
            .call(
                "getBalance",
                json!([pubkey, {"commitment": self.commitment.as_str()}]),
            )
            .await?;
        result["value"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("getBalance: non-numeric"))
    }

    async fn get_signature_status(
        &self,
        signature: &str,
    ) -> anyhow::Result<Option<SignatureStatus>> {
        let result = self
            .call(
                "getSignatureStatuses",
                signature_status_params(signature, false),
            )
            .await?;
        Ok(parse_signature_status(&result))
    }

    async fn get_signature_status_searched(
        &self,
        signature: &str,
    ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
        let result = self
            .call(
                "getSignatureStatuses",
                signature_status_params(signature, true),
            )
            .await?;
        // Answering node's slot at response time; a missing context reads 0,
        // which the expiry gate treats as "node position unknown ⇒ no proof".
        let context_slot = result["context"]["slot"].as_u64().unwrap_or_default();
        Ok((context_slot, parse_signature_status(&result)))
    }

    async fn send_transaction(&self, tx_base64: &str) -> Result<String, SendError> {
        let config = if self.skip_preflight {
            json!({"encoding": "base64", "skipPreflight": true})
        } else {
            json!({
                "encoding": "base64",
                "skipPreflight": false,
                "preflightCommitment": self.event_commitment.as_str(),
            })
        };
        self.send(tx_base64, config).await
    }

    async fn resend_transaction(&self, tx_base64: &str) -> Result<String, SendError> {
        self.send(
            tx_base64,
            json!({"encoding": "base64", "skipPreflight": true, "maxRetries": 0}),
        )
        .await
    }

    async fn get_transaction(&self, signature: &str) -> anyhow::Result<Option<TransactionRead>> {
        let result = self
            .call(
                "getTransaction",
                json!([signature, {
                    "encoding": "json",
                    "commitment": self.commitment.as_str(),
                    "maxSupportedTransactionVersion": 1,
                }]),
            )
            .await?;
        match &result {
            Value::Null => Ok(None),
            tx => {
                let slot = tx["slot"].as_u64().unwrap_or_default();
                let err = Some(&tx["meta"]["err"]).filter(|e| !e.is_null()).cloned();
                let logs = tx["meta"]["logMessages"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .map(|line| endpoint_text([line], ENDPOINT_TEXT_CHARS))
                            .collect()
                    })
                    .unwrap_or_default();
                Ok(Some((slot, err, logs, self.venue_instructions(tx))))
            }
        }
    }

    async fn get_multiple_accounts(
        &self,
        pubkeys: &[String],
    ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
        self.multiple_accounts(pubkeys, self.commitment).await
    }

    async fn get_multiple_accounts_at_event(
        &self,
        pubkeys: &[String],
    ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
        self.multiple_accounts(pubkeys, self.event_commitment).await
    }

    async fn get_signatures_for_address(
        &self,
        address: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<SignatureEntry>> {
        let cfg = json!({"limit": limit, "commitment": self.commitment.as_str()});
        let result = self
            .call("getSignaturesForAddress", json!([address, cfg]))
            .await?;
        result
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("getSignaturesForAddress: non-array result"))?
            .iter()
            .map(|row| {
                let signature = row["signature"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("getSignaturesForAddress: missing signature"))?;
                let slot = row["slot"]
                    .as_u64()
                    .ok_or_else(|| anyhow::anyhow!("getSignaturesForAddress: missing slot"))?;
                let err = Some(&row["err"]).filter(|e| !e.is_null()).cloned();
                Ok((endpoint_text([signature], ENDPOINT_TEXT_CHARS), slot, err))
            })
            .collect()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn decodes_plain_base64_account_data() {
        let payload = b"hello-solana".to_vec();
        let v = json!([
            base64::engine::general_purpose::STANDARD.encode(&payload),
            "base64"
        ]);
        assert_eq!(decode_account_data(&v).unwrap(), payload);
    }

    #[test]
    fn decodes_zstd_account_data() {
        let payload = vec![7u8; 4096];
        let compressed = zstd::stream::encode_all(&payload[..], 0).unwrap();
        let v = json!([
            base64::engine::general_purpose::STANDARD.encode(&compressed),
            "base64+zstd"
        ]);
        assert_eq!(decode_account_data(&v).unwrap(), payload);
    }

    #[test]
    fn rejects_unknown_encoding_and_bad_base64() {
        assert!(decode_account_data(&json!(["aGk=", "base58"])).is_err());
        assert!(decode_account_data(&json!(["%%%", "base64"])).is_err());
        assert!(decode_account_data(&json!("not-an-array")).is_err());
    }

    /// The encoding is read from the reply, and its name went into the
    /// error as sent: into a MARKET order's reject reason and the
    /// websocket's decode error record.
    #[test]
    fn the_name_of_an_encoding_it_does_not_read_is_carried_as_endpoint_text() {
        let name = format!("base58\u{1b}[2J\n{}", "x".repeat(1_000_000));
        let error = decode_account_data(&json!(["aGk=", name])).expect_err("no such encoding");
        let text = error.to_string();
        assert!(
            text.starts_with(r"unsupported account encoding: base58\u{1b}[2J\nxxx"),
            "the error's start"
        );
        assert!(text.len() < 20_000, "{} bytes of error", text.len());
        assert!(text.ends_with(" bytes)"), "no size at the cut");
    }

    /// The error repeated the value, and a reply's `data` is as large as
    /// the transport lets a reply be.
    #[test]
    fn a_data_value_that_is_no_array_is_not_repeated_in_the_error() {
        let error = decode_account_data(&json!("not-an-array")).expect_err("no array");
        assert_eq!(error.to_string(), "account data is not an array");
    }

    /// `len` zero bytes as an account's `data` in `encoding`.
    fn zeros(len: u64, encoding: &str) -> Value {
        let bytes = match encoding {
            "base64+zstd" => zstd::stream::encode_all(std::io::repeat(0).take(len), 0).unwrap(),
            _ => vec![0; usize::try_from(len).unwrap()],
        };
        json!([
            base64::engine::general_purpose::STANDARD.encode(bytes),
            encoding
        ])
    }

    /// A Solana account holds 10 MiB of data at the most.
    #[test]
    fn account_data_past_what_an_account_holds_is_a_decode_error() {
        const ACCOUNT_MOST: u64 = 10 * 1024 * 1024;
        for encoding in ["base64", "base64+zstd"] {
            let held = decode_account_data(&zeros(ACCOUNT_MOST, encoding))
                .unwrap_or_else(|e| panic!("{encoding}, an account's most: {e}"));
            assert_eq!(held.len() as u64, ACCOUNT_MOST, "{encoding}");
            let error = decode_account_data(&zeros(ACCOUNT_MOST + 1, encoding))
                .expect_err("one byte more than an account holds");
            assert_eq!(
                error.to_string(),
                "account data is longer than the 10485760 bytes an account holds",
                "{encoding}"
            );
        }
    }

    /// A `base64+zstd` reply was decompressed whole, whatever it expanded
    /// to. The read stops one byte past the bound: here the stream is
    /// corrupt after twice the bound, and a read that went on to its end
    /// would report the corruption and not the length.
    #[test]
    fn decompression_stops_one_byte_past_the_bound() {
        const ACCOUNT_MOST: u64 = 10 * 1024 * 1024;
        let mut stream =
            zstd::stream::encode_all(std::io::repeat(0).take(2 * ACCOUNT_MOST), 0).unwrap();
        stream.extend_from_slice(b"no zstd frame");
        assert!(
            zstd::stream::decode_all(&stream[..]).is_err(),
            "the stream decompresses to its end"
        );
        let text = base64::engine::general_purpose::STANDARD.encode(&stream);
        assert!(
            text.len() < 16 * 1024,
            "{} characters on the wire",
            text.len()
        );
        let error = decode_account_data(&json!([text, "base64+zstd"])).expect_err("past the bound");
        assert_eq!(
            error.to_string(),
            "account data is longer than the 10485760 bytes an account holds"
        );
    }

    #[test]
    fn rpc_error_text_is_verbatim() {
        let err = json!({"code": -32002, "message": "Transaction simulation failed: Blockhash not found"});
        assert_eq!(
            rpc_error_text(&err),
            "Transaction simulation failed: Blockhash not found"
        );
    }

    /// Endpoint text went into errors, reject reasons and log records as
    /// sent: a line break in it started a log line, an escape sequence
    /// drove the terminal.
    #[test]
    fn a_control_character_in_an_error_message_is_escaped() {
        let err = json!({"code": -32002, "message": "one\ntwo \u{1b}[31mred \u{9b}2J\u{7f}"});
        assert_eq!(
            rpc_error_text(&err),
            r"one\ntwo \u{1b}[31mred \u{9b}2J\u{7f}"
        );
    }

    #[test]
    fn an_error_message_past_the_bound_is_cut_and_names_its_size() {
        let text = rpc_error_text(&json!({"message": "x".repeat(1_000_000)}));
        assert!(text.len() < 20_000, "{} bytes of text", text.len());
        assert!(text.ends_with("x… (1000000 bytes)"), "no size at the cut");
    }

    #[test]
    fn a_reject_reason_escapes_each_log_line_and_keeps_its_own_line_breaks() {
        let err = json!({"message": "m", "data": {"logs": ["a\nb", "c\u{1b}"]}});
        let SendError::Definitive { reason, .. } = definitive_reject(&err) else {
            panic!("expected Definitive");
        };
        assert_eq!(reason, "m\n  a\\nb\n  c\\u{1b}");
    }

    /// The logs of a reply are as many lines as the transport lets a reply
    /// hold.
    #[test]
    fn a_reject_reason_past_the_bound_is_cut_and_names_its_size() {
        let logs: Vec<String> = (0..200_000)
            .map(|i| format!("Program log: line {i}"))
            .collect();
        let size = 1 + logs.iter().map(|l| 3 + l.len()).sum::<usize>();
        let err = json!({"message": "m", "data": {"logs": logs}});
        let SendError::Definitive { reason, .. } = definitive_reject(&err) else {
            panic!("expected Definitive");
        };
        assert!(reason.len() < 20_000, "{} bytes of reason", reason.len());
        assert!(
            reason.starts_with("m\n  Program log: line 0\n  Program log: line 1\n"),
            "the reason's start"
        );
        assert!(
            reason.ends_with(&format!("… ({size} bytes)")),
            "no size at the cut"
        );
    }

    /// The live rung-A preflight reject: the reason is the message plus the
    /// simulation logs, `err` the structured `data.err`.
    #[test]
    fn definitive_reject_carries_the_simulation_error() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/send_reject_o3yEiKuD.json"
        ))
        .unwrap();
        let SendError::Definitive { reason, err } = definitive_reject(&fixture["error"]) else {
            panic!("expected Definitive");
        };
        assert_eq!(err, Some(json!({"InstructionError": [2, {"Custom": 210}]})));
        assert!(
            reason.starts_with(
                "Transaction simulation failed: Error processing Instruction 2: \
                 custom program error: 0xd2\n  Program ComputeBudget"
            ),
            "{reason}"
        );
        assert!(
            reason.ends_with("failed: custom program error: 0xd2"),
            "{reason}"
        );
        let SendError::Definitive { err, .. } =
            definitive_reject(&json!({"code": -32002, "message": "Blockhash not found"}))
        else {
            panic!("expected Definitive");
        };
        assert_eq!(err, None);
    }

    /// The expiry proving re-check MUST be the
    /// ledger-backed read — searchTransactionHistory: true — while the hot
    /// poll stays on the cheap cache read.
    #[test]
    fn proving_read_sends_search_transaction_history_true() {
        let searched = signature_status_params("sigA", true);
        assert_eq!(searched[1]["searchTransactionHistory"], json!(true));
        assert_eq!(searched[0], json!(["sigA"]));
        let cached = signature_status_params("sigA", false);
        assert_eq!(cached[1]["searchTransactionHistory"], json!(false));
    }

    /// Minimal loopback HTTP/1.1 responder (hermetic — no external hosts):
    /// serves one canned JSON-RPC body per connection, capturing each
    /// request's body and its head (lower-cased) for wire assertions. The
    /// execution client's tests use it too.
    pub(crate) async fn spawn_capture_server(
        responses: Vec<String>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    ) {
        spawn_reply_server(responses.into_iter().map(Reply::ok).collect()).await
    }

    /// One scripted HTTP reply: its status line, extra header lines and body.
    struct Reply {
        status: &'static str,
        headers: &'static [&'static str],
        body: String,
    }

    impl Reply {
        fn ok(body: String) -> Self {
            Self {
                status: "200 OK",
                headers: &[],
                body,
            }
        }

        /// A 429 whose body is not JSON, as a gateway's rate limiter sends.
        fn too_many_requests(headers: &'static [&'static str]) -> Self {
            Self {
                status: "429 Too Many Requests",
                headers,
                body: "rate limit exceeded".to_string(),
            }
        }
    }

    /// `spawn_capture_server` with each connection's reply scripted in
    /// full; a request beyond the script finds no listener.
    async fn spawn_reply_server(
        responses: Vec<Reply>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    ) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bodies = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = std::sync::Arc::clone(&bodies);
        let heads = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured_heads = std::sync::Arc::clone(&heads);
        tokio::spawn(async move {
            for reply in responses {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let body = loop {
                    let Ok(n) = sock.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..pos]).to_ascii_lowercase();
                        captured_heads.lock().unwrap().push(head.clone());
                        let content_length: usize = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        let mut b = buf[pos + 4..].to_vec();
                        while b.len() < content_length {
                            let Ok(n) = sock.read(&mut tmp).await else {
                                return;
                            };
                            if n == 0 {
                                break;
                            }
                            b.extend_from_slice(&tmp[..n]);
                        }
                        break String::from_utf8_lossy(&b[..content_length]).to_string();
                    }
                };
                captured.lock().unwrap().push(body);
                let extra: String = reply.headers.iter().map(|h| format!("{h}\r\n")).collect();
                let resp = format!(
                    "HTTP/1.1 {}\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                    reply.status,
                    reply.body.len(),
                    reply.body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), bodies, heads)
    }

    const SLOT_REPLY: &str = r#"{"jsonrpc":"2.0","id":1,"result":361000500}"#;

    /// The lines of a captured request head (lower-cased by the server).
    fn has_line(head: &str, line: &str) -> bool {
        head.lines().any(|l| l.trim() == line)
    }

    #[tokio::test]
    async fn the_api_key_is_sent_as_a_header_and_the_url_is_untouched() {
        let (url, _bodies, heads) = spawn_capture_server(vec![SLOT_REPLY.to_string()]).await;
        let client = DeriverseRpcClient::new(
            url,
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            ApiKey::from_content("k-3f9a-secret"),
        )
        .unwrap();
        assert_eq!(client.get_slot().await.unwrap(), 361_000_500);
        let heads = heads.lock().unwrap();
        assert!(has_line(&heads[0], "post / http/1.1"), "{}", heads[0]);
        assert!(
            has_line(&heads[0], "x-api-key: k-3f9a-secret"),
            "{}",
            heads[0]
        );
    }

    #[tokio::test]
    async fn without_an_api_key_no_such_header_is_sent() {
        let (url, _bodies, heads) = spawn_capture_server(vec![SLOT_REPLY.to_string()]).await;
        let client = DeriverseRpcClient::new(
            url,
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            None,
        )
        .unwrap();
        assert_eq!(client.get_slot().await.unwrap(), 361_000_500);
        let heads = heads.lock().unwrap();
        assert!(!heads[0].contains("x-api-key"), "{}", heads[0]);
    }

    /// Spec Invariant 10: the header goes to `rpc_url`'s origin only.
    #[tokio::test]
    async fn a_redirect_to_another_origin_ends_the_call_and_sends_nothing_there() {
        let (other, _bodies, other_heads) =
            spawn_capture_server(vec![SLOT_REPLY.to_string()]).await;
        // A `Reply`'s header lines are static; the other origin's port is
        // known only here.
        let location: &'static str = Box::leak(format!("Location: {other}/").into_boxed_str());
        let (url, _bodies, heads) = spawn_reply_server(vec![Reply {
            status: "307 Temporary Redirect",
            headers: Box::leak(Box::new([location])),
            body: String::new(),
        }])
        .await;
        let client = DeriverseRpcClient::new(
            url,
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            ApiKey::from_content("k-3f9a-secret"),
        )
        .unwrap();
        let answer = client.get_slot().await;
        let other_heads = other_heads.lock().unwrap();
        assert!(
            other_heads.is_empty(),
            "sent to the other origin: {other_heads:?}"
        );
        let err = answer.unwrap_err().to_string();
        assert!(err.contains("cross-origin redirect"), "{err}");
        assert!(has_line(
            &heads.lock().unwrap()[0],
            "x-api-key: k-3f9a-secret"
        ));
    }

    #[test]
    fn rpc_client_debug_never_shows_the_api_key() {
        let client = DeriverseRpcClient::new(
            "http://127.0.0.1:9".to_string(),
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            ApiKey::from_content("k-3f9a-secret"),
        )
        .unwrap();
        let shown = format!("{client:?}");
        assert!(!shown.contains("3f9a"), "{shown}");
    }

    fn plain_client(url: String) -> DeriverseRpcClient {
        DeriverseRpcClient::new(
            url,
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            None,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_read_answered_429_waits_retry_after_then_is_answered() {
        // 2 s: not the wait a 429 without the header gets.
        assert_ne!(Duration::from_secs(2), RETRY_AFTER_DEFAULT);
        let (url, _bodies, heads) = spawn_reply_server(vec![
            Reply::too_many_requests(&["Retry-After: 2"]),
            Reply::ok(SLOT_REPLY.to_string()),
        ])
        .await;
        let began = std::time::Instant::now();
        assert_eq!(plain_client(url).get_slot().await.unwrap(), 361_000_500);
        let waited = began.elapsed();
        assert_eq!(heads.lock().unwrap().len(), 2, "one retry");
        assert!(
            waited >= std::time::Duration::from_millis(1_950),
            "waited {waited:?}, Retry-After was 2 s"
        );
    }

    /// A fronted provider's refusal: a page of HTML, not a line of text.
    fn html_page() -> String {
        format!("<html>{}TAIL</html>", "x".repeat(10_000))
    }

    /// The text holds the page's start and its size, and not the page.
    fn assert_bounded(text: &str, status: u16) {
        let shown: String = text.chars().take(120).collect();
        assert!(
            text.contains(&format!("HTTP {status}: <html>xxx")),
            "{shown}"
        );
        assert!(text.len() < 400, "{} bytes of text: {shown}", text.len());
        assert!(!text.contains("TAIL"), "the body's end is in the text");
        let size = format!("{} bytes", html_page().len());
        assert!(text.contains(&size), "no \"{size}\": {shown}");
    }

    #[tokio::test]
    async fn a_refused_send_carries_an_excerpt_of_the_body() {
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply {
            status: "403 Forbidden",
            headers: &[],
            body: html_page(),
        }])
        .await;
        let err = plain_client(url)
            .send_transaction("AQID")
            .await
            .expect_err("refused");
        let SendError::Definitive { reason, .. } = err else {
            panic!("expected Definitive, got {err}");
        };
        assert_bounded(&reason, 403);
    }

    #[tokio::test]
    async fn the_control_characters_of_an_error_body_are_escaped() {
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply {
            status: "403 Forbidden",
            headers: &[],
            body: "denied\u{1b}[2J\r\nlater".to_string(),
        }])
        .await;
        let err = plain_client(url)
            .send_transaction("AQID")
            .await
            .expect_err("refused");
        let SendError::Definitive { reason, .. } = err else {
            panic!("expected Definitive, got {err}");
        };
        assert_eq!(reason, r"HTTP 403: denied\u{1b}[2J\r\nlater");
    }

    /// The tools print a transaction's log lines as they come.
    #[tokio::test]
    async fn the_log_lines_of_a_transaction_are_carried_as_endpoint_text() {
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": {
            "slot": 7,
            "meta": {"logMessages": ["Program log: ok", "Program log: \u{1b}[2J\nforged"]},
        }})
        .to_string();
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply::ok(body)]).await;
        let (slot, err, logs, _) = plain_client(url)
            .get_transaction("sig")
            .await
            .expect("a reply")
            .expect("a transaction");
        assert_eq!(slot, 7);
        assert_eq!(err, None);
        assert_eq!(logs, ["Program log: ok", r"Program log: \u{1b}[2J\nforged"]);
    }

    /// Spec §2.1: `getTransaction` asks for version 1, so a reply that holds
    /// a version-1 transaction is read like any other; a failed
    /// transaction's own error comes with it.
    #[tokio::test]
    async fn a_version_1_transaction_is_asked_for_and_read_with_its_error() {
        let on_chain = json!({"InstructionError": [2, {"Custom": 175}]});
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": {
            "slot": 9,
            "version": 1,
            "meta": {"err": on_chain, "logMessages": ["Program log: failed"]},
        }})
        .to_string();
        let ok = json!({"jsonrpc": "2.0", "id": 2, "result": {
            "slot": 10,
            "version": 1,
            "meta": {"err": null, "logMessages": null},
        }})
        .to_string();
        let (url, bodies, _heads) = spawn_reply_server(vec![Reply::ok(body), Reply::ok(ok)]).await;
        let client = plain_client(url);
        let failed = client.get_transaction("sig").await.expect("a reply");
        assert_eq!(
            failed,
            Some((
                9,
                Some(on_chain),
                vec!["Program log: failed".to_string()],
                None
            ))
        );
        let landed = client.get_transaction("sig").await.expect("a reply");
        assert_eq!(landed, Some((10, None, Vec::new(), None)));
        let asked: Value = serde_json::from_str(&bodies.lock().unwrap()[0]).expect("a request");
        assert_eq!(asked["method"], "getTransaction");
        assert_eq!(asked["params"][1]["maxSupportedTransactionVersion"], 1);
    }

    /// Spec §2.1: `venue_instructions` counts the transaction's instructions
    /// of the venue program, top-level and inner, each program read at its
    /// `programIdIndex` in `accountKeys` followed by `meta.loadedAddresses`;
    /// none when the reply holds no inner instructions. Mainnet replies,
    /// unmodified: a submit of ours (one, top-level), one top-level under
    /// three lookup tables, two routes whose venue program id is loaded
    /// through a lookup table (one, inner), and a route of 2026-12-09 whose
    /// logs are cut (two, inner).
    #[tokio::test]
    async fn the_venue_instructions_of_a_transaction_are_counted() {
        let cases = [
            ("5L2ZVmHMp8UjoL6DB8MqdRdkywiZMpRaDcZ9s3D5WPStaf2w6rkrkgybjEnspq9tXKHuBJM42o6BUVCESNz2pGUD", 1),
            ("3HbD8CUKCXv7TsDZBrhdg3AwhvNj98PnVrknVfu6obrnX5FgNKr161UCmRErxBhdphAEAiXMPtsnXvqxemy27LNT", 1),
            ("25upGYE46KDdpYrh7ERuujeo1pkysBkcCnrkTCyUiU56XfJVaYF6VCGEz1z27XVuAQbCikAQVxJXczLMB2jCUPM3", 1),
            ("3KhTCfk6e6ozXcPHqEvjjoU88eopFPECEF8uD1B6ntfwq9iyD7qo6m8ThqjE71roDeD2WW5nsPb2K4gLpBPWFbj1", 1),
            ("2vEEPXtx13x7NRPVQ1GPLJAztpE92fYFASTTaAE35J55f93q1DUWoFRsFRcDmXTmNS4bsfg4XRJEFV1Tzo1M9zRL", 2),
        ];
        let fixture = |signature: &str| {
            let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mainnet_tx");
            std::fs::read_to_string(format!("{dir}/{signature}.json")).expect("fixture")
        };
        let mut replies: Vec<Reply> = cases.iter().map(|(s, _)| Reply::ok(fixture(s))).collect();
        let program = crate::common::consts::PROGRAM_ID;
        replies.push(Reply::ok(
            json!({"jsonrpc": "2.0", "id": 6, "result": {
                "slot": 11,
                "transaction": {"message": {
                    "accountKeys": [program],
                    "instructions": [{"programIdIndex": 0, "accounts": [], "data": ""}],
                }},
                "meta": {"err": null, "logMessages": [], "innerInstructions": null},
            }})
            .to_string(),
        ));
        let (url, _bodies, _heads) = spawn_reply_server(replies).await;
        let client = plain_client(url);
        for (signature, count) in cases {
            let read = client.get_transaction(signature).await.expect("a reply");
            let (_, err, _, venue_instructions) = read.expect("a transaction");
            assert_eq!(
                (err, venue_instructions),
                (None, Some(count)),
                "{signature}"
            );
        }
        let read = client.get_transaction("no-inner").await.expect("a reply");
        assert_eq!(read.expect("a transaction").3, None);
    }

    /// The order-state read (spec §1.8): the accounts of one
    /// `getMultipleAccounts` reply, in the order asked, at its one slot. The
    /// reply is mainnet's for instrument 0's five accounts.
    #[tokio::test]
    async fn multiple_accounts_are_read_in_order_at_the_reply_s_slot() {
        let reply = include_str!("../../tests/fixtures/spot_orders_instr0.json").to_string();
        let (url, bodies, _heads) = spawn_reply_server(vec![Reply::ok(reply)]).await;
        let keys: Vec<String> = ["a", "b", "c", "d", "e"].map(String::from).to_vec();
        let (slot, accounts) = plain_client(url)
            .get_multiple_accounts(&keys)
            .await
            .expect("a reply");
        assert_eq!(slot, 477_960_030);
        let sizes: Vec<usize> = accounts
            .iter()
            .map(|a| a.as_ref().expect("an account").len())
            .collect();
        assert_eq!(sizes, [2344, 728, 1816, 1880, 2264]);
        let asked: Value = serde_json::from_str(&bodies.lock().unwrap()[0]).expect("a request");
        assert_eq!(asked["method"], "getMultipleAccounts");
        assert_eq!(asked["params"][0], json!(keys));
        assert_eq!(asked["params"][1]["commitment"], "confirmed");
    }

    /// An account that does not exist is `None` in its place; a reply with
    /// another count of accounts than asked, or with no slot, is an error.
    #[tokio::test]
    async fn multiple_accounts_keep_a_missing_one_in_its_place() {
        let reply = |value: Value, context: Value| {
            Reply::ok(
                json!({"jsonrpc": "2.0", "id": 1, "result": {"context": context, "value": value}})
                    .to_string(),
            )
        };
        let account = json!({"data": ["AQID", "base64"]});
        let (url, _bodies, _heads) = spawn_reply_server(vec![
            reply(json!([null, account]), json!({"slot": 5})),
            reply(json!([account]), json!({"slot": 5})),
            reply(json!([null, account]), json!({})),
        ])
        .await;
        let client = plain_client(url);
        let keys: Vec<String> = ["a", "b"].map(String::from).to_vec();
        assert_eq!(
            client.get_multiple_accounts(&keys).await.expect("a reply"),
            (5, vec![None, Some(vec![1, 2, 3])])
        );
        let err = client.get_multiple_accounts(&keys).await.unwrap_err();
        assert!(
            err.to_string().contains("1 accounts answered for 2 asked"),
            "{err}"
        );
        let err = client.get_multiple_accounts(&keys).await.unwrap_err();
        assert!(err.to_string().contains("no context.slot"), "{err}");
    }

    /// One page, newest first, as the endpoint orders it; a signature is
    /// endpoint text.
    #[tokio::test]
    async fn the_signatures_of_an_address_are_one_page_of_signature_slot_and_error() {
        let on_chain = json!({"InstructionError": [2, {"Custom": 210}]});
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": [
            {"signature": "sigB", "slot": 12, "err": null, "memo": null, "blockTime": 1},
            {"signature": "sig\u{1b}A", "slot": 11, "err": on_chain},
        ]})
        .to_string();
        let (url, bodies, _heads) = spawn_reply_server(vec![Reply::ok(body)]).await;
        let page = plain_client(url)
            .get_signatures_for_address("instr", 1_000)
            .await
            .expect("a reply");
        assert_eq!(
            page,
            [
                ("sigB".to_string(), 12, None),
                (r"sig\u{1b}A".to_string(), 11, Some(on_chain)),
            ]
        );
        let asked: Value = serde_json::from_str(&bodies.lock().unwrap()[0]).expect("a request");
        assert_eq!(asked["method"], "getSignaturesForAddress");
        assert_eq!(asked["params"][0], "instr");
        assert_eq!(asked["params"][1]["limit"], 1_000);
        assert!(asked["params"][1].get("before").is_none());
    }

    /// A send's `result` is the transaction's signature, and the sender
    /// repeats one that is not in its error.
    #[tokio::test]
    async fn the_result_of_a_send_is_carried_as_endpoint_text() {
        let result = format!("\u{1b}[31m{}", "x".repeat(100_000));
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string();
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply::ok(body)]).await;
        let signature = plain_client(url)
            .send_transaction("AQID")
            .await
            .expect("a result");
        assert!(
            signature.starts_with(r"\u{1b}[31mxxx"),
            "the result's start"
        );
        assert!(signature.len() < 20_000, "{} bytes", signature.len());
    }

    #[tokio::test]
    async fn a_send_answered_5xx_carries_an_excerpt_of_the_body() {
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply {
            status: "502 Bad Gateway",
            headers: &[],
            body: html_page(),
        }])
        .await;
        let err = plain_client(url)
            .send_transaction("AQID")
            .await
            .expect_err("gateway");
        let SendError::Transport(text) = err else {
            panic!("expected Transport, got {err}");
        };
        assert_bounded(&text, 502);
    }

    /// A send answered with a status that is not 2xx and a body that is not
    /// JSON (a page at a mistyped `send_rpc_url` path) is a transport failure
    /// that names the status and an excerpt of the body; a 2xx body that is
    /// not JSON stays a decode failure.
    #[tokio::test]
    async fn a_send_answered_an_error_status_and_no_json_names_the_status() {
        for (status, code) in [
            ("400 Bad Request", 400),
            ("404 Not Found", 404),
            ("405 Method Not Allowed", 405),
        ] {
            let (url, _bodies, _heads) = spawn_reply_server(vec![Reply {
                status,
                headers: &[],
                body: html_page(),
            }])
            .await;
            let err = plain_client(url)
                .send_transaction("AQID")
                .await
                .expect_err("not JSON");
            let SendError::Transport(text) = err else {
                panic!("{status}: expected Transport, got {err}");
            };
            assert!(text.starts_with(&format!("HTTP {code}: ")), "{text}");
            assert_bounded(&text, code);
        }
        let (url, _bodies, _heads) =
            spawn_reply_server(vec![Reply::ok("not json".to_string())]).await;
        let err = plain_client(url)
            .send_transaction("AQID")
            .await
            .expect_err("not JSON");
        let SendError::Transport(text) = err else {
            panic!("expected Transport, got {err}");
        };
        assert!(text.starts_with("decode: "), "{text}");
    }

    #[tokio::test]
    async fn a_read_answered_an_error_status_carries_an_excerpt_of_the_body() {
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply {
            status: "403 Forbidden",
            headers: &[],
            body: html_page(),
        }])
        .await;
        let err = plain_client(url)
            .get_slot()
            .await
            .expect_err("refused")
            .to_string();
        assert_bounded(&err, 403);
    }

    #[tokio::test]
    async fn a_read_answered_429_on_every_attempt_is_an_error_after_three() {
        let limited = || Reply::too_many_requests(&["Retry-After: 0"]);
        let (url, _bodies, heads) =
            spawn_reply_server(vec![limited(), limited(), limited(), limited()]).await;
        let err = plain_client(url)
            .get_slot()
            .await
            .expect_err("rate limited");
        assert!(err.to_string().contains("HTTP 429"), "{err}");
        assert_eq!(heads.lock().unwrap().len(), RATE_LIMIT_ATTEMPTS as usize);
    }

    #[test]
    fn retry_after_reads_whole_seconds_with_a_default_and_a_cap() {
        let header = |v: &str| HashMap::from([("retry-after".to_string(), v.to_string())]);
        assert_eq!(retry_after(&header("2")), Duration::from_secs(2));
        assert_eq!(retry_after(&header("0")), Duration::ZERO);
        assert_eq!(retry_after(&header("3600")), RETRY_AFTER_MAX);
        // An HTTP date, or no header: the default.
        assert_eq!(
            retry_after(&header("Wed, 21 Oct 2026 07:28:00 GMT")),
            RETRY_AFTER_DEFAULT
        );
        assert_eq!(retry_after(&HashMap::new()), RETRY_AFTER_DEFAULT);
        let title_case = HashMap::from([("Retry-After".to_string(), "2".to_string())]);
        assert_eq!(retry_after(&title_case), Duration::from_secs(2));
    }

    /// A send the endpoint refused before any node saw it: rejected now,
    /// sent once, never left pending.
    #[tokio::test]
    async fn a_send_refused_at_the_door_is_a_definitive_reject_sent_once() {
        for status in ["429 Too Many Requests", "401 Unauthorized", "403 Forbidden"] {
            let (url, _bodies, heads) = spawn_reply_server(vec![
                Reply {
                    status,
                    headers: &["Retry-After: 0"],
                    body: "refused".to_string(),
                },
                Reply::ok(r#"{"jsonrpc":"2.0","id":1,"result":"sig111"}"#.to_string()),
            ])
            .await;
            let err = plain_client(url)
                .send_transaction("AQID")
                .await
                .expect_err("refused");
            let SendError::Definitive { reason, err } = err else {
                panic!("{status}: expected Definitive, got {err}");
            };
            assert_eq!(reason, format!("HTTP {}: refused", &status[..3]));
            assert_eq!(err, None);
            assert_eq!(heads.lock().unwrap().len(), 1, "{status}: sent once");
        }
    }

    /// The same refusal with no body, its header naming `gzip` as a
    /// gateway's can: rejected now, like one with a body.
    #[tokio::test]
    async fn a_send_refused_at_the_door_with_an_empty_gzip_body_is_a_definitive_reject() {
        for status in ["429 Too Many Requests", "401 Unauthorized", "403 Forbidden"] {
            let (url, _bodies, heads) = spawn_reply_server(vec![
                Reply {
                    status,
                    headers: &["Content-Encoding: gzip"],
                    body: String::new(),
                },
                Reply::ok(r#"{"jsonrpc":"2.0","id":1,"result":"sig111"}"#.to_string()),
            ])
            .await;
            let err = plain_client(url)
                .send_transaction("AQID")
                .await
                .expect_err("refused");
            let SendError::Definitive { reason, err } = err else {
                panic!("{status}: expected Definitive, got {err}");
            };
            assert_eq!(reason, format!("HTTP {}: ", &status[..3]));
            assert_eq!(err, None);
            assert_eq!(heads.lock().unwrap().len(), 1, "{status}: sent once");
        }
    }

    /// The same refusal with a JSON-RPC error body keeps the node's message.
    #[tokio::test]
    async fn a_send_answered_429_with_a_json_rpc_error_keeps_its_message() {
        let body = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32429,"message":"one send in flight per key"}}"#;
        let (url, _bodies, _heads) = spawn_reply_server(vec![Reply {
            status: "429 Too Many Requests",
            headers: &[],
            body: body.to_string(),
        }])
        .await;
        let err = plain_client(url)
            .send_transaction("AQID")
            .await
            .expect_err("refused");
        let SendError::Definitive { reason, .. } = err else {
            panic!("expected Definitive, got {err}");
        };
        assert_eq!(reason, "one send in flight per key");
    }

    /// Both configs build their client through `rpc_client()`: a config
    /// with `api_key_path` set yields a client that sends that file's key.
    #[tokio::test]
    async fn a_config_with_an_api_key_path_builds_a_client_that_sends_the_key() {
        use crate::config::{DeriverseDataClientConfig, DeriverseExecClientConfig};
        let key_path = std::env::temp_dir().join(format!("{}-apikey-config", std::process::id()));
        std::fs::write(&key_path, "k-7c1d-secret\n").unwrap();
        let (url, _bodies, heads) =
            spawn_capture_server(vec![SLOT_REPLY.to_string(), SLOT_REPLY.to_string()]).await;
        let data = DeriverseDataClientConfig {
            rpc_url: Some(url.clone()),
            api_key_path: Some(key_path.clone()),
            ..Default::default()
        };
        let exec = DeriverseExecClientConfig {
            rpc_url: Some(url),
            api_key_path: Some(key_path),
            ..Default::default()
        };
        assert_eq!(
            data.rpc_client().unwrap().get_slot().await.unwrap(),
            361_000_500
        );
        assert_eq!(
            exec.rpc_client().unwrap().get_slot().await.unwrap(),
            361_000_500
        );
        let heads = heads.lock().unwrap();
        assert_eq!(heads.len(), 2);
        for head in heads.iter() {
            assert!(has_line(head, "x-api-key: k-7c1d-secret"), "{head}");
        }
    }

    /// Pin the WIRING, not just the params
    /// helper — the searched trait method must put
    /// `searchTransactionHistory: true` on the wire and the hot-poll method
    /// `false`; swapping the call-site booleans must fail this test.
    #[tokio::test]
    async fn trait_methods_send_search_transaction_history_per_contract() {
        let resp =
            r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":361000500},"value":[null]}}"#;
        let (url, bodies, _heads) =
            spawn_capture_server(vec![resp.to_string(), resp.to_string()]).await;
        let client = DeriverseRpcClient::new(
            url,
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            None,
        )
        .unwrap();
        assert!(client.get_signature_status("sigW").await.unwrap().is_none());
        let (slot, searched) = client.get_signature_status_searched("sigW").await.unwrap();
        assert_eq!(slot, 361_000_500, "context.slot captured off the wire");
        assert!(searched.is_none());
        let b = bodies.lock().unwrap();
        assert_eq!(b.len(), 2);
        let hot: Value = serde_json::from_str(&b[0]).unwrap();
        assert_eq!(hot["method"], "getSignatureStatuses");
        assert_eq!(hot["params"][1]["searchTransactionHistory"], json!(false));
        let proving: Value = serde_json::from_str(&b[1]).unwrap();
        assert_eq!(proving["method"], "getSignatureStatuses");
        assert_eq!(
            proving["params"][1]["searchTransactionHistory"],
            json!(true)
        );
    }

    /// A send is preflighted at the client's event commitment, its
    /// commitment by default; a resend of the same bytes skips preflight and
    /// asks the node for no retries of its own (spec §1.6).
    #[tokio::test]
    async fn a_resend_skips_preflight_and_asks_for_no_retries() {
        let resp = r#"{"jsonrpc":"2.0","id":1,"result":"sig111"}"#;
        let (url, bodies, _heads) =
            spawn_capture_server(vec![resp.to_string(), resp.to_string()]).await;
        let client = plain_client(url);
        assert_eq!(client.send_transaction("AQID").await.unwrap(), "sig111");
        assert_eq!(client.resend_transaction("AQID").await.unwrap(), "sig111");
        let b = bodies.lock().unwrap();
        let params: Vec<Value> = b
            .iter()
            .map(|body| {
                let req: Value = serde_json::from_str(body).unwrap();
                assert_eq!(req["method"], "sendTransaction");
                req["params"].clone()
            })
            .collect();
        assert_eq!(
            params,
            [
                json!(["AQID", {"encoding": "base64", "skipPreflight": false, "preflightCommitment": "confirmed"}]),
                json!(["AQID", {"encoding": "base64", "skipPreflight": true, "maxRetries": 0}]),
            ]
        );
    }

    const SIGNATURE_REPLY: &str = r#"{"jsonrpc":"2.0","id":1,"result":"sig111"}"#;

    /// The `params` of each request among `bodies`, every one a
    /// `sendTransaction`.
    fn send_params(bodies: &std::sync::Mutex<Vec<String>>) -> Vec<Value> {
        bodies
            .lock()
            .unwrap()
            .iter()
            .map(|body| {
                let req: Value = serde_json::from_str(body).unwrap();
                assert_eq!(req["method"], "sendTransaction");
                req["params"].clone()
            })
            .collect()
    }

    /// Spec §1.6 steps 6 and 7, the default config: no send endpoint is
    /// built, and the one endpoint's client sends the first send preflighted
    /// at the client's event commitment, its commitment by default, and the
    /// resend skipping preflight with no retries,
    /// as before `send_rpc_url` and `skip_preflight` existed.
    #[tokio::test]
    async fn by_default_the_one_endpoint_sends_the_first_send_preflighted() {
        use crate::config::DeriverseExecClientConfig;
        let (url, bodies, _heads) =
            spawn_capture_server(vec![SIGNATURE_REPLY.to_string(); 2]).await;
        let config = DeriverseExecClientConfig {
            rpc_url: Some(url),
            ..Default::default()
        };
        assert!(config.send_rpc_client().expect("no send key").is_none());
        let client = config.rpc_client().unwrap();
        assert_eq!(client.send_transaction("AQID").await.unwrap(), "sig111");
        assert_eq!(client.resend_transaction("AQID").await.unwrap(), "sig111");
        assert_eq!(
            send_params(&bodies),
            [
                json!(["AQID", {"encoding": "base64", "skipPreflight": false, "preflightCommitment": "confirmed"}]),
                json!(["AQID", {"encoding": "base64", "skipPreflight": true, "maxRetries": 0}]),
            ]
        );
    }

    /// Spec §1.6 step 6: with `skip_preflight` the first send is
    /// `{"encoding":"base64","skipPreflight":true}` and nothing else; without
    /// it, preflighted at the client's event commitment, its commitment by
    /// default. It holds on the client that sends:
    /// `rpc_client()`'s without `send_rpc_url`, `send_rpc_client()`'s with
    /// it. The resend is the same in all four.
    #[tokio::test]
    async fn the_first_send_skips_preflight_exactly_when_skip_preflight_is_set() {
        use crate::config::DeriverseExecClientConfig;
        let preflighted = json!({
            "encoding": "base64", "skipPreflight": false, "preflightCommitment": "confirmed",
        });
        let skipped = json!({"encoding": "base64", "skipPreflight": true});
        let resend = json!({"encoding": "base64", "skipPreflight": true, "maxRetries": 0});
        for (skip_preflight, first) in [(false, preflighted), (true, skipped)] {
            for at_send_endpoint in [false, true] {
                let (url, bodies, _heads) =
                    spawn_capture_server(vec![SIGNATURE_REPLY.to_string(); 2]).await;
                let mut config = DeriverseExecClientConfig {
                    skip_preflight,
                    ..Default::default()
                };
                let client = if at_send_endpoint {
                    config.send_rpc_url = Some(url);
                    config.send_rpc_client().unwrap().expect("a send endpoint")
                } else {
                    config.rpc_url = Some(url);
                    config.rpc_client().unwrap()
                };
                assert_eq!(client.send_transaction("AQID").await.unwrap(), "sig111");
                assert_eq!(client.resend_transaction("AQID").await.unwrap(), "sig111");
                assert_eq!(
                    send_params(&bodies),
                    [json!(["AQID", first]), json!(["AQID", resend])],
                    "skip_preflight {skip_preflight}, at the send endpoint {at_send_endpoint}"
                );
            }
        }
    }

    /// The method of a captured request, and the `commitment` or
    /// `preflightCommitment` of the last object of its `params`; `None` when
    /// that object holds neither.
    fn level_of(body: &str) -> (String, Option<String>) {
        let req: Value = serde_json::from_str(body).unwrap();
        let config = req["params"]
            .as_array()
            .and_then(|params| params.last())
            .cloned()
            .unwrap_or(Value::Null);
        let level = config["commitment"]
            .as_str()
            .or(config["preflightCommitment"].as_str())
            .map(String::from);
        (req["method"].as_str().unwrap().to_string(), level)
    }

    /// Spec §1.6 step 6, §1.8, §2.1: the exec config's client makes the
    /// account-state `getMultipleAccounts` and the first send's preflight at
    /// its `event_commitment`, every other call that names a level at its
    /// `commitment`; the status reads and the resend name none.
    #[tokio::test]
    async fn each_call_names_the_level_its_read_takes() {
        use crate::config::DeriverseExecClientConfig;
        let null = r#"{"jsonrpc":"2.0","id":1,"result":null}"#;
        for (commitment, event, c, e) in [
            (
                Commitment::Confirmed,
                Some(Commitment::Processed),
                "confirmed",
                "processed",
            ),
            (Commitment::Finalized, None, "finalized", "finalized"),
        ] {
            let (url, bodies, _heads) = spawn_capture_server(vec![null.to_string(); 15]).await;
            let client = DeriverseExecClientConfig {
                rpc_url: Some(url),
                commitment,
                event_commitment: event,
                ..Default::default()
            }
            .rpc_client()
            .unwrap();
            let a = ["A".to_string()];
            let _ = client.get_account_info("A", None).await;
            let _ = client.get_program_accounts("x", None).await;
            let _ = client.get_latest_blockhash().await;
            let _ = client.get_block_height().await;
            let _ = client.get_epoch_info().await;
            let _ = client.get_slot().await;
            let _ = client.get_balance("A").await;
            let _ = client.get_transaction("S").await;
            let _ = client.get_multiple_accounts(&a).await;
            let _ = client.get_multiple_accounts_at_event(&a).await;
            let _ = client.get_signatures_for_address("A", 1).await;
            let _ = client.send_transaction("AQID").await;
            let _ = client.get_signature_status("S").await;
            let _ = client.get_signature_status_searched("S").await;
            let _ = client.resend_transaction("AQID").await;
            let levels: Vec<(String, Option<String>)> =
                bodies.lock().unwrap().iter().map(|b| level_of(b)).collect();
            let named =
                |method: &str, level: Option<&str>| (method.to_string(), level.map(String::from));
            assert_eq!(
                levels,
                [
                    named("getAccountInfo", Some(c)),
                    named("getProgramAccounts", Some(c)),
                    named("getLatestBlockhash", Some(c)),
                    named("getBlockHeight", Some(c)),
                    named("getEpochInfo", Some(c)),
                    named("getSlot", Some(c)),
                    named("getBalance", Some(c)),
                    named("getTransaction", Some(c)),
                    named("getMultipleAccounts", Some(c)),
                    named("getMultipleAccounts", Some(e)),
                    named("getSignaturesForAddress", Some(c)),
                    named("sendTransaction", Some(e)),
                    named("getSignatureStatuses", None),
                    named("getSignatureStatuses", None),
                    named("sendTransaction", None),
                ],
                "{commitment:?} {event:?}"
            );
        }
    }

    /// Spec §1.6 step 6: the send endpoint's client preflights the first
    /// send at the config's `event_commitment`.
    #[tokio::test]
    async fn the_send_endpoint_preflights_at_the_event_commitment() {
        use crate::config::DeriverseExecClientConfig;
        let (url, bodies, _heads) = spawn_capture_server(vec![SIGNATURE_REPLY.to_string()]).await;
        let client = DeriverseExecClientConfig {
            send_rpc_url: Some(url),
            commitment: Commitment::Confirmed,
            event_commitment: Some(Commitment::Processed),
            ..Default::default()
        }
        .send_rpc_client()
        .unwrap()
        .expect("a send endpoint");
        assert_eq!(client.send_transaction("AQID").await.unwrap(), "sig111");
        assert_eq!(
            send_params(&bodies),
            [json!(["AQID", {
                "encoding": "base64", "skipPreflight": false, "preflightCommitment": "processed",
            }])]
        );
    }

    /// Spec §2.6, Invariant 10: the read endpoint's key (`api_key_path`)
    /// goes to `rpc_url`'s endpoint only, the send endpoint's
    /// (`send_api_key_path`) to `send_rpc_url`'s only; a send endpoint with
    /// no key file of its own is sent no key.
    #[tokio::test]
    async fn each_key_is_sent_to_its_own_endpoint_only() {
        use crate::config::DeriverseExecClientConfig;
        let file = |name: &str, key: &str| {
            let path = std::env::temp_dir().join(format!("{}-apikey-{name}", std::process::id()));
            std::fs::write(&path, format!("{key}\n")).unwrap();
            path
        };
        let read_key = file("own-read", "k-read-5e1a");
        let send_key = file("own-send", "k-send-8b2c");
        let (read_url, _bodies, read_heads) =
            spawn_capture_server(vec![SLOT_REPLY.to_string(); 2]).await;
        let (send_url, _bodies, send_heads) =
            spawn_capture_server(vec![SIGNATURE_REPLY.to_string(); 2]).await;
        let (keyless_url, _bodies, keyless_heads) =
            spawn_capture_server(vec![SIGNATURE_REPLY.to_string()]).await;
        let config = DeriverseExecClientConfig {
            rpc_url: Some(read_url),
            api_key_path: Some(read_key),
            send_rpc_url: Some(send_url),
            send_api_key_path: Some(send_key),
            ..Default::default()
        };
        assert_eq!(
            config.rpc_client().unwrap().get_slot().await.unwrap(),
            361_000_500
        );
        let send = config.send_rpc_client().unwrap().expect("a send endpoint");
        send.send_transaction("AQID").await.unwrap();
        send.resend_transaction("AQID").await.unwrap();
        let keyless = DeriverseExecClientConfig {
            send_rpc_url: Some(keyless_url),
            send_api_key_path: None,
            ..config
        };
        assert_eq!(
            keyless.rpc_client().unwrap().get_slot().await.unwrap(),
            361_000_500
        );
        let keyless_send = keyless.send_rpc_client().unwrap().expect("a send endpoint");
        keyless_send.send_transaction("AQID").await.unwrap();

        let read_heads = read_heads.lock().unwrap();
        let send_heads = send_heads.lock().unwrap();
        assert_eq!((read_heads.len(), send_heads.len()), (2, 2));
        for head in read_heads.iter() {
            assert!(has_line(head, "x-api-key: k-read-5e1a"), "{head}");
            assert!(!head.contains("8b2c"), "{head}");
        }
        for head in send_heads.iter() {
            assert!(has_line(head, "x-api-key: k-send-8b2c"), "{head}");
            assert!(!head.contains("5e1a"), "{head}");
        }
        let keyless_heads = keyless_heads.lock().unwrap();
        assert_eq!(keyless_heads.len(), 1);
        assert!(
            !keyless_heads[0].contains("x-api-key"),
            "{}",
            keyless_heads[0]
        );
    }

    /// `getLatestBlockhash` yields the blockhash, its last valid block
    /// height and the reply's `context.slot`.
    #[tokio::test]
    async fn the_latest_blockhash_is_read_with_the_reply_s_slot() {
        let resp = r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":361000500},"value":{"blockhash":"9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin","lastValidBlockHeight":340000150}}}"#;
        let (url, _bodies, _heads) = spawn_capture_server(vec![resp.to_string()]).await;
        assert_eq!(
            plain_client(url).get_latest_blockhash().await.unwrap(),
            (
                "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin".to_string(),
                340_000_150,
                361_000_500
            )
        );
    }

    /// A node always answers `getLatestBlockhash` with its `context.slot`;
    /// a reply without one is a failed read.
    #[tokio::test]
    async fn a_latest_blockhash_reply_without_its_slot_is_a_failed_read() {
        let resp = r#"{"jsonrpc":"2.0","id":1,"result":{"value":{"blockhash":"9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin","lastValidBlockHeight":340000150}}}"#;
        let (url, _bodies, _heads) = spawn_capture_server(vec![resp.to_string()]).await;
        let err = plain_client(url)
            .get_latest_blockhash()
            .await
            .expect_err("no context.slot");
        assert_eq!(err.to_string(), "getLatestBlockhash: no context.slot");
    }

    /// Pin getEpochInfo's tuple ORDER off the
    /// wire — a silent absoluteSlot↔blockHeight swap would make both expiry
    /// gates vacuous at once (heights carrying slot-magnitude values and
    /// vice versa) with the whole suite green.
    #[tokio::test]
    async fn get_epoch_info_tuple_order_is_slot_then_height() {
        let resp = r#"{"jsonrpc":"2.0","id":1,"result":{"absoluteSlot":360000123,"blockHeight":340000456,"epoch":812,"slotIndex":5,"slotsInEpoch":432000,"transactionCount":0}}"#;
        let (url, bodies, _heads) = spawn_capture_server(vec![resp.to_string()]).await;
        let client = DeriverseRpcClient::new(
            url,
            crate::common::consts::PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            5,
            None,
        )
        .unwrap();
        let (absolute_slot, block_height) = client.get_epoch_info().await.unwrap();
        assert_eq!(absolute_slot, 360_000_123, "first element = absoluteSlot");
        assert_eq!(block_height, 340_000_456, "second element = blockHeight");
        let b = bodies.lock().unwrap();
        let req: Value = serde_json::from_str(&b[0]).unwrap();
        assert_eq!(req["method"], "getEpochInfo");
    }

    #[test]
    fn parse_signature_status_reads_row_and_null() {
        let result = json!({
            "context": {"slot": 361000500},
            "value": [{"slot": 361000123, "confirmationStatus": "confirmed", "err": null}],
        });
        let s = parse_signature_status(&result).expect("status row");
        assert_eq!(s.slot, 361_000_123);
        assert_eq!(s.confirmation_status, "confirmed");
        assert!(s.err.is_none());
        let none = json!({"context": {"slot": 361000500}, "value": [null]});
        assert!(parse_signature_status(&none).is_none());
    }
}
