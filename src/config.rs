//! Client configs (spec §2.5 — field names/types verbatim).
//! `program_id`/`program_version` default to the mainnet constants;
//! overriding BOTH selects devnet. `keypair_path`, `api_key_path`,
//! `send_api_key_path` and `fallback_api_key_path` are PATHS (the values
//! never appear in this crate's logs, Debug or errors — Invariant 10, with
//! its two limits outside the crate; the paths themselves are not secret and
//! may be shown). `rpc_url`, `ws_url`, `send_rpc_url` and `fallback_rpc_url`
//! carry no credential: a keyed provider is authenticated by `api_key_path`,
//! a keyed send endpoint by `send_api_key_path`, a keyed fallback endpoint by
//! `fallback_api_key_path` (spec §2.6), and each key goes to the endpoints
//! the config names for it, never to a default one.

use std::path::PathBuf;

use solana_pubkey::Pubkey;

use crate::common::consts::{
    DEFAULT_RPC_HTTP_URL, DEFAULT_RPC_WS_URL, FALLBACK_AFTER_MS_MIN, FALLBACK_RPC_HTTP_URL,
    PROGRAM_ID, PROGRAM_VERSION,
};
use crate::common::enums::Commitment;
use crate::rpc::ws::DeriverseRpcSubscriptionClient;
use crate::rpc::{endpoint_host, ApiKey, DeriverseRpcClient, HTTP_SCHEMES, WS_SCHEMES};
use crate::tx::accounts::DirectorySource;

/// The endpoint flags, taken by every bin: `--rpc-url <url>`, `--ws-url
/// <url>`, `--api-key-file <path>`. An absent flag leaves the config's value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EndpointArgs {
    pub rpc_url: Option<String>,
    pub ws_url: Option<String>,
    pub api_key_path: Option<PathBuf>,
}

const ENDPOINT_FLAGS: [&str; 3] = ["--rpc-url", "--ws-url", "--api-key-file"];

/// What a value flag takes. A value that is not that is refused when the
/// line is parsed, and is not echoed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Takes {
    /// Text that is not empty.
    Text,
    /// One of these words.
    OneOf(&'static [&'static str]),
    U32,
    U64,
    I64,
    /// A finite number.
    Number,
}

impl Takes {
    fn check(self, flag: &str, value: &str) -> anyhow::Result<()> {
        let (ok, needs) = match self {
            Self::Text => (!value.is_empty(), "a value".to_string()),
            Self::OneOf(words) => (
                words.contains(&value),
                format!("one of {}", words.join("|")),
            ),
            Self::U32 => (value.parse::<u32>().is_ok(), "a whole number".to_string()),
            Self::U64 => (value.parse::<u64>().is_ok(), "a whole number".to_string()),
            Self::I64 => (value.parse::<i64>().is_ok(), "an integer".to_string()),
            Self::Number => (
                value.parse::<f64>().is_ok_and(f64::is_finite),
                "a finite number".to_string(),
            ),
        };
        anyhow::ensure!(ok, "{flag} needs {needs}");
        Ok(())
    }
}

/// A bin's command line: `<bin> [<subcommand>] [--flag <value>]… [--switch]…`.
/// Every argument is read or the line is refused: no flag falls back to its
/// default because of how it was written.
#[derive(Debug)]
pub struct CliArgs {
    subcommand: Option<&'static str>,
    values: Vec<(&'static str, Takes, Option<String>)>,
    switches: Vec<(&'static str, bool)>,
}

impl CliArgs {
    /// `argv` as the process got it. `subcommands` names the bin's
    /// subcommands (none: the bin takes none); `values` its flags that take
    /// a value, beside the endpoint flags, and what each takes; `switches`
    /// the ones that take none. `Err` on:
    /// - a first argument that is not one of `subcommands`, or none when
    ///   the bin has them;
    /// - `--flag=value`, for a flag of either kind;
    /// - a flag the bin does not take;
    /// - a value flag without a value (it is the last argument or is
    ///   followed by another flag), with a value it does not take, or given
    ///   more than once;
    /// - any other argument.
    ///
    /// No error echoes a flag's value or a positional argument: a
    /// positional argument is named by its position. A flag is named, one
    /// the bin does not take included.
    pub fn parse(
        argv: &[String],
        subcommands: &[&'static str],
        values: &[(&'static str, Takes)],
        switches: &[&'static str],
    ) -> anyhow::Result<Self> {
        let mut cli = Self {
            subcommand: None,
            values: ENDPOINT_FLAGS
                .iter()
                .map(|name| (*name, Takes::Text))
                .chain(values.iter().copied())
                .map(|(name, takes)| (name, takes, None))
                .collect(),
            switches: switches.iter().map(|name| (*name, false)).collect(),
        };
        let mut args = argv.iter().enumerate().skip(1);
        while let Some((at, arg)) = args.next() {
            if !arg.starts_with("--") {
                anyhow::ensure!(
                    at == 1 && !subcommands.is_empty(),
                    "argument {at} is neither the subcommand, a flag nor a flag's value"
                );
                let known = subcommands.iter().find(|s| **s == arg).ok_or_else(|| {
                    anyhow::anyhow!(
                        "argument 1 is not a subcommand of this tool ({})",
                        subcommands.join("|")
                    )
                })?;
                cli.subcommand = Some(known);
                continue;
            }
            let (name, joined) = match arg.split_once('=') {
                Some((name, _)) => (name, true),
                None => (arg.as_str(), false),
            };
            if let Some((_, given)) = cli.switches.iter_mut().find(|(n, _)| *n == name) {
                anyhow::ensure!(!joined, "{name} takes no value");
                anyhow::ensure!(!*given, "{name} is given more than once");
                *given = true;
            } else if let Some((_, takes, value)) =
                cli.values.iter_mut().find(|(n, _, _)| *n == name)
            {
                anyhow::ensure!(!joined, "{name}=<value> is not read: write {name} <value>");
                anyhow::ensure!(value.is_none(), "{name} is given more than once");
                match args.next() {
                    Some((_, v)) if !v.starts_with("--") => {
                        takes.check(name, v)?;
                        *value = Some(v.clone());
                    }
                    _ => anyhow::bail!("{name} needs a value"),
                }
            } else {
                anyhow::bail!("{name} is not a flag of this tool");
            }
        }
        anyhow::ensure!(
            subcommands.is_empty() || cli.subcommand.is_some(),
            "a subcommand is required ({})",
            subcommands.join("|")
        );
        Ok(cli)
    }

    /// The subcommand given. Panics for a bin that declared none.
    #[must_use]
    pub fn subcommand(&self) -> &'static str {
        self.subcommand
            .expect("the bin declares no subcommand to read")
    }

    /// `flag`'s declaration and value. Panics on a flag `parse` was not told
    /// of: it would read as absent on every command line.
    fn slot(&self, flag: &str) -> (Takes, Option<&str>) {
        let (_, takes, value) = self
            .values
            .iter()
            .find(|(name, _, _)| *name == flag)
            .unwrap_or_else(|| panic!("{flag} is not declared a value flag"));
        (*takes, value.as_deref())
    }

    /// The value of `flag` as given, when it was given.
    #[must_use]
    pub fn value(&self, flag: &str) -> Option<&str> {
        self.slot(flag).1
    }

    pub fn required(&self, flag: &str) -> anyhow::Result<&str> {
        self.value(flag)
            .ok_or_else(|| anyhow::anyhow!("missing required {flag} <value>"))
    }

    /// The value of `flag`, declared `declared`, when it was given.
    fn number<T: std::str::FromStr>(&self, flag: &str, declared: Takes) -> Option<T> {
        let (takes, value) = self.slot(flag);
        assert!(takes == declared, "{flag} is not declared {declared:?}");
        value.map(|v| {
            v.parse()
                .unwrap_or_else(|_| unreachable!("{flag} was checked when the line was parsed"))
        })
    }

    #[must_use]
    pub fn u32(&self, flag: &str) -> Option<u32> {
        self.number(flag, Takes::U32)
    }

    #[must_use]
    pub fn u64(&self, flag: &str) -> Option<u64> {
        self.number(flag, Takes::U64)
    }

    #[must_use]
    pub fn i64(&self, flag: &str) -> Option<i64> {
        self.number(flag, Takes::I64)
    }

    #[must_use]
    pub fn f64(&self, flag: &str) -> Option<f64> {
        self.number(flag, Takes::Number)
    }

    /// Whether the switch `flag` was given. Panics as `value` does.
    #[must_use]
    pub fn switch(&self, flag: &str) -> bool {
        self.switches
            .iter()
            .find(|(name, _)| *name == flag)
            .unwrap_or_else(|| panic!("{flag} is not declared a switch"))
            .1
    }

    #[must_use]
    pub fn endpoint(&self) -> EndpointArgs {
        EndpointArgs {
            rpc_url: self.value("--rpc-url").map(str::to_string),
            ws_url: self.value("--ws-url").map(str::to_string),
            api_key_path: self.value("--api-key-file").map(PathBuf::from),
        }
    }
}

/// The key file of the endpoint at `url`: `api_key_path` when the config
/// names that endpoint, none when it is a default one (`url` is `None`).
/// `Err` when a key is configured and the config names neither endpoint.
fn endpoint_key_path<'a>(
    url: Option<&String>,
    other_url: Option<&String>,
    api_key_path: Option<&'a PathBuf>,
) -> anyhow::Result<Option<&'a PathBuf>> {
    let Some(path) = api_key_path else {
        return Ok(None);
    };
    anyhow::ensure!(
        url.is_some() || other_url.is_some(),
        "api_key_path is set and neither rpc_url nor ws_url is: a key is sent only to an \
         endpoint the config names"
    );
    Ok(url.map(|_| path))
}

/// The key in the file at `key_path`, when the endpoint has one.
fn load_api_key(key_path: Option<&PathBuf>) -> anyhow::Result<Option<ApiKey>> {
    key_path.map(|path| ApiKey::load(path)).transpose()
}

/// `<host> (api key)` or `<host> (no api key)`.
fn describe_endpoint(host: &str, keyed: bool) -> String {
    format!("{host} ({})", if keyed { "api key" } else { "no api key" })
}

#[derive(Clone, Debug)]
pub struct DeriverseDataClientConfig {
    pub rpc_url: Option<String>,        // default DEFAULT_RPC_HTTP_URL
    pub ws_url: Option<String>,         // default DEFAULT_RPC_WS_URL
    pub api_key_path: Option<PathBuf>,  // RPC provider key file; None = keyless
    pub program_id: Option<String>,     // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,   // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,         // default Confirmed
    pub http_timeout_secs: u64,         // 0 is Err (§2.5)
    pub reconcile_interval_secs: u64,   // §3 REST reconcile timer; past the clock's range is Err
    pub staleness_threshold_slots: u64, // §3 alarm
}

impl Default for DeriverseDataClientConfig {
    fn default() -> Self {
        Self {
            rpc_url: None,
            ws_url: None,
            api_key_path: None,
            program_id: None,
            program_version: None,
            commitment: Commitment::Confirmed,
            http_timeout_secs: 15,
            reconcile_interval_secs: 30,
            // About 10.7 s at the 214 ms slot measured 2026-11-30.
            staleness_threshold_slots: 50,
        }
    }
}

impl DeriverseDataClientConfig {
    /// This config with the endpoint flags given on a command line.
    #[must_use]
    pub fn with_endpoint(mut self, args: &EndpointArgs) -> Self {
        self.rpc_url = args.rpc_url.clone().or(self.rpc_url);
        self.ws_url = args.ws_url.clone().or(self.ws_url);
        self.api_key_path = args.api_key_path.clone().or(self.api_key_path);
        self
    }

    fn rpc_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.rpc_url.as_ref(),
            self.ws_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    fn ws_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.ws_url.as_ref(),
            self.rpc_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    /// Where this config points, for an operator to read: `rpc <host> (api
    /// key), ws <host> (no api key)`. `Err` as the client builders are.
    pub fn endpoints(&self) -> anyhow::Result<String> {
        let rpc = endpoint_host("rpc_url", &self.effective_rpc_url(), HTTP_SCHEMES)?;
        let ws = endpoint_host("ws_url", &self.effective_ws_url(), WS_SCHEMES)?;
        Ok(format!(
            "rpc {}, ws {}",
            describe_endpoint(&rpc, self.rpc_key_path()?.is_some()),
            describe_endpoint(&ws, self.ws_key_path()?.is_some()),
        ))
    }

    /// The HTTP client of this config's endpoint, authenticated by the key
    /// of `api_key_path` when `rpc_url` is set. `Err` when `rpc_url` is not
    /// an absolute `http` or `https` URL, and at an `http_timeout_secs` of 0.
    pub fn rpc_client(&self) -> anyhow::Result<DeriverseRpcClient> {
        DeriverseRpcClient::new(
            self.effective_rpc_url(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(self.rpc_key_path()?)?,
        )
    }

    /// The websocket client of this config's endpoint, authenticated by the
    /// key of `api_key_path` when `ws_url` is set. `Err` when `ws_url` is
    /// not an absolute `ws` or `wss` URL.
    pub fn subscription_client(&self) -> anyhow::Result<DeriverseRpcSubscriptionClient> {
        DeriverseRpcSubscriptionClient::new(
            self.effective_ws_url(),
            self.commitment,
            load_api_key(self.ws_key_path()?)?,
        )
    }

    #[must_use]
    pub fn effective_rpc_url(&self) -> String {
        self.rpc_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_HTTP_URL.to_string())
    }
    #[must_use]
    pub fn effective_ws_url(&self) -> String {
        self.ws_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_WS_URL.to_string())
    }
    #[must_use]
    pub fn effective_program_id(&self) -> String {
        self.program_id
            .clone()
            .unwrap_or_else(|| PROGRAM_ID.to_string())
    }
    #[must_use]
    pub fn effective_program_version(&self) -> u32 {
        self.program_version.unwrap_or(PROGRAM_VERSION)
    }

    /// Where `connect` reads the venue directory of `program_id` from.
    pub(crate) fn directory_source(&self, program_id: Pubkey) -> DirectorySource {
        DirectorySource {
            rpc_url: self.effective_rpc_url(),
            api_key_path: self.api_key_path.clone(),
            commitment: self.commitment,
            program_id,
            version: self.effective_program_version(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct DeriverseExecClientConfig {
    pub keypair_path: Option<PathBuf>, // secrets dir; value never logged
    pub rpc_url: Option<String>,
    pub ws_url: Option<String>,
    pub api_key_path: Option<PathBuf>, // RPC provider key file; None = keyless
    pub send_rpc_url: Option<String>,  // §1.6 steps 6–7; None = sends go to rpc_url
    pub send_api_key_path: Option<PathBuf>, // send endpoint's key file; None = keyless
    pub fallback_rpc_url: Option<String>, // §1.6 Fallback; None = no fallback endpoint
    pub fallback_api_key_path: Option<PathBuf>, // fallback endpoint's key file; None = keyless
    pub fallback_after_ms: u64,        // §1.6 Fallback; below 100 is Err (§2.5)
    pub skip_preflight: bool,          // §1.6 step 6; default false
    pub program_id: Option<String>,    // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,  // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,
    pub http_timeout_secs: u64, // 0 is Err at connect (§2.5)
    pub priority_fee_microlamports: u64,
    pub compute_unit_limit: u32,         // budget includes crank CU (§4)
    pub signature_poll_interval_ms: u64, // 0 is read as 1 (§2.5)
    pub blockhash_refresh_ms: u64,       // §1.6 step 3; 0 = no cache, or 100 to 2_500; else Err
    pub market_slippage_bps: u32,        // → price (P_mkt, §1.4); 10_000 or more is Err (§2.5)
    pub order_state_interval_secs: u64,  // §1.9 Read; 0 is read as 1; past the clock's range is Err
    pub memo_tag: bool,                  // one SPL Memo instruction per transaction (§1.6 step 1)
    pub leverage: Option<u8>,            // 1–100; None = venue max (0)
}

impl Default for DeriverseExecClientConfig {
    fn default() -> Self {
        Self {
            keypair_path: None,
            rpc_url: None,
            ws_url: None,
            api_key_path: None,
            send_rpc_url: None,
            send_api_key_path: None,
            fallback_rpc_url: Some(FALLBACK_RPC_HTTP_URL.to_string()),
            fallback_api_key_path: None,
            fallback_after_ms: 2_000,
            skip_preflight: false,
            program_id: None,
            program_version: None,
            commitment: Commitment::Confirmed,
            http_timeout_secs: 15,
            priority_fee_microlamports: 1_000,
            compute_unit_limit: 400_000,
            signature_poll_interval_ms: 500,
            blockhash_refresh_ms: 0,
            market_slippage_bps: 50,
            order_state_interval_secs: 5,
            memo_tag: false,
            leverage: None,
        }
    }
}

impl DeriverseExecClientConfig {
    /// This config with the endpoint flags given on a command line.
    #[must_use]
    pub fn with_endpoint(mut self, args: &EndpointArgs) -> Self {
        self.rpc_url = args.rpc_url.clone().or(self.rpc_url);
        self.ws_url = args.ws_url.clone().or(self.ws_url);
        self.api_key_path = args.api_key_path.clone().or(self.api_key_path);
        self
    }

    fn rpc_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.rpc_url.as_ref(),
            self.ws_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    fn ws_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.ws_url.as_ref(),
            self.rpc_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    /// The key file of the send endpoint: `send_api_key_path`. `Err` when it
    /// is set and `send_rpc_url` is not.
    fn send_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        anyhow::ensure!(
            self.send_api_key_path.is_none() || self.send_rpc_url.is_some(),
            "send_api_key_path is set and send_rpc_url is not: a send key is sent only to the \
             send endpoint the config names"
        );
        Ok(self.send_api_key_path.as_ref())
    }

    /// The fallback endpoint's URL in force (spec §2.5): `fallback_rpc_url`,
    /// but `None` when it is the read endpoint's own and sends go there too,
    /// and when it is [`FALLBACK_RPC_HTTP_URL`], a mainnet endpoint, and
    /// `program_id` is not mainnet's.
    fn effective_fallback_rpc_url(&self) -> Option<&str> {
        let url = self.fallback_rpc_url.as_deref()?;
        let elsewhere = url == FALLBACK_RPC_HTTP_URL && self.effective_program_id() != PROGRAM_ID;
        let sends = self.send_rpc_url.as_deref();
        let only = url == self.effective_rpc_url() && sends.is_none_or(|sends| sends == url);
        (!only && !elsewhere).then_some(url)
    }

    /// The key file of the fallback endpoint: `fallback_api_key_path`. `Err`
    /// when it is set and `fallback_rpc_url` is `None` or the default.
    fn fallback_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        let named = self
            .fallback_rpc_url
            .as_deref()
            .is_some_and(|url| url != FALLBACK_RPC_HTTP_URL);
        anyhow::ensure!(
            self.fallback_api_key_path.is_none() || named,
            "fallback_api_key_path is set and fallback_rpc_url is not: a fallback key is sent \
             only to the fallback endpoint the config names"
        );
        Ok(self.fallback_api_key_path.as_ref())
    }

    /// Where this config points, for an operator to read: `rpc <host> (api
    /// key), ws <host> (no api key)`, then `, send <host> (api key)` when
    /// `send_rpc_url` is set, then `, fallback <host> (no api key)` with a
    /// fallback endpoint in force. `Err` as the client builders are.
    pub fn endpoints(&self) -> anyhow::Result<String> {
        let rpc = endpoint_host("rpc_url", &self.effective_rpc_url(), HTTP_SCHEMES)?;
        let ws = endpoint_host("ws_url", &self.effective_ws_url(), WS_SCHEMES)?;
        let mut line = format!(
            "rpc {}, ws {}",
            describe_endpoint(&rpc, self.rpc_key_path()?.is_some()),
            describe_endpoint(&ws, self.ws_key_path()?.is_some()),
        );
        let send_keyed = self.send_key_path()?.is_some();
        if let Some(url) = &self.send_rpc_url {
            let send = endpoint_host("send_rpc_url", url, HTTP_SCHEMES)?;
            line.push_str(&format!(", send {}", describe_endpoint(&send, send_keyed)));
        }
        let fallback_keyed = self.fallback_key_path()?.is_some();
        if let Some(url) = self.effective_fallback_rpc_url() {
            let fallback = endpoint_host("fallback_rpc_url", url, HTTP_SCHEMES)?;
            line.push_str(&format!(
                ", fallback {}",
                describe_endpoint(&fallback, fallback_keyed)
            ));
        }
        Ok(line)
    }

    /// The HTTP client of this config's endpoint, authenticated by the key
    /// of `api_key_path` when `rpc_url` is set; its first send skips
    /// preflight with `skip_preflight`. `Err` when `rpc_url` is not
    /// an absolute `http` or `https` URL, at an `http_timeout_secs` of 0,
    /// and at `Commitment::Processed`:
    /// the expiry proof (spec Invariant 5) reads the block height at this
    /// commitment and holds on a finalized bank, and the node refuses
    /// `getTransaction` below `confirmed`.
    pub fn rpc_client(&self) -> anyhow::Result<DeriverseRpcClient> {
        anyhow::ensure!(
            self.commitment != Commitment::Processed,
            "DeriverseExecClientConfig.commitment is processed: execution reads at confirmed \
             or finalized"
        );
        let client = DeriverseRpcClient::new(
            self.effective_rpc_url(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(self.rpc_key_path()?)?,
        )?;
        Ok(client.with_skip_preflight(self.skip_preflight))
    }

    /// The HTTP client of the send endpoint (spec §1.6 steps 6 and 7) when
    /// `send_rpc_url` is set, authenticated by the key of
    /// `send_api_key_path`; its first send skips preflight with
    /// `skip_preflight`. `None` when `send_rpc_url` is not set: the client
    /// of [`Self::rpc_client`] sends. `Err` when `send_api_key_path` is set
    /// and `send_rpc_url` is not, when `send_rpc_url` is not an absolute
    /// `http` or `https` URL, and at an `http_timeout_secs` of 0.
    pub fn send_rpc_client(&self) -> anyhow::Result<Option<DeriverseRpcClient>> {
        let key_path = self.send_key_path()?;
        let Some(url) = &self.send_rpc_url else {
            return Ok(None);
        };
        let client = DeriverseRpcClient::of_field(
            "send_rpc_url",
            url.clone(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(key_path)?,
        )?;
        Ok(Some(client.with_skip_preflight(self.skip_preflight)))
    }

    /// The HTTP client of the fallback endpoint in force (spec §1.6
    /// Fallback), authenticated by the key of `fallback_api_key_path`; its
    /// first send skips preflight with `skip_preflight`.
    /// `None` without one. `Err` when `fallback_api_key_path` is set and
    /// `fallback_rpc_url` is `None` or the default, when `fallback_rpc_url`
    /// is not an absolute `http` or `https` URL, at a `fallback_after_ms`
    /// below [`FALLBACK_AFTER_MS_MIN`], and at an `http_timeout_secs` of 0.
    pub fn fallback_rpc_client(&self) -> anyhow::Result<Option<DeriverseRpcClient>> {
        let key_path = self.fallback_key_path()?;
        let Some(url) = self.effective_fallback_rpc_url() else {
            return Ok(None);
        };
        anyhow::ensure!(
            self.fallback_after_ms >= FALLBACK_AFTER_MS_MIN,
            "fallback_after_ms is {}: at least {FALLBACK_AFTER_MS_MIN} ms",
            self.fallback_after_ms
        );
        let client = DeriverseRpcClient::of_field(
            "fallback_rpc_url",
            url.to_string(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(key_path)?,
        )?;
        Ok(Some(client.with_skip_preflight(self.skip_preflight)))
    }

    /// The websocket client of this config's endpoint, for the client's
    /// log subscription (spec §1.9 Hint), authenticated by the key of
    /// `api_key_path` when `ws_url` is set. `Err` when `ws_url` is not an
    /// absolute `ws` or `wss` URL.
    pub fn subscription_client(&self) -> anyhow::Result<DeriverseRpcSubscriptionClient> {
        DeriverseRpcSubscriptionClient::new(
            self.effective_ws_url(),
            self.commitment,
            load_api_key(self.ws_key_path()?)?,
        )
    }

    #[must_use]
    pub fn effective_rpc_url(&self) -> String {
        self.rpc_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_HTTP_URL.to_string())
    }
    #[must_use]
    pub fn effective_ws_url(&self) -> String {
        self.ws_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_WS_URL.to_string())
    }
    #[must_use]
    pub fn effective_program_id(&self) -> String {
        self.program_id
            .clone()
            .unwrap_or_else(|| PROGRAM_ID.to_string())
    }
    #[must_use]
    pub fn effective_program_version(&self) -> u32 {
        self.program_version.unwrap_or(PROGRAM_VERSION)
    }

    /// Where `connect` reads the venue directory of `program_id` from.
    pub(crate) fn directory_source(&self, program_id: Pubkey) -> DirectorySource {
        DirectorySource {
            rpc_url: self.effective_rpc_url(),
            api_key_path: self.api_key_path.clone(),
            commitment: self.commitment,
            program_id,
            version: self.effective_program_version(),
        }
    }
    /// Wire leverage byte: None ⇒ 0 = venue max (spec §1.4).
    #[must_use]
    pub fn wire_leverage(&self) -> u8 {
        self.leverage.unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALUES: &[(&str, Takes)] = &[
        ("--minutes", Takes::U64),
        ("--offset-pct", Takes::Number),
        ("--order-id", Takes::I64),
        ("--side", Takes::OneOf(&["bid", "ask"])),
        ("--out-dir", Takes::Text),
    ];

    /// The command line of a bin with the subcommands `soak` and `version`,
    /// the value flags of `VALUES` and the switch `--ioc`.
    fn cli(args: &[&str]) -> anyhow::Result<CliArgs> {
        let argv: Vec<String> = args.iter().map(ToString::to_string).collect();
        CliArgs::parse(&argv, &["soak", "version"], VALUES, &["--ioc"])
    }

    #[test]
    fn a_command_line_is_a_subcommand_then_flags_and_switches() {
        let line = cli(&[
            "drv-probe",
            "soak",
            "--minutes",
            "2",
            "--ioc",
            "--offset-pct",
            "-5",
        ])
        .expect("parses");
        assert_eq!(line.subcommand(), "soak");
        assert_eq!(line.value("--minutes"), Some("2"));
        assert_eq!(line.u64("--minutes"), Some(2));
        assert_eq!(line.required("--offset-pct").expect("given"), "-5");
        assert_eq!(line.f64("--offset-pct"), Some(-5.0));
        assert!(line.switch("--ioc"));

        let bare = cli(&["drv-probe", "version"]).expect("parses");
        assert_eq!(bare.subcommand(), "version");
        assert_eq!(
            (bare.value("--offset-pct"), bare.f64("--offset-pct")),
            (None, None)
        );
        assert_eq!(bare.i64("--order-id"), None);
        assert!(!bare.switch("--ioc"));
        let err = bare.required("--offset-pct").expect_err("absent");
        assert_eq!(err.to_string(), "missing required --offset-pct <value>");
    }

    /// A line without its subcommand ran the default one (`drv-probe
    /// --minutes 2` ran `version`), and a first argument that is not one
    /// was echoed. Neither is read.
    #[test]
    fn the_subcommand_is_one_the_bin_declares() {
        for (args, says) in [
            (&["drv"][..], "a subcommand is required (soak|version)"),
            (
                &["drv", "--minutes", "2"],
                "a subcommand is required (soak|version)",
            ),
            (
                &["drv", "sk-SECRET", "--minutes", "2"],
                "argument 1 is not a subcommand of this tool (soak|version)",
            ),
        ] {
            let err = cli(args).expect_err("refused").to_string();
            assert_eq!(err, says, "{args:?}");
        }
        // A bin without subcommands takes no first word.
        let argv: Vec<String> = ["drv", "soak"].iter().map(ToString::to_string).collect();
        let err = CliArgs::parse(&argv, &[], VALUES, &[]).expect_err("refused");
        assert_eq!(
            err.to_string(),
            "argument 1 is neither the subcommand, a flag nor a flag's value"
        );
    }

    /// A value is checked when the line is parsed, before the bin's first
    /// read: `--offset-pct NaN` priced an ask at 0, and `--out-dir ""` was
    /// a directory.
    #[test]
    fn a_value_a_flag_does_not_take_is_an_error_and_is_not_echoed() {
        for (flag, values, says) in [
            (
                "--offset-pct",
                &["NaN", "inf", "-inf", "1e999", "sk-SECRET", ""][..],
                "--offset-pct needs a finite number",
            ),
            (
                "--minutes",
                &["2.5", "-1", "18446744073709551616", "sk-SECRET"],
                "--minutes needs a whole number",
            ),
            (
                "--order-id",
                &["7.0", "9223372036854775808", "sk-SECRET"],
                "--order-id needs an integer",
            ),
            (
                "--side",
                &["BID", "sk-SECRET", ""],
                "--side needs one of bid|ask",
            ),
            ("--out-dir", &[""], "--out-dir needs a value"),
            ("--rpc-url", &[""], "--rpc-url needs a value"),
        ] {
            for value in values {
                let err = cli(&["drv", "soak", flag, value])
                    .expect_err("refused")
                    .to_string();
                assert_eq!(err, says, "{flag} {value:?}");
            }
        }
        let line = cli(&["drv", "soak", "--order-id", "-7", "--side", "ask"]).expect("parses");
        assert_eq!(
            (line.i64("--order-id"), line.value("--side")),
            (Some(-7), Some("ask"))
        );
    }

    /// Each of these was read as nothing, and the run went on with a
    /// default: `--instr=1` sent an order to instrument 0, `--ioc=1` left
    /// one resting.
    #[test]
    fn an_argument_that_would_not_be_read_is_an_error() {
        for (args, says) in [
            (
                &["drv", "soak", "--minutes=2"][..],
                "--minutes=<value> is not read: write --minutes <value>",
            ),
            (&["drv", "soak", "--ioc=1"], "--ioc takes no value"),
            (
                &["drv", "soak", "--minute", "2"],
                "--minute is not a flag of this tool",
            ),
            (
                &["drv", "soak", "--iok=sk-SECRET"],
                "--iok is not a flag of this tool",
            ),
            (&["drv", "soak", "--minutes"], "--minutes needs a value"),
            (
                &["drv", "soak", "--minutes", "--ioc"],
                "--minutes needs a value",
            ),
            (
                &["drv", "soak", "--minutes", "2", "--minutes", "3"],
                "--minutes is given more than once",
            ),
            (
                &["drv", "soak", "--ioc", "--ioc"],
                "--ioc is given more than once",
            ),
            (
                &["drv", "soak", "--ioc", "sk-SECRET"],
                "argument 3 is neither the subcommand, a flag nor a flag's value",
            ),
            (
                &["drv", "--ioc", "soak"],
                "argument 2 is neither the subcommand, a flag nor a flag's value",
            ),
        ] {
            let err = cli(args).expect_err("refused").to_string();
            assert_eq!(err, says, "{args:?}");
        }
    }

    #[test]
    #[should_panic(expected = "--qty is not declared a value flag")]
    fn reading_a_value_flag_the_bin_did_not_declare_panics() {
        let _ = cli(&["drv", "soak"]).expect("parses").value("--qty");
    }

    #[test]
    #[should_panic(expected = "--offset-pct is not declared U64")]
    fn reading_a_number_as_another_kind_than_declared_panics() {
        let _ = cli(&["drv", "soak"]).expect("parses").u64("--offset-pct");
    }

    #[test]
    #[should_panic(expected = "--flatten is not declared a switch")]
    fn reading_a_switch_the_bin_did_not_declare_panics() {
        let _ = cli(&["drv", "soak"]).expect("parses").switch("--flatten");
    }

    #[test]
    fn endpoint_flags_override_both_configs() {
        let args = cli(&[
            "drv-probe",
            "soak",
            "--rpc-url",
            "https://rpc.example",
            "--minutes",
            "2",
            "--ws-url",
            "wss://rpc.example",
            "--api-key-file",
            "/secrets/provider-key",
        ])
        .expect("flags")
        .endpoint();
        let data = DeriverseDataClientConfig::default().with_endpoint(&args);
        let exec = DeriverseExecClientConfig::default().with_endpoint(&args);
        for (rpc, ws, key) in [
            (
                data.effective_rpc_url(),
                data.effective_ws_url(),
                data.api_key_path,
            ),
            (
                exec.effective_rpc_url(),
                exec.effective_ws_url(),
                exec.api_key_path,
            ),
        ] {
            assert_eq!(rpc, "https://rpc.example");
            assert_eq!(ws, "wss://rpc.example");
            assert_eq!(key, Some(PathBuf::from("/secrets/provider-key")));
        }
    }

    #[test]
    fn absent_endpoint_flags_leave_the_config() {
        let args = cli(&["drv-probe", "version"]).expect("flags").endpoint();
        assert_eq!(args, EndpointArgs::default());
        let data = DeriverseDataClientConfig::default().with_endpoint(&args);
        assert_eq!(data.effective_rpc_url(), DEFAULT_RPC_HTTP_URL);
        assert_eq!(data.effective_ws_url(), DEFAULT_RPC_WS_URL);
        assert_eq!(data.api_key_path, None);
    }

    #[test]
    fn an_endpoint_flag_without_a_value_is_an_error() {
        for args in [
            &["drv-probe", "version", "--api-key-file"][..],
            &[
                "drv-probe",
                "version",
                "--rpc-url",
                "--ws-url",
                "wss://rpc.example",
            ],
        ] {
            let err = cli(args).expect_err("missing value").to_string();
            assert!(err.ends_with("needs a value"), "{err}");
        }
    }

    /// The expiry proof reads the block height at this commitment, and it
    /// is a proof only on a finalized bank; the node also refuses
    /// `getTransaction` at `processed`. The data feed is a latency hint and
    /// may read there.
    #[test]
    fn the_exec_config_builds_no_client_at_processed() {
        for (commitment, builds) in [
            (Commitment::Processed, false),
            (Commitment::Confirmed, true),
            (Commitment::Finalized, true),
        ] {
            let exec = DeriverseExecClientConfig {
                commitment,
                ..Default::default()
            };
            assert_eq!(exec.rpc_client().is_ok(), builds, "{commitment:?}");
        }
        let err = DeriverseExecClientConfig {
            commitment: Commitment::Processed,
            ..Default::default()
        }
        .rpc_client()
        .map(|_| ())
        .expect_err("processed");
        assert!(err.to_string().contains("processed"), "{err}");
        let data = DeriverseDataClientConfig {
            commitment: Commitment::Processed,
            ..Default::default()
        };
        assert!(data.rpc_client().is_ok());
    }

    /// Nautilus's HTTP client ends a request at `now + timeout`: at zero
    /// every call fails with a timeout, and its request may still be sent.
    #[test]
    fn neither_config_builds_a_client_at_an_http_timeout_of_zero() {
        for (secs, builds) in [(0, false), (1, true)] {
            let data = DeriverseDataClientConfig {
                http_timeout_secs: secs,
                ..Default::default()
            };
            let exec = DeriverseExecClientConfig {
                http_timeout_secs: secs,
                ..Default::default()
            };
            for (config, built) in [
                ("data", data.rpc_client().map(|_| ())),
                ("exec", exec.rpc_client().map(|_| ())),
            ] {
                assert_eq!(built.is_ok(), builds, "{config} at {secs}");
                if let Err(e) = built {
                    assert!(e.to_string().contains("http_timeout_secs is 0"), "{e}");
                }
            }
        }
    }

    /// `--rpc-url=https://p` was read as no flag at all, and of two
    /// `--rpc-url` the second was dropped: both ran on a default endpoint.
    #[test]
    fn an_endpoint_flag_joined_to_its_value_or_repeated_is_an_error() {
        for (args, says) in [
            (
                &["drv-probe", "version", "--rpc-url=https://rpc.example"][..],
                "--rpc-url=",
            ),
            (
                &["drv-probe", "soak", "--ws-url=wss://rpc.example"],
                "--ws-url=",
            ),
            (
                &["drv-probe", "soak", "--api-key-file=/secrets/k"],
                "--api-key-file=",
            ),
            (
                &[
                    "drv-probe",
                    "version",
                    "--rpc-url",
                    "https://a.example",
                    "--rpc-url",
                    "https://b.example",
                ],
                "--rpc-url is given more than once",
            ),
        ] {
            let err = cli(args).expect_err("refused").to_string();
            assert!(err.contains(says), "{args:?}: {err}");
        }
    }

    /// A file that is not there: a builder errs exactly when it reads the
    /// key, and only a key that was read can be sent.
    fn unreadable_key() -> Option<PathBuf> {
        Some(PathBuf::from("/nonexistent/provider-key"))
    }

    /// Reads at a keyed provider, feed on the default endpoint: the key
    /// stays with the provider. And the mirror.
    #[test]
    fn a_default_endpoint_is_built_without_the_key() {
        let reads_at_provider = DeriverseDataClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(reads_at_provider.rpc_client().is_err(), "named: keyed");
        assert!(
            reads_at_provider.subscription_client().is_ok(),
            "the default websocket endpoint read the key"
        );
        let feed_at_provider = DeriverseDataClientConfig {
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(
            feed_at_provider.subscription_client().is_err(),
            "named: keyed"
        );
        assert!(
            feed_at_provider.rpc_client().is_ok(),
            "the default HTTP endpoint read the key"
        );
        let exec = DeriverseExecClientConfig {
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(
            exec.rpc_client().is_ok(),
            "the default HTTP endpoint read the key"
        );
        assert!(exec.subscription_client().is_err(), "named: keyed");
        let exec_reads_at_provider = DeriverseExecClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(exec_reads_at_provider.rpc_client().is_err(), "named: keyed");
        assert!(
            exec_reads_at_provider.subscription_client().is_ok(),
            "the default websocket endpoint read the key"
        );
    }

    /// A key and no endpoint named: nothing to send it to but a default.
    #[test]
    fn a_key_with_no_endpoint_named_is_an_error() {
        let key_path = std::env::temp_dir().join(format!("{}-apikey-nowhere", std::process::id()));
        std::fs::write(&key_path, "k-9d4e-secret\n").expect("write key file");
        let data = DeriverseDataClientConfig {
            api_key_path: Some(key_path.clone()),
            ..Default::default()
        };
        let exec = DeriverseExecClientConfig {
            api_key_path: Some(key_path),
            ..Default::default()
        };
        for err in [
            data.rpc_client().map(|_| ()).expect_err("data rpc"),
            data.subscription_client().map(|_| ()).expect_err("data ws"),
            exec.rpc_client().map(|_| ()).expect_err("exec rpc"),
            exec.subscription_client().map(|_| ()).expect_err("exec ws"),
        ] {
            let err = err.to_string();
            assert!(err.contains("api_key_path"), "{err}");
            assert!(!err.contains("9d4e"), "{err}");
        }
    }

    /// What a bin prints at start: the host of each endpoint and whether
    /// the key goes to it, and nothing else of the URL.
    #[test]
    fn endpoints_names_hosts_and_key_use_and_nothing_else_of_a_url() {
        let default = DeriverseDataClientConfig::default();
        assert_eq!(
            default.endpoints().expect("default"),
            "rpc rpc-mainnet.deriverse.io (no api key), ws rpc-mainnet.deriverse.io (no api key)"
        );
        let url = "https://user:pw-SECRET@rpc.example:8899/v1/path-SECRET?token=q-SECRET";
        let data = DeriverseDataClientConfig {
            rpc_url: Some(url.to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert_eq!(
            data.endpoints().expect("data"),
            "rpc rpc.example:8899 (api key), ws rpc-mainnet.deriverse.io (no api key)"
        );
        let exec = DeriverseExecClientConfig {
            rpc_url: Some(url.to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        // The execution client subscribes to the program's logs (spec §1.9
        // Hint): its config names the websocket as the data config does.
        let fallback = ", fallback api.mainnet-beta.solana.com (no api key)";
        assert_eq!(
            DeriverseExecClientConfig::default()
                .endpoints()
                .expect("exec default"),
            default.endpoints().expect("default") + fallback
        );
        assert_eq!(
            exec.endpoints().expect("exec"),
            data.endpoints().expect("data") + fallback
        );
        let feed_only = DeriverseExecClientConfig {
            fallback_rpc_url: None,
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert_eq!(
            feed_only.endpoints().expect("exec, feed only"),
            "rpc rpc-mainnet.deriverse.io (no api key), ws rpc.example (api key)"
        );
        let nowhere = DeriverseDataClientConfig {
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(nowhere.endpoints().is_err());
    }

    /// A send endpoint's key and no send endpoint: nothing to send it to.
    /// `send_rpc_client()` and `endpoints()` refuse it by the field's name;
    /// neither key's value is in that error, nor in the `Debug` of the
    /// config or of the clients it builds.
    #[test]
    fn a_send_key_without_a_send_endpoint_is_an_error_and_no_key_is_shown() {
        let file = |name: &str, key: &str| {
            let path = std::env::temp_dir().join(format!("{}-apikey-{name}", std::process::id()));
            std::fs::write(&path, format!("{key}\n")).expect("write key file");
            path
        };
        let read_key = file("shown-read", "k-read-71f0-secret");
        let send_key = file("shown-send", "k-send-6f3d-secret");
        let nowhere = DeriverseExecClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            api_key_path: Some(read_key.clone()),
            send_api_key_path: Some(send_key.clone()),
            ..Default::default()
        };
        for err in [
            nowhere.send_rpc_client().map(|_| ()).expect_err("send"),
            nowhere.endpoints().map(|_| ()).expect_err("endpoints"),
        ] {
            let err = err.to_string();
            assert!(err.starts_with("send_api_key_path is set"), "{err}");
            assert!(!err.contains("71f0") && !err.contains("6f3d"), "{err}");
        }
        let both = DeriverseExecClientConfig {
            send_rpc_url: Some("https://send.example".to_string()),
            ..nowhere
        };
        let shown = format!(
            "{both:?} {:?} {:?}",
            both.rpc_client().expect("read client"),
            both.send_rpc_client().expect("send client")
        );
        assert!(
            !shown.contains("71f0") && !shown.contains("6f3d"),
            "{shown}"
        );
    }

    /// The exec config names the send endpoint after the websocket when one
    /// is set: its host and whether its own key goes to it, and nothing
    /// else of its URL; `api_key_path` does not key it. A value that is not
    /// an absolute `http` or `https` URL is refused by the field's name.
    #[test]
    fn endpoints_names_the_send_endpoint_and_whether_its_own_key_goes_to_it() {
        let send = DeriverseExecClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            send_rpc_url: Some(
                "https://u:pw-SECRET@send.example:8443/v1-SECRET?t=q-SECRET".to_string(),
            ),
            fallback_rpc_url: None,
            ..Default::default()
        };
        assert_eq!(
            send.endpoints().expect("keyless send endpoint"),
            "rpc rpc.example (api key), ws rpc-mainnet.deriverse.io (no api key), send \
             send.example:8443 (no api key)"
        );
        let keyed = DeriverseExecClientConfig {
            send_api_key_path: unreadable_key(),
            ..send
        };
        assert_eq!(
            keyed.endpoints().expect("keyed send endpoint"),
            "rpc rpc.example (api key), ws rpc-mainnet.deriverse.io (no api key), send \
             send.example:8443 (api key)"
        );
        for value in ["sk_live_abc123", "wss://send.example", "foo://SECRET123"] {
            let config = DeriverseExecClientConfig {
                send_rpc_url: Some(value.to_string()),
                ..Default::default()
            };
            for refused in [
                config.endpoints().map(|_| ()),
                config.send_rpc_client().map(|_| ()),
            ] {
                let err = refused.expect_err("no send transport").to_string();
                assert!(err.starts_with("send_rpc_url"), "{value}: {err}");
                assert!(!err.contains(value), "{value}: {err}");
            }
        }
    }

    /// A key given where the URL goes parses as a host name. Such a value
    /// builds no transport, and the error names its field alone.
    #[test]
    fn a_value_that_is_not_an_absolute_url_is_refused_and_never_shown() {
        for value in [
            "sk_live_abc123",
            "apikey:SECRET123",
            "sk-live.abc123:8899",
            "/v1/sk_live_abc123",
            "foo://SECRET123",
            "https://",
            "not a url SECRET",
        ] {
            let reads = DeriverseDataClientConfig {
                rpc_url: Some(value.to_string()),
                ..Default::default()
            };
            let feed = DeriverseDataClientConfig {
                ws_url: Some(value.to_string()),
                ..Default::default()
            };
            let exec = DeriverseExecClientConfig {
                rpc_url: Some(value.to_string()),
                ..Default::default()
            };
            let exec_feed = DeriverseExecClientConfig {
                ws_url: Some(value.to_string()),
                ..Default::default()
            };
            for (field, refused) in [
                ("rpc_url", reads.endpoints().map(|_| ())),
                ("rpc_url", reads.rpc_client().map(|_| ())),
                ("ws_url", feed.endpoints().map(|_| ())),
                ("ws_url", feed.subscription_client().map(|_| ())),
                ("rpc_url", exec.endpoints().map(|_| ())),
                ("rpc_url", exec.rpc_client().map(|_| ())),
                ("ws_url", exec_feed.endpoints().map(|_| ())),
                ("ws_url", exec_feed.subscription_client().map(|_| ())),
            ] {
                let err = refused
                    .expect_err("a transport on a value that is not a URL")
                    .to_string();
                assert!(err.starts_with(field), "{value}: {err}");
                assert!(!err.contains(value), "{value}: {err}");
            }
        }
        // Each transport takes its own schemes.
        let crossed = DeriverseDataClientConfig {
            rpc_url: Some("wss://rpc.example".to_string()),
            ws_url: Some("https://rpc.example".to_string()),
            ..Default::default()
        };
        assert!(crossed.rpc_client().is_err());
        assert!(crossed.subscription_client().is_err());
    }

    /// A URL passes as the transports open it. The websocket library
    /// matches the scheme as typed, so `WSS://h` retried for ever; a port
    /// past 65535 reads as no port, so `wss://h:99999` opened 443; a URL
    /// without a host (`wss://:8900`) was retried for ever.
    #[test]
    fn a_url_the_transport_would_open_otherwise_is_refused() {
        // `http` and `https` are read in any case, by `Uri` and by the HTTP
        // client; `ws` and `wss` are not.
        let upper = DeriverseDataClientConfig {
            rpc_url: Some("HTTPS://rpc.example:8899".to_string()),
            ws_url: Some("WSS://rpc.example:8900".to_string()),
            ..Default::default()
        };
        upper.rpc_client().expect("an upper-case http scheme");
        assert!(upper.subscription_client().is_err());
        assert!(upper.endpoints().is_err());
        for (rpc, ws) in [
            ("https://rpc.example:99999", "wss://rpc.example:99999"),
            ("https://rpc.example:", "wss://rpc.example:"),
            ("https://u:pw@rpc.example:99999", "wss://u@rpc.example:x"),
            ("https://:8899", "wss://:8900"),
        ] {
            let config = DeriverseDataClientConfig {
                rpc_url: Some(rpc.to_string()),
                ws_url: Some(ws.to_string()),
                ..Default::default()
            };
            assert!(config.endpoints().is_err(), "{rpc}");
            assert!(config.rpc_client().is_err(), "{rpc}");
            assert!(config.subscription_client().is_err(), "{ws}");
        }
        let config = DeriverseDataClientConfig {
            rpc_url: Some("https://user:pw-SECRET@rpc.example/v1?t=q".to_string()),
            ws_url: Some("ws://[::1]:8900".to_string()),
            ..Default::default()
        };
        assert_eq!(
            config.endpoints().expect("a host without a port, and IPv6"),
            "rpc rpc.example (no api key), ws [::1]:8900 (no api key)"
        );
        config.rpc_client().expect("http client");
        config.subscription_client().expect("websocket client");
    }

    /// The two transport constructors are public: the rule is theirs.
    #[test]
    fn a_transport_built_without_a_config_checks_its_url() {
        for value in ["sk_live_abc123", "foo://SECRET123", "/v1/sk_live_abc123"] {
            let http = DeriverseRpcClient::new(
                value.to_string(),
                PROGRAM_ID.to_string(),
                Commitment::Confirmed,
                15,
                None,
            )
            .map(|_| ());
            let ws =
                DeriverseRpcSubscriptionClient::new(value.to_string(), Commitment::Confirmed, None)
                    .map(|_| ());
            for (field, refused) in [("rpc_url", http), ("ws_url", ws)] {
                let err = refused.expect_err("no transport").to_string();
                assert!(err.starts_with(field), "{value}: {err}");
                assert!(!err.contains(value), "{value}: {err}");
            }
        }
    }

    #[test]
    fn a_missing_api_key_file_fails_the_client_build_and_names_the_path() {
        let path = PathBuf::from("/nonexistent/provider-key");
        let config = DeriverseDataClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: Some(path.clone()),
            ..Default::default()
        };
        for err in [
            config.rpc_client().map(|_| ()).expect_err("rpc"),
            config.subscription_client().map(|_| ()).expect_err("ws"),
        ] {
            assert!(
                err.to_string().contains("/nonexistent/provider-key"),
                "{err}"
            );
        }
    }

    #[test]
    fn defaults_select_mainnet_and_spec_constants() {
        let d = DeriverseDataClientConfig::default();
        assert_eq!(d.effective_rpc_url(), "https://rpc-mainnet.deriverse.io");
        assert_eq!(d.effective_ws_url(), "wss://rpc-mainnet.deriverse.io");
        assert_eq!(d.effective_program_id(), PROGRAM_ID);
        assert_eq!(d.effective_program_version(), 1);
        assert_eq!(d.commitment, Commitment::Confirmed);
        let e = DeriverseExecClientConfig::default();
        assert_eq!(e.wire_leverage(), 0);
        assert!(e.keypair_path.is_none());
        assert_eq!(e.signature_poll_interval_ms, 500);
        assert_eq!(e.blockhash_refresh_ms, 0);
        assert_eq!(e.order_state_interval_secs, 5);
        assert!(!e.memo_tag);
        assert_eq!((e.send_rpc_url, e.send_api_key_path), (None, None));
        assert_eq!(e.fallback_rpc_url.as_deref(), Some(FALLBACK_RPC_HTTP_URL));
        assert_eq!(
            (e.fallback_api_key_path, e.fallback_after_ms),
            (None, 2_000)
        );
        assert!(!e.skip_preflight);
    }

    /// Spec §2.5: the fallback endpoint is Solana's public one unless the
    /// config names another or none; it is none when it is the read
    /// endpoint itself, and the default, a mainnet endpoint, is none for
    /// another program.
    #[test]
    fn the_fallback_endpoint_is_the_default_a_named_one_or_none() {
        use crate::common::consts::DEVNET_PROGRAM_ID;
        let named = "https://spare.example/v1?t=q-SECRET";
        let devnet = Some(DEVNET_PROGRAM_ID.to_string());
        for (url, rpc_url, program_id, host) in [
            (
                Some(FALLBACK_RPC_HTTP_URL),
                None,
                None,
                Some("api.mainnet-beta.solana.com"),
            ),
            (Some(named), None, None, Some("spare.example")),
            (None, None, None, None),
            (
                Some(FALLBACK_RPC_HTTP_URL),
                Some(FALLBACK_RPC_HTTP_URL),
                None,
                None,
            ),
            (Some(DEFAULT_RPC_HTTP_URL), None, None, None),
            (Some(FALLBACK_RPC_HTTP_URL), None, devnet.clone(), None),
            (Some(named), None, devnet, Some("spare.example")),
        ] {
            let case = format!("{url:?} beside {rpc_url:?}, {program_id:?}");
            let config = DeriverseExecClientConfig {
                fallback_rpc_url: url.map(str::to_string),
                rpc_url: rpc_url.map(str::to_string),
                program_id,
                ..Default::default()
            };
            let client = config.fallback_rpc_client().expect("client");
            assert_eq!(client.is_some(), host.is_some(), "{case}");
            let line = config.endpoints().expect("endpoints");
            let shown = line.split_once(", fallback ").map(|(_, shown)| shown);
            let wanted = host.map(|host| format!("{host} (no api key)"));
            assert_eq!(shown, wanted.as_deref(), "{case}");
        }
    }

    /// Spec §2.5: the read endpoint is the fallback one of a send endpoint
    /// that is another.
    #[test]
    fn the_read_endpoint_is_the_fallback_of_another_send_endpoint() {
        let read = "https://read.example";
        for (send, in_force) in [
            (None, false),
            (Some(read), false),
            (Some("https://send.example"), true),
        ] {
            let config = DeriverseExecClientConfig {
                rpc_url: Some(read.to_string()),
                send_rpc_url: send.map(str::to_string),
                fallback_rpc_url: Some(read.to_string()),
                ..Default::default()
            };
            let client = config.fallback_rpc_client().expect("client");
            assert_eq!(client.is_some(), in_force, "{send:?}");
            let line = config.endpoints().expect("endpoints");
            let shown = line.ends_with(", fallback read.example (no api key)");
            assert_eq!(shown, in_force, "{send:?}: {line}");
        }
    }

    /// Spec §2.5: a fallback key without a named endpoint of its own, a
    /// wait below the least, and a URL that is not one are errors that
    /// name the field and echo no value.
    #[test]
    fn a_fallback_endpoint_that_cannot_be_one_is_refused() {
        let named = || Some("https://spare.example".to_string());
        for url in [None, Some(FALLBACK_RPC_HTTP_URL.to_string())] {
            let config = DeriverseExecClientConfig {
                fallback_rpc_url: url,
                fallback_api_key_path: unreadable_key(),
                ..Default::default()
            };
            for e in [
                config
                    .fallback_rpc_client()
                    .map(|_| ())
                    .expect_err("client"),
                config.endpoints().map(|_| ()).expect_err("endpoints"),
            ] {
                assert!(e.to_string().starts_with("fallback_api_key_path"), "{e}");
            }
        }
        let keyed = DeriverseExecClientConfig {
            fallback_rpc_url: named(),
            fallback_api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(
            keyed.fallback_rpc_client().is_err(),
            "its key file is read, and cannot be"
        );
        assert!(keyed.endpoints().expect("endpoints").ends_with("(api key)"));
        for (after_ms, taken) in [(0, false), (99, false), (100, true)] {
            let config = DeriverseExecClientConfig {
                fallback_rpc_url: named(),
                fallback_after_ms: after_ms,
                ..Default::default()
            };
            assert_eq!(config.fallback_rpc_client().is_ok(), taken, "{after_ms} ms");
        }
        for url in ["spare.example", "wss://spare.example", "https://u:pw@"] {
            let config = DeriverseExecClientConfig {
                fallback_rpc_url: Some(url.to_string()),
                ..Default::default()
            };
            for e in [
                config.fallback_rpc_client().map(|_| ()).expect_err(url),
                config.endpoints().map(|_| ()).expect_err(url),
            ] {
                let e = e.to_string();
                assert!(e.starts_with("fallback_rpc_url"), "{e}");
                assert!(!e.contains("pw"), "{e}");
            }
        }
    }

    #[test]
    fn devnet_selection_is_both_overrides() {
        use crate::common::consts::{DEVNET_PROGRAM_ID, DEVNET_PROGRAM_VERSION};
        let d = DeriverseDataClientConfig {
            program_id: Some(DEVNET_PROGRAM_ID.to_string()),
            program_version: Some(DEVNET_PROGRAM_VERSION),
            ..Default::default()
        };
        assert_eq!(d.effective_program_id(), DEVNET_PROGRAM_ID);
        assert_eq!(d.effective_program_version(), 7);
    }

    #[test]
    fn debug_shows_path_not_key_material() {
        // keypair_path is a PATH — visible by design; no key bytes exist in
        // the config at all, so derived Debug cannot leak them.
        let e = DeriverseExecClientConfig {
            keypair_path: Some(PathBuf::from("secrets/deriverse-wallet-keypair.json")),
            ..Default::default()
        };
        let s = format!("{e:?}");
        assert!(s.contains("deriverse-wallet-keypair.json"));
    }
}
