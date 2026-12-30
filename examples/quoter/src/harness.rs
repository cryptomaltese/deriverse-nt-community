//! The node around a strategy: building it (the Deriverse data client, the
//! data clients of the reference when one is given, and the execution client
//! when a keypair is given, every engine at its default), driving it with
//! this process's own signal handling, and reading the orders outstanding on
//! the instrument when it stops.

use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use deriverse_nt::common::enums::Commitment;
use deriverse_nt::config::{DeriverseDataClientConfig, DeriverseExecClientConfig, EndpointArgs};
use deriverse_nt::factories::{DeriverseDataClientFactory, DeriverseExecutionClientFactory};
use nautilus_common::cache::Cache;
use nautilus_common::enums::Environment;
use nautilus_live::node::{LiveNode, NodeRunMode};
use nautilus_model::enums::OrderSide;
use nautilus_model::identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId};
use nautilus_model::orders::{Order, OrderAny};
use serde_json::{json, Value};
use tokio::signal::unix::{signal, SignalKind};

use crate::cli::{SendArgs, NO_FALLBACK};
use crate::config::Config;
use crate::exit::{ids, outstanding, removal_command};
use crate::ledger::Side;
use crate::reference::Reference;

pub const INSTRUMENT_ID: &str = "WSOL-USDC.DERIVERSE";
pub const ACCOUNT_ID: &str = "DERIVERSE-001";
const TRADER_ID: &str = "DRV-QUOTER-001";

/// The execution client's config for `keypair`: the adapter's defaults,
/// the send and fallback endpoints of `send`, and with `cfg` (a `run`) its compute-unit
/// limit and price, its blockhash refresh, its signature poll interval, its
/// `skip_preflight` and its `commitment`.
#[must_use]
pub fn exec_config(
    keypair: &Path,
    cfg: Option<&Config>,
    send: &SendArgs,
) -> DeriverseExecClientConfig {
    let mut exec = DeriverseExecClientConfig {
        keypair_path: Some(keypair.to_path_buf()),
        send_rpc_url: send.rpc_url.clone(),
        send_api_key_path: send.api_key_path.clone(),
        fallback_api_key_path: send.fallback_api_key_path.clone(),
        ..Default::default()
    };
    if let Some(url) = &send.fallback_rpc_url {
        exec.fallback_rpc_url = (url != NO_FALLBACK).then(|| url.clone());
    }
    if let Some(ms) = send.fallback_after_ms {
        exec.fallback_after_ms = ms;
    }
    if let Some(cfg) = cfg {
        exec.compute_unit_limit = cfg.compute_unit_limit;
        exec.priority_fee_microlamports = cfg.priority_fee_microlamports;
        exec.blockhash_refresh_ms = cfg.blockhash_refresh_ms;
        exec.signature_poll_interval_ms = cfg.signature_poll_interval_ms;
        exec.skip_preflight = cfg.skip_preflight;
        exec.commitment = cfg.commitment;
    }
    exec
}

/// The data client's config: the adapter's defaults, and with `cfg` (a
/// `dry-run` or a `run`) its `data_commitment`.
#[must_use]
pub fn data_config(cfg: Option<&Config>) -> DeriverseDataClientConfig {
    DeriverseDataClientConfig {
        commitment: cfg.map_or(Commitment::Confirmed, |c| c.data_commitment),
        ..Default::default()
    }
}

/// The node: the data client of `data`, with `reference` the data clients
/// it adds (`Reference::add_clients`), and with `exec` the execution client.
pub fn build_node(
    endpoint: &EndpointArgs,
    data: DeriverseDataClientConfig,
    exec: Option<DeriverseExecClientConfig>,
    reference: Option<&dyn Reference>,
) -> anyhow::Result<LiveNode> {
    let data_config = data.with_endpoint(endpoint);
    eprintln!("data {}", data_config.endpoints()?);
    let mut builder = LiveNode::builder(TraderId::from(TRADER_ID), Environment::Live)?
        .with_name("drv-quoter".to_string())
        .add_data_client(
            None,
            Box::new(DeriverseDataClientFactory),
            Box::new(data_config),
        )?;
    if let Some(reference) = reference {
        builder = reference.add_clients(builder)?;
    }
    if let Some(exec) = exec {
        let exec_config = exec.with_endpoint(endpoint);
        eprintln!("exec {}", exec_config.endpoints()?);
        builder = builder.add_exec_client(
            None,
            Box::new(DeriverseExecutionClientFactory::new(AccountId::from(
                ACCOUNT_ID,
            ))),
            Box::new(exec_config),
        )?;
    }
    builder.build()
}

/// Runs `node` until `is_done`, then stops it and waits for its end. SIGINT
/// or SIGTERM sets `interrupt` for the strategy to act on; a second one, or
/// `grace` after the first with the strategy not done, stops the node at
/// once.
pub async fn drive(
    node: &mut LiveNode,
    is_done: &dyn Fn() -> bool,
    interrupt: &AtomicBool,
    grace: Duration,
) -> anyhow::Result<()> {
    let handle = node.handle();
    let mut sigint = signal(SignalKind::interrupt())?;
    let mut sigterm = signal(SignalKind::terminate())?;
    let watchdog = async {
        let mut first: Option<tokio::time::Instant> = None;
        loop {
            let signalled = tokio::select! {
                _ = sigint.recv() => true,
                _ = sigterm.recv() => true,
                () = tokio::time::sleep(Duration::from_millis(250)) => false,
            };
            if signalled {
                let now = tokio::time::Instant::now();
                let mut err = std::io::stderr();
                if on_signal(&mut first, now, interrupt, &mut err) == Signalled::Stop {
                    break;
                }
            }
            if is_done() {
                break;
            }
            if first.is_some_and(|t| t.elapsed() >= grace) {
                say_err(&format!(
                    "drv-quoter: the strategy did not end within {grace:?} of the signal"
                ));
                break;
            }
        }
        handle.stop();
    };
    let running = node.run_with_mode(NodeRunMode::Hosted);
    tokio::pin!(running);
    tokio::select! {
        ran = &mut running => ran,
        () = watchdog => running.await,
    }
}

/// What a SIGINT or SIGTERM does to the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signalled {
    /// The first: the strategy exits, with its mass cancel.
    Exit,
    /// A later one: the node stops at once.
    Stop,
}

/// One signal at `now`: the first sets `interrupt` and `first`, a later one
/// stops the node; then it says so on `out`. The flag and `first` are set
/// before anything is written, and a write that fails (a closed pipe) is
/// ignored: the signal is acted on whatever becomes of its message.
pub fn on_signal<T: Copy>(
    first: &mut Option<T>,
    now: T,
    interrupt: &AtomicBool,
    out: &mut dyn Write,
) -> Signalled {
    if first.is_some() {
        say(out, "drv-quoter: second signal: stopping the node now");
        return Signalled::Stop;
    }
    interrupt.store(true, Relaxed);
    *first = Some(now);
    say(
        out,
        "drv-quoter: signal: the strategy exits (mass cancel); a second one stops the node at \
         once",
    );
    Signalled::Exit
}

/// Writes `line` to `out`; a write that fails (a closed pipe) is ignored.
pub fn say(out: &mut dyn Write, line: &str) {
    let _ = writeln!(out, "{line}");
}

/// [`say`] on stdout.
pub fn say_out(line: &str) {
    say(&mut std::io::stdout().lock(), line);
}

/// [`say`] on stderr.
pub fn say_err(line: &str) {
    say(&mut std::io::stderr().lock(), line);
}

/// An order outstanding on the instrument at the end (`outstanding_in`).
#[derive(Clone, Debug, PartialEq)]
pub struct OutstandingOrder {
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub side: Side,
    pub price: Option<f64>,
    pub leaves: f64,
    pub status: String,
    pub inflight: bool,
}

impl OutstandingOrder {
    fn of(o: &OrderAny, inflight: bool) -> Self {
        Self {
            client_order_id: o.client_order_id().to_string(),
            venue_order_id: o.venue_order_id().map(|v| v.to_string()),
            side: if o.order_side() == OrderSide::Sell {
                Side::Sell
            } else {
                Side::Buy
            },
            price: o.price().map(|p| p.as_f64()),
            leaves: o.leaves_qty().as_f64(),
            status: o.status().to_string(),
            inflight,
        }
    }

    pub fn json(&self, keypair: Option<&str>) -> Value {
        json!({
            "client_order_id": self.client_order_id,
            "venue_order_id": self.venue_order_id,
            "side": if self.side == Side::Buy { "bid" } else { "ask" },
            "price": self.price,
            "leaves": self.leaves,
            "status": self.status,
            "inflight": self.inflight,
            "removal": self.removal(keypair),
        })
    }

    fn removal(&self, keypair: Option<&str>) -> Option<String> {
        removal_command(keypair?, self.venue_order_id.as_deref()?, self.side)
    }

    /// One line: the order, its status and the adapter's command that
    /// removes it.
    pub fn line(&self, keypair: Option<&str>) -> String {
        let side = if self.side == Side::Buy { "bid" } else { "ask" };
        let head = format!(
            "{} {side} {} left at {:?}, {}, venue order {:?}",
            self.client_order_id, self.leaves, self.price, self.status, self.venue_order_id
        );
        match self.removal(keypair) {
            Some(cmd) => format!("{head}; if it still rests, remove it with: {cmd}"),
            None => format!(
                "{head}; no venue order id yet: read what the wallet has resting with \
                 `drv-exec-live gate0`"
            ),
        }
    }
}

/// The orders outstanding on the instrument in `cache`, as an exit waits
/// for them (`exit::outstanding`, `strategy` the command's): by client
/// order id.
pub fn outstanding_in(cache: &Cache, strategy: &StrategyId) -> Vec<OutstandingOrder> {
    let instrument = InstrumentId::from(INSTRUMENT_ID);
    let at = Some(&instrument);
    let ours = ids(&cache.client_order_ids(None, at, Some(strategy), None));
    let ours_closed = ids(&cache.client_order_ids_closed(None, at, Some(strategy), None));
    let open = ids(&cache.client_order_ids_open(None, at, None, None));
    let inflight = ids(&cache.client_order_ids_inflight(None, at, None, None));
    outstanding(&ours, &ours_closed, &open, &inflight)
        .iter()
        .filter_map(|id| {
            let order = cache.order(&ClientOrderId::from(id.as_str()))?;
            Some(OutstandingOrder::of(&order, inflight.contains(id)))
        })
        .collect()
}

/// The orders outstanding on the instrument in the node's cache.
pub fn outstanding_orders(node: &LiveNode, strategy: &StrategyId) -> Vec<OutstandingOrder> {
    let cache = node.kernel().cache();
    let cache = cache.borrow();
    outstanding_in(&cache, strategy)
}

/// The lines printed at the end: each order outstanding.
pub fn outstanding_lines(orders: &[OutstandingOrder], keypair: Option<&str>) -> Vec<String> {
    if orders.is_empty() {
        return vec![format!("no order outstanding on {INSTRUMENT_ID}")];
    }
    let mut lines = vec![format!(
        "{} order(s) outstanding on {INSTRUMENT_ID} (not closed in the node's cache):",
        orders.len()
    )];
    lines.extend(orders.iter().map(|o| format!("  {}", o.line(keypair))));
    lines
}

/// Whether a command ends clean (exit 0): its task succeeded, nothing is
/// outstanding and the node stopped clean.
pub fn clean_end(
    succeeded: bool,
    outstanding: &[OutstandingOrder],
    node: &anyhow::Result<()>,
) -> bool {
    succeeded && outstanding.is_empty() && node.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_core::{UnixNanos, UUID4};
    use nautilus_model::enums::TimeInForce;
    use nautilus_model::events::{OrderAccepted, OrderDenied, OrderEventAny, OrderSubmitted};
    use nautilus_model::identifiers::VenueOrderId;
    use nautilus_model::orders::MarketOrder;
    use nautilus_model::types::Quantity;

    const OURS: &str = "QUOTER-001";

    #[test]
    fn a_runs_execution_client_takes_the_configs_compute_budget() {
        let key = Path::new("/w/key.json");
        let adapter = DeriverseExecClientConfig::default();
        let example = include_str!("../config/example.toml");
        let text = example
            .replace("compute_unit_limit = 400000", "compute_unit_limit = 40000")
            .replace(
                "priority_fee_microlamports = 1000",
                "priority_fee_microlamports = 10000",
            );
        let cfg = crate::config::parse(&text).expect("config");
        let run = exec_config(key, Some(&cfg), &SendArgs::default());
        assert_eq!(run.keypair_path.as_deref(), Some(key));
        assert_eq!(
            (run.compute_unit_limit, run.priority_fee_microlamports),
            (40_000, 10_000)
        );
        // `rebalance` and `cancel-all` take no budget from a config.
        let oneshot = exec_config(key, None, &SendArgs::default());
        assert_eq!(oneshot.keypair_path.as_deref(), Some(key));
        assert_eq!(
            (
                oneshot.compute_unit_limit,
                oneshot.priority_fee_microlamports
            ),
            (
                adapter.compute_unit_limit,
                adapter.priority_fee_microlamports
            )
        );
    }

    #[test]
    fn a_runs_execution_client_takes_the_configs_blockhash_refresh() {
        let key = Path::new("/w/key.json");
        let example = include_str!("../config/example.toml");
        let text = example.replace("blockhash_refresh_ms = 0 ", "blockhash_refresh_ms = 400 ");
        assert_ne!(text, example);
        let cfg = crate::config::parse(&text).expect("config");
        let none = SendArgs::default();
        assert_eq!(
            exec_config(key, Some(&cfg), &none).blockhash_refresh_ms,
            400
        );
        // `rebalance` and `cancel-all` read a blockhash per transaction.
        assert_eq!(exec_config(key, None, &none).blockhash_refresh_ms, 0);
    }

    #[test]
    fn a_runs_execution_client_takes_the_configs_signature_poll_interval() {
        let key = Path::new("/w/key.json");
        let example = include_str!("../config/example.toml");
        let text = example.replace(
            "signature_poll_interval_ms = 500 ",
            "signature_poll_interval_ms = 250 ",
        );
        assert_ne!(text, example);
        let cfg = crate::config::parse(&text).expect("config");
        let none = SendArgs::default();
        assert_eq!(
            exec_config(key, Some(&cfg), &none).signature_poll_interval_ms,
            250
        );
        // `rebalance` and `cancel-all` poll at the adapter's default.
        assert_eq!(
            exec_config(key, None, &none).signature_poll_interval_ms,
            DeriverseExecClientConfig::default().signature_poll_interval_ms
        );
    }

    /// The config's `commitment` reaches the execution client of `run`, its
    /// `data_commitment` the data client of `dry-run` and `run`; `rebalance`
    /// and `cancel-all` take the adapter's defaults.
    #[test]
    fn the_commitment_keys_reach_the_execution_and_the_data_client() {
        let key = Path::new("/w/key.json");
        let none = SendArgs::default();
        let example = include_str!("../config/example.toml");
        let with = |exec: &str, data: &str| {
            let text = example
                .replace(
                    "\ncommitment = \"confirmed\"",
                    &format!("\ncommitment = \"{exec}\""),
                )
                .replace(
                    "\ndata_commitment = \"confirmed\"",
                    &format!("\ndata_commitment = \"{data}\""),
                );
            crate::config::parse(&text).expect("config")
        };
        for (exec, data, levels) in [
            (
                "finalized",
                "finalized",
                (Commitment::Finalized, Commitment::Finalized),
            ),
            (
                "finalized",
                "confirmed",
                (Commitment::Finalized, Commitment::Confirmed),
            ),
            (
                "confirmed",
                "finalized",
                (Commitment::Confirmed, Commitment::Finalized),
            ),
        ] {
            let cfg = with(exec, data);
            assert_eq!(
                (
                    exec_config(key, Some(&cfg), &none).commitment,
                    data_config(Some(&cfg)).commitment
                ),
                levels,
                "{exec} {data}"
            );
        }
        // Both keys absent: `confirmed`.
        let absent: String = example
            .lines()
            .filter(|l| !l.starts_with("commitment =") && !l.starts_with("data_commitment ="))
            .map(|l| format!("{l}\n"))
            .collect();
        assert_eq!(absent.lines().count() + 2, example.lines().count());
        let cfg = crate::config::parse(&absent).expect("config");
        assert_eq!(
            (
                exec_config(key, Some(&cfg), &none).commitment,
                data_config(Some(&cfg)).commitment
            ),
            (Commitment::Confirmed, Commitment::Confirmed)
        );
        assert_eq!(
            exec_config(key, None, &none).commitment,
            DeriverseExecClientConfig::default().commitment
        );
        assert_eq!(
            data_config(None).commitment,
            DeriverseDataClientConfig::default().commitment
        );
    }

    /// The quoter adds no check of the execution client's level:
    /// `commitment = "processed"` parses, and the adapter refuses the
    /// execution client's config it gives where it refuses one, at its RPC
    /// client; the other two words build it.
    #[test]
    fn a_processed_commitment_parses_and_the_adapter_refuses_it() {
        let key = Path::new("/w/key.json");
        let none = SendArgs::default();
        let example = include_str!("../config/example.toml");
        for (word, builds) in [
            ("processed", false),
            ("confirmed", true),
            ("finalized", true),
        ] {
            let text = example.replace(
                "\ncommitment = \"confirmed\"",
                &format!("\ncommitment = \"{word}\""),
            );
            let cfg = crate::config::parse(&text).expect(word);
            match exec_config(key, Some(&cfg), &none).rpc_client() {
                Ok(_) => assert!(builds, "{word}"),
                Err(e) => {
                    assert!(!builds, "{word}: {e:#}");
                    assert!(format!("{e:#}").contains("processed"), "{e:#}");
                }
            }
        }
    }

    /// The send endpoint's flags reach the execution client of every
    /// command that sends, and the config's `skip_preflight` that of `run`;
    /// the `exec` start-up line names the send endpoint's host and whether
    /// its key goes to it, never the key.
    #[test]
    fn the_send_endpoint_and_skip_preflight_reach_the_execution_client() {
        let key = Path::new("/w/key.json");
        let send_key =
            std::env::temp_dir().join(format!("{}-drv-quoter-send-key", std::process::id()));
        std::fs::write(&send_key, "k-send-4c7e-secret\n").expect("key file");
        let send = SendArgs {
            rpc_url: Some("https://send.example:8443/v1".to_owned()),
            api_key_path: Some(send_key.clone()),
            ..Default::default()
        };
        let example = include_str!("../config/example.toml");
        let text = example.replace("skip_preflight = false ", "skip_preflight = true ");
        assert_ne!(text, example);
        let cfg = crate::config::parse(&text).expect("config");
        let run = exec_config(key, Some(&cfg), &send);
        assert_eq!(
            (
                run.send_rpc_url.as_deref(),
                run.send_api_key_path.as_deref(),
                run.skip_preflight
            ),
            (
                Some("https://send.example:8443/v1"),
                Some(send_key.as_path()),
                true
            )
        );
        // `rebalance` and `cancel-all` send there too, preflighted.
        let oneshot = exec_config(key, None, &send);
        assert_eq!(oneshot.send_rpc_url, run.send_rpc_url);
        assert_eq!(oneshot.send_api_key_path, run.send_api_key_path);
        assert!(!oneshot.skip_preflight);
        // The `exec` line `build_node` prints.
        let line = run
            .with_endpoint(&EndpointArgs::default())
            .endpoints()
            .expect("endpoints");
        assert_eq!(
            line,
            "rpc rpc-mainnet.deriverse.io (no api key), ws rpc-mainnet.deriverse.io (no api \
             key), send send.example:8443 (api key), fallback api.mainnet-beta.solana.com (no \
             api key)"
        );
        assert!(!line.contains("4c7e"), "{line}");
        let unsent = exec_config(key, Some(&cfg), &SendArgs::default());
        assert_eq!(
            unsent.endpoints().expect("endpoints"),
            "rpc rpc-mainnet.deriverse.io (no api key), ws rpc-mainnet.deriverse.io (no api \
             key), fallback api.mainnet-beta.solana.com (no api key)"
        );
    }

    /// The fallback endpoint's flags reach the execution client of every
    /// command that sends; without them it has the adapter's default, and
    /// `--fallback-rpc-url none` leaves it without one.
    #[test]
    fn the_fallback_endpoint_is_the_adapter_s_a_named_one_or_none() {
        let key = Path::new("/w/key.json");
        let cfg = crate::config::parse(include_str!("../config/example.toml")).expect("config");
        for cfg in [None, Some(&cfg)] {
            let adapter = DeriverseExecClientConfig::default();
            let unset = exec_config(key, cfg, &SendArgs::default());
            assert!(unset.fallback_rpc_url.is_some());
            assert_eq!(unset.fallback_rpc_url, adapter.fallback_rpc_url);
            assert_eq!(unset.fallback_after_ms, adapter.fallback_after_ms);
            let named = SendArgs {
                fallback_rpc_url: Some("https://spare.example".to_owned()),
                fallback_api_key_path: Some("/k/spare-key".into()),
                fallback_after_ms: Some(750),
                ..Default::default()
            };
            let named = exec_config(key, cfg, &named);
            assert_eq!(
                (
                    named.fallback_rpc_url.as_deref(),
                    named.fallback_api_key_path.as_deref(),
                    named.fallback_after_ms
                ),
                (
                    Some("https://spare.example"),
                    Some(Path::new("/k/spare-key")),
                    750
                )
            );
            let none = SendArgs {
                fallback_rpc_url: Some(NO_FALLBACK.to_owned()),
                ..Default::default()
            };
            assert_eq!(exec_config(key, cfg, &none).fallback_rpc_url, None);
        }
    }

    /// A writer that notes, at each write, whether the interrupt was set,
    /// and fails each write when `fails` (a closed pipe).
    struct Probe<'a> {
        interrupt: &'a AtomicBool,
        set_at_write: Vec<bool>,
        fails: bool,
    }

    impl Write for Probe<'_> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.set_at_write.push(self.interrupt.load(Relaxed));
            if self.fails {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn the_first_signal_sets_the_interrupt_before_it_says_so_and_a_second_stops() {
        let interrupt = AtomicBool::new(false);
        let mut first = None;
        let mut out = Probe {
            interrupt: &interrupt,
            set_at_write: Vec::new(),
            fails: false,
        };
        assert_eq!(
            on_signal(&mut first, 7_u64, &interrupt, &mut out),
            Signalled::Exit
        );
        assert!(interrupt.load(Relaxed));
        assert_eq!(first, Some(7));
        assert!(!out.set_at_write.is_empty());
        assert!(
            out.set_at_write.iter().all(|set| *set),
            "{:?}",
            out.set_at_write
        );
        assert_eq!(
            on_signal(&mut first, 9, &interrupt, &mut out),
            Signalled::Stop
        );
        assert_eq!(first, Some(7));
    }

    #[test]
    fn a_signal_whose_message_cannot_be_written_still_sets_the_interrupt() {
        let interrupt = AtomicBool::new(false);
        let mut first = None;
        let mut out = Probe {
            interrupt: &interrupt,
            set_at_write: Vec::new(),
            fails: true,
        };
        assert_eq!(
            on_signal(&mut first, 7_u64, &interrupt, &mut out),
            Signalled::Exit
        );
        assert!(interrupt.load(Relaxed));
        assert_eq!(
            on_signal(&mut first, 8, &interrupt, &mut out),
            Signalled::Stop
        );
    }
    const OTHER: &str = "EXTERNAL";

    fn keys(strategy: &str, id: &str) -> (TraderId, StrategyId, InstrumentId, ClientOrderId) {
        (
            TraderId::from(TRADER_ID),
            StrategyId::from(strategy),
            InstrumentId::from(INSTRUMENT_ID),
            ClientOrderId::from(id),
        )
    }

    fn add(cache: &mut Cache, strategy: &str, id: &str) {
        let (t, s, i, c) = keys(strategy, id);
        let order = MarketOrder::new(
            t,
            s,
            i,
            c,
            OrderSide::Buy,
            Quantity::from("0.02"),
            TimeInForce::Ioc,
            UUID4::new(),
            UnixNanos::default(),
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        cache
            .add_order(OrderAny::Market(order), None, None, false)
            .expect("added");
    }

    fn submit(cache: &mut Cache, strategy: &str, id: &str) {
        let (t, s, i, c) = keys(strategy, id);
        let e = OrderSubmitted::new(
            t,
            s,
            i,
            c,
            AccountId::from(ACCOUNT_ID),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
        );
        cache
            .update_order(&OrderEventAny::Submitted(e))
            .expect("submitted");
    }

    #[test]
    fn the_list_at_the_end_is_every_order_the_exit_waits_for_with_its_status() {
        let mut cache = Cache::default();
        // O-1 INITIALIZED (neither open nor in flight), O-2 SUBMITTED (in
        // flight), O-3 DENIED (closed): ours. X-1 ACCEPTED: another
        // strategy's order open on the instrument.
        add(&mut cache, OURS, "O-1");
        add(&mut cache, OURS, "O-2");
        submit(&mut cache, OURS, "O-2");
        add(&mut cache, OURS, "O-3");
        let (t, s, i, c) = keys(OURS, "O-3");
        let denied = OrderDenied::new(
            t,
            s,
            i,
            c,
            "test".into(),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
        );
        cache
            .update_order(&OrderEventAny::Denied(denied))
            .expect("denied");
        add(&mut cache, OTHER, "X-1");
        submit(&mut cache, OTHER, "X-1");
        let (t, s, i, c) = keys(OTHER, "X-1");
        let accepted = OrderAccepted::new(
            t,
            s,
            i,
            c,
            VenueOrderId::from("0-700"),
            AccountId::from(ACCOUNT_ID),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
        );
        cache
            .update_order(&OrderEventAny::Accepted(accepted))
            .expect("accepted");

        let list = outstanding_in(&cache, &StrategyId::from(OURS));
        let got: Vec<(&str, &str, bool)> = list
            .iter()
            .map(|o| (o.client_order_id.as_str(), o.status.as_str(), o.inflight))
            .collect();
        assert_eq!(
            got,
            vec![
                ("O-1", "INITIALIZED", false),
                ("O-2", "SUBMITTED", true),
                ("X-1", "ACCEPTED", false),
            ]
        );
        let lines = outstanding_lines(&list, Some("/w/key.json"));
        assert_eq!(lines.len(), 4);
        assert!(
            lines[0].starts_with("3 order(s) outstanding"),
            "{}",
            lines[0]
        );
        assert!(lines[1].contains("INITIALIZED"), "{}", lines[1]);
        assert!(lines[3].contains("ACCEPTED"), "{}", lines[3]);
        assert!(
            lines[3].contains(
                "drv-spot-order cancel --keypair /w/key.json --instr 0 --side bid --order-id 700"
            ),
            "{}",
            lines[3]
        );
        // A list that is not empty is no clean end.
        assert!(!clean_end(true, &list, &Ok(())));
        assert!(clean_end(true, &[], &Ok(())));
        assert!(!clean_end(false, &[], &Ok(())));
        assert!(!clean_end(true, &[], &Err(anyhow::anyhow!("node"))));
        // The strategy's orders all closed, none open: nothing outstanding.
        let mut quiet = Cache::default();
        add(&mut quiet, OURS, "O-9");
        let (t, s, i, c) = keys(OURS, "O-9");
        let denied = OrderDenied::new(
            t,
            s,
            i,
            c,
            "test".into(),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
        );
        quiet
            .update_order(&OrderEventAny::Denied(denied))
            .expect("denied");
        let none = outstanding_in(&quiet, &StrategyId::from(OURS));
        assert!(none.is_empty());
        assert_eq!(
            outstanding_lines(&none, None),
            vec![format!("no order outstanding on {INSTRUMENT_ID}")]
        );
    }
}
