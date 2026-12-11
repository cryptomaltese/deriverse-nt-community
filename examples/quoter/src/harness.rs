//! The node around a strategy: building it (the Deriverse data client, the
//! data clients of the reference when one is given, and the execution client
//! when a keypair is given, every engine at its default), driving it with
//! this process's own signal handling, and reading the orders outstanding on
//! the instrument when it stops.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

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

use crate::exit::{ids, outstanding, removal_command};
use crate::ledger::Side;
use crate::reference::Reference;

pub const INSTRUMENT_ID: &str = "WSOL-USDC.DERIVERSE";
pub const ACCOUNT_ID: &str = "DERIVERSE-001";
const TRADER_ID: &str = "DRV-QUOTER-001";

/// The node: the data client, with `reference` the data clients it adds
/// (`Reference::add_clients`), and with `keypair` the execution client.
pub fn build_node(
    endpoint: &EndpointArgs,
    keypair: Option<&Path>,
    reference: Option<&dyn Reference>,
) -> anyhow::Result<LiveNode> {
    let data_config = DeriverseDataClientConfig::default().with_endpoint(endpoint);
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
    if let Some(keypair) = keypair {
        let exec_config = DeriverseExecClientConfig {
            keypair_path: Some(keypair.to_path_buf()),
            ..Default::default()
        }
        .with_endpoint(endpoint);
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
                if first.is_some() {
                    eprintln!("drv-quoter: second signal: stopping the node now");
                    break;
                }
                eprintln!(
                    "drv-quoter: signal: the strategy exits (mass cancel); a second one stops the \
                     node at once"
                );
                interrupt.store(true, Relaxed);
                first = Some(tokio::time::Instant::now());
            }
            if is_done() {
                break;
            }
            if first.is_some_and(|t| t.elapsed() >= grace) {
                eprintln!("drv-quoter: the strategy did not end within {grace:?} of the signal");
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
