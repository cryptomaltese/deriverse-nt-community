//! One `LiveNode` at its default config around the Deriverse data and
//! execution clients, and one strategy that sends one order on the first
//! quote. Mainnet `WSOL-USDC.DERIVERSE`; at most one order per run, and the
//! two IOC commands spend real funds.
//!
//!   cargo run --release --example drv-node -- <ioc-nomatch|ioc-fill|post-only>
//!       --keypair <path> [--rpc-url <url>] [--ws-url <url>] [--api-key-file <path>]
//!
//! | Command | Order | Passes on |
//! |---|---|---|
//! | `ioc-nomatch` | LIMIT IOC BUY `QTY` at best bid × 0.95 | `Submitted`, `Canceled`, or `Submitted`, `Accepted`, `Canceled`; nothing filled |
//! | `ioc-fill` | LIMIT IOC BUY `QTY` at best ask × 1.01 | `Submitted`, `Accepted`, `Filled` × k ≥ 1; the cached order `FILLED` for `QTY` |
//! | `post-only` | LIMIT IOC BUY `QTY`, post-only, at best bid × 0.95 | `Denied(UNSUPPORTED_POST_ONLY)` alone, in `on_order_denied`; nothing sent |
//!
//! Each step is recorded in the strategy callback of its name. The run
//! prints `drv-node <command>: <steps>`, whatever the node's end, then `PASS`
//! or `FAIL: <why>`, and exits 0 iff it passed and the node stopped clean.
//! Ctrl-C stops the node.

use std::cell::RefCell;
use std::fmt;
use std::process::ExitCode;
use std::rc::Rc;
use std::time::Duration;

use anyhow::Context;
use nautilus_common::actor::DataActor;
use nautilus_common::enums::Environment;
use nautilus_live::node::LiveNode;
use nautilus_model::data::QuoteTick;
use nautilus_model::enums::{OrderSide, OrderStatus, TimeInForce};
use nautilus_model::events::{
    OrderAccepted, OrderCanceled, OrderDenied, OrderFilled, OrderRejected, OrderSubmitted,
};
use nautilus_model::identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId};
use nautilus_model::orders::Order;
use nautilus_model::types::{Price, Quantity};
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyConfig, StrategyCore};

use deriverse_nt::config::{CliArgs, DeriverseDataClientConfig, DeriverseExecClientConfig, Takes};
use deriverse_nt::factories::{DeriverseDataClientFactory, DeriverseExecutionClientFactory};

const USAGE: &str = "drv-node <ioc-nomatch|ioc-fill|post-only> --keypair <path>";
const SUBCOMMANDS: &[&str] = &["ioc-nomatch", "ioc-fill", "post-only"];
const INSTRUMENT_ID: &str = "WSOL-USDC.DERIVERSE";
const CID: &str = "O-DRV-NODE";
/// The instrument's minimum quantity (venue error 130 below it).
const QTY: f64 = 0.02;
const MAX_NOTIONAL_USD: f64 = 4.0;
/// From process start to the order's last event: connect, the first quote,
/// and an unconfirmed transaction's expiry proof.
const RUN_WAIT: Duration = Duration::from_secs(480);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Rung {
    IocNomatch,
    IocFill,
    PostOnly,
}

/// What the strategy saw.
#[derive(Debug, Default)]
struct Run {
    steps: Vec<String>,
    /// The cached order after its last event: status and filled quantity.
    order: Option<(OrderStatus, Quantity)>,
    /// The order was not sent, and why.
    refused: Option<String>,
    done: bool,
}

struct OneOrder {
    core: StrategyCore,
    rung: Rung,
    instrument_id: InstrumentId,
    sent: bool,
    run: Rc<RefCell<Run>>,
}

impl OneOrder {
    fn step(&mut self, step: String, last: bool) {
        let order = self
            .cache()
            .order(&ClientOrderId::from(CID))
            .map(|o| (o.status(), o.filled_qty(), o.is_closed()));
        let mut run = self.run.borrow_mut();
        run.steps.push(step);
        run.order = order.map(|(status, filled, _)| (status, filled));
        run.done = last || order.is_some_and(|(_, _, closed)| closed);
    }
}

nautilus_strategy!(OneOrder, {
    fn on_order_denied(&mut self, event: OrderDenied) {
        self.step(format!("Denied({})", event.reason), true);
    }

    fn on_order_submitted(&mut self, _event: OrderSubmitted) {
        self.step("Submitted".to_owned(), false);
    }

    fn on_order_accepted(&mut self, _event: OrderAccepted) {
        self.step("Accepted".to_owned(), false);
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.step(format!("Rejected({})", event.reason), true);
    }

    fn on_order_canceled(&mut self, _event: &OrderCanceled) {
        self.step("Canceled".to_owned(), true);
    }

    fn on_order_filled(&mut self, _event: &OrderFilled) {
        self.step("Filled".to_owned(), false);
    }
});

impl fmt::Debug for OneOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OneOrder")
            .field("rung", &self.rung)
            .finish_non_exhaustive()
    }
}

impl DataActor for OneOrder {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(self.instrument_id, None, None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if self.sent {
            return Ok(());
        }
        self.sent = true;
        let (px, tif, post_only) = match self.rung {
            Rung::IocNomatch => (quote.bid_price.as_f64() * 0.95, TimeInForce::Ioc, false),
            Rung::IocFill => (quote.ask_price.as_f64() * 1.01, TimeInForce::Ioc, false),
            // Post-only rests only as LIMIT + GTC: on an IOC it is denied.
            Rung::PostOnly => (quote.bid_price.as_f64() * 0.95, TimeInForce::Ioc, true),
        };
        if QTY * px > MAX_NOTIONAL_USD {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!(
                "{QTY} × {px} is above {MAX_NOTIONAL_USD} USD: not sent"
            ));
            run.done = true;
            return Ok(());
        }
        // The price is worked out from the quote: the checked constructors
        // refuse what `new` would panic on.
        let (Ok(quantity), Ok(price)) = (
            Quantity::new_checked(QTY, quote.bid_size.precision),
            Price::new_checked(px, quote.bid_price.precision),
        ) else {
            let mut run = self.run.borrow_mut();
            run.refused = Some(format!(
                "{QTY} at {px} is no quantity and price Nautilus holds: not sent"
            ));
            run.done = true;
            return Ok(());
        };
        let order = self.order().limit(
            self.instrument_id,
            OrderSide::Buy,
            quantity,
            price,
            Some(tif),
            None,
            Some(post_only),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(ClientOrderId::from(CID)),
        );
        self.submit_order(order, None, None, None)
    }
}

/// `Err`: why `run` does not pass `rung`.
fn verdict(rung: Rung, run: &Run) -> Result<(), String> {
    if let Some(why) = &run.refused {
        return Err(why.clone());
    }
    let steps: Vec<&str> = run.steps.iter().map(String::as_str).collect();
    let ok = match rung {
        Rung::IocNomatch => {
            matches!(
                steps[..],
                ["Submitted", "Canceled"] | ["Submitted", "Accepted", "Canceled"]
            ) && run
                .order
                .is_some_and(|(status, filled)| status == OrderStatus::Canceled && filled.is_zero())
        }
        Rung::IocFill => {
            steps.len() >= 3
                && steps[..2] == ["Submitted", "Accepted"]
                && steps[2..].iter().all(|s| *s == "Filled")
                && run.order.is_some_and(|(status, filled)| {
                    status == OrderStatus::Filled && filled.as_f64() == QTY
                })
        }
        Rung::PostOnly => steps[..] == ["Denied(UNSUPPORTED_POST_ONLY)"],
    };
    if ok {
        Ok(())
    } else if run.done {
        Err(format!("the order ended {:?}", run.order))
    } else {
        Err(format!("no last event within {RUN_WAIT:?}"))
    }
}

/// What the strategy saw, and how the node ended. `Err`: the node was not
/// built.
async fn run(rung: Rung, cli: &CliArgs) -> anyhow::Result<(Run, anyhow::Result<()>)> {
    let endpoint = cli.endpoint();
    let data_config = DeriverseDataClientConfig::default().with_endpoint(&endpoint);
    let exec_config = DeriverseExecClientConfig {
        keypair_path: Some(cli.required("--keypair")?.into()),
        ..Default::default()
    }
    .with_endpoint(&endpoint);
    eprintln!("data {}", data_config.endpoints()?);
    eprintln!("exec {}", exec_config.endpoints()?);

    // Every engine at its default config.
    let mut node = LiveNode::builder(TraderId::from("DRV-NODE-001"), Environment::Live)?
        .with_name("drv-node".to_string())
        .add_data_client(
            None,
            Box::new(DeriverseDataClientFactory),
            Box::new(data_config),
        )?
        .add_exec_client(
            None,
            Box::new(DeriverseExecutionClientFactory::new(AccountId::from(
                "DERIVERSE-001",
            ))),
            Box::new(exec_config),
        )?
        .build()?;
    let seen = Rc::new(RefCell::new(Run::default()));
    node.add_strategy(OneOrder {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from("ONE-001")),
            ..Default::default()
        }),
        rung,
        instrument_id: InstrumentId::from(INSTRUMENT_ID),
        sent: false,
        run: seen.clone(),
    })?;

    let handle = node.handle();
    let watch = seen.clone();
    let watchdog = async move {
        let deadline = tokio::time::Instant::now() + RUN_WAIT;
        while !watch.borrow().done && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        handle.stop();
    };
    let ended = {
        let running = node.run();
        tokio::pin!(running);
        tokio::select! {
            ran = &mut running => ran,
            () = watchdog => running.await,
        }
        .context("the node did not stop clean")
    };
    Ok((seen.take(), ended))
}

#[tokio::main]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().collect();
    let cli = match CliArgs::parse(&argv, SUBCOMMANDS, &[("--keypair", Takes::Text)], &[]) {
        Ok(cli) => cli,
        Err(e) => {
            eprintln!("{e:#}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let rung = match cli.subcommand() {
        "ioc-nomatch" => Rung::IocNomatch,
        "ioc-fill" => Rung::IocFill,
        "post-only" => Rung::PostOnly,
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
    let (seen, ended) = match run(rung, &cli).await {
        Ok(ran) => ran,
        Err(e) => {
            println!("FAIL: {e:#}");
            return ExitCode::FAILURE;
        }
    };
    println!("drv-node {}: {:?}", cli.subcommand(), seen.steps);
    let why: Vec<String> = [
        verdict(rung, &seen).err(),
        ended.err().map(|e| format!("{e:#}")),
    ]
    .into_iter()
    .flatten()
    .collect();
    if why.is_empty() {
        println!("PASS");
        ExitCode::SUCCESS
    } else {
        println!("FAIL: {}", why.join("; "));
        ExitCode::FAILURE
    }
}
