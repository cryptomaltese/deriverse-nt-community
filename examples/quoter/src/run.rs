//! The `drv-quoter` command line, run: `dry-run` and `run` (the quoter in a
//! node), `rebalance` and `cancel-all` (the one-shot strategies). A binary
//! calls [`run_cli`] with the [`Seams`] it quotes with.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use deriverse_nt::config::EndpointArgs;
use nautilus_model::identifiers::{AccountId, InstrumentId, StrategyId};
use nautilus_trading::strategy::{StrategyConfig, StrategyCore};
use serde_json::json;

use crate::cli::{self, Command};
use crate::config;
use crate::gate::{AdmitAll, QuoteGate};
use crate::harness::{
    build_node, clean_end, drive, outstanding_lines, outstanding_orders, ACCOUNT_ID, INSTRUMENT_ID,
};
use crate::oneshot::{OneShot, Report, Task};
use crate::quoter::{Outcome, Quoter, QuoterArgs};
use crate::reference::{HyperliquidPerp, Reference};
use crate::runlog;
use crate::stops::StopReason;

/// Where run directories go, relative to the working directory.
const RUNS_DIR: &str = "runs";
/// After a signal, how long a one-shot command waits for its task's end.
const ONESHOT_GRACE: Duration = Duration::from_secs(30);
/// The quoter strategy's id.
pub const QUOTER_ID: &str = "QUOTER-001";

/// What a binary supplies: where R comes from, and the gate consulted
/// before quotes are placed.
pub struct Seams {
    /// Builds the reference; called by `dry-run` and `run`, before the node
    /// is built.
    // CHECK(build): clippy's type_complexity on this field.
    pub reference: Box<dyn FnOnce() -> anyhow::Result<Box<dyn Reference>>>,
    pub gate: Box<dyn QuoteGate>,
}

impl Default for Seams {
    /// The SOL perpetual's quotes from NautilusTrader's Hyperliquid data
    /// client, and a gate that admits both sides.
    fn default() -> Self {
        Self {
            // CHECK(build): the closure's return type, written out for inference.
            reference: Box::new(|| -> anyhow::Result<Box<dyn Reference>> {
                Ok(Box::new(HyperliquidPerp::sol()))
            }),
            gate: Box::new(AdmitAll),
        }
    }
}

/// The strategy's core. `manage_stop` stays off: a managed stop is a
/// market exit, which closes positions with market orders, and on this spot
/// venue a position is the SOL the fills bought.
#[must_use]
pub fn strategy_core(id: &str) -> StrategyCore {
    StrategyCore::new(StrategyConfig {
        strategy_id: Some(StrategyId::from(id)),
        manage_stop: false,
        ..Default::default()
    })
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// `dry-run` and `run`.
async fn quote(
    dry_run: bool,
    config: &Path,
    keypair: Option<&Path>,
    cancel_resting: bool,
    endpoint: &EndpointArgs,
    seams: Seams,
) -> ExitCode {
    let cfg = match config::load(config) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e:#}");
            return ExitCode::from(2);
        }
    };
    let (log, mut writer) = match runlog::RunLog::create(Path::new(RUNS_DIR), now_ns()) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("{e:#}");
            println!("QUOTER error pnl_usd=0 fills=0");
            return ExitCode::FAILURE;
        }
    };
    let run_dir: PathBuf = log.dir().to_path_buf();
    println!("run directory: {}", run_dir.display());
    let keypair_text = keypair.map(|k| k.display().to_string());

    let reference = match (seams.reference)() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("the reference was not built: {e:#}");
            writer.close(runlog::CLOSE_WAIT);
            println!("QUOTER error pnl_usd=0 fills=0");
            return ExitCode::FAILURE;
        }
    };
    let interrupt = Arc::new(AtomicBool::new(false));
    let outcome = Rc::new(RefCell::new(Outcome::default()));
    let grace = Duration::from_secs_f64(cfg.exit_wait_s + 30.0);

    // CHECK(build): the borrow of `reference` ends with build_node, before the
    // closure moves it into the strategy.
    let built = build_node(endpoint, keypair, Some(reference.as_ref())).and_then(|mut node| {
        let strategy = Quoter::new(
            strategy_core(QUOTER_ID),
            QuoterArgs {
                dry_run,
                cancel_resting,
                cfg,
                instrument_id: InstrumentId::from(INSTRUMENT_ID),
                account_id: AccountId::from(ACCOUNT_ID),
                reference,
                gate: seams.gate,
                interrupt: interrupt.clone(),
                outcome: outcome.clone(),
                log,
            },
        );
        node.add_strategy(strategy)?;
        Ok(node)
    });
    let mut node = match built {
        Ok(n) => n,
        Err(e) => {
            eprintln!("the node was not built: {e:#}");
            writer.close(runlog::CLOSE_WAIT);
            let _ = runlog::write_summary(
                &run_dir,
                &json!({"reason": "error", "detail": format!("{e:#}")}),
            );
            println!("QUOTER error pnl_usd=0 fills=0");
            return ExitCode::FAILURE;
        }
    };
    let watch = outcome.clone();
    let ended = drive(&mut node, &|| watch.borrow().done, &interrupt, grace).await;
    let open = outstanding_orders(&node, &StrategyId::from(QUOTER_ID));
    drop(node);
    // Printed before the writer's close, which can wait on the disk.
    if !dry_run {
        for line in outstanding_lines(&open, keypair_text.as_deref()) {
            println!("{line}");
        }
    }
    let log_flushed = writer.close(runlog::CLOSE_WAIT);
    if !log_flushed {
        eprintln!(
            "run log: the writer did not end within {:?}; queued lines may be missing",
            runlog::CLOSE_WAIT
        );
    }
    let log_dropped = writer.dropped();

    let out = outcome.borrow();
    let reason = match (&out.reason, &ended) {
        (Some(r), _) => r.as_str(),
        (None, Err(_)) => StopReason::Error.as_str(),
        (None, Ok(())) => StopReason::NodeStopped.as_str(),
    };
    let mut summary = out
        .summary
        .clone()
        .unwrap_or_else(|| json!({"reason": reason, "detail": out.detail}));
    summary["open_at_end"] = open
        .iter()
        .map(|o| o.json(keypair_text.as_deref()))
        .collect();
    summary["node"] = match &ended {
        Ok(()) => json!("stopped clean"),
        Err(e) => json!(format!("{e:#}")),
    };
    summary["log_dropped"] = json!(log_dropped);
    summary["log_flushed"] = json!(log_flushed);
    if let Err(e) = runlog::write_summary(&run_dir, &summary) {
        eprintln!("{e:#}");
    }
    if let Err(e) = &ended {
        println!("node: {e:#}");
    }
    if let Some(detail) = &out.detail {
        println!("detail: {detail}");
    }
    if dry_run {
        if let Some(tuning) = summary.get("tuning").filter(|t| !t.is_null()) {
            println!("TUNING {tuning}");
        }
    }
    let dropped_note = if log_dropped > 0 {
        format!(" log_dropped={log_dropped}")
    } else {
        String::new()
    };
    println!(
        "QUOTER {reason} pnl_usd={:.6} fills={}{dropped_note}",
        out.pnl_usd, out.fills
    );
    let normal = matches!(
        out.reason,
        Some(StopReason::Duration | StopReason::Interrupted)
    );
    if clean_end(normal, &open, &ended) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// `rebalance` and `cancel-all`.
async fn oneshot(task: Task, keypair: &Path, endpoint: &EndpointArgs) -> ExitCode {
    let name = match task {
        Task::Rebalance { .. } => "REBALANCE",
        Task::CancelAll => "CANCEL-ALL",
    };
    let interrupt = Arc::new(AtomicBool::new(false));
    let report = Rc::new(RefCell::new(Report::default()));
    let strategy_id = format!("{name}-001");
    let built = build_node(endpoint, Some(keypair), None).and_then(|mut node| {
        node.add_strategy(OneShot::new(
            strategy_core(&strategy_id),
            task,
            InstrumentId::from(INSTRUMENT_ID),
            AccountId::from(ACCOUNT_ID),
            interrupt.clone(),
            report.clone(),
        ))?;
        Ok(node)
    });
    let mut node = match built {
        Ok(n) => n,
        Err(e) => {
            println!("the node was not built: {e:#}");
            println!("{name} failed");
            return ExitCode::FAILURE;
        }
    };
    let watch = report.clone();
    let ended = drive(
        &mut node,
        &|| watch.borrow().done,
        &interrupt,
        ONESHOT_GRACE,
    )
    .await;
    let open = outstanding_orders(&node, &StrategyId::from(strategy_id.as_str()));
    drop(node);
    let r = report.borrow();
    for line in &r.lines {
        println!("{line}");
    }
    let keypair_text = keypair.display().to_string();
    for line in outstanding_lines(&open, Some(&keypair_text)) {
        println!("{line}");
    }
    if let Err(e) = &ended {
        println!("node: {e:#}");
    }
    let ok = clean_end(r.done && r.ok, &open, &ended);
    println!("{name} {}", if ok { "ok" } else { "failed" });
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Runs the command `argv` (as the process got it) names, with `seams`;
/// the process's exit code. A command line it refuses: exit 2, with the
/// usage.
pub async fn run_cli(argv: &[String], seams: Seams) -> ExitCode {
    let parsed = match cli::parse(argv) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e:#}\n{}", cli::USAGE);
            return ExitCode::from(2);
        }
    };
    let endpoint = parsed.endpoint;
    match parsed.command {
        Command::DryRun { config } => quote(true, &config, None, false, &endpoint, seams).await,
        Command::Run {
            config,
            keypair,
            cancel_resting,
        } => quote(false, &config, Some(&keypair), cancel_resting, &endpoint, seams).await,
        Command::Rebalance { config, keypair } => {
            let cfg = match config::load(&config) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("{e:#}");
                    return ExitCode::from(2);
                }
            };
            let task = Task::Rebalance {
                target: cfg.target,
                max: cfg.rebalance_max,
            };
            oneshot(task, &keypair, &endpoint).await
        }
        Command::CancelAll { keypair } => oneshot(Task::CancelAll, &keypair, &endpoint).await,
    }
}
