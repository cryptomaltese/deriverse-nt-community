//! The `drv-quoter` command line, run: `dry-run` and `run` (the quoter in a
//! node), `rebalance` and `cancel-all` (the one-shot strategies), `draw` (a
//! ladder printed, no node). A binary calls [`run_cli`] with the [`Seams`]
//! it quotes with.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use deriverse_nt::common::resting::spot_price_step_raw;
use deriverse_nt::config::EndpointArgs;
use nautilus_model::identifiers::{AccountId, InstrumentId, StrategyId};
use nautilus_trading::strategy::{StrategyConfig, StrategyCore};
use serde_json::json;

use crate::cli::{self, Command, SendArgs};
use crate::config;
use crate::gate::{AdmitAll, QuoteGate};
use crate::harness::{
    build_node, clean_end, drive, exec_config, outstanding_lines, outstanding_orders, say_err,
    say_out, ACCOUNT_ID, INSTRUMENT_ID,
};
use crate::ladder::{self, Drawn, Quote, Side, Venue, BID};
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
    pub reference: Box<dyn FnOnce() -> anyhow::Result<Box<dyn Reference>>>,
    pub gate: Box<dyn QuoteGate>,
}

impl Default for Seams {
    /// The SOL perpetual's quotes from NautilusTrader's Hyperliquid data
    /// client, and a gate that admits both sides.
    fn default() -> Self {
        Self {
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
    send: &SendArgs,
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

    let exec = keypair.map(|k| exec_config(k, Some(&cfg), send));
    let built = build_node(endpoint, exec, Some(reference.as_ref())).and_then(|mut node| {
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
    // From here every write ignores its own failure (a closed pipe): the
    // summary and the exit code still come.
    // Printed before the writer's close, which can wait on the disk.
    if !dry_run {
        for line in outstanding_lines(&open, keypair_text.as_deref()) {
            say_out(&line);
        }
    }
    let log_flushed = writer.close(runlog::CLOSE_WAIT);
    if !log_flushed {
        say_err(&format!(
            "run log: not every line was written and flushed (a write failed, or the writer \
             did not end within {:?}); log_dropped counts the lines lost",
            runlog::CLOSE_WAIT
        ));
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
    let summary_written = match runlog::write_summary(&run_dir, &summary) {
        Ok(()) => true,
        Err(e) => {
            say_err(&format!("{e:#}"));
            false
        }
    };
    if let Err(e) = &ended {
        say_out(&format!("node: {e:#}"));
    }
    if let Some(detail) = &out.detail {
        say_out(&format!("detail: {detail}"));
    }
    if dry_run {
        if let Some(tuning) = summary.get("tuning").filter(|t| !t.is_null()) {
            say_out(&format!("TUNING {tuning}"));
        }
    }
    say_out(&last_line(
        reason,
        out.pnl_usd,
        out.fills,
        log_dropped,
        summary_written,
    ));
    let normal = matches!(
        out.reason,
        Some(StopReason::Duration | StopReason::Interrupted)
    );
    if clean_end(normal, &open, &ended) && summary_written {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// `rebalance` and `cancel-all`.
async fn oneshot(task: Task, keypair: &Path, endpoint: &EndpointArgs, send: &SendArgs) -> ExitCode {
    let name = match task {
        Task::Rebalance { .. } => "REBALANCE",
        Task::CancelAll => "CANCEL-ALL",
    };
    let interrupt = Arc::new(AtomicBool::new(false));
    let report = Rc::new(RefCell::new(Report::default()));
    let strategy_id = format!("{name}-001");
    let built =
        build_node(endpoint, Some(exec_config(keypair, None, send)), None).and_then(|mut node| {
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
    // From here every write ignores its own failure, as in `quote`.
    let r = report.borrow();
    for line in &r.lines {
        say_out(line);
    }
    let keypair_text = keypair.display().to_string();
    for line in outstanding_lines(&open, Some(&keypair_text)) {
        say_out(&line);
    }
    if let Err(e) = &ended {
        say_out(&format!("node: {e:#}"));
    }
    let ok = clean_end(r.done && r.ok, &open, &ended);
    say_out(&format!("{name} {}", if ok { "ok" } else { "failed" }));
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// The last stdout line of `dry-run` and `run`: the reason, pnl and fills,
/// then ` log_dropped=<n>` when lines were lost and ` summary=unwritten` when
/// `summary.json` could not be written.
fn last_line(
    reason: &str,
    pnl_usd: f64,
    fills: u64,
    log_dropped: u64,
    summary_written: bool,
) -> String {
    let mut line = format!("QUOTER {reason} pnl_usd={pnl_usd:.6} fills={fills}");
    if log_dropped > 0 {
        line.push_str(&format!(" log_dropped={log_dropped}"));
    }
    if !summary_written {
        line.push_str(" summary=unwritten");
    }
    line
}

/// What `draw` prints: one `bid|ask <price> <qty>` line per quote, then one
/// `# dropped bid|ask <price> <qty>` line per dropped quote, each number at
/// nine decimals.
fn ladder_lines(drawn: &Drawn) -> Vec<String> {
    let line = |q: &Quote| {
        let side = if q.side == BID { "bid" } else { "ask" };
        format!(
            "{side} {} {}",
            nine_decimals(q.price),
            nine_decimals(q.size)
        )
    };
    drawn
        .quotes
        .iter()
        .map(line)
        .chain(
            drawn
                .dropped
                .iter()
                .map(|q| format!("# dropped {}", line(q))),
        )
        .collect()
}

/// What `draw` prints for its ladder: the lines of [`ladder_lines`] on
/// stdout, or one line on stderr: `ladder::draw`'s refusal, or the first
/// level, in output order, whose price is not a multiple of the venue's
/// step at that price.
fn draw_output(centre: i64, bid: Side, ask: Side, venue: Venue) -> Result<Vec<String>, String> {
    let drawn = ladder::draw(centre, bid, ask, venue).map_err(|e| format!("no ladder: {e:?}"))?;
    let off_grid = drawn
        .quotes
        .iter()
        .chain(&drawn.dropped)
        .find(|q| q.price % spot_price_step_raw(q.price) != 0);
    if let Some(q) = off_grid {
        return Err(format!(
            "no ladder: a level off the venue's price grid at {}",
            nine_decimals(q.price)
        ));
    }
    Ok(ladder_lines(&drawn))
}

/// `raw` ≥ 0 over 10⁹, at nine decimals.
fn nine_decimals(raw: i64) -> String {
    format!("{}.{:09}", raw / 1_000_000_000, raw % 1_000_000_000)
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
    let (endpoint, send) = (parsed.endpoint, parsed.send);
    match parsed.command {
        Command::DryRun { config } => {
            quote(true, &config, None, false, &endpoint, &send, seams).await
        }
        Command::Run {
            config,
            keypair,
            cancel_resting,
        } => {
            quote(
                false,
                &config,
                Some(&keypair),
                cancel_resting,
                &endpoint,
                &send,
                seams,
            )
            .await
        }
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
            oneshot(task, &keypair, &endpoint, &send).await
        }
        Command::CancelAll { keypair } => {
            oneshot(Task::CancelAll, &keypair, &endpoint, &send).await
        }
        Command::Draw {
            centre,
            bid,
            ask,
            venue,
        } => match draw_output(centre, bid, ask, venue) {
            Ok(lines) => {
                for line in lines {
                    say_out(&line);
                }
                ExitCode::SUCCESS
            }
            Err(refusal) => {
                eprintln!("{refusal}");
                ExitCode::from(2)
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_line_says_a_dropped_line_and_a_summary_not_written() {
        assert_eq!(
            last_line("duration", -0.25, 7, 0, true),
            "QUOTER duration pnl_usd=-0.250000 fills=7"
        );
        assert_eq!(
            last_line("interrupted", 0.0, 0, 3, true),
            "QUOTER interrupted pnl_usd=0.000000 fills=0 log_dropped=3"
        );
        assert_eq!(
            last_line("duration", 0.0, 0, 3, false),
            "QUOTER duration pnl_usd=0.000000 fills=0 log_dropped=3 summary=unwritten"
        );
    }

    /// Around 55.002 (step 0.005): one bid of 1.1 USDC at level 2, and 0.06
    /// SOL over ask levels 1 to 3 at a tilt of 0.5 (0.01, 0.02, 0.03), the
    /// first under the minimum of 0.02.
    #[test]
    fn draw_prints_each_quote_then_each_dropped_quote() {
        let argv: Vec<String> = [
            "drv-quoter",
            "draw",
            "--centre",
            "55.002",
            "--bid",
            "2,2,10000,1.1,1",
            "--ask",
            "1,3,5000,0.06,3",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let Command::Draw {
            centre,
            bid,
            ask,
            venue,
        } = cli::parse(&argv).expect("parses").command
        else {
            panic!("not draw");
        };
        let drawn = ladder::draw(centre, bid, ask, venue).expect("drawn");
        // The bid: ⌊1.1 / 54.995 at nine decimals⌋ = 0.020001818, floored to
        // the size step 0.000001.
        assert_eq!(
            ladder_lines(&drawn),
            [
                "bid 54.995000000 0.020001000",
                "ask 55.010000000 0.020000000",
                "ask 55.015000000 0.030000000",
                "# dropped ask 55.005000000 0.010000000",
            ]
        );
    }

    /// [`draw_output`] of the command line `drv-quoter draw <args>`.
    fn draw_line(args: &[&str]) -> Result<Vec<String>, String> {
        let argv: Vec<String> = ["drv-quoter", "draw"]
            .iter()
            .chain(args)
            .map(|s| (*s).to_owned())
            .collect();
        let Command::Draw {
            centre,
            bid,
            ask,
            venue,
        } = cli::parse(&argv).expect("parses").command
        else {
            panic!("not draw");
        };
        draw_output(centre, bid, ask, venue)
    }

    /// The venue's step is 0.002 up to 50 and 0.005 above it. A ladder with a
    /// level, quote or dropped quote, off the venue's grid at its price is
    /// refused at the first such level, whether the step was defaulted or
    /// given; a ladder inside one band prints.
    #[test]
    fn draw_refuses_a_level_off_the_venue_s_price_grid() {
        let off = |price: &str| {
            Err(format!(
                "no ladder: a level off the venue's price grid at {price}"
            ))
        };
        // Step 0.002: ask levels 6 to 9 are 50.002 to 50.008.
        assert_eq!(
            draw_line(&[
                "--centre",
                "49.99",
                "--bid",
                "1,1,10000,1,1",
                "--ask",
                "1,10,10000,0.2,10"
            ]),
            off("50.002000000")
        );
        // Step 0.005: bid level 3 is 49.995.
        assert_eq!(
            draw_line(&[
                "--centre",
                "50.01",
                "--bid",
                "1,3,10000,3.3,3",
                "--ask",
                "1,1,10000,0.02,1"
            ]),
            off("49.995000000")
        );
        // A dropped quote: 0.01 SOL at 50.002.
        assert_eq!(
            draw_line(&[
                "--centre",
                "49.99",
                "--bid",
                "1,1,10000,1,1",
                "--ask",
                "6,6,10000,0.01,1"
            ]),
            off("50.002000000")
        );
        // A step given: 0.002 around 55.002, where the venue's is 0.005; the
        // bid at 55.000 is on both, the ask at 55.004 on the given one only.
        assert_eq!(
            draw_line(&[
                "--centre",
                "55.002",
                "--price-step",
                "0.002",
                "--bid",
                "1,1,10000,1.1,1",
                "--ask",
                "1,1,10000,0.02,1"
            ]),
            off("55.004000000")
        );
        // Up to 50, which is on the step below it.
        let lines = [
            "bid 49.988000000 0.020004000",
            "ask 49.992000000 0.020000000",
            "ask 49.994000000 0.020000000",
            "ask 49.996000000 0.020000000",
            "ask 49.998000000 0.020000000",
            "ask 50.000000000 0.020000000",
        ];
        assert_eq!(
            draw_line(&[
                "--centre",
                "49.99",
                "--bid",
                "1,1,10000,1,1",
                "--ask",
                "1,5,10000,0.1,5"
            ]),
            Ok(lines.map(String::from).to_vec())
        );
        assert!(draw_line(&[
            "--centre",
            "55.002",
            "--bid",
            "2,2,10000,1.1,1",
            "--ask",
            "1,3,5000,0.06,3"
        ])
        .is_ok());
    }
}
