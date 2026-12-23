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

use deriverse_nt::common::resting::{instr0_min_qty_raw, spot_price_step_raw};
use deriverse_nt::config::EndpointArgs;
use nautilus_model::identifiers::{AccountId, InstrumentId, StrategyId};
use nautilus_trading::strategy::{StrategyConfig, StrategyCore};
use serde_json::json;

use crate::cli::{self, Command, SendArgs};
use crate::config;
use crate::gate::{AdmitAll, QuoteGate};
use crate::harness::{
    build_node, clean_end, data_config, drive, exec_config, outstanding_lines, outstanding_orders,
    say_err, say_out, ACCOUNT_ID, INSTRUMENT_ID,
};
use crate::ladder::{self, Drawn, Moved, Quote, Side, Venue, BID};
use crate::oneshot::{OneShot, Report, Task};
use crate::quoter::{Outcome, Quoter, QuoterArgs};
use crate::reference::{HyperliquidPerp, Reference};
use crate::runlog;
use crate::stop_after::{self, Tally};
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
    let steer_file = cfg.ladder.as_ref().and_then(|l| l.steer_file.as_deref());
    let count_file = steer_file.map(stop_after::count_file);
    let count = match count_file.as_deref().map(stop_after::saved) {
        None => Tally::default(),
        Some(Ok(count)) => count,
        Some(Err(e)) => {
            eprintln!("{e}");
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
    let data = data_config(Some(&cfg));
    let built = build_node(endpoint, data, exec, Some(reference.as_ref())).and_then(|mut node| {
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
                count,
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
    let count_saved = writer.replaced();
    if let Some(path) = count_file.filter(|_| !count_saved) {
        say_err(&format!(
            "the count of the total amounts is not in {}: that file holds an older one, or \
             none, and the next run goes on from it",
            path.display()
        ));
    }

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
        count_saved,
    ));
    let normal = matches!(
        out.reason,
        Some(StopReason::Duration | StopReason::Interrupted)
    );
    if clean_end(normal, &open, &ended) && summary_written && count_saved {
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
    let built = build_node(
        endpoint,
        data_config(None),
        Some(exec_config(keypair, None, send)),
        None,
    )
    .and_then(|mut node| {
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
/// then ` log_dropped=<n>` when lines were lost, ` summary=unwritten` when
/// `summary.json` could not be written and ` count=unsaved` when the count of
/// the total amounts is not in its file.
fn last_line(
    reason: &str,
    pnl_usd: f64,
    fills: u64,
    log_dropped: u64,
    summary_written: bool,
    count_saved: bool,
) -> String {
    let mut line = format!("QUOTER {reason} pnl_usd={pnl_usd:.6} fills={fills}");
    if log_dropped > 0 {
        line.push_str(&format!(" log_dropped={log_dropped}"));
    }
    if !summary_written {
        line.push_str(" summary=unwritten");
    }
    if !count_saved {
        line.push_str(" count=unsaved");
    }
    line
}

/// What `draw` prints: one `bid|ask <price> <qty>` line per quote, then one
/// `# dropped bid|ask <price> <qty>` line per dropped quote, then one
/// `# moved bid|ask <from> -> <to>` line per moved level, each number at
/// nine decimals.
fn ladder_lines(drawn: &Drawn) -> Vec<String> {
    let name = |side: u8| if side == BID { "bid" } else { "ask" };
    let line = |q: &Quote| {
        format!(
            "{} {} {}",
            name(q.side),
            nine_decimals(q.price),
            nine_decimals(q.size)
        )
    };
    let moved = |m: &Moved| {
        format!(
            "# moved {} {} -> {}",
            name(m.side),
            nine_decimals(m.from),
            nine_decimals(m.to)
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
        .chain(drawn.moved.iter().map(moved))
        .collect()
}

/// What `draw` prints for its ladder, drawn on the venue's step function and
/// its minimum quantity at a price: the lines of [`ladder_lines`] on stdout,
/// or one line on stderr, `ladder::draw`'s refusal.
fn draw_output(centre: i64, bid: Side, ask: Side, venue: Venue) -> Result<Vec<String>, String> {
    let drawn = ladder::draw(
        centre,
        bid,
        ask,
        venue,
        &spot_price_step_raw,
        &instr0_min_qty_raw,
    )
    .map_err(|e| format!("no ladder: {e:?}"))?;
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
    use deriverse_nt::common::resting::{ask_on_step, bid_on_step};

    use super::*;

    #[test]
    fn the_last_line_says_a_dropped_line_and_a_summary_not_written() {
        assert_eq!(
            last_line("duration", -0.25, 7, 0, true, true),
            "QUOTER duration pnl_usd=-0.250000 fills=7"
        );
        assert_eq!(
            last_line("interrupted", 0.0, 0, 3, true, true),
            "QUOTER interrupted pnl_usd=0.000000 fills=0 log_dropped=3"
        );
        assert_eq!(
            last_line("duration", 0.0, 0, 3, false, true),
            "QUOTER duration pnl_usd=0.000000 fills=0 log_dropped=3 summary=unwritten"
        );
        assert_eq!(
            last_line("count_unsaved", 0.0, 1, 1, true, false),
            "QUOTER count_unsaved pnl_usd=0.000000 fills=1 log_dropped=1 count=unsaved"
        );
    }

    /// Around 55.002 (step 0.005, the venue's from 50 to 100): one bid of 1.1
    /// USDC at level 2, and 0.06 SOL over ask levels 1 to 3 at a tilt of 0.5
    /// (0.01, 0.02, 0.03), the first under the minimum of 0.02; no level
    /// moves.
    #[test]
    fn draw_prints_each_quote_then_each_dropped_quote() {
        // The bid: ⌊1.1 / 54.995 at nine decimals⌋ = 0.020001818, floored to
        // the size step 0.000001.
        let lines = [
            "bid 54.995000000 0.020001000",
            "ask 55.010000000 0.020000000",
            "ask 55.015000000 0.030000000",
            "# dropped ask 55.005000000 0.010000000",
        ];
        assert_eq!(
            draw_line(&[
                "--centre",
                "55.002",
                "--bid",
                "2,2,10000,1.1,1",
                "--ask",
                "1,3,5000,0.06,3"
            ]),
            Ok(lines.map(String::from).to_vec())
        );
    }

    /// A quote under the venue's minimum at its price (0.05 up to 50, 0.02
    /// above) is dropped: 0.02 at 50.000, kept at 50.005; 0.05 kept at
    /// 49.900 and at 50.000. A `--min-size` above the venue's is the
    /// minimum.
    #[test]
    fn draw_drops_a_quote_under_the_venue_s_minimum_at_its_price() {
        let one = |centre: &str, bid: &str, ask: &str, extra: &[&str]| {
            let args: Vec<&str> = [
                "--centre",
                centre,
                "--price-step",
                "0.005",
                "--bid",
                bid,
                "--ask",
                ask,
            ]
            .iter()
            .chain(extra)
            .copied()
            .collect();
            draw_line(&args)
        };
        let printed = |lines: &[&str]| -> Result<Vec<String>, String> {
            Ok(lines.iter().map(|l| (*l).to_owned()).collect())
        };
        let none = "1,1,10000,0,0";
        // Ask level 1 of 49.997 on 0.005 is 50.000, of 50.002 is 50.005, of
        // 49.897 is 49.900; each on the venue's grid.
        assert_eq!(
            one("49.997", none, "1,1,10000,0.02,1", &[]),
            printed(&["# dropped ask 50.000000000 0.020000000"])
        );
        assert_eq!(
            one("49.997", none, "1,1,10000,0.05,1", &[]),
            printed(&["ask 50.000000000 0.050000000"])
        );
        assert_eq!(
            one("50.002", none, "1,1,10000,0.02,1", &[]),
            printed(&["ask 50.005000000 0.020000000"])
        );
        assert_eq!(
            one("49.897", none, "1,1,10000,0.05,1", &[]),
            printed(&["ask 49.900000000 0.050000000"])
        );
        // Bid level 1 of 50.002 is 50.000: 1 USDC is 0.02 there, 2.5 USDC
        // 0.05.
        assert_eq!(
            one("50.002", "1,1,10000,1,1", none, &[]),
            printed(&["# dropped bid 50.000000000 0.020000000"])
        );
        assert_eq!(
            one("50.002", "1,1,10000,2.5,1", none, &[]),
            printed(&["bid 50.000000000 0.050000000"])
        );
        // The larger of `--min-size` and the venue's minimum.
        assert_eq!(
            one("50.002", none, "1,1,10000,0.02,1", &["--min-size", "0.03"]),
            printed(&["# dropped ask 50.005000000 0.020000000"])
        );
        assert_eq!(
            one("49.997", none, "1,1,10000,0.02,1", &["--min-size", "0.01"]),
            printed(&["# dropped ask 50.000000000 0.020000000"])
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

    /// The venue's step is 0.002 above 20 and up to 50, and 0.005 above 50
    /// and up to 100; its minimum 0.05 up to 50, 0.02 above. Each level off
    /// the venue's grid at its price is moved onto it (a bid down, an ask
    /// up), levels landing on one price are one quote of their summed
    /// shares, and each move is printed after the quotes and the dropped
    /// quotes.
    #[test]
    fn draw_moves_each_level_onto_the_venue_s_grid_and_prints_each_move() {
        let printed = |lines: &[&str]| -> Result<Vec<String>, String> {
            Ok(lines.iter().map(|l| (*l).to_owned()).collect())
        };
        // Step 0.002: ask levels 6 and 7 (50.002, 50.004) land on 50.005, 8
        // and 9 (50.006, 50.008) on 50.010, where level 10 is.
        assert_eq!(
            draw_line(&[
                "--centre",
                "49.99",
                "--bid",
                "1,1,10000,2.5,1",
                "--ask",
                "1,10,10000,0.5,10"
            ]),
            printed(&[
                "bid 49.988000000 0.050012000",
                "ask 49.992000000 0.050000000",
                "ask 49.994000000 0.050000000",
                "ask 49.996000000 0.050000000",
                "ask 49.998000000 0.050000000",
                "ask 50.000000000 0.050000000",
                "ask 50.005000000 0.100000000",
                "ask 50.010000000 0.150000000",
                "# moved ask 50.002000000 -> 50.005000000",
                "# moved ask 50.004000000 -> 50.005000000",
                "# moved ask 50.006000000 -> 50.010000000",
                "# moved ask 50.008000000 -> 50.010000000",
            ])
        );
        // Step 0.005: bid level 3 (49.995) lands on 49.994, its 2.5 USDC over
        // 49.994.
        assert_eq!(
            draw_line(&[
                "--centre",
                "50.01",
                "--bid",
                "1,3,10000,7.5,3",
                "--ask",
                "1,1,10000,0.02,1"
            ]),
            printed(&[
                "bid 50.005000000 0.049995000",
                "bid 50.000000000 0.050000000",
                "bid 49.994000000 0.050006000",
                "ask 50.015000000 0.020000000",
                "# moved bid 49.995000000 -> 49.994000000",
            ])
        );
        // A dropped quote moved: 0.01 SOL from 50.002 to 50.005.
        assert_eq!(
            draw_line(&[
                "--centre",
                "49.99",
                "--bid",
                "1,1,10000,2.5,1",
                "--ask",
                "6,6,10000,0.01,1"
            ]),
            printed(&[
                "bid 49.988000000 0.050012000",
                "# dropped ask 50.005000000 0.010000000",
                "# moved ask 50.002000000 -> 50.005000000",
            ])
        );
        // A step given: the levels are counted on 0.002 around 55.002, where
        // the venue's step is 0.005; the bid at 55.000 is on both, the ask
        // at 55.004 moves to 55.005.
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
            printed(&[
                "bid 55.000000000 0.020000000",
                "ask 55.005000000 0.020000000",
                "# moved ask 55.004000000 -> 55.005000000",
            ])
        );
        // Up to 50, which is on the step below it: no level moves.
        let lines = [
            "bid 49.988000000 0.050012000",
            "ask 49.992000000 0.050000000",
            "ask 49.994000000 0.050000000",
            "ask 49.996000000 0.050000000",
            "ask 49.998000000 0.050000000",
            "ask 50.000000000 0.050000000",
        ];
        assert_eq!(
            draw_line(&[
                "--centre",
                "49.99",
                "--bid",
                "1,1,10000,2.5,1",
                "--ask",
                "1,5,10000,0.25,5"
            ]),
            Ok(lines.map(String::from).to_vec())
        );
    }

    /// A drawn price is the price the venue rests its level's order at: the
    /// adapter's `bid_on_step` of a bid level's price, `price::ask_on_step` of
    /// an ask level's, on ladders counted on 0.001 across the steps' bounds at
    /// 50 and 100.
    #[test]
    fn a_drawn_price_is_the_on_step_price_of_its_level() {
        let side = |budget| Side {
            near: 1,
            far: 40,
            tilt: ladder::TILT_FLAT,
            budget,
            count: 16,
        };
        let venue = Venue {
            price_step: 1_000_000,
            size_step: 1_000,
            min_size: 20_000_000,
            asset_decs: 9,
            crncy_decs: 6,
        };
        let on_step = |side: u8, price: i64| {
            if side == BID {
                bid_on_step(price)
            } else {
                ask_on_step(price)
            }
        };
        for centre in [
            49_990_000_000,
            50_010_000_000,
            99_990_000_000,
            100_020_000_000,
        ] {
            let drawn = ladder::draw(
                centre,
                side(40_000_000),
                side(640_000_000),
                venue,
                &spot_price_step_raw,
                &instr0_min_qty_raw,
            )
            .expect("drawn");
            assert!(!drawn.moved.is_empty(), "{centre}");
            for m in &drawn.moved {
                assert_eq!(m.to, on_step(m.side, m.from), "{centre}: {m:?}");
            }
            for q in drawn.quotes.iter().chain(&drawn.dropped) {
                assert_eq!(q.price, on_step(q.side, q.price), "{centre}: {q:?}");
            }
        }
    }
}
