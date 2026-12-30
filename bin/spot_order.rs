//! Attended spot-order rungs + qty-targeted flatten.
//!
//!   place  --keypair <path> --instr 0 --side bid|ask
//!          sizing (exactly one):
//!            --notional-usd 5     qty recomputed from the live book (opens)
//!            --qty 0.033          exact qty, floored to the size step;
//!                                 capped at qty x price <= $6 unless
//!                                 --allow-large
//!            --flatten            sell the ENTIRE venue-held asset balance
//!                                 (--side ask; implies --marketable --ioc;
//!                                 cap-exempt — an exit is never blocked)
//!          [--offset-pct -30]   off-market limit (default)
//!          [--marketable --ioc] crossing IOC
//!   cancel --keypair <path> --instr 0 --side bid|ask --order-id <i64>
//!   replace --keypair <path> --instr 0
//!          --old <id> --side bid|ask --price <p> --qty <q>         quote 0
//!          [--old2 <id> --side2 bid|ask --price2 <p> --qty2 <q>]   quote 1
//!          [--post-only]        order type 3 (else 0)
//!          [--allow-large]      a quote's qty x price above $6
//!          [--marketable]       a quote less than REST_BELOW_BPS_MIN bps
//!                               behind the touch of its own side
//!          one SpotQuotesReplace (34) of one or two quotes; prints the
//!          outcome, the compute units and the report lines it logged
//!
//! Endpoint flags (every subcommand): `--rpc-url <url>`, `--ws-url <url>`,
//! `--api-key-file <path>` (the key travels as a header, never in a URL).
//!
//! Close/flatten flows QUANTITY-TARGET the venue's own state (client
//! primary account balance, decode/client.rs): the venue oversell-rejects
//! (InsufficientFunds 132) and never clamps, so recomputing a close qty
//! from notional ÷ a moved price is a reject waiting to happen (spec §1.4).
//!
//! Own-transaction truth (Invariant 4): the venue order_id and every
//! fill/cancel proof are decoded from the CONFIRMED transaction's own logs
//! fetched via signature polling — logsSubscribe is not consulted here.

use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use solana_pubkey::Pubkey;

use deriverse_nt::common::consts::{DF, USDC_MINT};
use deriverse_nt::common::resting::REST_BELOW_BPS_MIN;
use deriverse_nt::config::{CliArgs, DeriverseExecClientConfig, Takes};
use deriverse_nt::decode::client::{
    client_spot_token_balance, decode_client_primary, qty_target_from_balance,
};
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::decode::logs::{decode_program_data_line, venue_lines, DeriverseLogEvent};
use deriverse_nt::rpc::SolanaRpc;
use deriverse_nt::tx::accounts::{
    resolve_directory, resolve_instrument_lut, InstrMeta, VenueContext,
};
use deriverse_nt::tx::build::{
    price_to_raw, snap_qty_to_step_raw, NewSpotOrderArgs, QuoteArgs, SpotOrderCancelArgs, TxBuilder,
};
use deriverse_nt::tx::keys::{load_signing_key, signer_pubkey};
use deriverse_nt::tx::send::{SubmitOutcome, TxLedger, TxRecord, TxSender, Wakes};

const SUBCOMMANDS: &[&str] = &["place", "cancel", "replace"];
const VALUE_FLAGS: &[(&str, Takes)] = &[
    ("--keypair", Takes::Text),
    ("--instr", Takes::U32),
    ("--side", Takes::OneOf(&["bid", "ask"])),
    ("--notional-usd", Takes::Number),
    ("--qty", Takes::Number),
    ("--offset-pct", Takes::Number),
    ("--order-id", Takes::I64),
    ("--old", Takes::I64),
    ("--price", Takes::Number),
    ("--old2", Takes::I64),
    ("--side2", Takes::OneOf(&["bid", "ask"])),
    ("--price2", Takes::Number),
    ("--qty2", Takes::Number),
];
const SWITCHES: &[&str] = &[
    "--flatten",
    "--marketable",
    "--ioc",
    "--allow-large",
    "--post-only",
];

/// `replace`'s quotes as the command line gives them, `(side, old_id,
/// price, qty)`: quote 0 from `--side --old --price --qty`, then quote 1
/// from `--side2 --old2 --price2 --qty2` when any of those is given.
fn replace_flags(cli: &CliArgs) -> anyhow::Result<Vec<(u8, i64, f64, f64)>> {
    let quote = |[side, old, price, qty]: [&str; 4]| -> anyhow::Result<(u8, i64, f64, f64)> {
        let missing = |flag: &str| anyhow::anyhow!("missing required {flag} <value>");
        Ok((
            u8::from(cli.required(side)? == "ask"),
            cli.i64(old).ok_or_else(|| missing(old))?,
            cli.f64(price).ok_or_else(|| missing(price))?,
            cli.f64(qty).ok_or_else(|| missing(qty))?,
        ))
    };
    let second = ["--side2", "--old2", "--price2", "--qty2"];
    let mut quotes = vec![quote(["--side", "--old", "--price", "--qty"])?];
    if second.iter().any(|flag| cli.value(flag).is_some()) {
        quotes.push(quote(second)?);
    }
    Ok(quotes)
}

/// Whether a quote at `price_raw` rests `REST_BELOW_BPS_MIN` bps or more
/// behind `touch_raw`, the best price of its own side: a bid at or under
/// `touch·(10 000 − min) / 10 000`, an ask at or over `touch·(10 000 + min)
/// / 10 000`.
fn rests_behind_touch(side: u8, price_raw: i64, touch_raw: i64) -> bool {
    let price = i128::from(price_raw) * 10_000;
    let (touch, min) = (i128::from(touch_raw), i128::from(REST_BELOW_BPS_MIN));
    if side == 0 {
        price <= touch * (10_000 - min)
    } else {
        price >= touch * (10_000 + min)
    }
}

/// `<n> of <m>` of the venue program's first `Program <id> consumed <n> of
/// <m> compute units` line.
fn venue_compute_units<'a>(
    lines: impl IntoIterator<Item = &'a str>,
    program_id: &str,
) -> Option<&'a str> {
    let head = format!("Program {program_id} consumed ");
    lines.into_iter().find_map(|line| {
        line.trim_start()
            .strip_prefix(head.as_str())?
            .strip_suffix(" compute units")
    })
}

/// Each tag-10, 11, 12, 13 and 15 report the venue program logged, in log
/// order, with its fields.
fn report_lines(logs: &[String], program_id: &str) -> Vec<String> {
    venue_lines(logs, program_id)
        .into_iter()
        .filter_map(|line| match decode_program_data_line(line)? {
            DeriverseLogEvent::SpotPlaceOrder(r) => Some(format!(
                "10 SPOT_PLACE_ORDER side={} ioc={} order_type={} client_id={} order_id={} \
                 qty={} price={} instr_id={} time={} seq_no={}",
                r.side,
                r.ioc,
                r.order_type,
                r.client_id.0,
                r.order_id,
                r.qty,
                r.price,
                r.instr_id.0,
                r.time,
                r.seq_no
            )),
            DeriverseLogEvent::SpotFillOrder(r) => Some(format!(
                "11 SPOT_FILL_ORDER side={} client_id={} order_id={} qty={} crncy={} price={} \
                 rebates={} seq_no={}",
                r.side, r.client_id.0, r.order_id, r.qty, r.crncy, r.price, r.rebates, r.seq_no
            )),
            DeriverseLogEvent::SpotNewOrder(r) => Some(format!(
                "12 SPOT_NEW_ORDER side={} qty={} crncy={} seq_no={}",
                r.side, r.qty, r.crncy, r.seq_no
            )),
            DeriverseLogEvent::SpotOrderCancel(r) => Some(format!(
                "13 SPOT_ORDER_CANCEL side={} client_id={} instr_id={} time={} order_id={} \
                 qty={} crncy={} seq_no={}",
                r.side, r.client_id.0, r.instr_id.0, r.time, r.order_id, r.qty, r.crncy, r.seq_no
            )),
            DeriverseLogEvent::SpotFees(r) => Some(format!(
                "15 SPOT_FEES ref_client_id={} fees={} ref_payment={} seq_no={}",
                r.ref_client_id.0, r.fees, r.ref_payment, r.seq_no
            )),
            _ => None,
        })
        .collect()
}

/// What `replace` prints of a `Confirmed` outcome, in order, and how the run
/// ends.
fn confirmed_report(
    slot: u64,
    logs: &[String],
    err: Option<&str>,
    program_id: &str,
) -> (Vec<String>, anyhow::Result<()>) {
    let mut lines = vec![format!(
        "TxOutcome::Confirmed at slot {slot} err={}",
        err.unwrap_or("null")
    )];
    if let Some(cu) = venue_compute_units(logs.iter().map(String::as_str), program_id) {
        lines.push(format!("compute units: {cu}"));
    }
    if err.is_some() {
        lines.push(
            "the transaction FAILED and was rolled back: none of the lines below took effect"
                .to_string(),
        );
    }
    let reports = report_lines(logs, program_id);
    let none_read = reports.is_empty();
    lines.extend(reports);
    let end = match err {
        Some(err) => {
            lines.extend(logs.iter().map(|line| format!("  {line}")));
            Err(anyhow::anyhow!(
                "replace landed at slot {slot} but the program FAILED: {err} — nothing \
                 replaced (atomic tx)"
            ))
        }
        None if none_read => Err(anyhow::anyhow!(
            "replace landed at slot {slot} but no report line was read in its logs — \
             investigate before retry"
        )),
        None => Ok(()),
    };
    (lines, end)
}

/// The first flag of `replace` alone that a command line gives.
fn replace_flag_given(cli: &CliArgs) -> Option<&'static str> {
    [
        "--old", "--price", "--old2", "--side2", "--price2", "--qty2",
    ]
    .into_iter()
    .find(|flag| cli.value(flag).is_some())
    .or_else(|| cli.switch("--post-only").then_some("--post-only"))
}

/// The spot level-0 bid and ask `px` of the instrument, raw `DF` units, from
/// one read of its account.
async fn touch_raw<R: SolanaRpc + ?Sized>(
    rpc: &R,
    meta: &InstrMeta,
    version: u32,
) -> anyhow::Result<(i64, i64)> {
    let (slot, bytes) = rpc
        .get_account_info(&meta.account.to_string(), Some((0, 2344)))
        .await?
        .ok_or_else(|| anyhow::anyhow!("instrument account missing"))?;
    let snap = decode_instr_account(&bytes, slot, version)?;
    let bid = snap
        .spot_bids
        .top()
        .ok_or_else(|| anyhow::anyhow!("empty bid ladder"))?;
    let ask = snap
        .spot_asks
        .top()
        .ok_or_else(|| anyhow::anyhow!("empty ask ladder"))?;
    Ok((bid.px, ask.px))
}

fn print_own_reports(logs: &[String], program_id: &str) -> (Option<i64>, bool, bool) {
    let mut order_id = None;
    let mut saw_fill = false;
    let mut saw_cancel = false;
    for line in venue_lines(logs, program_id) {
        match decode_program_data_line(line) {
            Some(DeriverseLogEvent::SpotPlaceOrder(r)) => {
                order_id = Some(r.order_id);
                println!(
                    "SpotPlaceOrderReport: order_id={} side={} qty={} price={} seq_no={}",
                    r.order_id, r.side, r.qty, r.price, r.seq_no
                );
            }
            Some(DeriverseLogEvent::SpotFillOrder(r)) => {
                saw_fill = true;
                println!(
                    "SpotFillOrderReport: order_id={} qty={} crncy={} price={} rebates={} seq_no={}",
                    r.order_id, r.qty, r.crncy, r.price, r.rebates, r.seq_no
                );
            }
            Some(DeriverseLogEvent::SpotOrderCancel(r)) => {
                saw_cancel = true;
                println!(
                    "SpotOrderCancelReport: order_id={} qty={} crncy={} seq_no={}",
                    r.order_id, r.qty, r.crncy, r.seq_no
                );
            }
            _ => {}
        }
    }
    (order_id, saw_fill, saw_cancel)
}

/// The order `place` is about to send and the book it was priced from.
fn placing_line(order: &NewSpotOrderArgs, side: &str, (bid, ask): (f64, f64)) -> String {
    format!(
        "book: bid={bid} ask={ask} | placing instr={} side={side} ioc={} price={} qty={} (~${:.2})",
        order.instr_id,
        order.ioc != 0,
        order.price,
        order.qty,
        order.qty * order.price
    )
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cli = CliArgs::parse(
        &std::env::args().collect::<Vec<_>>(),
        SUBCOMMANDS,
        VALUE_FLAGS,
        SWITCHES,
    )?;
    let cmd = cli.subcommand();
    if let Some(flag) = replace_flag_given(&cli).filter(|_| cmd != "replace") {
        anyhow::bail!("{flag} belongs to replace: {cmd} does not take it");
    }
    let keypair_path = cli.required("--keypair")?;
    let instr_id = cli.u32("--instr").unwrap_or(0);
    // The venue's cancel instruction names the side too.
    let side_str = cli.required("--side")?;
    let side = u8::from(side_str == "ask");
    let cfg = DeriverseExecClientConfig {
        keypair_path: Some(keypair_path.into()),
        // This tool asks `--rpc-url` alone.
        fallback_rpc_url: None,
        ..Default::default()
    }
    .with_endpoint(&cli.endpoint());
    eprintln!("endpoints: {}", cfg.endpoints()?);
    let key = load_signing_key(Path::new(keypair_path))?;
    let signer = signer_pubkey(&key);
    let rpc = Arc::new(cfg.rpc_client()?);
    let program_id = Pubkey::from_str(&cfg.effective_program_id())?;
    let dir = resolve_directory(rpc.as_ref(), &program_id, cfg.effective_program_version()).await?;
    let ctx = VenueContext::new(dir, signer);
    let meta = ctx
        .dir
        .instruments
        .get(&instr_id)
        .ok_or_else(|| anyhow::anyhow!("instr {instr_id} not found"))?
        .clone();
    // Sanity: the orders of this tool are USDC-quoted spot only.
    let crncy = ctx
        .dir
        .tokens
        .get(&meta.crncy_token_id)
        .ok_or_else(|| anyhow::anyhow!("no crncy"))?;
    anyhow::ensure!(
        crncy.mint == Pubkey::from_str(USDC_MINT)?,
        "instr {instr_id} is not USDC-quoted"
    );

    let builder = TxBuilder {
        ctx: &ctx,
        compute_unit_limit: cfg.compute_unit_limit,
        compute_unit_price_microlamports: cfg.priority_fee_microlamports,
        memo_tag: cfg.memo_tag,
    };
    let luts = vec![resolve_instrument_lut(rpc.as_ref(), &meta).await?];

    let ledger: TxLedger<String> = TxLedger::new();
    let sender = TxSender {
        rpc: Arc::clone(&rpc),
        send_rpc: Arc::clone(&rpc),
        fallback: None,
        poll_interval_ms: cfg.signature_poll_interval_ms,
        wakes: Wakes::default(),
    };

    match cmd {
        "place" => {
            let notional_arg = cli.f64("--notional-usd");
            let qty_arg = cli.f64("--qty");
            let flatten = cli.switch("--flatten");
            anyhow::ensure!(
                usize::from(notional_arg.is_some())
                    + usize::from(qty_arg.is_some())
                    + usize::from(flatten)
                    == 1,
                "exactly one sizing mode: --notional-usd | --qty | --flatten"
            );
            let marketable = cli.switch("--marketable") || flatten;
            let ioc = cli.switch("--ioc") || marketable;
            let offset_pct = cli.f64("--offset-pct").unwrap_or(-30.0);
            // Live TOB for pricing.
            let (bid_raw, ask_raw) =
                touch_raw(rpc.as_ref(), &meta, cfg.effective_program_version()).await?;
            let (bid_px, ask_px) = (bid_raw as f64 / DF as f64, ask_raw as f64 / DF as f64);
            let price = if marketable {
                // Cross by 1%: a bid lifts the ask, an ask hits the bid.
                if side == 0 {
                    ask_px * 1.01
                } else {
                    bid_px * 0.99
                }
            } else {
                // Off-market by offset_pct from own-side TOB (negative =
                // below for bids; mirrored above for asks).
                if side == 0 {
                    bid_px * (1.0 + offset_pct / 100.0)
                } else {
                    ask_px * (1.0 - offset_pct / 100.0)
                }
            };
            let step = 10f64.powi(-(meta.asset_decs.min(9) as i32));
            // (display qty, wire-exact raw override). Flatten carries the
            // integer to the wire — the display-float round-trip can round
            // UP 1-2 raw units at large magnitudes (oversell ⇒ 132).
            let (qty, qty_raw_override) = if flatten {
                // Qty-target the VENUE's own holdings (spec §1.4): the venue
                // oversell-rejects (InsufficientFunds 132), never clamps.
                anyhow::ensure!(side == 1, "--flatten sells holdings: --side ask required");
                let (_s, acct) = rpc
                    .get_account_info(&ctx.client_primary.to_string(), None)
                    .await?
                    .ok_or_else(|| {
                        anyhow::anyhow!("client primary account missing — run setup first")
                    })?;
                let (_header, records) =
                    decode_client_primary(&acct, cfg.effective_program_version())?;
                let raw = client_spot_token_balance(&records, meta.asset_token_id).unwrap_or(0);
                let (q, target_raw) = qty_target_from_balance(raw, meta.asset_decs, step)?;
                anyhow::ensure!(
                    target_raw > 0,
                    "nothing to flatten: venue balance {raw} (raw) for token {} rounds to zero",
                    meta.asset_token_id
                );
                println!(
                    "flatten: venue-held balance {raw} (raw) -> qty {q} (wire raw {target_raw})"
                );
                (q, Some(target_raw))
            } else if let Some(q) = qty_arg {
                // Explicit qty: snap to the size step in RAW-INTEGER space
                // (snap_qty_to_step_raw) — exact on clean k·step multiples
                // (relative epsilon rescues their representation ulp),
                // off-grid input floors DOWN, and the result never exceeds
                // the epsilon-floored intent encoding (a close qty above
                // holdings rejects, spec §1.4). The wire encodes the
                // snapped raw verbatim; a snap to zero falls into the
                // qty > 0 ensure below.
                let snapped_raw = snap_qty_to_step_raw(q, step, meta.asset_decs)?;
                let q = snapped_raw.max(0) as f64 / 10f64.powi(meta.asset_decs as i32);
                // Budget cap rides the same live price every mode already
                // uses (marketable price = the crossing bound). Flatten is
                // exempt — an exit is never blocked.
                let est = q * price;
                anyhow::ensure!(
                    est <= 6.0 || cli.switch("--allow-large"),
                    "budget cap: --qty x price ~= ${est:.2} > $6 (pass --allow-large to override)"
                );
                (q, Some(snapped_raw))
            } else {
                let notional = notional_arg.expect("sizing mode checked above");
                anyhow::ensure!(
                    notional > 0.0 && notional <= 6.0,
                    "budget cap: notional <= $6"
                );
                (((notional / price) / step).round() * step, None)
            };
            anyhow::ensure!(qty > 0.0, "qty rounded to zero");
            let order_args = NewSpotOrderArgs {
                instr_id,
                side,
                ioc: u8::from(ioc),
                order_type: 0,
                price,
                qty,
                edge_price: 0.0,
            };
            println!("{}", placing_line(&order_args, side_str, (bid_px, ask_px)));
            let ix = match qty_raw_override {
                // Wire-exact: the balance-derived integer, never the
                // display float (round-trip overshoot ⇒ oversell ⇒ 132).
                Some(raw) => {
                    let price_raw = price_to_raw(order_args.price);
                    builder.new_spot_order_ix_raw(&order_args, price_raw, raw)?
                }
                None => builder.new_spot_order_ix(&order_args)?,
            };
            let (blockhash, lvbh, _) = rpc.get_latest_blockhash().await?;
            let tx = builder.build_signed_tx(&[ix], &key, &blockhash, &luts)?;
            let local_key = format!("place-{}", tx.signature_base58());
            ledger
                .insert_before_send(
                    local_key.clone(),
                    TxRecord {
                        signature: tx.signature_base58(),
                        venue_order_id: None,
                        last_valid_block_height: lvbh,
                    },
                )
                .map_err(|refusal| anyhow::anyhow!("{refusal}"))?;
            println!("sig: {}", tx.signature_base58());
            // Ledger prune discipline (Invariant 11): TERMINAL outcomes only
            // — landed-but-failed, IOC (fills or dies, never rests), expiry,
            // definite reject. A confirmed RESTING order is NOT terminal:
            // its record (with the bound venue_order_id) stays until the
            // cancel/fill leg. Bins are one-shot so the retained record dies
            // with the process; the execution client keys its long-lived
            // ledger by ClientOrderId and keeps a terminal record until a
            // block-height read passes its last_valid_block_height.
            match sender.submit_and_confirm(&tx, lvbh).await {
                SubmitOutcome::Confirmed {
                    slot, logs, err, ..
                } => {
                    if let Some(err) = err {
                        for line in &logs {
                            println!("  {line}");
                        }
                        ledger.prune_terminal(&local_key);
                        anyhow::bail!(
                            "tx landed at slot {slot} but the program FAILED: {err} — \
                             no order placed (atomic tx, no state change); safe to re-run once"
                        );
                    }
                    println!("TxOutcome::Confirmed at slot {slot}");
                    let (order_id, saw_fill, _c) =
                        print_own_reports(&logs, &cfg.effective_program_id());
                    if let Some(id) = order_id {
                        ledger.bind_order_id(&local_key, id);
                        println!("venue order_id bound: {id}");
                    }
                    if ioc {
                        if !saw_fill {
                            println!(
                                "IOC did not fill (book moved) — nothing rests, safe to re-run"
                            );
                        }
                        ledger.prune_terminal(&local_key); // IOC never rests: terminal
                    } else if order_id.is_none() {
                        // Confirmed clean but no place report: state unknown —
                        // NOT proven terminal, record retained (Invariant 11).
                        anyhow::bail!(
                            "no SpotPlaceOrderReport in own logs — investigate before retry"
                        );
                    }
                    // Resting order: record retained until its cancel/fill.
                }
                SubmitOutcome::Expired => {
                    ledger.prune_terminal(&local_key);
                    anyhow::bail!("tx EXPIRED — nothing landed; safe to re-run once")
                }
                SubmitOutcome::Rejected { reason, .. } => {
                    ledger.prune_terminal(&local_key);
                    anyhow::bail!("REJECTED: {reason}")
                }
            }
        }
        "cancel" => {
            let order_id = cli
                .i64("--order-id")
                .ok_or_else(|| anyhow::anyhow!("missing required --order-id <value>"))?;
            let ix = builder.spot_order_cancel_ix(&SpotOrderCancelArgs {
                instr_id,
                side,
                order_id,
            })?;
            let (blockhash, lvbh, _) = rpc.get_latest_blockhash().await?;
            let tx = builder.build_signed_tx(&[ix], &key, &blockhash, &luts)?;
            println!("sig: {}", tx.signature_base58());
            match sender.submit_and_confirm(&tx, lvbh).await {
                SubmitOutcome::Confirmed {
                    slot, logs, err, ..
                } => {
                    if let Some(err) = err {
                        for line in &logs {
                            println!("  {line}");
                        }
                        anyhow::bail!(
                            "cancel landed at slot {slot} but the program FAILED: {err} — \
                             order NOT cancelled; investigate before retry"
                        );
                    }
                    println!("TxOutcome::Confirmed at slot {slot}");
                    let (_o, _f, saw_cancel) =
                        print_own_reports(&logs, &cfg.effective_program_id());
                    anyhow::ensure!(saw_cancel, "no SpotOrderCancelReport in own logs");
                }
                SubmitOutcome::Expired => anyhow::bail!("cancel EXPIRED — re-run once"),
                SubmitOutcome::Rejected { reason, .. } => anyhow::bail!("REJECTED: {reason}"),
            }
        }
        "replace" => {
            let wanted = replace_flags(&cli)?;
            let order_type = if cli.switch("--post-only") { 3 } else { 0 };
            let (bid_raw, ask_raw) =
                touch_raw(rpc.as_ref(), &meta, cfg.effective_program_version()).await?;
            println!(
                "book: bid={} ask={} | replacing instr={instr_id} order_type={order_type}",
                bid_raw as f64 / DF as f64,
                ask_raw as f64 / DF as f64
            );
            let step = 10f64.powi(-(meta.asset_decs.min(9) as i32));
            let mut quotes = Vec::with_capacity(wanted.len());
            for (i, &(side, old_id, price, qty)) in wanted.iter().enumerate() {
                let side_name = if side == 0 { "bid" } else { "ask" };
                // As `place --qty`: snapped to the size step in raw units.
                let qty_raw = snap_qty_to_step_raw(qty, step, meta.asset_decs)?;
                anyhow::ensure!(qty_raw > 0, "quote {i}: qty rounded to zero");
                let q = qty_raw as f64 / 10f64.powi(meta.asset_decs as i32);
                let est = q * price;
                anyhow::ensure!(
                    est <= 6.0 || cli.switch("--allow-large"),
                    "budget cap: quote {i} qty x price ~= ${est:.2} > $6 (pass --allow-large \
                     to override)"
                );
                let price_raw = price_to_raw(price);
                let touch = if side == 0 { bid_raw } else { ask_raw };
                anyhow::ensure!(
                    cli.switch("--marketable") || rests_behind_touch(side, price_raw, touch),
                    "quote {i}: {side_name} {price} is less than {REST_BELOW_BPS_MIN} bps \
                     behind the best {side_name} {} (pass --marketable to send it)",
                    touch as f64 / DF as f64
                );
                println!(
                    "quote {i}: side={side_name} price={price} qty={q} old={old_id} (~${est:.2})"
                );
                quotes.push(QuoteArgs {
                    side,
                    price_raw,
                    qty_raw,
                    old_id,
                });
            }
            let ix = builder.spot_quotes_replace_ix(instr_id, order_type, &quotes)?;
            let (blockhash, lvbh, _) = rpc.get_latest_blockhash().await?;
            let tx = builder.build_signed_tx(&[ix], &key, &blockhash, &luts)?;
            println!("sig: {}", tx.signature_base58());
            let program = cfg.effective_program_id();
            match sender.submit_and_confirm(&tx, lvbh).await {
                SubmitOutcome::Confirmed {
                    slot, logs, err, ..
                } => {
                    let (lines, end) = confirmed_report(slot, &logs, err.as_deref(), &program);
                    for line in lines {
                        println!("{line}");
                    }
                    end?;
                }
                SubmitOutcome::Rejected { reason, err } => {
                    println!(
                        "TxOutcome::Rejected err={}",
                        err.as_deref().unwrap_or("null")
                    );
                    if let Some(cu) = venue_compute_units(reason.lines(), &program) {
                        println!("compute units: {cu}");
                    }
                    println!("reason: {reason}");
                    anyhow::bail!("replace REJECTED — nothing landed");
                }
                SubmitOutcome::Expired => {
                    println!("TxOutcome::Expired");
                    anyhow::bail!("replace EXPIRED — nothing landed");
                }
            }
        }
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The line named the side, the price and the size, and not the
    /// instrument: an order to the wrong one read the same.
    #[test]
    fn the_placing_line_names_the_instrument() {
        let order = NewSpotOrderArgs {
            instr_id: 3,
            side: 0,
            ioc: 1,
            order_type: 0,
            price: 76.5,
            qty: 0.02,
            edge_price: 0.0,
        };
        assert_eq!(
            placing_line(&order, "bid", (76.7, 76.8)),
            "book: bid=76.7 ask=76.8 | placing instr=3 side=bid ioc=true price=76.5 qty=0.02 (~$1.53)"
        );
    }

    fn replace_line(args: &[&str]) -> CliArgs {
        let argv: Vec<String> = ["drv-spot-order", "replace", "--keypair", "k"]
            .iter()
            .chain(args)
            .map(|a| (*a).to_string())
            .collect();
        CliArgs::parse(&argv, SUBCOMMANDS, VALUE_FLAGS, SWITCHES).expect("a line parse takes")
    }

    #[test]
    fn replace_reads_quote_0_then_quote_1_and_all_or_none_of_quote_1() {
        let one = [
            "--side", "bid", "--old", "7", "--price", "50", "--qty", "0.02",
        ];
        assert_eq!(
            replace_flags(&replace_line(&one)).unwrap(),
            [(0, 7, 50.0, 0.02)]
        );
        let ask_first = [
            "--side", "ask", "--old", "7", "--price", "60", "--qty", "0.02", "--side2", "bid",
            "--old2", "8", "--price2", "50", "--qty2", "0.03",
        ];
        assert_eq!(
            replace_flags(&replace_line(&ask_first)).unwrap(),
            [(1, 7, 60.0, 0.02), (0, 8, 50.0, 0.03)]
        );
        let half = [&one[..], &["--old2", "8"]].concat();
        let err = replace_flags(&replace_line(&half)).unwrap_err().to_string();
        assert!(err.contains("--side2"), "{err}");
        let no_old = ["--side", "bid", "--price", "50", "--qty", "0.02"];
        let err = replace_flags(&replace_line(&no_old))
            .unwrap_err()
            .to_string();
        assert!(err.contains("--old"), "{err}");
    }

    /// Bid touch 100, ask touch 101: a bid rests at 98 or under, an ask at
    /// 103.02 or over.
    #[test]
    fn a_quote_rests_rest_below_bps_min_or_more_behind_its_own_touch() {
        assert_eq!(REST_BELOW_BPS_MIN, 200);
        let (bid, ask) = (100_000_000_000, 101_000_000_000);
        assert!(rests_behind_touch(0, 98_000_000_000, bid));
        assert!(rests_behind_touch(0, 90_000_000_000, bid));
        assert!(!rests_behind_touch(0, 98_000_000_001, bid));
        assert!(!rests_behind_touch(0, 100_000_000_000, bid));
        assert!(!rests_behind_touch(0, 102_000_000_000, bid));
        assert!(rests_behind_touch(1, 103_020_000_000, ask));
        assert!(rests_behind_touch(1, 110_000_000_000, ask));
        assert!(!rests_behind_touch(1, 103_019_999_999, ask));
        assert!(!rests_behind_touch(1, 101_000_000_000, ask));
        assert!(!rests_behind_touch(1, 99_000_000_000, ask));
    }

    /// The logs of mainnet replace `2CzPDVyx…` (tests/fixtures/mainnet_tx).
    fn mainnet_replace_logs() -> Vec<String> {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mainnet_tx/2CzPDVyxTvWFqc4xP7DEryYTazqswYTV7jfqa2XuT2AdwGEh2Vo2bUrAUsSmJwaL4uib9jPxvDzRR8Zbh7ErufNc.json"
        );
        let reply: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("fixture")).expect("json");
        reply["result"]["meta"]["logMessages"]
            .as_array()
            .expect("logs")
            .iter()
            .map(|l| l.as_str().expect("line").to_string())
            .collect()
    }

    #[test]
    fn the_venue_program_s_compute_units_are_read_from_logs_and_from_a_reject_reason() {
        let program = deriverse_nt::common::consts::PROGRAM_ID;
        let logs = mainnet_replace_logs();
        assert_eq!(
            venue_compute_units(logs.iter().map(String::as_str), program),
            Some("23660 of 49700")
        );
        // A reject reason: the node's message, then each simulation log line
        // on a line of its own.
        let reason = format!(
            "Transaction simulation failed: Error processing Instruction 2: custom program \
             error: 0xaf\n  Program {program} invoke [1]\n  Program {program} consumed 16238 \
             of 399700 compute units\n  Program {program} failed: custom program error: 0xaf"
        );
        assert_eq!(
            venue_compute_units(reason.lines(), program),
            Some("16238 of 399700")
        );
        assert_eq!(venue_compute_units(["Program log: x"], program), None);
    }

    /// The mainnet replace: two take-off lines (13), then a place line (10)
    /// and a rest line (12) per quote, in log order.
    #[test]
    fn a_replace_s_report_lines_are_printed_in_log_order_with_their_fields() {
        let lines = report_lines(
            &mainnet_replace_logs(),
            deriverse_nt::common::consts::PROGRAM_ID,
        );
        let tags: Vec<&str> = lines
            .iter()
            .map(|l| l.split(' ').next().unwrap_or_default())
            .collect();
        assert_eq!(tags, ["13", "13", "10", "12", "10", "12"], "{lines:#?}");
        assert!(lines[0].contains(" side=0 "), "{}", lines[0]);
        assert!(lines[0].contains(" order_id=171173820 "), "{}", lines[0]);
        assert!(lines[0].contains(" qty=100000000000 "), "{}", lines[0]);
        assert!(lines[1].contains(" side=1 "), "{}", lines[1]);
        assert!(lines[1].contains(" order_id=171173821 "), "{}", lines[1]);
        assert!(lines[2].contains(" price=57140000000 "), "{}", lines[2]);
        assert!(lines[4].contains(" price=58360000000 "), "{}", lines[4]);
        assert!(lines[3].contains(" qty=100000000000 "), "{}", lines[3]);
    }

    /// Tags 11 and 15, built: each field printed.
    #[test]
    fn a_fill_line_and_a_fees_line_are_printed_with_their_fields() {
        use base64::Engine as _;
        use drv_models::log::{SpotFeesReport, SpotFillOrderReport};
        use drv_models::new_types::client::ClientId;
        let program = deriverse_nt::common::consts::PROGRAM_ID;
        let data = |bytes: &[u8]| {
            format!(
                "Program data: {}",
                base64::engine::general_purpose::STANDARD.encode(bytes)
            )
        };
        let fill = SpotFillOrderReport {
            tag: 11,
            side: 1,
            client_id: ClientId(15),
            order_id: 42,
            qty: 20_000_000,
            crncy: 1_500_000,
            price: 75_000_000_000,
            rebates: -300,
            seq_no: 9,
            ..Default::default()
        };
        let fees = SpotFeesReport {
            tag: 15,
            ref_client_id: ClientId(3),
            fees: 450,
            ref_payment: 12,
            seq_no: 10,
            ..Default::default()
        };
        let logs = vec![
            format!("Program {program} invoke [1]"),
            data(bytemuck::bytes_of(&fill)),
            data(bytemuck::bytes_of(&fees)),
            format!("Program {program} success"),
        ];
        assert_eq!(
            report_lines(&logs, program),
            [
                "11 SPOT_FILL_ORDER side=1 client_id=15 order_id=42 qty=20000000 crncy=1500000 \
                 price=75000000000 rebates=-300 seq_no=9",
                "15 SPOT_FEES ref_client_id=3 fees=450 ref_payment=12 seq_no=10",
            ]
        );
    }

    /// A replace that landed with `err = null` and whose logs hold no report
    /// line (cut before them) ends in error, saying so.
    #[test]
    fn a_confirmed_replace_with_no_report_line_ends_in_error() {
        let program = deriverse_nt::common::consts::PROGRAM_ID;
        let logs = vec![
            format!("Program {program} invoke [1]"),
            "Log truncated".to_string(),
        ];
        let (lines, end) = confirmed_report(7, &logs, None, program);
        assert_eq!(lines, ["TxOutcome::Confirmed at slot 7 err=null"]);
        let end = end.expect_err("no report line read").to_string();
        assert!(end.contains("no report line"), "{end}");
    }

    /// A replace that landed with `err` was rolled back: a line says so
    /// before its report lines, which are kept.
    #[test]
    fn a_failed_replace_s_report_lines_follow_a_line_that_says_none_took_effect() {
        let program = deriverse_nt::common::consts::PROGRAM_ID;
        let err = r#"{"InstructionError":[2,{"Custom":132}]}"#;
        let (lines, end) = confirmed_report(7, &mainnet_replace_logs(), Some(err), program);
        assert!(end.is_err());
        let first = lines
            .iter()
            .position(|l| l.starts_with("13 "))
            .expect("the report lines are kept");
        assert!(
            lines[first - 1].contains("FAILED") && lines[first - 1].contains("none of"),
            "{lines:#?}"
        );
    }
}
