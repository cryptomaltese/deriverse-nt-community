//! The run's TOML config. A key that bounds money (quantity, band, target,
//! loss limits, the rebalance ceiling, the duration) has no default; every
//! other key has one. An unknown key is refused.

use std::path::PathBuf;

use deriverse_nt::common::enums::Commitment;
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::execution::{BLOCKHASH_REFRESH_MS_MAX, BLOCKHASH_REFRESH_MS_MIN};
use deriverse_nt::tx::build::qty_to_raw;
use serde::Deserialize;

use crate::cli::{ASSET_DECS, CRNCY_DECS};
use crate::ladder::{self, ASK, BID};
use crate::price::to_raw;
use crate::requote::RequoteBy;
use crate::stand::{on_step, Stand};

/// nano-SOL in a SOL.
pub const NANO_PER_SOL: f64 = 1e9;
/// The venue's least minimum order on WSOL-USDC, SOL: its minimum at a price
/// above 50 USDC (`instr0_min_qty_raw`; 0.05 at 50 or less; venue error 130
/// under it).
pub const MIN_QTY_SOL: f64 = 0.02;
/// The most `exit_wait_s` and `pause_window_s` take, s: a day. The first
/// reaches a `Duration`, as `tick_ms` and `min_action_gap_ms` do; the samples
/// of the second are held and read at each new one.
pub const MAX_WAIT_S: f64 = 86_400.0;
/// The most a size or a holding takes, SOL: the sum of two in nano-SOL stays
/// inside `i64`.
pub const MAX_SOL: f64 = 1e9;
/// The most `tick_ms` and `min_action_gap_ms` take, ms: a day.
pub const MAX_WAIT_MS: u64 = 86_400_000;
/// The most `compute_unit_limit` takes: the runtime's ceiling for one
/// transaction.
pub const MAX_COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
/// The most priority fee the two compute-budget keys may ask for one
/// transaction, lamports. The adapter caps neither key, and a run sends
/// several transactions before its loss limits read the first one's fee.
pub const MAX_PRIORITY_LAMPORTS: u64 = 100_000;
/// The base fee of a transaction with one signature, lamports.
pub const BASE_FEE_LAMPORTS: u64 = 5_000;
/// The least `signature_poll_interval_ms` takes, ms: under it, the status of
/// each transaction in flight could be read more than ten times a second.
pub const MIN_SIGNATURE_POLL_INTERVAL_MS: u64 = 100;
/// The most a bid side's ladder budget takes, USDC.
pub const MAX_USDC: f64 = 1e9;
/// The bounds of `steer_poll_ms`, ms.
pub const MIN_STEER_POLL_MS: u64 = 10;
pub const MAX_STEER_POLL_MS: u64 = 60_000;
/// The keys a config with a `[ladder]` table refuses.
pub const NOT_READ_IN_LADDER_MODE: [&str; 4] =
    ["quantity_sol", "half_spread_bps", "skew_bps", "requote_by"];

/// The numbers of a ladder: one [`ladder::Side`] a side, budgets raw (the
/// bid's in 10⁻⁶ USDC, the ask's in nano-SOL), and the bid's then the ask's
/// limit, the nearest price it may quote at (raw; none: no limit).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Numbers {
    pub bid: ladder::Side,
    pub ask: ladder::Side,
    pub limits: [Option<i64>; 2],
}

/// One side of a ladder as written: levels, tilt and count as
/// [`ladder::Side`]'s, the budget in display units (the bid's USDC, the
/// ask's SOL), the limit in USD. Every field but the limit required, an
/// unknown one refused.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawSide {
    pub near: u32,
    pub far: u32,
    pub tilt: u32,
    pub count: u32,
    pub budget: f64,
    pub limit: Option<f64>,
}

/// The `[ladder]` table as read.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLadder {
    bid: RawSide,
    ask: RawSide,
    steer_file: Option<String>,
    steer_poll_ms: Option<u64>,
}

/// The `[ladder]` table, validated: the numbers it gives, the steer file
/// that may replace them while the quoter runs, and how often that file is
/// read, ms.
#[derive(Clone, Debug, PartialEq)]
pub struct LadderConfig {
    pub numbers: Numbers,
    pub steer_file: Option<PathBuf>,
    pub steer_poll_ms: u64,
}

/// The numbers of `bid` and `ask`: each budget finite and ≥ 0, the bid's at
/// most [`MAX_USDC`] and the ask's at most [`MAX_SOL`], made raw at the
/// decimals of its currency; each limit a finite price above 0, made raw, at
/// which the side's farthest level has a price; refused as [`ladder::check_numbers`] refuses them. The error quotes no
/// budget and no limit.
pub fn numbers(bid: &RawSide, ask: &RawSide) -> anyhow::Result<Numbers> {
    let side = |key: &str, s: &RawSide, max: f64, decs: u32| -> anyhow::Result<ladder::Side> {
        anyhow::ensure!(
            s.budget.is_finite() && s.budget >= 0.0,
            "{key} is not a finite number ≥ 0"
        );
        anyhow::ensure!(s.budget <= max, "{key} is above {max}");
        Ok(ladder::Side {
            near: s.near,
            far: s.far,
            tilt: s.tilt,
            budget: qty_to_raw(s.budget, decs),
            count: s.count,
        })
    };
    let limit = |key: &str, s: &RawSide| -> anyhow::Result<Option<i64>> {
        let raw = s.limit.map(to_raw);
        anyhow::ensure!(
            s.limit.is_none_or(f64::is_finite) && raw.is_none_or(|p| p > 0),
            "{key} is not a price above 0"
        );
        Ok(raw)
    };
    let n = Numbers {
        bid: side("ladder.bid.budget", bid, MAX_USDC, CRNCY_DECS)?,
        ask: side("ladder.ask.budget", ask, MAX_SOL, ASSET_DECS)?,
        limits: [
            limit("ladder.bid.limit", bid)?,
            limit("ladder.ask.limit", ask)?,
        ],
    };
    ladder::check_numbers(n.bid, n.ask)
        .map_err(|e| anyhow::anyhow!("ladder numbers refused: {e:?}"))?;
    for (side, key, s) in [(BID, "bid", n.bid), (ASK, "ask", n.ask)] {
        let Some(limit) = n.limits[usize::from(side)].filter(|_| s.count > 0) else {
            continue;
        };
        let held = Stand::held(side, s.near, limit);
        let far = on_step(
            side,
            ladder::level_price(held.centre, side, s.far, held.step),
        );
        anyhow::ensure!(
            far > 0 && far < i64::MAX,
            "ladder.{key}.limit leaves the farthest level no price"
        );
    }
    Ok(n)
}

/// `requote_steps` at least 1 and `min_action_gap_ms` at most
/// [`MAX_WAIT_MS`], each when given. The error quotes neither value.
pub fn check_requote(
    requote_steps: Option<u32>,
    min_action_gap_ms: Option<u64>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        requote_steps.is_none_or(|n| n >= 1),
        "requote_steps must be at least 1"
    );
    anyhow::ensure!(
        min_action_gap_ms.is_none_or(|ms| ms <= MAX_WAIT_MS),
        "min_action_gap_ms is above {MAX_WAIT_MS} ms"
    );
    Ok(())
}

/// The `[ladder]` table of `raw`, validated: its numbers, a `steer_file`
/// not empty when given, a `steer_poll_ms` from [`MIN_STEER_POLL_MS`] to
/// [`MAX_STEER_POLL_MS`] (default [`defaults::STEER_POLL_MS`]).
fn ladder_config(raw: &RawLadder) -> anyhow::Result<LadderConfig> {
    let numbers = numbers(&raw.bid, &raw.ask)?;
    anyhow::ensure!(
        raw.steer_file.as_ref().is_none_or(|f| !f.is_empty()),
        "ladder.steer_file is empty"
    );
    let steer_poll_ms = raw.steer_poll_ms.unwrap_or(defaults::STEER_POLL_MS);
    anyhow::ensure!(
        (MIN_STEER_POLL_MS..=MAX_STEER_POLL_MS).contains(&steer_poll_ms),
        "ladder.steer_poll_ms = {steer_poll_ms}: from {MIN_STEER_POLL_MS} to \
         {MAX_STEER_POLL_MS} ms"
    );
    Ok(LadderConfig {
        numbers,
        steer_file: raw.steer_file.as_ref().map(PathBuf::from),
        steer_poll_ms,
    })
}

/// The config as read: every key optional, so a missing required one is
/// named rather than a parse error.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    quantity_sol: Option<f64>,
    target_sol: Option<f64>,
    band_sol: Option<f64>,
    loss_total_usd: Option<f64>,
    loss_hour_usd: Option<f64>,
    rebalance_max_sol: Option<f64>,
    duration_s: Option<f64>,
    half_spread_bps: Option<f64>,
    skew_bps: Option<f64>,
    basis_half_life_s: Option<f64>,
    warmup_s: Option<f64>,
    requote_steps: Option<u32>,
    min_action_gap_ms: Option<u64>,
    pause_move_bps: Option<f64>,
    pause_window_s: Option<f64>,
    pause_calm_s: Option<f64>,
    ref_stale_s: Option<f64>,
    venue_stale_s: Option<f64>,
    max_rejects_in_row: Option<u32>,
    max_cancel_refused_in_row: Option<u32>,
    answer_wait_s: Option<f64>,
    tick_ms: Option<u64>,
    exit_wait_s: Option<f64>,
    start_wait_s: Option<f64>,
    max_basis_bps: Option<f64>,
    max_fair_gap_bps: Option<f64>,
    requote_by: Option<String>,
    compute_unit_limit: Option<u32>,
    priority_fee_microlamports: Option<u64>,
    blockhash_refresh_ms: Option<u64>,
    signature_poll_interval_ms: Option<u64>,
    skip_preflight: Option<bool>,
    commitment: Option<String>,
    data_commitment: Option<String>,
    ladder: Option<RawLadder>,
}

/// The config, validated. Quantities nano-SOL.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub quantity: i64,
    pub target: i64,
    pub band: i64,
    pub loss_total_usd: f64,
    pub loss_hour_usd: f64,
    pub rebalance_max: i64,
    pub duration_s: f64,
    pub half_spread_bps: f64,
    pub skew_bps: f64,
    pub basis_half_life_s: f64,
    pub warmup_s: f64,
    pub requote_steps: u32,
    pub min_action_gap_ms: u64,
    pub pause_move_bps: f64,
    pub pause_window_s: f64,
    pub pause_calm_s: f64,
    pub ref_stale_s: f64,
    pub venue_stale_s: f64,
    pub max_rejects_in_row: u32,
    pub max_cancel_refused_in_row: u32,
    pub answer_wait_s: f64,
    pub tick_ms: u64,
    pub exit_wait_s: f64,
    pub start_wait_s: f64,
    pub max_basis_bps: f64,
    pub max_fair_gap_bps: f64,
    pub requote_by: RequoteBy,
    /// The execution client's `compute_unit_limit` and
    /// `priority_fee_microlamports` for `run`; the adapter's defaults when
    /// the keys are absent.
    pub compute_unit_limit: u32,
    pub priority_fee_microlamports: u64,
    /// The execution client's `blockhash_refresh_ms` for `run`; the
    /// adapter's default when the key is absent.
    pub blockhash_refresh_ms: u64,
    /// The execution client's `signature_poll_interval_ms` for `run`; the
    /// adapter's default when the key is absent.
    pub signature_poll_interval_ms: u64,
    /// The execution client's `skip_preflight` for `run`; the adapter's
    /// default when the key is absent.
    pub skip_preflight: bool,
    /// The execution client's `commitment` for `run`; `Confirmed` when the
    /// key is absent.
    pub commitment: Commitment,
    /// The data client's `commitment` for `dry-run` and `run`; `Confirmed`
    /// when the key is absent.
    pub data_commitment: Commitment,
    /// The `[ladder]` table: the ladder mode when present.
    pub ladder: Option<LadderConfig>,
}

impl Config {
    /// Lamports of priority fee a transaction of `run` asks: the limit times
    /// the price, a part of a lamport counted as one.
    #[must_use]
    pub fn priority_lamports(&self) -> u64 {
        let micro =
            u128::from(self.compute_unit_limit) * u128::from(self.priority_fee_microlamports);
        u64::try_from(micro.div_ceil(1_000_000)).unwrap_or(u64::MAX)
    }

    /// Lamports a transaction of `run` is charged: the base fee and the
    /// priority fee.
    #[must_use]
    pub fn lamports_per_tx(&self) -> u64 {
        BASE_FEE_LAMPORTS.saturating_add(self.priority_lamports())
    }
}

/// Defaults of the keys that have one.
pub mod defaults {
    use crate::requote::RequoteBy;

    pub const HALF_SPREAD_BPS: f64 = 2.5;
    pub const SKEW_BPS: f64 = 1.5;
    pub const BASIS_HALF_LIFE_S: f64 = 300.0;
    pub const WARMUP_S: f64 = 60.0;
    pub const REQUOTE_STEPS: u32 = 2;
    pub const MIN_ACTION_GAP_MS: u64 = 2_000;
    pub const PAUSE_MOVE_BPS: f64 = 5.0;
    pub const PAUSE_WINDOW_S: f64 = 2.0;
    pub const PAUSE_CALM_S: f64 = 10.0;
    pub const REF_STALE_S: f64 = 5.0;
    pub const VENUE_STALE_S: f64 = 30.0;
    pub const MAX_REJECTS_IN_ROW: u32 = 5;
    pub const MAX_CANCEL_REFUSED_IN_ROW: u32 = 5;
    pub const ANSWER_WAIT_S: f64 = 120.0;
    pub const TICK_MS: u64 = 500;
    pub const EXIT_WAIT_S: f64 = 60.0;
    pub const START_WAIT_S: f64 = 120.0;
    pub const MAX_BASIS_BPS: f64 = 100.0;
    pub const MAX_FAIR_GAP_BPS: f64 = 15.0;
    pub const REQUOTE_BY: RequoteBy = RequoteBy::Replace;
    pub const STEER_POLL_MS: u64 = 100;
}

/// nano-SOL of `sol`.
#[must_use]
pub fn nano(sol: f64) -> i64 {
    (sol * NANO_PER_SOL).round() as i64
}

/// The level the key `key` names: `Confirmed` when it is absent.
fn commitment(key: &str, word: Option<&str>) -> anyhow::Result<Commitment> {
    match word {
        None | Some("confirmed") => Ok(Commitment::Confirmed),
        Some("processed") => Ok(Commitment::Processed),
        Some("finalized") => Ok(Commitment::Finalized),
        Some(word) => anyhow::bail!("{key} {word:?} is not processed, confirmed or finalized"),
    }
}

/// toml's refusal of `text` as its position and its message: never a line
/// of `text` (a file given by mistake, a keypair, is not echoed).
fn syntax_error(text: &str, e: &toml::de::Error) -> anyhow::Error {
    let Some(at) = e.span().map(|span| span.start) else {
        return anyhow::anyhow!("TOML: {}", e.message());
    };
    let before = text.get(..at).unwrap_or(text);
    let line = before.matches('\n').count() + 1;
    let column = before.rsplit('\n').next().map_or(0, |l| l.chars().count()) + 1;
    anyhow::anyhow!("TOML at line {line}, column {column}: {}", e.message())
}

/// The config in `text`. `Err` names every required key that is missing,
/// or the first value out of its range; a text that is no TOML of this
/// config, by its position and toml's message.
pub fn parse(text: &str) -> anyhow::Result<Config> {
    let raw: Raw = toml::from_str(text).map_err(|e| syntax_error(text, &e))?;
    // The keys a ladder does not read: refused with a `[ladder]` table, and
    // `quantity_sol` not required there.
    let unread: &[&str] = if raw.ladder.is_some() {
        &NOT_READ_IN_LADDER_MODE
    } else {
        &[]
    };
    // In the order of `NOT_READ_IN_LADDER_MODE`.
    let given = [
        raw.quantity_sol.is_some(),
        raw.half_spread_bps.is_some(),
        raw.skew_bps.is_some(),
        raw.requote_by.is_some(),
    ];
    for (key, given) in unread.iter().zip(given) {
        anyhow::ensure!(!given, "{key} is not read in ladder mode");
    }
    let required = [
        ("quantity_sol", raw.quantity_sol),
        ("target_sol", raw.target_sol),
        ("band_sol", raw.band_sol),
        ("loss_total_usd", raw.loss_total_usd),
        ("loss_hour_usd", raw.loss_hour_usd),
        ("rebalance_max_sol", raw.rebalance_max_sol),
        ("duration_s", raw.duration_s),
    ];
    let missing: Vec<&str> = required
        .iter()
        .filter(|(k, v)| v.is_none() && !unread.contains(k))
        .map(|(k, _)| *k)
        .collect();
    anyhow::ensure!(
        missing.is_empty(),
        "required key(s) missing, no default: {}",
        missing.join(", ")
    );
    let get = |v: Option<f64>| v.unwrap_or_default();
    let requote_by = match raw.requote_by.as_deref() {
        None => defaults::REQUOTE_BY,
        Some(word) => RequoteBy::parse(word)
            .ok_or_else(|| anyhow::anyhow!("requote_by {word:?} is not cancel or replace"))?,
    };
    let exec_commitment = commitment("commitment", raw.commitment.as_deref())?;
    let data_commitment = commitment("data_commitment", raw.data_commitment.as_deref())?;
    let adapter = DeriverseExecClientConfig::default();
    let c = Config {
        quantity: nano(get(raw.quantity_sol)),
        target: nano(get(raw.target_sol)),
        band: nano(get(raw.band_sol)),
        loss_total_usd: get(raw.loss_total_usd),
        loss_hour_usd: get(raw.loss_hour_usd),
        rebalance_max: nano(get(raw.rebalance_max_sol)),
        duration_s: get(raw.duration_s),
        half_spread_bps: raw.half_spread_bps.unwrap_or(defaults::HALF_SPREAD_BPS),
        skew_bps: raw.skew_bps.unwrap_or(defaults::SKEW_BPS),
        basis_half_life_s: raw.basis_half_life_s.unwrap_or(defaults::BASIS_HALF_LIFE_S),
        warmup_s: raw.warmup_s.unwrap_or(defaults::WARMUP_S),
        requote_steps: raw.requote_steps.unwrap_or(defaults::REQUOTE_STEPS),
        min_action_gap_ms: raw.min_action_gap_ms.unwrap_or(defaults::MIN_ACTION_GAP_MS),
        pause_move_bps: raw.pause_move_bps.unwrap_or(defaults::PAUSE_MOVE_BPS),
        pause_window_s: raw.pause_window_s.unwrap_or(defaults::PAUSE_WINDOW_S),
        pause_calm_s: raw.pause_calm_s.unwrap_or(defaults::PAUSE_CALM_S),
        ref_stale_s: raw.ref_stale_s.unwrap_or(defaults::REF_STALE_S),
        venue_stale_s: raw.venue_stale_s.unwrap_or(defaults::VENUE_STALE_S),
        max_rejects_in_row: raw
            .max_rejects_in_row
            .unwrap_or(defaults::MAX_REJECTS_IN_ROW),
        max_cancel_refused_in_row: raw
            .max_cancel_refused_in_row
            .unwrap_or(defaults::MAX_CANCEL_REFUSED_IN_ROW),
        answer_wait_s: raw.answer_wait_s.unwrap_or(defaults::ANSWER_WAIT_S),
        tick_ms: raw.tick_ms.unwrap_or(defaults::TICK_MS),
        exit_wait_s: raw.exit_wait_s.unwrap_or(defaults::EXIT_WAIT_S),
        start_wait_s: raw.start_wait_s.unwrap_or(defaults::START_WAIT_S),
        max_basis_bps: raw.max_basis_bps.unwrap_or(defaults::MAX_BASIS_BPS),
        max_fair_gap_bps: raw.max_fair_gap_bps.unwrap_or(defaults::MAX_FAIR_GAP_BPS),
        requote_by,
        compute_unit_limit: raw.compute_unit_limit.unwrap_or(adapter.compute_unit_limit),
        priority_fee_microlamports: raw
            .priority_fee_microlamports
            .unwrap_or(adapter.priority_fee_microlamports),
        blockhash_refresh_ms: raw
            .blockhash_refresh_ms
            .unwrap_or(adapter.blockhash_refresh_ms),
        signature_poll_interval_ms: raw
            .signature_poll_interval_ms
            .unwrap_or(adapter.signature_poll_interval_ms),
        skip_preflight: raw.skip_preflight.unwrap_or(adapter.skip_preflight),
        commitment: exec_commitment,
        data_commitment,
        ladder: raw.ladder.as_ref().map(ladder_config).transpose()?,
    };
    let floats = [
        ("quantity_sol", raw.quantity_sol),
        ("target_sol", raw.target_sol),
        ("band_sol", raw.band_sol),
        ("loss_total_usd", raw.loss_total_usd),
        ("loss_hour_usd", raw.loss_hour_usd),
        ("rebalance_max_sol", raw.rebalance_max_sol),
        ("duration_s", raw.duration_s),
        ("half_spread_bps", Some(c.half_spread_bps)),
        ("skew_bps", Some(c.skew_bps)),
        ("basis_half_life_s", Some(c.basis_half_life_s)),
        ("warmup_s", Some(c.warmup_s)),
        ("pause_move_bps", Some(c.pause_move_bps)),
        ("pause_window_s", Some(c.pause_window_s)),
        ("pause_calm_s", Some(c.pause_calm_s)),
        ("ref_stale_s", Some(c.ref_stale_s)),
        ("venue_stale_s", Some(c.venue_stale_s)),
        ("answer_wait_s", Some(c.answer_wait_s)),
        ("exit_wait_s", Some(c.exit_wait_s)),
        ("start_wait_s", Some(c.start_wait_s)),
        ("max_basis_bps", Some(c.max_basis_bps)),
        ("max_fair_gap_bps", Some(c.max_fair_gap_bps)),
    ];
    for (key, v) in floats {
        anyhow::ensure!(
            v.is_some_and(f64::is_finite) || unread.contains(&key),
            "{key} is not a finite number"
        );
    }
    let positive = [
        ("band_sol", get(raw.band_sol)),
        ("loss_total_usd", c.loss_total_usd),
        ("loss_hour_usd", c.loss_hour_usd),
        ("rebalance_max_sol", get(raw.rebalance_max_sol)),
        ("duration_s", c.duration_s),
        ("half_spread_bps", c.half_spread_bps),
        ("basis_half_life_s", c.basis_half_life_s),
        ("pause_move_bps", c.pause_move_bps),
        ("pause_window_s", c.pause_window_s),
        ("ref_stale_s", c.ref_stale_s),
        ("venue_stale_s", c.venue_stale_s),
        ("answer_wait_s", c.answer_wait_s),
        ("exit_wait_s", c.exit_wait_s),
        ("start_wait_s", c.start_wait_s),
        ("max_basis_bps", c.max_basis_bps),
        ("max_fair_gap_bps", c.max_fair_gap_bps),
    ];
    for (key, v) in positive {
        anyhow::ensure!(v > 0.0, "{key} = {v}: must be above 0");
    }
    let non_negative = [
        ("target_sol", get(raw.target_sol)),
        ("skew_bps", c.skew_bps),
        ("warmup_s", c.warmup_s),
        ("pause_calm_s", c.pause_calm_s),
    ];
    for (key, v) in non_negative {
        anyhow::ensure!(v >= 0.0, "{key} = {v}: must not be below 0");
    }
    anyhow::ensure!(
        c.quantity >= nano(MIN_QTY_SOL) || unread.contains(&"quantity_sol"),
        "quantity_sol is under the venue's least minimum {MIN_QTY_SOL}"
    );
    anyhow::ensure!(
        c.target >= c.band,
        "target_sol - band_sol is below 0: an ask at the band's lower edge would sell SOL \
         the account does not hold"
    );
    check_requote(Some(c.requote_steps), Some(c.min_action_gap_ms))?;
    anyhow::ensure!(c.tick_ms >= 1, "tick_ms must be at least 1");
    for (key, s) in [
        ("exit_wait_s", c.exit_wait_s),
        ("pause_window_s", c.pause_window_s),
    ] {
        anyhow::ensure!(s <= MAX_WAIT_S, "{key} = {s}: at most {MAX_WAIT_S} s");
    }
    for (key, sol) in [
        ("quantity_sol", get(raw.quantity_sol)),
        ("target_sol", get(raw.target_sol)),
        ("band_sol", get(raw.band_sol)),
        ("rebalance_max_sol", get(raw.rebalance_max_sol)),
    ] {
        anyhow::ensure!(sol <= MAX_SOL, "{key} = {sol}: at most {MAX_SOL} SOL");
    }
    anyhow::ensure!(
        c.tick_ms <= MAX_WAIT_MS,
        "tick_ms = {}: at most {MAX_WAIT_MS} ms",
        c.tick_ms
    );
    anyhow::ensure!(
        (1..=MAX_COMPUTE_UNIT_LIMIT).contains(&c.compute_unit_limit),
        "compute_unit_limit = {}: from 1 to {MAX_COMPUTE_UNIT_LIMIT}",
        c.compute_unit_limit
    );
    anyhow::ensure!(
        c.priority_lamports() <= MAX_PRIORITY_LAMPORTS,
        "priority_fee_microlamports = {} on compute_unit_limit = {} is a priority fee of {} \
         lamports a transaction: at most {MAX_PRIORITY_LAMPORTS}",
        c.priority_fee_microlamports,
        c.compute_unit_limit,
        c.priority_lamports()
    );
    anyhow::ensure!(
        c.blockhash_refresh_ms == 0
            || (BLOCKHASH_REFRESH_MS_MIN..=BLOCKHASH_REFRESH_MS_MAX)
                .contains(&c.blockhash_refresh_ms),
        "blockhash_refresh_ms = {}: 0, or {BLOCKHASH_REFRESH_MS_MIN} to \
         {BLOCKHASH_REFRESH_MS_MAX} ms",
        c.blockhash_refresh_ms
    );
    anyhow::ensure!(
        c.signature_poll_interval_ms >= MIN_SIGNATURE_POLL_INTERVAL_MS,
        "signature_poll_interval_ms = {}: at least {MIN_SIGNATURE_POLL_INTERVAL_MS} ms",
        c.signature_poll_interval_ms
    );
    Ok(c)
}

/// The config in the file at `path`.
pub fn load(path: &std::path::Path) -> anyhow::Result<Config> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("cannot read config {}: {e}", path.display()))?;
    parse(&text).map_err(|e| anyhow::anyhow!("config {}: {e:#}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../config/example.toml");
    const MONEY: &str = "quantity_sol = 0.02\ntarget_sol = 0.06\nband_sol = 0.04\n\
                         loss_total_usd = 0.5\nloss_hour_usd = 0.5\n\
                         rebalance_max_sol = 0.08\nduration_s = 900\n";

    #[test]
    fn the_example_holds_every_key_and_parses_with_the_defaults() {
        let c = parse(EXAMPLE).expect("the example parses");
        assert_eq!(c.quantity, 20_000_000);
        assert_eq!(c.target, 60_000_000);
        assert_eq!(c.band, 40_000_000);
        assert_eq!(c.rebalance_max, 80_000_000);
        // The example: the money keys, answer_wait_s, and every other key at
        // its default.
        let money_and_wait = format!("{MONEY}answer_wait_s = 420\n");
        assert_eq!(c, parse(&money_and_wait).expect("the money keys parse"));
        assert_eq!(c.answer_wait_s, 420.0);
        assert_eq!(c.half_spread_bps, defaults::HALF_SPREAD_BPS);
        assert_eq!(c.skew_bps, defaults::SKEW_BPS);
        assert_eq!(c.basis_half_life_s, defaults::BASIS_HALF_LIFE_S);
        assert_eq!(c.warmup_s, defaults::WARMUP_S);
        assert_eq!(c.requote_steps, defaults::REQUOTE_STEPS);
        assert_eq!(c.min_action_gap_ms, defaults::MIN_ACTION_GAP_MS);
        assert_eq!(c.pause_move_bps, defaults::PAUSE_MOVE_BPS);
        assert_eq!(c.pause_window_s, defaults::PAUSE_WINDOW_S);
        assert_eq!(c.pause_calm_s, defaults::PAUSE_CALM_S);
        assert_eq!(c.ref_stale_s, defaults::REF_STALE_S);
        assert_eq!(c.venue_stale_s, defaults::VENUE_STALE_S);
        assert_eq!(c.max_rejects_in_row, defaults::MAX_REJECTS_IN_ROW);
        assert_eq!(
            c.max_cancel_refused_in_row,
            defaults::MAX_CANCEL_REFUSED_IN_ROW
        );
        assert_eq!(c.tick_ms, defaults::TICK_MS);
        assert_eq!(c.exit_wait_s, defaults::EXIT_WAIT_S);
        assert_eq!(c.start_wait_s, defaults::START_WAIT_S);
        assert_eq!(c.max_basis_bps, defaults::MAX_BASIS_BPS);
        assert_eq!(c.max_fair_gap_bps, defaults::MAX_FAIR_GAP_BPS);
        assert_eq!(c.requote_by, defaults::REQUOTE_BY);
        assert_eq!(c.requote_by, RequoteBy::Replace);
        assert_eq!(c.commitment, Commitment::Confirmed);
        assert_eq!(c.data_commitment, Commitment::Confirmed);
        // Every key of the struct is in the example, uncommented.
        for key in [
            "quantity_sol",
            "target_sol",
            "band_sol",
            "loss_total_usd",
            "loss_hour_usd",
            "rebalance_max_sol",
            "duration_s",
            "half_spread_bps",
            "skew_bps",
            "basis_half_life_s",
            "warmup_s",
            "requote_steps",
            "min_action_gap_ms",
            "pause_move_bps",
            "pause_window_s",
            "pause_calm_s",
            "ref_stale_s",
            "venue_stale_s",
            "max_rejects_in_row",
            "max_cancel_refused_in_row",
            "answer_wait_s",
            "tick_ms",
            "exit_wait_s",
            "start_wait_s",
            "max_basis_bps",
            "max_fair_gap_bps",
            "requote_by",
            "compute_unit_limit",
            "priority_fee_microlamports",
            "blockhash_refresh_ms",
            "signature_poll_interval_ms",
            "skip_preflight",
            "commitment",
            "data_commitment",
        ] {
            assert!(
                EXAMPLE.lines().any(|l| l.starts_with(&format!("{key} ="))),
                "{key}"
            );
        }
    }

    #[test]
    fn the_two_commitment_keys_are_confirmed_by_default_and_one_of_three_words() {
        let c = parse(MONEY).expect("defaults");
        assert_eq!(
            (c.commitment, c.data_commitment),
            (Commitment::Confirmed, Commitment::Confirmed)
        );
        for (word, level) in [
            ("processed", Commitment::Processed),
            ("confirmed", Commitment::Confirmed),
            ("finalized", Commitment::Finalized),
        ] {
            let c = parse(&format!("{MONEY}commitment = \"{word}\"\n")).expect(word);
            assert_eq!(
                (c.commitment, c.data_commitment),
                (level, Commitment::Confirmed)
            );
            let c = parse(&format!("{MONEY}data_commitment = \"{word}\"\n")).expect(word);
            assert_eq!(
                (c.commitment, c.data_commitment),
                (Commitment::Confirmed, level)
            );
        }
        for key in ["commitment", "data_commitment"] {
            let e = parse(&format!("{MONEY}{key} = \"fast\"\n")).expect_err("refused");
            assert_eq!(
                format!("{e:#}"),
                format!("{key} \"fast\" is not processed, confirmed or finalized")
            );
        }
        assert!(parse(&format!("{MONEY}data_commitment = 1\n")).is_err());
    }

    #[test]
    fn a_resting_order_is_requoted_by_cancel_or_by_replace() {
        for (name, by) in [
            ("cancel", RequoteBy::Cancel),
            ("replace", RequoteBy::Replace),
        ] {
            let c = parse(&format!("{MONEY}requote_by = \"{name}\"\n")).expect(name);
            assert_eq!(c.requote_by, by);
            assert_eq!(by.as_str(), name);
        }
        let e = parse(&format!("{MONEY}requote_by = \"modify\"\n")).expect_err("refused");
        assert!(format!("{e:#}").contains("requote_by"), "{e:#}");
    }

    #[test]
    fn a_config_without_the_money_keys_is_refused_naming_each() {
        let e = parse("half_spread_bps = 3.0\n").expect_err("refused");
        let msg = format!("{e:#}");
        for key in [
            "quantity_sol",
            "target_sol",
            "band_sol",
            "loss_total_usd",
            "loss_hour_usd",
            "rebalance_max_sol",
            "duration_s",
        ] {
            assert!(msg.contains(key), "{msg}");
        }
        let one_missing = MONEY.replace("loss_hour_usd = 0.5\n", "");
        let msg = format!("{:#}", parse(&one_missing).expect_err("refused"));
        assert!(msg.contains("loss_hour_usd"), "{msg}");
        assert!(!msg.contains("loss_total_usd"), "{msg}");
    }

    #[test]
    fn a_file_that_is_no_config_is_refused_by_its_path_and_position_and_none_of_its_text() {
        // A made-up keypair file: one line, a JSON array of 64 numbers.
        let numbers: Vec<String> = (0..64)
            .map(|i| {
                if i == 61 {
                    "199".to_owned()
                } else {
                    (i + 3).to_string()
                }
            })
            .collect();
        let text = format!("[{}]\n", numbers.join(","));
        let path = std::env::temp_dir().join(format!(
            "drv-quoter-config-test-{}.json",
            std::process::id()
        ));
        std::fs::write(&path, &text).expect("the test file");
        let refused = load(&path);
        let _ = std::fs::remove_file(&path);
        let msg = format!("{:#}", refused.expect_err("no config"));
        assert!(msg.contains(&path.display().to_string()), "{msg}");
        assert!(msg.contains("line 1"), "{msg}");
        // Nothing of the line past its first two characters: not its start,
        // not the distinctive number late in it.
        assert!(!msg.contains(&text[2..22]), "{msg}");
        assert!(!msg.contains("63,199,65"), "{msg}");
    }

    #[test]
    fn a_duration_past_a_day_is_refused() {
        let with = |extra: &str| parse(&format!("{MONEY}{extra}\n"));
        assert!(with("exit_wait_s = 86400.0").is_ok());
        assert!(with("exit_wait_s = 86400.5").is_err());
        assert!(with("exit_wait_s = 1e300").is_err());
        assert!(with("tick_ms = 86400000").is_ok());
        assert!(with("tick_ms = 86400001").is_err());
        assert!(with("min_action_gap_ms = 86400000").is_ok());
        assert!(with("min_action_gap_ms = 86400001").is_err());
    }

    #[test]
    fn an_unknown_key_or_a_value_out_of_range_is_refused() {
        assert!(parse(&format!("{MONEY}half_spread = 2.5\n")).is_err());
        let refused = |from: &str, to: &str| {
            let text = MONEY.replace(from, to);
            assert_ne!(text, MONEY, "{from}");
            assert!(parse(&text).is_err(), "{to}");
        };
        // Under the venue's least minimum.
        refused("quantity_sol = 0.02", "quantity_sol = 0.019");
        // The band's lower edge under zero: an ask there sells SOL the
        // account does not hold.
        refused("band_sol = 0.04", "band_sol = 0.07");
        refused("band_sol = 0.04", "band_sol = 0.0");
        refused("loss_total_usd = 0.5", "loss_total_usd = 0.0");
        refused("loss_hour_usd = 0.5", "loss_hour_usd = -5.0");
        refused("rebalance_max_sol = 0.08", "rebalance_max_sol = 0.0");
        refused("duration_s = 900", "duration_s = 0");
        let with = |extra: &str| parse(&format!("{MONEY}{extra}\n"));
        assert!(with("half_spread_bps = 0.0").is_err());
        assert!(with("skew_bps = -1.0").is_err());
        assert!(with("requote_steps = 0").is_err());
        assert!(with("tick_ms = 0").is_err());
        assert!(with("basis_half_life_s = 0.0").is_err());
        assert!(with("pause_window_s = 0.0").is_err());
        assert!(with("ref_stale_s = 0.0").is_err());
        assert!(with("exit_wait_s = 0.0").is_err());
        assert!(with("answer_wait_s = 0.0").is_err());
        assert!(with("max_basis_bps = 0.0").is_err());
        assert!(with("max_fair_gap_bps = 0.0").is_err());
        // A pause window above a day: its samples are held and read.
        assert!(with("pause_window_s = 86401.0").is_err());
        assert!(with("pause_window_s = 1e30").is_err());
        assert!(with("pause_window_s = 86400.0").is_ok());
        // A SOL amount above what the nano-SOL arithmetic holds.
        refused("rebalance_max_sol = 0.08", "rebalance_max_sol = 2e9");
        refused("quantity_sol = 0.02", "quantity_sol = 2e9");
        let huge = MONEY
            .replace("target_sol = 0.06", "target_sol = 5e9")
            .replace("band_sol = 0.04", "band_sol = 5e9");
        assert!(parse(&huge).is_err());
        // A band edge exactly at zero is allowed.
        assert!(parse(&MONEY.replace("band_sol = 0.04", "band_sol = 0.06")).is_ok());
    }

    #[test]
    fn the_compute_budget_is_the_adapters_by_default_and_its_fee_is_bounded() {
        let adapter = deriverse_nt::config::DeriverseExecClientConfig::default();
        let c = parse(MONEY).expect("defaults");
        assert_eq!(c.compute_unit_limit, adapter.compute_unit_limit);
        assert_eq!(
            c.priority_fee_microlamports,
            adapter.priority_fee_microlamports
        );
        assert_eq!(c.lamports_per_tx(), 5_400);
        let with = |extra: &str| parse(&format!("{MONEY}{extra}\n"));
        // The same priority fee asked on a tenth of the units.
        let c = with("compute_unit_limit = 40000\npriority_fee_microlamports = 10000").expect("ok");
        assert_eq!(
            (c.compute_unit_limit, c.priority_fee_microlamports),
            (40_000, 10_000)
        );
        assert_eq!(c.lamports_per_tx(), 5_400);
        assert_eq!(
            with("compute_unit_limit = 40000")
                .expect("ok")
                .lamports_per_tx(),
            5_040
        );
        // A part of a lamport is a lamport.
        let c = with("compute_unit_limit = 1\npriority_fee_microlamports = 1").expect("ok");
        assert_eq!(c.lamports_per_tx(), 5_001);
        assert_eq!(
            with("priority_fee_microlamports = 0")
                .expect("ok")
                .lamports_per_tx(),
            5_000
        );
        assert!(with("compute_unit_limit = 0").is_err());
        assert!(with("compute_unit_limit = 1400000\npriority_fee_microlamports = 0").is_ok());
        assert!(with("compute_unit_limit = 1400001\npriority_fee_microlamports = 0").is_err());
        // 100 000 lamports of priority fee a transaction is the most: at
        // 400 000 units, 250 000 micro-lamports a unit.
        assert!(with("priority_fee_microlamports = 250000").is_ok());
        let e = with("priority_fee_microlamports = 250001").expect_err("over");
        assert!(
            format!("{e:#}").contains("priority_fee_microlamports"),
            "{e:#}"
        );
        assert!(with("priority_fee_microlamports = 9000000000000000000").is_err());
    }

    #[test]
    fn the_blockhash_refresh_is_the_adapters_by_default_and_0_or_100_to_2_500() {
        let adapter = deriverse_nt::config::DeriverseExecClientConfig::default();
        let c = parse(MONEY).expect("defaults");
        assert_eq!(c.blockhash_refresh_ms, adapter.blockhash_refresh_ms);
        assert_eq!(c.blockhash_refresh_ms, 0);
        let with = |ms: u64| parse(&format!("{MONEY}blockhash_refresh_ms = {ms}\n"));
        for ms in [0, 100, 2_500] {
            assert_eq!(with(ms).expect("in range").blockhash_refresh_ms, ms);
        }
        for ms in [1, 99, 2_501] {
            let e = with(ms).expect_err("out of range");
            assert!(format!("{e:#}").contains("blockhash_refresh_ms"), "{e:#}");
        }
    }

    #[test]
    fn the_signature_poll_interval_is_the_adapters_by_default_and_at_least_100() {
        let adapter = deriverse_nt::config::DeriverseExecClientConfig::default();
        let c = parse(MONEY).expect("defaults");
        assert_eq!(
            c.signature_poll_interval_ms,
            adapter.signature_poll_interval_ms
        );
        assert_eq!(c.signature_poll_interval_ms, 500);
        let with = |ms: u64| parse(&format!("{MONEY}signature_poll_interval_ms = {ms}\n"));
        for ms in [100, 250, 60_000] {
            assert_eq!(with(ms).expect("taken").signature_poll_interval_ms, ms);
        }
        for ms in [0, 99] {
            let e = with(ms).expect_err("under the least");
            assert!(
                format!("{e:#}").contains(&format!("signature_poll_interval_ms = {ms}")),
                "{e:#}"
            );
        }
    }

    #[test]
    fn skip_preflight_is_the_adapters_by_default_and_a_bool() {
        let adapter = deriverse_nt::config::DeriverseExecClientConfig::default();
        let c = parse(MONEY).expect("defaults");
        assert_eq!(c.skip_preflight, adapter.skip_preflight);
        assert!(!c.skip_preflight);
        for (value, skip) in [("true", true), ("false", false)] {
            let c = parse(&format!("{MONEY}skip_preflight = {value}\n")).expect(value);
            assert_eq!(c.skip_preflight, skip);
        }
        assert!(parse(&format!("{MONEY}skip_preflight = 1\n")).is_err());
    }

    /// The two sides of the ladder of [`ladder_text`] by default.
    const LADDER_BID: &str = "near = 1\nfar = 16\ntilt = 5000\ncount = 8\nbudget = 37.97\n";
    const LADDER_ASK: &str = "near = 1\nfar = 16\ntilt = 15000\ncount = 8\nbudget = 0.64\n";

    /// `MONEY` without its `quantity_sol` line, then a `[ladder]` table of
    /// `table` and the two sides.
    fn ladder_text(table: &str, bid: &str, ask: &str) -> String {
        format!(
            "{}[ladder]\n{table}[ladder.bid]\n{bid}[ladder.ask]\n{ask}",
            MONEY.replace("quantity_sol = 0.02\n", "")
        )
    }

    /// The ladder config of the tests.
    fn ladder_toml() -> String {
        ladder_text("steer_file = \"s.json\"\n", LADDER_BID, LADDER_ASK)
    }

    #[test]
    fn a_ladder_table_switches_the_mode_and_its_budgets_are_raw() {
        let c = parse(&ladder_toml()).expect("the ladder config parses");
        assert_eq!(
            c.ladder,
            Some(LadderConfig {
                numbers: Numbers {
                    bid: ladder::Side {
                        near: 1,
                        far: 16,
                        tilt: 5000,
                        budget: 37_970_000,
                        count: 8,
                    },
                    ask: ladder::Side {
                        near: 1,
                        far: 16,
                        tilt: 15000,
                        budget: 640_000_000,
                        count: 8,
                    },
                    limits: [None; 2],
                },
                steer_file: Some("s.json".into()),
                steer_poll_ms: defaults::STEER_POLL_MS,
            })
        );
        assert_eq!(defaults::STEER_POLL_MS, 100);
        assert_eq!(c.quantity, 0);
        // No steer file: the table's numbers alone.
        let c = parse(&ladder_text("", LADDER_BID, LADDER_ASK)).expect("parses");
        assert_eq!(c.ladder.map(|l| l.steer_file), Some(None));
    }

    #[test]
    fn without_a_ladder_table_the_config_is_as_before() {
        assert_eq!(parse(MONEY).expect("parses").ladder, None);
        let e = parse(&MONEY.replace("quantity_sol = 0.02\n", "")).expect_err("refused");
        assert!(format!("{e:#}").contains("quantity_sol"), "{e:#}");
    }

    #[test]
    fn in_ladder_mode_the_four_keys_it_does_not_read_are_refused() {
        for (key, line) in NOT_READ_IN_LADDER_MODE.iter().zip([
            "quantity_sol = 0.02\n",
            "half_spread_bps = 2.5\n",
            "skew_bps = 1.5\n",
            "requote_by = \"replace\"\n",
        ]) {
            assert!(line.starts_with(key), "{key}");
            // Read without a `[ladder]` table.
            assert!(
                parse(&format!("{line}{}", MONEY.replace(line, ""))).is_ok(),
                "{key}"
            );
            let e = parse(&format!("{line}{}", ladder_toml())).expect_err(key);
            assert!(
                format!("{e:#}").contains(&format!("{key} is not read in ladder mode")),
                "{e:#}"
            );
        }
    }

    #[test]
    fn ladder_numbers_are_refused_as_draw_refuses_them() {
        let side = |near: u32, far: u32, tilt: u32, count: u32, budget: &str| {
            format!(
                "near = {near}\nfar = {far}\ntilt = {tilt}\ncount = {count}\nbudget = {budget}\n"
            )
        };
        let refused = |bid: &str, ask: &str, what: &str| {
            let e = parse(&ladder_text("", bid, ask)).expect_err(what);
            assert!(format!("{e:#}").contains(what), "{what}: {e:#}");
        };
        refused(
            &side(1, 16, 5000, 17, "37.97"),
            &side(1, 16, 15000, 16, "0.64"),
            "TooManyQuotes(33)",
        );
        refused(&side(1, 16, 20001, 8, "1"), LADDER_ASK, "Tilt(20001)");
        refused(LADDER_BID, &side(1, 16, 20001, 8, "1"), "Tilt(20001)");
        refused(&side(0, 16, 5000, 1, "1"), LADDER_ASK, "Levels");
        refused(LADDER_BID, &side(3, 2, 5000, 2, "1"), "Levels");
        let none = side(0, 0, 10000, 0, "0");
        let c = parse(&ladder_text("", &none, LADDER_ASK)).expect("a side of no quote");
        assert_eq!(c.ladder.map(|l| l.numbers.bid.count), Some(0));
        for budget in ["-0.1", "nan", "inf", "1e10"] {
            refused(
                &side(1, 16, 5000, 8, budget),
                LADDER_ASK,
                "ladder.bid.budget",
            );
            refused(
                LADDER_BID,
                &side(1, 16, 15000, 8, budget),
                "ladder.ask.budget",
            );
        }
        // An unknown key in a side.
        let wide = format!("{LADDER_BID}width = 3\n");
        assert!(parse(&ladder_text("", &wide, LADDER_ASK)).is_err());
        let poll = |ms: u64| {
            parse(&ladder_text(
                &format!("steer_poll_ms = {ms}\n"),
                LADDER_BID,
                LADDER_ASK,
            ))
        };
        for ms in [9, 60_001] {
            let e = poll(ms).expect_err("out of range");
            assert!(format!("{e:#}").contains("steer_poll_ms"), "{e:#}");
        }
        for ms in [MIN_STEER_POLL_MS, MAX_STEER_POLL_MS] {
            assert_eq!(
                poll(ms).expect("in range").ladder.map(|l| l.steer_poll_ms),
                Some(ms)
            );
        }
        assert_eq!((MIN_STEER_POLL_MS, MAX_STEER_POLL_MS), (10, 60_000));
        let e = parse(&ladder_text("steer_file = \"\"\n", LADDER_BID, LADDER_ASK))
            .expect_err("an empty path");
        assert!(format!("{e:#}").contains("steer_file"), "{e:#}");
    }

    const LADDER_EXAMPLE: &str = include_str!("../config/ladder.toml");

    /// The key of each `key = value` line of `text` before its first table.
    fn top_level_keys(text: &str) -> Vec<&str> {
        text.lines()
            .take_while(|l| !l.starts_with('['))
            .filter(|l| !l.starts_with('#'))
            .filter_map(|l| l.split_once(" = ").map(|(k, _)| k.trim()))
            .collect()
    }

    #[test]
    fn each_side_may_have_a_limit_a_price_above_0() {
        let limits = |bid: &str, ask: &str| {
            let with = |side: &str, limit: &str| format!("{side}{limit}");
            parse(&ladder_text(
                "",
                &with(LADDER_BID, bid),
                &with(LADDER_ASK, ask),
            ))
            .map(|c| c.ladder.expect("a ladder table").numbers.limits)
        };
        assert_eq!(limits("", "").expect("parses"), [None, None]);
        let (bid, ask) = ("limit = 54.5\n", "limit = 61\n");
        let both = [Some(54_500_000_000), Some(61_000_000_000)];
        assert_eq!(limits(bid, ask).expect("parses"), both);
        assert_eq!(limits(bid, "").expect("parses"), [both[0], None]);
        assert_eq!(limits("", ask).expect("parses"), [None, both[1]]);
        // Two limits that cross: between them both sides follow the market.
        assert!(limits("limit = 61\n", "limit = 54.5\n").is_ok());
        // No price left for the farthest level, level 8 here: under the bid's
        // limit, or over the ask's.
        for (key, got) in [
            ("ladder.bid.limit", limits("limit = 7e-9\n", "")),
            ("ladder.ask.limit", limits("", "limit = 1e10\n")),
            ("ladder.ask.limit", limits("", "limit = 1e300\n")),
        ] {
            let e = got.expect_err(key).to_string();
            assert_eq!(e, format!("{key} leaves the farthest level no price"));
        }
        assert!(limits("limit = 1e9\n", "limit = 1e9\n").is_ok());
        for limit in ["0", "-61.25", "1e-10", "nan", "inf"] {
            let line = format!("limit = {limit}\n");
            for (key, refused) in [
                ("ladder.bid.limit", limits(&line, "")),
                ("ladder.ask.limit", limits("", &line)),
            ] {
                let e = format!("{:#}", refused.expect_err(key));
                assert_eq!(e, format!("{key} is not a price above 0"), "{limit}");
            }
        }
    }

    #[test]
    fn the_ladder_example_holds_every_ladder_key_and_parses() {
        let c = parse(LADDER_EXAMPLE).expect("the ladder example parses");
        let l = c.ladder.as_ref().expect("a ladder table");
        assert_eq!((c.target, c.band), (100_000_000, 60_000_000));
        assert_eq!(l.steer_file, Some(PathBuf::from("steer.json")));
        assert_eq!(l.steer_poll_ms, defaults::STEER_POLL_MS);
        let side = |budget: i64| ladder::Side {
            near: 1,
            far: 2,
            tilt: ladder::TILT_FLAT,
            budget,
            count: 2,
        };
        assert_eq!(
            l.numbers,
            Numbers {
                bid: side(2_500_000),
                ask: side(50_000_000),
                limits: [None; 2],
            }
        );
        let example = top_level_keys(EXAMPLE);
        let keys = top_level_keys(LADDER_EXAMPLE);
        assert!(example.len() > 30, "{example:?}");
        for key in &example {
            assert_eq!(
                keys.contains(key),
                !NOT_READ_IN_LADDER_MODE.contains(key),
                "{key}"
            );
        }
        assert_eq!(keys.len(), example.len() - NOT_READ_IN_LADDER_MODE.len());
        for key in [
            "steer_file",
            "steer_poll_ms",
            "near",
            "far",
            "tilt",
            "count",
            "budget",
        ] {
            assert!(
                LADDER_EXAMPLE
                    .lines()
                    .any(|l| l.starts_with(&format!("{key} ="))),
                "{key}"
            );
        }
    }

    /// The example's ladder at 59.34, the venue's touch 59.335/59.35, at its
    /// target, with an account of 0.661 SOL and 113.25 USDC: two quotes a
    /// side, 1.25 USDC each bid and 0.025 SOL each ask.
    #[test]
    fn the_ladder_example_draws_two_quotes_a_side_at_59_34() {
        use crate::ladder::{Quote, ASK, BID};
        use crate::ladder_mode::{draw_ladder, Balances, Inputs};
        use crate::price::to_raw;

        let c = parse(LADDER_EXAMPLE).expect("the ladder example parses");
        let numbers = c.ladder.expect("a ladder table").numbers;
        let d = draw_ladder(&Inputs {
            centre: to_raw(59.34),
            venue_bid: to_raw(59.335),
            venue_ask: to_raw(59.35),
            venue_bid_size: 1_000_000_000,
            venue_ask_size: 1_000_000_000,
            own_bid: None,
            own_ask: None,
            inventory: c.target,
            band: crate::inventory::Band {
                target: c.target,
                half_width: c.band,
            },
            balances: Some(Balances {
                sol: 661_000_000,
                usdc: 113_250_000,
                behind: false,
            }),
            left: [None; 2],
            numbers,
        });
        let quote = |side: u8, price: f64, size: i64| Quote {
            side,
            price: to_raw(price),
            size,
        };
        assert_eq!(
            d.quotes,
            [
                quote(BID, 59.335, 21_066_000),
                quote(BID, 59.33, 21_068_000),
                quote(ASK, 59.345, 25_000_000),
                quote(ASK, 59.35, 25_000_000),
            ]
        );
        assert!(d.dropped.is_empty() && d.crossing.is_empty(), "{d:?}");
        assert_eq!(d.budgets, [2_500_000, 50_000_000]);
    }
}
