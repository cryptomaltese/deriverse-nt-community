//! A ladder's total amounts: the USDC its bids may spend and the SOL its
//! asks may sell in all, what the fills of one count have traded of them,
//! and the count's file, which a later run of the same count goes on from.
//! README, "Ladder mode".

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use deriverse_nt::tx::build::qty_to_raw;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::cli::{ASSET_DECS, CRNCY_DECS};
use crate::config::{MAX_SOL, MAX_USDC};
use crate::ledger::Side;

/// `raw` 10⁻⁶ USDC in USDC.
fn usdc(raw: i64) -> f64 {
    raw as f64 / 10_f64.powi(CRNCY_DECS as i32)
}

/// `raw` nano-SOL in SOL.
fn sol(raw: i64) -> f64 {
    raw as f64 / 10_f64.powi(ASSET_DECS as i32)
}

/// The amounts of a steer document and the count they are of; `None`: no
/// limit. Raw: 10⁻⁶ USDC, nano-SOL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StopAfter {
    pub id: u64,
    pub usdc: Option<i64>,
    pub sol: Option<i64>,
}

impl StopAfter {
    /// The amounts `usdc` and `sol` of the count `id`, each, when given,
    /// finite, above 0 (once raw too) and at most [`MAX_USDC`] and
    /// [`MAX_SOL`]. The error quotes neither.
    pub fn new(id: u64, usdc: Option<f64>, sol: Option<f64>) -> Result<Self, String> {
        let raw = |key: &str, amount: Option<f64>, max: f64, decs: u32| {
            amount
                .map(|a| {
                    let raw = if a.is_finite() && a <= max {
                        qty_to_raw(a, decs)
                    } else {
                        0
                    };
                    if raw > 0 {
                        Ok(raw)
                    } else {
                        Err(format!(
                            "stop_after.{key} is not an amount above 0 and at most {max}"
                        ))
                    }
                })
                .transpose()
        };
        Ok(Self {
            id,
            usdc: raw("usdc", usdc, MAX_USDC, CRNCY_DECS)?,
            sol: raw("sol", sol, MAX_SOL, ASSET_DECS)?,
        })
    }

    /// The amounts as a steer document writes them.
    #[must_use]
    pub fn json(&self) -> Value {
        json!({"id": self.id, "usdc": self.usdc.map(usdc), "sol": self.sol.map(sol)})
    }
}

/// One count: its id (none before a first one), what its fills traded, and
/// what the last decision read and found. Each pair is the bid's, then the
/// ask's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    id: Option<u64>,
    /// The amounts in force: 10⁻⁶ USDC, nano-SOL.
    limits: [Option<i64>; 2],
    /// 10⁻⁶ USDC.
    paid: i64,
    got: i64,
    /// nano-SOL.
    bought: i64,
    sold: i64,
    /// A side found used up: what was left of its amount then.
    used_up_at: [Option<i64>; 2],
    done: bool,
}

impl Tally {
    /// The amounts `s` are in force: under another id a new count, from
    /// zero; none, the count goes on without a limit.
    pub fn take(&mut self, s: Option<StopAfter>) {
        if let Some(s) = s.filter(|s| self.id != Some(s.id)) {
            *self = Self {
                id: Some(s.id),
                ..Self::default()
            };
        }
        self.limits = s.map_or([None; 2], |s| [s.usdc, s.sol]);
    }

    /// One fill: `qty` nano-SOL at `px` USD; nothing before a first count.
    pub fn fill(&mut self, side: Side, qty: i64, px: f64) {
        if self.id.is_none() {
            return;
        }
        let usdc = (px * qty as f64 / 1e3).round() as i64;
        let (money, asset) = match side {
            Side::Buy => (&mut self.paid, &mut self.bought),
            Side::Sell => (&mut self.got, &mut self.sold),
        };
        *money = money.saturating_add(usdc);
        *asset = asset.saturating_add(qty);
    }

    /// What each side may still trade: its amount less what the count has
    /// spent of it net of what came back, at least 0; none, no limit.
    #[must_use]
    pub fn left(&self) -> [Option<i64>; 2] {
        let net = [
            self.paid.saturating_sub(self.got),
            self.sold.saturating_sub(self.bought),
        ];
        [0, 1].map(|k| self.limits[k].map(|l| l.saturating_sub(net[k].max(0)).max(0)))
    }

    /// Judges each side with a count above 0 (`counts`) and an amount: used
    /// up when `funds(side, left)` does not fund one quote, and from then on
    /// until more is left than when it was found so. Done: a side has a
    /// count above 0, and each that has is used up. Returns what each side
    /// may rest: 0 for one used up, else [`Tally::left`].
    pub fn judge(
        &mut self,
        counts: [u32; 2],
        funds: impl Fn(usize, i64) -> bool,
    ) -> [Option<i64>; 2] {
        let left = self.left();
        for k in [0, 1] {
            let now = left[k].filter(|_| counts[k] > 0);
            let stays = self.used_up_at[k]
                .zip(now)
                .is_some_and(|(at, now)| now <= at);
            if !stays {
                self.used_up_at[k] = now.filter(|now| !funds(k, *now));
            }
        }
        let mut quoting = [0, 1].into_iter().filter(|k| counts[*k] > 0).peekable();
        self.done = quoting.peek().is_some() && quoting.all(|k| self.used_up_at[k].is_some());
        [0, 1].map(|k| self.used_up_at[k].map(|_| 0).or(left[k]))
    }

    /// The `stop_after` event, and the count's file: the id, the amounts in
    /// force and the four sums in USDC and SOL, the sides used up, and
    /// done. None before a first count.
    #[must_use]
    pub fn line(&self, ts: u64) -> Option<Value> {
        let [bid, ask] = self.used_up_at.map(|at| at.is_some());
        self.id.map(|id| {
            json!({
                "ts": ts, "kind": "stop_after", "id": id,
                "usdc": self.limits[0].map(usdc), "sol": self.limits[1].map(sol),
                "paid": usdc(self.paid), "got": usdc(self.got),
                "bought": sol(self.bought), "sold": sol(self.sold),
                "used_up": {"bid": bid, "ask": ask}, "done": self.done,
            })
        })
    }
}

/// The count's file of the steer file at `steer_file`: its path, then
/// `.spent`.
#[must_use]
pub fn count_file(steer_file: &Path) -> PathBuf {
    let mut path = OsString::from(steer_file);
    path.push(".spent");
    path.into()
}

/// What a run reads of the count's file: the line's id and sums.
#[derive(Deserialize)]
struct Saved {
    id: u64,
    paid: f64,
    got: f64,
    bought: f64,
    sold: f64,
}

/// The count the file at `path` holds: a count of no id when there is no
/// file. `Err` for a file that cannot be read or is no count, naming the
/// path and nothing of its text.
pub fn saved(path: &Path) -> Result<Tally, String> {
    let refused = |why: String| format!("the count in {} is refused: {why}", path.display());
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Tally::default()),
        Err(e) => return Err(refused(e.kind().to_string())),
    };
    let s: Saved = serde_json::from_slice(&bytes)
        .map_err(|e| refused(format!("JSON at line {}, column {}", e.line(), e.column())))?;
    if ![s.paid, s.got, s.bought, s.sold]
        .iter()
        .all(|v| v.is_finite() && *v >= 0.0)
    {
        return Err(refused("a sum is under 0".to_owned()));
    }
    Ok(Tally {
        id: Some(s.id),
        paid: qty_to_raw(s.paid, CRNCY_DECS),
        got: qty_to_raw(s.got, CRNCY_DECS),
        bought: qty_to_raw(s.bought, ASSET_DECS),
        sold: qty_to_raw(s.sold, ASSET_DECS),
        ..Tally::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const USDC: i64 = 1_000_000;
    const SOL: i64 = 1_000_000_000;

    fn amounts(id: u64, usdc: Option<f64>, sol: Option<f64>) -> Option<StopAfter> {
        Some(StopAfter::new(id, usdc, sol).expect("amounts"))
    }

    /// A count of `usdc` and `sol`, id 1.
    fn tally(usdc: Option<f64>, sol: Option<f64>) -> Tally {
        let mut t = Tally::default();
        t.take(amounts(1, usdc, sol));
        t
    }

    /// One minimum order: 1.5 USDC, 0.02 SOL.
    fn funds(k: usize, left: i64) -> bool {
        left >= [1_500_000, SOL / 50][k]
    }

    #[test]
    fn an_amount_is_above_0_and_at_most_its_most_or_refused_by_its_key() {
        assert_eq!(
            StopAfter::new(3, Some(600.0), None),
            Ok(StopAfter {
                id: 3,
                usdc: Some(600 * USDC),
                sol: None
            })
        );
        for bad in [0.0, -1.0, 1e-10, 2e9, f64::NAN, f64::INFINITY] {
            for (usdc, sol, key) in [
                (Some(bad), None, "stop_after.usdc "),
                (None, Some(bad), "stop_after.sol "),
            ] {
                let e = StopAfter::new(3, usdc, sol).expect_err(key);
                assert!(e.starts_with(key), "{bad}: {e}");
            }
        }
    }

    #[test]
    fn what_comes_back_refills_a_side_and_never_past_its_amount() {
        let mut t = tally(Some(600.0), Some(5.0));
        assert_eq!(t.left(), [Some(600 * USDC), Some(5 * SOL)]);
        // 2 SOL bought at 100: 200 USDC spent; the asks may still sell 5.
        t.fill(Side::Buy, 2 * SOL, 100.0);
        assert_eq!(t.left(), [Some(400 * USDC), Some(5 * SOL)]);
        // 1 SOL sold at 110: 110 of the 200 came back.
        t.fill(Side::Sell, SOL, 110.0);
        assert_eq!(t.left(), [Some(510 * USDC), Some(5 * SOL)]);
        // 3 SOL sold at 110: more came back than was spent, 2 SOL net sold.
        t.fill(Side::Sell, 3 * SOL, 110.0);
        assert_eq!(t.left(), [Some(600 * USDC), Some(3 * SOL)]);
        // More spent than the amount: nothing left, never under 0.
        t.fill(Side::Buy, 100 * SOL, 100.0);
        assert_eq!(t.left(), [Some(0), Some(5 * SOL)]);
    }

    #[test]
    fn a_new_version_keeps_the_count_and_a_new_id_starts_one() {
        let mut t = tally(Some(600.0), None);
        t.fill(Side::Buy, 2 * SOL, 100.0);
        t.take(amounts(1, Some(900.0), None));
        assert_eq!(t.left(), [Some(700 * USDC), None]);
        // An amount under what was spent leaves nothing.
        t.take(amounts(1, Some(150.0), None));
        assert_eq!(t.left(), [Some(0), None]);
        // Without amounts there is no limit, and the count goes on.
        t.take(None);
        assert_eq!(t.left(), [None, None]);
        t.fill(Side::Buy, SOL, 100.0);
        t.take(amounts(1, Some(900.0), None));
        assert_eq!(t.left(), [Some(600 * USDC), None]);
        t.take(amounts(2, Some(900.0), None));
        assert_eq!(t, {
            let mut new = Tally::default();
            new.take(amounts(2, Some(900.0), None));
            new
        });
        assert_eq!(t.left(), [Some(900 * USDC), None]);
    }

    #[test]
    fn a_fill_before_a_first_count_counts_for_none() {
        let mut t = Tally::default();
        t.fill(Side::Buy, SOL, 100.0);
        assert_eq!((t, t.line(1)), (Tally::default(), None));
    }

    #[test]
    fn one_side_used_up_is_done_until_a_version_gives_it_more() {
        let mut t = tally(Some(101.0), None);
        assert_eq!(t.judge([3, 0], funds), [Some(101 * USDC), None]);
        assert!(!t.done);
        t.fill(Side::Buy, SOL, 100.0);
        assert_eq!(t.judge([3, 0], funds), [Some(0), None]);
        assert!(t.done);
        // A price at which the rest would fund an order does not undo it.
        assert_eq!(t.judge([3, 0], |_, _| true), [Some(0), None]);
        // Nor does a version of the same amount; a larger one does.
        t.take(amounts(1, Some(101.0), None));
        assert_eq!(t.judge([3, 0], |_, _| true), [Some(0), None]);
        t.take(amounts(1, Some(111.0), None));
        assert_eq!(t.judge([3, 0], funds), [Some(11 * USDC), None]);
        assert!(!t.done);
        // No amount: no limit, and nothing is used up.
        t.take(None);
        assert_eq!(t.judge([3, 0], |_, _| false), [None, None]);
        assert!(!t.done);
    }

    #[test]
    fn with_both_sides_the_one_used_up_waits_for_the_other_s_fills() {
        let mut t = tally(Some(100.0), Some(5.0));
        t.fill(Side::Buy, SOL, 100.0);
        assert_eq!(t.judge([3, 3], funds), [Some(0), Some(5 * SOL)]);
        assert!(!t.done, "the asks have some left");
        t.fill(Side::Sell, SOL / 2, 102.0);
        assert_eq!(t.judge([3, 3], funds), [Some(51 * USDC), Some(5 * SOL)]);
        // Each used up, bought high and sold low: neither waits for the
        // other.
        t.fill(Side::Buy, 5 * SOL, 100.0);
        t.fill(Side::Sell, 11 * SOL, 40.0);
        t.take(amounts(1, Some(80.0), Some(5.5)));
        assert_eq!(t.judge([3, 3], funds), [Some(0), Some(0)]);
        assert!(t.done);
        // A side without a quote is neither used up nor waited for.
        assert_eq!(t.judge([3, 0], funds)[0], Some(0));
        assert_eq!(t.used_up_at[1], None);
        assert!(t.done);
        t.judge([0, 0], funds);
        assert!(!t.done, "no side quotes");
    }

    #[test]
    fn the_file_s_count_goes_on_where_the_line_left_it() {
        let dir = std::env::temp_dir().join(format!("drv-quoter-count-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("the directory");
        let path = count_file(&dir.join("steer.json"));
        assert_eq!(path, dir.join("steer.json.spent"));
        assert_eq!(saved(&path), Ok(Tally::default()), "no file");

        let mut t = tally(Some(600.0), Some(5.0));
        t.fill(Side::Buy, 1_234_567_891, 76.765);
        t.fill(Side::Sell, 20_833_001, 76.77);
        t.judge([3, 3], funds);
        std::fs::write(&path, t.line(9).expect("a line").to_string()).expect("written");
        let mut read = saved(&path).expect("a count");
        read.take(amounts(1, Some(600.0), Some(5.0)));
        assert_eq!(read, t);

        for (text, why) in [
            ("", "JSON at line 1, column 0"),
            ("{\"id\":1,\"paid\":77.5", "JSON at line 1, column 19"),
            (
                "{\"id\":1,\"paid\":-1,\"got\":0,\"bought\":0,\"sold\":0}",
                "a sum is under 0",
            ),
        ] {
            std::fs::write(&path, text).expect("written");
            let e = saved(&path).expect_err(why);
            assert!(e.ends_with(why), "{e}");
            assert!(e.contains("steer.json.spent") && !e.contains("77.5"), "{e}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_line_is_the_count_in_usdc_and_sol() {
        let mut t = tally(Some(101.0), None);
        t.fill(Side::Buy, SOL, 100.5);
        t.judge([3, 0], funds);
        assert_eq!(
            t.line(9),
            Some(json!({
                "ts": 9, "kind": "stop_after", "id": 1, "usdc": 101.0, "sol": null,
                "paid": 100.5, "got": 0.0, "bought": 1.0, "sold": 0.0,
                "used_up": {"bid": true, "ask": false}, "done": true,
            }))
        );
    }
}
