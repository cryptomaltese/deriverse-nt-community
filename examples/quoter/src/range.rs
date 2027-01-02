//! The price range of a ladder: the prices within which it rests. It holds
//! a suspension, moves no quote and drops none. README, "Ladder mode".

use crate::config::Numbers;
use crate::pause::{Edge, Latch};
use crate::price::to_raw;

/// The two edges, raw prices; `None`: no limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Range {
    pub min: Option<i64>,
    pub max: Option<i64>,
}

impl Range {
    /// How far inside the nearer edge `centre` is, under 0 past it; `None`:
    /// no limit.
    fn inside(&self, centre: i64) -> Option<i128> {
        let c = i128::from(centre);
        let from_min = self.min.map(|min| c - i128::from(min));
        let from_max = self.max.map(|max| i128::from(max) - c);
        from_min.into_iter().chain(from_max).min()
    }

    /// The range of `min` and `max` in USD, each a finite price above 0 when
    /// given, and `min` below `max`. The error quotes neither.
    pub fn new(min: Option<f64>, max: Option<f64>) -> Result<Self, String> {
        for (key, usd) in [("min", min), ("max", max)] {
            if usd.is_some_and(|p| !(p.is_finite() && p > 0.0)) {
                return Err(format!("range.{key} is not a price above 0"));
            }
        }
        let (min, max) = (min.map(to_raw), max.map(to_raw));
        if min.zip(max).is_some_and(|(min, max)| min >= max) {
            return Err("range.min is not below range.max".to_owned());
        }
        Ok(Self { min, max })
    }
}

/// How far inside an edge the centre is, in price steps, at the two changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lines {
    /// Under it: paused.
    pub pause: u64,
    /// From it on: running.
    pub resume: u64,
}

impl Lines {
    /// The lines of the sides of `numbers` with a count above 0: the least
    /// `near`, and the greatest `far`, or `near` + `requote_steps` when the
    /// two are equal. None when no side has a count.
    #[must_use]
    pub fn new(numbers: &Numbers, requote_steps: u32) -> Option<Self> {
        let quoting = || {
            [numbers.bid, numbers.ask]
                .into_iter()
                .filter(|s| s.count > 0)
        };
        let near = u64::from(quoting().map(|s| s.near).min()?);
        let far = u64::from(quoting().map(|s| s.far).max()?);
        let resume = if far > near {
            far
        } else {
            near + u64::from(requote_steps)
        };
        Some(Self {
            pause: near,
            resume,
        })
    }
}

/// Whether the range holds its suspension, and the version it was last
/// judged under.
#[derive(Clone, Copy, Debug, Default)]
pub struct RangePause {
    held: Latch,
    version: u64,
}

impl RangePause {
    /// Judges `centre` (raw) at its price step `step` against `range`, under
    /// the numbers' `version`: held under `lines.pause` steps inside an
    /// edge, not from `lines.resume` on, between the two as it was, or not
    /// held when `version` is new. No limit, or no line: not held.
    pub fn judge(
        &mut self,
        centre: i64,
        step: i64,
        range: Range,
        lines: Option<Lines>,
        version: u64,
    ) -> Edge {
        let new = self.version != version;
        self.version = version;
        let hold = range.inside(centre).zip(lines).is_some_and(|(r, l)| {
            let at = |steps: u64| i128::from(steps) * i128::from(step);
            r < at(l.pause) || (r < at(l.resume) && !new && self.held.is_on())
        });
        self.held.set(hold)
    }

    #[must_use]
    pub fn is_held(&self) -> bool {
        self.held.is_on()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ladder::Side;

    const STEP: i64 = 5;

    /// Counts as given, the bid on levels 3 to 8, the ask on 4 to 10.
    fn numbers(bids: u32, asks: u32) -> Numbers {
        let side = |near, far, count| Side {
            near,
            far,
            tilt: 10_000,
            budget: 1_000,
            count,
        };
        Numbers {
            bid: side(3, 8, bids),
            ask: side(4, 10, asks),
            limits: [None; 2],
        }
    }

    fn range(min: Option<i64>, max: Option<i64>) -> Range {
        Range { min, max }
    }

    /// A pause judged under version 1 until it is as `held`.
    fn pause_as(held: bool) -> RangePause {
        let mut p = RangePause::default();
        let r = range(Some(1_000), None);
        let lines = Some(Lines {
            pause: 1,
            resume: 1,
        });
        p.judge(if held { 0 } else { 2_000 }, STEP, r, lines, 1);
        assert_eq!(p.is_held(), held);
        p
    }

    #[test]
    fn a_range_is_two_optional_prices_above_0_the_min_below_the_max() {
        assert_eq!(
            Range::new(Some(56.0), Some(64.5)),
            Ok(range(Some(56_000_000_000), Some(64_500_000_000)))
        );
        assert_eq!(
            Range::new(None, Some(64.0)),
            Ok(range(None, Some(64_000_000_000)))
        );
        assert_eq!(Range::new(None, None), Ok(Range::default()));
        for bad in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert_eq!(
                Range::new(Some(bad), None),
                Err("range.min is not a price above 0".to_owned()),
                "{bad}"
            );
            assert_eq!(
                Range::new(None, Some(bad)),
                Err("range.max is not a price above 0".to_owned()),
                "{bad}"
            );
        }
        for (min, max) in [(64.0, 56.0), (64.0, 64.0), (64.0, 64.000_000_000_1)] {
            assert_eq!(
                Range::new(Some(min), Some(max)),
                Err("range.min is not below range.max".to_owned()),
                "{min} {max}"
            );
        }
    }

    #[test]
    fn the_lines_are_the_nearest_and_the_farthest_level_of_the_sides_that_quote() {
        let lines = |bids, asks| Lines::new(&numbers(bids, asks), 2).map(|l| (l.pause, l.resume));
        assert_eq!(lines(4, 4), Some((3, 10)));
        assert_eq!(lines(4, 0), Some((3, 8)));
        assert_eq!(lines(0, 4), Some((4, 10)));
        assert_eq!(lines(0, 0), None);
    }

    #[test]
    fn one_level_resumes_requote_steps_further_inside() {
        let mut n = numbers(1, 0);
        n.bid.far = 3;
        for steps in [1, 2, 5] {
            let l = Lines::new(&n, steps).expect("a side quotes");
            assert_eq!((l.pause, l.resume), (3, 3 + u64::from(steps)));
        }
        // A level more is a band of its own: `requote_steps` is not read.
        n.bid.far = 4;
        let l = Lines::new(&n, 5).expect("a side quotes");
        assert_eq!((l.pause, l.resume), (3, 4));
    }

    /// Every centre from under the min to over the max, from both states and
    /// for the bids alone, the asks alone and both.
    #[test]
    fn held_under_the_pause_line_not_from_the_resume_line_and_between_as_it_was() {
        let r = range(Some(1_000), Some(1_400));
        for (bids, asks) in [(4, 0), (0, 4), (4, 4)] {
            let lines = Lines::new(&numbers(bids, asks), 2);
            let l = lines.expect("a side quotes");
            for centre in 900..=1_500 {
                let inside = (centre - 1_000).min(1_400 - centre);
                for was in [false, true] {
                    let mut p = pause_as(was);
                    let edge = p.judge(centre, STEP, r, lines, 1);
                    let expected = if inside < STEP * l.pause as i64 {
                        true
                    } else if inside >= STEP * l.resume as i64 {
                        false
                    } else {
                        was
                    };
                    assert_eq!(p.is_held(), expected, "{bids} {asks} {centre} {was}");
                    let changed = match (was, expected) {
                        (false, true) => Edge::Rose,
                        (true, false) => Edge::Fell,
                        _ => Edge::Steady,
                    };
                    assert_eq!(edge, changed, "{bids} {asks} {centre} {was}");
                }
            }
        }
    }

    #[test]
    fn a_new_version_between_the_lines_is_not_held() {
        let r = range(Some(1_000), Some(1_400));
        let lines = Lines::new(&numbers(4, 4), 2);
        // 5 steps inside the min: between 3 and 10.
        let mut p = pause_as(true);
        assert_eq!(p.judge(1_025, STEP, r, lines, 1), Edge::Steady);
        assert!(p.is_held());
        assert_eq!(p.judge(1_025, STEP, r, lines, 2), Edge::Fell);
        // 2 steps inside: held under any version, with one edge.
        assert_eq!(p.judge(1_010, STEP, r, lines, 3), Edge::Rose);
        assert_eq!(p.judge(1_010, STEP, r, lines, 4), Edge::Steady);
        assert!(p.is_held());
    }

    #[test]
    fn an_absent_edge_is_no_limit_and_no_quote_is_no_suspension() {
        let lines = Lines::new(&numbers(4, 4), 2);
        let held = |centre, r, lines| {
            let mut p = RangePause::default();
            p.judge(centre, STEP, r, lines, 1);
            p.is_held()
        };
        assert!(!held(1, Range::default(), lines));
        assert!(!held(i64::MAX, Range::default(), lines));
        assert!(!held(i64::MAX, range(Some(1_000), None), lines));
        assert!(held(900, range(Some(1_000), None), lines));
        assert!(!held(1, range(None, Some(1_000)), lines));
        assert!(held(1_100, range(None, Some(1_000)), lines));
        assert!(!held(900, range(Some(1_000), None), None));
        // A range taken away ends the suspension.
        let mut p = pause_as(true);
        assert_eq!(p.judge(0, STEP, Range::default(), lines, 2), Edge::Fell);
    }
}
