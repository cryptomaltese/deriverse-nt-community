//! The pause on a fast reference move, the hold of a pause until a
//! condition stays clear (the fair-value gap), the stale suspension, a
//! decision's step on every suspension, and the edge detector of a condition.

use std::collections::VecDeque;

/// R's samples over the pause window and the pause they trigger.
#[derive(Clone, Debug, Default)]
pub struct Pause {
    samples: VecDeque<(u64, f64)>,
    hold: Hold,
}

impl Pause {
    /// Adds R = `r_mid` seen at `now_ns`. A breach: the samples of the last
    /// `window_s` (this one included) span more than `move_bps` of their
    /// lowest, (max − min) / min × 10⁴ > `move_bps`. `true` when this sample
    /// breaches while no pause holds: a pause begins.
    pub fn sample(&mut self, now_ns: u64, r_mid: f64, window_s: f64, move_bps: f64) -> bool {
        let window_ns = (window_s * 1e9) as u64;
        let since = now_ns.saturating_sub(window_ns);
        while self.samples.front().is_some_and(|(t, _)| *t < since) {
            self.samples.pop_front();
        }
        self.samples.push_back((now_ns, r_mid));
        let (lo, hi) = self
            .samples
            .iter()
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), (_, r)| {
                (lo.min(*r), hi.max(*r))
            });
        let breach = lo > 0.0 && (hi - lo) / lo * 1e4 > move_bps;
        self.hold.observe(now_ns, breach)
    }

    /// Whether the pause holds at `now_ns`: it ends once `calm_s` have passed
    /// since the last breach.
    pub fn active(&mut self, now_ns: u64, calm_s: f64) -> bool {
        self.hold.active(now_ns, calm_s)
    }
}

/// A pause held by a condition: it begins at a breach and ends once the
/// condition has stayed clear for the calm time.
#[derive(Clone, Copy, Debug, Default)]
pub struct Hold {
    paused: bool,
    last_breach_ns: u64,
}

impl Hold {
    /// Records whether the condition breaches at `now_ns`; `true` when a
    /// pause begins (a breach while no pause holds).
    pub fn observe(&mut self, now_ns: u64, breach: bool) -> bool {
        if !breach {
            return false;
        }
        self.last_breach_ns = now_ns;
        let begins = !self.paused;
        self.paused = true;
        begins
    }

    /// Whether the pause holds at `now_ns`: it ends once `calm_s` have
    /// passed since the last breach.
    pub fn active(&mut self, now_ns: u64, calm_s: f64) -> bool {
        let calm_ns = (calm_s * 1e9) as u64;
        if self.paused && now_ns.saturating_sub(self.last_breach_ns) >= calm_ns {
            self.paused = false;
        }
        self.paused
    }
}

/// Quoting is suspended: R is not fresh (`ref_age_s` above `ref_stale_s`,
/// or no R) or the venue quote is not (`venue_age_s` above `venue_stale_s`,
/// or none).
#[must_use]
pub fn stale(
    ref_age_s: Option<f64>,
    venue_age_s: Option<f64>,
    ref_stale_s: f64,
    venue_stale_s: f64,
) -> bool {
    ref_age_s.is_none_or(|a| a > ref_stale_s) || venue_age_s.is_none_or(|a| a > venue_stale_s)
}

/// One flag per suspension of quoting, in the order a decision names them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Kinds {
    /// R or the venue quote stale.
    pub stale: bool,
    /// A fast reference move.
    pub pause: bool,
    /// The fair-value gap.
    pub gap: bool,
    /// Ladder mode: the price range.
    pub range: bool,
}

impl Kinds {
    /// The word of the first flag set, in the order stale, pause, fair gap,
    /// range.
    fn first(self) -> Option<&'static str> {
        [
            (self.stale, "stale"),
            (self.pause, "pause"),
            (self.gap, "fair gap"),
            (self.range, "range"),
        ]
        .into_iter()
        .find(|(on, _)| *on)
        .map(|(_, word)| word)
    }
}

/// What a decision while trading does about the suspensions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suspension {
    /// One mass cancel, named for the first suspension that began.
    MassCancel(&'static str),
    /// No submit; an order that rests uncovered is cancelled. Named for the
    /// first suspension that holds.
    Hold(&'static str),
    Quote,
}

/// The decision's step: one mass cancel when any suspension `began` on it,
/// whatever else holds; else a hold while any `holds`; else quoting.
#[must_use]
pub fn suspension(began: Kinds, holds: Kinds) -> Suspension {
    match (began.first(), holds.first()) {
        (Some(why), _) => Suspension::MassCancel(why),
        (None, Some(why)) => Suspension::Hold(why),
        (None, None) => Suspension::Quote,
    }
}

/// A condition's edges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edge {
    Rose,
    Fell,
    Steady,
}

/// The last value of a condition.
#[derive(Clone, Copy, Debug, Default)]
pub struct Latch {
    on: bool,
}

impl Latch {
    /// Records `cond` and says how it changed.
    pub fn set(&mut self, cond: bool) -> Edge {
        let edge = match (self.on, cond) {
            (false, true) => Edge::Rose,
            (true, false) => Edge::Fell,
            _ => Edge::Steady,
        };
        self.on = cond;
        edge
    }

    #[must_use]
    pub fn is_on(&self) -> bool {
        self.on
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    #[test]
    fn a_move_over_the_bound_within_the_window_starts_a_pause() {
        let mut p = Pause::default();
        assert!(!p.sample(0, 62.00, 2.0, 5.0));
        // 62.00 → 62.02 is 3.2 bps: no pause.
        assert!(!p.sample(1_000 * MS, 62.02, 2.0, 5.0));
        assert!(!p.active(1_000 * MS, 10.0));
        // 62.00 → 62.04 within 1.5 s is 6.45 bps.
        assert!(p.sample(1_500 * MS, 62.04, 2.0, 5.0));
        assert!(p.active(1_500 * MS, 10.0));
        // A second breach while paused does not start another pause.
        assert!(!p.sample(1_600 * MS, 61.90, 2.0, 5.0));
    }

    #[test]
    fn exactly_the_bound_is_no_move_and_samples_older_than_the_window_drop() {
        let mut p = Pause::default();
        p.sample(0, 100.00, 2.0, 5.0);
        // 100.00 → 100.05 is exactly 5 bps: not more than.
        assert!(!p.sample(1_000 * MS, 100.05, 2.0, 5.0));
        // 2.5 s after the first: it is out of the window; 100.05 → 100.09 is
        // under 4 bps.
        assert!(!p.sample(2_500 * MS, 100.09, 2.0, 5.0));
    }

    #[test]
    fn the_pause_ends_after_calm_seconds_with_no_breach() {
        let mut p = Pause::default();
        p.sample(0, 62.00, 2.0, 5.0);
        assert!(p.sample(1_500 * MS, 62.04, 2.0, 5.0));
        // A later breach at 3 s restarts the calm count.
        assert!(!p.sample(2_000 * MS, 62.04, 2.0, 5.0));
        assert!(!p.sample(3_000 * MS, 62.10, 2.0, 5.0)); // 62.04 → 62.10, 9.7 bps
        assert!(p.active(12_999 * MS, 10.0));
        assert!(!p.active(13_000 * MS, 10.0));
        // Ended: the next breach starts a new pause.
        assert!(!p.sample(20_000 * MS, 62.10, 2.0, 5.0));
        assert!(p.sample(21_000 * MS, 62.20, 2.0, 5.0));
    }

    #[test]
    fn a_hold_begins_at_a_breach_and_ends_after_calm_seconds_clear() {
        let mut h = Hold::default();
        assert!(!h.observe(0, false));
        assert!(!h.active(0, 10.0));
        assert!(h.observe(1_000 * MS, true));
        assert!(h.active(1_000 * MS, 10.0));
        // Still breaching: no second begin, and the calm count restarts.
        assert!(!h.observe(4_000 * MS, true));
        assert!(!h.observe(5_000 * MS, false));
        assert!(h.active(13_999 * MS, 10.0));
        assert!(!h.active(14_000 * MS, 10.0));
        // Ended: the next breach begins a new pause.
        assert!(h.observe(20_000 * MS, true));
    }

    #[test]
    fn a_stale_reference_or_a_stale_venue_quote_suspends() {
        assert!(!stale(Some(0.8), Some(3.0), 5.0, 30.0));
        assert!(!stale(Some(5.0), Some(30.0), 5.0, 30.0));
        assert!(stale(Some(5.1), Some(3.0), 5.0, 30.0));
        assert!(stale(Some(0.8), Some(30.1), 5.0, 30.0));
        assert!(stale(None, Some(3.0), 5.0, 30.0));
        assert!(stale(Some(0.8), None, 5.0, 30.0));
    }

    #[test]
    fn the_suspensions_that_begin_on_one_decision_send_one_mass_cancel() {
        let none = Kinds::default();
        let stale = Kinds {
            stale: true,
            ..none
        };
        let pause = Kinds {
            pause: true,
            ..none
        };
        let gap = Kinds { gap: true, ..none };
        let stale_and_pause = Kinds {
            stale: true,
            pause: true,
            ..none
        };
        let range = Kinds {
            range: true,
            ..none
        };
        // An input goes stale on the decision a pause begins: one mass cancel.
        assert_eq!(
            suspension(stale_and_pause, stale_and_pause),
            Suspension::MassCancel("stale")
        );
        // A pause begins while an input is stale already: its mass cancel.
        assert_eq!(
            suspension(pause, stale_and_pause),
            Suspension::MassCancel("pause")
        );
        assert_eq!(
            suspension(gap, Kinds { gap: true, ..stale }),
            Suspension::MassCancel("fair gap")
        );
        assert_eq!(suspension(stale, stale), Suspension::MassCancel("stale"));
        // Nothing began: a hold while any holds, stale named first.
        assert_eq!(suspension(none, stale_and_pause), Suspension::Hold("stale"));
        assert_eq!(suspension(none, pause), Suspension::Hold("pause"));
        assert_eq!(suspension(none, gap), Suspension::Hold("fair gap"));
        assert_eq!(suspension(none, range), Suspension::Hold("range"));
        assert_eq!(
            suspension(range, Kinds { gap: true, ..range }),
            Suspension::MassCancel("range")
        );
        assert_eq!(suspension(none, none), Suspension::Quote);
    }

    #[test]
    fn a_latch_reports_each_edge_once() {
        let mut l = Latch::default();
        assert_eq!(l.set(false), Edge::Steady);
        assert_eq!(l.set(true), Edge::Rose);
        assert!(l.is_on());
        assert_eq!(l.set(true), Edge::Steady);
        assert_eq!(l.set(false), Edge::Fell);
        assert_eq!(l.set(false), Edge::Steady);
    }
}
