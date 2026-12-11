//! The tuning summary of a dry-run: how often the venue and the reference
//! spoke, the venue's spread, where the desired quotes sat against the
//! venue's touch, the range of the basis, and the requotes a live run would
//! have sent (each side's order simulated with every submit, cancel and
//! modify answered at once, and no fill). Prices raw, times UNIX ns.

use nautilus_model::identifiers::ClientOrderId;
use serde_json::{json, Value};

use crate::price::from_raw;
use crate::requote::{plan, Action, RequoteBy};
use crate::side::SideState;

/// What a dry-run gathers for its tuning summary.
#[derive(Clone, Debug, Default)]
pub struct Tuning {
    requote_by: RequoteBy,
    last_venue_ns: Option<u64>,
    venue_gaps_ns: Vec<u64>,
    venue_spreads_bps: Vec<f64>,
    last_ref_ns: Option<u64>,
    ref_gaps_ns: Vec<u64>,
    decisions: u64,
    bid_at_touch: u64,
    ask_at_touch: u64,
    basis_range: Option<(f64, f64)>,
    requotes: u64,
    requote_transactions: u64,
    modifies: u64,
    sides: [SideState; 2],
}

/// The summary, times s, spreads bps, shares in [0, 1].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Summary {
    pub decisions: u64,
    pub venue_gap_max_s: Option<f64>,
    pub venue_gap_p99_s: Option<f64>,
    pub reference_gap_max_s: Option<f64>,
    pub reference_gap_p99_s: Option<f64>,
    pub venue_spread_median_bps: Option<f64>,
    /// Decisions whose desired bid was at the venue's best bid or above.
    pub bid_at_or_above_best_bid: Option<f64>,
    /// Decisions whose desired ask was at the venue's best ask or below.
    pub ask_at_or_below_best_ask: Option<f64>,
    pub basis_min: Option<f64>,
    pub basis_max: Option<f64>,
    /// One per side requoted.
    pub requotes: u64,
    /// By cancel, the requote's cancel and its replacement's submit; by
    /// replace, one per modify call (one side or both).
    pub requote_transactions: u64,
    /// The orders the modifies replaced.
    pub modifies: u64,
}

/// The nearest-rank `p`-th percentile of `values` (sorted here): the
/// value at rank ⌈p/100 · n⌉; `None` when empty.
#[must_use]
pub fn percentile(values: &[f64], p: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let rank = (p * sorted.len() as f64 / 100.0).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

/// The longest and the 99th-percentile gap of `gaps_ns`, s.
fn gap_stats(gaps_ns: &[u64]) -> (Option<f64>, Option<f64>) {
    let s: Vec<f64> = gaps_ns.iter().map(|g| *g as f64 / 1e9).collect();
    (percentile(&s, 100.0), percentile(&s, 99.0))
}

/// The id the simulated sides' orders carry.
fn sim_id() -> ClientOrderId {
    ClientOrderId::from("SIM")
}

impl Tuning {
    /// A tuning summary whose simulated sides are requoted `requote_by`
    /// (`default()`: by cancel).
    #[must_use]
    pub fn new(requote_by: RequoteBy) -> Self {
        Self {
            requote_by,
            ..Self::default()
        }
    }

    /// A venue quote (bid, ask raw) arrived at `now_ns`.
    pub fn venue_quote(&mut self, now_ns: u64, bid: i64, ask: i64) {
        if let Some(last) = self.last_venue_ns {
            self.venue_gaps_ns.push(now_ns.saturating_sub(last));
        }
        self.last_venue_ns = Some(now_ns);
        let mid = from_raw(bid + ask) / 2.0;
        if mid > 0.0 {
            self.venue_spreads_bps.push(from_raw(ask - bid) / mid * 1e4);
        }
    }

    /// A reference sample received at `recv_ns` was seen; the same sample
    /// seen again is not counted.
    pub fn reference(&mut self, recv_ns: u64) {
        match self.last_ref_ns {
            Some(last) if last == recv_ns => return,
            Some(last) => self.ref_gaps_ns.push(recv_ns.saturating_sub(last)),
            None => {}
        }
        self.last_ref_ns = Some(recv_ns);
    }

    /// B after an update.
    pub fn basis(&mut self, b: f64) {
        self.basis_range = Some(match self.basis_range {
            None => (b, b),
            Some((lo, hi)) => (lo.min(b), hi.max(b)),
        });
    }

    /// A decision while trading at `now_ns`: the desired bid and ask prices
    /// (none: no order) against the venue's touch; each simulated side
    /// takes its action (`requote_steps`, `gap_ns`).
    pub fn decision(
        &mut self,
        now_ns: u64,
        desired: [Option<i64>; 2],
        venue: (i64, i64),
        requote_steps: u32,
        gap_ns: u64,
    ) {
        self.decisions += 1;
        if desired[0].is_some_and(|b| b >= venue.0) {
            self.bid_at_touch += 1;
        }
        if desired[1].is_some_and(|a| a <= venue.1) {
            self.ask_at_touch += 1;
        }
        let views = [self.sides[0].view(), self.sides[1].view()];
        // Sizes do not matter here: the simulated orders never fill.
        let plan = plan(
            now_ns,
            views,
            desired.map(|price| price.map(|p| (p, 0))),
            [0, 0],
            requote_steps,
            gap_ns,
            self.requote_by,
        );
        for ((side, price), action) in self.sides.iter_mut().zip(desired).zip(plan.actions) {
            match action {
                // As the live quoter: a side no longer desired has no
                // replacement due.
                Action::Hold => {
                    if price.is_none() {
                        side.replace = false;
                    }
                }
                Action::Submit => {
                    if let Some(p) = price {
                        if side.replace {
                            self.requote_transactions += 1;
                        }
                        side.submitted(sim_id(), p, now_ns);
                        side.accepted(None);
                    }
                }
                Action::Cancel => {
                    if price.is_some() {
                        self.requotes += 1;
                        self.requote_transactions += 1;
                    }
                    side.cancel_sent(now_ns, price.is_some());
                    side.canceled();
                }
                Action::Modify => {
                    if let Some(p) = price {
                        self.requotes += 1;
                        self.modifies += 1;
                        side.modify_sent(now_ns);
                        side.updated(p);
                    }
                }
            }
        }
        if !plan.replaces.is_empty() {
            self.requote_transactions += 1;
        }
    }

    /// A mass cancel a live run would send (a pause or a stale suspension
    /// began): both simulated sides are none.
    pub fn mass_cancel(&mut self, now_ns: u64) {
        for side in &mut self.sides {
            side.mass_cancel_sent(now_ns);
            side.canceled();
        }
    }

    #[must_use]
    pub fn summary(&self) -> Summary {
        let (venue_gap_max_s, venue_gap_p99_s) = gap_stats(&self.venue_gaps_ns);
        let (reference_gap_max_s, reference_gap_p99_s) = gap_stats(&self.ref_gaps_ns);
        let share = |n: u64| (self.decisions > 0).then(|| n as f64 / self.decisions as f64);
        Summary {
            decisions: self.decisions,
            venue_gap_max_s,
            venue_gap_p99_s,
            reference_gap_max_s,
            reference_gap_p99_s,
            venue_spread_median_bps: percentile(&self.venue_spreads_bps, 50.0),
            bid_at_or_above_best_bid: share(self.bid_at_touch),
            ask_at_or_below_best_ask: share(self.ask_at_touch),
            basis_min: self.basis_range.map(|r| r.0),
            basis_max: self.basis_range.map(|r| r.1),
            requotes: self.requotes,
            requote_transactions: self.requote_transactions,
            modifies: self.modifies,
        }
    }
}

impl Summary {
    #[must_use]
    pub fn json(&self) -> Value {
        json!({
            "decisions": self.decisions,
            "venue_quote_gap_max_s": self.venue_gap_max_s,
            "venue_quote_gap_p99_s": self.venue_gap_p99_s,
            "reference_gap_max_s": self.reference_gap_max_s,
            "reference_gap_p99_s": self.reference_gap_p99_s,
            "venue_spread_median_bps": self.venue_spread_median_bps,
            "bid_at_or_above_best_bid": self.bid_at_or_above_best_bid,
            "ask_at_or_below_best_ask": self.ask_at_or_below_best_ask,
            "basis_min": self.basis_min,
            "basis_max": self.basis_max,
            "requotes_live": self.requotes,
            "requote_transactions_live": self.requote_transactions,
            "modifies_live": self.modifies,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::price::to_raw;

    const S: u64 = 1_000_000_000;
    const MS: u64 = 1_000_000;

    fn px(s: &str) -> i64 {
        to_raw(s.parse::<f64>().expect("a price"))
    }

    fn close(a: Option<f64>, b: f64) -> bool {
        a.is_some_and(|a| (a - b).abs() < 1e-9)
    }

    #[test]
    fn a_percentile_is_the_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&v, 99.0), Some(99.0));
        assert_eq!(percentile(&v, 50.0), Some(50.0));
        assert_eq!(percentile(&v, 100.0), Some(100.0));
        // Unsorted input, odd count.
        assert_eq!(percentile(&[3.0, 1.0, 2.0], 50.0), Some(2.0));
        assert_eq!(percentile(&[], 50.0), None);
    }

    #[test]
    fn the_gaps_between_venue_quotes_and_reference_samples_and_the_venue_spread() {
        let mut t = Tuning::default();
        // 101 venue quotes 1, 2, …, 100 s apart, each 61.995 / 62.005
        // (0.01 of 62.00: 1.6129 bps).
        let mut at = 0;
        t.venue_quote(at, px("61.995"), px("62.005"));
        for gap in 1..=100 {
            at += gap * S;
            t.venue_quote(at, px("61.995"), px("62.005"));
        }
        // Reference samples at 0, 1, 1 (seen twice), 3 s.
        for recv in [0, S, S, 3 * S] {
            t.reference(recv);
        }
        let s = t.summary();
        assert!(close(s.venue_gap_max_s, 100.0));
        assert!(close(s.venue_gap_p99_s, 99.0));
        assert!(close(s.venue_spread_median_bps, 0.01 / 62.0 * 1e4));
        assert!(close(s.reference_gap_max_s, 2.0));
        assert!(close(s.reference_gap_p99_s, 2.0));
    }

    #[test]
    fn the_shares_of_decisions_at_the_venue_s_touch_and_the_basis_range() {
        let mut t = Tuning::default();
        let venue = (px("61.980"), px("62.020"));
        // Bid at the best bid, ask inside: both count.
        t.decision(0, [Some(px("61.980")), Some(px("62.015"))], venue, 2, 0);
        // Bid under, ask over: neither.
        t.decision(S, [Some(px("61.975")), Some(px("62.025"))], venue, 2, 0);
        // No bid, ask at the best ask.
        t.decision(2 * S, [None, Some(px("62.020"))], venue, 2, 0);
        // Above the best bid.
        t.decision(3 * S, [Some(px("61.985")), None], venue, 2, 0);
        for b in [0.03, -0.01, 0.05] {
            t.basis(b);
        }
        let s = t.summary();
        assert_eq!(s.decisions, 4);
        assert!(close(s.bid_at_or_above_best_bid, 0.5));
        assert!(close(s.ask_at_or_below_best_ask, 0.5));
        assert_eq!((s.basis_min, s.basis_max), (Some(-0.01), Some(0.05)));
        assert_eq!(Tuning::default().summary().bid_at_or_above_best_bid, None);
    }

    #[test]
    fn a_requote_is_counted_where_a_live_run_would_cancel_to_replace() {
        let gap = 2_000 * MS;
        let venue = (px("61.900"), px("62.100"));
        let mut t = Tuning::default();
        let bid = |p: &str| [Some(px(p)), None];
        // The first order goes at once and rests.
        t.decision(0, bid("61.980"), venue, 2, gap);
        // One step off: no requote.
        t.decision(S, bid("61.975"), venue, 2, gap);
        // Two steps off, within the gap of the submit: none yet.
        t.decision(1_500 * MS, bid("61.970"), venue, 2, gap);
        assert_eq!(t.summary().requotes, 0);
        // Past the gap: one requote; its replacement goes at the next
        // decision, the gap notwithstanding, and rests at 61.970.
        t.decision(2 * S, bid("61.970"), venue, 2, gap);
        assert_eq!(t.summary().requotes, 1);
        t.decision(2_500 * MS, bid("61.970"), venue, 2, gap);
        // Two steps back up 1 s after that submit: wait for its gap.
        t.decision(3_500 * MS, bid("61.980"), venue, 2, gap);
        assert_eq!(t.summary().requotes, 1);
        t.decision(4_500 * MS, bid("61.980"), venue, 2, gap);
        assert_eq!(t.summary().requotes, 2);
        // A pause's mass cancel: no replacement is due; the next order is
        // no requote.
        t.mass_cancel(4_600 * MS);
        t.decision(5 * S, bid("61.990"), venue, 2, gap);
        t.decision(7 * S, bid("61.990"), venue, 2, gap);
        assert_eq!(t.summary().requotes, 2);
        // A side no longer desired is cancelled, not requoted.
        t.decision(30 * S, [None, None], venue, 2, gap);
        t.decision(31 * S, [None, None], venue, 2, gap);
        assert_eq!(t.summary().requotes, 2);
        assert_eq!(t.summary().decisions, 11);
    }

    /// A replacement due on a side that a decision no longer desires is not
    /// due after it, as in a live run: the side's next order waits for the
    /// gap and is no part of the requote.
    #[test]
    fn a_replacement_no_longer_desired_is_not_due_at_a_later_decision() {
        let gap = 2_000 * MS;
        let venue = (px("61.900"), px("62.100"));
        let mut t = Tuning::new(RequoteBy::Cancel);
        let bid = |p: &str| [Some(px(p)), None];
        t.decision(0, bid("61.980"), venue, 2, gap);
        // The requote's cancel: one transaction.
        t.decision(2 * S, bid("61.970"), venue, 2, gap);
        assert_eq!(t.summary().requote_transactions, 1);
        // No bid desired: the replacement is no longer due.
        t.decision(2_500 * MS, [None, None], venue, 2, gap);
        // Desired again inside the cancel's gap: nothing goes.
        t.decision(3 * S, bid("61.970"), venue, 2, gap);
        // Past the gap it is a plain submit: no requote transaction.
        t.decision(4 * S, bid("61.970"), venue, 2, gap);
        assert_eq!(t.summary().requote_transactions, 1);
    }

    #[test]
    fn a_two_sided_requote_is_one_transaction_by_replace_and_four_by_cancel() {
        let gap = 2_000 * MS;
        let venue = (px("61.900"), px("62.100"));
        let quotes = |b: &str, a: &str| [Some(px(b)), Some(px(a))];
        let run = |mut t: Tuning| {
            // Both orders go and rest.
            t.decision(0, quotes("61.980", "62.020"), venue, 2, gap);
            // Both two steps off past the gap: the requote.
            t.decision(2 * S, quotes("61.970", "62.030"), venue, 2, gap);
            // By cancel, the replacements go here; by replace, both rest
            // already at the desired prices.
            t.decision(2_500 * MS, quotes("61.970", "62.030"), venue, 2, gap);
            t.decision(3 * S, quotes("61.970", "62.030"), venue, 2, gap);
            t.summary()
        };
        let c = run(Tuning::new(RequoteBy::Cancel));
        // Today's count: one requote per side.
        assert_eq!(c.requotes, 2);
        assert_eq!((c.requote_transactions, c.modifies), (4, 0));
        // The default is by cancel.
        assert_eq!(run(Tuning::default()), c);
        let r = run(Tuning::new(RequoteBy::Replace));
        assert_eq!((r.requotes, r.requote_transactions, r.modifies), (2, 1, 2));
        // One side off: one transaction.
        let mut t = Tuning::new(RequoteBy::Replace);
        t.decision(0, quotes("61.980", "62.020"), venue, 2, gap);
        t.decision(2 * S, quotes("61.980", "62.030"), venue, 2, gap);
        let one = t.summary();
        assert_eq!(
            (one.requotes, one.requote_transactions, one.modifies),
            (1, 1, 1)
        );
        let json = one.json();
        assert_eq!(json["requotes_live"], 1);
        assert_eq!(json["requote_transactions_live"], 1);
        assert_eq!(json["modifies_live"], 1);
    }
}
