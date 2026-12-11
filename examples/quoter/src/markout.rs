//! Markout bookkeeping: each fill is marked against fair value and against
//! the venue mid at 5 s, 30 s and 300 s after it, as each horizon passes;
//! a horizon not reached by the end of the run is missing.

/// The horizons, s.
pub const HORIZONS_S: [u64; 3] = [5, 30, 300];

/// One horizon's reading: when it was taken, and F and the venue mid then
/// (`None`: not known at that moment).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Mark {
    pub at_ns: u64,
    pub f: Option<f64>,
    pub mid: Option<f64>,
}

/// A fill and its marks.
#[derive(Clone, Debug, PartialEq)]
pub struct FillMark {
    pub trade_id: String,
    pub client_order_id: String,
    pub ts_ns: u64,
    /// +1 buy, −1 sell.
    pub sign: f64,
    pub px: f64,
    /// SOL.
    pub qty: f64,
    pub f_fill: Option<f64>,
    pub mid_fill: Option<f64>,
    pub marks: [Option<Mark>; 3],
}

impl FillMark {
    /// σ·(value − px)/px × 10⁴: positive when the price moved the fill's way.
    #[must_use]
    pub fn bps(&self, value: f64) -> f64 {
        self.sign * (value - self.px) / self.px * 1e4
    }

    /// σ·(value − px)·qty, USD.
    #[must_use]
    pub fn usd(&self, value: f64) -> f64 {
        self.sign * (value - self.px) * self.qty
    }
}

/// The fills whose horizons have not all passed.
#[derive(Clone, Debug, Default)]
pub struct Markouts {
    pending: Vec<FillMark>,
}

impl Markouts {
    pub fn add(&mut self, fill: FillMark) {
        self.pending.push(fill);
    }

    /// Records, for every pending fill, each horizon that has passed at
    /// `now_ns` and is not yet recorded, with `f` and `mid`; returns the fills
    /// whose three horizons are now recorded, in fill order.
    pub fn due(&mut self, now_ns: u64, f: Option<f64>, mid: Option<f64>) -> Vec<FillMark> {
        for fill in &mut self.pending {
            for (slot, h) in fill.marks.iter_mut().zip(HORIZONS_S) {
                let at = fill.ts_ns.saturating_add(h * 1_000_000_000);
                if slot.is_none() && now_ns >= at {
                    *slot = Some(Mark {
                        at_ns: now_ns,
                        f,
                        mid,
                    });
                }
            }
        }
        let (done, pending) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|fill| fill.marks.iter().all(Option::is_some));
        self.pending = pending;
        done
    }

    /// Every pending fill, its unrecorded horizons left missing.
    pub fn drain(&mut self) -> Vec<FillMark> {
        std::mem::take(&mut self.pending)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000_000_000;

    fn buy_at(ts_ns: u64) -> FillMark {
        FillMark {
            trade_id: "T-1".to_owned(),
            client_order_id: "O-1".to_owned(),
            ts_ns,
            sign: 1.0,
            px: 61.98,
            qty: 0.15,
            f_fill: Some(62.0),
            mid_fill: Some(62.0),
            marks: [None; 3],
        }
    }

    #[test]
    fn a_markout_is_positive_when_the_price_moves_the_fill_s_way() {
        let buy = buy_at(0);
        assert!((buy.bps(62.01) - 0.03 / 61.98 * 1e4).abs() < 1e-9);
        assert!((buy.usd(62.01) - 0.0045).abs() < 1e-12);
        let sell = FillMark {
            sign: -1.0,
            px: 62.02,
            ..buy_at(0)
        };
        assert!((sell.bps(62.05) + 0.03 / 62.02 * 1e4).abs() < 1e-9);
        assert!((sell.usd(61.99) - 0.0045).abs() < 1e-12);
    }

    #[test]
    fn each_horizon_is_recorded_once_as_it_passes_and_the_fill_is_out_at_the_last() {
        let mut m = Markouts::default();
        m.add(buy_at(100 * S));
        assert!(m.due(104 * S, Some(62.0), Some(62.0)).is_empty());
        assert!(m.due(105 * S, Some(62.01), Some(62.02)).is_empty());
        // Not re-recorded at a later decision.
        assert!(m.due(106 * S, Some(70.0), Some(70.0)).is_empty());
        assert!(m.due(130 * S, Some(62.03), None).is_empty());
        let done = m.due(400 * S, Some(61.9), Some(61.95));
        assert_eq!(done.len(), 1);
        assert_eq!(m.pending.len(), 0);
        let marks = done[0].marks;
        assert_eq!(
            marks[0],
            Some(Mark {
                at_ns: 105 * S,
                f: Some(62.01),
                mid: Some(62.02)
            })
        );
        assert_eq!(
            marks[1],
            Some(Mark {
                at_ns: 130 * S,
                f: Some(62.03),
                mid: None
            })
        );
        assert_eq!(marks[2].map(|m| m.at_ns), Some(400 * S));
    }

    #[test]
    fn one_late_decision_records_every_horizon_it_passed() {
        let mut m = Markouts::default();
        m.add(buy_at(0));
        m.add(buy_at(200 * S));
        // At 301 s the first fill has passed all three horizons, the second
        // two of them.
        let done = m.due(301 * S, Some(62.0), Some(62.0));
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].ts_ns, 0);
        assert_eq!(m.pending.len(), 1);
        let left = m.drain();
        assert_eq!(left.len(), 1);
        assert!(left[0].marks[0].is_some() && left[0].marks[1].is_some());
        assert_eq!(left[0].marks[2], None);
    }
}
