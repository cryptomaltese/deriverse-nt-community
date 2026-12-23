//! The stops that end a run, and the trailing hour of profit and loss.

use std::collections::VecDeque;

/// Why a run ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopReason {
    /// Ctrl-C.
    Interrupted,
    /// Profit and loss since start below −`loss_total_usd`.
    LossTotal,
    /// Profit and loss over the trailing hour below −`loss_hour_usd`.
    LossHour,
    /// More than `max_rejects_in_row` `OrderRejected` / `OrderDenied` in a row.
    Rejects,
    /// More than `max_cancel_refused_in_row` refused cancels in a row of one
    /// order the node holds open, or refused mass cancels of the ladder mode.
    CancelRefused,
    /// A side waited longer than `answer_wait_s` for the answer to its
    /// submit or its cancel.
    NoAnswer,
    /// `duration_s` reached.
    Duration,
    /// A write of the count of the ladder mode's total amounts was lost: a
    /// later run would go on from an older count.
    CountUnsaved,
    /// `run` found open orders on the instrument at start (and no
    /// `--cancel-resting`, or they outlived its mass cancel): nothing quoted.
    OpenOrdersAtStart,
    /// `start_wait_s` passed without the instrument, the account's
    /// balances, a fresh venue quote or a fresh reference.
    NotReady,
    /// At the end of warm-up, |B| / R above `max_basis_bps`.
    BadReference,
    /// The node stopped while the strategy ran.
    NodeStopped,
    /// A panic in a strategy callback, caught.
    Panic,
    /// An error in a strategy callback.
    Error,
}

impl StopReason {
    /// The word the `QUOTER` line and `summary.json` carry.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Interrupted => "interrupted",
            Self::LossTotal => "loss_total",
            Self::LossHour => "loss_hour",
            Self::Rejects => "rejects",
            Self::CancelRefused => "cancel_refused",
            Self::NoAnswer => "no_answer",
            Self::Duration => "duration",
            Self::CountUnsaved => "count_unsaved",
            Self::OpenOrdersAtStart => "open_orders_at_start",
            Self::NotReady => "not_ready",
            Self::BadReference => "bad_reference",
            Self::NodeStopped => "node_stopped",
            Self::Panic => "panic",
            Self::Error => "error",
        }
    }
}

/// The bounds the stops read.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limits {
    pub loss_total_usd: f64,
    pub loss_hour_usd: f64,
    pub max_rejects_in_row: u32,
    pub max_cancel_refused_in_row: u32,
    pub answer_wait_s: f64,
    pub duration_s: f64,
}

/// What the stops read at one decision.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct State {
    pub interrupted: bool,
    /// Since start, USD.
    pub pnl: f64,
    /// Over the trailing hour, USD.
    pub pnl_hour: f64,
    pub rejects_in_row: u32,
    /// The most refused cancels in a row of one order the node holds open,
    /// or of the ladder mode's mass cancels.
    pub cancel_refused_in_row: u32,
    /// The longest a side has waited for the answer to its submit or its
    /// cancel, s (0 when none waits).
    pub waiting_s: f64,
    /// Since the run started, s.
    pub elapsed_s: f64,
}

/// The first stop that holds, in this order: Ctrl-C, the total loss, the
/// hourly loss, the rejects, the refused cancels, the wait for an answer,
/// the duration.
#[must_use]
pub fn stop_reason(s: &State, l: &Limits) -> Option<StopReason> {
    if s.interrupted {
        Some(StopReason::Interrupted)
    } else if s.pnl < -l.loss_total_usd {
        Some(StopReason::LossTotal)
    } else if s.pnl_hour < -l.loss_hour_usd {
        Some(StopReason::LossHour)
    } else if s.rejects_in_row > l.max_rejects_in_row {
        Some(StopReason::Rejects)
    } else if s.cancel_refused_in_row > l.max_cancel_refused_in_row {
        Some(StopReason::CancelRefused)
    } else if s.waiting_s > l.answer_wait_s {
        Some(StopReason::NoAnswer)
    } else if s.elapsed_s >= l.duration_s {
        Some(StopReason::Duration)
    } else {
        None
    }
}

const HOUR_NS: u64 = 3_600_000_000_000;

/// Profit and loss samples, enough to read the change over the trailing
/// hour.
#[derive(Clone, Debug)]
pub struct PnlHistory {
    samples: VecDeque<(u64, f64)>,
}

impl PnlHistory {
    /// A history whose first sample is 0 at `start_ns`.
    #[must_use]
    pub fn new(start_ns: u64) -> Self {
        Self {
            samples: VecDeque::from([(start_ns, 0.0)]),
        }
    }

    /// Records `pnl` at `now_ns`, at most one sample a second.
    pub fn push(&mut self, now_ns: u64, pnl: f64) {
        let last = self.samples.back().map_or(0, |(t, _)| *t);
        if now_ns.saturating_sub(last) >= 1_000_000_000 {
            self.samples.push_back((now_ns, pnl));
        }
    }

    /// `pnl` less the sample at or just before `now_ns` − 1 h (the start's
    /// 0 while the run is younger than an hour).
    pub fn hour_change(&mut self, now_ns: u64, pnl: f64) -> f64 {
        let cutoff = now_ns.saturating_sub(HOUR_NS);
        while self.samples.len() >= 2 && self.samples[1].0 <= cutoff {
            self.samples.pop_front();
        }
        pnl - self.samples.front().map_or(0.0, |(_, p)| *p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits {
        loss_total_usd: 15.0,
        loss_hour_usd: 5.0,
        max_rejects_in_row: 5,
        max_cancel_refused_in_row: 5,
        answer_wait_s: 120.0,
        duration_s: 14_400.0,
    };
    const CALM: State = State {
        interrupted: false,
        pnl: -1.0,
        pnl_hour: -1.0,
        rejects_in_row: 0,
        cancel_refused_in_row: 0,
        waiting_s: 0.0,
        elapsed_s: 100.0,
    };

    #[test]
    fn a_loss_below_the_limit_stops_and_one_at_it_does_not() {
        assert_eq!(stop_reason(&CALM, &LIMITS), None);
        let at = State {
            pnl: -15.0,
            pnl_hour: -5.0,
            ..CALM
        };
        assert_eq!(stop_reason(&at, &LIMITS), None);
        let total = State {
            pnl: -15.01,
            pnl_hour: -2.0,
            ..CALM
        };
        assert_eq!(stop_reason(&total, &LIMITS), Some(StopReason::LossTotal));
        let hour = State {
            pnl: -6.0,
            pnl_hour: -5.01,
            ..CALM
        };
        assert_eq!(stop_reason(&hour, &LIMITS), Some(StopReason::LossHour));
        // A gain never stops.
        let up = State {
            pnl: 40.0,
            pnl_hour: 40.0,
            ..CALM
        };
        assert_eq!(stop_reason(&up, &LIMITS), None);
    }

    #[test]
    fn more_than_the_rejects_in_a_row_stops() {
        let five = State {
            rejects_in_row: 5,
            ..CALM
        };
        assert_eq!(stop_reason(&five, &LIMITS), None);
        let six = State {
            rejects_in_row: 6,
            ..CALM
        };
        assert_eq!(stop_reason(&six, &LIMITS), Some(StopReason::Rejects));
    }

    #[test]
    fn more_than_the_refused_cancels_in_a_row_stops_after_the_rejects() {
        let five = State {
            cancel_refused_in_row: 5,
            ..CALM
        };
        assert_eq!(stop_reason(&five, &LIMITS), None);
        let six = State {
            cancel_refused_in_row: 6,
            ..CALM
        };
        assert_eq!(stop_reason(&six, &LIMITS), Some(StopReason::CancelRefused));
        let both = State {
            rejects_in_row: 6,
            ..six
        };
        assert_eq!(stop_reason(&both, &LIMITS), Some(StopReason::Rejects));
        let late = State {
            elapsed_s: 1e9,
            ..six
        };
        assert_eq!(stop_reason(&late, &LIMITS), Some(StopReason::CancelRefused));
    }

    #[test]
    fn a_side_waiting_longer_than_the_answer_wait_stops_after_the_refused_cancels() {
        let at = State {
            waiting_s: 120.0,
            ..CALM
        };
        assert_eq!(stop_reason(&at, &LIMITS), None);
        let over = State {
            waiting_s: 120.1,
            ..CALM
        };
        assert_eq!(stop_reason(&over, &LIMITS), Some(StopReason::NoAnswer));
        let refused = State {
            cancel_refused_in_row: 6,
            ..over
        };
        assert_eq!(
            stop_reason(&refused, &LIMITS),
            Some(StopReason::CancelRefused)
        );
        let late = State {
            elapsed_s: 1e9,
            ..over
        };
        assert_eq!(stop_reason(&late, &LIMITS), Some(StopReason::NoAnswer));
        assert_eq!(StopReason::NoAnswer.as_str(), "no_answer");
    }

    #[test]
    fn the_duration_and_ctrl_c_stop_and_ctrl_c_comes_first() {
        let late = State {
            elapsed_s: 14_400.0,
            ..CALM
        };
        assert_eq!(stop_reason(&late, &LIMITS), Some(StopReason::Duration));
        let early = State {
            elapsed_s: 14_399.9,
            ..CALM
        };
        assert_eq!(stop_reason(&early, &LIMITS), None);
        let all = State {
            interrupted: true,
            pnl: -100.0,
            pnl_hour: -100.0,
            rejects_in_row: 99,
            cancel_refused_in_row: 99,
            waiting_s: 1e9,
            elapsed_s: 1e9,
        };
        assert_eq!(stop_reason(&all, &LIMITS), Some(StopReason::Interrupted));
        let losses = State {
            interrupted: false,
            ..all
        };
        assert_eq!(stop_reason(&losses, &LIMITS), Some(StopReason::LossTotal));
    }

    const S: u64 = 1_000_000_000;

    #[test]
    fn the_trailing_hour_reads_against_the_start_until_an_hour_has_passed() {
        let t0 = 1_000 * S;
        let mut h = PnlHistory::new(t0);
        h.push(t0 + 1_800 * S, -4.0);
        assert!((h.hour_change(t0 + 1_800 * S, -4.0) + 4.0).abs() < 1e-12);
        assert!((h.hour_change(t0 + 3_599 * S, -4.5) + 4.5).abs() < 1e-12);
    }

    #[test]
    fn past_an_hour_the_baseline_is_the_sample_at_or_just_before_an_hour_ago() {
        let t0 = 1_000 * S;
        let mut h = PnlHistory::new(t0);
        // One sample a minute: −1 per minute.
        for m in 1..=61_u64 {
            h.push(t0 + m * 60 * S, -(m as f64));
        }
        // At 61 min the sample an hour back is the one at 1 min (−1).
        let now = t0 + 61 * 60 * S;
        assert!((h.hour_change(now, -61.0) + 60.0).abs() < 1e-12);
        // 30 s later: still the 1-minute sample (the 2-minute one is under
        // an hour old).
        assert!((h.hour_change(now + 30 * S, -61.0) + 60.0).abs() < 1e-12);
        // At 62 min: the 2-minute sample.
        assert!((h.hour_change(now + 60 * S, -62.0) + 60.0).abs() < 1e-12);
    }

    #[test]
    fn at_most_one_sample_a_second_is_kept() {
        let mut h = PnlHistory::new(0);
        for i in 0..10_u64 {
            h.push(S + i * 100_000_000, -1.0); // ten in one second
        }
        assert_eq!(h.samples.len(), 2);
    }
}
