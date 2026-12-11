//! The start check: what a run waits for before it may send anything, and
//! the sanity of the basis at the end of warm-up.

/// What the start waits for, each `true` when there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ready {
    /// The instrument in the node's cache.
    pub instrument: bool,
    /// The account's base and quote balances; `None` in dry-run (no
    /// execution client, no account).
    pub balances: Option<bool>,
    /// A venue quote no older than `venue_stale_s`.
    pub venue_quote: bool,
    /// R fresh.
    pub reference: bool,
}

impl Ready {
    /// What is missing, in this order: `instrument`, `balances`,
    /// `venue quote`, `reference`.
    #[must_use]
    pub fn missing(&self) -> Vec<&'static str> {
        [
            (self.instrument, "instrument"),
            (self.balances.unwrap_or(true), "balances"),
            (self.venue_quote, "venue quote"),
            (self.reference, "reference"),
        ]
        .into_iter()
        .filter(|(there, _)| !there)
        .map(|(_, name)| name)
        .collect()
    }
}

/// The start's step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartStep {
    Wait,
    Ready,
    /// `start_wait_s` passed with these missing.
    NotReady(Vec<&'static str>),
}

/// The step after `waited_s` of `wait_s`.
#[must_use]
pub fn start_step(waited_s: f64, wait_s: f64, ready: Ready) -> StartStep {
    let missing = ready.missing();
    if missing.is_empty() {
        StartStep::Ready
    } else if waited_s > wait_s {
        StartStep::NotReady(missing)
    } else {
        StartStep::Wait
    }
}

/// |B| / R in bps, `b` and `r` USD.
#[must_use]
pub fn basis_bps(b: f64, r: f64) -> f64 {
    b.abs() / r * 1e4
}

/// The basis is within `max_bps` of R: |B| / R × 10⁴ ≤ `max_bps` (not a
/// number is not within).
#[must_use]
pub fn basis_sane(b: f64, r: f64, max_bps: f64) -> bool {
    basis_bps(b, r) <= max_bps
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: Ready = Ready {
        instrument: true,
        balances: Some(true),
        venue_quote: true,
        reference: true,
    };

    #[test]
    fn the_start_waits_for_all_four_and_names_what_is_missing() {
        assert_eq!(start_step(0.0, 120.0, ALL), StartStep::Ready);
        let no_quote = Ready {
            venue_quote: false,
            ..ALL
        };
        assert_eq!(start_step(119.0, 120.0, no_quote), StartStep::Wait);
        assert_eq!(start_step(120.0, 120.0, no_quote), StartStep::Wait);
        assert_eq!(
            start_step(120.1, 120.0, no_quote),
            StartStep::NotReady(vec!["venue quote"])
        );
        let nothing = Ready {
            instrument: false,
            balances: Some(false),
            venue_quote: false,
            reference: false,
        };
        assert_eq!(
            start_step(121.0, 120.0, nothing),
            StartStep::NotReady(vec!["instrument", "balances", "venue quote", "reference"])
        );
        // Dry-run has no account: its balances are not waited for.
        let dry = Ready {
            balances: None,
            ..ALL
        };
        assert_eq!(start_step(0.0, 120.0, dry), StartStep::Ready);
        let dry_no_reference = Ready {
            reference: false,
            ..dry
        };
        assert_eq!(dry_no_reference.missing(), vec!["reference"]);
    }

    #[test]
    fn a_basis_over_the_bound_of_r_is_a_bad_reference() {
        // R 62.00, bound 100 bps: |B| up to 0.62.
        assert!(basis_sane(0.05, 62.0, 100.0));
        assert!(basis_sane(-0.62, 62.0, 100.0));
        assert!(!basis_sane(0.63, 62.0, 100.0));
        assert!(!basis_sane(-0.63, 62.0, 100.0));
        // R of another symbol, e.g. 150.00 against a venue mid of 62.00.
        assert!(!basis_sane(62.0 - 150.0, 150.0, 100.0));
        assert!(!basis_sane(f64::NAN, 62.0, 100.0));
        assert!((basis_bps(-0.31, 62.0) - 50.0).abs() < 1e-9);
    }
}
