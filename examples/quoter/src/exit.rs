//! The end of a run that sent orders: the wait for its mass cancel, and the
//! adapter's own command that removes an order still open.

use std::collections::{BTreeSet, HashSet};

use nautilus_model::identifiers::ClientOrderId;

use crate::ledger::Side;

/// How long after its last mass cancel an exit sends another over an order
/// still open.
pub const RESEND_AFTER_NS: u64 = 5_000_000_000;

/// Client order ids as strings, the form `outstanding` takes.
pub fn ids<'a>(ids: impl IntoIterator<Item = &'a ClientOrderId>) -> HashSet<String> {
    ids.into_iter().map(ToString::to_string).collect()
}

/// The orders an exit waits for, by client order id: every order of the
/// strategy on the instrument that the node's cache does not hold as closed
/// (`ours` less `ours_closed`), and every order open or in flight on the
/// instrument.
#[must_use]
pub fn outstanding(
    ours: &HashSet<String>,
    ours_closed: &HashSet<String>,
    open: &HashSet<String>,
    inflight: &HashSet<String>,
) -> BTreeSet<String> {
    ours.difference(ours_closed)
        .chain(open)
        .chain(inflight)
        .cloned()
        .collect()
}

/// What an exit does at a decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitStep {
    /// Nothing the wait is for.
    Done,
    /// An order is open that the last mass cancel did not cover (it was in
    /// flight when that one went out), or any is [`RESEND_AFTER_NS`] after it
    /// (that one was refused, or lost): send another.
    Resend,
    /// Wait for the answers.
    Wait,
    /// The wait's end passed with something it is for.
    TimedOut,
}

/// The exit's step at `now_ns`: `open` the client order ids open on the
/// instrument, `pending` the count of the other orders the wait is for (not
/// open: initialized, or submitted and not yet answered), `covered` the ids
/// open when the last mass cancel went out, at `sent_ns`.
#[must_use]
pub fn exit_step(
    now_ns: u64,
    deadline_ns: u64,
    open: &[String],
    pending: usize,
    covered: &HashSet<String>,
    sent_ns: u64,
) -> ExitStep {
    if open.is_empty() && pending == 0 {
        ExitStep::Done
    } else if now_ns >= deadline_ns {
        ExitStep::TimedOut
    } else if open.iter().any(|id| !covered.contains(id))
        || (!open.is_empty() && now_ns.saturating_sub(sent_ns) >= RESEND_AFTER_NS)
    {
        ExitStep::Resend
    } else {
        ExitStep::Wait
    }
}

/// The adapter's command that takes the order `venue_order_id`
/// (`<instrument id>-<order id>`) on `side` off the book.
#[must_use]
pub fn removal_command(keypair: &str, venue_order_id: &str, side: Side) -> Option<String> {
    let (instr, order_id) = venue_order_id.split_once('-')?;
    let (instr, order_id) = (instr.parse::<u32>().ok()?, order_id.parse::<i64>().ok()?);
    let side = match side {
        Side::Buy => "bid",
        Side::Sell => "ask",
    };
    let keypair = shell_word(keypair);
    Some(format!(
        "drv-spot-order cancel --keypair {keypair} --instr {instr} --side {side} --order-id {order_id}"
    ))
}

/// `s` as one word of a POSIX shell: as it is when every character is one a
/// shell leaves alone, else in single quotes.
fn shell_word(s: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "/._-+=:@%,".contains(c);
    if !s.is_empty() && s.chars().all(plain) {
        s.to_owned()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000_000_000;

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn an_exit_is_done_when_nothing_is_open_or_in_flight() {
        let none = HashSet::new();
        assert_eq!(exit_step(10 * S, 60 * S, &[], 0, &none, 0), ExitStep::Done);
        // Done wins over a passed deadline.
        assert_eq!(exit_step(70 * S, 60 * S, &[], 0, &none, 0), ExitStep::Done);
        // In flight, nothing open: wait, however long ago the mass cancel.
        assert_eq!(exit_step(10 * S, 60 * S, &[], 1, &none, 0), ExitStep::Wait);
    }

    #[test]
    fn an_order_open_that_the_last_mass_cancel_did_not_cover_is_sent_another() {
        let covered: HashSet<String> = ids(&["O-1"]).into_iter().collect();
        // O-1 was covered: wait for its answer.
        assert_eq!(
            exit_step(10 * S + 1, 60 * S, &ids(&["O-1"]), 0, &covered, 10 * S),
            ExitStep::Wait
        );
        // O-2 rested after the mass cancel went out: at once.
        assert_eq!(
            exit_step(
                10 * S + 1,
                60 * S,
                &ids(&["O-1", "O-2"]),
                0,
                &covered,
                10 * S
            ),
            ExitStep::Resend
        );
    }

    #[test]
    fn a_covered_order_still_open_after_the_resend_wait_is_sent_another() {
        let covered: HashSet<String> = ids(&["O-1"]).into_iter().collect();
        let at = |now| exit_step(now, 60 * S, &ids(&["O-1"]), 0, &covered, 10 * S);
        assert_eq!(at(10 * S + RESEND_AFTER_NS - 1), ExitStep::Wait);
        assert_eq!(at(10 * S + RESEND_AFTER_NS), ExitStep::Resend);
    }

    #[test]
    fn past_the_deadline_with_something_open_the_wait_ends() {
        let covered: HashSet<String> = ids(&["O-1"]).into_iter().collect();
        assert_eq!(
            exit_step(60 * S, 60 * S, &ids(&["O-1"]), 0, &covered, 0),
            ExitStep::TimedOut
        );
        assert_eq!(
            exit_step(60 * S, 60 * S, &[], 2, &covered, 0),
            ExitStep::TimedOut
        );
    }

    fn set(v: &[&str]) -> HashSet<String> {
        v.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn every_order_of_the_strategy_not_closed_is_outstanding() {
        // O-1 INITIALIZED (neither open nor in flight), O-2 SUBMITTED (in
        // flight), O-3 ACCEPTED (open), O-4 FILLED (closed); X-1 another
        // strategy's order open on the instrument.
        let ours = set(&["O-1", "O-2", "O-3", "O-4"]);
        let closed = set(&["O-4"]);
        let open = set(&["O-3", "X-1"]);
        let inflight = set(&["O-2"]);
        let got = outstanding(&ours, &closed, &open, &inflight);
        let want: BTreeSet<String> = set(&["O-1", "O-2", "O-3", "X-1"]).into_iter().collect();
        assert_eq!(got, want);
        // The INITIALIZED order alone holds the exit.
        let only_initialized = outstanding(&set(&["O-1"]), &set(&[]), &set(&[]), &set(&[]));
        assert_eq!(only_initialized.len(), 1);
        assert_eq!(
            exit_step(
                10 * S,
                60 * S,
                &[],
                only_initialized.len(),
                &HashSet::new(),
                0
            ),
            ExitStep::Wait
        );
        // Every order of the strategy closed, nothing open: nothing outstanding.
        assert!(outstanding(&set(&["O-4"]), &set(&["O-4"]), &set(&[]), &set(&[])).is_empty());
    }

    #[test]
    fn the_removal_command_is_the_adapter_s_with_the_order_s_side() {
        assert_eq!(
            removal_command("/w/key.json", "0-700", Side::Buy).as_deref(),
            Some("drv-spot-order cancel --keypair /w/key.json --instr 0 --side bid --order-id 700")
        );
        assert_eq!(
            removal_command("/w/key.json", "0-701", Side::Sell).as_deref(),
            Some("drv-spot-order cancel --keypair /w/key.json --instr 0 --side ask --order-id 701")
        );
        // A path a shell would split or expand is one quoted word.
        assert_eq!(
            removal_command("/w/my keys/k'$(id).json", "0-700", Side::Buy).as_deref(),
            Some(
                "drv-spot-order cancel --keypair '/w/my keys/k'\\''$(id).json' --instr 0 --side bid \
                 --order-id 700"
            )
        );
        assert_eq!(removal_command("/w/key.json", "700", Side::Buy), None);
        assert_eq!(removal_command("/w/key.json", "0-x", Side::Buy), None);
    }
}
