//! The hook consulted before quotes are placed: a [`QuoteGate`] sees what one
//! decision would quote and may withhold either side. It never adds, moves
//! or resizes a quote.

use crate::reference::RefQuote;

/// What one decision would quote. Prices USD, quantities and inventory SOL,
/// time UNIX ns. A side is `(price, quantity)`, none when the decision quotes
/// nothing there.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Proposal {
    pub now_ns: u64,
    pub fair: f64,
    pub reference: RefQuote,
    pub venue_bid: f64,
    pub venue_ask: f64,
    pub inventory_sol: f64,
    pub bid: Option<(f64, f64)>,
    pub ask: Option<(f64, f64)>,
}

/// Which sides of a [`Proposal`] may be quoted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Admit {
    pub bid: bool,
    pub ask: bool,
}

/// Consulted once per decision that prices quotes (trading, neither paused
/// nor stale), before any order is placed or moved. A side it does not
/// admit has no desired order at that decision: an order resting there is
/// cancelled, under the side's action gap, as when no order is desired.
pub trait QuoteGate {
    fn admit(&mut self, proposal: &Proposal) -> Admit;
}

/// The default gate: admits both sides.
#[derive(Clone, Copy, Debug, Default)]
pub struct AdmitAll;

impl QuoteGate for AdmitAll {
    fn admit(&mut self, _proposal: &Proposal) -> Admit {
        Admit {
            bid: true,
            ask: true,
        }
    }
}

/// `desired` (bid, ask) with each side the gate did not admit removed.
#[must_use]
pub fn admitted<T>(desired: [Option<T>; 2], admit: Admit) -> [Option<T>; 2] {
    let [bid, ask] = desired;
    [bid.filter(|_| admit.bid), ask.filter(|_| admit.ask)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proposal() -> Proposal {
        Proposal {
            now_ns: 1,
            fair: 61.95,
            reference: RefQuote {
                bid: 61.94,
                ask: 61.96,
                recv_ns: 1,
                ts_ns: 1,
            },
            venue_bid: 61.90,
            venue_ask: 62.00,
            inventory_sol: 0.06,
            bid: Some((61.93, 0.02)),
            ask: Some((61.97, 0.02)),
        }
    }

    #[test]
    fn admit_all_admits_both_sides() {
        assert_eq!(
            AdmitAll.admit(&proposal()),
            Admit {
                bid: true,
                ask: true
            }
        );
    }

    #[test]
    fn a_side_the_gate_withholds_has_no_desired_order_and_the_other_is_unchanged() {
        let desired = [
            Some((61_930_000_000_i64, 20_000_000_i64)),
            Some((61_970_000_000, 20_000_000)),
        ];
        let only_ask = Admit {
            bid: false,
            ask: true,
        };
        assert_eq!(admitted(desired, only_ask), [None, desired[1]]);
        let none = Admit {
            bid: false,
            ask: false,
        };
        assert_eq!(admitted(desired, none), [None, None]);
        let both = Admit {
            bid: true,
            ask: true,
        };
        assert_eq!(admitted(desired, both), desired);
        // Nothing desired stays nothing, whatever the gate says.
        assert_eq!(admitted([None::<i64>, None], both), [None, None]);
    }
}
