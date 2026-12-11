//! The one MARKET order that moves the SOL holding to the target.

use crate::ledger::Side;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plan {
    /// The move, floored to the size increment, is under the venue minimum.
    Nothing { delta: i64 },
    /// The move is larger than the ceiling.
    Refused { qty: i64, max: i64 },
    /// One order of `qty` nano-SOL.
    Order { side: Side, qty: i64 },
}

/// The order that moves `holding` to `target` (nano-SOL): a buy of the
/// shortfall or a sell of the excess, floored to `size_increment`.
#[must_use]
pub fn plan(holding: i64, target: i64, size_increment: i64, min_qty: i64, max: i64) -> Plan {
    let delta = target - holding;
    let step = size_increment.max(1);
    let qty = delta.abs() / step * step;
    if qty < min_qty {
        Plan::Nothing { delta }
    } else if qty > max {
        Plan::Refused { qty, max }
    } else if delta > 0 {
        Plan::Order {
            side: Side::Buy,
            qty,
        }
    } else {
        Plan::Order {
            side: Side::Sell,
            qty,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: i64 = 20_000_000;
    const MAX: i64 = 500_000_000;
    const T: i64 = 1_100_000_000;

    #[test]
    fn a_shortfall_is_bought_and_an_excess_sold() {
        assert_eq!(
            plan(800_000_000, T, 1, MIN, MAX),
            Plan::Order {
                side: Side::Buy,
                qty: 300_000_000
            }
        );
        assert_eq!(
            plan(1_400_000_000, T, 1, MIN, MAX),
            Plan::Order {
                side: Side::Sell,
                qty: 300_000_000
            }
        );
    }

    #[test]
    fn a_move_under_the_minimum_is_nothing_and_one_over_the_ceiling_refused() {
        assert_eq!(
            plan(1_090_000_000, T, 1, MIN, MAX),
            Plan::Nothing { delta: 10_000_000 }
        );
        assert_eq!(plan(T, T, 1, MIN, MAX), Plan::Nothing { delta: 0 });
        assert_eq!(
            plan(599_999_999, T, 1, MIN, MAX),
            Plan::Refused {
                qty: 500_000_001,
                max: MAX
            }
        );
        // At the ceiling: sent.
        assert_eq!(
            plan(1_600_000_000, T, 1, MIN, MAX),
            Plan::Order {
                side: Side::Sell,
                qty: MAX
            }
        );
    }

    #[test]
    fn the_move_floors_to_the_size_increment() {
        assert_eq!(
            plan(800_000_005, T, 10, MIN, MAX),
            Plan::Order {
                side: Side::Buy,
                qty: 299_999_990
            }
        );
    }
}
