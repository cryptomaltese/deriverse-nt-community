//! The one MARKET order that moves the SOL holding to the target.

use deriverse_nt::common::resting::instr0_min_qty_on_step_raw;
use nautilus_model::enums::OrderSide;

use crate::ledger::Side;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plan {
    /// The move, floored to the size increment, is under `min`, the venue's
    /// minimum at `price`, the price of the side it takes.
    Nothing { delta: i64, price: i64, min: i64 },
    /// The move is larger than the ceiling.
    Refused { qty: i64, max: i64 },
    /// One order of `qty` nano-SOL.
    Order { side: Side, qty: i64 },
}

/// The order that moves `holding` to `target` (nano-SOL): a buy of the
/// shortfall or a sell of the excess, floored to `size_increment`, at least
/// the venue's minimum at its price on the venue's step
/// (`instr0_min_qty_on_step_raw`), `price.0` for a buy and `price.1` for a
/// sell (raw).
#[must_use]
pub fn plan(holding: i64, target: i64, size_increment: i64, price: (i64, i64), max: i64) -> Plan {
    let delta = target - holding;
    let step = size_increment.max(1);
    let qty = delta.abs() / step * step;
    let (side, on_venue, price) = if delta > 0 {
        (Side::Buy, OrderSide::Buy, price.0)
    } else {
        (Side::Sell, OrderSide::Sell, price.1)
    };
    let min = instr0_min_qty_on_step_raw(on_venue, price);
    if qty < min {
        Plan::Nothing { delta, price, min }
    } else if qty > max {
        Plan::Refused { qty, max }
    } else {
        Plan::Order { side, qty }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A buy's and a sell's price above 50: a minimum of 0.02.
    const P: (i64, i64) = (62_310_000_000, 61_690_000_000);
    const MAX: i64 = 500_000_000;
    const T: i64 = 1_100_000_000;

    #[test]
    fn a_shortfall_is_bought_and_an_excess_sold() {
        assert_eq!(
            plan(800_000_000, T, 1, P, MAX),
            Plan::Order {
                side: Side::Buy,
                qty: 300_000_000
            }
        );
        assert_eq!(
            plan(1_400_000_000, T, 1, P, MAX),
            Plan::Order {
                side: Side::Sell,
                qty: 300_000_000
            }
        );
    }

    #[test]
    fn a_move_under_the_minimum_is_nothing_and_one_over_the_ceiling_refused() {
        assert_eq!(
            plan(1_090_000_000, T, 1, P, MAX),
            Plan::Nothing {
                delta: 10_000_000,
                price: P.0,
                min: 20_000_000
            }
        );
        assert_eq!(
            plan(T, T, 1, P, MAX),
            Plan::Nothing {
                delta: 0,
                price: P.1,
                min: 20_000_000
            }
        );
        assert_eq!(
            plan(599_999_999, T, 1, P, MAX),
            Plan::Refused {
                qty: 500_000_001,
                max: MAX
            }
        );
        // At the ceiling: sent.
        assert_eq!(
            plan(1_600_000_000, T, 1, P, MAX),
            Plan::Order {
                side: Side::Sell,
                qty: MAX
            }
        );
    }

    /// The minimum is the venue's at the price of the side the move takes:
    /// 0.05 up to 50, 0.02 above.
    #[test]
    fn the_minimum_is_the_venue_s_at_the_order_s_price() {
        let (two, five) = (20_000_000, 50_000_000);
        let buy = |qty: i64, price: i64| plan(T - qty, T, 1, (price, 99_000_000_000), MAX);
        let sell = |qty: i64, price: i64| plan(T + qty, T, 1, (99_000_000_000, price), MAX);
        assert_eq!(
            buy(two, 50_000_000_000),
            Plan::Nothing {
                delta: two,
                price: 50_000_000_000,
                min: five
            }
        );
        let bought = |qty| Plan::Order {
            side: Side::Buy,
            qty,
        };
        assert_eq!(buy(two, 50_005_000_000), bought(two));
        // A buy's bound between two steps rests at the lower one: 50.001 at 50.000.
        assert_eq!(
            buy(two, 50_001_000_000),
            Plan::Nothing {
                delta: two,
                price: 50_001_000_000,
                min: five
            }
        );
        assert_eq!(buy(five, 49_900_000_000), bought(five));
        assert_eq!(buy(five, 50_000_000_000), bought(five));
        // A sell reads the sell's price.
        assert_eq!(
            sell(two, 50_000_000_000),
            Plan::Nothing {
                delta: -two,
                price: 50_000_000_000,
                min: five
            }
        );
        assert_eq!(
            sell(two, 50_005_000_000),
            Plan::Order {
                side: Side::Sell,
                qty: two
            }
        );
    }

    #[test]
    fn the_move_floors_to_the_size_increment() {
        assert_eq!(
            plan(800_000_005, T, 10, P, MAX),
            Plan::Order {
                side: Side::Buy,
                qty: 299_999_990
            }
        );
    }
}
